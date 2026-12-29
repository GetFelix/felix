//! #4103: the first trim or headered record of a shard syncs a marker at the
//! data root. openraft's core appends it, so on a slow disk the sync stopped
//! the leader's heartbeats and it lost the lead.

use std::time::Instant;

use felix_storage::{fault, run_state};

use super::core_stall::longest_answer;
use super::identity::Roots;
use super::*;

/// One marker sync on a slow disk, past the longest election wait.
const SLOW_SYNC: Duration = Duration::from_secs(3);
/// The leader's marker sync, the followers' after it, and room to spare.
const WINDOW: Duration = Duration::from_secs(8);
/// Loose enough for a slow runner, and well under [`SLOW_SYNC`].
const CORE_BOUND: Duration = Duration::from_millis(1500);

/// Append `batch`, the shard's first of its kind, with every member's node
/// records slow to sync. No member's core may wait on it, the leader keeps
/// its term, and every member ends up marked.
async fn first_append_keeps_the_leader(batch: Batch, marked: fn(&Path) -> bool) {
    let mut cluster = Cluster::new(true);
    let (roots, logs) = formed(&mut cluster).await;
    cluster.write_many(0, 3).await;
    let leader = cluster.elected(0).await;
    let term = |cluster: &Cluster| cluster.statuses(0).iter().map(|status| status.term).max();
    let before = term(&cluster);

    let paths = BROKERS.map(|broker| roots.dir.path().join(broker));
    for path in &paths {
        assert!(!marked(path), "marked before the append");
        fault::delay_records_under(path, SLOW_SYNC);
    }
    let cores = BROKERS.map(|broker| {
        let group = cluster.runtime(broker).group(&shard(0)).expect("group");
        let raft = group.raft().clone();
        tokio::spawn(async move { longest_answer(&raft, WINDOW).await })
    });
    let engine = RaftEngine::new(cluster.runtime(&leader.broker));
    let appended = engine.shard(&shard(0)).expect("a member here");
    let written = tokio::time::timeout(PATIENCE, appended.propose(batch)).await;
    let mut answers = Vec::new();
    for core in cores {
        answers.push(core.await.expect("core"));
    }
    assert_eq!(cluster.elected(0).await, leader, "the leadership moved");
    assert_eq!(term(&cluster), before, "an election was held");
    written.expect("in time").expect("written");
    for (broker, longest) in BROKERS.iter().zip(answers) {
        assert!(
            longest < CORE_BOUND,
            "{broker}'s core answered nothing for {longest:?}"
        );
    }
    let deadline = Instant::now() + PATIENCE;
    while !paths.iter().all(|path| marked(path)) {
        assert!(Instant::now() < deadline, "a member is not marked");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for path in &paths {
        fault::delay_records_under(path, Duration::ZERO);
    }
    stop(cluster, logs).await;
}

/// The proposer writes the marker whatever openraft's metrics say about who
/// leads, since they lag a member just elected. A member that does not lead
/// shows it: its write is refused and its root is marked all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_early_marker_does_not_wait_to_hear_it_leads() {
    let mut cluster = Cluster::new(true);
    let (roots, logs) = formed(&mut cluster).await;
    let leader = cluster.elected(0).await;
    let follower = BROKERS
        .into_iter()
        .find(|broker| **broker != *leader.broker)
        .expect("a follower");
    let root = roots.dir.path().join(follower);
    let marked = || run_state::head_trimmed(&root).expect("read");
    assert!(!marked());

    let engine = RaftEngine::new(cluster.runtime(follower));
    let refused = engine.shard(&shard(0)).expect("a member here");
    tokio::time::timeout(PATIENCE, refused.propose(batch(Some(1), None)))
        .await
        .expect("in time")
        .expect_err("a follower takes no write");
    // The refusal can come before the proposer has taken the batch up.
    let deadline = Instant::now() + PATIENCE;
    while !marked() {
        assert!(Instant::now() < deadline, "not marked ahead of the write");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop(cluster, logs).await;
}

/// Three members on marked roots, formed.
async fn formed(cluster: &mut Cluster) -> (Roots, Vec<FrameStore>) {
    let roots = Roots::new();
    let mut logs = Vec::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        logs.push(opened.log);
    }
    let first = cluster
        .runtime("a")
        .first_members(&shard(0), BROKERS, Duration::from_secs(5))
        .await
        .expect("blank");
    cluster
        .runtime("a")
        .initialize(&shard(0), first)
        .await
        .expect("initialize");
    cluster.elected(0).await;
    (roots, logs)
}

async fn stop(mut cluster: Cluster, logs: Vec<FrameStore>) {
    cluster.stop().await;
    for log in logs {
        log.close().await.expect("close");
    }
}

fn batch(trim: Option<u64>, headers: Option<Bytes>) -> Batch {
    Batch {
        records: vec![Record {
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from_static(b"first"),
            headers,
        }],
        ack: AckAt::Written,
        term: None,
        producer: None,
        expected: None,
        trim,
        commit: false,
        publisher: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_head_trim_marker_keeps_the_leader() {
    first_append_keeps_the_leader(batch(Some(2), None), |root| {
        run_state::head_trimmed(root).expect("read")
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_record_headers_marker_keeps_the_leader() {
    let headers = Bytes::from_static(b"headers");
    first_append_keeps_the_leader(batch(None, Some(headers)), |root| {
        run_state::has_record_headers(root).expect("read")
    })
    .await;
}

/// #4152: A multi-record packed Raft batch entry carrying record headers must
/// write the `record-headers` marker on every member ahead of openraft so no
/// member's core stalls and no root stays unmarked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_packed_batch_with_headers_marks_every_member_and_keeps_the_leader() {
    let mut cluster = Cluster::new(true);
    for broker in BROKERS {
        let runtime = cluster.runtime(broker);
        runtime.carry_snapshot_offsets_when(|| true);
        runtime.propose_batch_entries_when(|| true);
    }
    let (roots, logs) = formed(&mut cluster).await;
    // Wait for the offset-rule marker to switch every member so multi-record
    // batches pack into one Raft entry.
    eventually(|| {
        BROKERS
            .iter()
            .all(|broker| {
                cluster
                    .runtime(broker)
                    .group(&shard(0))
                    .is_some_and(|group| group.commits().borrow().switched())
            })
            .then_some(())
    })
    .await;
    cluster.write_many(0, 3).await;
    let leader = cluster.elected(0).await;
    let term = |cluster: &Cluster| cluster.statuses(0).iter().map(|status| status.term).max();
    let before = term(&cluster);

    let paths = BROKERS.map(|broker| roots.dir.path().join(broker));
    for path in &paths {
        assert!(
            !run_state::has_record_headers(path).expect("read"),
            "marked before the append"
        );
        fault::delay_records_under(path, SLOW_SYNC);
    }
    let cores = BROKERS.map(|broker| {
        let group = cluster.runtime(broker).group(&shard(0)).expect("group");
        let raft = group.raft().clone();
        tokio::spawn(async move { longest_answer(&raft, WINDOW).await })
    });
    let packed_batch = Batch {
        records: vec![
            Record {
                timestamp_micros: 1_700_000_000,
                payload: Bytes::from_static(b"first"),
                headers: None,
            },
            Record {
                timestamp_micros: 1_700_000_001,
                payload: Bytes::from_static(b"second"),
                headers: Some(Bytes::from_static(b"headers")),
            },
        ],
        ack: AckAt::Written,
        term: None,
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        publisher: None,
    };
    let engine = RaftEngine::new(cluster.runtime(&leader.broker));
    let appended = engine.shard(&shard(0)).expect("a member here");
    let written = tokio::time::timeout(PATIENCE, appended.propose(packed_batch)).await;
    let mut answers = Vec::new();
    for core in cores {
        answers.push(core.await.expect("core"));
    }
    assert_eq!(cluster.elected(0).await, leader, "the leadership moved");
    assert_eq!(term(&cluster), before, "an election was held");
    let written = written.expect("in time").expect("written");
    assert_eq!(
        written.end - written.first,
        2,
        "both records landed in the packed entry"
    );
    for (broker, longest) in BROKERS.iter().zip(answers) {
        assert!(
            longest < CORE_BOUND,
            "{broker}'s core answered nothing for {longest:?}"
        );
    }
    let deadline = Instant::now() + PATIENCE;
    while !paths
        .iter()
        .all(|path| run_state::has_record_headers(path).expect("read"))
    {
        assert!(Instant::now() < deadline, "a member is not marked");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for path in &paths {
        fault::delay_records_under(path, Duration::ZERO);
    }
    stop(cluster, logs).await;
}
