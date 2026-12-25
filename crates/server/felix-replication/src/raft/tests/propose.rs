//! `RaftShard::propose`: the publish queue, the task that drains it, and
//! what a publisher waits on.

use felix_storage::log::Index;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

use felix_storage::log::ReadRange;
use felix_storage::raft_log::{LogPositions, WrittenPoint};
use felix_storage::waiters::Queue;
use futures::FutureExt;
use openraft::entry::RaftEntry;
use openraft::network::RPCOption;
use openraft::raft::AppendEntriesRequest;
use openraft::type_config::alias::{EntryOf, LogIdOf};
use openraft_multi::GroupRouter;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use super::super::network::Router;
use super::super::propose::{
    DRAIN_BYTES, DRAIN_RECORDS, Heard, Leading, Lost, Span, Unacknowledged, Waiting, acknowledged,
    drain, expected_last, respond, split,
};
use super::*;
use crate::engine::{CommitError, Written};

fn batch(payloads: &[&'static [u8]], ack: AckAt) -> Batch {
    let records = payloads.iter().map(|payload| Record {
        timestamp_micros: 1_700_000_000,
        payload: Bytes::from_static(payload),
        headers: None,
    });
    Batch {
        expected: None,
        trim: None,
        commit: false,
        records: records.collect(),
        ack,
        term: None,
        producer: None,
        publisher: None,
    }
}

fn admitted(term: u64, payloads: &[&'static [u8]]) -> Batch {
    Batch {
        term: Some(term),
        producer: None,
        ..batch(payloads, AckAt::Flushed)
    }
}

/// A formed group with one committed record, and an engine on its leader.
async fn led() -> (Cluster, MemberId, RaftEngine, u64) {
    led_with(timers()).await
}

async fn led_with(timers: RuntimeConfig) -> (Cluster, MemberId, RaftEngine, u64) {
    let mut cluster = Cluster::with(timers, true);
    cluster.form(0).await;
    let committed = cluster.write(0, b"committed").await;
    cluster.committed_everywhere(0, committed).await;
    let leader = cluster.elected(0).await;
    let engine = RaftEngine::new(cluster.runtime(&leader.broker));
    (cluster, leader, engine, committed)
}

fn status(cluster: &Cluster, member: &MemberId) -> GroupStatus {
    let status = cluster.runtime(&member.broker).status(&shard(0));
    status.expect("status")
}

/// The payloads `broker` holds from offset `start`.
async fn payloads(cluster: &Cluster, broker: &str, start: u64) -> Vec<Bytes> {
    let log = &cluster.logs[&(broker.to_string(), 0)];
    let range = ReadRange {
        start,
        max_bytes: 1 << 20,
    };
    let records = log.read_range_with_trims(range).await.expect("read");
    records.into_iter().map(|record| record.payload).collect()
}

fn lost(result: &Result<Written, CommitError>) -> &'static str {
    match result {
        Err(CommitError::LeadershipLost { detail, .. }) => detail,
        other => panic!("not an unknown outcome: {other:?}"),
    }
}

/// Perf item a. Batches queued while the publish task is not running are
/// found together, and the task makes one call for all of them. The group's
/// thread is held while they are queued.
#[tokio::test]
async fn batches_queued_together_go_to_openraft_in_one_call() {
    let (mut cluster, leader, engine, committed) = led().await;
    assert_eq!(status(&cluster, &leader).client_writes, 0);
    let member = cluster.runtime(&leader.broker).group(&shard(0));
    let held = hold_group_thread(&member.expect("group")).await;

    let queued: Vec<_> = (0..16)
        .map(|_| {
            engine
                .shard(&shard(0))
                .expect("a member here")
                .propose(batch(&[b"one", b"two"], AckAt::Flushed))
        })
        .collect();
    drop(held);
    let written = futures::future::join_all(queued).await;

    let term = status(&cluster, &leader).term;
    for (place, written) in written.into_iter().enumerate() {
        let end = committed + 1 + 2 * (place as u64 + 1);
        let generation = term;
        let index = Some(end - 1);
        assert_eq!(
            written,
            Ok(Written {
                first: end - 2,
                end,
                generation,
                index
            })
        );
    }
    assert_eq!(status(&cluster, &leader).client_writes, 1);
    cluster.stop().await;
}

/// **A drain wakes the publish task once.** openraft answers each batch
/// where it applies it, so nothing wakes the task to hand answers on. With
/// the group's thread held while they are queued, the task finds all 16
/// batches, makes one call, and is not polled again until every batch has
/// committed and been applied.
/// Timers this long keep the lease fresh however slow the runner is, so
/// no heartbeat wait adds a poll.
#[tokio::test]
async fn a_drain_wakes_the_publish_task_once() {
    let long = RuntimeConfig {
        election_min: Duration::from_secs(30),
        election_max: Duration::from_secs(60),
        lease: Duration::from_secs(45),
        ..timers()
    };
    let (mut cluster, leader, engine, committed) = led_with(long).await;
    let member = cluster.runtime(&leader.broker).group(&shard(0));
    let member = member.expect("group");
    let gate = Arc::clone(&member.gate);
    // A new leader's first publish waits on its offset bucket, which is a
    // poll of its own; one publish first pays that debt.
    let warm = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"warm"], AckAt::Flushed))
        .await;
    assert!(warm.is_ok(), "{warm:?}");
    let committed = committed + 1;
    cluster.committed_everywhere(0, committed).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let polled_before = gate.polls.load(Relaxed);
    let writes_before = status(&cluster, &leader).client_writes;
    let held = hold_group_thread(&member).await;

    let queued: Vec<_> = (0..16)
        .map(|_| {
            engine
                .shard(&shard(0))
                .expect("a member here")
                .propose(batch(&[b"one", b"two"], AckAt::Flushed))
        })
        .collect();
    drop(held);
    let written = futures::future::join_all(queued).await;
    let end = committed + 1 + 32;
    assert!(
        written
            .iter()
            .all(|written| written.as_ref().is_ok_and(|w| w.end <= end))
    );
    cluster.committed_everywhere(0, end - 1).await;
    // Wait until the count holds still for several ticks, so a late wake
    // is counted and a settled task is not waited on for a fixed time.
    let mut last = gate.polls.load(Relaxed);
    let mut still = 0;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let now = gate.polls.load(Relaxed);
        still = if now == last { still + 1 } else { 0 };
        last = now;
        if still >= 5 {
            break;
        }
    }
    assert_eq!(status(&cluster, &leader).client_writes, writes_before + 1);
    assert_eq!(
        gate.polls.load(Relaxed) - polled_before,
        1,
        "polls of the publish task"
    );
    cluster.stop().await;
}

/// A batch takes its place when `propose` is called. One publisher goes
/// away before its future is polled and one after: both batches are still
/// written, and the batch behind them lands after both.
#[tokio::test]
async fn a_publisher_that_goes_away_keeps_its_place() {
    let (mut cluster, leader, engine, committed) = led().await;

    let never_polled = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"a0", b"a1"], AckAt::Flushed));
    let mut polled = Box::pin(
        engine
            .shard(&shard(0))
            .expect("a member here")
            .propose(batch(&[b"b0"], AckAt::Flushed)),
    );
    let behind = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"c0", b"c1", b"c2"], AckAt::Flushed));
    drop(never_polled);
    assert!(futures::poll!(&mut polled).is_pending());
    drop(polled);

    let written = behind.await.expect("written");
    assert_eq!(written.end, committed + 1 + 6);
    cluster.committed_everywhere(0, written.end - 1).await;
    let expected: [&[u8]; 6] = [b"a0", b"a1", b"b0", b"c0", b"c1", b"c2"];
    for broker in BROKERS {
        eventually(|| {
            let flushed = cluster.runtime(broker).status(&shard(0))?.flushed?;
            (flushed.index >= Index::new(written.end - 1)).then_some(())
        })
        .await;
        assert_eq!(
            payloads(&cluster, broker, committed + 1).await,
            expected,
            "{broker}"
        );
    }
    assert_eq!(leader, cluster.elected(0).await, "the leader changed");
    cluster.stop().await;
}

/// A member that does not lead refuses, and appends nothing. So does a
/// shard with no group here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_does_not_lead_refuses_and_appends_nothing() {
    let (mut cluster, new, _, _) = led().await;
    let old = BROKERS.iter().find(|broker| ***broker != *new.broker);
    let old = MemberId::new(*old.expect("a follower"), 1);
    let engine = RaftEngine::new(cluster.runtime(&old.broker));

    let before = status(&cluster, &old).last_index;
    let refused = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"late"], AckAt::Written))
        .await;
    assert_eq!(lost(&refused), "this broker does not lead the shard");
    tokio::time::sleep(Duration::from_millis(300)).await;
    for member in [&old, &new] {
        assert_eq!(status(&cluster, member).last_index, before, "{member}");
    }
    assert_eq!(status(&cluster, &old).client_writes, 1);

    assert!(engine.shard(&shard(9)).is_none(), "no member of it here");
    cluster.stop().await;
}

/// A leader that cannot commit still answers a publish by the stream's
/// policy: both acknowledgements are of its own log. The commit index does
/// not move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ack_follows_the_policy_and_not_the_commit() {
    let (mut cluster, leader, engine, committed) = led().await;
    for broker in BROKERS.iter().filter(|broker| **broker != &*leader.broker) {
        cluster.net.cut.lock().insert((*broker).into());
    }
    let term = status(&cluster, &leader).term;

    let written = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"p0", b"p1"], AckAt::Written))
        .await;
    let end = committed + 3;
    let generation = term;
    let index = Some(end - 1);
    assert_eq!(
        written,
        Ok(Written {
            first: end - 2,
            end,
            generation,
            index
        })
    );

    let flushed = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"q0"], AckAt::Flushed))
        .await;
    let end = committed + 4;
    let index = Some(end - 1);
    assert_eq!(
        flushed,
        Ok(Written {
            first: end - 1,
            end,
            generation,
            index
        })
    );
    let now = status(&cluster, &leader);
    assert!(
        now.flushed
            .is_some_and(|at| at.index >= Index::new(end - 1))
    );
    assert_eq!(now.committed, Some(committed));

    cluster.net.cut.lock().clear();
    cluster.stop().await;
}

/// openraft refuses a write when no majority has answered the leader for
/// its lease, and an idle group heartbeats about that far apart. The task
/// asks for a heartbeat and waits for the answer before it sends the
/// write, so a write after a silence is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_after_a_silence_renews_the_lease_first() {
    let (mut cluster, leader, engine, committed) = led().await;
    let term = status(&cluster, &leader).term;
    for broker in BROKERS.iter().filter(|broker| **broker != &*leader.broker) {
        cluster.net.cut.lock().insert((*broker).into());
    }
    // Past the lease, and short of the followers' election timeout.
    tokio::time::sleep(timers().election_max + Duration::from_millis(100)).await;
    cluster.net.cut.lock().clear();

    let written = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"heard"], AckAt::Flushed))
        .await;
    let (end, generation, index) = (committed + 2, term, Some(committed + 1));
    assert_eq!(
        written,
        Ok(Written {
            first: end - 1,
            end,
            generation,
            index
        })
    );
    cluster.stop().await;
}

/// With no majority in reach for a whole lease of asking, the write is
/// sent, openraft refuses it, and nothing is appended. Nobody can reach
/// anybody here, so no member is elected meanwhile. The write names the
/// term this member still leads, so only the lease refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_no_majority_answers_refuses_and_appends_nothing() {
    let (mut cluster, leader, engine, committed) = led().await;
    let term = status(&cluster, &leader).term;
    cluster.net.cut.lock().extend(BROKERS.map(String::from));
    tokio::time::sleep(timers().election_max + Duration::from_millis(100)).await;

    let asked = tokio::time::Instant::now();
    let unheard = Batch {
        ack: AckAt::Written,
        ..admitted(term, &[b"unheard 0", b"unheard 1"])
    };
    let refused = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(unheard)
        .await;
    assert_eq!(
        lost(&refused),
        "no majority has answered this leader lately, so nothing was written"
    );
    assert!(asked.elapsed() >= timers().election_max, "it did not ask");
    assert_eq!(status(&cluster, &leader).last_index, Some(committed));
    assert_eq!(status(&cluster, &leader).role, Role::Leader);
    cluster.net.cut.lock().clear();
    cluster.stop().await;
}

/// A leader that has been deposed and has heard of its successor refuses,
/// and appends nothing anywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deposed_leaders_propose_returns_leadership_lost_and_appends_nothing() {
    let (mut cluster, old, engine, _) = led().await;
    let broker = old.broker.to_string();
    cluster.net.cut.lock().insert(broker.clone());
    cluster.net.muted.lock().insert(broker.clone());
    let new = cluster.elected(0).await;
    assert_ne!(new, old);
    let term = status(&cluster, &new).term;
    cluster.net.cut.lock().clear();
    cluster.net.muted.lock().clear();
    eventually(|| {
        let now = status(&cluster, &old);
        let caught_up = now.last_index == status(&cluster, &new).last_index;
        (now.role == Role::Follower && now.term == term && caught_up).then_some(())
    })
    .await;

    let before = status(&cluster, &new).last_index;
    let refused = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"late"], AckAt::Written))
        .await;
    assert_eq!(lost(&refused), "this broker does not lead the shard");
    tokio::time::sleep(Duration::from_millis(300)).await;
    for member in [&old, &new] {
        assert_eq!(status(&cluster, member).last_index, before, "{member}");
    }
    cluster.stop().await;
}

/// openraft's answer to one call is handed on while the task renews the
/// lease for the next call, which takes a whole lease when no majority
/// answers. On one thread the task has taken the second batch before
/// openraft has answered the first.
#[tokio::test]
async fn an_answer_is_not_held_behind_the_next_calls_lease() {
    let (mut cluster, _, engine, _) = led().await;
    cluster.net.cut.lock().extend(BROKERS.map(String::from));
    tokio::time::sleep(timers().election_max + Duration::from_millis(100)).await;

    let asked = tokio::time::Instant::now();
    let first = tokio::spawn(
        engine
            .shard(&shard(0))
            .expect("a member here")
            .propose(batch(&[b"first"], AckAt::Written)),
    );
    // The task is renewing the lease for the first batch's call.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let second = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"second"], AckAt::Written));
    let refused = first.await.expect("joined");
    let lapsed = "no majority has answered this leader lately, so nothing was written";
    assert_eq!(lost(&refused), lapsed);
    let lease = timers().election_max;
    let took = asked.elapsed();
    assert!(took < lease + lease / 2, "the first answer took {took:?}");
    assert_eq!(lost(&second.await), lapsed);
    cluster.net.cut.lock().clear();
    cluster.stop().await;
}

/// One call takes no batch that would bring it past the byte or the record
/// bound, so batches with no payload are bounded too. A batch past a bound
/// on its own goes alone, and the batch behind it starts the next call.
#[test]
fn a_drain_stops_at_its_bounds() {
    let sized = |records: usize, bytes: usize| Batch {
        expected: None,
        trim: None,
        commit: false,
        records: (0..records)
            .map(|_| Record {
                timestamp_micros: 1,
                payload: Bytes::from(vec![0; bytes]),
                headers: None,
            })
            .collect(),
        ack: AckAt::Written,
        term: None,
        producer: None,
        publisher: None,
    };
    // The batches each drain takes.
    let drains = |batches: Vec<Batch>| {
        let (queue, mut queued) = mpsc::unbounded_channel();
        let mut waiting = Vec::new();
        for batch in batches {
            let (proposal, wait) = split(batch, false).expect("split");
            assert!(queue.send(proposal).is_ok(), "not queued");
            waiting.push(wait);
        }
        let (mut held, mut drains) = (None, Vec::new());
        while let Some(first) = held
            .take()
            .map(|first: Box<_>| *first)
            .or_else(|| queued.try_recv().ok())
        {
            drains.push(drain(first, &mut queued, &mut held).answers.len());
        }
        drains
    };
    let mib = 1 << 20;
    let empty = (0..5).map(|_| sized(DRAIN_RECORDS / 4, 0)).collect();
    assert_eq!(drains(empty), [4, 1]);
    let many = vec![sized(DRAIN_RECORDS + 1, 0), sized(1, 0)];
    assert_eq!(drains(many), [1, 1]);
    let large = vec![sized(1, 3 * mib), sized(1, 3 * mib), sized(1, mib)];
    assert_eq!(drains(large), [1, 2]);
    let huge = vec![sized(1, DRAIN_BYTES + 1), sized(1, 0)];
    assert_eq!(drains(huge), [1, 1]);
}

/// The publish task runs where the group does. A first publisher on a
/// runtime that then ends does not take the task with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_publish_task_outlives_the_first_publishers_runtime() {
    let (mut cluster, _, engine, committed) = led().await;
    let elsewhere = engine.clone();
    let first = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let written = runtime.block_on(async {
            elsewhere
                .shard(&shard(0))
                .expect("a member here")
                .propose(batch(&[b"first"], AckAt::Flushed))
                .await
        });
        drop(runtime);
        written
    });
    let first = first.join().expect("joined").expect("written");
    assert_eq!(first.end, committed + 2);

    let second = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"second"], AckAt::Flushed))
        .await;
    assert_eq!(second.map(|written| written.end), Ok(committed + 3));
    cluster.stop().await;
}

/// A member standing for election may win and append what it was sent,
/// so its publisher is told the batch may still be written. Votes are lost
/// here, so the followers stand and none wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_candidates_publisher_is_told_the_batch_may_still_be_written() {
    let (mut cluster, leader, _, _) = led().await;
    let standing = BROKERS.iter().find(|broker| ***broker != *leader.broker);
    let standing = MemberId::new(*standing.expect("a follower"), 1);
    let engine = RaftEngine::new(cluster.runtime(&standing.broker));
    cluster.net.muted.lock().insert(leader.broker.to_string());
    cluster.net.lose_votes.store(true, Relaxed);

    let electing = "this broker is standing for election, so the batch may still be written";
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "never told while standing"
        );
        eventually(|| (status(&cluster, &standing).role == Role::Candidate).then_some(())).await;
        let told = engine
            .shard(&shard(0))
            .expect("a member here")
            .propose(batch(&[b"standing"], AckAt::Written))
            .await;
        // openraft's refusal can come first, or the member may have
        // stopped standing between the two looks.
        if lost(&told) == electing {
            break;
        }
    }
    cluster.net.lose_votes.store(false, Relaxed);
    cluster.net.muted.lock().clear();
    cluster.stop().await;
}

/// A group whose core stops without being closed, as on a storage error,
/// tells its publisher it stopped. On one thread the publisher looks before
/// the task has made the call.
#[tokio::test]
async fn a_publisher_is_told_when_the_groups_core_stops() {
    let (mut cluster, leader, engine, _) = led().await;
    let member = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    member.raft().shutdown().await.expect("shut down");

    let told = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"x"], AckAt::Flushed))
        .await;
    assert_eq!(lost(&told), "the shard's group stopped");
    drop(member);
    cluster.stop().await;
}

/// The fsync policy places the acknowledgement: only fsync on commit waits
/// for the flush.
#[test]
fn only_fsync_on_commit_waits_for_the_flush() {
    let periodic = FsyncMode::Periodic {
        interval: Duration::from_millis(5),
    };
    assert_eq!(AckAt::for_fsync(&FsyncMode::OnCommit), AckAt::Flushed);
    assert_eq!(AckAt::for_fsync(&periodic), AckAt::Written);
    assert_eq!(AckAt::for_fsync(&FsyncMode::None), AckAt::Written);
}

/// A publisher waiting on a group that is closed is told, without waiting
/// for the group: its core is parked, so nothing else can answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publisher_is_told_when_its_group_stops() {
    let (mut cluster, leader, engine, _) = led().await;
    let runtime = cluster.runtime(&leader.broker);
    let member = runtime.group(&shard(0)).expect("group");
    let (release, parked) = std::sync::mpsc::channel::<()>();
    member
        .raft()
        .external_request(move |_| {
            let _ = parked.recv();
        })
        .await
        .expect("park");

    let held = engine.shard(&shard(0)).expect("a member here");
    let mut waiting = Box::pin(held.propose(batch(&[b"x"], AckAt::Flushed)));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(futures::poll!(&mut waiting).is_pending());

    let closing = tokio::spawn(async move { runtime.close(&shard(0)).await });
    let told = tokio::time::timeout(Duration::from_secs(10), waiting).await;
    assert_eq!(lost(&told.expect("told")), "the shard's group stopped");
    assert!(
        engine.shard(&shard(0)).is_none(),
        "a closing group was found"
    );
    let after = held.propose(batch(&[b"y"], AckAt::Flushed)).await;
    assert!(after.is_err(), "a closing group took a publish");

    release.send(()).expect("release");
    assert!(closing.await.expect("close"));
    cluster.stop().await;
}

/// A group of one has nobody to send an entry to, so nothing but the
/// publish itself can make it busy again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_puts_an_idle_group_back_on_fast_heartbeats() {
    let idle = RuntimeConfig {
        idle_after: Duration::from_secs(1),
        ..timers()
    };
    let (fast, slow) = (idle.heartbeat, idle.idle_heartbeat);
    let millis = |duration: Duration| duration.as_millis() as u64;
    let mut cluster = Cluster::with(idle, true);
    let runtime = cluster.runtime("a");
    let log = open_log(cluster.root.path(), "a", 0, log_config());
    cluster.logs.insert(("a".into(), 0), log.clone());
    runtime.open(group(0), 1, log).await.expect("open");
    let alone = BTreeSet::from([MemberId::new("a", 1)]);
    runtime
        .initialize(&shard(0), alone)
        .await
        .expect("initialize");
    let member = runtime.group(&shard(0)).expect("group");
    eventually(|| (member.status().role == Role::Leader).then_some(())).await;
    eventually(|| (member.leader_gap() == millis(slow)).then_some(())).await;
    // Let a slow check go by, so the next is a whole idle interval away.
    let seen = member.status().ticks;
    eventually(|| (member.status().ticks > seen).then_some(())).await;

    let before = member.status().ticks;
    RaftEngine::new(runtime.clone())
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"record"], AckAt::Flushed))
        .await
        .expect("written");
    assert_eq!(member.leader_gap(), millis(fast));
    // Fast checks are 250 ms apart, so 900 ms holds three. Idle ones are
    // 2 s apart, so it would hold none.
    tokio::time::sleep(Duration::from_millis(900)).await;
    let checks = member.status().ticks - before;
    assert!(checks >= 2, "{checks} checks in 900 ms after a publish");
    drop(member);
    cluster.stop().await;
}

/// Sees whether an append left with a token on a command.
#[derive(Default)]
struct Wire {
    appends: std::sync::atomic::AtomicU32,
    token_sent: AtomicBool,
}

#[async_trait]
impl RaftTransport for Wire {
    async fn send(&self, request: RaftRequest) -> Result<RaftReply, Refused> {
        if let Request::Append(rpc) = &request.body {
            self.appends.fetch_add(1, Relaxed);
            let tokens = rpc.entries.iter().filter(|entry| {
                matches!(&entry.payload, openraft::EntryPayload::Normal(command) if command.written.is_some())
            });
            if tokens.count() > 0 {
                self.token_sent.store(true, Relaxed);
            }
        }
        Err(Refused::Unreachable("only watching".into()))
    }
}

/// A transport inside one process hands a message over as it is. A token
/// that went with it would be resolved by a follower's append.
#[tokio::test]
async fn a_token_does_not_leave_with_an_append() {
    let wire = Arc::new(Wire::default());
    let transport: Arc<dyn RaftTransport> = wire.clone();
    let lease = super::super::lease::Lease::new(timers().lease);
    let reports = Arc::new(super::super::written::Reports::new());
    let router = Router::new(
        transport,
        Arc::new(pace().0),
        Arc::new(lease),
        reports,
        Arc::new(super::super::reach::Reach::new(
            tokio::time::Instant::now(),
            Duration::from_millis(200),
        )),
        Arc::new(super::super::reach::Refusals::new(group(0))),
        0,
        Arc::new(timers().raft(ShardKind::Stream).expect("timers")),
        Arc::default(),
    );
    let (token, written) = WrittenToken::channel();
    let command = Command {
        offset_rule: false,
        packed: 0,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        timestamp_micros: 7,
        payload: Bytes::from_static(b"p"),
        producer: None,
        written: Some(token),
        headers: None,
        publisher: None,
    };
    let leads = LeaderIdOf::<ShardTypes>::new(3, MemberId::new("a", 1));
    let rpc = AppendEntriesRequest::<ShardTypes> {
        vote: <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leads, true),
        prev_log_id: None,
        entries: vec![EntryOf::<ShardTypes>::new_normal(
            LogIdOf::<ShardTypes>::new(3.into(), 0),
            command,
        )],
        leader_commit: None,
    };
    let option = RPCOption::new(Duration::from_secs(1));
    let sent = router
        .append_entries(MemberId::new("b", 1), group(0), rpc, option)
        .await;
    assert!(sent.is_err());
    assert_eq!(wire.appends.load(Relaxed), 1);
    assert!(!wire.token_sent.load(Relaxed), "a token was sent to a peer");
    assert_eq!(written.await, None, "something resolved the token");
}

/// A record no append can carry is refused before it takes an index: once
/// in the log it would be sent and refused forever, and every entry after
/// it with it (#2404). One that fits is proposed.
#[test]
fn a_record_no_append_can_carry_is_refused_before_the_log() {
    use super::super::propose::{Unstamped, split, split_cache};
    use super::super::wire::MAX_RECORD_BYTES;
    let sized = |bytes: usize| {
        let mut sized = batch(&[b"small"], AckAt::Flushed);
        sized.records.push(Record {
            timestamp_micros: 1,
            payload: Bytes::from(vec![7u8; bytes]),
            headers: None,
        });
        sized
    };
    assert!(split(sized(MAX_RECORD_BYTES), false).is_ok());
    let refused = split(sized(MAX_RECORD_BYTES + 1), false).err();
    assert!(
        matches!(refused, Some(CommitError::TooLarge { bytes, max }) if bytes == MAX_RECORD_BYTES + 1 && max == MAX_RECORD_BYTES),
        "{refused:?}"
    );
    // A cache write takes the same bound.
    let expire = |bytes: usize| {
        vec![Unstamped {
            command: super::super::cache::CacheCommand::Expire {
                key: "k".repeat(bytes),
                version: 1,
            },
            ttl: 0,
        }]
    };
    assert!(split_cache(expire(MAX_RECORD_BYTES), false).is_ok());
    assert!(matches!(
        split_cache(expire(MAX_RECORD_BYTES + 1), false).err(),
        Some(CommitError::TooLarge { .. })
    ));
    // Writes that share one entry are bounded together: alone each fits,
    // two of them would not.
    let half = MAX_RECORD_BYTES / 2;
    let two = || [expire(half), expire(half)].concat();
    assert!(split_cache(two(), false).is_ok());
    assert!(split_cache(expire(half), true).is_ok());
    assert!(matches!(
        split_cache(two(), true).err(),
        Some(CommitError::TooLarge { .. })
    ));
}

/// **A record at the limit a front end refuses past is taken whoever its
/// publisher is**, so what one broker lets in no leader refuses.
#[test]
fn a_record_at_the_front_end_limit_fits_with_any_publisher() {
    use super::super::wire::{MAX_HEADERED_BYTES, MAX_RECORD_BYTES};
    let sized = |bytes: usize| {
        let mut sized = batch(&[], AckAt::Flushed);
        sized.publisher = Some(Bytes::from(vec![b'p'; 255]));
        sized.records.push(Record {
            timestamp_micros: 1,
            payload: Bytes::from(vec![7u8; bytes - 100]),
            headers: Some(Bytes::from(vec![8u8; 100])),
        });
        sized
    };
    assert!(split(sized(MAX_HEADERED_BYTES), false).is_ok());
    assert!(matches!(
        split(sized(MAX_HEADERED_BYTES + 1), false).err(),
        Some(CommitError::TooLarge { bytes, .. }) if bytes == MAX_RECORD_BYTES + 1
    ));
}

/// A batch of more records than the offset bucket holds is refused before
/// it is queued: each record takes an offset, and a take past the capacity
/// would leave the bucket deeper in debt than a new leader pays back. Empty
/// records make such a batch small enough for one wire frame.
#[test]
fn a_batch_of_more_records_than_the_bucket_holds_is_refused() {
    use super::super::offset_bucket::{CAPACITY, DEBT};
    use super::super::propose::{MAX_BATCH_RECORDS, within_records};
    assert_eq!(MAX_BATCH_RECORDS as u64, CAPACITY);
    let empty = |count: usize| {
        let mut batch = batch(&[], AckAt::Flushed);
        batch.records = vec![
            Record {
                timestamp_micros: 1,
                payload: Bytes::new(),
                headers: None,
            };
            count
        ];
        batch
    };
    for count in [MAX_BATCH_RECORDS + 1, (CAPACITY + DEBT + 1) as usize] {
        let refused = split(empty(count), false).err();
        assert!(
            matches!(refused, Some(CommitError::TooManyRecords { records, max }) if records == count && max == MAX_BATCH_RECORDS),
            "{count}: {refused:?}"
        );
    }
    assert!(within_records(MAX_BATCH_RECORDS).is_ok());
    assert!(split(empty(DRAIN_RECORDS + 1), false).is_ok());
}

/// **With batch entries, a publish of several records is one command**
/// holding them packed, plain, conditional or numbered as a whole batch. A
/// batch of one and a Kafka producer's records stay an entry per record. A
/// packed batch past one append is refused before it takes an index,
/// though each record would fit alone.
#[test]
fn a_batch_entry_is_one_command_only_where_it_may_be() {
    use super::super::propose::{Sequenced, split};
    use super::super::wire::MAX_RECORD_BYTES;
    let commands = |batch: Batch, whole: bool| {
        let (proposal, _) = split(batch, whole).expect("split");
        proposal
            .commands()
            .iter()
            .map(|command| command.packed)
            .collect::<Vec<_>>()
    };
    let three = || batch(&[b"a", b"b", b"c"], AckAt::Flushed);
    let sequenced = |per_record| Sequenced {
        producer_id: 7,
        sequence: 1,
        per_record,
    };
    assert_eq!(commands(three(), true), [3]);
    assert_eq!(commands(batch(&[b"a"], AckAt::Flushed), true), [0]);
    let conditional = Batch {
        expected: Some(4),
        term: Some(2),
        ..three()
    };
    assert_eq!(commands(conditional, true), [3]);
    let numbered = |producer| Batch {
        producer: Some(producer),
        ..three()
    };
    assert_eq!(commands(numbered(sequenced(false)), true), [3]);
    for whole in [true, false] {
        let kafka = Batch {
            producer: Some(sequenced(true)),
            ..batch(&[b"a", b"b", b"c"], AckAt::Flushed)
        };
        let (proposal, _) = split(kafka, whole).expect("split");
        let sequences: Vec<_> = proposal
            .commands()
            .iter()
            .map(|command| (command.packed, command.producer.map(|mark| mark.sequence)))
            .collect();
        assert_eq!(sequences, [(0, Some(1)), (0, Some(2)), (0, Some(3))]);
    }

    let half = |n: usize| {
        let mut big = batch(&[], AckAt::Flushed);
        big.records = vec![
            Record {
                timestamp_micros: 1,
                payload: Bytes::from(vec![7u8; MAX_RECORD_BYTES / 2]),
                headers: None,
            };
            n
        ];
        big
    };
    assert!(split(half(3), false).is_ok());
    let refused = split(half(3), true).err();
    assert!(
        matches!(refused, Some(CommitError::TooLarge { max, .. }) if max == MAX_RECORD_BYTES),
        "{refused:?}"
    );
}

/// Takes as long as a message's records take on a 1 Gbit/s link.
#[derive(Default)]
struct Gigabit {
    arrived: AtomicBool,
}

#[async_trait]
impl RaftTransport for Gigabit {
    async fn send(&self, request: RaftRequest) -> Result<RaftReply, Refused> {
        let bytes: usize = match &request.body {
            Request::Append(rpc) => rpc
                .entries
                .iter()
                .map(|entry| match &entry.payload {
                    openraft::EntryPayload::Normal(command) => command.payload.len(),
                    _ => 0,
                })
                .sum(),
            _ => 0,
        };
        let on_the_link = Duration::from_micros(bytes as u64 / 125);
        assert!(
            request.deadline >= on_the_link,
            "the follower is told {:?} for {on_the_link:?} of records",
            request.deadline
        );
        tokio::time::sleep(on_the_link).await;
        self.arrived.store(true, Relaxed);
        Err(Refused::Unreachable("arrived".into()))
    }
}

/// openraft gives an append the heartbeat as its deadline. One record that
/// takes longer than that to cross the link would time out the same way on
/// every retry, and the follower would never get past it (#2404).
#[tokio::test(start_paused = true)]
async fn a_record_past_the_heartbeat_gets_the_time_it_needs() {
    let wire = Arc::new(Gigabit::default());
    let transport: Arc<dyn RaftTransport> = wire.clone();
    let lease = super::super::lease::Lease::new(timers().lease);
    let reports = Arc::new(super::super::written::Reports::new());
    let router = Router::new(
        transport,
        Arc::new(pace().0),
        Arc::new(lease),
        reports,
        Arc::new(super::super::reach::Reach::new(
            tokio::time::Instant::now(),
            Duration::from_millis(200),
        )),
        Arc::new(super::super::reach::Refusals::new(group(0))),
        0,
        Arc::new(timers().raft(ShardKind::Stream).expect("timers")),
        Arc::default(),
    );
    // 240 ms on the link, past a 200 ms heartbeat.
    let command = Command {
        offset_rule: false,
        packed: 0,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        timestamp_micros: 7,
        payload: Bytes::from(vec![7u8; 30_000_000]),
        producer: None,
        written: None,
        headers: None,
        publisher: None,
    };
    let leads = LeaderIdOf::<ShardTypes>::new(3, MemberId::new("a", 1));
    let rpc = AppendEntriesRequest::<ShardTypes> {
        vote: <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leads, true),
        prev_log_id: None,
        entries: vec![EntryOf::<ShardTypes>::new_normal(
            LogIdOf::<ShardTypes>::new(3.into(), 0),
            command,
        )],
        leader_commit: None,
    };
    let option = RPCOption::new(Duration::from_millis(200));
    let sent = router
        .append_entries(MemberId::new("b", 1), group(0), rpc, option)
        .await;
    assert!(sent.is_err());
    assert!(
        wire.arrived.load(Relaxed),
        "the append was given up before it crossed the link"
    );
}

/// A group that stops while a call is unanswered drops its responders
/// unanswered. Every batch of the call is told it stopped.
#[test]
fn a_call_cut_short_answers_every_batch_as_stopped() {
    let (first, mut first_told) = oneshot::channel();
    let (second, mut second_told) = oneshot::channel();
    drop(respond(vec![(2, first), (3, second)], false));
    for told in [first_told.try_recv(), second_told.try_recv()] {
        let told = told.expect("told");
        assert!(
            matches!(
                told,
                Err(Unacknowledged {
                    error: CommitError::LeadershipLost { detail, .. },
                    written_end: None,
                }) if detail == "the shard's group stopped"
            ),
            "{told:?}"
        );
    }
}

/// **A batch of one record is answered by its record's responder alone**,
/// with no counter shared behind a lock: that is one lock and two
/// allocations fewer for a lone publish. Its answer is the one a shared
/// count of one would give, and a batch of several still shares one.
#[tokio::test]
async fn a_batch_of_one_record_shares_no_tally() {
    use openraft::raft::ClientWriteResponse;
    use openraft::raft::responder::Responder;
    let (one, one_told) = oneshot::channel();
    let (two, two_told) = oneshot::channel();
    let (dropped, dropped_told) = oneshot::channel();
    let responders = respond(vec![(1, one), (2, two), (1, dropped)], true);
    let shared: Vec<bool> = responders.iter().map(|r| r.shares_a_tally()).collect();
    assert_eq!(shared, [false, true, true, false]);
    let applied = |index| {
        Ok(ClientWriteResponse::<ShardTypes> {
            log_id: LogIdOf::<ShardTypes>::new(3.into(), index),
            data: super::super::types::Applied::of_index(index),
            membership: None,
        })
    };
    let mut responders = responders.into_iter();
    for index in 7..10 {
        let responder = responders.next().expect("a responder");
        responder.on_complete(applied(index));
    }
    drop(responders);
    let span = |first, last| Span {
        first: sent(3, first),
        last: sent(3, last),
    };
    assert_eq!(one_told.await.expect("told"), Ok(span(7, 7)));
    assert_eq!(two_told.await.expect("told"), Ok(span(8, 9)));
    let told = dropped_told.await.expect("told");
    assert!(
        matches!(
            told,
            Err(Unacknowledged {
                error: CommitError::LeadershipLost { detail, .. },
                written_end: None,
            }) if detail == "the shard's group stopped"
        ),
        "{told:?}"
    );
}

/// A batch with a record written and a record not written is told so, not
/// that nothing was written, and the batch behind it gets its own answer.
#[tokio::test]
async fn a_batch_written_in_part_is_told_so() {
    use openraft::error::{ClientWriteError, ForwardToLeader};
    use openraft::raft::ClientWriteResponse;
    use openraft::raft::responder::Responder;
    let applied = |index| {
        let applied = ClientWriteResponse::<ShardTypes> {
            log_id: LogIdOf::<ShardTypes>::new(3.into(), index),
            data: super::super::types::Applied::of_index(index),
            membership: None,
        };
        Ok(applied)
    };
    let refused = || Err(ClientWriteError::ForwardToLeader(ForwardToLeader::empty()));
    let results = [applied(7), refused(), refused(), applied(8)];
    let (first, first_told) = oneshot::channel();
    let (second, second_told) = oneshot::channel();
    let (third, third_told) = oneshot::channel();
    let answers = vec![(2, first), (1, second), (1, third)];
    for (responder, result) in respond(answers, true).into_iter().zip(results) {
        responder.on_complete(result);
    }
    let detail = |told: Result<Span, Unacknowledged>| match told {
        Err(Unacknowledged {
            error: CommitError::LeadershipLost { detail, .. },
            written_end,
        }) => (detail, written_end),
        other => panic!("not an unknown outcome: {other:?}"),
    };
    // The record written is applied, so committed: a reader resuming at it
    // must be sent to the log.
    assert_eq!(
        detail(first_told.await.expect("told")),
        ("only some of the batch's records were written", Some(8))
    );
    assert_eq!(
        detail(second_told.await.expect("told")),
        (
            "this broker does not lead the term the batch was admitted at, so nothing was written",
            None
        )
    );
    let whole = Span {
        first: sent(3, 8),
        last: sent(3, 8),
    };
    assert_eq!(third_told.await.expect("told"), Ok(whole));
}

/// Write `payloads` as the publish task does, the first record at `term`
/// and the rest at a term this member does not lead, and answer them as one
/// batch. It stands in for a batch whose tail a new leader discarded: its
/// first record applied, the rest not.
pub(super) async fn cut_after_first(
    raft: &openraft::Raft<ShardTypes, super::super::machine::Machine>,
    term: u64,
    payloads: &[&'static [u8]],
) -> Result<Span, Unacknowledged> {
    use super::super::propose::write;
    let command = |payload: &&'static [u8]| Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 1_700_000_000,
        payload: Bytes::from_static(payload),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    };
    let (first, rest) = payloads.split_first().expect("a record");
    let (to, told) = oneshot::channel();
    let mut responders = respond(vec![(payloads.len(), to)], true);
    let others = responders.split_off(1);
    let first = write(raft, vec![command(first)], responders, Some(term), None).await;
    first.expect("sent");
    let rest = rest.iter().map(command).collect();
    write(raft, rest, others, Some(term + 1), None)
        .await
        .expect("sent");
    told.await.expect("told")
}

/// Hand `commands` to openraft as the publish task does, each its own
/// batch, and return where each batch's answer comes.
pub(super) async fn write_each(
    raft: &openraft::Raft<ShardTypes, super::super::machine::Machine>,
    commands: Vec<Command>,
    term: Option<u64>,
) -> Vec<oneshot::Receiver<Result<Span, Unacknowledged>>> {
    let (answers, told): (Vec<_>, Vec<_>) = commands
        .iter()
        .map(|_| {
            let (to, told) = oneshot::channel();
            ((1, to), told)
        })
        .unzip();
    let responders = respond(answers, term.is_some());
    let sent = super::super::propose::write(raft, commands, responders, term, None).await;
    sent.expect("running");
    told
}

/// **A batch cut part way is told how far it was written.** Its first
/// record is appended and commits, the rest are refused. The publisher is
/// told only some of the batch was written, and where it ends, so readers
/// resuming at the record are sent to the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_cut_part_way_is_told_how_far_it_was_written() {
    let (mut cluster, leader, _engine, committed) = led().await;
    let term = status(&cluster, &leader).term;
    let member = cluster.runtime(&leader.broker).group(&shard(0));
    let member = member.expect("group");

    let told = cut_after_first(member.raft(), term, &[b"in", b"out 0", b"out 1"]).await;
    let cut = Unacknowledged {
        error: CommitError::LeadershipLost {
            what: "write",
            detail: "only some of the batch's records were written",
        },
        written_end: Some(committed + 2),
    };
    assert_eq!(told, Err(cut));
    cluster.committed_everywhere(0, committed + 1).await;
    for broker in BROKERS {
        let held = payloads(&cluster, broker, committed + 1).await;
        assert_eq!(held, [Bytes::from_static(b"in")], "{broker}");
    }
    cluster.stop().await;
}

/// **A term-bound drain lands as one run.** The publish task hands openraft
/// a drain as one write, so another writer's records, at the same term,
/// cannot land between its records and turn the batch into one that is not
/// where it was proposed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_term_bound_drain_lands_as_one_run_beside_another_writer() {
    const RECORDS: u64 = 512;
    let (mut cluster, leader, _engine, _committed) = led().await;
    let term = status(&cluster, &leader).term;
    let member = cluster.runtime(&leader.broker).group(&shard(0));
    let raft = member.expect("group").raft().clone();
    let command = |payload: &'static [u8]| Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 1_700_000_000,
        payload: Bytes::from_static(payload),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    };

    // The writers run only while the drain is handed over, which is when a
    // record of theirs could get between two of its records. Stopping them
    // before the drain's answers are awaited keeps the backlog small.
    let stop = Arc::new(AtomicBool::new(false));
    let sent = Arc::new(AtomicU64::new(0));
    let others: Vec<_> = (0..3)
        .map(|_| {
            let (raft, stop, sent) = (raft.clone(), Arc::clone(&stop), Arc::clone(&sent));
            tokio::spawn(async move {
                while !stop.load(Relaxed) {
                    drop(write_each(&raft, vec![command(b"other")], Some(term)).await);
                    sent.fetch_add(1, Relaxed);
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();
    while sent.load(Relaxed) < 300 {
        tokio::task::yield_now().await;
    }
    let ours = (0..RECORDS).map(|_| command(b"ours")).collect();
    let told = write_each(&raft, ours, Some(term)).await;
    stop.store(true, Relaxed);
    for other in others {
        other.await.expect("writer");
    }
    let mut indexes = Vec::new();
    for told in told {
        let span = told.await.expect("told").expect("applied");
        indexes.push(span.first.point.index);
    }
    assert_eq!(indexes.len() as u64, RECORDS);
    let gap = indexes
        .windows(2)
        .find(|pair| pair[1] != Index::new(pair[0].get() + 1));
    assert_eq!(gap, None, "another writer's record landed inside the drain");
    cluster.stop().await;
}

/// A batch the tokens report written may still commit after its
/// publisher is told otherwise. The error says where it ends.
#[tokio::test]
async fn a_batch_known_written_says_where_it_ends() {
    let mut unwritten = waiting(AckAt::Flushed);
    unwritten.leading.send_replace((false, TERM));
    let told = unwritten.reached().expect("told");
    assert_eq!(told.expect_err("not acknowledged").written_end, None);

    let mut unflushed = waiting(AckAt::Flushed);
    unflushed.written(at(TERM, 5), at(TERM, 7));
    unflushed.leading.send_replace((false, TERM));
    let told = unflushed.reached().expect("told");
    assert_eq!(told.expect_err("not acknowledged").written_end, Some(8));
}

/// One call names one term, so a batch admitted at another starts the next
/// call. It keeps its place.
#[test]
fn a_drain_takes_batches_admitted_at_one_term() {
    let (queue, mut queued) = mpsc::unbounded_channel();
    let mut waiting = Vec::new();
    for term in [Some(4), Some(4), Some(5), None, None] {
        let one = Batch {
            term,
            producer: None,
            ..batch(&[b"r"], AckAt::Written)
        };
        let (proposal, wait) = split(one, false).expect("split");
        assert!(queue.send(proposal).is_ok(), "not queued");
        waiting.push(wait);
    }
    let (mut held, mut drains) = (None, Vec::new());
    while let Some(first) = held
        .take()
        .map(|first: Box<_>| *first)
        .or_else(|| queued.try_recv().ok())
    {
        let drain = drain(first, &mut queued, &mut held);
        drains.push((drain.term, drain.answers.len()));
    }
    assert_eq!(drains, [(Some(4), 2), (Some(5), 1), (None, 2)]);
}

/// **Until the fleet finalizes batch entries, a conditional or idempotent
/// batch of several records is refused with nothing written**, since an
/// entry per record could commit only some of them. A plain batch still
/// goes as an entry per record with no mark, and a batch of one is taken.
#[test]
fn a_conditional_or_idempotent_batch_is_refused_without_batch_entries() {
    use super::super::propose::{Sequenced, split};
    let two = || batch(&[b"a", b"b"], AckAt::Flushed);
    let producer = Sequenced {
        producer_id: 7,
        sequence: 1,
        per_record: false,
    };
    let conditional = Batch {
        expected: Some(4),
        term: Some(2),
        ..two()
    };
    let idempotent = Batch {
        producer: Some(producer),
        ..two()
    };
    for refused in [conditional, idempotent] {
        let refused = split(refused, false).err();
        assert!(
            matches!(
                &refused,
                Some(CommitError::NotAppended { detail, .. })
                    if detail.contains("raft_batch_entries")
                        && detail.contains("nothing was written")
            ),
            "{refused:?}"
        );
    }

    let (proposal, _) = split(two(), false).expect("split");
    let commands = proposal.commands();
    assert_eq!(commands.len(), 2);
    for command in commands {
        assert_eq!(command.packed, 0);
        assert_eq!(command.producer, None);
        assert_eq!(command.expected, None);
        assert_eq!(
            ShardCodec.encode_data(command).expect("encode").mark,
            felix_storage::log::RecordMark::None
        );
    }
    let one_conditional = Batch {
        expected: Some(4),
        term: Some(2),
        ..batch(&[b"a"], AckAt::Flushed)
    };
    assert!(split(one_conditional, false).is_ok());
    let one_idempotent = Batch {
        producer: Some(producer),
        ..batch(&[b"a"], AckAt::Flushed)
    };
    assert!(split(one_idempotent, false).is_ok());
}

/// **A conditional batch is a call of its own.** openraft checks its
/// precondition once per call, before the call's first entry. Behind a
/// plain batch it would be checked too early and land past its offset;
/// ahead of one, a mismatch would refuse the plain batch with it.
/// Backs `FelixRaftCondPreconditionMerged.cfg`, the broken twin of
/// `CondKeptAtExpected`.
#[test]
fn a_conditional_batch_is_drained_alone() {
    let (queue, mut queued) = mpsc::unbounded_channel();
    let mut waiting = Vec::new();
    for expected in [None, None, Some(7), None, Some(8), Some(9), None] {
        let one = Batch {
            term: Some(4),
            producer: None,
            expected,
            ..batch(&[b"r"], AckAt::Written)
        };
        let (proposal, wait) = split(one, false).expect("split");
        assert!(queue.send(proposal).is_ok(), "not queued");
        waiting.push(wait);
    }
    let (mut held, mut drains) = (None, Vec::new());
    while let Some(first) = held
        .take()
        .map(|first: Box<_>| *first)
        .or_else(|| queued.try_recv().ok())
    {
        let drain = drain(first, &mut queued, &mut held);
        drains.push((drain.expected, drain.answers.len()));
    }
    assert_eq!(
        drains,
        [
            (None, 2),
            (Some(7), 1),
            (None, 1),
            (Some(8), 1),
            (Some(9), 1),
            (None, 1)
        ]
    );
}

/// **A conditional batch names the term it is sent at.** With none, the
/// precondition has no log id to expect, so nothing is proposed.
#[test]
fn a_conditional_batch_with_no_term_is_not_proposed() {
    let one = Batch {
        term: None,
        producer: None,
        expected: Some(3),
        ..batch(&[b"r"], AckAt::Written)
    };
    let refused = split(one, false).err().expect("refused");
    assert!(
        matches!(
            Unacknowledged::from(refused).told(),
            CommitError::NotAppended { .. }
        ),
        "nothing was written"
    );
}

/// The log id a conditional batch expects is the entry right before its
/// offset, in the term it is sent at. Offset 0 has none, and expects a
/// term no leader has, so it never matches.
#[test]
fn a_conditional_batch_expects_the_entry_before_its_offset() {
    let at = |term: u64, index: u64| LogIdOf::<ShardTypes>::new(term.into(), index);
    assert_eq!(expected_last(4, 12, (Index::new(12), 12)), at(4, 11));
    assert_eq!(expected_last(4, 0, (Index::new(0), 0)), at(0, 0));
}

/// **An offset no log reaches expects nothing, and the propose task lives.**
/// Past the offset-rule marker a log's next index can run ahead of its next
/// offset, so counting up to `u64::MAX` from the index overflows.
#[test]
fn an_offset_past_any_log_expects_no_entry() {
    let at = |term: u64, index: u64| LogIdOf::<ShardTypes>::new(term.into(), index);
    assert_eq!(expected_last(4, u64::MAX, (Index::new(12), 9)), at(0, 0));
    assert_eq!(
        expected_last(4, u64::MAX, (Index::new(12), 12)),
        at(4, u64::MAX - 1)
    );
}

/// **A batch admitted at one term is not written in the next.** The broker
/// is elected again between the caller's look and the proposal. Written at
/// the new term, the batch would commit while its publisher is told it
/// failed, and a retry would write it twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_admitted_at_an_earlier_term_is_not_written() {
    let (mut cluster, leader, engine, committed) = led().await;
    let open = || engine.shard(&shard(0)).expect("a member here").open_term();
    let earlier = eventually(open).await;

    // Another member leads for a while and commits a record.
    let old = leader.broker.to_string();
    cluster.net.muted.lock().insert(old.clone());
    cluster.net.cut.lock().insert(old);
    let between = cluster.write(0, b"between").await;
    cluster.net.muted.lock().clear();
    cluster.net.cut.lock().clear();
    eventually(|| (engine.shard(&shard(0))?.read_bound() > between).then_some(())).await;

    // Stand until this broker has the shard open again, in a later term.
    let member = cluster.runtime(&leader.broker).group(&shard(0));
    let member = member.expect("group");
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while open().is_none_or(|term| term <= earlier) {
        assert!(tokio::time::Instant::now() < deadline, "never led again");
        member.raft().trigger().elect(false).await.expect("elect");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    let stale = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(admitted(earlier, &[b"stale 0", b"stale 1"]));
    assert_eq!(
        lost(&stale.await),
        "this broker does not lead the term the batch was admitted at, so nothing was written"
    );

    // A batch admitted now is written, unless the term moves again.
    let written = loop {
        assert!(tokio::time::Instant::now() < deadline, "never written");
        let Some(term) = open() else {
            tokio::time::sleep(Duration::from_millis(20)).await;
            continue;
        };
        let current = admitted(term, &[b"current 0", b"current 1", b"current 2"]);
        match engine
            .shard(&shard(0))
            .expect("a member here")
            .propose(current)
            .await
        {
            Ok(written) => {
                assert_eq!(written.generation, term);
                break written;
            }
            Err(_) => assert_ne!(open(), Some(term), "refused at its own term"),
        }
    };
    cluster.committed_everywhere(0, written.end - 1).await;
    for broker in BROKERS {
        let held = payloads(&cluster, broker, committed + 1).await;
        assert!(
            !held.iter().any(|payload| payload.starts_with(b"stale")),
            "{broker} holds the stale batch: {held:?}"
        );
    }
    cluster.stop().await;
}

type Token = Pin<Box<dyn Future<Output = Option<WrittenPoint>> + Send>>;

/// Whether the member leads, and at which term, as a test says.
struct Told(watch::Receiver<(bool, u64)>);

impl Leading for Told {
    async fn lost(&mut self, term: Option<u64>) -> Lost {
        let lost = |&(leads, at): &(bool, u64)| !leads || term.is_some_and(|term| term != at);
        let _ = self.0.wait_for(lost).await;
        Lost::Deposed
    }
}

/// One publisher's wait with every signal in the test's hands.
struct Signals {
    first: Option<oneshot::Sender<WrittenPoint>>,
    last: Option<oneshot::Sender<WrittenPoint>>,
    answer: Option<oneshot::Sender<Result<Span, Unacknowledged>>>,
    positions: watch::Sender<LogPositions>,
    flushes: Queue<(u64, Index)>,
    leading: watch::Sender<(bool, u64)>,
    stop: CancellationToken,
    wait: Pin<Box<dyn Future<Output = Result<Written, Unacknowledged>> + Send>>,
}

const TERM: u64 = 3;

/// What a token resolves to: an entry takes one offset until a later change.
fn sent(term: u64, index: u64) -> WrittenPoint {
    WrittenPoint {
        point: LogPoint {
            term,
            index: Index::new(index),
        },
        base_offset: index,
        next_offset: index + 1,
    }
}

fn at(term: u64, index: u64) -> LogPoint {
    LogPoint {
        term,
        index: Index::new(index),
    }
}

/// A batch of three records, expected at indexes 5 to 7 of term 3.
fn waiting(ack: AckAt) -> Signals {
    waiting_on(ack, Heard::Written)
}

fn waiting_on(ack: AckAt, heard: Heard) -> Signals {
    let token = || {
        let (resolve, written) = oneshot::channel::<WrittenPoint>();
        let written: Token = Box::pin(async move { written.await.ok() });
        (resolve, written)
    };
    let ((first, first_at), (last, last_at)) = (token(), token());
    let (answer, answered) = oneshot::channel();
    let (positions, flushed) = watch::channel(LogPositions::default());
    let flushes = Queue::new();
    let flush_waiters = flushes.waiters();
    let (leading, leads) = watch::channel((true, TERM));
    let stop = CancellationToken::new();
    let waiting = Waiting {
        ack,
        heard,
        records: 3,
        first: Some(first_at),
        last: last_at,
        answer: answered,
    };
    Signals {
        first: Some(first),
        last: Some(last),
        answer: Some(answer),
        positions,
        flushes,
        leading,
        stop: stop.clone(),
        wait: Box::pin(acknowledged(
            waiting,
            flushed,
            flush_waiters,
            Told(leads),
            stop,
        )),
    }
}

impl Signals {
    fn written(&mut self, first: LogPoint, last: LogPoint) {
        // An entry takes one offset until a later change.
        let point = |point: LogPoint| WrittenPoint {
            point,
            base_offset: point.index.get(),
            next_offset: point.index.get() + 1,
        };
        self.first
            .take()
            .expect("once")
            .send(point(first))
            .expect("sent");
        self.last
            .take()
            .expect("once")
            .send(point(last))
            .expect("sent");
    }

    fn flushed(&self, flushed: LogPoint) {
        self.positions.send_modify(|at| at.flushed = Some(flushed));
        self.flushes
            .advance(Some((flushed.term, Index::new(flushed.index.get()))));
    }

    /// What the wait has answered, if it has.
    fn now(&mut self) -> Option<Result<Written, CommitError>> {
        let told = self.reached()?;
        Some(told.map_err(|unacked| unacked.error))
    }

    /// [`Self::now`], with how far the batch is known written.
    fn reached(&mut self) -> Option<Result<Written, Unacknowledged>> {
        self.wait.as_mut().now_or_never()
    }
}

const LANDED: Written = Written {
    first: 5,
    end: 8,
    generation: TERM,
    index: Some(7),
};

/// A stream that does not fsync on commit acknowledges once written.
#[tokio::test]
async fn a_written_ack_does_not_wait_for_the_flush() {
    let mut signals = waiting(AckAt::Written);
    assert_eq!(signals.now(), None);
    signals.written(at(TERM, 5), at(TERM, 7));
    assert_eq!(signals.now(), Some(Ok(LANDED)));
}

/// A stream that fsyncs on commit waits until the flush covers its last
/// record.
#[tokio::test]
async fn a_flushed_ack_waits_for_the_fsync() {
    let mut signals = waiting(AckAt::Flushed);
    signals.written(at(TERM, 5), at(TERM, 7));
    assert_eq!(signals.now(), None);
    signals.flushed(at(TERM, 6));
    assert_eq!(signals.now(), None);
    signals.flushed(at(TERM, 7));
    assert_eq!(signals.now(), Some(Ok(LANDED)));
}

/// openraft answers when the batch is applied, which is committed. That
/// ends either wait, with the indexes openraft gave.
#[tokio::test]
async fn a_committed_batch_is_acknowledged_whatever_its_log_says() {
    for ack in [AckAt::Written, AckAt::Flushed] {
        let mut signals = waiting(ack);
        if ack == AckAt::Flushed {
            signals.written(at(TERM, 5), at(TERM, 7));
        }
        assert_eq!(signals.now(), None);
        let applied = Span {
            first: sent(TERM, 5),
            last: sent(TERM, 7),
        };
        let _ = signals.answer.take().expect("once").send(Ok(applied));
        assert_eq!(signals.now(), Some(Ok(LANDED)), "{ack:?}");
    }
}

/// A publisher that waits for the commit anyway is woken by openraft's
/// answer, not by the write before it.
#[tokio::test]
async fn a_publisher_heard_at_the_apply_is_not_woken_by_the_write() {
    let mut signals = waiting_on(AckAt::Written, Heard::Applied);
    signals.written(at(TERM, 5), at(TERM, 7));
    assert_eq!(signals.now(), None);
    let applied = Span {
        first: sent(TERM, 5),
        last: sent(TERM, 7),
    };
    let _ = signals.answer.take().expect("once").send(Ok(applied));
    assert_eq!(signals.now(), Some(Ok(LANDED)));
}

/// Without an answer, a member that stops leading says what the write
/// says, as a publisher woken by the write is told: written, so the
/// commit wait goes on, or not known to be written.
#[tokio::test]
async fn a_publisher_heard_at_the_apply_falls_back_to_the_write() {
    let mut written = waiting_on(AckAt::Written, Heard::Applied);
    written.written(at(TERM, 5), at(TERM, 7));
    written.leading.send_replace((false, TERM));
    assert_eq!(written.now(), Some(Ok(LANDED)));

    let mut unwritten = waiting_on(AckAt::Written, Heard::Applied);
    unwritten.leading.send_replace((false, TERM));
    let told = unwritten.reached().expect("answered").expect_err("not led");
    assert_eq!(told.written_end, None);
}

/// openraft's refusal ends the wait while the token is still out, and
/// after it resolved.
#[tokio::test]
async fn a_refusal_ends_the_wait() {
    let refusal = CommitError::LeadershipLost {
        what: "write",
        detail: "refused",
    };
    for after_written in [false, true] {
        let mut signals = waiting(AckAt::Flushed);
        if after_written {
            signals.written(at(TERM, 5), at(TERM, 7));
        }
        assert_eq!(signals.now(), None);
        let answer = signals.answer.take().expect("once");
        let _ = answer.send(Err(refusal.clone().into()));
        assert_eq!(signals.now(), Some(Err(refusal.clone())));
    }
}

/// A token has no bound of its own. A publisher whose leader is deposed
/// stops waiting for it, and for the flush after it.
#[tokio::test]
async fn a_deposed_leaders_publisher_stops_waiting() {
    let mut unwritten = waiting(AckAt::Written);
    assert_eq!(unwritten.now(), None);
    unwritten.leading.send_replace((false, TERM));
    let told = unwritten.now().expect("told");
    assert_eq!(lost(&told), "this broker does not lead the shard");

    // Leading again, at a later term: not the leader that wrote the batch.
    let mut unflushed = waiting(AckAt::Flushed);
    unflushed.written(at(TERM, 5), at(TERM, 7));
    assert_eq!(unflushed.now(), None);
    unflushed.leading.send_replace((true, TERM + 1));
    let told = unflushed.now().expect("told");
    assert_eq!(lost(&told), "this broker does not lead the shard");
}

/// A flush under a later term is another leader's. Whether the batch is
/// still under it is not known, so it is not acknowledged.
#[tokio::test]
async fn a_later_terms_flush_acknowledges_nothing() {
    let mut signals = waiting(AckAt::Flushed);
    signals.written(at(TERM, 5), at(TERM, 7));
    signals.flushed(at(TERM + 1, 9));
    let told = signals.now().expect("told");
    assert_eq!(lost(&told), "this broker does not lead the shard");
}

/// Stopping the group ends both waits.
#[tokio::test]
async fn a_stopped_groups_publisher_stops_waiting() {
    for after_written in [false, true] {
        let mut signals = waiting(AckAt::Flushed);
        if after_written {
            signals.written(at(TERM, 5), at(TERM, 7));
        }
        assert_eq!(signals.now(), None);
        signals.stop.cancel();
        let told = signals.now().expect("told");
        assert_eq!(lost(&told), "the shard's group stopped");
    }
}

/// A token that resolves as not written, and tokens that do not name one
/// run of the batch's length, wait for openraft's answer. Nothing is
/// guessed from the one index that is known, beyond that it was written.
#[tokio::test]
async fn a_batch_not_reported_whole_is_an_unknown_outcome() {
    // Not reported written: openraft's answer says why.
    let mut dropped = waiting(AckAt::Written);
    dropped.first.take();
    dropped
        .last
        .take()
        .expect("once")
        .send(sent(TERM, 7))
        .expect("sent");
    assert_eq!(dropped.now(), None);
    let refusal = CommitError::LeadershipLost {
        what: "write",
        detail: "refused",
    };
    let answer = dropped.answer.take().expect("once");
    let _ = answer.send(Err(refusal.clone().into()));
    assert_eq!(dropped.now(), Some(Err(refusal.clone())));

    for (first, last) in [
        (at(TERM, 4), at(TERM, 7)),
        (at(TERM, 6), at(TERM, 7)),
        (at(TERM - 1, 5), at(TERM, 7)),
        (at(TERM, 7), at(TERM, 5)),
    ] {
        let mut signals = waiting(AckAt::Written);
        signals.written(first, last);
        assert_eq!(signals.now(), None, "{first:?} {last:?}");
        let answer = signals.answer.take().expect("once");
        let _ = answer.send(Err(refusal.clone().into()));
        let told = signals.reached().expect("told");
        let told = told.expect_err("not acknowledged");
        assert_eq!(told.error, refusal, "{first:?} {last:?}");
        assert_eq!(told.written_end, Some(8), "{first:?} {last:?}");
    }
}

/// A lapsed lease can refuse a record between two it keeps. The tokens
/// then name two adjacent records of a three-record batch, and the
/// publisher must hear openraft's answer of how far the batch was
/// written, not that nothing was (#2453).
#[tokio::test]
async fn a_batch_cut_in_the_middle_is_told_how_far_it_was_written() {
    let in_part = |end| Unacknowledged {
        error: CommitError::LeadershipLost {
            what: "write",
            detail: "only some of the batch's records were written",
        },
        written_end: Some(end),
    };
    for ack in [AckAt::Written, AckAt::Flushed] {
        let mut signals = waiting(ack);
        signals.written(at(TERM, 5), at(TERM, 6));
        assert_eq!(signals.reached(), None, "{ack:?}");
        let answer = signals.answer.take().expect("once");
        let _ = answer.send(Err(in_part(7)));
        let told = signals.reached().expect("told");
        assert_eq!(told, Err(in_part(7)), "{ack:?}");
    }

    // First refused, last written: the first token never resolves.
    let mut signals = waiting(AckAt::Written);
    signals.first.take();
    let last = signals.last.take().expect("once");
    last.send(sent(TERM, 5)).expect("sent");
    assert_eq!(signals.reached(), None);
    let answer = signals.answer.take().expect("once");
    let _ = answer.send(Err(in_part(6)));
    assert_eq!(signals.reached(), Some(Err(in_part(6))));
}

/// Only a refusal openraft made before appending, with nothing of the batch
/// known written, is told as not appended. A shape refusal stays what it
/// was, and so does a refusal once part of the batch is known written.
#[test]
fn only_an_unappended_refusal_is_told_as_not_appended() {
    use super::super::propose::{Unacknowledged, lost};

    let told = |detail: &'static str, written_end: Option<u64>| {
        Unacknowledged {
            error: lost(detail),
            written_end,
        }
        .told()
    };
    let lease = "no majority has answered this leader lately, so nothing was written";
    let term =
        "this broker does not lead the term the batch was admitted at, so nothing was written";
    for detail in [lease, term] {
        assert_eq!(
            told(detail, None),
            CommitError::NotAppended {
                what: "write",
                detail
            }
        );
        assert_eq!(told(detail, Some(4)), lost(detail));
    }
    for detail in [
        "a conditional publish or a trim cannot carry a producer, and a trim or a commit is one record, so nothing was written",
        "the batch was written at a later term than it was admitted at",
        "this broker does not lead the shard",
    ] {
        assert_eq!(told(detail, None), lost(detail));
    }
}

/// A batch's end is the offset its last entry's token reported, and its
/// first the base its first entry's token reported, not numbers worked out
/// from the entries' indexes.
#[test]
fn a_written_batch_ends_at_the_offset_its_last_entry_reported() {
    let at = |index, base_offset, next_offset| WrittenPoint {
        point: LogPoint { term: 3, index },
        base_offset,
        next_offset,
    };
    let span = Span {
        first: at(Index::new(10), 39, 40),
        last: at(Index::new(11), 89, 90),
    };
    let written = span.written(2).expect("one run");
    assert_eq!(written.first, 39);
    assert_eq!(written.end, 90);
    assert_eq!(written.generation, 3);
}

/// **An applied write's offsets are where the state machine says the entry
/// starts and ends, not its index.** Entry 9 here takes no offset at 4, as
/// a trim past the offset-rule marker does.
#[tokio::test]
async fn an_applied_write_ends_where_the_machine_says() {
    use openraft::raft::ClientWriteResponse;
    use openraft::raft::responder::Responder;
    let (one, told) = oneshot::channel();
    let responder = respond(vec![(1, one)], true)
        .into_iter()
        .next()
        .expect("a responder");
    responder.on_complete(Ok(ClientWriteResponse::<ShardTypes> {
        log_id: LogIdOf::<ShardTypes>::new(3.into(), 9),
        data: super::super::types::Applied { base: 4, end: 4 },
        membership: None,
    }));
    let ends = WrittenPoint {
        point: at(3, 9),
        base_offset: 4,
        next_offset: 4,
    };
    assert_eq!(
        told.await.expect("told"),
        Ok(Span {
            first: ends,
            last: ends,
        })
    );
}

/// **A new leader's first publish waits on its offset bucket**, which
/// starts in debt by what a predecessor may have left unpaid. Started
/// empty, a leader change would forgive that debt and add it to the burst
/// the restore time line has to cover.
#[tokio::test]
async fn a_new_leaders_first_publish_waits_on_its_offset_bucket() {
    let (mut cluster, leader, engine, _) = led().await;
    let member = cluster.runtime(&leader.broker).group(&shard(0));
    let member = member.expect("group");
    assert_eq!(member.offsets_paced(), 0);
    let written = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(&[b"one"], AckAt::Flushed))
        .await;
    assert!(written.is_ok(), "{written:?}");
    assert!(member.offsets_paced() >= 1);
    cluster.stop().await;
}
