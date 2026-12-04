//! A planned move carries the state that rides a shard: its consumer groups'
//! positions and dead letters, and its cache's counters.
//!
//! Those logs are shipped beside the shard's own log, and the control plane
//! cuts over on the leader's drained report. So the report must wait for them
//! too: a dead letter left behind is a record the new leader's group skips,
//! and a counter add left behind is an acknowledged add gone from the sum.
//!
//! Run with `cargo test -p felix-cluster --test queues handoff::`.
use std::collections::HashSet;
use std::time::Duration;

use felix_cluster::{CacheSpec, Cluster, ClusterConfig, StreamSpec, wait};
use serial_test::serial;

const STREAM: &str = "jobs";
const CACHE: &str = "tallies";
const GROUP: &str = "workers";
const COUNTER: &str = "hits";

/// **A move off a live leader loses no group state and no counter add.** Group
/// acks and counter adds keep arriving while placement stages, fences and cuts
/// the shards over, so the last of them land right before the fence. On the
/// new owner no acknowledged record comes back, the dead-letter list is the
/// one the old leader had, and the counter is the sum of every acknowledged
/// add.
#[tokio::test]
#[serial]
async fn a_moved_shard_keeps_its_group_state_and_counters() {
    let mut cluster = Cluster::start(ClusterConfig {
        nodes: 1,
        streams: vec![StreamSpec::new(STREAM, 1)],
        caches: vec![CacheSpec::new(CACHE, 1)],
        ..Default::default()
    })
    .await
    .expect("start cluster");
    let first = cluster.node_ids()[0].clone();

    wait::until(
        Duration::from_secs(30),
        "the first publish to land",
        || async {
            cluster
                .publish_via(&first, STREAM, b"poison".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("publish");
    for i in 0..40 {
        cluster
            .publish_via(&first, STREAM, format!("job-{i}").into_bytes())
            .await
            .expect("publish");
    }

    // Give the first record up. Everything else claimed on the way is
    // acknowledged, so the group's position moves too.
    let mut acked: HashSet<u64> = HashSet::new();
    let mut rounds = 0;
    let poison = loop {
        rounds += 1;
        assert!(rounds <= 20, "the record was never dead-lettered");
        let claimed = cluster
            .group_poll_records_via(&first, STREAM, 0, GROUP, 5)
            .await
            .expect("poll");
        for record in claimed {
            if record.payload.as_ref() == b"poison" {
                cluster
                    .group_nack_via(&first, STREAM, 0, GROUP, &record)
                    .await
                    .expect("nack");
            } else {
                cluster
                    .group_ack_via(&first, STREAM, 0, GROUP, record.offset)
                    .await
                    .expect("ack");
                acked.insert(record.offset);
            }
        }
        let dead = cluster
            .group_dead_letters_via(&first, STREAM, 0, GROUP)
            .await
            .expect("dead letters");
        if let [offset] = dead[..] {
            break offset;
        }
    };
    let dead_before = cluster
        .group_dead_letters_via(&first, STREAM, 0, GROUP)
        .await
        .expect("dead letters");
    assert_eq!(dead_before, vec![poison]);

    let mut added: i64 = 0;
    // An add that failed may still have landed (a timeout after the write),
    // so the sum is checked against both bounds.
    let mut unknown: i64 = 0;
    for _ in 0..10 {
        cluster
            .counter_add_via(&first, CACHE, COUNTER, 1)
            .await
            .expect("counter add");
        added += 1;
    }

    let joined = cluster.add_node().await.expect("add a broker");
    cluster.drain_node(&first).await.expect("drain");

    // Keep writing between placement steps, through the old leader, until it
    // leads nothing. Writes refused once the fence closes are fine; the ones
    // acknowledged before it are the ones the move has to carry.
    let deadline = tokio::time::Instant::now() + wait::budget(Duration::from_secs(120));
    loop {
        cluster.place_shards_moving().await;
        match cluster.counter_add_via(&first, CACHE, COUNTER, 1).await {
            Ok(_) => added += 1,
            Err(_) => unknown += 1,
        }
        if let Ok(claimed) = cluster
            .group_poll_records_via(&first, STREAM, 0, GROUP, 1)
            .await
        {
            for record in claimed {
                if cluster
                    .group_ack_via(&first, STREAM, 0, GROUP, record.offset)
                    .await
                    .is_ok()
                {
                    acked.insert(record.offset);
                }
            }
        }
        let owners = cluster.shard_owners().await.expect("owners");
        if owners.values().all(|leader| *leader == joined) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the shards never moved off {first}: {owners:?}"
        );
    }

    // Named owner and serving are different moments.
    let listed = wait::until(
        Duration::from_secs(30),
        "the new owner to serve the group",
        || async {
            cluster
                .group_dead_letters_via(&joined, STREAM, 0, GROUP)
                .await
                .is_ok()
        },
    )
    .await;
    assert!(listed.is_ok(), "{joined} never served the group");
    assert_eq!(
        cluster
            .group_dead_letters_via(&joined, STREAM, 0, GROUP)
            .await
            .expect("dead letters on the new owner"),
        dead_before,
        "the dead-letter list changed across the move",
    );

    let mut delivered = Vec::new();
    loop {
        let claimed = cluster
            .group_poll_records_via(&joined, STREAM, 0, GROUP, 100)
            .await
            .expect("poll the new owner");
        if claimed.is_empty() {
            break;
        }
        for record in claimed {
            cluster
                .group_ack_via(&joined, STREAM, 0, GROUP, record.offset)
                .await
                .expect("ack on the new owner");
            delivered.push(record.offset);
        }
    }
    let redelivered: Vec<u64> = delivered
        .iter()
        .copied()
        .filter(|offset| acked.contains(offset) || *offset == poison)
        .collect();
    assert!(
        redelivered.is_empty(),
        "the new owner handed out records the group had finished: {redelivered:?}",
    );

    let sum = cluster
        .counter_get_via(&joined, CACHE, COUNTER)
        .await
        .expect("counter on the new owner")
        .unwrap_or(0);
    assert!(
        (added..=added + unknown).contains(&sum),
        "the counter reads {sum}, but {added} adds were acknowledged ({unknown} unanswered)",
    );
    cluster.shutdown().await;
}

/// Poll and ack through `via` until it has nothing left, once it serves the
/// group. Every offset it hands out is checked against `acked` first.
async fn finish_via(cluster: &Cluster, via: &str, acked: &mut HashSet<u64>) -> usize {
    let mut finished = 0;
    let deadline = tokio::time::Instant::now() + wait::budget(Duration::from_secs(30));
    loop {
        let claimed = match cluster
            .group_poll_records_via(via, STREAM, 0, GROUP, 10)
            .await
        {
            Ok(claimed) => claimed,
            // Named owner and serving are different moments.
            Err(err) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{via} never served the group: {err:#}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        if claimed.is_empty() {
            return finished;
        }
        for record in claimed {
            assert!(
                !acked.contains(&record.offset),
                "{via} handed out offset {} after the group acked it",
                record.offset,
            );
            // A leader change or membership change can hold the ack past its
            // wait; the broker answers that "retry", and the ack is not lost.
            let ack_by = tokio::time::Instant::now() + wait::budget(Duration::from_secs(30));
            loop {
                match cluster
                    .group_ack_via(via, STREAM, 0, GROUP, record.offset)
                    .await
                {
                    Ok(()) => break,
                    Err(err)
                        if format!("{err:#}").contains("; retry")
                            && tokio::time::Instant::now() < ack_by =>
                    {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(err) => panic!("ack: {err:#}"),
                }
            }
            acked.insert(record.offset);
            finished += 1;
        }
    }
}

/// Move the stream's shard to `to` by hand and wait for the cut-over.
async fn move_to(cluster: &Cluster, to: &str) {
    cluster.start_move(STREAM, 0, to).await.expect("start move");
    wait::until(Duration::from_secs(60), "the move to cut over", || async {
        cluster.place_shards().await;
        cluster.owner(STREAM).await.is_ok_and(|owner| owner == to)
    })
    .await
    .expect("move");
    // A Raft shard is named to its new leader before the group elects it.
    cluster
        .await_raft_leaders_placed(Duration::from_secs(60))
        .await
        .expect("the group to elect the new leader");
}

async fn publish_jobs(cluster: &Cluster, via: &str, from: usize, count: usize) {
    for i in from..from + count {
        cluster
            .publish_keyed_via_settled(
                via,
                STREAM,
                b"k",
                format!("job-{i}").into_bytes(),
                Duration::from_secs(30),
            )
            .await
            .expect("publish");
    }
}

/// **A shard moved away and back hands out nothing the group finished while
/// it was gone.** The group acks records on the first leader, the shard moves
/// to a second broker where the group finishes everything, and then moves
/// back. What the first leader remembered handing out is from before it let
/// the shard go; the group's cursor, copied back with the shard, is the truth.
#[tokio::test]
#[serial]
async fn a_shard_moved_away_and_back_hands_out_nothing_already_acked() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 2,
        streams: vec![StreamSpec::new(STREAM, 1)],
        ..Default::default()
    })
    .await
    .expect("start cluster");
    let first = cluster.owner(STREAM).await.expect("owner");
    let second = cluster
        .node_ids()
        .into_iter()
        .find(|id| id != &first)
        .expect("two brokers");

    let mut acked = HashSet::new();
    publish_jobs(&cluster, &first, 0, 10).await;
    assert!(finish_via(&cluster, &first, &mut acked).await > 0);

    move_to(&cluster, &second).await;
    publish_jobs(&cluster, &second, 10, 10).await;
    assert!(finish_via(&cluster, &second, &mut acked).await > 0);

    move_to(&cluster, &first).await;
    publish_jobs(&cluster, &first, 20, 5).await;
    // Only the records published since the move back are owed.
    assert_eq!(finish_via(&cluster, &first, &mut acked).await, 5);
    cluster.shutdown().await;
}
