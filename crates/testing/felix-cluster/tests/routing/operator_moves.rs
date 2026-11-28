//! An operator moving shards by hand: start a move, cancel one before and
//! after its fence, and pause placement's own.
//!
//! Run with `cargo test -p felix-cluster --test routing operator_moves::`.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use felix_cluster::{Cluster, ClusterConfig, StreamSpec};
use serial_test::serial;
use tokio::sync::Mutex;

const STREAM: &str = "orders";

async fn two_brokers() -> (Cluster, String, String) {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 2,
        streams: vec![StreamSpec::new(STREAM, 1)],
        ..Default::default()
    })
    .await
    .expect("start cluster");
    let owner = cluster.owner(STREAM).await.expect("owner");
    let other = cluster
        .node_ids()
        .into_iter()
        .find(|id| id != &owner)
        .expect("two brokers");
    (cluster, owner, other)
}

async fn publish_before(cluster: &Cluster, via: &str, count: usize) -> Vec<Vec<u8>> {
    let mut sent = Vec::new();
    for i in 0..count {
        let payload = format!("before-{i}").into_bytes();
        cluster
            .publish_keyed_via_settled(via, STREAM, b"k", payload.clone(), Duration::from_secs(30))
            .await
            .expect("publish before the move");
        sent.push(payload);
    }
    sent
}

/// The records of `owed` that `node` has, in the order its log holds them,
/// read from the start. Anything else in the log (the harness's own probe)
/// is left out.
///
/// The replay is retried until `node` takes it: the control plane names a
/// new owner before that broker hears of it through its watch and opens the
/// shard, and until then it refuses the subscribe as another's.
async fn stored_on(cluster: &Cluster, node: &str, owed: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let (_client, mut subscription) =
        felix_cluster::wait::until_some(Duration::from_secs(30), "the owner to serve", || async {
            cluster.replay_on(node, STREAM).await.ok()
        })
        .await
        .expect("replay");
    let mut got = Vec::new();
    while !owed.iter().all(|payload| got.contains(payload)) {
        match tokio::time::timeout(Duration::from_secs(10), subscription.next_event()).await {
            Ok(Ok(Some(event))) => got.push(event.payload.to_vec()),
            _ => break,
        }
    }
    got.retain(|payload| owed.contains(payload));
    got
}

/// **An operator's move runs to the end.** Started over the API, it is listed
/// as the operator's, and placement carries it through the fence and the
/// cut-over; the new owner has every record.
#[serial]
#[tokio::test]
async fn an_operator_moves_a_shard_and_the_move_completes() {
    let (cluster, owner, other) = two_brokers().await;
    let sent = publish_before(&cluster, &owner, 20).await;

    let step = cluster
        .start_move(STREAM, 0, &other)
        .await
        .expect("start the move");
    if cluster.raft() {
        // The shard grows onto the destination, which the group seats as a
        // voter before placement shrinks the set to it.
        assert_eq!(step, "raft_replace");
    } else {
        assert_eq!(step, "stage");
        let moves = cluster.shard_moves().await.expect("list moves");
        assert_eq!(moves["items"][0]["reason"], "operator", "{moves}");
        assert_eq!(moves["items"][0]["destination"], other.as_str(), "{moves}");
    }

    felix_cluster::wait::until(Duration::from_secs(60), "the move to cut over", || async {
        cluster.place_shards().await;
        cluster.owner(STREAM).await.is_ok_and(|now| now == other)
    })
    .await
    .expect("move");
    if cluster.raft() {
        felix_cluster::wait::until(
            Duration::from_secs(60),
            "the old leader to leave the group",
            || async {
                cluster.place_shards().await;
                cluster
                    .raft_target(STREAM, 0)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|members| members.keys().map(String::as_str).eq([other.as_str()]))
            },
        )
        .await
        .expect("the set to shrink to the destination");
    }
    felix_cluster::wait::until(Duration::from_secs(30), "the move to end", || async {
        cluster
            .shard_moves()
            .await
            .is_ok_and(|moves| moves["items"] == serde_json::json!([]))
    })
    .await
    .expect("the moves listing to empty");
    assert_eq!(
        cluster.shard_moves().await.expect("list moves")["items"],
        serde_json::json!([])
    );
    assert_eq!(stored_on(&cluster, &other, &sent).await, sent);
    cluster.shutdown().await;
}

/// **Cancelled before the fence, nothing moved.** The destination is dropped
/// and the owner goes on serving, with nothing for placement to resume.
#[serial]
#[tokio::test]
async fn cancelling_a_staged_move_leaves_the_shard_where_it_was() {
    let (cluster, owner, other) = two_brokers().await;
    let sent = publish_before(&cluster, &owner, 10).await;

    let started = cluster.start_move(STREAM, 0, &other).await.expect("start");
    if cluster.raft() {
        // Raft stages nothing to cancel: the undo is a move back to the
        // leader, which takes the destination out of the set again.
        assert_eq!(started, "raft_replace");
        assert_eq!(
            cluster
                .start_move(STREAM, 0, &owner)
                .await
                .expect("move back"),
            "raft_move_undone"
        );
        felix_cluster::wait::until(
            Duration::from_secs(60),
            "the destination to leave the group again",
            || async {
                cluster.place_shards().await;
                cluster
                    .raft_target(STREAM, 0)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|members| members.keys().map(String::as_str).eq([owner.as_str()]))
            },
        )
        .await
        .expect("the set to return to the owner");
    } else {
        assert_eq!(started, "stage");
        assert_eq!(
            cluster.cancel_move(STREAM, 0).await.expect("cancel"),
            "cancel"
        );
    }
    assert_eq!(
        cluster.shard_moves().await.expect("list moves")["items"],
        serde_json::json!([])
    );
    let assignment = cluster
        .shard_assignments()
        .await
        .expect("assignments")
        .into_values()
        .find(|a| a.leader == owner)
        .expect("still led by its owner");
    assert!(
        !assignment.replicas.contains(&other),
        "the destination is still a replica: {assignment:?}"
    );
    for _ in 0..3 {
        cluster.place_shards().await;
    }
    assert_eq!(cluster.owner(STREAM).await.expect("owner"), owner);

    cluster
        .publish_keyed_via_settled(
            &owner,
            STREAM,
            b"k",
            b"after".to_vec(),
            Duration::from_secs(30),
        )
        .await
        .expect("the owner still serves");
    let mut owed = sent;
    owed.push(b"after".to_vec());
    assert_eq!(stored_on(&cluster, &owner, &owed).await, owed);
    cluster.shutdown().await;
}

/// **Cancelled after the fence, the old leader takes the shard back and
/// nothing is lost.** A publisher writes through the other broker and a
/// subscriber reads from the start on the owner, while the move is fenced
/// (the owner has stopped serving, publishes are held, the subscriber was
/// told to follow the shard to the destination) and then cancelled. The
/// owner serves again at a new generation; the subscriber ends up back on it
/// and sees every offset once, in order, with every acknowledged record from
/// before, during and after.
#[serial]
#[tokio::test]
async fn cancelling_a_fenced_move_loses_no_acknowledged_write() {
    if felix_cluster::skip_on_raft_retire_with_hybrid(
        "hybrid-only: the fence and the retake after it, which Raft has no counterpart of; on Raft the move is a membership change, covered by raft_shards::an_operator_move_outside_the_set_hands_the_leaders_seat_over",
    ) {
        return;
    }
    let (cluster, owner, other) = two_brokers().await;
    let addr = |node: &str| cluster.node(node).expect("node").client_addr;
    let before = publish_before(&cluster, &owner, 20).await;

    let reader = Arc::new(
        felix_cluster::client::connect_cluster(
            &[addr(&owner)],
            &cluster.tenant_id,
            &cluster.client_token(),
        )
        .await
        .expect("reader"),
    );
    let mut subscription = reader
        .subscribe_from(
            &cluster.tenant_id,
            &cluster.namespace,
            STREAM,
            Some(felix_client::StartPosition::Offset(0)),
        )
        .await
        .expect("subscribe");

    let writer = felix_cluster::client::connect_cluster(
        &[addr(&other)],
        &cluster.tenant_id,
        &cluster.client_token(),
    )
    .await
    .expect("writer");
    let acknowledged: Arc<Mutex<Vec<Vec<u8>>>> = Arc::default();
    let stop = Arc::new(AtomicBool::new(false));
    let publisher = {
        let (acknowledged, stop) = (Arc::clone(&acknowledged), Arc::clone(&stop));
        let (tenant, namespace) = (cluster.tenant_id.clone(), cluster.namespace.clone());
        tokio::spawn(async move {
            let mut i = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let payload = format!("during-{i}").into_bytes();
                i += 1;
                // Only an acknowledged record is owed.
                if writer
                    .publish(
                        &tenant,
                        &namespace,
                        STREAM,
                        payload.clone(),
                        felix_wire::AckMode::PerMessage,
                    )
                    .await
                    .is_ok()
                {
                    acknowledged.lock().await.push(payload);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        cluster.start_move(STREAM, 0, &other).await.expect("start"),
        "stage"
    );
    // Stepped by hand, so the move stops at the fence: the harness runs no
    // placement loop that would cut it over.
    felix_cluster::wait::until(Duration::from_secs(60), "the move to fence", || async {
        cluster.place_shards().await;
        cluster.shard_fenced(STREAM, 0).await.unwrap_or(false)
    })
    .await
    .expect("fence");
    let fenced_at = acknowledged.lock().await.len();
    // Long enough for the owner to stop serving and end its readers, and for
    // publishes to be held; short of the hold window, so none is refused for
    // it.
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(
        cluster.cancel_move(STREAM, 0).await.expect("cancel"),
        "retake"
    );
    assert_eq!(cluster.owner(STREAM).await.expect("owner"), owner);

    tokio::time::sleep(Duration::from_millis(1_000)).await;
    stop.store(true, Ordering::Relaxed);
    publisher.await.expect("publisher");
    for _ in 0..3 {
        cluster.place_shards().await;
    }
    assert_eq!(
        cluster.owner(STREAM).await.expect("owner"),
        owner,
        "the old leader keeps the shard"
    );

    let mut owed = before;
    let during = acknowledged.lock().await.clone();
    assert!(
        during.len() > fenced_at + 10,
        "nothing was acknowledged after the cancel ({} of {}), so it proves nothing",
        during.len() - fenced_at,
        during.len()
    );
    owed.extend(during);

    let mut offsets = Vec::new();
    let mut payloads = Vec::new();
    let deadline =
        tokio::time::Instant::now() + felix_cluster::wait::budget(Duration::from_secs(60));
    while !owed.iter().all(|payload| payloads.contains(payload)) {
        match tokio::time::timeout_at(deadline, subscription.next_event()).await {
            Ok(Ok(Some(event))) => {
                offsets.push(event.offset.expect("a durable stream carries offsets"));
                payloads.push(event.payload.to_vec());
            }
            Ok(Ok(None)) => panic!(
                "the subscription ended after {} records instead of following the shard back",
                payloads.len()
            ),
            Ok(Err(err)) => panic!("the subscription failed: {err:#}"),
            Err(_) => panic!(
                "timed out with {} of {} acknowledged records",
                owed.iter().filter(|p| payloads.contains(p)).count(),
                owed.len()
            ),
        }
    }
    let expected: Vec<u64> = (0..offsets.len() as u64).collect();
    assert_eq!(offsets, expected, "every offset once and in order");
    let mut unique = payloads.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), payloads.len(), "a record arrived twice");

    // And the owner's own log holds every one of them.
    let stored = stored_on(&cluster, &owner, &owed).await;
    let missing = owed.iter().filter(|p| !stored.contains(p)).count();
    assert_eq!(
        missing, 0,
        "acknowledged records missing from the owner's log"
    );
    cluster.shutdown().await;
}

/// **Paused, placement leaves a draining node's shard alone.** Resumed, it
/// moves it.
#[serial]
#[tokio::test]
async fn a_paused_placement_does_not_move_a_draining_nodes_shard() {
    let (cluster, owner, other) = two_brokers().await;
    cluster.pause_placement().await.expect("pause");
    assert_eq!(
        cluster.shard_moves().await.expect("list moves")["paused"],
        true
    );
    cluster.drain_node(&owner).await.expect("drain");
    for _ in 0..10 {
        let outcome = cluster.place_shards().await;
        assert_eq!(outcome.moved, 0, "a move started while paused: {outcome:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(cluster.owner(STREAM).await.expect("owner"), owner);
    assert_eq!(
        cluster.shard_moves().await.expect("list moves")["items"],
        serde_json::json!([])
    );

    cluster.resume_placement().await.expect("resume");
    felix_cluster::wait::until(
        Duration::from_secs(60),
        "the drain to move the shard",
        || async {
            cluster.place_shards().await;
            cluster.owner(STREAM).await.is_ok_and(|now| now == other)
        },
    )
    .await
    .expect("move after resuming");
    cluster.shutdown().await;
}
