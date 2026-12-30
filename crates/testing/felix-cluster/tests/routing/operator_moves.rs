//! An operator moving shards by hand: start a move, cancel one before and
//! after its fence, and pause placement's own.
//!
//! Run with `cargo test -p felix-cluster --test routing operator_moves::`.
use std::time::Duration;

use felix_cluster::{Cluster, ClusterConfig, StreamSpec};
use serial_test::serial;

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
    // The shard grows onto the destination, which the group seats as a voter
    // before placement shrinks the set to it.
    assert_eq!(step, "raft_replace");

    felix_cluster::wait::until(Duration::from_secs(60), "the move to cut over", || async {
        cluster.place_shards().await;
        cluster.owner(STREAM).await.is_ok_and(|now| now == other)
    })
    .await
    .expect("move");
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
