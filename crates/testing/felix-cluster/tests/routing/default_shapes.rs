//! The level a new stream or cache gets when it names none, `Quorum` with a
//! log and `Leader` in memory, on the other settings left at their defaults
//! or commonly changed alone: one copy, in memory, and two copies.
//!
//! Run with `cargo test -p felix-cluster --test routing default_shapes::`.
use std::time::Duration;

use felix_cluster::{CacheSpec, Cluster, ClusterConfig, StreamSpec};
use serial_test::serial;

const STREAM: &str = "orders";
const WITHIN: Duration = Duration::from_secs(60);
/// Longer than the broker takes to give up on a publish it cannot commit.
const ANSWERED: Duration = Duration::from_secs(30);

async fn published(cluster: &Cluster, node: &str, stream: &str) -> bool {
    matches!(
        tokio::time::timeout(
            ANSWERED,
            cluster.publish_via(node, stream, b"payload".to_vec())
        )
        .await,
        Ok(Ok(()))
    )
}

/// **A `Quorum` durable stream or cache with one copy, and a `Leader`
/// in-memory stream asking for one or three, take writes through any
/// broker.**
#[serial]
#[tokio::test]
async fn the_default_shapes_acknowledge_writes() {
    let streams = vec![
        StreamSpec::quorum("one-copy", 1, 1),
        StreamSpec::new("in-memory", 1).in_memory(),
        StreamSpec::replicated("in-memory-wide", 1, 3).in_memory(),
    ];
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: streams.clone(),
        caches: vec![CacheSpec::quorum("sessions", 1, 1)],
        ..Default::default()
    })
    .await
    .expect("start cluster");

    for spec in &streams {
        let (owner, other) = cluster
            .owner_and_non_owner(&spec.name)
            .await
            .expect("owner");
        for node in [&owner, &other] {
            felix_cluster::wait::until(WITHIN, "a publish to be acknowledged", || {
                published(&cluster, node, &spec.name)
            })
            .await
            .unwrap_or_else(|err| panic!("{} through {node}: {err:#}", spec.name));
        }
    }
    let node = cluster.node_ids().remove(0);
    cluster
        .cache_put_via(&node, "sessions", "key", b"value")
        .await
        .expect("cache put");
    let read = cluster
        .cache_get_via(&node, "sessions", "key")
        .await
        .expect("cache get");
    assert_eq!(read.as_deref(), Some(&b"value"[..]));
    cluster.shutdown().await;
}

/// **With two copies and one broker down, `Quorum` and `Leader` both stop
/// acknowledging**: the majority of two is two, and a leader's lease to
/// answer on its own log needs that majority too. Both resume when the
/// broker is back.
#[serial]
#[tokio::test]
async fn two_copies_stop_at_one_broker_down_at_either_consistency() {
    for spec in [
        StreamSpec::quorum(STREAM, 1, 2),
        StreamSpec::replicated(STREAM, 1, 2),
    ] {
        let consistency = spec.consistency.clone();
        let mut cluster = Cluster::start(ClusterConfig {
            nodes: 2,
            streams: vec![spec],
            ..Default::default()
        })
        .await
        .expect("start cluster");
        let leader = cluster
            .serving_leader(STREAM, WITHIN)
            .await
            .expect("leader");
        let follower = cluster
            .node_ids()
            .into_iter()
            .find(|node| *node != leader)
            .expect("a follower");
        felix_cluster::wait::until(WITHIN, "a publish to be acknowledged", || {
            published(&cluster, &leader, STREAM)
        })
        .await
        .expect("both copies up");

        cluster.kill_node(&follower).expect("kill the follower");
        // A `Leader` publish can still be answered until the lease runs out.
        felix_cluster::wait::until(WITHIN, "publishes to be refused", || async {
            !published(&cluster, &leader, STREAM).await
        })
        .await
        .unwrap_or_else(|err| panic!("{consistency}: {err:#}"));
        for _ in 0..3 {
            assert!(
                !published(&cluster, &leader, STREAM).await,
                "{consistency}: acknowledged on one copy of two"
            );
        }

        cluster
            .restart_node(&follower)
            .await
            .expect("restart the follower");
        felix_cluster::wait::until(WITHIN, "publishes to resume", || {
            published(&cluster, &leader, STREAM)
        })
        .await
        .unwrap_or_else(|err| panic!("{consistency}: {err:#}"));
        cluster.shutdown().await;
    }
}
