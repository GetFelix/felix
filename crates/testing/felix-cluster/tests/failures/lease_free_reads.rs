//! A `Quorum` read confirms that its broker still leads with a round answered
//! by a majority after the read took its value, instead of trusting a lease.
//! A leader cut off from its replicas cannot confirm, whatever it believes;
//! one cut off only from the control plane still can.
//!
//! Run with `cargo test -p felix-cluster --test failures lease_free_reads::`.
use std::time::Duration;

use felix_cluster::{CacheSpec, Cluster, ClusterConfig, Endpoint, Fault, StreamSpec};
use serial_test::serial;

const CACHE: &str = "profiles";
const LEASE_HELD: &str = "felix_broker_lease_held";

/// Three brokers and a `Quorum` cache on all three.
async fn start() -> Cluster {
    Cluster::start(ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::new("orders", 1)],
        caches: vec![CacheSpec::quorum(CACHE, 1, 3)],
        proxy_links: true,
        broker_env: vec![(
            "FELIX_PUBLISH_QUORUM_TIMEOUT_MS".to_string(),
            "2000".to_string(),
        )],
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start cluster")
}

async fn owner(cluster: &Cluster) -> String {
    cluster
        .serving_cache_leader(CACHE, Duration::from_secs(30))
        .await
        .expect("cache shard leader")
}

/// Cut every broker off from the control plane, and wait until `leader` no
/// longer holds its lease.
async fn partition_control_plane(cluster: &Cluster, leader: &str) {
    for id in cluster.node_ids() {
        for fault in Fault::partition(Endpoint::node(&id), Endpoint::ControlPlane) {
            cluster.inject(&fault).await.expect("partition");
        }
    }
    wait_for_lapse(cluster, leader).await;
}

async fn wait_for_lapse(cluster: &Cluster, leader: &str) {
    felix_cluster::wait::until(Duration::from_secs(20), "the lease to lapse", || async {
        cluster.metric(leader, LEASE_HELD).await.ok().flatten() == Some(0.0)
    })
    .await
    .expect("the leader's lease lapses with the control plane gone");
}

/// **A leader cut off from its replicas cannot serve a `Quorum` read once a
/// new leader has taken writes.** It still believes it leads the cache shard
/// and still holds the old value; what stops it answering with it is that no
/// replica answers its round.
#[serial]
#[tokio::test]
async fn a_cut_off_leader_cannot_serve_a_quorum_read_once_a_new_leader_took_writes() {
    let cluster = start().await;
    let old = owner(&cluster).await;
    cluster
        .cache_put_via(&old, CACHE, "k", b"old")
        .await
        .expect("put while whole");
    assert_eq!(
        cluster
            .cache_get_via(&old, CACHE, "k")
            .await
            .expect("a read confirmed by its replicas"),
        Some(b"old".to_vec())
    );

    // Both ways: the replicas elect among themselves, and the old leader
    // hears nothing of it.
    cluster.partition_node(&old).expect("partition");

    let new = felix_cluster::wait::until_some(Duration::from_secs(30), "a new leader", || async {
        cluster.place_shards().await;
        cluster
            .serving_cache_leader(CACHE, Duration::from_secs(1))
            .await
            .ok()
            .filter(|leader| *leader != old)
    })
    .await
    .expect("a replica takes over");
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "the new leader to take a write",
        || async {
            cluster
                .cache_put_via(&new, CACHE, "k", b"new")
                .await
                .is_ok()
        },
    )
    .await
    .expect("the new leader takes writes");

    let read = cluster.cache_get_via(&old, CACHE, "k").await;
    assert!(
        !matches!(&read, Ok(Some(value)) if value == b"old"),
        "{old} answered a Quorum read with the value {new} has overwritten"
    );
    read.expect_err("the cut-off leader answered a Quorum read");
    cluster.shutdown().await;
}

/// **With the control plane unreachable, `Quorum` reads keep working.** The
/// lease has lapsed everywhere; the replicas still answer the leader's round.
#[serial]
#[tokio::test]
async fn quorum_reads_continue_while_the_control_plane_is_partitioned() {
    let cluster = start().await;
    let leader = owner(&cluster).await;
    cluster
        .cache_put_via(&leader, CACHE, "k", b"v")
        .await
        .expect("put while whole");
    partition_control_plane(&cluster, &leader).await;

    for _ in 0..3 {
        assert_eq!(
            cluster
                .cache_get_via(&leader, CACHE, "k")
                .await
                .expect("a read its replicas confirm, lease or not"),
            Some(b"v".to_vec())
        );
    }
    cluster.shutdown().await;
}
