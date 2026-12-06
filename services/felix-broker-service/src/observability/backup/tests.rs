//! `GET /backup/offsets`: what a broker with no Raft member names for a backup point.

use std::sync::Arc;

use felix_common::random::HashMap;
use felix_router::{NodeRef, RegionRouter, ShardRouter};
use serde_json::Value;

use super::*;
use crate::shards::routing::routing_table_from;
use crate::shards::watch::ShardAssignment;
use crate::shards::{ShardKey, ShardKind};

fn key(stream: &str, shard: u32, kind: ShardKind) -> ShardKey {
    ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: stream.to_string(),
        shard,
        kind,
    }
}

fn assignment(key: ShardKey, leader: &str, generation: u64, replicas: &[&str]) -> ShardAssignment {
    ShardAssignment {
        key,
        leader: leader.to_string(),
        replicas: replicas.iter().map(|r| r.to_string()).collect(),
        generation,
        state: "active".to_string(),
        successor: None,
        routing: Default::default(),
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        target: None,
        targets_withheld: false,
        raft_formed: None,
        raft_voters: None,
        raft_bases: None,
        raft_seed: None,
        raft_floor: None,
        move_reason: None,
        placed: None,
    }
}

fn node(id: &str, port: u16) -> NodeRef {
    NodeRef {
        node_id: id.to_string(),
        advertise_addr: std::net::SocketAddr::from(([10, 0, 0, 4], port)),
        region: "us-west-2".to_string(),
        live: true,
    }
}

/// An ingress router on `broker-a` that sees `assignments`.
fn ingress(assignments: &[ShardAssignment]) -> Arc<IngressRouter> {
    let nodes: HashMap<String, NodeRef> = [node("broker-a", 7001), node("broker-b", 7002)]
        .into_iter()
        .map(|n| (n.node_id.clone(), n))
        .collect();
    let router = Arc::new(ShardRouter::new(
        "broker-a",
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let owned: HashMap<ShardKey, ShardAssignment> = assignments
        .iter()
        .map(|a| (a.key.clone(), a.clone()))
        .collect();
    router.publish(routing_table_from(&owned, &nodes), &nodes);
    Arc::new(IngressRouter::new(router))
}

fn source(ingress: Option<Arc<IngressRouter>>) -> BackupOffsets {
    BackupOffsets {
        node_id: Some("broker-a".to_string()),
        ingress,
    }
}

async fn collect(source: &BackupOffsets) -> Value {
    serde_json::to_value(source.collect().await).expect("json")
}

/// **A broker with no cluster names no shard**: it leads nothing, so its
/// answer is its node id and an empty list.
#[tokio::test]
async fn a_broker_without_a_cluster_answers_with_nothing_to_back_up() {
    let answer = collect(&source(None)).await;
    assert_eq!(
        answer,
        serde_json::json!({"node_id": "broker-a", "shards": []}),
        "raft_members is left out when empty"
    );
}

/// **Only shards led here are listed**: one whose leader is another broker
/// is neither backed up nor skipped.
#[tokio::test]
async fn a_shard_led_elsewhere_is_left_out() {
    let ingress = ingress(&[assignment(
        key("orders", 0, ShardKind::Stream),
        "broker-b",
        2,
        &["broker-a"],
    )]);
    let answer = collect(&source(Some(ingress))).await;
    assert_eq!(answer["shards"], serde_json::json!([]));
}

/// **The route serves the same answer as JSON** on `GET /backup/offsets`.
#[tokio::test]
async fn the_route_serves_the_offsets_as_json() {
    let ingress = ingress(&[assignment(
        key("orders", 0, ShardKind::Stream),
        "broker-a",
        1,
        &[],
    )]);
    let app = router(source(Some(ingress)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (shutdown, server) = crate::test_support::spawn_axum_with_shutdown(listener, app);
    let client = crate::test_support::build_test_client().expect("client");
    let response = crate::test_support::get_with_context(
        &client,
        &format!("http://{addr}/backup/offsets"),
        "backup offsets",
    )
    .await
    .expect("get");
    assert!(response.status().is_success(), "{}", response.status());
    let body: Value = response.json().await.expect("json body");
    assert_eq!(body["node_id"], "broker-a");
    assert_eq!(body["shards"], serde_json::json!([]), "{body}");
    let _ = shutdown.send(());
    server.await.expect("server");
}
