//! A live owner's shard moved by a drain, run through the real placement
//! code with the two brokers' assignment feeds out of step.
use std::collections::BTreeMap;

use felix_controlplane_service::api::types::ReleasedShard;
use felix_controlplane_service::cluster::placement::{MovePolicy, place_released, reconcile_once};
use felix_controlplane_service::model::{
    self as model, ConsistencyLevel, DeliveryGuarantee, Namespace, Node, NodeCapacity,
    NodeLifecycle, NodeSpec, NodeStatus, RetentionPolicy, Stream, StreamKind, Tenant,
};
use felix_controlplane_service::store::memory::InMemoryStore;
use felix_controlplane_service::store::{ControlPlaneStore, StoreConfig};

use super::*;
use crate::shards::watch::ShardAssignment;
use crate::test_support::memory_groups::{EngineServed, engine_served_as};

fn node(node_id: &str, port: u16) -> Node {
    Node {
        node_id: node_id.to_string(),
        spec: NodeSpec {
            advertise_addr: format!("10.0.0.4:{port}"),
            client_addr: None,
            kafka_addr: None,
            region: "us-west-2".to_string(),
            zone: None,
            labels: BTreeMap::new(),
            capacity: NodeCapacity {
                max_shards: Some(64),
                weight: 1,
            },
        },
        status: NodeStatus {
            lifecycle: NodeLifecycle::Live,
            last_heartbeat_at_millis: 1_700_000_000_000,
            registered_at_millis: 1_699_000_000_000,
            incarnation: 0,
            features: Default::default(),
            storage_id: None,
        },
    }
}

/// The in-memory stream "ticks" with one shard, and broker-a alone
/// registered, so placement puts the shard there.
async fn control_plane() -> InMemoryStore {
    let store = InMemoryStore::new(StoreConfig {
        changes_limit: 1000,
        change_retention_max_rows: Some(1000),
    });
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "T".to_string(),
        })
        .await
        .expect("tenant");
    store
        .create_namespace(Namespace {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            display_name: "NS".to_string(),
        })
        .await
        .expect("namespace");
    store
        .create_stream(Stream {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: "ticks".to_string(),
            kind: StreamKind::Stream,
            shards: 1,
            replication_factor: 1,
            retention: RetentionPolicy {
                max_age_seconds: None,
                max_size_bytes: None,
            },
            consistency: ConsistencyLevel::Leader,
            delivery: DeliveryGuarantee::AtMostOnce,
            durable: false,
            region: None,
            routing: Default::default(),
            incarnation: 0,
            mount: None,
        })
        .await
        .expect("stream");
    store
        .register_node(node("broker-a", 7500))
        .await
        .expect("broker-a");
    store
}

async fn current(store: &InMemoryStore) -> model::ShardAssignment {
    store
        .list_shard_assignments()
        .await
        .expect("list")
        .into_iter()
        .next()
        .expect("placed")
}

/// What a broker's feed reads for `assignment`, through the wire format.
fn fed(assignment: &model::ShardAssignment) -> ShardAssignment {
    let mut read: ShardAssignment =
        serde_json::from_value(serde_json::to_value(assignment).expect("encode")).expect("decode");
    // The test brokers register the stream without an incarnation.
    read.incarnation = 0;
    read
}

async fn feed(served: &EngineServed, assignment: &model::ShardAssignment) {
    served.feed(&[fed(assignment)]).await;
}

/// Whether the broker would take a write for the shard right now.
async fn admits(served: &EngineServed) -> bool {
    let Some(generation) = served.runtime.memory_generation(&ticks()) else {
        return false;
    };
    let written = served
        .engine
        .write_in_memory(
            Some(&ticks()),
            generation,
            &[bytes::Bytes::from_static(b"tick")],
            None,
        )
        .await;
    written.is_ok_and(|turn| turn.on_engine() && turn.answer_lease(Some(&served.ingress)).is_ok())
}

fn report(served: &EngineServed) -> Vec<ReleasedShard> {
    served
        .shards
        .released_memory()
        .into_iter()
        .map(|(key, generation)| ReleasedShard {
            tenant_id: key.tenant_id,
            namespace: key.namespace,
            stream: key.stream,
            shard: key.shard,
            generation,
        })
        .collect()
}

/// **A drained owner whose feed lags is the only broker that takes writes.**
/// The control plane releases the shard first, so the successor's feed,
/// even when ahead, opens nothing; it names the successor owner only once
/// the old owner reports the shard closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drained_owner_whose_feed_lags_is_the_only_one_that_admits() {
    let store = control_plane().await;
    reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    let placed = current(&store).await;
    assert_eq!(placed.leader, "broker-a");
    store
        .register_node(node("broker-b", 7501))
        .await
        .expect("broker-b");

    let (a, b) = (
        engine_served_as("broker-a").await,
        engine_served_as("broker-b").await,
    );
    let one_owner = async |step: &str| {
        let (on_a, on_b) = (admits(&a).await, admits(&b).await);
        assert!(!(on_a && on_b), "{step}: both brokers take writes");
        (on_a, on_b)
    };
    feed(&a, &placed).await;
    feed(&b, &placed).await;
    assert_eq!(one_owner("placed").await, (true, false));

    store
        .set_node_lifecycle("broker-a", NodeLifecycle::Draining)
        .await
        .expect("drain");
    reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    let moved = current(&store).await;
    assert!(moved.generation > placed.generation);

    // broker-b's feed reads the change first; broker-a's still holds the
    // placement it had.
    feed(&b, &moved).await;
    assert_eq!(one_owner("successor's feed ahead").await, (true, false));

    // Nothing more is written while broker-a has not reported.
    reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    assert_eq!(current(&store).await.generation, moved.generation);
    assert!(report(&a).is_empty());

    feed(&a, &moved).await;
    assert_eq!(one_owner("owner closed").await, (false, false));
    let released = report(&a);
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].generation, moved.generation);

    // The report from any other broker, or for another generation, is
    // ignored.
    assert_eq!(
        place_released(&store, "broker-b", &released)
            .await
            .expect("placed"),
        0
    );
    let stale = vec![ReleasedShard {
        generation: placed.generation,
        ..released[0].clone()
    }];
    assert_eq!(
        place_released(&store, "broker-a", &stale)
            .await
            .expect("placed"),
        0
    );
    assert_eq!(
        place_released(&store, "broker-a", &released)
            .await
            .expect("placed"),
        1
    );
    let successor = current(&store).await;
    assert_eq!(successor.leader, "broker-b");
    assert!(successor.generation > moved.generation);

    feed(&b, &successor).await;
    assert_eq!(one_owner("successor placed").await, (false, true));
    feed(&a, &successor).await;
    assert_eq!(one_owner("both caught up").await, (false, true));
    assert!(report(&a).is_empty());
}

/// **A write still unanswered when its shard closes is refused at its
/// answer**, and a write admitted at the next generation is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_unanswered_at_the_close_is_refused_at_its_answer() {
    let served = engine_served_as(LOCAL).await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    let write = async |generation| {
        served
            .engine
            .write_in_memory(
                Some(&ticks()),
                generation,
                &[bytes::Bytes::from_static(b"tick")],
                None,
            )
            .await
            .expect("admitted")
    };
    let in_flight = write(5).await;
    assert!(in_flight.answer_lease(Some(&served.ingress)).is_ok());

    let mut release = ticks_on(LOCAL, 6);
    release.state = "draining".to_string();
    release.successor = Some("broker-b".to_string());
    release.replicas = vec!["broker-b".to_string()];
    let closing = tokio::spawn({
        let served_shards = std::sync::Arc::clone(&served.shards);
        let fed = [(ticks(), release)].into_iter().collect();
        async move { served_shards.serve_memory(&fed).await }
    });
    // Up to two seconds for the close to begin: the group then refuses a
    // new reader as stopped.
    let mut began = false;
    for _ in 0..200 {
        if served.runtime.memory_reads(&ticks()) == Err(MemoryRefusal::Stopped) {
            began = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(began, "the close never began");
    assert!(
        in_flight.answer_lease(Some(&served.ingress)).is_err(),
        "a write was answered after its shard's close began",
    );
    drop(in_flight);
    closing.await.expect("joined");
    assert_eq!(served.shards.released_memory(), vec![(ticks(), 6)]);

    served.feed(&[ticks_on(LOCAL, 7)]).await;
    let next = write(7).await;
    assert!(next.answer_lease(Some(&served.ingress)).is_ok());
    assert!(served.shards.released_memory().is_empty());
}
