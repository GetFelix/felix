//! The transport-free publish: the same fence and append the
//! worker runs, called without a connection.

use felix_broker::{ConsistencyLevel, DurableStorage, StreamMetadata};
use felix_storage::log::{FsyncMode, LogConfig};

use super::*;
use crate::serving::quic::handlers::publish::direct::{
    DirectPublishError, LocalTarget, Resolution, publish_direct, resolve_publish,
};
use crate::shards::routing::StreamEngine;

async fn durable_broker(dir: &std::path::Path, consistency: ConsistencyLevel) -> Broker {
    let config = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        ..LogConfig::default()
    };
    let broker = Broker::new(EphemeralCache::new().into())
        .with_durable_storage(DurableStorage::open(dir, config).expect("storage"));
    broker.register_tenant("t1").await.expect("tenant");
    broker.register_namespace("t1", "ns").await.expect("ns");
    broker
        .register_stream(
            "t1",
            "ns",
            "stream",
            StreamMetadata {
                durable: true,
                shards: 1,
                consistency,
                ..Default::default()
            },
        )
        .await
        .expect("stream");
    broker
}

async fn local(broker: &Broker, ingress: &IngressRouter) -> LocalTarget {
    match resolve_publish(
        broker,
        Some(ingress),
        None,
        None,
        "t1",
        "ns",
        "stream",
        None,
        None,
    )
    .await
    .map_err(|refusal| refusal.message)
    {
        Ok(Resolution::Local(target)) => target,
        Ok(Resolution::Forward(owner)) => panic!("forwarded to {}", owner.node_id),
        Err(refusal) => panic!("refused: {refusal}"),
    }
}

/// A durable stream's shard is written through its Raft group. One with no
/// group here has closed since the publish was admitted, and nothing is
/// written beside its log.
#[tokio::test]
async fn a_durable_shard_without_a_raft_group_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let broker = durable_broker(dir.path(), ConsistencyLevel::Leader).await;
    let ingress = served_ingress_for("broker-a");
    let target = local(&broker, &ingress).await;
    let before = broker
        .cursor_tail("t1", "ns", "stream", 0)
        .await
        .expect("tail")
        .next_seq();

    let refused = publish_direct(
        &broker,
        Some(&ingress),
        &StreamEngine::default(),
        target,
        &[Bytes::from_static(b"a")],
        None,
        Duration::from_secs(1),
    )
    .await;

    assert!(
        matches!(refused, Err(DirectPublishError::NotWritten(_))),
        "{refused:?}"
    );
    assert_eq!(
        broker
            .cursor_tail("t1", "ns", "stream", 0)
            .await
            .expect("tail")
            .next_seq(),
        before
    );
}

/// A shard another broker owns is not served here, and the owner is named.
#[tokio::test]
async fn a_shard_owned_elsewhere_resolves_to_its_owner() {
    let dir = tempfile::tempdir().expect("dir");
    let broker = durable_broker(dir.path(), ConsistencyLevel::Leader).await;
    let ingress = ingress_for("broker-b");
    match resolve_publish(
        &broker,
        Some(&ingress),
        None,
        None,
        "t1",
        "ns",
        "stream",
        None,
        None,
    )
    .await
    {
        Ok(Resolution::Forward(owner)) => assert_eq!(owner.node_id, "broker-b"),
        _ => panic!("expected a forward to the owner"),
    }
}

/// A publish to a stream waiting for its tenant's key is refused as not
/// ready, through one connection's cache too, and the same connection
/// publishes as soon as the stream registers. An unlisted stream is not
/// found.
#[tokio::test]
async fn a_parked_stream_refuses_as_not_ready_and_is_not_cached() {
    use crate::serving::quic::handlers::publish::route::{Authority, resolve_route};
    use crate::serving::quic::handlers::publish::{PublishRoute, stream_cache::StreamHandleCache};

    let dir = tempfile::tempdir().expect("dir");
    let broker = durable_broker(dir.path(), ConsistencyLevel::Leader).await;
    let metadata = StreamMetadata {
        durable: true,
        shards: 1,
        ..Default::default()
    };
    broker
        .park_stream("t1", "ns", "waits", metadata.clone())
        .await;
    let mut cache = StreamHandleCache::default();
    let mut scratch = String::new();
    let authority = Authority {
        ingress: None,
        lease: None,
        engine: None,
    };
    let mut route = async |stream: &str| {
        resolve_route(
            &broker,
            authority,
            &mut cache,
            &mut scratch,
            "t1",
            "ns",
            stream,
            0,
        )
        .await
    };
    for _ in 0..2 {
        let PublishRoute::Refused(refused) = route("waits").await else {
            panic!("a parked stream took a publish");
        };
        assert_eq!(refused.code(), &felix_wire::ErrorCode::ShardUnavailable);
        assert_eq!(refused.retry(), felix_wire::RetryClass::Retry);
    }
    let PublishRoute::Refused(refused) = route("missing").await else {
        panic!("an unlisted stream took a publish");
    };
    assert_eq!(refused.code(), &felix_wire::ErrorCode::NotFound);

    broker
        .register_stream("t1", "ns", "waits", metadata)
        .await
        .expect("stream");
    broker.unpark_stream("t1", "ns", "waits").await;
    assert!(matches!(route("waits").await, PublishRoute::Local { .. }));
}

/// A publish to a registered stream whose shard its Raft member has not
/// opened yet is refused as not ready, not as a stream that does not exist.
#[tokio::test]
async fn a_shard_its_engine_has_not_opened_refuses_as_not_ready() {
    let dir = tempfile::tempdir().expect("dir");
    let broker = crate::shards::raft::tests::broker(dir.path()).await;
    let unopened = broker.resolve_stream_handle("t1", "ns", "orders", 0).await;
    assert!(matches!(
        unopened,
        Err(felix_broker::BrokerError::ShardNotOpen { .. })
    ));
    let Err(refused) =
        resolve_publish(&broker, None, None, None, "t1", "ns", "orders", None, None).await
    else {
        panic!("an unopened shard took a publish");
    };
    assert_eq!(refused.code, felix_wire::ErrorCode::ShardUnavailable);
    assert_eq!(refused.retry, felix_wire::RetryClass::Retry);
}
