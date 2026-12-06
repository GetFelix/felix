//! The transport-free publish: the same fence and append the
//! worker runs, called without a connection.

use felix_broker::{ConsistencyLevel, DurableStorage, StreamMetadata};
use felix_storage::log::{FsyncMode, LogConfig};

use super::*;
use crate::serving::quic::handlers::publish::direct::{
    LocalTarget, Resolution, publish_direct, resolve_publish,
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

/// A leader with an open fence appends and answers with the first offset.
#[tokio::test]
async fn a_leader_with_an_open_fence_publishes() {
    let dir = tempfile::tempdir().expect("dir");
    let broker = durable_broker(dir.path(), ConsistencyLevel::Leader).await;
    let ingress = served_ingress_for("broker-a");
    let payloads = [Bytes::from_static(b"a"), Bytes::from_static(b"b")];

    let mut first = Vec::new();
    for _ in 0..2 {
        let target = local(&broker, &ingress).await;
        let offset = publish_direct(
            &broker,
            Some(&ingress),
            &StreamEngine::default(),
            target,
            &payloads,
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("published");
        first.push(offset);
    }
    assert_eq!(first, [Some(0), Some(2)]);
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
