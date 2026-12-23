use felix_broker::{BrokerError, DurableStorage, StreamMetadata};
use felix_storage::LogCache;
use felix_storage::log::{FsyncMode, LogConfig};

use super::*;

async fn broker(root: &std::path::Path) -> Arc<Broker> {
    let config = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        ..LogConfig::default()
    };
    let cache = LogCache::open(root.join("caches"), config.clone()).expect("cache");
    let storage = DurableStorage::open(root.join("streams"), config).expect("storage");
    Arc::new(Broker::new(Box::new(cache)).with_durable_storage(storage))
}

async fn register(broker: &Broker) {
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "ns")
        .await
        .expect("namespace");
    let durable = StreamMetadata {
        durable: true,
        replication_factor: Some(1),
        ..StreamMetadata::default()
    };
    broker
        .register_stream("t1", "ns", "orders", durable)
        .await
        .expect("stream");
}

async fn stored(broker: &Broker) -> Vec<Bytes> {
    broker
        .read_durable("t1", "ns", "orders", 0, 0, 1 << 20)
        .await
        .expect("read")
        .into_iter()
        .map(|record| record.payload)
        .collect()
}

/// **A publish through the fixture commits in the shard's Raft group, and is
/// there after the broker is stopped and started again.** A write straight to
/// the stream is refused, so no test built on this can take the other route.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_goes_through_the_group_and_survives_a_restart() {
    let root = tempfile::tempdir().expect("tempdir");
    let batch = [Bytes::from_static(b"a"), Bytes::from_static(b"b")];

    let first = broker(root.path()).await;
    let groups = StandaloneGroups::start(&first).expect("groups");
    register(&first).await;
    let offset = groups
        .publish("t1", "ns", "orders", 0, &batch)
        .await
        .expect("publish")
        .expect("a durable stream answers with an offset");
    let direct = first.publish("t1", "ns", "orders", batch[0].clone()).await;
    assert!(
        matches!(direct, Err(BrokerError::NotOnEngineStream { .. })),
        "{direct:?}"
    );
    assert_eq!(stored(&first).await, batch);
    assert!(groups.shutdown().await, "a member did not close");
    first.shutdown_storage().await.expect("close");
    drop((groups, first));

    let second = broker(root.path()).await;
    let groups = StandaloneGroups::start(&second).expect("groups");
    register(&second).await;
    let next = groups
        .publish("t1", "ns", "orders", 0, &batch[..1])
        .await
        .expect("publish")
        .expect("offset");
    assert!(next >= offset + 2, "{next} follows {offset}");
    assert_eq!(stored(&second).await, ["a", "b", "a"]);
    assert!(groups.shutdown().await, "a member did not close");
}
