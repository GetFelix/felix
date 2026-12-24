use super::*;
use crate::broker::Cursor;
use felix_storage::EphemeralCache;

fn metadata(shards: u32, mount: &str) -> StreamMetadata {
    StreamMetadata {
        durable: true,
        shards,
        mount: Some(mount.to_string()),
        ..Default::default()
    }
}

async fn broker() -> Broker {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t").await.unwrap();
    broker.register_namespace("t", "ns").await.unwrap();
    broker
}

/// Every core operation on a parked stream says the key is unavailable, and
/// only a shard or stream the control plane does not list is not found.
#[tokio::test]
async fn a_parked_stream_is_not_ready_and_an_unlisted_one_is_not_found() {
    let broker = broker().await;
    assert!(broker.park_stream("t", "ns", "s", metadata(2, "m/")).await);
    assert!(!broker.park_stream("t", "ns", "s", metadata(2, "m/")).await);

    let waits = |what: &str, err: BrokerError| {
        assert!(
            matches!(err, BrokerError::TenantKeyUnavailable(_)),
            "{what}: {err}"
        );
    };
    for shard in 0..2 {
        let err = broker.resolve_stream_handle("t", "ns", "s", shard).await;
        waits("resolve", err.unwrap_err());
        let err = broker.cursor_tail("t", "ns", "s", shard).await;
        waits("tail", err.unwrap_err());
        let err = broker.subscribe("t", "ns", "s", shard).await;
        waits("subscribe", err.unwrap_err());
        let err = broker
            .subscribe_from("t", "ns", "s", shard, felix_wire::StartPosition::Earliest)
            .await;
        waits("subscribe from", err.unwrap_err());
        let err = broker
            .read_range("t", "ns", "s", shard, 0, None, 1, 1)
            .await;
        waits("read", err.unwrap_err());
        let err = broker.offset_for_time("t", "ns", "s", shard, 0).await;
        waits("offset for time", err.unwrap_err());
    }
    let err = broker.publish("t", "ns", "s", bytes::Bytes::new()).await;
    waits("publish", err.unwrap_err());

    for (stream, shard) in [("s", 2), ("other", 0)] {
        let err = broker.resolve_stream_handle("t", "ns", stream, shard).await;
        assert!(matches!(err, Err(BrokerError::StreamNotFound { .. })));
    }
}

/// The saved view follows a parked stream's metadata, and is not rewritten
/// by a retry that parks it unchanged.
#[tokio::test]
async fn only_a_changed_parked_stream_changes_the_catalog() {
    let broker = broker().await;
    let park = async |shards| {
        let before = broker.catalog_changes();
        broker
            .park_stream("t", "ns", "s", metadata(shards, "m/"))
            .await;
        broker.catalog_changes() - before
    };
    assert_eq!(park(1).await, 1);
    assert_eq!(park(1).await, 0);
    assert_eq!(park(2).await, 1);
}

/// A parked stream is listed beside the registered ones and holds its mount,
/// until it registers or is deleted.
#[tokio::test]
async fn a_parked_stream_is_listed_and_mounted_until_it_is_forgotten() {
    let broker = broker().await;
    broker
        .register_stream("t", "ns", "live", StreamMetadata::default())
        .await
        .unwrap();
    broker
        .park_stream("t", "ns", "gone", metadata(1, "g/"))
        .await;
    broker
        .park_stream("t", "ns", "live", metadata(1, "l/"))
        .await;
    let names = || async {
        let listed = broker.tenant_listed_streams("t").await;
        listed
            .into_iter()
            .map(|(_, name, _)| name)
            .collect::<Vec<_>>()
    };
    assert_eq!(names().await, ["gone", "live"]);
    assert!(broker.listed_stream("t", "ns", "gone").await.is_some());
    assert!(broker.stream_metadata("t", "ns", "gone").await.is_none());
    assert!(broker.resolve_mount("t", "g/x").is_some());
    // A registered stream keeps the mount and state it serves with.
    assert!(broker.resolve_mount("t", "l/x").is_none());
    assert!(
        !broker
            .listed_stream("t", "ns", "live")
            .await
            .unwrap()
            .durable
    );
    assert!(
        broker
            .resolve_stream_handle("t", "ns", "live", 0)
            .await
            .is_ok()
    );

    broker.unpark_stream("t", "ns", "gone").await;
    broker.unpark_stream("t", "ns", "live").await;
    assert_eq!(names().await, ["live"]);
    assert!(broker.resolve_mount("t", "g/x").is_none());
    assert!(broker.parked_streams().is_empty());
    let _: Cursor = broker.cursor_tail("t", "ns", "live", 0).await.unwrap();
}
