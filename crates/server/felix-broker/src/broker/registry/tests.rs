use bytes::Bytes;
use felix_storage::EphemeralCache;

use crate::error::BrokerError;
use crate::{Broker, CacheMetadata, StreamMetadata};

#[tokio::test]
async fn existence_checks_reflect_registrations() {
    let broker = Broker::new(EphemeralCache::new().into());
    assert!(!broker.namespace_exists("t1", "default").await);
    assert!(!broker.cache_exists("t1", "default", "primary").await);
    assert!(!broker.stream_exists("t1", "default", "orders").await);

    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    broker
        .register_cache("t1", "default", "primary", CacheMetadata::default())
        .await
        .expect("cache");
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await
        .expect("stream");

    assert!(broker.namespace_exists("t1", "default").await);
    assert!(broker.cache_exists("t1", "default", "primary").await);
    assert!(broker.stream_exists("t1", "default", "orders").await);
}

#[tokio::test]
async fn register_namespace_requires_tenant() {
    let broker = Broker::new(EphemeralCache::new().into());
    let err = broker
        .register_namespace("missing", "default")
        .await
        .expect_err("tenant");
    assert!(matches!(err, BrokerError::TenantNotFound(_)));
}

#[tokio::test]
async fn register_stream_requires_namespace() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    let err = broker
        .register_stream("t1", "missing", "orders", StreamMetadata::default())
        .await
        .expect_err("namespace");
    assert!(matches!(err, BrokerError::NamespaceNotFound { .. }));
}

#[tokio::test]
async fn removed_stream_invalidates_resolved_handle() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await
        .expect("stream");
    let handle = broker
        .resolve_stream_handle("t1", "default", "orders", 0)
        .await
        .expect("handle");
    broker
        .remove_stream("t1", "default", "orders")
        .await
        .expect("remove");

    let err = broker
        .publish_batch_to_handle(&handle, &[Bytes::from_static(b"stale")])
        .await
        .expect_err("stale handle");
    assert!(matches!(err, BrokerError::StreamHandleInactive(id) if id == handle.id()));
}

#[tokio::test]
async fn remove_tenant_succeeds() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    let removed = broker.remove_tenant("t1").await.expect("remove");
    assert!(removed);
    // Removing again returns false
    let removed_again = broker.remove_tenant("t1").await.expect("remove");
    assert!(!removed_again);
}

/// A cascading delete may remove the tenant before its caches.
#[tokio::test]
async fn a_registered_cache_is_removed_after_its_tenant() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    broker
        .register_cache("t1", "default", "primary", CacheMetadata::default())
        .await
        .expect("cache");
    broker
        .cache()
        .put(
            "t1",
            "default",
            "primary",
            0,
            "k",
            Bytes::from_static(b"v"),
            None,
        )
        .await
        .expect("put");
    broker.remove_tenant("t1").await.expect("remove tenant");

    assert!(
        broker
            .remove_cache("t1", "default", "primary")
            .await
            .expect("remove cache")
    );
    let entry = broker
        .cache()
        .get("t1", "default", "primary", 0, "k")
        .await
        .expect("get");
    assert_eq!(entry, None, "an operator removal deletes the entries");
    let err = broker
        .remove_cache("t1", "default", "primary")
        .await
        .expect_err("tenant gone");
    assert!(matches!(err, BrokerError::TenantNotFound(_)));
}

#[tokio::test]
async fn remove_namespace_succeeds() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    assert!(broker.namespace_exists("t1", "default").await);
    let removed = broker
        .remove_namespace("t1", "default")
        .await
        .expect("remove");
    assert!(removed);
    assert!(!broker.namespace_exists("t1", "default").await);
}

#[tokio::test]
async fn remove_stream_succeeds() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await
        .expect("stream");
    assert!(broker.stream_exists("t1", "default", "orders").await);
    broker
        .remove_stream("t1", "default", "orders")
        .await
        .expect("remove");
    assert!(!broker.stream_exists("t1", "default", "orders").await);
}

/// Removing a stream ends its subscriptions after what was already queued,
/// each told the stream was deleted.
#[tokio::test]
async fn remove_stream_ends_subscriptions_as_deleted() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await
        .expect("stream");
    let (mut receiver, _guard) = broker
        .subscribe("t1", "default", "orders", 0)
        .await
        .expect("subscribe")
        .into_parts();
    broker
        .publish("t1", "default", "orders", Bytes::from_static(b"queued"))
        .await
        .expect("publish");

    assert!(
        broker
            .remove_stream("t1", "default", "orders")
            .await
            .expect("remove")
    );

    let ended = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        assert!(
            receiver.recv().await.is_some(),
            "queued delivery was dropped"
        );
        receiver.recv().await
    })
    .await
    .expect("the subscription did not end");
    assert!(ended.is_none());
    assert!(receiver.deleted());
    assert_eq!(receiver.moved(), None);
}

/// A durable broker whose segments hold about two records each.
fn small_segment_broker(dir: &std::path::Path) -> Broker {
    let config = felix_storage::log::LogConfig {
        segment_size_bytes: felix_storage::segment::SEGMENT_HEADER_LEN + 80,
        index_spacing_bytes: 32,
        fsync_mode: felix_storage::log::FsyncMode::None,
        preallocate_segments: false,
        // The test sweeps by hand.
        retention_check_interval: std::time::Duration::from_secs(3600),
        ..Default::default()
    };
    Broker::new(EphemeralCache::new().into())
        .with_durable_storage(crate::DurableStorage::open(dir, config).expect("durable storage"))
}

async fn fill_and_sweep(broker: &Broker, stream: &str) -> u64 {
    for payload in ["a", "b", "c", "d", "e", "f", "g", "h"] {
        broker
            .publish_batch("t1", "default", stream, 0, &[Bytes::from(payload)])
            .await
            .expect("publish");
    }
    let log = broker
        .shard_log(crate::LogKind::Stream, "t1", "default", stream, 0)
        .await
        .expect("log");
    log.enforce_retention_now().await.expect("sweep");
    log.readable_base()
}

/// **A stream's retention bounds its own log**, the others keep the broker's
/// (here none), and a later update reaches the open log without a restart.
#[tokio::test]
async fn a_streams_retention_bounds_its_log_and_updates_in_place() {
    let dir = tempfile::tempdir().expect("dir");
    let broker = small_segment_broker(dir.path());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    let bounded = StreamMetadata {
        durable: true,
        retention: felix_storage::log::Retention {
            bytes: Some(felix_storage::segment::SEGMENT_HEADER_LEN + 120),
            age: None,
        },
        ..StreamMetadata::default()
    };
    let unbounded = StreamMetadata {
        durable: true,
        ..StreamMetadata::default()
    };
    broker
        .register_stream("t1", "default", "orders", bounded.clone())
        .await
        .expect("orders");
    broker
        .register_stream("t1", "default", "events", unbounded)
        .await
        .expect("events");

    assert!(fill_and_sweep(&broker, "orders").await > 0);
    assert_eq!(fill_and_sweep(&broker, "events").await, 0);

    broker
        .register_stream("t1", "default", "events", bounded)
        .await
        .expect("events updated");
    assert!(fill_and_sweep(&broker, "events").await > 0);
}

/// **Registering a live stream again holds no lock on the shards while it
/// waits for the streams.** Opening a shard takes the two in the other order,
/// so each would wait for the other for ever.
#[tokio::test]
async fn a_repeated_registration_does_not_hold_the_shards_lock() {
    let broker = std::sync::Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    let register = |broker: std::sync::Arc<Broker>| async move {
        broker
            .register_stream("t1", "default", "orders", StreamMetadata::default())
            .await
    };
    register(std::sync::Arc::clone(&broker))
        .await
        .expect("stream");

    // As a shard being opened does.
    let streams = broker.streams.read().await;
    let again = tokio::spawn(register(std::sync::Arc::clone(&broker)));
    let bound = std::time::Duration::from_secs(5);
    tokio::time::timeout(bound, async {
        // A waiting writer keeps new readers out.
        while broker.streams.try_read().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the registration waits for the streams");
    let shards = tokio::time::timeout(bound, broker.topics.write()).await;
    assert!(shards.is_ok(), "the registration holds the shards");

    drop(shards);
    drop(streams);
    again.await.expect("task").expect("registered again");
}

mod consistency {
    use std::sync::Arc;

    use felix_storage::EphemeralCache;
    use felix_storage::disk_log::DiskLog;
    use felix_storage::log::{FsyncMode, LogConfig};

    use crate::broker::keys::TopicKey;
    use crate::{Broker, ConsistencyLevel, DurableStorage, StreamLog, StreamMetadata};

    const LEVELS: [ConsistencyLevel; 2] = [ConsistencyLevel::Quorum, ConsistencyLevel::Leader];

    fn at(consistency: ConsistencyLevel, incarnation: u64) -> StreamMetadata {
        StreamMetadata {
            shards: 3,
            consistency,
            incarnation,
            ..Default::default()
        }
    }

    async fn scoped(broker: Broker) -> Broker {
        broker.register_tenant("t1").await.expect("tenant");
        broker
            .register_namespace("t1", "ns")
            .await
            .expect("namespace");
        broker
    }

    async fn register(broker: &Broker, stream: &str, metadata: StreamMetadata) {
        broker
            .register_stream("t1", "ns", stream, metadata)
            .await
            .expect("register");
    }

    async fn level(broker: &Broker, stream: &str, shard: u32) -> ConsistencyLevel {
        broker
            .resolve_stream_handle("t1", "ns", stream, shard)
            .await
            .expect("shard")
            .consistency()
    }

    /// **A change of consistency reaches every open shard, and no other
    /// stream's.**
    #[tokio::test]
    async fn every_open_shard_follows_its_stream() {
        let broker = scoped(Broker::new(EphemeralCache::new().into())).await;
        for stream in ["orders", "events"] {
            register(&broker, stream, at(ConsistencyLevel::Leader, 1)).await;
            for shard in 0..3 {
                level(&broker, stream, shard).await;
            }
        }
        for consistency in LEVELS {
            register(&broker, "orders", at(consistency, 1)).await;
            for shard in 0..3 {
                assert_eq!(level(&broker, "orders", shard).await, consistency);
                assert_eq!(
                    level(&broker, "events", shard).await,
                    ConsistencyLevel::Leader
                );
            }
        }
    }

    /// A broker may serve other shards of a stream and not shard 0.
    #[tokio::test]
    async fn shards_follow_on_a_broker_without_shard_0() {
        let broker = scoped(Broker::new(EphemeralCache::new().into())).await;
        register(&broker, "orders", at(ConsistencyLevel::Leader, 1)).await;
        level(&broker, "orders", 2).await;
        broker
            .close_stream_shard("t1", "ns", "orders", 0, None)
            .await
            .expect("close");

        register(&broker, "orders", at(ConsistencyLevel::Quorum, 1)).await;
        assert_eq!(level(&broker, "orders", 2).await, ConsistencyLevel::Quorum);
    }

    /// The same, where each shard is opened by its engine.
    #[tokio::test]
    async fn engine_shards_follow_on_a_broker_without_shard_0() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            ..LogConfig::default()
        };
        let storage =
            DurableStorage::open(dir.path().join("data"), config.clone()).expect("storage");
        let broker = Broker::new(EphemeralCache::new().into()).with_durable_storage(storage);
        broker.leave_durable_streams_to_engines();
        let broker = scoped(broker).await;
        let durable = |consistency| StreamMetadata {
            durable: true,
            ..at(consistency, 1)
        };
        register(&broker, "orders", durable(ConsistencyLevel::Leader)).await;
        let log = DiskLog::open(dir.path().join("member"), "orders", config).expect("log");
        let handle = broker
            .open_stream_on_engine_log("t1", "ns", "orders", 1, StreamLog::from_log(log))
            .await
            .expect("open");

        for consistency in LEVELS {
            register(&broker, "orders", durable(consistency)).await;
            assert_eq!(handle.consistency(), consistency);
        }
    }

    /// **A shard built before a change and installed after it takes the new
    /// level.**
    #[tokio::test]
    async fn a_shard_opening_across_a_change_takes_the_new_level() {
        let broker = scoped(Broker::new(EphemeralCache::new().into())).await;
        for (old, new) in [
            (ConsistencyLevel::Leader, ConsistencyLevel::Quorum),
            (ConsistencyLevel::Quorum, ConsistencyLevel::Leader),
        ] {
            register(&broker, "orders", at(old, 1)).await;
            let opening =
                broker.build_stream_state("t1", "ns", "orders", 1, None, &at(old, 1), false);
            register(&broker, "orders", at(new, 1)).await;
            let installed = broker
                .install_stream_state("t1", "ns", "orders", 1, opening, false)
                .await
                .expect("installed");
            assert_eq!(installed.consistency(), new);
            broker
                .close_stream_shard("t1", "ns", "orders", 1, None)
                .await
                .expect("close");
        }
    }

    /// A state left over from an earlier incarnation of the name is not this
    /// stream's to change.
    #[tokio::test]
    async fn an_older_incarnation_keeps_its_level() {
        let broker = scoped(Broker::new(EphemeralCache::new().into())).await;
        register(&broker, "orders", at(ConsistencyLevel::Leader, 2)).await;
        let older = broker.build_stream_state(
            "t1",
            "ns",
            "orders",
            1,
            None,
            &at(ConsistencyLevel::Leader, 1),
            false,
        );
        broker
            .topics
            .write()
            .await
            .insert(TopicKey::new("t1", "ns", "orders", 1), Arc::clone(&older));

        register(&broker, "orders", at(ConsistencyLevel::Quorum, 2)).await;
        assert_eq!(older.consistency(), ConsistencyLevel::Leader);
    }
}
