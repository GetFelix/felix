//! A broker without a disk runs each cache as a memory group.

use std::time::Duration;

use super::*;
use crate::serving::forward::{CacheRequest, ForwardCredential};
use crate::serving::quic::client_error::ClientError;

const TIMEOUT: Duration = Duration::from_secs(10);

async fn op(
    engine: &StreamEngine,
    cache: &str,
    key: &str,
    request: CacheRequest,
) -> anyhow::Result<CacheAnswer> {
    apply_cache_request(
        (engine, TIMEOUT),
        None,
        None,
        &ForwardCredential::from(""),
        TENANT,
        NAMESPACE,
        cache,
        key,
        request,
        None,
    )
    .await
}

async fn get(engine: &StreamEngine, cache: &str, key: &str) -> Option<Bytes> {
    op(engine, cache, key, CacheRequest::Get)
        .await
        .expect("get")
        .value
}

/// **A value put with a TTL is read until it lapses and never after**, on a
/// broker without a disk, and the memory group deletes it.
#[tokio::test]
async fn a_memory_cache_stops_serving_a_value_once_its_ttl_lapses() {
    let (_broker, started, stop) = super::raft::diskless().await;
    let engine = &started.engine;
    op(
        engine,
        CACHE,
        "ttl",
        put_request(Bytes::from_static(b"v"), Some(Duration::from_millis(200))),
    )
    .await
    .expect("put");
    assert_eq!(
        get(engine, CACHE, "ttl").await,
        Some(Bytes::from_static(b"v"))
    );
    assert!(engine.serves_in_memory(&cache_key(0)), "not a memory group");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        get(engine, CACHE, "ttl").await,
        None,
        "an expired value was read"
    );
    stop.cancel();
    started.shutdown().await;
}

/// **The first operation on a cache registered after the broker started is
/// served**, its memory group opened on demand rather than refused until the
/// feed's next pass.
#[tokio::test]
async fn a_new_cache_is_served_from_its_first_write() {
    let (broker, started, stop) = super::raft::diskless().await;
    broker
        .register_cache(
            TENANT,
            NAMESPACE,
            "fresh",
            felix_broker::CacheMetadata::default(),
        )
        .await
        .expect("registered");
    op(
        &started.engine,
        "fresh",
        "k",
        put_request(Bytes::from_static(b"first"), None),
    )
    .await
    .expect("the first write to a new cache was refused");
    assert_eq!(
        get(&started.engine, "fresh", "k").await,
        Some(Bytes::from_static(b"first"))
    );
    stop.cancel();
    started.shutdown().await;
}

/// **A cache deleted and created again starts empty**, and the deleted
/// incarnation's group is closed with the delete, so no write to the new
/// incarnation lands in the old group and is lost with it.
#[tokio::test]
async fn a_recreated_cache_starts_empty_in_a_new_group() {
    let (broker, started, stop) = super::raft::diskless().await;
    let engine = &started.engine;
    op(
        engine,
        CACHE,
        "k",
        put_request(Bytes::from_static(b"old"), None),
    )
    .await
    .expect("put");
    assert!(
        broker
            .unregister_cache(TENANT, NAMESPACE, CACHE)
            .await
            .expect("unregistered")
    );
    assert!(
        !engine.serves_in_memory(&cache_key(0)),
        "the deleted cache's group still serves"
    );
    broker
        .register_cache(
            TENANT,
            NAMESPACE,
            CACHE,
            felix_broker::CacheMetadata {
                incarnation: crate::shards::raft::tests::INCARNATION + 1,
                ..Default::default()
            },
        )
        .await
        .expect("registered again");
    assert_eq!(
        get(engine, CACHE, "k").await,
        None,
        "the old value survived"
    );
    op(
        engine,
        CACHE,
        "k",
        put_request(Bytes::from_static(b"new"), None),
    )
    .await
    .expect("put");
    assert_eq!(
        get(engine, CACHE, "k").await,
        Some(Bytes::from_static(b"new"))
    );
    stop.cancel();
    started.shutdown().await;
}

/// **Counters stay refused on a broker without a disk**, for good: a sum any
/// restart resets is worse than none. The cache's memory group never takes
/// an add.
#[tokio::test]
async fn a_broker_without_a_disk_refuses_counters() {
    let (broker, started, stop) = super::raft::diskless().await;
    let refused = apply_counter_op(
        &broker,
        (&started.engine, TIMEOUT),
        None,
        None,
        &ForwardCredential::from(""),
        TENANT,
        NAMESPACE,
        CACHE,
        "hits",
        CacheRequest::CounterAdd { delta: 1 },
    )
    .await
    .expect_err("a counter add was taken");
    let client = ClientError::from_anyhow(&refused);
    assert_eq!(client.retry(), felix_wire::RetryClass::Fatal, "{client:?}");
    stop.cancel();
    started.shutdown().await;
}
