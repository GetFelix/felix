//! A stream and a cache may share a name: deleting one must leave the
//! other's group alone.
use super::*;

/// A broker leading stream `orders` and cache `orders`, each in its own group.
async fn both_led(root: &Path) -> (Arc<Broker>, Arc<RaftShards>, ShardKey, ShardKey) {
    let broker = cache_broker(root, "orders").await;
    let shards = shards(&broker);
    let stream = key("orders", 0);
    let cache = ShardKey {
        kind: ShardKind::Cache,
        ..stream.clone()
    };
    let placed = || [&stream, &cache].map(|key| assigned(key.clone(), INCARNATION));
    shards.take(&mut assignments(placed())).await;
    let targets = placed().map(|assignment| stored(assignment, &[&shards]));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while shards.leading(&stream).is_none() || shards.leading(&cache).is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out: both groups to be led"
        );
        shards.take(&mut assignments(targets.clone())).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (broker, shards, stream, cache)
}

/// **Deleting a stream leaves an older cache of the same name serving.**
/// Closed with it, the cache would end its watches and refuse every call
/// until a later pass opened the member and the group elected again.
#[tokio::test]
async fn deleting_a_stream_leaves_the_cache_of_its_name_open() {
    let root = tempfile::tempdir().expect("tempdir");
    let (broker, shards, stream, cache) = both_led(root.path()).await;
    let log = shards.log_of(&cache).await.expect("the cache's member");
    let term = shards.leading(&cache);

    // Created after the cache, so its incarnation covers the cache's.
    broker
        .delete_stream_through("t1", "ns", "orders", INCARNATION + 1)
        .await
        .expect("delete");

    assert!(shards.runtime.status(&stream).is_none(), "still open");
    assert!(!log.is_closed(), "the cache's log was closed");
    assert_eq!(shards.leading(&cache), term, "the cache lost its leader");
    EngineShards::shutdown(&*shards).await;
}

/// **Deleting a cache leaves an older stream of the same name serving**, and
/// closes the cache's own member before its directory goes.
#[tokio::test]
async fn deleting_a_cache_leaves_the_stream_of_its_name_open() {
    let root = tempfile::tempdir().expect("tempdir");
    let (broker, shards, stream, cache) = both_led(root.path()).await;
    let stream_log = shards.log_of(&stream).await.expect("the stream's member");
    let cache_log = shards.log_of(&cache).await.expect("the cache's member");
    let term = shards.leading(&stream);

    broker
        .remove_cache_from_catalog("t1", "ns", "orders", Some(INCARNATION + 1))
        .await
        .expect("delete");

    assert!(cache_log.is_closed(), "the log outlived its directory");
    assert!(shards.runtime.status(&cache).is_none(), "still open");
    assert!(!stream_log.is_closed(), "the stream's log was closed");
    assert_eq!(shards.leading(&stream), term, "the stream lost its leader");
    EngineShards::shutdown(&*shards).await;
}
