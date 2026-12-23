//! A forward to a durable shard whose Raft group closed after the request was
//! dispatched here.

use super::*;
use crate::shards::raft::tests as fixture;
use crate::shards::routing::EngineShards;

/// **A forward whose group is gone by the time it is looked up is refused as
/// retryable, and nothing is written.** The routes still say this broker
/// leads the shard, and its log is still open, so only the write's own checks
/// are left to refuse it.
#[tokio::test]
async fn a_forward_whose_group_closed_after_dispatch_is_refused_unwritten() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    let shards = fixture::shards(&broker);
    let orders = fixture::key(STREAM, 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;

    // Dispatched by the member that leads the shard, then looked up where
    // no group is left.
    let closed = fixture::held_shards(&broker);
    let router = router_at(fixture::INCARNATION);
    let ingress = Arc::new(IngressRouter::new(Arc::clone(&router)));
    ingress.set_engine_shards(Arc::clone(&shards) as Arc<dyn EngineShards>);
    let engine = StreamEngine::new(Some(ingress));
    engine.set_raft(Arc::clone(&closed));
    let handler = ForwardingHandler::new(
        Arc::clone(&broker),
        Arc::new(engine),
        router,
        "10.0.0.1:7001".to_string(),
        Duration::from_secs(1),
        Credentials::new().auth,
    );
    let plain = forwarded();
    let mut sequenced = forwarded();
    sequenced.producer = Some(ForwardProducer {
        producer_id: 7,
        sequence: 0,
        per_record: false,
    });
    for publish in [plain, sequenced] {
        let answer = handler.apply(publish).await;
        let InternalMessage::ForwardPublishError(err) = answer else {
            panic!("not refused: {answer:?}");
        };
        assert_eq!(err.code, ErrorCode::Unavailable, "{err:?}");
        assert!(err.detail.contains("stopped serving it"), "{err:?}");
    }
    let stored = broker
        .read_durable(TENANT, NAMESPACE, STREAM, 0, 0, 1 << 20)
        .await
        .expect("read");
    assert!(stored.is_empty(), "written past the group: {stored:?}");
    EngineShards::shutdown(&*closed).await;
    EngineShards::shutdown(&*shards).await;
}
