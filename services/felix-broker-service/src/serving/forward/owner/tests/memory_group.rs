//! A forwarded publish to an in-memory shard goes through the shard's memory
//! group when this broker runs Raft.

use super::*;
use crate::test_support::memory_groups::set_raft_without_groups;

#[tokio::test]
async fn a_forward_to_an_in_memory_shard_without_a_group_is_refused() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant(TENANT).await.expect("tenant");
    broker
        .register_namespace(TENANT, NAMESPACE)
        .await
        .expect("namespace");
    broker
        .register_stream(
            TENANT,
            NAMESPACE,
            STREAM,
            StreamMetadata {
                durable: false,
                shards: 1,
                ..Default::default()
            },
        )
        .await
        .expect("stream");
    let broker = Arc::new(broker);
    let mut runtime = None;
    let handler = handler_on(
        Arc::clone(&broker),
        Duration::from_secs(1),
        Credentials::new().auth,
        router(),
        |engine| runtime = Some(set_raft_without_groups(engine, &broker)),
    );

    let answer = handler.apply(forwarded()).await;
    assert!(
        matches!(answer, InternalMessage::ForwardPublishError(_)),
        "acknowledged without a memory group: {answer:?}"
    );
    drop(runtime);
}
