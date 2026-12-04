//! On a cluster engine with Raft set, an in-memory publish goes through the
//! shard's memory group at every write site. Here the fence admits the shard
//! but the runtime holds no group for it, so each site must refuse the write.

use tokio::sync::oneshot;

use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::test_support::leader::{self, EPHEMERAL, Leader, NAMESPACE, TENANT};
use crate::test_support::memory_groups::set_raft_without_groups;

use super::*;

/// A leader with a held lease, and a publish context whose engine has Raft set
/// but no memory group.
async fn groupless() -> (
    Leader,
    PublishContext,
    felix_replication::raft::GroupRuntime,
) {
    let leader = Leader::start().await;
    let _lease = leader.hold_lease();
    let engine = Arc::new(crate::shards::routing::StreamEngine::new(Some(Arc::clone(
        &leader.ingress,
    ))));
    let runtime = set_raft_without_groups(&engine, &leader.broker);
    let ctx = build_publish_context(
        Arc::clone(&leader.broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine,
            ..ClusterContext::default()
        },
    );
    (leader, ctx, runtime)
}

async fn handle(leader: &Leader) -> felix_broker::StreamHandle {
    let handle = leader
        .broker
        .resolve_stream_handle(TENANT, NAMESPACE, EPHEMERAL, 0)
        .await
        .expect("handle");
    assert!(!handle.is_durable(), "the stream is in memory");
    handle
}

async fn send(ctx: &PublishContext, target: PublishTarget) -> anyhow::Result<Option<u64>> {
    let (response, answer) = oneshot::channel();
    ctx.scheduler
        .send(PublishJob {
            headers: None,
            target,
            payloads: vec![Bytes::from_static(b"tick")],
            response: Some(response.into()),
            acked_on_enqueue: false,
            admission_permit: None,
            fenced: None,
            publisher: None,
        })
        .await;
    answer.await.expect("answered")
}

#[tokio::test]
async fn a_worker_publish_to_an_in_memory_shard_without_a_group_is_refused() {
    let (leader, ctx, _runtime) = groupless().await;
    let target = PublishTarget::Resolved {
        handle: handle(&leader).await,
        shard: Some(leader::stream_key(EPHEMERAL)),
        generation: leader::GENERATION,
        fenced: None,
    };
    let answer = send(&ctx, target).await;
    assert!(
        answer.is_err(),
        "acknowledged without a memory group: {answer:?}"
    );
}

#[tokio::test]
async fn an_idempotent_publish_to_an_in_memory_shard_without_a_group_is_refused() {
    let (leader, ctx, _runtime) = groupless().await;
    let target = PublishTarget::Idempotent {
        handle: handle(&leader).await,
        shard: Some(leader::stream_key(EPHEMERAL)),
        generation: leader::GENERATION,
        fenced: None,
        producer_id: 7,
        sequence: 0,
        reuse: felix_broker::SequenceReuse::Refuse,
    };
    let answer = send(&ctx, target).await;
    assert!(
        answer.is_err(),
        "acknowledged without a memory group: {answer:?}"
    );
}

#[tokio::test]
async fn a_direct_publish_to_an_in_memory_shard_without_a_group_is_not_written() {
    use crate::serving::quic::handlers::publish::direct::{
        DirectPublishError, Resolution, publish_direct, resolve_publish,
    };
    let leader = Leader::start().await;
    let _lease = leader.hold_lease();
    let engine = crate::shards::routing::StreamEngine::new(Some(Arc::clone(&leader.ingress)));
    let _runtime = set_raft_without_groups(&engine, &leader.broker);
    let Ok(Resolution::Local(target)) = resolve_publish(
        &leader.broker,
        Some(&leader.ingress),
        None,
        TENANT,
        NAMESPACE,
        EPHEMERAL,
        None,
        None,
    )
    .await
    else {
        panic!("the stream is led here");
    };
    let answer = publish_direct(
        &leader.broker,
        Some(&leader.ingress),
        &engine,
        target,
        &[Bytes::from_static(b"tick")],
        None,
        Duration::from_secs(1),
    )
    .await;
    assert!(
        matches!(answer, Err(DirectPublishError::NotWritten(_))),
        "published without a memory group: {answer:?}"
    );
}
