//! On a broker whose Raft engine serves in-memory shards, a publish to one
//! passes its memory group alone: no fence, answered under the group's
//! checks. Offset-bearing requests stay refused, with nothing appended.

use tokio::sync::oneshot;

use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::test_support::memory_groups::{EngineServed, LOCAL, engine_served, ticks, ticks_on};

use super::*;

async fn served() -> (EngineServed, PublishContext) {
    let served = engine_served().await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    let ctx = build_publish_context(
        Arc::clone(&served.broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: Arc::clone(&served.engine),
            ..ClusterContext::default()
        },
    );
    (served, ctx)
}

/// The index the group's next write lands at, taken by writing one.
async fn next_index(served: &EngineServed) -> u64 {
    (served
        .runtime
        .write_memory_in_order(
            &ticks(),
            0,
            vec![felix_replication::raft::Record {
                timestamp_micros: 0,
                payload: Bytes::from_static(b"probe"),
                headers: None,
            }],
        )
        .await
        .expect("probe")
        .point()
        .index)
        .get()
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
            publisher: None,
        })
        .await;
    answer.await.expect("answered")
}

/// **A publish to an in-memory shard the engine serves is answered through
/// its memory group**, with no fence in the way, and lands in the group's
/// log.
#[tokio::test]
async fn a_publish_to_an_engine_served_in_memory_shard_lands_in_its_group() {
    let (served, ctx) = served().await;
    let handle = served
        .broker
        .resolve_stream_handle("t1", "ns", "ticks", 0)
        .await
        .expect("handle");
    let before = next_index(&served).await;
    let target = PublishTarget::Resolved {
        handle,
        shard: Some(ticks()),
        generation: 5,
    };
    let answer = send(&ctx, target).await;
    assert!(answer.is_ok(), "refused: {answer:?}");
    assert_eq!(next_index(&served).await, before + 2, "the group missed it");
}

/// **Publishes queued on an in-memory shard's lane are written together**:
/// every publisher is answered, and subscribers get one delivery with the
/// records in the order they were queued.
#[tokio::test]
async fn queued_publishes_to_an_in_memory_shard_are_one_delivery() {
    let (served, ctx) = served().await;
    let handle = served
        .broker
        .resolve_stream_handle("t1", "ns", "ticks", 0)
        .await
        .expect("handle");
    let (mut receiver, _guard) = served
        .broker
        .subscribe("t1", "ns", "ticks", 0)
        .await
        .expect("subscribed")
        .into_parts();
    let sent: Vec<Bytes> = (0..8).map(|n| Bytes::from(format!("tick-{n}"))).collect();
    let mut answers = Vec::new();
    for payload in &sent {
        let (response, answer) = oneshot::channel();
        ctx.scheduler
            .send(PublishJob {
                headers: None,
                target: PublishTarget::Resolved {
                    handle: handle.clone(),
                    shard: Some(ticks()),
                    generation: 5,
                },
                payloads: vec![payload.clone()],
                response: Some(response.into()),
                acked_on_enqueue: false,
                admission_permit: None,
                publisher: None,
            })
            .await;
        answers.push(answer);
    }
    for answer in answers {
        let answer: anyhow::Result<Option<u64>> = answer.await.expect("answered");
        assert!(answer.is_ok(), "refused: {answer:?}");
    }
    let envelope = tokio::time::timeout(std::time::Duration::from_secs(10), receiver.recv())
        .await
        .expect("delivered in time")
        .expect("subscription open");
    assert_eq!(envelope.payloads(), sent.as_slice());
}

/// **A memory group refuses every offset-bearing request**, with the
/// refusal an in-memory stream always gave, and appends nothing for it.
#[tokio::test]
async fn a_memory_group_refuses_every_offset_bearing_request() {
    let (served, ctx) = served().await;
    let before = next_index(&served).await;

    let conditional = crate::serving::commit_ops::publish_at(
        &served.broker,
        &ctx,
        "t1",
        "ns",
        "ticks",
        None,
        Some(0),
        vec![Bytes::from_static(b"tick")],
        0,
        None,
    )
    .await;
    // `ExpectedOffsetNeedsDurableStream`, as before the switch: invalid,
    // not worth a retry.
    let refused = format!("{conditional:?}");
    assert!(
        refused.contains("InvalidRequest") && refused.contains("Fatal"),
        "a conditional publish was not refused as needing a durable stream: {refused}",
    );

    let trimmed = crate::serving::commit_ops::trim_at(
        &served.broker,
        &ctx,
        "t1",
        "ns",
        "ticks",
        0,
        1,
        0,
        Bytes::new(),
    )
    .await;
    let refused = format!("{:?}", trimmed.as_ref().map(|_| ()));
    assert!(
        refused.contains("InvalidRequest") && refused.contains("Fatal"),
        "a trim was not refused as needing a durable stream: {refused}",
    );

    assert_eq!(
        next_index(&served).await,
        before + 1,
        "a refused request appended to the memory group",
    );
}
