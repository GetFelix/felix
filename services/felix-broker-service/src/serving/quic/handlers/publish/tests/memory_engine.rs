//! On a broker whose Raft engine serves in-memory shards, a publish to one
//! passes its memory group alone: no fence, answered under the group's
//! checks. Offset-bearing requests stay refused, with nothing appended.

use tokio::sync::oneshot;

use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::test_support::memory_groups::{EngineServed, LOCAL, engine_served, ticks, ticks_on};

use super::*;

async fn served() -> (EngineServed, PublishContext) {
    served_with(&BrokerConfig::default()).await
}

async fn served_with(config: &BrokerConfig) -> (EngineServed, PublishContext) {
    let served = engine_served().await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    let ctx = build_publish_context(
        Arc::clone(&served.broker),
        config,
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

/// Queue one publish per entry on the shard's lane, then wait for every
/// answer. Nothing runs in between, so all are queued behind the first.
async fn queue_together(
    ctx: &PublishContext,
    handle: &felix_broker::StreamHandle,
    generation: u64,
    publishes: &[(Vec<Bytes>, Option<&'static str>)],
) -> Vec<anyhow::Result<Option<u64>>> {
    let mut waiting = Vec::new();
    for (payloads, publisher) in publishes {
        let (response, answer) = oneshot::channel();
        ctx.scheduler
            .send(PublishJob {
                headers: None,
                target: PublishTarget::Resolved {
                    handle: handle.clone(),
                    shard: Some(ticks()),
                    generation,
                },
                payloads: payloads.clone(),
                response: Some(response.into()),
                acked_on_enqueue: false,
                admission_permit: None,
                publisher: publisher.map(|name| Bytes::from_static(name.as_bytes())),
            })
            .await;
        waiting.push(answer);
    }
    let mut answers = Vec::new();
    for answer in waiting {
        answers.push(answer.await.expect("answered"));
    }
    answers
}

/// What subscribers get for `publishes` queued together: each delivery's
/// records and publisher.
async fn deliveries(
    config: &BrokerConfig,
    publishes: &[(Vec<Bytes>, Option<&'static str>)],
) -> Vec<(Vec<Bytes>, Option<Bytes>)> {
    let (served, ctx) = served_with(config).await;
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
    for answer in queue_together(&ctx, &handle, 5, publishes).await {
        assert!(answer.is_ok(), "refused: {answer:?}");
    }
    let records: usize = publishes.iter().map(|(payloads, _)| payloads.len()).sum();
    let mut got = Vec::new();
    let mut seen = 0;
    while seen < records {
        let envelope = tokio::time::timeout(std::time::Duration::from_secs(10), receiver.recv())
            .await
            .expect("delivered in time")
            .expect("subscription open");
        seen += envelope.len();
        got.push((envelope.payloads().to_vec(), envelope.publisher().cloned()));
    }
    got
}

fn tick(n: usize) -> Bytes {
    Bytes::from(format!("tick-{n}"))
}

/// **Publishes queued on an in-memory shard's lane are written together**:
/// every publisher is answered, and subscribers get one delivery with the
/// records in the order they were queued.
#[tokio::test]
async fn queued_publishes_to_an_in_memory_shard_are_one_delivery() {
    let sent: Vec<_> = (0..9).map(|n| (vec![tick(n)], None)).collect();
    let got = deliveries(&BrokerConfig::default(), &sent).await;
    assert_eq!(got, [((0..9).map(tick).collect(), None)]);
}

/// **A short queue is written one publish at a time**: a group of a few costs
/// more than it saves.
#[tokio::test]
async fn a_few_queued_in_memory_publishes_are_written_alone() {
    let sent: Vec<_> = (0..8).map(|n| (vec![tick(n)], None)).collect();
    let got = deliveries(&BrokerConfig::default(), &sent).await;
    let alone: Vec<_> = (0..8).map(|n| (vec![tick(n)], None)).collect();
    assert_eq!(got, alone);
}

/// **A record is never delivered under another publisher's name**, with
/// publisher recording off, as it is by default: an in-memory stream names
/// the publisher either way.
#[tokio::test]
async fn queued_in_memory_publishes_keep_their_publisher() {
    let mut sent = vec![
        (vec![tick(0)], Some("alice")),
        (vec![tick(1)], Some("alice")),
        (vec![tick(2)], Some("bob")),
        (vec![tick(3)], Some("alice")),
    ];
    // Enough behind them that each one could take a group.
    sent.extend((4..14).map(|n| (vec![tick(n)], Some("carol"))));
    let got = deliveries(&BrokerConfig::default(), &sent).await;
    let alice = Some(Bytes::from_static(b"alice"));
    let bob = Some(Bytes::from_static(b"bob"));
    let carol = Some(Bytes::from_static(b"carol"));
    assert_eq!(
        got,
        [
            (vec![tick(0), tick(1)], alice.clone()),
            (vec![tick(2)], bob),
            (vec![tick(3)], alice),
            ((4..14).map(tick).collect(), carol),
        ]
    );
}

/// **A group stays within one event frame**, whichever limit sets it, so
/// subscribers keep sharing one encoded frame.
#[tokio::test]
async fn queued_in_memory_publishes_stay_within_an_event_frame() {
    let limits: [fn(&mut BrokerConfig); 3] = [
        |config| config.event_batch_max_events = 2,
        |config| config.fanout_batch_size = 2,
        |config| config.event_batch_max_bytes = 2 * tick(0).len(),
    ];
    let sent: Vec<_> = (0..11).map(|n| (vec![tick(n)], None)).collect();
    for (at, limit) in limits.into_iter().enumerate() {
        let mut config = BrokerConfig::default();
        limit(&mut config);
        let got = deliveries(&config, &sent).await;
        // The rest are too few to group.
        assert_eq!(
            got[..2],
            [
                (vec![tick(0), tick(1)], None),
                (vec![tick(2), tick(3)], None),
            ],
            "limit {at}"
        );
    }
}

/// **A refused group answers every publish in it.**
#[tokio::test]
async fn a_refused_in_memory_group_answers_every_member() {
    let (served, ctx) = served().await;
    let handle = served
        .broker
        .resolve_stream_handle("t1", "ns", "ticks", 0)
        .await
        .expect("handle");
    let sent: Vec<_> = (0..12).map(|n| (vec![tick(n)], None)).collect();
    let answers = queue_together(&ctx, &handle, 4, &sent).await;
    assert_eq!(answers.len(), 12);
    assert!(answers.iter().all(Result::is_err), "{answers:?}");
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
