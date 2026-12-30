//! A publish that names its shard goes there, and only to a shard the stream
//! has.

use felix_wire::Frame;
use felix_wire::routing::{ShardRouting, shard_for_routing};

use super::routing::ingress_with_routing;
use super::*;
use crate::serving::quic::handlers::publish::route::{
    DeclaredWidth, named_shard, resolve_declared_shard, resolve_publish_shard,
};

/// A named shard is used as given, not hashed, whatever key rides with it.
#[tokio::test]
async fn a_named_shard_is_used_instead_of_the_key() {
    let (mut context, _rx, _tx) = make_publish_context(1);
    context.ingress = Some(Arc::new(ingress_with_routing(4, ShardRouting::Modulo)));
    let key = Some(&b"d00"[..]);
    let hashed = shard_for_routing(ShardRouting::Modulo, 4, key);
    for shard in 0..4 {
        assert_eq!(
            resolve_publish_shard(&context, "t1", "ns", "stream", key, Some(shard))
                .expect("in range"),
            shard
        );
    }
    assert_eq!(
        resolve_publish_shard(&context, "t1", "ns", "stream", key, None).expect("keyed"),
        hashed
    );
}

/// A shard at or past the stream's width is refused, never wrapped onto
/// another shard.
#[tokio::test]
async fn a_shard_out_of_range_is_refused() {
    let (mut context, _rx, _tx) = make_publish_context(1);
    context.ingress = Some(Arc::new(ingress_with_routing(4, ShardRouting::Modulo)));
    for shard in [4, 5, u32::MAX] {
        let refusal = named_shard(&context, "t1", "ns", "stream", shard).expect_err("out of range");
        assert_eq!(*refusal.code(), felix_wire::ErrorCode::InvalidRequest);
        assert_eq!(refusal.retry(), felix_wire::RetryClass::Fatal);
    }
}

/// A broker with no cluster serves one shard per stream, so only shard 0 is
/// in range.
#[tokio::test]
async fn a_single_node_has_only_shard_zero() {
    let (context, _rx, _tx) = make_publish_context(1);
    assert_eq!(
        named_shard(&context, "t1", "ns", "stream", 0).expect("shard 0"),
        0
    );
    named_shard(&context, "t1", "ns", "stream", 1).expect_err("shard 1");
}

/// No width chose a named shard, so a declared width does not check it: a
/// stale declaration does not refuse it, and a range check still does.
#[tokio::test]
async fn a_named_shard_skips_the_declared_width() {
    let (mut context, _rx, _tx) = make_publish_context(1);
    context.ingress = Some(Arc::new(ingress_with_routing(8, ShardRouting::JumpHash)));
    let stale = DeclaredWidth {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "stream".to_string(),
        shards: 4,
        routing: ShardRouting::Modulo,
    };
    let key = Some(&b"k"[..]);
    assert_eq!(
        resolve_declared_shard(&context, Some(&stale), "t1", "ns", "stream", key, Some(6))
            .expect("named"),
        6
    );
    let refusal =
        resolve_declared_shard(&context, Some(&stale), "t1", "ns", "stream", key, Some(8))
            .expect_err("out of range");
    assert_eq!(*refusal.code(), felix_wire::ErrorCode::InvalidRequest);
}

#[tokio::test]
async fn a_named_shard_before_first_routing_publish_answers_not_ready() {
    let router = Arc::new(felix_router::ShardRouter::new(
        "broker-a",
        "us-west-2",
        felix_router::RegionRouter::new("us-west-2".to_string()),
    ));
    let ingress = Arc::new(crate::shards::routing::IngressRouter::new_awaiting_feed(
        router,
    ));
    let (mut context, _rx, _tx) = make_publish_context(1);
    context.ingress = Some(Arc::clone(&ingress));

    let err = named_shard(&context, "t1", "ns", "orders", 2)
        .expect_err("shard 2 before first routing publish");
    assert_eq!(
        err.detail().and_then(|d| d.reason.as_deref()),
        Some(felix_wire::shard_unavailable_reason::NOT_READY)
    );

    ingress.publish(felix_router::RoutingTable::default(), &HashMap::default());
    let err = named_shard(&context, "t1", "ns", "orders", 2)
        .expect_err("shard 2 after empty routing publish");
    assert_eq!(
        err.detail().and_then(|d| d.reason.as_deref()),
        Some(felix_wire::shard_unavailable_reason::NOT_ASSIGNED)
    );
}

/// An acknowledged publish to a shard the stream does not have is answered
/// with `invalid_request`, and nothing is queued.
#[tokio::test]
async fn an_acked_publish_out_of_range_is_answered_and_not_written() {
    let broker = broker_with_stream().await;
    let (publish_ctx, mut rx, _tx) = make_publish_context(1);
    let mut cache = HashMap::default();
    let mut key = String::new();
    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = watch::channel(false);
    let (cancel_tx, _cancel_rx) = watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(
        AckTimeoutState::new(Instant::now()),
    ));
    handle_publish_batch_message(
        &broker,
        &publish_ctx,
        None,
        &mut cache,
        &mut key,
        false,
        false,
        AckEncoding::Binary,
        &out_ack_tx,
        &out_ack_depth,
        &ack_throttle_tx,
        &ack_timeout_state,
        &cancel_tx,
        &CommitAcks::detached(Arc::new(Semaphore::new(1))),
        "t1".to_string(),
        "ns".to_string(),
        "stream".to_string(),
        vec![Bytes::from_static(b"payload")],
        None,
        None,
        Some(1),
        Some(7),
        Some(felix_wire::AckMode::PerBatch),
        false,
        String::new(),
        None,
    )
    .await
    .expect("handled");
    match out_ack_rx.recv().await {
        Some(Outgoing::PublishAck {
            request_id: 7,
            code: Some((felix_wire::ErrorCode::InvalidRequest, _)),
            error: Some(message),
            ..
        }) => assert!(message.contains("out of range"), "{message}"),
        other => panic!("expected invalid_request, got {other:?}"),
    }
    assert!(rx.try_recv().is_err(), "a refused publish was queued");
}

/// A stream the routing snapshot does not know yet, as on an entry broker
/// just after the stream is created, is not refused as out of range: the
/// shard may well exist, so the answer is retryable.
#[tokio::test]
async fn a_stream_not_routed_yet_is_retryable_not_out_of_range() {
    let (mut context, _rx, _tx) = make_publish_context(1);
    context.ingress = Some(Arc::new(ingress_with_routing(4, ShardRouting::Modulo)));
    let refusal = named_shard(&context, "t1", "ns", "just-created", 3).expect_err("unrouted");
    assert_eq!(*refusal.code(), felix_wire::ErrorCode::ShardUnavailable);
    assert_ne!(refusal.retry(), felix_wire::RetryClass::Fatal);
    assert_eq!(
        named_shard(&context, "t1", "ns", "just-created", 0).expect("shard 0"),
        0
    );
}

/// A batch frame naming `shard`, acked when `request_id` is given.
fn named_shard_frame(shard: u32, request_id: Option<u64>) -> Frame {
    let bytes = felix_wire::binary::encode_publish_batch_bytes_with_headers(
        request_id.map(|id| (id, felix_wire::AckMode::PerBatch)),
        None,
        Some(shard),
        None,
        "t1",
        "ns",
        "stream",
        &[b"payload"],
        &[None],
    )
    .expect("encode batch");
    Frame::decode(bytes).expect("decode frame")
}

/// A broker whose stream has the four shards the routing table names.
async fn broker_with_four_shards() -> Broker {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "ns")
        .await
        .expect("namespace");
    broker
        .register_stream(
            "t1",
            "ns",
            "stream",
            felix_broker::StreamMetadata {
                shards: 4,
                ..Default::default()
            },
        )
        .await
        .expect("stream");
    broker
}

/// The shard a queued job was resolved to.
fn queued_shard(job: &PublishJob) -> u32 {
    match &job.target {
        PublishTarget::Resolved {
            shard: Some(key), ..
        } => key.shard,
        _ => panic!("expected a job resolved to a shard"),
    }
}

async fn acked_named_shard(shard: u32) -> (Option<PublishJob>, Vec<Outgoing>) {
    let broker = broker_with_four_shards().await;
    let (mut publish_ctx, mut rx, _tx) = make_publish_context(2);
    publish_ctx.ingress = Some(Arc::new(ingress_with_routing(4, ShardRouting::Modulo)));
    let auth_ctx = make_auth_ctx("t1", &["stream.publish:stream:t1/*/*"]);
    let (out_tx, mut out_rx) = mpsc::channel(4);
    let (throttle_tx, _throttle_rx) = watch::channel(false);
    let (cancel_tx, _cancel_rx) = watch::channel(false);
    handle_acked_binary_publish_batch_control(
        &broker,
        &mut HashMap::default(),
        &mut String::new(),
        &publish_ctx,
        &named_shard_frame(shard, Some(7)),
        Some(&auth_ctx),
        None,
        false,
        false,
        false,
        &out_tx,
        &Arc::new(AtomicUsize::new(0)),
        &throttle_tx,
        &Arc::new(parking_lot::Mutex::new(
            AckTimeoutState::new(Instant::now()),
        )),
        &cancel_tx,
        &CommitAcks::detached(Arc::new(Semaphore::new(1))),
    )
    .await
    .expect("handled");
    let mut answers = Vec::new();
    while let Ok(answer) = out_rx.try_recv() {
        answers.push(answer);
    }
    (rx.try_recv().ok(), answers)
}

/// **An acked binary batch lands on the shard it names.** The key would hash
/// elsewhere; the broker uses the shard as given.
#[tokio::test]
async fn an_acked_binary_batch_lands_on_its_named_shard() {
    for shard in 0..4 {
        let (job, answers) = acked_named_shard(shard).await;
        let job = job.unwrap_or_else(|| panic!("shard {shard}: nothing queued: {answers:?}"));
        assert_eq!(queued_shard(&job), shard);
    }
}

/// An acked binary batch naming a shard the stream lacks is answered
/// `invalid_request` and writes nothing.
#[tokio::test]
async fn an_acked_binary_batch_to_a_missing_shard_is_refused() {
    let (job, answers) = acked_named_shard(4).await;
    assert!(job.is_none(), "a refused batch was queued");
    match answers.as_slice() {
        [
            Outgoing::PublishAck {
                request_id: 7,
                code: Some((felix_wire::ErrorCode::InvalidRequest, _)),
                error: Some(_),
                ..
            },
        ] => {}
        other => panic!("expected invalid_request, got {other:?}"),
    }
}

/// Unacked, a batch naming a shard goes there, and one naming a shard the
/// stream lacks is dropped.
#[tokio::test]
async fn an_unacked_binary_batch_follows_its_named_shard() {
    let auth_ctx = make_auth_ctx("t1", &["stream.publish:stream:t1/*/*"]);
    for (shard, expected) in [(3, Some(3)), (4, None)] {
        let broker = broker_with_four_shards().await;
        let (mut publish_ctx, mut rx, _tx) = make_publish_context(2);
        publish_ctx.ingress = Some(Arc::new(ingress_with_routing(4, ShardRouting::Modulo)));
        handle_binary_publish_batch_control(
            &broker,
            &mut HashMap::default(),
            &mut String::new(),
            &publish_ctx,
            &named_shard_frame(shard, None),
            Some(&auth_ctx),
            None,
            false,
            &watch::channel(false).0,
        )
        .await
        .expect("handled");
        assert_eq!(rx.try_recv().ok().as_ref().map(queued_shard), expected);
    }
}

/// The uni stream has no answer to give, so a batch naming a missing shard is
/// dropped; one naming a shard it has goes there.
#[tokio::test]
async fn a_uni_binary_batch_follows_its_named_shard() {
    let auth_ctx = make_auth_ctx("t1", &["stream.publish:stream:t1/*/*"]);
    for (shard, expected) in [(2, Some(2)), (4, None)] {
        let broker = broker_with_four_shards().await;
        let (mut publish_ctx, mut rx, _tx) = make_publish_context(2);
        publish_ctx.ingress = Some(Arc::new(ingress_with_routing(4, ShardRouting::Modulo)));
        handle_binary_publish_batch_uni(
            &broker,
            &mut HashMap::default(),
            &mut String::new(),
            &publish_ctx,
            &named_shard_frame(shard, None),
            Some(&auth_ctx),
        )
        .await
        .expect("handled");
        assert_eq!(rx.try_recv().ok().as_ref().map(queued_shard), expected);
    }
}

/// The request counters this thread's recorder holds.
fn counted(handle: &metrics_exporter_prometheus::PrometheusHandle) -> Vec<String> {
    handle
        .render()
        .lines()
        .filter(|line| line.starts_with("felix_publish_requests_total"))
        .map(str::to_string)
        .collect()
}

/// One refused publish is one request: the router's reason is the only label
/// it moves, on every binary path.
#[tokio::test]
async fn a_refused_binary_batch_is_counted_once_under_its_reason() {
    let expected = [r#"felix_publish_requests_total{result="shard_out_of_range"} 1"#];
    let auth_ctx = make_auth_ctx("t1", &["stream.publish:stream:t1/*/*"]);
    for path in ["acked", "unacked", "uni"] {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = metrics::set_default_local_recorder(&recorder);
        let broker = broker_with_four_shards().await;
        let (mut publish_ctx, mut rx, _tx) = make_publish_context(2);
        publish_ctx.ingress = Some(Arc::new(ingress_with_routing(4, ShardRouting::Modulo)));
        match path {
            "acked" => {
                let (_job, answers) = acked_named_shard(4).await;
                assert_eq!(answers.len(), 1, "the refusal was not answered");
            }
            "unacked" => handle_binary_publish_batch_control(
                &broker,
                &mut HashMap::default(),
                &mut String::new(),
                &publish_ctx,
                &named_shard_frame(4, None),
                Some(&auth_ctx),
                None,
                false,
                &watch::channel(false).0,
            )
            .await
            .expect("handled"),
            _ => handle_binary_publish_batch_uni(
                &broker,
                &mut HashMap::default(),
                &mut String::new(),
                &publish_ctx,
                &named_shard_frame(4, None),
                Some(&auth_ctx),
            )
            .await
            .map(|_| ())
            .expect("handled"),
        }
        assert!(
            rx.try_recv().is_err(),
            "{path}: a refused publish was queued"
        );
        assert_eq!(counted(&handle), expected, "{path}");
    }
}
