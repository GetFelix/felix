//! Broker-side refusal of the reserved `felix.` record header prefix across
//! single, batch, idempotent, and unacknowledged publish paths (#2968).

use felix_wire::{ErrorCode, RecordHeaders};

use super::*;

fn header_block(names: &[&str]) -> Bytes {
    RecordHeaders {
        key: None,
        headers: names
            .iter()
            .map(|name| ((*name).to_owned(), Bytes::from_static(b"v")))
            .collect(),
    }
    .encode()
    .expect("encode headers")
}

async fn broker_with_stream() -> Broker {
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
            felix_broker::StreamMetadata::default(),
        )
        .await
        .expect("stream");
    broker
}

fn acked_frame(
    request_id: u64,
    producer: Option<felix_wire::binary::ProducerSequence>,
    payloads: &[&[u8]],
    headers: &[Option<Bytes>],
) -> Frame {
    let bytes = felix_wire::binary::encode_publish_batch_bytes_with_headers(
        Some((request_id, felix_wire::AckMode::PerBatch)),
        producer,
        None,
        None,
        "t1",
        "ns",
        "stream",
        payloads,
        headers,
    )
    .expect("encode acked batch");
    Frame::decode(bytes).expect("decode frame")
}

async fn run_acked(frame: &Frame) -> (Option<PublishJob>, Vec<Outgoing>) {
    let broker = broker_with_stream().await;
    let (publish_ctx, mut rx, _tx) = make_publish_context(4);
    let auth_ctx = make_auth_ctx("t1", &["stream.publish:stream:t1/*/*"]);
    let (out_tx, mut out_rx) = mpsc::channel(4);
    let (throttle_tx, _throttle_rx) = watch::channel(false);
    let (cancel_tx, _cancel_rx) = watch::channel(false);
    handle_acked_binary_publish_batch_control(
        &broker,
        &mut HashMap::default(),
        &mut String::new(),
        &publish_ctx,
        frame,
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

#[tokio::test]
async fn single_publish_with_reserved_header_is_refused() {
    let frame = acked_frame(11, None, &[b"one"], &[Some(header_block(&["felix.sig"]))]);
    let (job, answers) = run_acked(&frame).await;
    assert!(job.is_none(), "reserved header must not be queued");
    assert_eq!(answers.len(), 1);
    match &answers[0] {
        Outgoing::PublishAck {
            request_id,
            code,
            error,
            ..
        } => {
            assert_eq!(*request_id, 11);
            assert_eq!(
                code.as_ref().map(|(c, _)| c),
                Some(&ErrorCode::InvalidRequest)
            );
            let msg = error.as_deref().unwrap_or("");
            assert!(msg.contains("felix."), "unexpected error: {msg}");
        }
        other => panic!("expected binary PublishAck error, got {other:?}"),
    }
}

#[tokio::test]
async fn batch_publish_with_reserved_header_on_any_record_is_refused() {
    let frame = acked_frame(
        12,
        None,
        &[b"first", b"second", b"third"],
        &[
            Some(header_block(&["trace"])),
            None,
            Some(header_block(&["ok", "felix.mqtt.topic"])),
        ],
    );
    let (job, answers) = run_acked(&frame).await;
    assert!(
        job.is_none(),
        "batch with reserved header must not be queued"
    );
    assert_eq!(answers.len(), 1);
    match &answers[0] {
        Outgoing::PublishAck {
            request_id,
            code,
            error,
            ..
        } => {
            assert_eq!(*request_id, 12);
            assert_eq!(
                code.as_ref().map(|(c, _)| c),
                Some(&ErrorCode::InvalidRequest)
            );
            let msg = error.as_deref().unwrap_or("");
            assert!(msg.contains("felix."), "unexpected error: {msg}");
        }
        other => panic!("expected binary PublishAck error, got {other:?}"),
    }
}

#[tokio::test]
async fn idempotent_publish_with_reserved_header_is_refused() {
    let producer = Some(felix_wire::binary::ProducerSequence {
        producer_id: 7,
        sequence: 0,
    });
    let frame = acked_frame(
        13,
        producer,
        &[b"one", b"two"],
        &[None, Some(header_block(&["felix.sig"]))],
    );
    let (job, answers) = run_acked(&frame).await;
    assert!(
        job.is_none(),
        "idempotent batch with reserved header must not be queued"
    );
    assert_eq!(answers.len(), 1);
    match &answers[0] {
        Outgoing::Message(Message::PublishError {
            request_id,
            code,
            message,
            ..
        }) => {
            assert_eq!(*request_id, 13);
            assert_eq!(code.as_ref(), Some(&ErrorCode::InvalidRequest));
            assert!(message.contains("felix."), "unexpected error: {message}");
        }
        other => panic!("expected idempotent PublishError message, got {other:?}"),
    }
}

#[tokio::test]
async fn unacked_control_and_uni_publishes_drop_reserved_headers() {
    let bytes = felix_wire::binary::encode_publish_batch_bytes_with_headers(
        None,
        None,
        None,
        None,
        "t1",
        "ns",
        "stream",
        &[b"one"],
        &[Some(header_block(&["felix.sig"]))],
    )
    .expect("encode unacked batch");
    let frame = Frame::decode(bytes).expect("decode frame");

    let broker = broker_with_stream().await;
    let auth_ctx = make_auth_ctx("t1", &["stream.publish:stream:t1/*/*"]);
    let (cancel_tx, _cancel_rx) = watch::channel(false);

    let (publish_ctx, mut rx, _tx) = make_publish_context(4);
    handle_binary_publish_batch_control(
        &broker,
        &mut HashMap::default(),
        &mut String::new(),
        &publish_ctx,
        &frame,
        Some(&auth_ctx),
        None,
        false,
        &cancel_tx,
    )
    .await
    .expect("control unacked handled");
    assert!(
        rx.try_recv().is_err(),
        "unacked control publish with reserved header must be dropped"
    );

    let (publish_ctx, mut rx, _tx) = make_publish_context(4);
    handle_binary_publish_batch_uni(
        &broker,
        &mut HashMap::default(),
        &mut String::new(),
        &publish_ctx,
        &frame,
        Some(&auth_ctx),
    )
    .await
    .expect("uni unacked handled");
    assert!(
        rx.try_recv().is_err(),
        "unacked uni publish with reserved header must be dropped"
    );
}

#[tokio::test]
async fn non_reserved_lookalike_headers_are_accepted() {
    let frame = acked_frame(
        14,
        None,
        &[b"one"],
        &[Some(header_block(&[
            "felixa",
            "Felix.sig",
            "app.felix.sig",
        ]))],
    );
    let (job, _answers) = run_acked(&frame).await;
    assert!(job.is_some(), "non-reserved header names must be accepted");
}
