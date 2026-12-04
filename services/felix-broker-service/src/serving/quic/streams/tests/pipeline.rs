//! A pipelining stream: its publishes are answered in request order, and its
//! window stops the reads when it is full.

use super::*;
use crate::serving::quic::handlers::publish::AckEncoding;
use crate::serving::quic::handlers::publish::AckOrder;

fn pipelining_auth(fixture: &AuthFixture) -> Message {
    felix_wire::baseline_auth(&fixture.tenant_id, &fixture.token)
}

fn acked_publish(request_id: u64) -> Frame {
    binary_acked_publish_frame(
        request_id,
        "t1",
        "default",
        "updates",
        format!("record-{request_id}").as_bytes(),
    )
}

/// A successful binary ack, as the publish path queues it.
fn ack_ok(request_id: u64) -> Outgoing {
    AckEncoding::Binary.ok(request_id, None)
}

fn answered(outgoing: &Outgoing) -> Option<u64> {
    match outgoing {
        Outgoing::PublishAck {
            request_id,
            error: None,
            ..
        } => Some(*request_id),
        _ => None,
    }
}

/// A connection to a server that accepts it and does nothing else, for the
/// control loops to run on.
pub(super) async fn idle_connection() -> Result<QuicConnection> {
    let (server_config, cert) = build_server_config()?;
    let server = QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?;
    let addr = server.local_addr()?;
    tokio::spawn(async move {
        let _connection = server.accept().await?;
        tokio::time::sleep(Duration::from_secs(5)).await;
        Result::<()>::Ok(())
    });
    let client = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        build_quinn_client_config(cert)?,
        TransportConfig::default(),
    )?;
    client.connect(addr, "localhost").await
}

/// A broker holding `t1/default/updates`.
async fn updates_broker() -> Result<Arc<Broker>> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream("t1", "default", "updates", Default::default())
        .await?;
    Ok(broker)
}

/// One pipelining stream's control loop reading `frames`, with no writer:
/// nothing releases its answers, so every slot it takes stays taken until the
/// test hands an answer to the returned order.
fn spawn_pipelining_stream(
    broker: &Arc<Broker>,
    connection: &QuicConnection,
    auth: &AuthFixture,
    publish_ctx: &PublishContext,
    frames: Vec<Frame>,
) -> (
    tokio::task::JoinHandle<Result<bool>>,
    mpsc::Receiver<Outgoing>,
    Arc<AckOrder>,
) {
    let mut source = TestFrameSource::new(frames.into_iter().map(|f| Ok(Some(f))).collect());
    let (out_ack_tx, out_ack_rx) = mpsc::channel(8);
    let (ack_throttle_tx, ack_throttle_rx) = watch::channel(false);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let commit_acks = CommitAcks::for_test(&out_ack_tx, Arc::new(Semaphore::new(8)));
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let order = Arc::new(AckOrder::new());
    let loop_order = Arc::clone(&order);
    let broker = Arc::clone(broker);
    let connection = connection.clone();
    let auth = Arc::clone(&auth.auth);
    let publish_ctx = publish_ctx.clone();
    let control = tokio::spawn(async move {
        let mut scratch = crate::serving::quic::FrameScratch::new();
        run_control_loop(
            &mut source,
            broker,
            connection,
            BrokerConfig::default(),
            auth,
            publish_ctx,
            HashMap::default(),
            String::new(),
            out_ack_tx,
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            ack_throttle_rx,
            ack_throttle_tx,
            ack_timeout_state,
            cancel_tx,
            cancel_rx,
            commit_acks,
            &mut scratch,
            loop_order,
        )
        .await
    });
    (control, out_ack_rx, order)
}

/// Read publish answers off `out_ack_rx` until there are `count`, failing if
/// one takes longer than `wait`. `AuthOk` must grant a window.
async fn read_answers(
    out_ack_rx: &mut mpsc::Receiver<Outgoing>,
    count: usize,
    wait: Duration,
) -> Result<Vec<u64>> {
    let mut answers = Vec::new();
    while answers.len() < count {
        let outgoing = timeout(wait, out_ack_rx.recv())
            .await
            .context("an admitted publish was not answered")?
            .context("control loop ended")?;
        match outgoing {
            Outgoing::Message(Message::AuthOk { publish_window, .. }) => {
                assert!(publish_window.is_some(), "no window granted")
            }
            other => answers.extend(answered(&other)),
        }
    }
    Ok(answers)
}

/// **A full window stops the reads.** With a window of two and no answer
/// ever written, the third publish is not read, let alone answered, until
/// the first answer is released and its slot freed.
#[tokio::test]
async fn a_full_window_stops_reading_until_an_answer_frees_a_slot() -> Result<()> {
    let broker = updates_broker().await?;
    let auth = auth_fixture("t1", default_perms());
    let mut publish_ctx = build_publish_context(Arc::clone(&broker)).await;
    publish_ctx.publish_window = 2;
    let connection = idle_connection().await?;
    let frames = vec![
        frame_from_message(pipelining_auth(&auth)),
        acked_publish(1),
        acked_publish(2),
        acked_publish(3),
    ];
    let (control, mut out_ack_rx, order) =
        spawn_pipelining_stream(&broker, &connection, &auth, &publish_ctx, frames);

    // AuthOk, then the two publishes the window admits.
    assert_eq!(
        read_answers(&mut out_ack_rx, 2, Duration::from_secs(5)).await?,
        vec![1, 2]
    );
    assert!(
        timeout(Duration::from_millis(300), out_ack_rx.recv())
            .await
            .is_err(),
        "a publish past the window was read and answered"
    );

    // What the writer does once it has written the answer to 1.
    let mut ready = Vec::new();
    order.release(ack_ok(1), &mut ready);
    let third = timeout(Duration::from_secs(5), out_ack_rx.recv())
        .await
        .context("the freed slot did not let the third publish in")?
        .context("control loop ended")?;
    assert_eq!(answered(&third), Some(3));
    let ended = timeout(Duration::from_secs(5), control).await??;
    assert!(ended?, "the stream did not end cleanly");
    Ok(())
}

/// **A stream stuck with a full window does not stall its neighbours.** Two
/// pipelining streams share a connection. One has a full window whose answers
/// never go out, as when its publishes wait on a shard that has stalled; the
/// other's publishes are still read and answered.
#[tokio::test]
async fn a_stuck_stream_does_not_stall_another_on_the_same_connection() -> Result<()> {
    let broker = updates_broker().await?;
    let auth = auth_fixture("t1", default_perms());
    let mut publish_ctx = build_publish_context(Arc::clone(&broker)).await;
    publish_ctx.publish_window = 2;
    let connection = idle_connection().await?;

    let stuck_frames = vec![
        frame_from_message(pipelining_auth(&auth)),
        acked_publish(1),
        acked_publish(2),
        acked_publish(3),
    ];
    let (stuck, mut stuck_rx, _stuck_order) =
        spawn_pipelining_stream(&broker, &connection, &auth, &publish_ctx, stuck_frames);
    assert_eq!(
        read_answers(&mut stuck_rx, 2, Duration::from_secs(5)).await?,
        vec![1, 2]
    );
    assert!(
        timeout(Duration::from_millis(200), stuck_rx.recv())
            .await
            .is_err(),
        "the stuck stream read past its window"
    );

    let healthy_frames = vec![
        frame_from_message(pipelining_auth(&auth)),
        acked_publish(1),
        acked_publish(2),
    ];
    let (_healthy, mut healthy_rx, _healthy_order) =
        spawn_pipelining_stream(&broker, &connection, &auth, &publish_ctx, healthy_frames);
    assert_eq!(
        read_answers(&mut healthy_rx, 2, Duration::from_secs(2))
            .await
            .context("the stuck stream's window stalled its neighbour")?,
        vec![1, 2]
    );
    stuck.abort();
    Ok(())
}

/// A server that reads one stream to its end and reports every publish it was
/// answered, in the order the bytes arrived.
async fn answers_as_read() -> Result<(QuicConnection, tokio::task::JoinHandle<Result<Vec<u64>>>)> {
    let (server_config, cert) = build_server_config()?;
    let server = QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?;
    let addr = server.local_addr()?;
    let reader = tokio::spawn(async move {
        let connection = server.accept().await?;
        let (_send, mut recv) = connection.accept_bi().await?;
        let mut scratch = crate::serving::quic::FrameScratch::new();
        let mut ids = Vec::new();
        while let Some(frame) =
            crate::serving::quic::read_frame_limited_into(&mut recv, 1 << 20, &mut scratch).await?
        {
            let ack = felix_wire::binary::decode_publish_ack(&frame)?;
            if ack.error.is_none() {
                ids.push(ack.request_id);
            }
        }
        Ok(ids)
    });
    let client = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        build_quinn_client_config(cert)?,
        TransportConfig::default(),
    )?;
    Ok((client.connect(addr, "localhost").await?, reader))
}

/// **The writer puts answers back into request order**, whatever order they
/// finish in, and writes anything that is not a publish answer at once.
#[tokio::test]
async fn the_writer_answers_a_pipelining_stream_in_request_order() -> Result<()> {
    let (connection, reader) = answers_as_read().await?;
    let (send, _recv) = connection.open_bi().await?;
    let order = Arc::new(AckOrder::new());
    order.enable();
    for id in 1..=4 {
        order.register(id, true, None);
    }
    let (out_ack_tx, out_ack_rx) = mpsc::channel(8);
    let (ack_throttle_tx, _ack_throttle_rx) = watch::channel(false);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let writer = tokio::spawn(run_writer_loop(
        send,
        out_ack_rx,
        Arc::clone(&order),
        Duration::from_secs(5),
        Arc::new(std::sync::atomic::AtomicUsize::new(4)),
        ack_throttle_tx,
        cancel_tx,
        cancel_rx,
    ));
    for id in [3, 1, 4, 2] {
        out_ack_tx.send(ack_ok(id)).await?;
    }
    drop(out_ack_tx);
    writer.await?;
    assert_eq!(reader.await??, vec![1, 2, 3, 4]);
    Ok(())
}

/// **An answer that never comes closes the stream** rather than holding the
/// ones behind it forever.
#[tokio::test]
async fn a_lost_answer_closes_a_pipelining_stream() -> Result<()> {
    let (connection, reader) = answers_as_read().await?;
    let (send, _recv) = connection.open_bi().await?;
    let order = Arc::new(AckOrder::new());
    order.enable();
    order.register(1, true, None);
    order.register(2, true, None);
    let (out_ack_tx, out_ack_rx) = mpsc::channel(8);
    let (ack_throttle_tx, _ack_throttle_rx) = watch::channel(false);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut cancelled = cancel_tx.subscribe();
    let writer = tokio::spawn(run_writer_loop(
        send,
        out_ack_rx,
        Arc::clone(&order),
        Duration::from_millis(100),
        Arc::new(std::sync::atomic::AtomicUsize::new(1)),
        ack_throttle_tx,
        cancel_tx,
        cancel_rx,
    ));
    out_ack_tx.send(ack_ok(2)).await?;
    timeout(Duration::from_secs(5), cancelled.wait_for(|cancel| *cancel))
        .await
        .context("the stalled stream was never closed")??;
    timeout(Duration::from_secs(5), writer).await??;
    // Answer 2 was held behind the lost 1 and never written.
    assert!(reader.await??.is_empty());
    Ok(())
}

/// **A lost plain answer closes the stream.** It
/// holds no other answer back, but it keeps its window slot for good, and
/// enough of them would stop the stream's reads with the client still waiting.
#[tokio::test]
async fn a_lost_plain_answer_closes_the_stream() -> Result<()> {
    let (connection, _reader) = answers_as_read().await?;
    let (send, _recv) = connection.open_bi().await?;
    let order = Arc::new(AckOrder::new());
    order.enable();
    order.register(1, false, None);
    order.register(2, false, None);
    let (out_ack_tx, out_ack_rx) = mpsc::channel(8);
    let (ack_throttle_tx, _ack_throttle_rx) = watch::channel(false);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut cancelled = cancel_tx.subscribe();
    let writer = tokio::spawn(run_writer_loop(
        send,
        out_ack_rx,
        Arc::clone(&order),
        Duration::from_millis(100),
        Arc::new(std::sync::atomic::AtomicUsize::new(1)),
        ack_throttle_tx,
        cancel_tx,
        cancel_rx,
    ));
    out_ack_tx.send(ack_ok(2)).await?;
    timeout(Duration::from_secs(5), cancelled.wait_for(|cancel| *cancel))
        .await
        .context("the stream with a lost answer was never closed")??;
    timeout(Duration::from_secs(5), writer).await??;
    Ok(())
}

/// **Commit acks sent by the tasks that settle them each reach the client
/// once.** Sixty-four publishes pipelined over four streams, two durable and
/// two in memory, settle on different executors and commit tasks in whatever
/// order they finish, and are answered as they complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_commit_acks_each_reach_the_client() -> Result<()> {
    const PUBLISHES: u64 = 64;
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::OnCommit,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()).with_durable_storage(storage));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    for stream in 0..4 {
        broker
            .register_stream(
                "t1",
                "default",
                &format!("s{stream}"),
                felix_broker::StreamMetadata {
                    durable: stream < 2,
                    shards: 1,
                    ..Default::default()
                },
            )
            .await?;
    }
    let auth = auth_fixture("t1", default_perms());
    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = BrokerConfig {
        ack_on_commit: true,
        pub_workers_per_conn: 4,
        ..BrokerConfig::default()
    };
    let max_frame_bytes = config.max_frame_bytes;
    let server_task = tokio::spawn(crate::serving::quic::serve(
        Arc::clone(&server),
        Arc::clone(&broker),
        config,
        Arc::clone(&auth.auth),
    ));
    let client = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        build_quinn_client_config(cert)?,
        TransportConfig::default(),
    )?;
    let connection = client.connect(addr, "localhost").await?;
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut scratch = crate::serving::quic::FrameScratch::new();
    crate::serving::quic::write_message(&mut send, pipelining_auth(&auth)).await?;
    let authed =
        crate::serving::quic::read_message_limited(&mut recv, max_frame_bytes, &mut scratch)
            .await?;
    assert!(matches!(authed, Some(Message::AuthOk { .. })), "{authed:?}");

    for request_id in 1..=PUBLISHES {
        let frame = binary_acked_publish_frame(
            request_id,
            "t1",
            "default",
            &format!("s{}", request_id % 4),
            format!("record-{request_id}").as_bytes(),
        );
        crate::serving::quic::codec::write_frame(&mut send, &frame).await?;
    }
    let mut answered = Vec::new();
    while answered.len() < PUBLISHES as usize {
        let frame = timeout(
            Duration::from_secs(10),
            crate::serving::quic::read_frame_limited_into(&mut recv, max_frame_bytes, &mut scratch),
        )
        .await??
        .context("the stream ended before every publish was answered")?;
        let ack = felix_wire::binary::decode_publish_ack(&frame)?;
        assert_eq!(ack.error, None, "publish {} was refused", ack.request_id);
        answered.push(ack.request_id);
    }
    answered.sort_unstable();
    assert_eq!(answered, (1..=PUBLISHES).collect::<Vec<_>>());
    server_task.abort();
    Ok(())
}
