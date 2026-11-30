//! Subscribe requests on the control stream, end to end over QUIC.

use super::*;

#[tokio::test]
async fn handle_subscribe_message_sends_event_stream_binary_batch() -> Result<()> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            felix_broker::StreamMetadata::default(),
        )
        .await?;

    let (server_config, cert) = make_server_config()?;
    let transport = TransportConfig::default();
    let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport.clone())?;
    let addr = server.local_addr()?;

    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);

    let broker_for_server = broker.clone();
    let lane_manager = WriterLaneManager::new(&test_config());
    let server_lane_manager = Arc::clone(&lane_manager);
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        let handled = handle_subscribe_message(
            broker_for_server,
            connection,
            test_config(),
            &IdentityLimits::unlimited(),
            &server_lane_manager,
            None,
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            "t1".to_string(),
            "default".to_string(),
            "orders".to_string(),
            Some(7),
            None,
            None,
            None,
            None,
            felix_wire::ORIGINAL_V1_FLAGS,
            0,
            0,
            None,
        )
        .await?;
        Result::<bool>::Ok(handled)
    });

    let client = QuicClient::bind("0.0.0.0:0".parse()?, make_client_config(cert)?, transport)?;
    let connection = client.connect(addr, "localhost").await?;

    let ack = tokio::time::timeout(Duration::from_secs(1), out_ack_rx.recv())
        .await
        .context("ack timeout")?
        .context("ack missing")?;
    match ack {
        Outgoing::Message(Message::Subscribed {
            subscription_id, ..
        }) => {
            assert_eq!(subscription_id, 7);
        }
        _ => panic!("unexpected ack"),
    }

    let mut event_recv = tokio::time::timeout(Duration::from_secs(1), connection.accept_uni())
        .await
        .context("accept uni timeout")??;
    let mut scratch = crate::serving::quic::FrameScratch::new();
    let hello =
        crate::serving::quic::codec::read_message_limited(&mut event_recv, 16 * 1024, &mut scratch)
            .await?
            .expect("hello");
    match hello {
        Message::EventStreamHello { subscription_id } => {
            assert_eq!(subscription_id, 7);
        }
        other => panic!("unexpected hello: {other:?}"),
    }

    broker
        .publish(
            "t1",
            "default",
            "orders",
            bytes::Bytes::from_static(b"hello"),
        )
        .await?;

    let frame = crate::serving::quic::codec::read_frame_limited_into(
        &mut event_recv,
        16 * 1024,
        &mut scratch,
    )
    .await?
    .expect("event frame");
    let payloads = decode_delivery_payloads(&frame).context("decode batch")?;
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0].as_ref(), b"hello");

    let _ = felix_broker::timings::take_samples();
    let handled = server_task.await.context("server join")??;
    assert!(handled);
    Ok(())
}

#[tokio::test]
async fn handle_subscribe_message_errors_when_stream_missing() -> Result<()> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;

    let (server_config, cert) = make_server_config()?;
    let transport = TransportConfig::default();
    let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport.clone())?;
    let addr = server.local_addr()?;

    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);

    let broker_for_server = broker.clone();
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        handle_subscribe_message(
            broker_for_server,
            connection,
            test_config(),
            &IdentityLimits::unlimited(),
            &WriterLaneManager::new(&test_config()),
            None,
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            "t1".to_string(),
            "default".to_string(),
            "missing".to_string(),
            Some(11),
            None,
            None,
            None,
            None,
            felix_wire::ORIGINAL_V1_FLAGS,
            0,
            0,
            None,
        )
        .await
    });

    let client = QuicClient::bind("0.0.0.0:0".parse()?, make_client_config(cert)?, transport)?;
    let _connection = client.connect(addr, "localhost").await?;

    let ack = tokio::time::timeout(Duration::from_secs(1), out_ack_rx.recv())
        .await
        .context("ack timeout")?
        .context("ack missing")?;
    match ack {
        Outgoing::Message(Message::Error { message, .. }) => {
            assert!(message.contains("stream not found"));
        }
        _ => panic!("unexpected ack"),
    }

    server_task.await.context("server join")??;
    Ok(())
}

#[tokio::test]
async fn handle_subscribe_message_batches_by_bytes() -> Result<()> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            felix_broker::StreamMetadata::default(),
        )
        .await?;

    let (server_config, cert) = make_server_config()?;
    let transport = TransportConfig::default();
    let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport.clone())?;
    let addr = server.local_addr()?;

    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);

    let mut config = test_config();
    config.fanout_batch_size = 10;
    config.event_batch_max_events = 10;
    config.event_batch_max_bytes = 6;

    let broker_for_server = broker.clone();
    let lane_manager = WriterLaneManager::new(&test_config());
    let server_lane_manager = Arc::clone(&lane_manager);
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        handle_subscribe_message(
            broker_for_server,
            connection,
            config,
            &IdentityLimits::unlimited(),
            &server_lane_manager,
            None,
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            "t1".to_string(),
            "default".to_string(),
            "orders".to_string(),
            Some(21),
            None,
            None,
            None,
            None,
            felix_wire::ORIGINAL_V1_FLAGS,
            0,
            0,
            None,
        )
        .await
    });

    let client = QuicClient::bind("0.0.0.0:0".parse()?, make_client_config(cert)?, transport)?;
    let connection = client.connect(addr, "localhost").await?;

    let _ = out_ack_rx.recv().await;
    let mut event_recv = tokio::time::timeout(Duration::from_secs(1), connection.accept_uni())
        .await
        .context("accept uni timeout")??;
    let mut scratch = crate::serving::quic::FrameScratch::new();
    let _ =
        crate::serving::quic::codec::read_message_limited(&mut event_recv, 16 * 1024, &mut scratch)
            .await?
            .expect("hello");

    broker
        .publish("t1", "default", "orders", bytes::Bytes::from_static(b"aa"))
        .await?;
    broker
        .publish(
            "t1",
            "default",
            "orders",
            bytes::Bytes::from_static(b"bbbb"),
        )
        .await?;
    broker
        .publish(
            "t1",
            "default",
            "orders",
            bytes::Bytes::from_static(b"ccccc"),
        )
        .await?;

    let frame1 = crate::serving::quic::codec::read_frame_limited_into(
        &mut event_recv,
        16 * 1024,
        &mut scratch,
    )
    .await?
    .expect("frame1");
    let payloads1 = decode_delivery_payloads(&frame1).expect("batch1");
    assert_eq!(payloads1.len(), 2);
    assert_eq!(payloads1[0].as_ref(), b"aa");
    assert_eq!(payloads1[1].as_ref(), b"bbbb");

    let frame2 = crate::serving::quic::codec::read_frame_limited_into(
        &mut event_recv,
        16 * 1024,
        &mut scratch,
    )
    .await?
    .expect("frame2");
    let payloads2 = decode_delivery_payloads(&frame2).expect("batch2");
    assert_eq!(payloads2.len(), 1);
    assert_eq!(payloads2[0].as_ref(), b"ccccc");

    let _ = felix_broker::timings::take_samples();
    server_task.await.context("server join")??;
    Ok(())
}

#[tokio::test]
async fn handle_subscribe_message_hashed_pool_with_generated_id() -> Result<()> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            felix_broker::StreamMetadata::default(),
        )
        .await?;

    let (server_config, cert) = make_server_config()?;
    let transport = TransportConfig::default();
    let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport.clone())?;
    let addr = server.local_addr()?;

    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);

    let mut config = test_config();
    config.sub_stream_mode = crate::config::SubStreamMode::HashedPool;
    let broker_for_server = broker.clone();
    let lane_manager = WriterLaneManager::new(&test_config());
    let server_lane_manager = Arc::clone(&lane_manager);
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        handle_subscribe_message(
            broker_for_server,
            connection,
            config,
            &IdentityLimits::unlimited(),
            &server_lane_manager,
            None,
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            "t1".to_string(),
            "default".to_string(),
            "orders".to_string(),
            None,
            None,
            None,
            None,
            None,
            felix_wire::ORIGINAL_V1_FLAGS,
            0,
            0,
            None,
        )
        .await
    });

    let client = QuicClient::bind("0.0.0.0:0".parse()?, make_client_config(cert)?, transport)?;
    let connection = client.connect(addr, "localhost").await?;

    let subscription_id = match out_ack_rx.recv().await.context("missing ack")? {
        Outgoing::Message(Message::Subscribed {
            subscription_id, ..
        }) => subscription_id,
        _ => panic!("unexpected ack"),
    };
    assert!(subscription_id > 0);

    let mut event_recv = tokio::time::timeout(Duration::from_secs(1), connection.accept_uni())
        .await
        .context("accept uni timeout")??;
    let mut scratch = crate::serving::quic::FrameScratch::new();
    let hello =
        crate::serving::quic::codec::read_message_limited(&mut event_recv, 16 * 1024, &mut scratch)
            .await?
            .expect("hello");
    match hello {
        Message::EventStreamHello {
            subscription_id: hello_id,
        } => assert_eq!(hello_id, subscription_id),
        other => panic!("unexpected hello: {other:?}"),
    }

    broker
        .publish("t1", "default", "orders", bytes::Bytes::from_static(b"ok"))
        .await?;
    let frame = crate::serving::quic::codec::read_frame_limited_into(
        &mut event_recv,
        16 * 1024,
        &mut scratch,
    )
    .await?
    .expect("event frame");
    let payloads = decode_delivery_payloads(&frame).context("decode batch")?;
    assert_eq!(payloads[0].as_ref(), b"ok");

    let _ = felix_broker::timings::take_samples();
    server_task.await.context("server join")??;
    Ok(())
}

#[tokio::test]
async fn handle_subscribe_message_open_uni_failure_sends_error_ack() -> Result<()> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            felix_broker::StreamMetadata::default(),
        )
        .await?;

    let (server_config, cert) = make_server_config()?;
    let transport = TransportConfig::default();
    let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport.clone())?;
    let addr = server.local_addr()?;

    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);

    let broker_for_server = broker.clone();
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        handle_subscribe_message(
            broker_for_server,
            connection,
            test_config(),
            &IdentityLimits::unlimited(),
            &WriterLaneManager::new(&test_config()),
            None,
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            "t1".to_string(),
            "default".to_string(),
            "orders".to_string(),
            Some(900),
            None,
            None,
            None,
            None,
            felix_wire::ORIGINAL_V1_FLAGS,
            0,
            0,
            None,
        )
        .await
    });

    let client = QuicClient::bind("0.0.0.0:0".parse()?, make_client_config(cert)?, transport)?;
    let connection = client.connect(addr, "localhost").await?;
    drop(connection);

    let ack = tokio::time::timeout(Duration::from_secs(1), out_ack_rx.recv())
        .await
        .context("ack timeout")?
        .context("missing ack")?;
    match ack {
        Outgoing::Message(Message::Error { message, .. }) => {
            assert!(!message.is_empty());
        }
        _ => panic!("expected error ack"),
    }
    server_task.await.context("server join")??;
    Ok(())
}

/// Subscribe, publish one record, end the shard's
/// subscriptions as a move does, and return every raw frame after the hello
/// up to the end of the stream.
async fn frames_of_a_moved_subscription() -> Result<Vec<bytes::Bytes>> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            felix_broker::StreamMetadata::default(),
        )
        .await?;

    let (server_config, cert) = make_server_config()?;
    let transport = TransportConfig::default();
    let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport.clone())?;
    let addr = server.local_addr()?;
    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);
    let broker_for_server = broker.clone();
    let lane_manager = WriterLaneManager::new(&test_config());
    let server_lane_manager = Arc::clone(&lane_manager);
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        // Held by the test, as the connection handler holds it in the broker:
        // the last reference dropping would close the connection under the
        // reader.
        let held = connection.clone();
        handle_subscribe_message(
            broker_for_server,
            connection,
            test_config(),
            &IdentityLimits::unlimited(),
            &server_lane_manager,
            None,
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            "t1".to_string(),
            "default".to_string(),
            "orders".to_string(),
            Some(7),
            None,
            None,
            None,
            None,
            felix_wire::CLIENT_BASELINE_FLAGS,
            0,
            felix_wire::CLIENT_BASELINE_FEATURES,
            None,
        )
        .await?;
        Result::<_>::Ok(held)
    });
    let client = QuicClient::bind("0.0.0.0:0".parse()?, make_client_config(cert)?, transport)?;
    let connection = client.connect(addr, "localhost").await?;
    let _held = server_task.await.context("server join")??;
    tokio::time::timeout(Duration::from_secs(1), out_ack_rx.recv())
        .await
        .context("ack timeout")?
        .context("ack missing")?;
    let mut event_recv = tokio::time::timeout(Duration::from_secs(1), connection.accept_uni())
        .await
        .context("accept uni timeout")??;
    let mut scratch = crate::serving::quic::FrameScratch::new();
    crate::serving::quic::codec::read_message_limited(&mut event_recv, 16 * 1024, &mut scratch)
        .await?
        .expect("hello");

    broker
        .publish("t1", "default", "orders", Bytes::from_static(b"last"))
        .await?;
    broker
        .end_subscriptions(
            "t1",
            "default",
            "orders",
            0,
            Some(felix_broker::ShardHandoff {
                node_id: Some("broker-b".to_string()),
                addr: Some("127.0.0.1:5001".to_string()),
                generation: 4,
            }),
        )
        .await;

    let mut frames = Vec::new();
    while let Some(frame) = tokio::time::timeout(
        Duration::from_secs(2),
        crate::serving::quic::codec::read_frame_limited_into(
            &mut event_recv,
            16 * 1024,
            &mut scratch,
        ),
    )
    .await
    .context("the stream was not finished")??
    {
        frames.push(frame.encode());
    }
    let _ = felix_broker::timings::take_samples();
    Ok(frames)
}

/// A moved subscription ends with one last frame saying where the shard went.
#[tokio::test]
async fn a_moved_subscription_ends_with_shard_moved() -> Result<()> {
    let with = frames_of_a_moved_subscription().await?;

    assert_eq!(with.len(), 2, "the event, shard_moved, then the end");
    let moved = Message::decode(felix_wire::Frame::decode(with[1].clone())?)?;
    assert_eq!(
        moved,
        Message::ShardMoved {
            subscription_id: 7,
            // An in-memory stream: its sequence means nothing elsewhere.
            resume_from: None,
            node_id: Some("broker-b".to_string()),
            addr: Some("127.0.0.1:5001".to_string()),
            generation: 4,
        }
    );
    Ok(())
}

/// Subscribe to a durable stream from `start` over QUIC with `peer_flags`,
/// across a generation start in its history and another one while live, and
/// return the reported `start_offset` and every event frame up to the end of
/// the stream. With `trailing`, the log also ends in two generation starts
/// when the subscriber joins.
async fn frames_across_generation_starts(
    peer_flags: u16,
    start: felix_wire::StartPosition,
    trailing: bool,
) -> Result<(Option<u64>, Vec<bytes::Bytes>)> {
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()).with_durable_storage(storage));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            felix_broker::StreamMetadata {
                durable: true,
                ..Default::default()
            },
        )
        .await?;
    for value in ["a", "b"] {
        broker
            .publish("t1", "default", "orders", Bytes::from(value))
            .await?;
    }
    broker
        .append_generation_start("t1", "default", "orders", 0, 2)
        .await?;
    broker
        .publish("t1", "default", "orders", Bytes::from_static(b"c"))
        .await?;
    if trailing {
        for generation in [3, 4] {
            broker
                .append_generation_start("t1", "default", "orders", 0, generation)
                .await?;
        }
    }

    let (server_config, cert) = make_server_config()?;
    let transport = TransportConfig::default();
    let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport.clone())?;
    let addr = server.local_addr()?;
    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);
    let broker_for_server = broker.clone();
    let lane_manager = WriterLaneManager::new(&test_config());
    let server_lane_manager = Arc::clone(&lane_manager);
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        let held = connection.clone();
        handle_subscribe_message(
            broker_for_server,
            connection,
            test_config(),
            &IdentityLimits::unlimited(),
            &server_lane_manager,
            None,
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            "t1".to_string(),
            "default".to_string(),
            "orders".to_string(),
            Some(7),
            Some(start),
            None,
            None,
            None,
            peer_flags,
            0,
            0,
            None,
        )
        .await?;
        Result::<_>::Ok(held)
    });
    let client = QuicClient::bind("0.0.0.0:0".parse()?, make_client_config(cert)?, transport)?;
    let connection = client.connect(addr, "localhost").await?;
    let _held = server_task.await.context("server join")??;
    let start_offset = match tokio::time::timeout(Duration::from_secs(1), out_ack_rx.recv())
        .await
        .context("ack timeout")?
        .context("ack missing")?
    {
        Outgoing::Message(Message::Subscribed { start_offset, .. }) => start_offset,
        _ => panic!("unexpected ack"),
    };
    let mut event_recv = tokio::time::timeout(Duration::from_secs(1), connection.accept_uni())
        .await
        .context("accept uni timeout")??;
    let mut scratch = crate::serving::quic::FrameScratch::new();
    crate::serving::quic::codec::read_message_limited(&mut event_recv, 16 * 1024, &mut scratch)
        .await?
        .expect("hello");

    // Live: the leader changes again with the subscription open.
    broker
        .append_generation_start("t1", "default", "orders", 0, 5)
        .await?;
    broker
        .publish("t1", "default", "orders", Bytes::from_static(b"d"))
        .await?;
    // Let the feeder deliver before the stream is ended under it.
    tokio::time::sleep(Duration::from_millis(100)).await;
    broker
        .end_subscriptions("t1", "default", "orders", 0, None)
        .await;

    let mut frames = Vec::new();
    while let Some(frame) = tokio::time::timeout(
        Duration::from_secs(2),
        crate::serving::quic::codec::read_frame_limited_into(
            &mut event_recv,
            16 * 1024,
            &mut scratch,
        ),
    )
    .await
    .context("the stream was not finished")??
    {
        frames.push(frame.encode());
    }
    let _ = felix_broker::timings::take_samples();
    Ok((start_offset, frames))
}

/// `(offset, skipped_before, payload)` for every event in `frames`.
fn events_of(frames: &[bytes::Bytes]) -> Result<Vec<(u64, u64, Bytes)>> {
    let mut events = Vec::new();
    for frame in frames {
        let frame = felix_wire::Frame::decode(frame.clone())?;
        let (payloads, base, skipped) =
            if frame.header.flags & felix_wire::FLAG_BINARY_EVENT_BATCH_SHARED != 0 {
                let batch = felix_wire::binary::decode_shared_event_batch(&frame)?;
                (batch.payloads, batch.base_offset, batch.skipped_before)
            } else {
                let batch = felix_wire::binary::decode_event_batch(&frame)?;
                (batch.payloads, batch.base_offset, batch.skipped_before)
            };
        let base = base.context("offsets were negotiated")?;
        for (index, payload) in payloads.into_iter().enumerate() {
            let skipped = if index == 0 { skipped } else { 0 };
            events.push((base + index as u64, skipped, payload));
        }
    }
    Ok(events)
}

/// Generation-start records are never delivered, history or live, and each
/// one is reported on the event after it.
#[tokio::test]
async fn generation_starts_are_reported_on_the_next_event() -> Result<()> {
    let from_zero = felix_wire::StartPosition::Offset(0);
    let with = events_of(
        &frames_across_generation_starts(felix_wire::CLIENT_BASELINE_FLAGS, from_zero, false)
            .await?
            .1,
    )?;
    assert_eq!(
        with,
        vec![
            (0, 0, Bytes::from_static(b"a")),
            (1, 0, Bytes::from_static(b"b")),
            (3, 1, Bytes::from_static(b"c")),
            (5, 1, Bytes::from_static(b"d")),
        ]
    );
    Ok(())
}

/// Whether the routing check made before a subscribe registers would let
/// one for the durable stream through.
fn admitted(fixture: &crate::test_support::leader::Leader) -> bool {
    use crate::test_support::leader;
    crate::serving::quic::handlers::redirect::redirect_for(
        Some(&fixture.ingress),
        None,
        leader::TENANT,
        leader::NAMESPACE,
        leader::DURABLE,
        0,
        crate::shards::ShardKind::Stream,
        0,
    )
    .is_none()
}

/// Register a subscriber on the durable stream, as the control stream does
/// once [`admitted`] said yes, and return the first answer to it.
async fn subscribe_after_admission(
    fixture: &crate::test_support::leader::Leader,
) -> Result<Message> {
    use crate::test_support::leader;

    let (server_config, cert) = make_server_config()?;
    let transport = TransportConfig::default();
    let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport.clone())?;
    let addr = server.local_addr()?;
    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);

    let broker = Arc::clone(&fixture.broker);
    let ingress = Arc::clone(&fixture.ingress);
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        handle_subscribe_message(
            broker,
            connection,
            test_config(),
            &IdentityLimits::unlimited(),
            &WriterLaneManager::new(&test_config()),
            Some(&ingress),
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            leader::TENANT.to_string(),
            leader::NAMESPACE.to_string(),
            leader::DURABLE.to_string(),
            Some(13),
            Some(StartPosition::Offset(0)),
            None,
            None,
            None,
            felix_wire::ORIGINAL_V1_FLAGS,
            0,
            0,
            None,
        )
        .await
    });

    let client = QuicClient::bind("0.0.0.0:0".parse()?, make_client_config(cert)?, transport)?;
    let _connection = client.connect(addr, "localhost").await?;

    let ack = tokio::time::timeout(Duration::from_secs(1), out_ack_rx.recv())
        .await
        .context("ack timeout")?
        .context("ack missing")?;
    server_task.await.context("server join")??;
    let Outgoing::Message(answer) = ack else {
        panic!("expected a control message, got {ack:?}");
    };
    Ok(answer)
}

/// The refusal in `answer`, and that it left no subscriber behind.
async fn assert_refused(
    fixture: &crate::test_support::leader::Leader,
    answer: Message,
    says: &str,
) -> Result<()> {
    use crate::test_support::leader;

    let Message::Error { code, message, .. } = answer else {
        panic!("expected a refusal, got {answer:?}");
    };
    assert_eq!(code, Some(felix_wire::ErrorCode::ShardUnavailable));
    assert!(message.contains(says), "unexpected refusal: {message}");
    assert_eq!(
        fixture
            .broker
            .registered_subscribers(leader::TENANT, leader::NAMESPACE, leader::DURABLE, 0)
            .await?,
        0,
        "the refused subscribe left a registration behind"
    );
    Ok(())
}

/// **A subscribe that lands after a shard's readers were ended is refused.**
/// The lifecycle closes the fence and ends the readers before this broker's
/// routes catch up, so for a moment the routes still admit a subscribe. One
/// registered then was never ended: it sat on a broker that no longer
/// receives the shard's writes and delivered nothing more.
#[tokio::test]
async fn a_subscribe_after_the_readers_were_ended_is_refused() -> Result<()> {
    use crate::test_support::leader::{self, Leader};

    let mut fixture = Leader::start().await;
    let key = leader::stream_key(leader::DURABLE);
    fixture.fence_move(&key);
    fixture
        .broker
        .end_subscriptions(leader::TENANT, leader::NAMESPACE, leader::DURABLE, 0, None)
        .await;
    // The window: the routes still say the shard is served here.
    assert!(admitted(&fixture));

    let answer = subscribe_after_admission(&fixture).await?;
    assert_refused(&fixture, answer, "stopped being served here").await
}

/// **A lease lapse between admission and registration still reaches the
/// subscriber.** The lapse ends the readers registered at that moment, once.
/// A subscribe admitted while the lease held but registered after that ending
/// would get nothing and never hear that the shard moved.
#[tokio::test]
async fn a_subscribe_registered_after_a_lease_lapse_is_refused() -> Result<()> {
    use crate::test_support::leader::{self, Leader};

    let fixture = Leader::start().await;
    let lease = fixture.hold_lease();
    assert!(admitted(&fixture));
    // What `ShardReaders::watch_leadership` does on a lapse, landing between
    // the admission above and the registration below.
    lease.surrender();
    fixture
        .broker
        .end_subscriptions(
            leader::TENANT,
            leader::NAMESPACE,
            leader::DURABLE,
            0,
            Some(felix_broker::ShardHandoff {
                node_id: None,
                addr: None,
                generation: leader::GENERATION,
            }),
        )
        .await;

    let answer = subscribe_after_admission(&fixture).await?;
    assert_refused(&fixture, answer, "lease").await
}

/// A shard still served here takes the subscriber: the check after
/// registering refuses only what has ended.
#[tokio::test]
async fn a_subscribe_with_the_lease_held_is_served() -> Result<()> {
    use crate::test_support::leader::Leader;

    let fixture = Leader::start().await;
    let _lease = fixture.hold_lease();
    assert!(admitted(&fixture));
    let answer = subscribe_after_admission(&fixture).await?;
    assert!(
        matches!(answer, Message::Subscribed { .. }),
        "expected Subscribed, got {answer:?}"
    );
    Ok(())
}

/// Joined at `latest` on a log ending in two generation starts, with a third
/// written while live: the skipped count means no drop from `start_offset`.
#[tokio::test]
async fn a_latest_join_counts_no_drop_across_generation_starts() -> Result<()> {
    let (start, frames) = frames_across_generation_starts(
        felix_wire::CLIENT_BASELINE_FLAGS,
        felix_wire::StartPosition::Latest,
        true,
    )
    .await?;
    let with = events_of(&frames)?;
    // a, b, a generation start, c, then two more: `latest` joins at 4.
    assert_eq!(start, Some(4));
    assert_eq!(with, vec![(7, 3, Bytes::from_static(b"d"))]);
    let (offset, skipped, _) = &with[0];
    assert_eq!(offset - 4 - skipped, 0);
    Ok(())
}

/// Subscribes from offset 0 with `end` over a history much larger than the
/// client's stream window, so the replay stalls part way, then revokes the
/// credential. Returns how many events arrived and the last frame.
/// How a replay cut short part way reached the client.
struct CutReplay {
    /// Events read before the stream stopped.
    events: usize,
    /// The last frame that was not an event batch.
    last: Option<Message>,
    /// The read error the stream stopped with; `None` for a clean end.
    error: Option<anyhow::Error>,
}

/// What cuts the replay, once the client has read its first batch.
enum Cut {
    /// The subscriber's credential is revoked.
    Revoke,
    /// The shard is closed here and left to an engine that has not opened
    /// it, as on a Raft member that lost the shard: the next page of history
    /// fails with `ShardNotOpen`.
    CloseShard,
}

/// Subscribe from offset 0 to `records` stored records of 1 KiB, through a
/// receive window of a few events, and cut the replay after the first batch.
async fn cut_mid_replay(end: Option<u64>, records: u64, cut: Cut) -> Result<CutReplay> {
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()).with_durable_storage(storage));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            felix_broker::StreamMetadata {
                durable: true,
                ..Default::default()
            },
        )
        .await?;
    for _ in 0..records {
        broker
            .publish("t1", "default", "orders", Bytes::from(vec![7u8; 1024]))
            .await?;
    }

    let revocations = Arc::new(crate::serving::revocation::Revocations::default());
    let owner = crate::serving::auth::AuthContext {
        scope: crate::serving::auth::Scope::new(
            "t1".to_string(),
            felix_authz::PermissionMatcher::from_strings(&[]).expect("matcher"),
        ),
        token: "token".into(),
        subject: "alice".to_string(),
        actor: None,
        publisher: None,
        issued_at: 0,
        expires_at: i64::MAX,
        lease_token: false,
        revocable: crate::serving::revocation::Revocable::new(
            Arc::clone(&revocations),
            "t1".to_string(),
            "alice".to_string(),
            None,
            100,
        ),
        client_chain: None,
    };

    let (server_config, cert) = make_server_config()?;
    let server = QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?;
    let addr = server.local_addr()?;
    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);
    let lane_manager = WriterLaneManager::new(&test_config());
    let server_broker = Arc::clone(&broker);
    // Runs the replay inline, so it is still going while the test reads.
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        let held = connection.clone();
        handle_subscribe_message(
            server_broker,
            connection,
            test_config(),
            &IdentityLimits::unlimited(),
            &lane_manager,
            None,
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            "t1".to_string(),
            "default".to_string(),
            "orders".to_string(),
            Some(7),
            Some(StartPosition::Offset(0)),
            None,
            None,
            end,
            felix_wire::FLAG_EVENT_BATCH_OFFSETS,
            0,
            felix_wire::FEATURE_ERROR_CODES,
            Some(&owner),
        )
        .await?;
        Result::<_>::Ok((held, lane_manager))
    });
    // A window of a few events: the replay blocks on flow control long
    // before it has written the whole history.
    let client_transport = TransportConfig {
        stream_receive_window: 16 * 1024,
        ..TransportConfig::default()
    };
    let client = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        make_client_config(cert)?,
        client_transport,
    )?;
    let connection = client.connect(addr, "localhost").await?;
    match tokio::time::timeout(Duration::from_secs(2), out_ack_rx.recv())
        .await
        .context("ack timeout")?
        .context("ack missing")?
    {
        Outgoing::Message(Message::Subscribed { .. }) => {}
        other => panic!("unexpected ack: {other:?}"),
    }
    let mut event_recv = tokio::time::timeout(Duration::from_secs(2), connection.accept_uni())
        .await
        .context("accept uni timeout")??;
    let mut scratch = crate::serving::quic::FrameScratch::new();
    async fn read(
        event_recv: &mut quinn::RecvStream,
        scratch: &mut crate::serving::quic::FrameScratch,
    ) -> Result<Option<felix_wire::Frame>> {
        tokio::time::timeout(
            Duration::from_secs(5),
            crate::serving::quic::codec::read_frame_limited_into(event_recv, 1 << 20, scratch),
        )
        .await
        .context("the event stream stalled")?
    }
    let hello = read(&mut event_recv, &mut scratch).await?.expect("hello");
    assert!(matches!(
        Message::decode(hello)?,
        Message::EventStreamHello { .. }
    ));
    let first = read(&mut event_recv, &mut scratch)
        .await?
        .expect("the first replayed batch");
    let mut events = decode_delivery_payloads(&first)?.len();

    match cut {
        Cut::Revoke => revocations.revoke("t1", "alice", 100),
        Cut::CloseShard => {
            broker.leave_durable_streams_to_engines();
            broker
                .close_stream_shard("t1", "default", "orders", 0, None)
                .await?;
        }
    }

    let mut last = None;
    let mut error = None;
    loop {
        let frame = match read(&mut event_recv, &mut scratch).await {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(err) => {
                error = Some(err);
                break;
            }
        };
        if frame.header.flags
            & (felix_wire::FLAG_BINARY_EVENT_BATCH | felix_wire::FLAG_BINARY_EVENT_BATCH_SHARED)
            != 0
        {
            events += decode_delivery_payloads(&frame)?.len();
        } else {
            last = Some(Message::decode(frame)?);
        }
    }
    let _held = server_task.await.context("server join")??;
    Ok(CutReplay {
        events,
        last,
        error,
    })
}

async fn revoked_mid_replay(end: Option<u64>) -> Result<(usize, Message)> {
    let cut = cut_mid_replay(end, 256, Cut::Revoke).await?;
    if let Some(err) = cut.error {
        return Err(err.context("the event stream of a revoked replay broke"));
    }
    Ok((
        cut.events,
        cut.last.context("the event stream ended without a frame")?,
    ))
}

/// A replay whose shard is closed under it, after the first page of history
/// and before the last. The ring keeps the newest 1024 records, so `RECORDS`
/// KiB leaves several 1 MiB pages to read from disk either way.
async fn assert_a_closed_shard_resets_the_replay(end: Option<u64>) -> Result<()> {
    const RECORDS: u64 = 4096;
    let cut = cut_mid_replay(end, RECORDS, Cut::CloseShard).await?;
    assert!(
        (cut.events as u64) < RECORDS,
        "the whole history was replayed after the shard closed"
    );
    assert!(
        cut.last.is_none(),
        "a cut replay ended with a frame: {:?}",
        cut.last
    );
    let err = cut.error.unwrap_or_else(|| {
        panic!(
            "the event stream ended cleanly after {} of {RECORDS} events",
            cut.events
        )
    });
    let reset = err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<quinn::ReadError>(),
            Some(quinn::ReadError::Reset(_))
        ) || matches!(
            cause.downcast_ref::<quinn::ReadExactError>(),
            Some(quinn::ReadExactError::ReadError(quinn::ReadError::Reset(_)))
        )
    });
    assert!(reset, "the event stream broke, but not by a reset: {err:#}");
    Ok(())
}

fn assert_revoked(events: usize, last: Message) {
    assert!(
        events < 256,
        "the whole history was replayed after the revoke"
    );
    let Message::Error { code, .. } = last else {
        panic!("expected the revoked error last, got {last:?}");
    };
    assert_eq!(code, Some(felix_wire::ErrorCode::Revoked));
}

/// **A revoke ends a history-only replay** (an `end` below the tail) with the
/// refusal, rather than at `end`.
#[tokio::test]
async fn a_revoke_ends_a_history_only_replay() -> Result<()> {
    let (events, last) = revoked_mid_replay(Some(256)).await?;
    assert_revoked(events, last);
    Ok(())
}

/// **A revoke ends the replay a live subscription starts with**, before it
/// reaches live delivery.
#[tokio::test]
async fn a_revoke_ends_the_replay_before_live_delivery() -> Result<()> {
    let (events, last) = revoked_mid_replay(None).await?;
    assert_revoked(events, last);
    Ok(())
}

/// A read bound the test moves, as an engine's does.
#[derive(Debug)]
struct MovedBound(parking_lot::Mutex<felix_broker::ReadBound>);

impl felix_broker::ReadBounds for MovedBound {
    fn stream_bound(&self, _: &str, _: &str, _: &str, _: u32) -> felix_broker::ReadBound {
        *self.0.lock()
    }
}

/// A follower-reads hook that lets the first `allowed` reads through and
/// answers every later one as a leader still settling would.
#[derive(Debug)]
struct SettlesAfter {
    allowed: usize,
    calls: std::sync::atomic::AtomicUsize,
}

impl felix_broker::FollowerReads for SettlesAfter {
    fn before_read<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: &'a str,
        _: u32,
        _: bool,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = std::result::Result<Option<u64>, felix_broker::NotReadable>>
                + Send
                + 'a,
        >,
    > {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let answer = if call < self.allowed {
            Ok(None)
        } else {
            Err(felix_broker::NotReadable::Settling)
        };
        Box::pin(async move { answer })
    }

    fn after_tail_join<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: &'a str,
        _: u32,
        _: u64,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = std::result::Result<(), felix_broker::NotReadable>> + Send + 'a>,
    > {
        Box::pin(async { Ok(()) })
    }
}

/// A broker serving `t1/ns/s` from an engine's log of `records` records of
/// `size` bytes each, all committed, under a read bound the test can move.
async fn engine_log_broker(
    dir: &std::path::Path,
    records: u64,
    size: usize,
) -> Result<(Arc<Broker>, Arc<MovedBound>)> {
    let log = felix_broker::StreamLog::from_log(felix_storage::disk_log::DiskLog::open(
        dir,
        "s",
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?);
    let payloads = vec![Bytes::from(vec![7u8; size]); records as usize];
    let order = Arc::new(felix_storage::CommitSequencer::new(0));
    let (pending, _turn) = log
        .begin_append_marked(&payloads, &[], &[], None, 1, &order)
        .await?;
    log.commit(&pending).await?;

    let bound = Arc::new(MovedBound(parking_lot::Mutex::new(
        felix_broker::ReadBound::Committed(records),
    )));
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.leave_durable_streams_to_engines();
    broker.set_read_bounds(Arc::clone(&bound) as Arc<dyn felix_broker::ReadBounds>);
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "ns").await?;
    broker
        .register_stream(
            "t1",
            "ns",
            "s",
            felix_broker::StreamMetadata {
                durable: true,
                shards: 1,
                ..Default::default()
            },
        )
        .await?;
    broker
        .open_stream_on_engine_log("t1", "ns", "s", 0, log)
        .await?;
    Ok((broker, bound))
}

/// The server's end of a [`ServedSubscribe`], kept so the connection stays
/// open while the client reads.
type ServerEnd = (felix_transport::QuicConnection, Arc<WriterLaneManager>);

/// One subscribe from the earliest offset, served by `broker` over a real
/// QUIC connection. Holds what must outlive the reads: the server's end of
/// the connection, which the server task returns, and the client endpoint.
struct ServedSubscribe {
    server_task: tokio::task::JoinHandle<Result<ServerEnd>>,
    _client: QuicClient,
    connection: felix_transport::QuicConnection,
}

async fn serve_one_subscribe(
    broker: &Arc<Broker>,
    client_transport: TransportConfig,
) -> Result<ServedSubscribe> {
    let (server_config, cert) = make_server_config()?;
    let server = QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?;
    let addr = server.local_addr()?;
    let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
    let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
    let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
        std::time::Instant::now(),
    )));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);
    let lane_manager = WriterLaneManager::new(&test_config());
    let server_broker = Arc::clone(broker);
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await?;
        let held = connection.clone();
        handle_subscribe_message(
            server_broker,
            connection,
            test_config(),
            &IdentityLimits::unlimited(),
            &lane_manager,
            None,
            None,
            &out_ack_tx,
            &out_ack_depth,
            &ack_throttle_tx,
            &ack_timeout_state,
            &cancel_tx,
            "t1".to_string(),
            "ns".to_string(),
            "s".to_string(),
            Some(7),
            Some(StartPosition::Earliest),
            None,
            None,
            None,
            felix_wire::FLAG_EVENT_BATCH_OFFSETS,
            0,
            felix_wire::FEATURE_ERROR_CODES,
            None,
        )
        .await?;
        Result::<ServerEnd>::Ok((held, lane_manager))
    });
    let client = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        make_client_config(cert)?,
        client_transport,
    )?;
    let connection = client.connect(addr, "localhost").await?;
    match tokio::time::timeout(Duration::from_secs(5), out_ack_rx.recv())
        .await
        .context("ack timeout")?
        .context("ack missing")?
    {
        Outgoing::Message(Message::Subscribed { .. }) => {}
        other => panic!("unexpected ack: {other:?}"),
    }
    Ok(ServedSubscribe {
        server_task,
        _client: client,
        connection,
    })
}

async fn read_event_frame(
    event_recv: &mut quinn::RecvStream,
    scratch: &mut crate::serving::quic::FrameScratch,
) -> Result<Option<felix_wire::Frame>> {
    tokio::time::timeout(
        Duration::from_secs(10),
        crate::serving::quic::codec::read_frame_limited_into(event_recv, 1 << 20, scratch),
    )
    .await
    .context("the event stream stalled")?
}

fn assert_deposal_frame(last: Option<Message>) {
    match last {
        Some(Message::ShardMoved {
            subscription_id: 7,
            resume_from: None,
            node_id: None,
            addr: None,
            ..
        }) => {}
        other => panic!("expected shard_moved with no resume point last, got {other:?}"),
    }
}

/// **A replay whose broker stops serving the shard part way through the
/// history ends with `shard_moved`, not a clean finish.** The records written
/// before that are a prefix of what was acknowledged. A bare finish would read
/// as the whole history, and the reader would skip the rest (#3112); the
/// move, with no resume point, sends the client after its last offset to
/// whoever serves the shard now.
#[tokio::test]
async fn a_replay_that_loses_its_shard_part_way_ends_as_a_move() -> Result<()> {
    const RECORDS: u64 = 8;
    let dir = tempfile::tempdir()?;
    // A page of history is 1 MiB, so these take three pages.
    let (broker, bound) = engine_log_broker(dir.path(), RECORDS, 300 * 1024).await?;
    // A window smaller than one record: the broker cannot write a page ahead
    // of what the test has read, so the second page is still to be read when
    // the bound moves.
    let served = serve_one_subscribe(
        &broker,
        TransportConfig {
            stream_receive_window: 16 * 1024,
            ..TransportConfig::default()
        },
    )
    .await?;
    let mut event_recv =
        tokio::time::timeout(Duration::from_secs(5), served.connection.accept_uni())
            .await
            .context("accept uni timeout")??;
    let mut scratch = crate::serving::quic::FrameScratch::new();
    let hello = read_event_frame(&mut event_recv, &mut scratch)
        .await?
        .expect("hello");
    assert!(matches!(
        Message::decode(hello)?,
        Message::EventStreamHello { .. }
    ));
    let first = read_event_frame(&mut event_recv, &mut scratch)
        .await?
        .expect("the first replayed batch");
    let mut events = decode_delivery_payloads(&first)?.len();
    assert!(
        events > 0,
        "the replay wrote nothing before the shard was lost"
    );

    // The broker stops serving the shard: its lease lapsed, or it was deposed.
    *bound.0.lock() = felix_broker::ReadBound::Refused;

    let mut last = None;
    loop {
        let frame = read_event_frame(&mut event_recv, &mut scratch)
            .await
            .context("the event stream broke instead of ending as a move")?;
        let Some(frame) = frame else { break };
        if frame.header.flags
            & (felix_wire::FLAG_BINARY_EVENT_BATCH | felix_wire::FLAG_BINARY_EVENT_BATCH_SHARED)
            != 0
        {
            events += decode_delivery_payloads(&frame)?.len();
        } else {
            last = Some(Message::decode(frame)?);
        }
    }
    assert!(
        (events as u64) < RECORDS,
        "the whole history was replayed after the shard was lost"
    );
    assert_deposal_frame(last);
    let _held = served.server_task.await.context("server join")??;
    Ok(())
}

/// **A replay refused before the client read anything still reaches the
/// client** (#3502). A leader still settling refuses the replay's first read,
/// right after `Subscribed`. Ending that with a reset discarded the unread
/// hello with the rest, so the client could not match the stream to its
/// subscription and waited on it forever. The test waits until the broker
/// has ended the stream before reading a byte, as a slow client would.
#[tokio::test]
async fn a_replay_refused_before_the_client_reads_still_delivers_its_end() -> Result<()> {
    let dir = tempfile::tempdir()?;
    // More records than the ring keeps, so the oldest are read from disk.
    let (broker, _bound) = engine_log_broker(dir.path(), 2048, 1024).await?;
    // The subscribe's own barrier passes; the replay's first read is refused.
    broker.set_follower_reads(Arc::new(SettlesAfter {
        allowed: 1,
        calls: std::sync::atomic::AtomicUsize::new(0),
    }));
    let served = serve_one_subscribe(&broker, TransportConfig::default()).await?;
    let held = tokio::time::timeout(Duration::from_secs(10), served.server_task)
        .await
        .context("the broker did not end the refused replay")?
        .context("server join")??;
    // A marker sent after the broker ended the event stream. Once it is read,
    // whatever ended the event stream has reached the client too.
    let mut marker = held.0.open_uni().await?;
    marker.write_all(b"after").await?;
    marker.finish()?;
    let accept = || async {
        tokio::time::timeout(Duration::from_secs(5), served.connection.accept_uni())
            .await
            .context("accept uni timeout")?
    };
    let mut event_recv = accept().await?;
    let mut marker_recv = accept().await?;
    assert_eq!(marker_recv.read_to_end(16).await?, b"after");

    let mut scratch = crate::serving::quic::FrameScratch::new();
    let hello = read_event_frame(&mut event_recv, &mut scratch)
        .await?
        .expect("hello");
    assert!(matches!(
        Message::decode(hello)?,
        Message::EventStreamHello { subscription_id: 7 }
    ));
    let end = read_event_frame(&mut event_recv, &mut scratch)
        .await?
        .context("the event stream ended without saying why")?;
    assert_deposal_frame(Some(Message::decode(end)?));
    assert!(
        read_event_frame(&mut event_recv, &mut scratch)
            .await?
            .is_none(),
        "the event stream went on after shard_moved"
    );
    Ok(())
}

/// **A replay that fails part way resets the event stream** (#3160). The
/// shard closes on this broker between two pages of history, which is not a
/// `NotReadable`. A clean end there reads as the whole history, and the Rust
/// client's `follow()` hands it to the application as `Ok(None)`; a reset
/// reads as a lost subscription, which it resumes from its last offset.
#[tokio::test]
async fn a_replay_whose_shard_closes_resets_the_event_stream() -> Result<()> {
    assert_a_closed_shard_resets_the_replay(None).await
}

/// The same for a bounded read wholly below the tail, which never registers
/// for live delivery: short of `end`, it is not over.
#[tokio::test]
async fn a_history_only_replay_whose_shard_closes_resets_the_event_stream() -> Result<()> {
    assert_a_closed_shard_resets_the_replay(Some(4096)).await
}

#[cfg(feature = "raft")]
mod on_raft {
    use super::*;
    use crate::serving::quic::handlers::redirect::redirect_for;
    use crate::shards::raft::tests as fixture;

    /// What the control stream answers a subscribe to `orders` with before
    /// it registers anything, to a client that follows redirects.
    fn redirected(ingress: &crate::shards::routing::IngressRouter) -> Option<Message> {
        redirect_for(
            Some(ingress),
            None,
            "t1",
            "ns",
            "orders",
            0,
            crate::shards::ShardKind::Stream,
            felix_wire::FEATURE_REDIRECT,
        )
    }

    /// **A subscribe to a Raft shard is served on the group's leader, on its
    /// term alone, and gets each committed record. A follower that knows the
    /// leader serves it too, with the same records at the same offsets.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_raft_shard_is_subscribed_to_on_its_leader_and_followers() -> Result<()> {
        let (_net, members, leader) = fixture::trio().await;
        let orders = fixture::key("orders", 0);
        let term = members[leader].shards.leading(&orders).expect("term");
        let ingress = fixture::ingress(&members[leader].shards);
        // The broker lease is not held; the term is what serves the shard.
        assert_eq!(redirected(&ingress), None);

        let (server_config, cert) = make_server_config()?;
        let transport = TransportConfig::default();
        let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport.clone())?;
        let addr = server.local_addr()?;
        let (out_ack_tx, mut out_ack_rx) = mpsc::channel(4);
        let out_ack_depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (ack_throttle_tx, _ack_throttle_rx) = tokio::sync::watch::channel(false);
        let ack_timeout_state = Arc::new(parking_lot::Mutex::new(AckTimeoutState::new(
            std::time::Instant::now(),
        )));
        let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);
        let broker = Arc::clone(&members[leader].broker);
        // Kept past the handler: the lanes write the events.
        let lane_manager = WriterLaneManager::new(&test_config());
        let server_lanes = Arc::clone(&lane_manager);
        let server_task = tokio::spawn(async move {
            let connection = server.accept().await?;
            handle_subscribe_message(
                broker,
                connection,
                test_config(),
                &IdentityLimits::unlimited(),
                &server_lanes,
                Some(&ingress),
                None,
                &out_ack_tx,
                &out_ack_depth,
                &ack_throttle_tx,
                &ack_timeout_state,
                &cancel_tx,
                "t1".to_string(),
                "ns".to_string(),
                "orders".to_string(),
                Some(21),
                None,
                None,
                None,
                None,
                felix_wire::ORIGINAL_V1_FLAGS,
                0,
                0,
                None,
            )
            .await
        });
        let client = QuicClient::bind("0.0.0.0:0".parse()?, make_client_config(cert)?, transport)?;
        let connection = client.connect(addr, "localhost").await?;
        let ack = tokio::time::timeout(Duration::from_secs(10), out_ack_rx.recv())
            .await
            .context("ack timeout")?
            .context("ack missing")?;
        assert!(
            matches!(
                ack,
                Outgoing::Message(Message::Subscribed {
                    subscription_id: 21,
                    ..
                })
            ),
            "the leader refused the subscribe: {ack:?}"
        );
        let mut events = tokio::time::timeout(Duration::from_secs(10), connection.accept_uni())
            .await
            .context("accept uni timeout")??;
        let mut scratch = crate::serving::quic::FrameScratch::new();
        let hello =
            crate::serving::quic::codec::read_message_limited(&mut events, 16 * 1024, &mut scratch)
                .await?;
        assert!(matches!(hello, Some(Message::EventStreamHello { .. })));

        members[leader].publish(term, b"one").await;
        let second = members[leader].publish(term, b"two").await;

        for expected in [&b"one"[..], b"two"] {
            let frame = tokio::time::timeout(
                Duration::from_secs(10),
                crate::serving::quic::codec::read_frame_limited_into(
                    &mut events,
                    16 * 1024,
                    &mut scratch,
                ),
            )
            .await
            .context("event timeout")??
            .expect("event frame");
            let payloads = decode_delivery_payloads(&frame).context("decode batch")?;
            assert_eq!(payloads, [Bytes::copy_from_slice(expected)]);
        }
        assert!(server_task.await.context("server join")??);

        let follower = &members[(leader + 1) % 3];
        let ingress = fixture::ingress(&follower.shards);
        fixture::until("the follower serves the shard's readers", || {
            redirected(&ingress).is_none()
        })
        .await;
        // Wait for the follower's sequence to pass the second record, by a
        // read or by a jump, so the reader's first record is the third. Its
        // cursor tail would not say so: that follows the member's log, which
        // holds a record before it is delivered.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let from = felix_broker::StartPosition::Offset(second);
            let probe = follower
                .broker
                .subscribe_from("t1", "ns", "orders", 0, from);
            // A follower whose log has not reached the record yet says the
            // offset is in the future.
            match probe.await {
                Ok(probe) if probe.backlog_start > second || !probe.backlog.is_empty() => break,
                Ok(_) | Err(felix_broker::BrokerError::CursorInFuture { .. }) => {}
                Err(error) => panic!("probe: {error:?}"),
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the follower never delivered the second record"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (mut receiver, _guard) = {
            let subscription = follower.broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        let orders_key = fixture::key("orders", 0);
        assert!(
            crate::serving::quic::handlers::redirect::stopped_serving(Some(&ingress), &orders_key)
                .is_none(),
            "a follower's subscriber was let go"
        );
        let third = members[leader].publish(term, b"three").await;
        let fourth = members[leader].publish(term, b"four").await;
        assert_eq!(
            fixture::delivered(&mut receiver).await,
            (third, Bytes::from_static(b"three"))
        );
        assert_eq!(
            fixture::delivered(&mut receiver).await,
            (fourth, Bytes::from_static(b"four"))
        );
        fixture::stop(&members).await;
        Ok(())
    }

    /// **A resume offset a follower's log has not reached is answered with a
    /// redirect to the leader.** The offset came from a broker that is
    /// ahead, so "in the future" would be wrong. The leader still says so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_follower_behind_a_resume_offset_redirects_to_its_leader() {
        let (_net, members, leader) = fixture::trio().await;
        let orders = fixture::key("orders", 0);
        let term = members[leader].shards.leading(&orders).expect("term");
        let follower = &members[(leader + 1) % 3];
        let ingress = fixture::ingress(&follower.shards);
        fixture::until("the follower serves the shard's readers", || {
            redirected(&ingress).is_none()
        })
        .await;
        let ahead = || felix_broker::BrokerError::CursorInFuture {
            requested: 9,
            tail: 2,
        };
        // The client follows a redirect only to an address it is given.
        let endpoints = crate::cluster::client_endpoints::ClientEndpoints::new();
        let leader_endpoint = felix_wire::BrokerEndpoint {
            node_id: members[leader].name.to_string(),
            addr: "10.0.0.4:5000".to_string(),
        };
        endpoints.refresh(&crate::cluster::node_catalog::NodeCatalog {
            nodes: Default::default(),
            client_endpoints: vec![leader_endpoint.clone()],
            redirect_endpoints: vec![leader_endpoint],
            kafka_endpoints: Vec::new(),
        });
        let refusal = |ingress: &crate::shards::routing::IngressRouter| {
            subscribe_refusal(
                ahead(),
                Some(ingress),
                Some(&endpoints),
                ("t1", "ns", "orders", 0),
                felix_wire::FEATURE_REDIRECT,
            )
        };

        assert_eq!(
            refusal(&ingress),
            Message::NotLeader {
                node_id: members[leader].name.to_string(),
                addr: Some("10.0.0.4:5000".to_string()),
                generation: term,
            }
        );
        let on_leader = fixture::ingress(&members[leader].shards);
        assert_eq!(refusal(&on_leader), subscribe_error_message(ahead()));
        fixture::stop(&members).await;
    }

    /// **Until the fleet finalizes `raft_follower_read`, a follower's resume
    /// from an offset is answered with a redirect to the leader.** The
    /// follower's log may lack a trim the leader already answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_follower_resume_before_raft_follower_read_redirects_to_its_leader() {
        let (net, members, leader) = fixture::trio().await;
        net.follower_reads_off
            .store(true, std::sync::atomic::Ordering::Release);
        let orders = fixture::key("orders", 0);
        let term = members[leader].shards.leading(&orders).expect("term");
        let follower = &members[(leader + 1) % 3];
        let ingress = fixture::ingress(&follower.shards);
        fixture::until("the follower serves the shard's readers", || {
            redirected(&ingress).is_none()
        })
        .await;
        let endpoints = crate::cluster::client_endpoints::ClientEndpoints::new();
        let leader_endpoint = felix_wire::BrokerEndpoint {
            node_id: members[leader].name.to_string(),
            addr: "10.0.0.4:5000".to_string(),
        };
        endpoints.refresh(&crate::cluster::node_catalog::NodeCatalog {
            nodes: Default::default(),
            client_endpoints: vec![leader_endpoint.clone()],
            redirect_endpoints: vec![leader_endpoint],
            kafka_endpoints: Vec::new(),
        });

        let refused = follower
            .broker
            .subscribe_from("t1", "ns", "orders", 0, StartPosition::Offset(0))
            .await
            .expect_err("a follower resume before the finalize");
        let refusal = subscribe_refusal(
            refused,
            Some(&ingress),
            Some(&endpoints),
            ("t1", "ns", "orders", 0),
            felix_wire::FEATURE_REDIRECT,
        );
        assert_eq!(
            refusal,
            Message::NotLeader {
                node_id: members[leader].name.to_string(),
                addr: Some("10.0.0.4:5000".to_string()),
                generation: term,
            }
        );
        fixture::stop(&members).await;
    }

    /// **A read a follower leaves to the leader is a retryable `not_ready`
    /// when the follower knows no leader to redirect to.**
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_follower_with_no_leader_answers_on_leader_as_not_ready() {
        let (net, mut members, leader) = fixture::trio().await;
        let follower = members.remove((leader + 1) % 3);
        let ingress = fixture::ingress(&follower.shards);
        for member in &members {
            net.forget(member.name);
        }
        fixture::stop(&members).await;
        fixture::until("the follower knows no leader", || {
            redirected(&ingress).is_some()
        })
        .await;
        let on_leader = felix_broker::BrokerError::NotReadable {
            stream: "orders".to_string(),
            shard: 0,
            reason: felix_broker::NotReadable::OnLeader,
        };
        let refusal = subscribe_refusal(
            on_leader,
            Some(&ingress),
            None,
            ("t1", "ns", "orders", 0),
            felix_wire::FEATURE_REDIRECT,
        );
        let Message::Error {
            code,
            retry,
            detail,
            ..
        } = &refusal
        else {
            panic!("not an error: {refusal:?}");
        };
        assert_eq!(
            *code,
            Some(felix_wire::ErrorCode::ShardUnavailable),
            "{refusal:?}"
        );
        assert_eq!(*retry, Some(felix_wire::RetryClass::Retry), "{refusal:?}");
        assert_eq!(
            detail.as_ref().and_then(|detail| detail.reason.as_deref()),
            Some(felix_wire::shard_unavailable_reason::NOT_READY),
            "{refusal:?}"
        );
        fixture::stop(std::slice::from_ref(&follower)).await;
    }

    /// **A member that knows no leader serves no reader.** Its commit index
    /// has stopped, so a subscriber there would wait and be told nothing:
    /// a new one is refused and those registered are ended.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_member_with_no_leader_serves_no_reader() {
        use crate::shards::routing::EngineShards;

        let (net, mut members, leader) = fixture::trio().await;
        let follower = members.remove((leader + 1) % 3);
        let ingress = fixture::ingress(&follower.shards);
        fixture::until("the follower serves the shard's readers", || {
            redirected(&ingress).is_none()
        })
        .await;
        let (mut receiver, _guard) = {
            let subscription = follower.broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };

        // The rest of the group goes away: the follower is cut off.
        for member in &members {
            net.forget(member.name);
        }
        fixture::stop(&members).await;
        fixture::until("the follower knows no leader", || {
            redirected(&ingress).is_some()
        })
        .await;
        // The hint may name the dead leader, so the answer is a retry and
        // not a redirect to it.
        let answer = redirected(&ingress).expect("a refusal");
        assert!(
            !matches!(answer, Message::NotLeader { .. })
                && format!("{answer:?}").contains("not_ready"),
            "a new subscribe was not told to retry: {answer:?}"
        );
        follower
            .shards
            .take(&mut fixture::assignments([fixture::replicated()]))
            .await;

        let ended = tokio::time::timeout(Duration::from_secs(20), receiver.recv()).await;
        assert!(
            ended.expect("ended in time").is_none(),
            "a cut-off member kept its subscriber"
        );
        EngineShards::shutdown(&*follower.shards).await;
    }

    /// **Nor does a leader no majority answers.** openraft never steps it
    /// down, and its commit index has stopped like a cut-off follower's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_leader_no_majority_answers_serves_no_reader() {
        use crate::shards::routing::EngineShards;

        let (net, mut members, leader) = fixture::trio().await;
        let leading = members.remove(leader);
        let ingress = fixture::ingress(&leading.shards);
        let (mut receiver, _guard) = {
            let subscription = leading.broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        assert!(redirected(&ingress).is_none());

        for member in &members {
            net.forget(member.name);
        }
        fixture::stop(&members).await;
        fixture::until("the leader serves no reader", || {
            redirected(&ingress).is_some()
        })
        .await;
        leading
            .shards
            .take(&mut fixture::assignments([fixture::replicated()]))
            .await;

        let ended = tokio::time::timeout(Duration::from_secs(20), receiver.recv()).await;
        assert!(
            ended.expect("ended in time").is_none(),
            "a cut-off leader kept its subscriber"
        );
        EngineShards::shutdown(&*leading.shards).await;
    }
}
