//! `trim_before` over QUIC: a trim hides the records below its floor, a
//! stale expected offset writes nothing, only a manage or trim grant may
//! trim, and every refusal has a code of its own.

use super::*;

/// One authenticated control stream, answering each request with the next
/// message the broker sends.
struct Session {
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    scratch: felix_broker_service::serving::quic::FrameScratch,
    _connection: felix_transport::QuicConnection,
    _client: QuicClient,
    /// Where the shard's first record lands. A Raft log opens with entries
    /// that hold no record, so offsets here are counted from it.
    base: u64,
}

impl Session {
    /// Authenticate with `perms`, offering the baseline and commit acks.
    ///
    /// Commit acks, so a trim sent right after a publish finds the batch in
    /// the log whatever the broker's own ack policy.
    async fn open(
        addr: std::net::SocketAddr,
        cert: CertificateDer<'static>,
        perms: &[&str],
        base: u64,
    ) -> Result<(Self, Option<u32>)> {
        let client = QuicClient::bind(
            "0.0.0.0:0".parse()?,
            build_quinn_client_config(cert)?,
            TransportConfig::default(),
        )?;
        let connection = client.connect(addr, "localhost").await?;
        let (send, recv) = connection.open_bi().await?;
        let mut session = Self {
            send,
            recv,
            scratch: felix_broker_service::serving::quic::FrameScratch::new(),
            _connection: connection,
            _client: client,
            base,
        };
        let token = auth_fixture("t1", perms.iter().map(|perm| perm.to_string()).collect()).token;
        let mut auth = felix_wire::baseline_auth("t1", token);
        if let Message::Auth {
            client_features,
            client_features_hi,
            ..
        } = &mut auth
        {
            let (features, features_hi) = felix_wire::offer_features(
                client_features.unwrap_or(0) | felix_wire::FEATURE_ACK_ON_COMMIT,
                client_features_hi.unwrap_or(0),
            );
            *client_features = Some(features);
            *client_features_hi = features_hi;
        }
        let answer = session.exchange(auth).await?;
        match answer {
            Message::AuthOk {
                server_features_hi, ..
            } => Ok((session, server_features_hi)),
            other => anyhow::bail!("expected auth_ok, got {other:?}"),
        }
    }

    async fn exchange(&mut self, message: Message) -> Result<Message> {
        felix_broker_service::serving::quic::write_message(&mut self.send, message).await?;
        timeout(
            Duration::from_secs(10),
            felix_broker_service::serving::quic::read_message_limited(
                &mut self.recv,
                1 << 20,
                &mut self.scratch,
            ),
        )
        .await??
        .context("the broker closed the stream")
    }

    /// Publish `count` records to a shard that holds none yet.
    async fn publish(&mut self, count: usize) -> Result<()> {
        let payloads: Vec<Vec<u8>> = (0..count).map(|n| format!("r{n}").into_bytes()).collect();
        let bytes = felix_wire::binary::encode_acked_publish_batch_bytes(
            1,
            AckMode::PerBatch,
            "t1",
            "default",
            "orders",
            &payloads,
        )?;
        self.send.write_all(&bytes).await?;
        let frame = timeout(
            Duration::from_secs(10),
            felix_broker_service::serving::quic::read_frame_limited_into(
                &mut self.recv,
                1 << 20,
                &mut self.scratch,
            ),
        )
        .await??
        .context("the broker closed the stream")?;
        let ack = felix_wire::binary::decode_publish_ack(&frame)?;
        // An offset is sent only once the batch is in the log.
        anyhow::ensure!(
            ack.error.is_none() && ack.offset == Some(self.base),
            "publish acked after its write at {}: {ack:?}",
            self.base
        );
        Ok(())
    }

    async fn trim(&mut self, before: u64, expected_offset: u64) -> Result<Message> {
        self.exchange(Message::TrimBefore {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            stream: "orders".to_string(),
            shard: 0,
            before: self.base + before,
            expected_offset: self.base + expected_offset,
            headers: Some(bytes::Bytes::from_static(b"holder-2")),
            request_id: 7,
        })
        .await
    }

    async fn read_from(&mut self, from: u64) -> Result<Message> {
        self.exchange(Message::StreamRead {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            stream: "orders".to_string(),
            shard: 0,
            from: self.base + from,
            end: None,
            max_records: 0,
            max_bytes: 0,
            request_id: 8,
        })
        .await
    }
}

const MANAGER: &[&str] = &[
    "stream.manage:stream:t1/*/*",
    "stream.publish:stream:t1/*/*",
    "stream.subscribe:stream:t1/*/*",
];

fn code_of(message: &Message) -> Option<(felix_wire::ErrorCode, Option<String>)> {
    match message {
        Message::Error { code, detail, .. } | Message::PublishError { code, detail, .. } => Some((
            code.clone()?,
            detail.as_ref().and_then(|d| d.reason.clone()),
        )),
        _ => None,
    }
}

/// **A trim hides what is below its floor, and a stale one writes nothing.**
/// A read below the floor is too old, names the floor and carries the trim's
/// headers to a client that asked for them, and a retry with the old tail is
/// refused with the new one.
#[tokio::test]
#[serial]
async fn a_trim_hides_history_and_a_stale_one_is_refused() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (broker, addr, cert, auth, _config, server_task) = serve_durable_orders(dir.path()).await?;
    let base = await_stream_group(addr, cert.clone(), &auth, "orders").await?;
    broker.allow_head_trims_when(|| true);
    broker.allow_raft_head_trims_when(|| true);
    let (mut session, server_hi) = Session::open(addr, cert.clone(), MANAGER, base).await?;
    assert!(
        server_hi.is_some_and(|hi| felix_wire::supports_feature(hi, felix_wire::FEATURE_HEAD_TRIM)),
        "the broker advertises head_trim: {server_hi:?}"
    );
    session.publish(10).await?;

    match session.trim(5, 10).await? {
        Message::TrimOk {
            request_id: 7,
            offset: Some(offset),
            oldest,
        } if offset == base + 10 && oldest == base + 5 => {}
        other => anyhow::bail!("expected trim_ok at 10, got {other:?}"),
    }
    match session.read_from(0).await? {
        Message::SubscribeCursorError {
            reason: felix_wire::CursorErrorReason::TooOld,
            requested,
            available,
            trim_headers: Some(headers),
        } if requested == base && available == base + 5 => assert_eq!(&headers[..], b"holder-2"),
        other => anyhow::bail!("expected too_old at 5 with the headers, got {other:?}"),
    }
    match session.read_from(5).await? {
        Message::StreamRecords { records, .. } => {
            let offsets: Vec<u64> = records.iter().map(|record| record.offset).collect();
            let expected: Vec<u64> = (5..10).map(|offset| base + offset).collect();
            assert_eq!(offsets, expected, "the trim record is not a record");
        }
        other => anyhow::bail!("expected records from 5, got {other:?}"),
    }

    // The same request again: if the offset-rule marker had not committed yet,
    // the trim took one offset and the tail moved to 11; past the marker it
    // took no offset, so the tail stayed at 10 and the retry is a no-op.
    let tail_rel = match session.trim(5, 10).await? {
        Message::PublishRefused {
            request_id: 7,
            reason: felix_wire::PublishRefusalReason::OffsetMismatch { tail },
            ..
        } if tail == base + 11 => 11,
        Message::TrimOk {
            request_id: 7,
            offset: None,
            oldest,
        } if oldest == base + 5 => 10,
        other => anyhow::bail!(
            "expected offset_mismatch with tail 11 or no-op trim_ok at 5, got {other:?}"
        ),
    };
    let (mut late, _) = Session::open(addr, cert, MANAGER, base).await?;
    match late.trim(8, tail_rel - 1).await? {
        Message::PublishRefused {
            reason: felix_wire::PublishRefusalReason::OffsetMismatch { tail },
            ..
        } if tail == base + tail_rel => {}
        other => anyhow::bail!("expected offset_mismatch with tail {tail_rel}, got {other:?}"),
    }
    match late.read_from(0).await? {
        Message::SubscribeCursorError { available, .. } if available == base + 5 => {}
        other => anyhow::bail!("a refused trim moved the floor: {other:?}"),
    }
    // Each refused trim wrote nothing.
    match session.trim(5, tail_rel).await? {
        Message::TrimOk {
            offset: None,
            oldest,
            ..
        } if oldest == base + 5 => {}
        other => anyhow::bail!("expected a no-op at the tail {tail_rel}, got {other:?}"),
    }
    server_task.abort();
    Ok(())
}

/// **Only a grant that allows trims allows one.** A viewer and a publisher
/// are refused with `forbidden`, write nothing, and keep their stream.
#[tokio::test]
#[serial]
async fn a_viewer_or_publisher_cannot_trim() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (broker, addr, cert, auth, _config, server_task) = serve_durable_orders(dir.path()).await?;
    let base = await_stream_group(addr, cert.clone(), &auth, "orders").await?;
    broker.allow_head_trims_when(|| true);
    broker.allow_raft_head_trims_when(|| true);
    let (mut manager, _) = Session::open(addr, cert.clone(), MANAGER, base).await?;
    manager.publish(4).await?;

    for perms in [
        &["stream.subscribe:stream:t1/*/*"][..],
        &["stream.publish:stream:t1/*/*"][..],
    ] {
        let (mut session, _) = Session::open(addr, cert.clone(), perms, base).await?;
        let answer = session.trim(2, 4).await?;
        assert_eq!(
            code_of(&answer).map(|(code, _)| code),
            Some(felix_wire::ErrorCode::Forbidden),
            "{perms:?}: {answer:?}"
        );
        // Still open, and nothing was trimmed.
        let answer = session.trim(2, 4).await?;
        assert!(code_of(&answer).is_some(), "{perms:?}: {answer:?}");
    }
    match manager.read_from(0).await? {
        Message::StreamRecords { records, .. } => assert_eq!(records.len(), 4),
        other => anyhow::bail!("expected every record, got {other:?}"),
    }

    // `stream.trim` alone is enough.
    let (mut trimmer, _) =
        Session::open(addr, cert, &["stream.trim:stream:t1/default/orders"], base).await?;
    match trimmer.trim(2, 4).await? {
        Message::TrimOk { oldest, .. } if oldest == base + 2 => {}
        other => anyhow::bail!("expected trim_ok, got {other:?}"),
    }
    server_task.abort();
    Ok(())
}

/// **Each refusal has its own code.** Before the node allows trims the
/// answer is `feature_not_enabled` naming `head_trim`; a floor past the
/// trim's own record is `invalid_request` with `trim_past_tail`.
#[tokio::test]
#[serial]
async fn refusals_are_coded() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (broker, addr, cert, auth, _config, server_task) = serve_durable_orders(dir.path()).await?;
    let base = await_stream_group(addr, cert.clone(), &auth, "orders").await?;
    let enabled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gate = Arc::clone(&enabled);
    let raft_gate = Arc::clone(&gate);
    broker.allow_head_trims_when(move || gate.load(std::sync::atomic::Ordering::Acquire));
    broker.allow_raft_head_trims_when(move || raft_gate.load(std::sync::atomic::Ordering::Acquire));
    let (mut session, _) = Session::open(addr, cert.clone(), MANAGER, base).await?;
    session.publish(4).await?;

    let answer = session.trim(2, 4).await?;
    match &answer {
        Message::PublishError {
            request_id: 7,
            message,
            ..
        } => assert!(
            message.starts_with("trim not served: head trims are not enabled"),
            "{message}"
        ),
        other => panic!("a refusal answers the request: {other:?}"),
    }
    assert_eq!(
        code_of(&answer),
        Some((
            felix_wire::ErrorCode::FeatureNotEnabled,
            Some(felix_wire::trim_reason::HEAD_TRIM.to_string())
        )),
        "{answer:?}"
    );
    enabled.store(true, std::sync::atomic::Ordering::Release);
    let answer = session.trim(5, 4).await?;
    assert_eq!(
        code_of(&answer),
        Some((
            felix_wire::ErrorCode::InvalidRequest,
            Some(felix_wire::trim_reason::PAST_TAIL.to_string())
        )),
        "{answer:?}"
    );
    assert!(matches!(session.trim(2, 4).await?, Message::TrimOk { .. }));

    server_task.abort();
    Ok(())
}
