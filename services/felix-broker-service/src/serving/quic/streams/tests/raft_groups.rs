//! Consumer groups on a Raft shard through the control stream.

use super::*;
use crate::serving::quic::ClusterContext;
use crate::shards::raft::tests as fixture;
use crate::shards::routing::{EngineShards, StreamEngine};
use felix_common::fleet::{FleetGate, RAFT_CONSUMER_GROUPS};
use felix_wire::StartPosition;

fn frame(message: Message) -> Result<Option<Frame>> {
    Ok(Some(frame_from_message(message)))
}

fn publish_if(request_id: u64, payload: &[u8], expected_offset: u64) -> Result<Option<Frame>> {
    frame(Message::PublishIf {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        payloads: vec![payload.to_vec()],
        key: None,
        shard: Some(0),
        expected_offset,
        request_id,
    })
}

/// A group message for group `workers` of `t1/ns/orders` shard 0.
macro_rules! group {
    ($variant:ident { $($field:ident: $value:expr),* $(,)? }) => {
        frame(Message::$variant {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: "orders".to_string(),
            shard: 0,
            group: "workers".to_string(),
            request_id: 1,
            $($field: $value),*
        })
    };
}

fn poll(max_records: u32) -> Result<Option<Frame>> {
    group!(GroupPoll {
        max_records: max_records,
        wait_ms: 0,
        consumer: None,
        reclaim: false,
        visibility_ms: 0,
    })
}

fn offsets(message: &Message) -> Vec<u64> {
    match message {
        Message::GroupRecords { records, .. } => records.iter().map(|r| r.offset).collect(),
        other => panic!("not records: {other:?}"),
    }
}

fn ok(message: &Message) {
    assert!(
        !matches!(message, Message::Error { .. }),
        "refused: {message:?}"
    );
}

/// A one-node Raft broker serving `t1/ns/orders` shard 0, before any
/// registration answer.
struct RaftShard {
    _root: tempfile::TempDir,
    broker: Arc<Broker>,
    shards: Arc<crate::shards::raft::RaftShards>,
    gate: Arc<FleetGate>,
    config: BrokerConfig,
    cluster: ClusterContext,
}

impl RaftShard {
    async fn start() -> Result<Self> {
        let shard = Self::open().await?;
        shard.form().await;
        Ok(shard)
    }

    /// The shard's member opened here but never formed, so it leads nothing.
    async fn open() -> Result<Self> {
        let root = tempfile::tempdir()?;
        // As a broker with durable storage is built; without settings a
        // record is dead-lettered at its first lapse.
        let broker = Broker::new(felix_storage::EphemeralCache::new().into()).with_group_settings(
            felix_broker::GroupSettings {
                visibility: Duration::from_secs(30),
                max_attempts: 5,
                max_in_flight: 10_000,
            },
        );
        let broker = fixture::registered(
            broker,
            root.path(),
            1,
            fixture::INCARNATION,
            felix_broker::ConsistencyLevel::Quorum,
            felix_storage::log::LogConfig {
                fsync_mode: felix_storage::log::FsyncMode::None,
                preallocate_segments: false,
                ..Default::default()
            },
        )
        .await;
        let shards = fixture::shards(&broker);
        let assigned = fixture::assigned(fixture::key("orders", 0), fixture::INCARNATION);
        shards.take(&mut fixture::assignments([assigned])).await;
        let gate = Arc::new(FleetGate::new([RAFT_CONSUMER_GROUPS.name()]));
        let engine = Arc::new(
            StreamEngine::new(Some(fixture::ingress(&shards))).with_fleet(Arc::clone(&gate)),
        );
        engine.set_raft(Arc::clone(&shards));
        Ok(Self {
            _root: root,
            broker,
            shards,
            gate,
            config: BrokerConfig::default(),
            cluster: ClusterContext {
                engine,
                ..ClusterContext::default()
            },
        })
    }

    /// Form the group, so this member leads it.
    async fn form(&self) {
        let orders = fixture::key("orders", 0);
        let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
        fixture::take_formed(&self.shards, assigned).await;
        fixture::until("the term is served", || {
            self.shards.leading(&orders).is_some()
        })
        .await;
    }

    /// One request on a connection of its own, and its answer.
    async fn answer(&self, auth: &AuthFixture, request: Result<Option<Frame>>) -> Message {
        self.answer_offering(auth, 0, request).await
    }

    /// [`Self::answer`] from a client offering `features_hi` on top of the
    /// baseline.
    async fn answer_offering(
        &self,
        auth: &AuthFixture,
        features_hi: u32,
        request: Result<Option<Frame>>,
    ) -> Message {
        let mut hello = auth_message(auth);
        if let Message::Auth {
            client_features_hi: Some(hi),
            ..
        } = &mut hello
        {
            *hi |= features_hi;
        }
        let frames = vec![Ok(Some(frame_from_message(hello))), request];
        let (_, messages) = run_control_loop_on(
            Arc::clone(&self.broker),
            Arc::clone(&auth.auth),
            frames,
            self.config.clone(),
            crate::serving::quic::handlers::publish::build_publish_context(
                Arc::clone(&self.broker),
                &self.config,
                self.cluster.clone(),
            ),
        )
        .await
        .expect("ran");
        messages
            .into_iter()
            .rev()
            .find_map(|message| match message {
                Outgoing::Message(message) => Some(message),
                _ => None,
            })
            .expect("answered")
    }

    async fn stop(self) {
        EngineShards::shutdown(&*self.shards).await;
    }
}

fn group_perms(manage: bool) -> Vec<String> {
    let mut perms = default_perms();
    perms.push("group.consume:stream:t1/*/*".to_string());
    if manage {
        perms.push("group.manage:stream:t1/*/*".to_string());
    }
    perms
}

/// **Every group operation on a Raft shard is answered as on the hybrid.**
/// `raft_consumer_groups` is in the 0.8 baseline, so a broker that reports
/// it serves groups before the control plane answers. Seek, poll, ack, dead
/// letter, list, redrive, nack, discard, describe and delete each go through
/// the shard's log.
#[tokio::test]
async fn group_operations_on_a_raft_shard_are_answered_as_on_the_hybrid() -> Result<()> {
    let shard = RaftShard::start().await?;
    let auth = auth_fixture("t1", group_perms(true));
    // One request per run, so its answer is the last message.
    let run = |request: Result<Option<Frame>>| shard.answer(&auth, request);

    // No registration answer yet: the baseline is on from the start.
    ok(&run(poll(10)).await);

    // Learn the tail, then write three records from it.
    let tail = match run(publish_if(1, b"far", 1_000_000)).await {
        Message::PublishRefused {
            reason: felix_wire::PublishRefusalReason::OffsetMismatch { tail },
            ..
        } => tail,
        other => panic!("not refused with the tail: {other:?}"),
    };
    for (at, payload) in [b"r0", b"r1", b"r2"].iter().enumerate() {
        ok(&run(publish_if(1, *payload, tail + at as u64)).await);
    }
    let [r0, r1, r2] = [tail, tail + 1, tail + 2];

    match run(group!(GroupSeek {
        start: StartPosition::Offset(r0),
        if_new: false
    }))
    .await
    {
        Message::GroupPosition { offset, .. } => assert_eq!(offset, r0),
        other => panic!("not sought: {other:?}"),
    }
    assert_eq!(offsets(&run(poll(2)).await), [r0, r1]);
    ok(&run(group!(GroupAck {
        offset: r0,
        attempts: 0
    }))
    .await);
    ok(&run(group!(GroupDeadLetter { offset: r1 })).await);
    match run(group!(GroupDeadLetters {})).await {
        Message::GroupDeadLetterList { offsets, .. } => assert_eq!(offsets, [r1]),
        other => panic!("not listed: {other:?}"),
    }
    ok(&run(group!(GroupRedrive { offset: r1 })).await);
    assert_eq!(offsets(&run(poll(10)).await), [r1, r2]);
    ok(&run(group!(GroupNack {
        offset: r2,
        delay_ms: 0,
        attempts: 0
    }))
    .await);
    ok(&run(group!(GroupDeadLetter { offset: r2 })).await);
    ok(&run(group!(GroupDiscard { offset: r2 })).await);
    match run(group!(GroupDescribe {})).await {
        Message::GroupInfo {
            dead_letters, tail, ..
        } => {
            assert_eq!(dead_letters, 0);
            // The group entries after r2 hold no record, so not counted.
            assert_eq!(tail, r2 + 1);
        }
        other => panic!("not described: {other:?}"),
    }
    for existed in [true, false] {
        match run(group!(GroupDelete {})).await {
            Message::GroupDeleted { existed: was, .. } => assert_eq!(was, existed),
            other => panic!("not deleted: {other:?}"),
        }
    }
    shard.stop().await;
    Ok(())
}

/// **Configuring a group's claims takes `group.manage`.** A principal that
/// may only consume is refused; one that may manage gets the setting back
/// once it applied, describe reports it, and a delete keeps it.
#[tokio::test]
async fn a_claims_setting_needs_group_manage_and_outlives_a_delete() -> Result<()> {
    let shard = RaftShard::start().await?;
    shard.gate.observe([RAFT_CONSUMER_GROUPS.name()]);
    let consumer = auth_fixture("t1", group_perms(false));
    let operator = auth_fixture("t1", group_perms(true));
    let configure = |claims| group!(GroupConfigure { claims: claims });
    let claims_of = |message: Message| match message {
        Message::GroupInfo { claims, .. } => claims,
        other => panic!("not described: {other:?}"),
    };

    match shard
        .answer(&consumer, configure(felix_wire::GroupClaims::Durable))
        .await
    {
        Message::Error { code, .. } => assert_eq!(code, Some(felix_wire::ErrorCode::Forbidden)),
        other => panic!("a consume-only principal configured the group: {other:?}"),
    }
    // Never configured: claims are held by the leader.
    assert_eq!(
        claims_of(shard.answer(&consumer, group!(GroupDescribe {})).await),
        felix_wire::GroupClaims::Leader
    );

    match shard
        .answer(&operator, configure(felix_wire::GroupClaims::Durable))
        .await
    {
        Message::GroupConfigured { claims, .. } => {
            assert_eq!(claims, felix_wire::GroupClaims::Durable)
        }
        other => panic!("not configured: {other:?}"),
    }
    assert_eq!(
        claims_of(shard.answer(&consumer, group!(GroupDescribe {})).await),
        felix_wire::GroupClaims::Durable
    );
    match shard.answer(&operator, group!(GroupDelete {})).await {
        Message::GroupDeleted { .. } => {}
        other => panic!("not deleted: {other:?}"),
    }
    assert_eq!(
        claims_of(shard.answer(&consumer, group!(GroupDescribe {})).await),
        felix_wire::GroupClaims::Durable,
        "a delete reset the setting"
    );
    shard.stop().await;
    Ok(())
}

fn claims_of(message: Message) -> felix_wire::GroupClaims {
    match message {
        Message::GroupInfo { claims, .. } => claims,
        other => panic!("not described: {other:?}"),
    }
}

/// Publish `n` records to shard 0 and return the first one's offset.
async fn publish_records(shard: &RaftShard, auth: &AuthFixture, n: u64) -> u64 {
    let tail = match shard.answer(auth, publish_if(1, b"far", 1_000_000)).await {
        Message::PublishRefused {
            reason: felix_wire::PublishRefusalReason::OffsetMismatch { tail },
            ..
        } => tail,
        other => panic!("not refused with the tail: {other:?}"),
    };
    for at in 0..n {
        ok(&shard.answer(auth, publish_if(1, b"r", tail + at)).await);
    }
    tail
}

/// A poll of `group` for one record.
fn poll_group(group: &str) -> Result<Option<Frame>> {
    frame(Message::GroupPoll {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        group: group.to_string(),
        request_id: 1,
        max_records: 1,
        wait_ms: 0,
        consumer: None,
        reclaim: false,
        visibility_ms: 0,
    })
}

/// A seek of `group` to `offset`.
fn seek_group(group: &str, offset: u64) -> Result<Option<Frame>> {
    frame(Message::GroupSeek {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        group: group.to_string(),
        request_id: 1,
        start: StartPosition::Offset(offset),
        if_new: false,
    })
}

fn describe_group(group: &str) -> Result<Option<Frame>> {
    frame(Message::GroupDescribe {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        group: group.to_string(),
        request_id: 1,
    })
}

/// **A group created by a client that did not offer `FEATURE_LEADER_CLAIMS`
/// holds durable claims**, whether its first poll or a `group_seek` created
/// it. Such a client predates leader-held claims, so it keeps what it was
/// built for. One that offered the bit gets `leader`.
#[tokio::test]
async fn a_new_group_holds_the_claims_its_creator_negotiated() -> Result<()> {
    let shard = RaftShard::start().await?;
    shard.gate.observe([RAFT_CONSUMER_GROUPS.name()]);
    let auth = auth_fixture("t1", group_perms(true));
    let first = publish_records(&shard, &auth, 1).await;
    let leader_claims = felix_wire::FEATURE_LEADER_CLAIMS;
    let (on, by) = (&shard, &auth);
    let claims =
        |group: &'static str| async move { claims_of(on.answer(by, describe_group(group)).await) };

    assert_eq!(
        offsets(&shard.answer(&auth, poll_group("old_poll")).await),
        [first]
    );
    assert_eq!(claims("old_poll").await, felix_wire::GroupClaims::Durable);
    let polled = shard
        .answer_offering(&auth, leader_claims, poll_group("new_poll"))
        .await;
    assert_eq!(offsets(&polled), [first]);
    assert_eq!(claims("new_poll").await, felix_wire::GroupClaims::Leader);

    ok(&shard.answer(&auth, seek_group("old_seek", first)).await);
    assert_eq!(claims("old_seek").await, felix_wire::GroupClaims::Durable);
    ok(&shard
        .answer_offering(&auth, leader_claims, seek_group("new_seek", first))
        .await);
    assert_eq!(claims("new_seek").await, felix_wire::GroupClaims::Leader);
    shard.stop().await;
    Ok(())
}

/// **A group that exists keeps its setting whichever client polls or seeks
/// it.** A client without `FEATURE_LEADER_CLAIMS` on a `leader` group gets
/// leader-held claims: a poll is not a commit, and a change of leader hands
/// out again what it held.
#[tokio::test]
async fn an_existing_leader_group_stays_leader_for_any_client() -> Result<()> {
    let shard = RaftShard::start().await?;
    shard.gate.observe([RAFT_CONSUMER_GROUPS.name()]);
    let auth = auth_fixture("t1", group_perms(true));
    let first = publish_records(&shard, &auth, 3).await;
    let leader_claims = felix_wire::FEATURE_LEADER_CLAIMS;
    let describe = || shard.answer(&auth, group!(GroupDescribe {}));

    assert_eq!(
        offsets(&shard.answer_offering(&auth, leader_claims, poll(1)).await),
        [first]
    );
    assert_eq!(claims_of(describe().await), felix_wire::GroupClaims::Leader);

    assert_eq!(offsets(&shard.answer(&auth, poll(1)).await), [first + 1]);
    assert_eq!(claims_of(describe().await), felix_wire::GroupClaims::Leader);
    ok(&shard
        .answer(
            &auth,
            group!(GroupSeek {
                start: StartPosition::Offset(first),
                if_new: false
            }),
        )
        .await);
    assert_eq!(
        claims_of(describe().await),
        felix_wire::GroupClaims::Leader,
        "a seek by a client without the bit changed the setting"
    );
    shard.stop().await;
    Ok(())
}

/// **A Raft member that does not lead refuses every group operation, and the
/// cursor does not move.** Another broker may lead the shard, so a poll,
/// settle, describe or listing answered here would act on a group a new
/// leader owns. A Raft shard needs no broker lease; the group's leadership is
/// the check. Once the member leads, the same operations are served.
#[tokio::test]
async fn a_raft_member_that_does_not_lead_refuses_group_operations() -> Result<()> {
    let shard = RaftShard::open().await?;
    shard.gate.observe([RAFT_CONSUMER_GROUPS.name()]);
    let auth = auth_fixture("t1", group_perms(true));
    let refused = |message: Message| match message {
        Message::Error {
            code,
            retry,
            detail,
            ..
        } => {
            assert_eq!(code, Some(felix_wire::ErrorCode::ShardUnavailable));
            assert_eq!(
                detail.and_then(|detail| detail.reason).as_deref(),
                Some(felix_wire::shard_unavailable_reason::NOT_READY)
            );
            assert_eq!(retry, Some(felix_wire::RetryClass::Retry), "{code:?}");
        }
        other => panic!("served without a leader: {other:?}"),
    };

    refused(shard.answer(&auth, poll(1)).await);
    refused(
        shard
            .answer(
                &auth,
                group!(GroupAck {
                    offset: 0,
                    attempts: 0
                }),
            )
            .await,
    );
    refused(
        shard
            .answer(
                &auth,
                group!(GroupNack {
                    offset: 0,
                    delay_ms: 0,
                    attempts: 0
                }),
            )
            .await,
    );
    refused(
        shard
            .answer(&auth, group!(GroupDeadLetter { offset: 0 }))
            .await,
    );
    refused(shard.answer(&auth, group!(GroupDescribe {})).await);
    refused(shard.answer(&auth, group!(GroupDeadLetters {})).await);

    shard.form().await;
    let first = publish_records(&shard, &auth, 1).await;
    assert_eq!(offsets(&shard.answer(&auth, poll(1)).await), [first]);
    ok(&shard
        .answer(
            &auth,
            group!(GroupAck {
                offset: first,
                attempts: 0
            }),
        )
        .await);
    match shard.answer(&auth, group!(GroupDescribe {})).await {
        Message::GroupInfo { dead_letters, .. } => assert_eq!(dead_letters, 0),
        other => panic!("not described: {other:?}"),
    }
    shard.stop().await;
    Ok(())
}

/// **A late nack cannot take a redelivery from whoever now holds it.** The
/// first delivery's claim lapses and the record goes out again; a nack naming
/// the first delivery is `stale_claim`, and the second claim stands.
#[tokio::test]
async fn a_nack_naming_a_lapsed_delivery_is_refused_on_raft() -> Result<()> {
    let auth = auth_fixture("t1", group_perms(false));
    let shard = RaftShard::start().await?;
    let tail = match shard.answer(&auth, publish_if(1, b"far", 1_000_000)).await {
        Message::PublishRefused {
            reason: felix_wire::PublishRefusalReason::OffsetMismatch { tail },
            ..
        } => tail,
        other => panic!("not refused with the tail: {other:?}"),
    };
    ok(&shard.answer(&auth, publish_if(1, b"job", tail)).await);
    let claim = async |visibility_ms: u64| {
        let request = group!(GroupPoll {
            max_records: 1,
            wait_ms: 0,
            consumer: None,
            reclaim: false,
            visibility_ms: visibility_ms,
        });
        match shard.answer(&auth, request).await {
            Message::GroupRecords { records, .. } => records
                .first()
                .map(|record| (record.offset, record.attempts)),
            other => panic!("not records: {other:?}"),
        }
    };
    let nack = async |offset: u64, attempts: u32, delay_ms: u64| {
        let request = group!(GroupNack {
            offset: offset,
            delay_ms: delay_ms,
            attempts: attempts,
        });
        shard.answer(&auth, request).await
    };

    let (offset, attempts) = claim(1).await.expect("the first delivery");
    assert_eq!(attempts, 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let second = loop {
        // Held long enough to outlast the test.
        if let Some(again) = claim(600_000).await {
            break again;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the claim did not lapse"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(second, (offset, 2));

    for delay_ms in [600_000, 0] {
        let answer = nack(offset, 1, delay_ms).await;
        assert!(
            matches!(
                answer,
                Message::Error {
                    code: Some(felix_wire::ErrorCode::StaleClaim),
                    ..
                }
            ),
            "{answer:?}"
        );
    }
    assert_eq!(claim(600_000).await, None, "the second claim was let go");
    ok(&nack(offset, 2, 0).await);
    assert_eq!(claim(600_000).await, Some((offset, 3)));
    shard.stop().await;
    Ok(())
}

/// **A late ack cannot settle a redelivery held by another consumer (#2207).**
/// The first delivery's claim lapses and the record goes out again; an ack
/// naming the first delivery is refused with `stale_claim`, the second claim
/// stands, and an ack naming the second delivery finishes the record.
#[tokio::test]
async fn an_ack_naming_a_lapsed_delivery_is_refused_on_raft() -> Result<()> {
    let auth = auth_fixture("t1", group_perms(false));
    let shard = RaftShard::start().await?;
    let tail = match shard.answer(&auth, publish_if(1, b"far", 1_000_000)).await {
        Message::PublishRefused {
            reason: felix_wire::PublishRefusalReason::OffsetMismatch { tail },
            ..
        } => tail,
        other => panic!("not refused with the tail: {other:?}"),
    };
    ok(&shard.answer(&auth, publish_if(1, b"job", tail)).await);
    let claim = async |visibility_ms: u64| {
        let request = group!(GroupPoll {
            max_records: 1,
            wait_ms: 0,
            consumer: None,
            reclaim: false,
            visibility_ms: visibility_ms,
        });
        match shard.answer(&auth, request).await {
            Message::GroupRecords { records, .. } => records
                .first()
                .map(|record| (record.offset, record.attempts)),
            other => panic!("not records: {other:?}"),
        }
    };
    let ack = async |offset: u64, attempts: u32| {
        let request = group!(GroupAck {
            offset: offset,
            attempts: attempts,
        });
        shard.answer(&auth, request).await
    };

    let (offset, attempts) = claim(1).await.expect("the first delivery");
    assert_eq!(attempts, 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let second = loop {
        if let Some(again) = claim(600_000).await {
            break again;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the claim did not lapse"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(second, (offset, 2));

    let stale = ack(offset, 1).await;
    assert!(
        matches!(
            stale,
            Message::Error {
                code: Some(felix_wire::ErrorCode::StaleClaim),
                retry: Some(felix_wire::RetryClass::Fatal),
                ..
            }
        ),
        "{stale:?}"
    );
    // Second delivery's claim is untouched and still settles the record.
    assert_eq!(claim(600_000).await, None, "the second claim was disturbed");
    ok(&ack(offset, 2).await);
    match shard.answer(&auth, group!(GroupDescribe {})).await {
        Message::GroupInfo { committed, .. } => assert_eq!(committed, Some(offset + 1)),
        other => panic!("not described: {other:?}"),
    }
    shard.stop().await;
    Ok(())
}

impl RaftShard {
    async fn serve_quic(
        &self,
        auth: &AuthFixture,
    ) -> Result<(
        std::net::SocketAddr,
        rustls::pki_types::CertificateDer<'static>,
        tokio::task::JoinHandle<()>,
    )> {
        let (server_config, cert) = build_server_config()?;
        let server = Arc::new(QuicServer::bind(
            "127.0.0.1:0".parse()?,
            server_config,
            TransportConfig::default(),
        )?);
        let addr = server.local_addr()?;
        let broker = Arc::clone(&self.broker);
        let config = self.config.clone();
        let auth = Arc::clone(&auth.auth);
        let cluster = self.cluster.clone();
        let task = tokio::spawn(async move {
            while let Ok(connection) = server.accept().await {
                let broker = Arc::clone(&broker);
                let config = config.clone();
                let auth = Arc::clone(&auth);
                let cluster = cluster.clone();
                tokio::spawn(async move {
                    while let Ok((send, recv)) = connection.accept_bi().await {
                        let broker = Arc::clone(&broker);
                        let config = config.clone();
                        let auth = Arc::clone(&auth);
                        let cluster = cluster.clone();
                        let connection = connection.clone();
                        tokio::spawn(async move {
                            let publish_ctx =
                                crate::serving::quic::handlers::publish::build_publish_context(
                                    Arc::clone(&broker),
                                    &config,
                                    cluster,
                                );
                            let _ = handle_stream(
                                broker,
                                connection,
                                config,
                                auth,
                                publish_ctx,
                                send,
                                recv,
                            )
                            .await;
                        });
                    }
                });
            }
        });
        Ok((addr, cert, task))
    }

    async fn publish_one(&self, auth: &AuthFixture, payload: &[u8]) {
        let tail = match self.answer(auth, publish_if(1, b"probe", 1_000_000)).await {
            Message::PublishRefused {
                reason: felix_wire::PublishRefusalReason::OffsetMismatch { tail },
                ..
            } => tail,
            other => panic!("not refused with the tail: {other:?}"),
        };
        ok(&self.answer(auth, publish_if(1, payload, tail)).await);
    }

    async fn create_group_latest(&self, auth: &AuthFixture, name: &str) {
        ok(&self
            .answer(
                auth,
                frame(Message::GroupSeek {
                    tenant_id: "t1".to_string(),
                    namespace: "ns".to_string(),
                    stream: "orders".to_string(),
                    shard: 0,
                    group: name.to_string(),
                    start: StartPosition::Latest,
                    if_new: false,
                    request_id: 1,
                }),
            )
            .await);
    }
}

/// **Cancelled Rust client group_polls end at the broker without burning delivery attempts (#4140).**
#[tokio::test]
async fn cancelled_client_group_polls_end_at_the_broker_without_burning_attempts() -> Result<()> {
    let auth = auth_fixture("t1", group_perms(true));
    let shard = RaftShard::start().await?;
    let (addr, cert, server_task) = shard.serve_quic(&auth).await?;
    shard.create_group_latest(&auth, "workers").await;

    let client = felix_client::Connection::connect_with_transport(
        addr,
        "localhost",
        build_client_config(cert, &auth)?,
        TransportConfig::default(),
    )
    .await?;
    let options = felix_client::GroupPollOptions {
        member: None,
        wait: Duration::from_secs(10),
        visibility: Some(Duration::from_millis(200)),
    };
    for _ in 0..8 {
        let res = tokio::time::timeout(
            Duration::from_millis(40),
            client.group_poll_with("t1", "ns", "orders", 0, "workers", 1, &options),
        )
        .await;
        assert!(res.is_err(), "empty poll returned before timeout");
    }

    shard.publish_one(&auth, b"job-after-cancel").await;
    tokio::time::sleep(Duration::from_millis(350)).await;

    let records = client
        .group_poll_with(
            "t1",
            "ns",
            "orders",
            0,
            "workers",
            1,
            &felix_client::GroupPollOptions {
                member: None,
                wait: Duration::from_millis(500),
                visibility: Some(Duration::from_secs(5)),
            },
        )
        .await?;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].payload.as_ref(), b"job-after-cancel");
    assert_eq!(records[0].attempts, 1);
    assert!(
        client
            .group_dead_letters("t1", "ns", "orders", 0, "workers")
            .await?
            .is_empty()
    );

    server_task.abort();
    shard.stop().await;
    Ok(())
}

async fn read_msg(
    recv: &mut quinn::RecvStream,
    max_frame_bytes: usize,
    scratch: &mut crate::serving::quic::FrameScratch,
) -> Result<Option<Message>> {
    let Some(frame) =
        crate::serving::quic::read_frame_limited_into(recv, max_frame_bytes, scratch).await?
    else {
        return Ok(None);
    };
    Ok(Some(Message::decode(frame)?))
}

/// **A waiting group_poll ends on RESET_STREAM or STOP_SENDING, and keeps waiting after a clean finish (#4140).**
#[tokio::test]
async fn a_group_poll_ends_on_stream_reset_or_stop_sending_and_waits_after_clean_finish()
-> Result<()> {
    let auth = auth_fixture("t1", group_perms(true));
    let shard = RaftShard::start().await?;
    let (addr, cert, server_task) = shard.serve_quic(&auth).await?;
    let client = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        build_quinn_client_config(cert)?,
        TransportConfig::default(),
    )?;
    let connection = client.connect(addr, "localhost").await?;
    let max_frame_bytes = shard.config.max_frame_bytes;

    for (name, stop_send) in [("reset-only", true), ("stop-sending-only", false)] {
        shard.create_group_latest(&auth, name).await;
        let (mut send, mut recv) = connection.open_bi().await?;
        let mut scratch = crate::serving::quic::FrameScratch::new();
        crate::serving::quic::write_message(&mut send, auth_message(&auth)).await?;
        let ok_msg = read_msg(&mut recv, max_frame_bytes, &mut scratch).await?;
        assert!(matches!(ok_msg, Some(Message::AuthOk { .. })), "{ok_msg:?}");
        crate::serving::quic::write_message(
            &mut send,
            Message::GroupPoll {
                tenant_id: "t1".to_string(),
                namespace: "ns".to_string(),
                stream: "orders".to_string(),
                shard: 0,
                group: name.to_string(),
                max_records: 1,
                wait_ms: 10_000,
                request_id: 7,
                consumer: None,
                reclaim: false,
                visibility_ms: 200,
            },
        )
        .await?;
        tokio::time::sleep(Duration::from_millis(60)).await;
        if stop_send {
            send.reset(0u32.into())?;
        } else {
            recv.stop(0u32.into())?;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;

        shard.publish_one(&auth, name.as_bytes()).await;
        tokio::time::sleep(Duration::from_millis(350)).await;

        let poll_reply = shard
            .answer(
                &auth,
                frame(Message::GroupPoll {
                    tenant_id: "t1".to_string(),
                    namespace: "ns".to_string(),
                    stream: "orders".to_string(),
                    shard: 0,
                    group: name.to_string(),
                    max_records: 1,
                    wait_ms: 0,
                    request_id: 8,
                    consumer: None,
                    reclaim: false,
                    visibility_ms: 5_000,
                }),
            )
            .await;
        match poll_reply {
            Message::GroupRecords { records, .. } => {
                assert_eq!(records.len(), 1, "{name}");
                assert_eq!(records[0].payload.as_ref(), name.as_bytes(), "{name}");
                assert_eq!(records[0].attempts, 1, "{name}");
            }
            other => panic!("{name}: unexpected reply {other:?}"),
        }
        drop((send, recv));
    }

    // Subcase 3: clean send.finish() leaves the broker waiting for the reply.
    let name = "clean-finish";
    shard.create_group_latest(&auth, name).await;
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut scratch = crate::serving::quic::FrameScratch::new();
    crate::serving::quic::write_message(&mut send, auth_message(&auth)).await?;
    let ok_msg = read_msg(&mut recv, max_frame_bytes, &mut scratch).await?;
    assert!(matches!(ok_msg, Some(Message::AuthOk { .. })), "{ok_msg:?}");
    crate::serving::quic::write_message(
        &mut send,
        Message::GroupPoll {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: "orders".to_string(),
            shard: 0,
            group: name.to_string(),
            max_records: 1,
            wait_ms: 10_000,
            request_id: 9,
            consumer: None,
            reclaim: false,
            visibility_ms: 5_000,
        },
    )
    .await?;
    send.finish()?;
    tokio::time::sleep(Duration::from_millis(80)).await;
    shard.publish_one(&auth, b"after-finish").await;
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        read_msg(&mut recv, max_frame_bytes, &mut scratch),
    )
    .await??;
    match reply {
        Some(Message::GroupRecords { records, .. }) => {
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].payload.as_ref(), b"after-finish");
            assert_eq!(records[0].attempts, 1);
        }
        other => panic!("clean-finish: unexpected reply {other:?}"),
    }

    server_task.abort();
    shard.stop().await;
    Ok(())
}
