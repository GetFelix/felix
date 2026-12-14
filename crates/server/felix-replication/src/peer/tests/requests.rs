//! Requests over a pooled connection: reuse, interleaving, timeouts and shedding.

use super::*;

/// Repeated requests to one peer must not redial it. One connection, and the
/// handshake happens once.
#[tokio::test]
async fn repeated_requests_reuse_one_connection() {
    let handler = Arc::new(CountingHandler::default());
    let listener = Listener::start(PEER, handler.clone()).await;
    let pool = pool(config());

    for _ in 0..20 {
        let response = pool
            .request(PEER, listener.addr, forward())
            .await
            .expect("request");
        assert!(matches!(response, InternalMessage::ForwardPublishOk(_)));
    }

    assert_eq!(pool.connection_count().await, 1, "one peer, one connection");
    assert_eq!(
        handler.seen.load(Ordering::SeqCst),
        20,
        "the handshake must not be re-run per request",
    );

    pool.shutdown().await;
    listener.stop().await;
}

/// Responses are matched by correlation id, so concurrent requests on shared
/// streams must not cross.
#[tokio::test]
async fn concurrent_requests_do_not_cross_responses() {
    /// Echoes the shard's `generation` back as `first_offset`, so a crossed
    /// response is detectable rather than merely plausible.
    struct EchoHandler;

    #[async_trait::async_trait]
    impl PeerRequestHandler for EchoHandler {
        async fn handle(&self, request: InternalMessage) -> InternalMessage {
            let generation = match &request {
                InternalMessage::ForwardPublish(publish) => publish.shard.generation,
                _ => 0,
            };
            // A staggered delay guarantees responses are produced out of the
            // order the requests arrived in.
            tokio::time::sleep(Duration::from_millis(generation % 7)).await;
            InternalMessage::ForwardPublishOk(ForwardPublishOk {
                correlation_id: request.correlation_id(),
                first_offset: generation,
                last_offset: generation,
            })
        }
    }

    let listener = Listener::start(PEER, Arc::new(EchoHandler)).await;
    let pool = pool(config());

    let mut tasks = Vec::new();
    for generation in 0..64u64 {
        let pool = Arc::clone(&pool);
        let addr = listener.addr;
        tasks.push(tokio::spawn(async move {
            let mut message = shard();
            message.generation = generation;
            let request = InternalMessage::ForwardPublish(ForwardPublish {
                correlation_id: 0,
                shard: message,
                ack: AckMode::None,
                payloads: vec![],
                credential: String::new(),
                headers: None,
                producer: None,
            });
            let response = pool.request(PEER, addr, request).await.expect("request");
            match response {
                InternalMessage::ForwardPublishOk(ok) => (generation, ok.first_offset),
                other => panic!("unexpected {other:?}"),
            }
        }));
    }

    for task in tasks {
        let (sent, echoed) = task.await.expect("join");
        assert_eq!(sent, echoed, "response landed on the wrong request");
    }

    pool.shutdown().await;
    listener.stop().await;
}

/// An unhealthy peer must not be able to consume this broker. At the in-flight
/// limit, requests are shed rather than queued.
#[tokio::test]
async fn a_peer_at_its_inflight_limit_sheds_rather_than_queues() {
    let listener = Listener::start(
        PEER,
        Arc::new(CountingHandler {
            seen: AtomicUsize::new(0),
            delay: Duration::from_secs(30),
        }),
    )
    .await;
    let pool = pool(PeerTransportConfig {
        max_inflight_per_peer: 4,
        request_timeout: Duration::from_secs(10),
        ..config()
    });

    let mut inflight = Vec::new();
    for _ in 0..4 {
        let pool = Arc::clone(&pool);
        let addr = listener.addr;
        inflight.push(tokio::spawn(async move {
            pool.request(PEER, addr, forward()).await
        }));
    }
    // Let the four occupy their permits before the fifth arrives.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let shed = tokio::time::timeout(
        Duration::from_millis(500),
        pool.request(PEER, listener.addr, forward()),
    )
    .await
    .expect("the request over the limit blocked instead of shedding")
    .expect_err("it must be refused");

    assert!(
        matches!(shed, PeerError::Unavailable { .. }),
        "shedding is not the same as failing: {shed:?}",
    );
    assert!(
        shed.is_retryable(),
        "nothing was sent, so this is safe to retry elsewhere",
    );

    pool.shutdown().await;
    for task in inflight {
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }
    listener.stop().await;
}

/// A peer that accepts a request and never answers must not hold a waiter open
/// past the request timeout.
#[tokio::test]
async fn a_silent_peer_times_out() {
    let listener = Listener::start(
        PEER,
        Arc::new(CountingHandler {
            seen: AtomicUsize::new(0),
            delay: Duration::from_secs(30),
        }),
    )
    .await;
    let pool = pool(PeerTransportConfig {
        request_timeout: Duration::from_millis(200),
        forward_timeout: Duration::from_millis(200),
        ..config()
    });

    let err = pool
        .request(PEER, listener.addr, forward())
        .await
        .expect_err("a silent peer must time out");
    assert!(matches!(err, PeerError::Timeout { .. }), "{err:?}");
    assert!(
        !err.is_retryable(),
        "the peer may have applied the write, so a retry is a duplicate",
    );

    pool.shutdown().await;
    listener.stop().await;
}

/// Raft calls have a budget of their own: groups waiting on a slow peer
/// cannot take the permits its pings need.
#[tokio::test]
async fn raft_calls_do_not_take_the_budget_pings_need() {
    struct Slow;
    #[async_trait::async_trait]
    impl crate::peer::RaftHandler for Slow {
        async fn answer(
            &self,
            _from: Option<std::sync::Arc<str>>,
            body: bytes::Bytes,
        ) -> bytes::Bytes {
            tokio::time::sleep(Duration::from_secs(30)).await;
            body
        }

        fn layouts(&self) -> felix_wire::internal::RaftLayouts {
            felix_wire::internal::RaftLayouts::new(6, 6).expect("layouts")
        }
    }
    let config = PeerTransportConfig {
        max_inflight_per_peer: 2,
        request_timeout: Duration::from_secs(10),
        ..config()
    };
    let server = Listener::bind_with_retry(PEER, Arc::new(CountingHandler::default()), &config)
        .await
        .with_raft(Arc::new(Slow));
    let addr = server.local_addr().expect("addr");
    let stop = CancellationToken::new();
    tokio::spawn(server.serve(stop.clone()));
    let pool = pool(config);

    let mut inflight = Vec::new();
    for _ in 0..2 {
        let pool = Arc::clone(&pool);
        inflight.push(tokio::spawn(async move {
            let call = InternalMessage::Raft(felix_wire::internal::RaftCall {
                correlation_id: 0,
                body: bytes::Bytes::from_static(b"\x01\x03"),
            });
            pool.request(PEER, addr, call).await
        }));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let ping = InternalMessage::Ping(felix_wire::internal::Ping { correlation_id: 0 });
    let answer = tokio::time::timeout(Duration::from_secs(2), pool.request(PEER, addr, ping))
        .await
        .expect("the ping waited")
        .expect("the ping was shed");
    assert!(matches!(answer, InternalMessage::Pong(_)), "{answer:?}");

    pool.shutdown().await;
    stop.cancel();
    for task in inflight {
        task.abort();
    }
}

/// A Raft body as far as the transport reads it: layout, message byte,
/// the sender's deadline in milliseconds, and one byte naming a group.
fn raft_body(message: u8, deadline_ms: u32, group: u8) -> bytes::Bytes {
    let mut body = vec![1, message];
    body.extend_from_slice(&deadline_ms.to_be_bytes());
    body.push(group);
    bytes::Bytes::from(body)
}

fn raft_call(body: bytes::Bytes) -> InternalMessage {
    InternalMessage::Raft(felix_wire::internal::RaftCall {
        correlation_id: 0,
        body,
    })
}

/// Never answers for group 0 or for an append that carries entries; echoes
/// everything else at once.
struct StuckGroup;

#[async_trait::async_trait]
impl crate::peer::RaftHandler for StuckGroup {
    async fn answer(&self, _from: Option<std::sync::Arc<str>>, body: bytes::Bytes) -> bytes::Bytes {
        if body[6] == 0 || body[1] == crate::peer::RAFT_APPEND_ENTRIES {
            std::future::pending::<()>().await;
        }
        body
    }

    fn layouts(&self) -> felix_wire::internal::RaftLayouts {
        felix_wire::internal::RaftLayouts::new(6, 6).expect("layouts")
    }
}

async fn raft_listener(config: &PeerTransportConfig) -> (SocketAddr, CancellationToken) {
    let server = Listener::bind_with_retry(PEER, Arc::new(CountingHandler::default()), config)
        .await
        .with_raft(Arc::new(StuckGroup));
    let addr = server.local_addr().expect("addr");
    let stop = CancellationToken::new();
    tokio::spawn(server.serve(stop.clone()));
    (addr, stop)
}

/// A member stuck on storage must not take the control stream. Its sender
/// gives up at its deadline, as openraft does, which the pool never sees;
/// the listener has to let go at the same deadline, or every retry keeps a
/// permit and the stream's heartbeats are all refused as overload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stuck_member_does_not_take_the_stream_from_other_groups() {
    let config = PeerTransportConfig {
        max_inflight_per_peer: 4096,
        request_timeout: Duration::from_secs(10),
        ..config()
    };
    let (addr, stop) = raft_listener(&config).await;
    let pool = pool(config);

    // More than the listener runs at once on a stream, every one cut off by
    // its sender the way the Raft router cuts off a call.
    let calls = (0..1100).map(|_| {
        let pool = Arc::clone(&pool);
        async move {
            let call = raft_call(raft_body(1, 100, 0));
            tokio::time::timeout(Duration::from_millis(100), pool.request(PEER, addr, call)).await
        }
    });
    // A call the sender cut off, or one the listener's own deadline answered
    // first as unavailable, waited on the stuck group. On a busy runner the
    // two race, so both count. Anything else, an overload refusal above all,
    // means the listener turned work away that it should have held.
    let mut waited = 0;
    let mut other = std::collections::BTreeMap::<String, usize>::new();
    for outcome in futures::future::join_all(calls).await {
        match outcome {
            Err(_) => waited += 1,
            Ok(Ok(InternalMessage::ReplicateError(error)))
                if error.code == ErrorCode::Unavailable =>
            {
                waited += 1;
            }
            Ok(other_outcome) => {
                let kind = match other_outcome {
                    Ok(InternalMessage::ReplicateError(error)) => format!("{:?}", error.code),
                    Ok(message) => format!("answer {message:?}"),
                    Err(error) => format!("error {error}"),
                };
                *other.entry(kind).or_default() += 1;
            }
        }
    }
    assert!(
        other.is_empty() && waited == 1100,
        "{waited} of 1100 calls waited on the stuck group; the rest returned: {other:?}"
    );
    // The listener's own deadlines run out just after the senders'.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let heartbeat = raft_body(1, 200, 1);
    let answer = pool
        .request(PEER, addr, raft_call(heartbeat.clone()))
        .await
        .expect("the heartbeat");
    match answer {
        InternalMessage::RaftAnswer(answer) => assert_eq!(answer.body, heartbeat),
        other => panic!("another group's heartbeat was refused: {other:?}"),
    }

    pool.shutdown().await;
    stop.cancel();
}

/// Appends stalled on a slow follower must not shed other groups'
/// heartbeats and votes: those keep leaders in place, and losing them
/// starts elections everywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_appends_do_not_take_the_budget_heartbeats_need() {
    let config = PeerTransportConfig {
        max_inflight_per_peer: 4,
        request_timeout: Duration::from_secs(10),
        ..config()
    };
    let (addr, stop) = raft_listener(&config).await;
    let pool = pool(config);

    let mut stalled = Vec::new();
    for group in 1..=4 {
        let pool = Arc::clone(&pool);
        stalled.push(tokio::spawn(async move {
            let append = raft_call(raft_body(crate::peer::RAFT_APPEND_ENTRIES, 10_000, group));
            pool.request(PEER, addr, append).await
        }));
    }
    // Let the four take the budget before the heartbeat and vote arrive.
    tokio::time::sleep(Duration::from_millis(200)).await;

    for message in [1, 3] {
        let body = raft_body(message, 200, 5);
        let answer = tokio::time::timeout(
            Duration::from_secs(2),
            pool.request(PEER, addr, raft_call(body.clone())),
        )
        .await
        .expect("it waited")
        .unwrap_or_else(|err| panic!("message {message} was shed: {err}"));
        match answer {
            InternalMessage::RaftAnswer(answer) => assert_eq!(answer.body, body),
            other => panic!("message {message} was refused: {other:?}"),
        }
    }

    pool.shutdown().await;
    stop.cancel();
    for task in stalled {
        task.abort();
    }
}

/// A slow but healthy follower fills the appends' budget whenever its
/// leaders keep a window in flight. The appends past it wait for room
/// instead of being shed, which the Raft transport would take for a lost
/// peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_past_the_budget_wait_for_a_slow_peer_instead_of_shedding() {
    struct SlowEcho;
    #[async_trait::async_trait]
    impl crate::peer::RaftHandler for SlowEcho {
        async fn answer(&self, _from: Option<Arc<str>>, body: bytes::Bytes) -> bytes::Bytes {
            tokio::time::sleep(Duration::from_millis(200)).await;
            body
        }

        fn layouts(&self) -> felix_wire::internal::RaftLayouts {
            felix_wire::internal::RaftLayouts::new(6, 6).expect("layouts")
        }
    }
    let config = PeerTransportConfig {
        max_inflight_per_peer: 1,
        request_timeout: Duration::from_secs(10),
        ..config()
    };
    let server = Listener::bind_with_retry(PEER, Arc::new(CountingHandler::default()), &config)
        .await
        .with_raft(Arc::new(SlowEcho));
    let addr = server.local_addr().expect("addr");
    let stop = CancellationToken::new();
    tokio::spawn(server.serve(stop.clone()));
    let pool = pool(config);

    // Two full windows' worth, for two groups.
    let budget = crate::peer::RAFT_APPEND_WINDOW;
    let appends = (0..2 * budget).map(|i| {
        let pool = Arc::clone(&pool);
        async move {
            let body = raft_body(crate::peer::RAFT_APPEND_ENTRIES, 10_000, (i % 2) as u8);
            pool.request(PEER, addr, raft_call(body)).await
        }
    });
    for answer in futures::future::join_all(appends).await {
        match answer {
            Ok(InternalMessage::RaftAnswer(_)) => {}
            other => panic!("an append to a healthy peer was not answered: {other:?}"),
        }
    }

    pool.shutdown().await;
    stop.cancel();
}

/// An append that finds no room before half its sender's deadline is
/// refused as busy, so the sender hears that before its own timeout, which
/// would count the peer as lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_that_waits_past_half_its_deadline_is_busy() {
    let config = PeerTransportConfig {
        max_inflight_per_peer: 1,
        request_timeout: Duration::from_secs(10),
        ..config()
    };
    let (addr, stop) = raft_listener(&config).await;
    let pool = pool(config);

    let mut stalled = Vec::new();
    for group in 1..=crate::peer::RAFT_APPEND_WINDOW {
        let pool = Arc::clone(&pool);
        stalled.push(tokio::spawn(async move {
            let append = raft_call(raft_body(
                crate::peer::RAFT_APPEND_ENTRIES,
                10_000,
                group as u8,
            ));
            pool.request(PEER, addr, append).await
        }));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = tokio::time::Instant::now();
    let append = raft_call(raft_body(crate::peer::RAFT_APPEND_ENTRIES, 400, 9));
    let busy = pool.request(PEER, addr, append).await.expect_err("no room");
    assert!(matches!(busy, PeerError::Busy { .. }), "{busy:?}");
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_millis(150) && waited < Duration::from_millis(350),
        "waited {waited:?}"
    );

    pool.shutdown().await;
    stop.cancel();
    for task in stalled {
        task.abort();
    }
}

/// Appends that carry entries reach the part of their handler that must be
/// in order in the order the stream carried them, though the first one's
/// task gets there last.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_of_one_key_take_their_turns_in_the_order_read() {
    #[derive(Default)]
    struct InTurn(parking_lot::Mutex<Vec<u8>>);
    #[async_trait::async_trait]
    impl crate::peer::RaftHandler for InTurn {
        async fn answer(&self, _from: Option<Arc<str>>, body: bytes::Bytes) -> bytes::Bytes {
            body
        }

        fn order_key(&self, body: &bytes::Bytes) -> Option<u64> {
            (body[1] == crate::peer::RAFT_APPEND_ENTRIES).then_some(u64::from(body[6]))
        }

        async fn answer_in_turn(
            &self,
            _from: Option<Arc<str>>,
            body: bytes::Bytes,
            turn: crate::peer::Turn,
        ) -> bytes::Bytes {
            // The first is slow to get to its turn.
            if body[7] == 0 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            turn.wait().await;
            self.0.lock().push(body[7]);
            body
        }

        fn layouts(&self) -> felix_wire::internal::RaftLayouts {
            felix_wire::internal::RaftLayouts::new(6, 6).expect("layouts")
        }
    }
    let config = PeerTransportConfig {
        streams_per_conn: 1,
        request_timeout: Duration::from_secs(10),
        ..config()
    };
    let handler = Arc::new(InTurn::default());
    let server = Listener::bind_with_retry(PEER, Arc::new(CountingHandler::default()), &config)
        .await
        .with_raft(Arc::clone(&handler) as Arc<dyn crate::peer::RaftHandler>);
    let addr = server.local_addr().expect("addr");
    let stop = CancellationToken::new();
    tokio::spawn(server.serve(stop.clone()));
    let pool = pool(config);

    let mut sent = Vec::new();
    for nth in 0..2u8 {
        let mut body = raft_body(crate::peer::RAFT_APPEND_ENTRIES, 10_000, 7).to_vec();
        body.push(nth);
        let pool = Arc::clone(&pool);
        sent.push(tokio::spawn(async move {
            pool.request(PEER, addr, raft_call(bytes::Bytes::from(body)))
                .await
        }));
        // In this order on the stream.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for call in sent {
        call.await.expect("joined").expect("answered");
    }
    assert_eq!(*handler.0.lock(), [0, 1]);

    pool.shutdown().await;
    stop.cancel();
}

/// Notes the runtime each Raft message and each other request is handled on.
#[derive(Default)]
struct HandledOn {
    raft: parking_lot::Mutex<Vec<tokio::runtime::Id>>,
    requests: parking_lot::Mutex<Vec<tokio::runtime::Id>>,
    /// Forwards wait while set, as on a data path that stopped answering.
    stalled: tokio::sync::watch::Sender<bool>,
}

#[async_trait::async_trait]
impl crate::peer::RaftHandler for HandledOn {
    async fn answer(&self, _from: Option<Arc<str>>, body: bytes::Bytes) -> bytes::Bytes {
        self.raft
            .lock()
            .push(tokio::runtime::Handle::current().id());
        body
    }

    fn layouts(&self) -> felix_wire::internal::RaftLayouts {
        felix_wire::internal::RaftLayouts::new(6, 6).expect("layouts")
    }
}

#[async_trait::async_trait]
impl PeerRequestHandler for HandledOn {
    async fn handle(&self, request: InternalMessage) -> InternalMessage {
        self.requests
            .lock()
            .push(tokio::runtime::Handle::current().id());
        let _ = self.stalled.subscribe().wait_for(|stalled| !stalled).await;
        InternalMessage::ForwardPublishOk(ForwardPublishOk {
            correlation_id: request.correlation_id(),
            first_offset: 10,
            last_offset: 10,
        })
    }
}

/// A listener with a control listener on its own runtime, and a pool with
/// a control endpoint on that runtime too.
struct ControlPair {
    handled: Arc<HandledOn>,
    pool: Arc<PeerPool>,
    addr: std::net::SocketAddr,
    stop: CancellationToken,
    control: tokio::runtime::Runtime,
}

impl ControlPair {
    fn start(progress_within: Duration) -> Self {
        Self::start_on(progress_within, None, config().idle_timeout)
    }

    /// [`Self::start`], with the data path's request timeout set to
    /// `request_timeout`.
    fn start_with_request_timeout(progress_within: Duration, request_timeout: Duration) -> Self {
        Self::start_full(
            progress_within,
            None,
            config().idle_timeout,
            request_timeout,
        )
    }

    /// [`Self::start`], with the pool built on `broker`, the runtime whose
    /// liveness it checks.
    fn start_on(
        progress_within: Duration,
        broker: Option<&tokio::runtime::Runtime>,
        idle_timeout: Duration,
    ) -> Self {
        Self::start_full(
            progress_within,
            broker,
            idle_timeout,
            Duration::from_secs(5),
        )
    }

    fn start_full(
        progress_within: Duration,
        broker: Option<&tokio::runtime::Runtime>,
        idle_timeout: Duration,
        request_timeout: Duration,
    ) -> Self {
        let control = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("control runtime");
        // Long enough that a request held up on purpose is still owed when a
        // test looks. Both ends share it, as brokers do: QUIC takes the lower
        // idle timeout of the two, and the server's 375 ms from `config()`
        // closed the first connection while a test held the broker runtime.
        let transport = PeerTransportConfig {
            request_timeout,
            idle_timeout,
            forward_timeout: Duration::from_secs(5),
            ..config()
        };
        let handled = Arc::new(HandledOn::default());
        let server = PeerServer::bind(
            PEER.to_string(),
            &transport,
            Arc::clone(&handled) as Arc<dyn PeerRequestHandler>,
        )
        .expect("bind")
        .with_raft(Arc::clone(&handled) as Arc<dyn crate::peer::RaftHandler>)
        .with_control_listener(control.handle().clone())
        .expect("control listener");
        let addr = server.local_addr().expect("addr");
        let control_addr = server.control_addr().expect("control").expect("addr");
        assert_ne!(control_addr.port(), addr.port());
        let stop = CancellationToken::new();
        tokio::spawn(server.serve(stop.clone()));
        let _on = broker.map(tokio::runtime::Runtime::enter);
        let pool = PeerPool::new_with_control(
            "broker-a".to_string(),
            transport,
            CancellationToken::new(),
            None,
            Some(crate::peer::ControlEndpoint {
                runtime: control.handle().clone(),
                progress_within,
            }),
        )
        .expect("pool");
        Self {
            handled,
            pool,
            addr,
            stop,
            control,
        }
    }

    /// Send a heartbeat with `request_control` to `at`.
    async fn beat(&self, at: std::net::SocketAddr) {
        let answer = self
            .pool
            .request_control(PEER, at, raft_call(raft_body(1, 1_000, 1)))
            .await
            .expect("beat");
        assert!(
            matches!(answer, InternalMessage::RaftAnswer(_)),
            "{answer:?}"
        );
    }

    /// Send heartbeats until the control connection is up: the first dials
    /// the first connection, whose handshake names the control port.
    async fn bring_up_control(&self) {
        let up = tokio::time::Instant::now() + Duration::from_secs(5);
        while !self.pool.control_connected(PEER) {
            assert!(tokio::time::Instant::now() < up, "no control connection");
            self.beat(self.addr).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn forward(&self) {
        let answer = self
            .pool
            .request(PEER, self.addr, forward())
            .await
            .expect("forward");
        assert!(
            matches!(answer, InternalMessage::ForwardPublishOk(_)),
            "{answer:?}"
        );
    }

    /// Where each Raft message was answered since the last call, as
    /// `true` for the control runtime.
    fn raft_taken(&self) -> Vec<bool> {
        let there = self.control.handle().id();
        std::mem::take(&mut *self.handled.raft.lock())
            .into_iter()
            .map(|id| id == there)
            .collect()
    }

    async fn stop(self) {
        self.pool.shutdown().await;
        self.stop.cancel();
        self.control.shutdown_background();
    }
}

/// **With a control runtime on both ends, heartbeats and votes sent with
/// `request_control` go over a second connection to the peer's control
/// listener and are answered on its runtime, once that connection is up
/// and the first has answered something recently; appends with entries,
/// forwards and anything sent with `request` keep to the first connection
/// and the runtime that bound the listener.** A broker runtime kept busy
/// by stream groups held a lease cache's heartbeats up (#3808). Until the
/// control connection is up, heartbeats go over the first, so none waits
/// out a dial.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raft_control_messages_take_their_own_connection_once_it_is_up() {
    let pair = ControlPair::start(Duration::from_secs(30));
    pair.bring_up_control().await;
    assert!(pair.raft_taken().iter().all(|there| !there));
    pair.forward().await;

    let beat = || raft_call(raft_body(1, 1_000, 1));
    let append = || raft_call(raft_body(crate::peer::RAFT_APPEND_ENTRIES, 1_000, 1));
    for (control, message) in [
        (true, beat()),
        (true, append()),
        (true, beat()),
        (false, beat()),
    ] {
        let answer = match control {
            true => pair.pool.request_control(PEER, pair.addr, message).await,
            false => pair.pool.request(PEER, pair.addr, message).await,
        }
        .expect("raft");
        assert!(
            matches!(answer, InternalMessage::RaftAnswer(_)),
            "{answer:?}"
        );
    }
    pair.forward().await;

    assert_eq!(pair.raft_taken(), vec![true, false, true, false]);
    let here = tokio::runtime::Handle::current().id();
    assert_eq!(*pair.handled.requests.lock(), vec![here, here]);
    pair.stop().await;
}

/// **While a request on the data path to a peer goes unanswered past the
/// request timeout, control messages to it go over the first connection, and they
/// return to the control connection once it is answered.** A data path cut
/// while the control connection still works (a firewall that drops only
/// the first port) stopped heartbeats along with appends on base, so the
/// followers elected. Heartbeats that kept going over the control
/// connection would hold that leader in place (#3808).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_messages_follow_a_data_request_left_unanswered() {
    let within = Duration::from_millis(300);
    let owed = Duration::from_millis(600);
    let pair = ControlPair::start_with_request_timeout(within, owed);
    pair.bring_up_control().await;
    pair.raft_taken();
    pair.forward().await;
    pair.beat(pair.addr).await;
    assert_eq!(pair.raft_taken(), vec![true], "answered: over control");

    pair.handled.stalled.send_replace(true);
    let pool = Arc::clone(&pair.pool);
    let addr = pair.addr;
    let stuck = tokio::spawn(async move { pool.request(PEER, addr, forward()).await });
    tokio::time::sleep(owed + within).await;
    pair.beat(pair.addr).await;
    pair.beat(pair.addr).await;
    assert!(pair.pool.control_connected(PEER));
    assert_eq!(
        pair.raft_taken(),
        vec![false, false],
        "control messages went around a data path that stopped answering"
    );

    pair.handled.stalled.send_replace(false);
    let answered = stuck.await.expect("task").expect("forward");
    assert!(
        matches!(answered, InternalMessage::ForwardPublishOk(_)),
        "{answered:?}"
    );
    pair.beat(pair.addr).await;
    assert_eq!(
        pair.raft_taken(),
        vec![true],
        "answered again: back on control"
    );
    pair.stop().await;
}

/// **A data request owed for longer than the peer deadline but shorter than
/// the request timeout keeps control messages on the control connection.**
/// Lag at both ends and long requests (a forward waiting on the owner's
/// quorum, a snapshot piece) look like this under the load in #3808, and
/// sending heartbeats back to the busy broker runtime then undid the fix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_messages_stay_on_control_for_a_slow_but_young_data_request() {
    let within = Duration::from_millis(200);
    let pair = ControlPair::start_with_request_timeout(within, Duration::from_secs(5));
    pair.bring_up_control().await;
    pair.raft_taken();
    pair.forward().await;

    pair.handled.stalled.send_replace(true);
    let pool = Arc::clone(&pair.pool);
    let addr = pair.addr;
    let slow = tokio::spawn(async move { pool.request(PEER, addr, forward()).await });
    tokio::time::sleep(within * 3).await;
    pair.beat(pair.addr).await;
    pair.beat(pair.addr).await;
    assert_eq!(
        pair.raft_taken(),
        vec![true, true],
        "a request owed past the peer deadline but not its timeout is not a stuck path"
    );

    pair.handled.stalled.send_replace(false);
    slow.await.expect("task").expect("forward");
    pair.stop().await;
}

/// **A peer this broker sends nothing else keeps its control messages on
/// the control connection.** A cache leader that leads no stream group
/// with a follower there, or a broker back from a restart that only
/// follows, sends that peer no appends. Silence is not a stall, so their
/// heartbeats must not fall back to the busy broker runtime (#3808).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_messages_to_a_peer_with_no_data_traffic_stay_on_control() {
    let within = Duration::from_millis(200);
    let pair = ControlPair::start(within);
    pair.bring_up_control().await;
    pair.raft_taken();
    tokio::time::sleep(within * 3).await;
    pair.beat(pair.addr).await;
    pair.beat(pair.addr).await;
    assert_eq!(pair.raft_taken(), vec![true, true]);
    assert!(pair.handled.requests.lock().is_empty(), "no data request");
    pair.stop().await;
}

/// **While the broker runtime does not run, control messages go over the
/// first connection, and they return to the control connection once it
/// runs again.** A leader whose broker runtime stalls sends no appends, and
/// on base its heartbeats stalled with them so the followers elected. The
/// control runtime would keep heartbeating for it (#3808).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_messages_stall_with_the_broker_runtime() {
    let within = Duration::from_millis(300);
    let broker = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("broker runtime");
    let pair = ControlPair::start_on(within, Some(&broker), config().idle_timeout);
    pair.bring_up_control().await;
    pair.raft_taken();
    pair.beat(pair.addr).await;
    assert_eq!(pair.raft_taken(), vec![true], "running: over control");

    // Its one worker blocks, so no task on it runs.
    let (blocked_tx, blocked) = tokio::sync::oneshot::channel();
    let block = within * 4;
    broker.spawn(async move {
        let _ = blocked_tx.send(());
        std::thread::sleep(block);
    });
    blocked.await.expect("blocked");
    tokio::time::sleep(within * 2).await;
    pair.beat(pair.addr).await;
    assert_eq!(
        pair.raft_taken(),
        vec![false],
        "a control message went around a stalled broker runtime"
    );

    let back = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        pair.beat(pair.addr).await;
        if pair.raft_taken() == vec![true] {
            break;
        }
        assert!(tokio::time::Instant::now() < back, "never back on control");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    pair.stop().await;
    broker.shutdown_background();
}

/// **A first connection that carries nothing while control messages go
/// around it is not closed as idle.** The control path needs it up, and
/// once closed, the next control message would wait on a redial through
/// the broker runtime, the delay the control path exists to avoid (#3808).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_connection_held_for_control_messages_is_not_reaped() {
    let idle = Duration::from_millis(300);
    let pair = ControlPair::start_on(Duration::from_secs(30), None, idle);
    pair.bring_up_control().await;
    pair.raft_taken();
    let until = tokio::time::Instant::now() + idle * 3;
    while tokio::time::Instant::now() < until {
        pair.beat(pair.addr).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    pair.pool.reap().await;
    assert!(pair.raft_taken().iter().all(|there| *there));
    assert_eq!(
        pair.pool.connection_count().await,
        1,
        "first connection reaped"
    );
    pair.beat(pair.addr).await;
    assert_eq!(pair.raft_taken(), vec![true]);
    pair.stop().await;
}

/// **A caller that reached the peer through a port mapping never dials its
/// control listener.** The handshake names the port the first listener
/// bound; one that differs from the dialled port means something in
/// between, and the control port would go around it (#3808).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_reached_through_a_mapped_port_gets_no_control_dial() {
    let pair = ControlPair::start(Duration::from_secs(30));
    let (mapped, relay) = udp_relay(pair.addr).await;
    assert_ne!(mapped.port(), pair.addr.port());

    pair.beat(mapped).await;
    pair.forward().await;
    let until = tokio::time::Instant::now() + Duration::from_secs(1);
    while tokio::time::Instant::now() < until {
        pair.beat(mapped).await;
        assert!(
            !pair.pool.control_connected(PEER),
            "dialled the control port around a mapped one"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(pair.raft_taken().iter().all(|there| !there));
    relay.abort();
    pair.stop().await;
}

/// Relay UDP from one client to `upstream` on another port, as a port
/// mapping would.
async fn udp_relay(
    upstream: std::net::SocketAddr,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    // Big buffers: QUIC on loopback sends datagrams past macOS's 9 KiB
    // default.
    let socket = || {
        let socket = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::DGRAM,
            Some(socket2::Protocol::UDP),
        )
        .expect("socket");
        socket.set_send_buffer_size(1 << 20).expect("send buffer");
        socket.set_recv_buffer_size(1 << 20).expect("recv buffer");
        socket.set_nonblocking(true).expect("nonblocking");
        let any: std::net::SocketAddr = "127.0.0.1:0".parse().expect("addr");
        socket.bind(&any.into()).expect("bind");
        tokio::net::UdpSocket::from_std(socket.into()).expect("tokio socket")
    };
    let (front, back) = (socket(), socket());
    back.connect(upstream).await.expect("connect");
    let addr = front.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let mut client = None;
        let (mut up, mut down) = (vec![0u8; 65_536], vec![0u8; 65_536]);
        loop {
            tokio::select! {
                Ok((len, from)) = front.recv_from(&mut up) => {
                    client = Some(from);
                    let _ = back.send(&up[..len]).await;
                }
                Ok(len) = back.recv(&mut down) => {
                    if let Some(to) = client {
                        let _ = front.send_to(&down[..len], to).await;
                    }
                }
                else => break,
            }
        }
    });
    (addr, task)
}
