//! A pooled connection's life: reconnects, backoff, keepalive and shutdown.

use super::*;

/// A peer that restarts at the same address must be usable again, without the
/// pool needing to be told.
#[tokio::test]
async fn a_restarted_peer_is_reconnected_to() {
    // A fixed port, because the restarted listener has to come back at the
    // address the pool already holds a dead connection to.
    let first = Listener::start_on(
        PEER,
        Arc::new(CountingHandler::default()),
        PeerTransportConfig {
            bind: "127.0.0.1:0".parse().expect("addr"),
            ..config()
        },
    )
    .await;
    let addr = first.addr;
    let pool = pool(config());

    pool.request(PEER, addr, forward()).await.expect("first");
    first.stop().await;

    // The pool cannot know the peer is gone until it tries, so the request that
    // spans the restart is allowed to fail. What must not happen is failing
    // forever.
    let second = Listener::start_on(
        PEER,
        Arc::new(CountingHandler::default()),
        PeerTransportConfig {
            bind: addr,
            ..config()
        },
    )
    .await;

    let mut recovered = false;
    for _ in 0..50 {
        if pool.request(PEER, addr, forward()).await.is_ok() {
            recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        recovered,
        "the pool never reconnected to the restarted peer"
    );

    pool.shutdown().await;
    second.stop().await;
}

/// A connection first dialled from a Raft group thread must not be driven
/// there. quinn spawns a connection's driver from the task that dials it, so
/// the group thread would carry this peer's I/O for every group (#2936). The
/// dialling thread stays blocked after its request, like a busy group thread;
/// requests from the broker runtime must still be answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_dialled_from_a_group_thread_runs_on_the_broker_runtime() {
    let listener = Listener::start(PEER, Arc::new(CountingHandler::default())).await;
    let addr = listener.addr;
    let pool = pool(config());

    let (dialled_tx, dialled_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let dialler = Arc::clone(&pool);
    let group = std::thread::Builder::new()
        .name("felix-raft-group-test".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let dialled = dialler.request(PEER, addr, forward()).await.map(|_| ());
                let _ = dialled_tx.send(dialled);
            });
            // The runtime stays alive but is never polled again.
            let _ = release_rx.recv();
        })
        .expect("spawn group thread");
    dialled_rx
        .await
        .expect("dialler answered")
        .expect("first request");

    for _ in 0..5 {
        pool.request(PEER, addr, forward())
            .await
            .expect("answered while the dialling thread is blocked");
    }

    release_tx.send(()).expect("release");
    group.join().expect("group thread");
    pool.shutdown().await;
    listener.stop().await;
}

/// A request that finds a live connection takes no lock a dial holds, and no
/// lock it could be handed while its thread is busy. A group thread that is
/// kept busy part way through a request does not hold up the other groups'
/// requests to the same peer, a cache group's behind a stream group's (#3503).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_from_a_busy_group_thread_does_not_hold_up_the_peer() {
    let listener = Listener::start(PEER, Arc::new(CountingHandler::default())).await;
    let addr = listener.addr;
    let pool = pool(config());
    pool.request(PEER, addr, forward()).await.expect("first");

    let dialling = pool.hold_dialing(PEER).await;
    let (polled_tx, polled_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let sender = Arc::clone(&pool);
    let group = std::thread::Builder::new()
        .name("felix-raft-group-test".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let mut request = Box::pin(sender.request(PEER, addr, forward()));
                let _ = futures::poll!(&mut request);
                let _ = polled_tx.send(());
                // Busy: the request is not polled again until released.
                let _ = release_rx.recv();
                let _ = request.await;
            });
        })
        .expect("spawn group thread");
    polled_rx.await.expect("polled");
    drop(dialling);

    let answered =
        tokio::time::timeout(Duration::from_secs(5), pool.request(PEER, addr, forward())).await;
    assert!(
        matches!(answered, Ok(Ok(_))),
        "the request waited on the busy thread"
    );

    release_tx.send(()).expect("release");
    group.join().expect("group thread");
    pool.shutdown().await;
    listener.stop().await;
}

/// A connection that drops with requests in flight must fail them at that
/// moment. `docs/internal-protocol.md` requires no forwarded publish is left
/// pending, and waiting out the request timeout is not the same thing.
#[tokio::test]
async fn connection_loss_fails_in_flight_requests_immediately() {
    let listener = Listener::start(
        PEER,
        Arc::new(CountingHandler {
            seen: AtomicUsize::new(0),
            // Longer than the test waits, so nothing answers on its own.
            delay: Duration::from_secs(30),
        }),
    )
    .await;
    let pool = pool(PeerTransportConfig {
        // Far longer than the connection will live: if the request only fails
        // when this expires, the test times out instead of passing.
        request_timeout: Duration::from_secs(30),
        ..config()
    });

    let addr = listener.addr;
    let requester = {
        let pool = Arc::clone(&pool);
        tokio::spawn(async move { pool.request(PEER, addr, forward()).await })
    };

    // Let the request reach the peer before taking the listener away. The pool
    // is deliberately *not* shut down here: cancelling it would end the request
    // for its own reason and prove nothing about the connection dropping.
    tokio::time::sleep(Duration::from_millis(100)).await;
    listener.stop().await;

    let result = tokio::time::timeout(Duration::from_secs(5), requester)
        .await
        .expect("the in-flight request was left pending")
        .expect("join");
    let err = result.expect_err("a lost connection must fail its requests");
    assert!(
        matches!(err, PeerError::Disconnected { .. }),
        "the loss must be reported as a loss, not as a timeout: {err:?}",
    );

    pool.shutdown().await;
}

/// A peer that cannot be reached at all must back off rather than dial in a
/// loop, and must say so without sending anything.
#[tokio::test]
async fn an_unreachable_peer_backs_off() {
    // Nothing is listening here: a bound-then-dropped socket leaves an address
    // that is routable and refuses.
    let dead: SocketAddr = {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").expect("bind");
        socket.local_addr().expect("addr")
    };
    // A window no CI stall outlives, so the second request below is inside it
    // however slowly this test is scheduled. The proof of "no dial" is the
    // error variant, not the clock: a refusal inside the window is
    // `Unavailable`, while an actual dial to this address fails as a connect
    // error. Asserting on elapsed time was a proxy for the same thing and
    // flaked whenever the runner stalled past the deadline.
    let pool = pool(PeerTransportConfig {
        handshake_timeout: Duration::from_millis(100),
        reconnect_base: Duration::from_secs(60),
        reconnect_max: Duration::from_secs(60),
        ..config()
    });

    let first = pool.request(PEER, dead, forward()).await;
    assert!(first.is_err(), "an unreachable peer must fail");

    // Inside the backoff window the next request must be refused without a dial,
    // which is what makes a dead peer cheap rather than a dial loop.
    let second = pool
        .request(PEER, dead, forward())
        .await
        .expect_err("still unreachable");
    assert!(
        matches!(second, PeerError::Unavailable { .. }),
        "the backoff window was not honoured; it dialled again: {second:?}"
    );
    assert!(
        second.to_string().contains("reconnecting in"),
        "the refusal should say it is backing off: {second}"
    );

    pool.shutdown().await;
}

/// Shutdown must close connections and leave nothing running. A leaked pump
/// task holds a stream handle, which keeps the connection alive after the pool
/// has forgotten it.
#[tokio::test]
async fn shutdown_closes_connections_and_refuses_new_requests() {
    let listener = Listener::start(PEER, Arc::new(CountingHandler::default())).await;
    let pool = pool(config());
    pool.request(PEER, listener.addr, forward())
        .await
        .expect("request");
    assert_eq!(pool.connection_count().await, 1);

    pool.shutdown().await;
    assert_eq!(
        pool.connection_count().await,
        0,
        "connections were not closed"
    );

    let err = pool
        .request(PEER, listener.addr, forward())
        .await
        .expect_err("a shut-down pool must not dial");
    assert!(matches!(err, PeerError::ShuttingDown), "{err:?}");

    listener.stop().await;
}

/// A request the peer already holds when the pool shuts down may still be
/// applied, so it must not come back as the "nothing was sent" shutdown.
#[tokio::test]
async fn shutdown_with_a_request_in_flight_says_it_may_have_been_sent() {
    let handler = Arc::new(CountingHandler {
        delay: Duration::from_secs(5),
        ..Default::default()
    });
    let listener = Listener::start(PEER, handler.clone()).await;
    // The token alone, not `PeerPool::shutdown`: closing the connections
    // as well would race the cancel with a dropped connection.
    let shutdown = CancellationToken::new();
    let pool = PeerPool::new(
        "broker-a".to_string(),
        PeerTransportConfig {
            forward_timeout: Duration::from_secs(10),
            ..config()
        },
        shutdown.clone(),
    )
    .expect("pool");

    let in_flight = tokio::spawn({
        let pool = Arc::clone(&pool);
        let addr = listener.addr;
        async move { pool.request(PEER, addr, forward()).await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while handler.seen.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the peer never received the request");
    shutdown.cancel();

    let err = in_flight
        .await
        .expect("join")
        .expect_err("the pool shut down before the answer");
    assert!(matches!(err, PeerError::Abandoned { .. }), "{err:?}");
    assert!(err.may_have_been_sent());

    pool.shutdown().await;
    listener.stop().await;
}

/// Backoff is jittered so that every broker noticing the same peer restart does
/// not redial it in step.
#[test]
fn reconnect_backoff_grows_and_is_jittered() {
    let config = PeerTransportConfig {
        reconnect_base: Duration::from_millis(100),
        reconnect_max: Duration::from_millis(5_000),
        ..Default::default()
    };

    for attempt in 0..6 {
        let ceiling = config
            .reconnect_base
            .saturating_mul(1 << attempt)
            .min(config.reconnect_max);
        for _ in 0..32 {
            assert!(
                config.reconnect_delay(attempt) <= ceiling,
                "attempt {attempt} exceeded its ceiling",
            );
        }
    }

    // Capped, and never longer than the configured maximum however many
    // attempts have failed.
    assert!(config.reconnect_delay(40) <= config.reconnect_max);

    let samples: std::collections::HashSet<_> =
        (0..64).map(|_| config.reconnect_delay(4)).collect();
    assert!(
        samples.len() > 1,
        "an unjittered backoff has every broker redial in step",
    );
}

/// **A simulated redial backoff repeats for one seed.** The jitter comes from
/// the simulator's generator, so a replay waits the same times.
#[test]
fn a_seeded_backoff_repeats() {
    let delays = |seed| {
        std::thread::spawn(move || {
            felix_common::jitter::sim::seed(seed);
            let config = PeerTransportConfig::default();
            (0..16)
                .map(|n| config.reconnect_delay(n % 6))
                .collect::<Vec<_>>()
        })
        .join()
        .unwrap()
    };
    assert_eq!(delays(5), delays(5));
    assert_ne!(delays(5), delays(6));
}

/// **A peer connection gives up before a request on it does.** A broker that
/// was killed leaves its peers holding connections nothing will tear down; if
/// QUIC outlasts the request timeout, every forwarded publish and every
/// replication pass sent over one waits the request timeout out in full.
#[test]
fn a_peer_connection_fails_before_the_request_on_it_does() {
    let config = PeerTransportConfig::default();
    assert!(
        config.peer_idle_timeout() < config.request_timeout,
        "idle window {:?} does not close before a request gives up at {:?}",
        config.peer_idle_timeout(),
        config.request_timeout,
    );
    let transport = config.quic_transport();
    assert_eq!(
        transport.max_idle_timeout,
        Some(config.peer_idle_timeout()),
        "the transport does not use the derived idle window",
    );
}

/// The keep-alive has to fit inside the idle window, or a healthy but quiet
/// peer connection is closed on the idle timer for having nothing to say.
#[test]
fn a_quiet_peer_connection_is_kept_alive_inside_its_idle_window() {
    let transport = PeerTransportConfig::default().quic_transport();
    let keep_alive = transport.keep_alive_interval.expect("a keep-alive");
    let idle = transport.max_idle_timeout.expect("an idle window");
    assert!(
        keep_alive * 3 <= idle,
        "keep-alive {keep_alive:?} leaves no margin inside idle window {idle:?}",
    );
}

/// A node the catalog has no address for is refused without a dial and
/// without a backoff, so it is reached as soon as the catalog names it.
#[tokio::test]
async fn a_node_with_no_address_is_refused_without_backing_off() {
    let handler = Arc::new(CountingHandler::default());
    let listener = Listener::start(PEER, handler.clone()).await;
    let pool = pool(PeerTransportConfig {
        reconnect_base: Duration::from_secs(60),
        reconnect_max: Duration::from_secs(60),
        ..config()
    });
    let unresolved: SocketAddr = "0.0.0.0:0".parse().expect("addr");

    let refused = pool
        .request(PEER, unresolved, forward())
        .await
        .expect_err("nowhere to send it");
    assert!(
        refused.to_string().contains("node catalog"),
        "the refusal should say why: {refused}"
    );

    pool.request(PEER, listener.addr, forward())
        .await
        .expect("reached at once, with no backoff from the refusal");
    // An open connection still serves a node whose address went missing.
    pool.request(PEER, unresolved, forward())
        .await
        .expect("the open connection is used");
    assert_eq!(handler.seen.load(Ordering::SeqCst), 2);

    pool.shutdown().await;
    listener.stop().await;
}

/// **A capabilities probe leaves nothing in the pool**: no connection, so a
/// later request to a peer that restarted in between dials it again instead
/// of taking a connection that only looks live, and no backoff after a
/// failed probe, so that request is not refused either.
#[tokio::test]
async fn a_capabilities_probe_leaves_nothing_in_the_pool() {
    let listener = Listener::start(PEER, Arc::new(CountingHandler::default())).await;
    let pool = pool(PeerTransportConfig {
        handshake_timeout: Duration::from_millis(100),
        reconnect_base: Duration::from_secs(60),
        reconnect_max: Duration::from_secs(60),
        ..config()
    });
    pool.probe_capabilities(PEER, listener.addr)
        .await
        .expect("probe");
    assert_eq!(pool.connection_count().await, 0);
    assert_eq!(pool.connected_capabilities(PEER), None);

    let dead: SocketAddr = {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").expect("bind");
        socket.local_addr().expect("addr")
    };
    pool.probe_capabilities(PEER, dead)
        .await
        .expect_err("nothing listens there");
    pool.request(PEER, listener.addr, forward())
        .await
        .expect("a failed probe starts no backoff");
    assert!(pool.connected_capabilities(PEER).is_some());
    pool.shutdown().await;
}

/// **The hit path allocates no key.** Every request after the first finds its
/// peer by a borrowed lookup; only the miss builds the owned key.
#[tokio::test]
async fn a_pooled_peer_is_found_without_allocating_its_key() {
    let listener = Listener::start(PEER, Arc::new(CountingHandler::default())).await;
    let pool = pool(config());
    let allocations = || crate::peer::pool::KEY_ALLOCATIONS.with(|count| count.get());
    let before = allocations();

    pool.request(PEER, listener.addr, forward())
        .await
        .expect("first");
    assert_eq!(allocations() - before, 1, "the miss builds the key once");
    for _ in 0..50 {
        pool.request(PEER, listener.addr, forward())
            .await
            .expect("pooled");
    }
    assert_eq!(allocations() - before, 1, "a hit must not build a key");
    assert_eq!(pool.peer_count(), 1);

    pool.shutdown().await;
    listener.stop().await;
}

/// **A peer nobody is using is evicted**, and the next request makes a fresh
/// entry for it.
#[tokio::test]
async fn an_idle_peer_is_evicted_and_comes_back_on_demand() {
    let listener = Listener::start(PEER, Arc::new(CountingHandler::default())).await;
    let pool = pool(PeerTransportConfig {
        idle_timeout: Duration::from_millis(1),
        ..config()
    });
    pool.request(PEER, listener.addr, forward())
        .await
        .expect("first");
    tokio::time::sleep(Duration::from_millis(20)).await;
    pool.reap().await;
    assert_eq!(pool.peer_count(), 0);

    pool.request(PEER, listener.addr, forward())
        .await
        .expect("after eviction");
    assert_eq!(pool.peer_count(), 1);

    pool.shutdown().await;
    listener.stop().await;
}
