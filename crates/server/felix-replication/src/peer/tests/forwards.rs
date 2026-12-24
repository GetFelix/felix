//! Forwards that wait on a quorum must never hold up the replication that
//! ends the wait (#1458).

use std::sync::OnceLock;

use felix_wire::internal::ForwardPublishError;

use super::*;

/// Stands for the replication a forward waits on: a message on the
/// replication lane, answered in turn, which the handler acknowledges.
fn replicate() -> InternalMessage {
    InternalMessage::ForwardPublishOk(ForwardPublishOk {
        correlation_id: 0,
        first_offset: 0,
        last_offset: 0,
    })
}

/// A broker in miniature: a forward is answered only once the other broker
/// has acknowledged the record, the way an owner's quorum wait is.
#[derive(Default)]
struct QuorumOwner {
    other: OnceLock<(Arc<PeerPool>, String, SocketAddr)>,
    replicated: AtomicUsize,
}

#[async_trait::async_trait]
impl PeerRequestHandler for QuorumOwner {
    async fn handle(&self, request: InternalMessage) -> InternalMessage {
        let correlation_id = request.correlation_id();
        match request {
            InternalMessage::ForwardPublish(_) => {
                let (pool, node, addr) = self.other.get().expect("wired");
                match pool.request(node, *addr, replicate()).await {
                    Ok(InternalMessage::ForwardPublishOk(_)) => {
                        InternalMessage::ForwardPublishOk(ForwardPublishOk {
                            correlation_id,
                            first_offset: 0,
                            last_offset: 0,
                        })
                    }
                    other => InternalMessage::ForwardPublishError(ForwardPublishError {
                        correlation_id,
                        code: ErrorCode::StorageFailed,
                        detail: format!("no quorum: {other:?}"),
                    }),
                }
            }
            _ => {
                self.replicated.fetch_add(1, Ordering::SeqCst);
                InternalMessage::ForwardPublishOk(ForwardPublishOk {
                    correlation_id,
                    first_offset: 1,
                    last_offset: 1,
                })
            }
        }
    }
}

/// Two brokers forwarding to each other, many forwards at once, more than
/// either has streams. Each forward's answer needs a replication round trip
/// the other way, so replication queued behind forwards deadlocks both until
/// every request times out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn brokers_forwarding_to_each_other_still_replicate() {
    let config = PeerTransportConfig {
        streams_per_conn: 2,
        request_timeout: Duration::from_secs(2),
        forward_timeout: Duration::from_secs(4),
        ..config()
    };
    let a = Arc::new(QuorumOwner::default());
    let b = Arc::new(QuorumOwner::default());
    let listener_a = Listener::start_on("broker-a", a.clone(), config.clone()).await;
    let listener_b = Listener::start_on("broker-b", b.clone(), config.clone()).await;
    let pool_a = PeerPool::new(
        "broker-a".to_string(),
        config.clone(),
        CancellationToken::new(),
    )
    .unwrap();
    let pool_b = PeerPool::new(
        "broker-b".to_string(),
        config.clone(),
        CancellationToken::new(),
    )
    .unwrap();
    let _ = a
        .other
        .set((Arc::clone(&pool_a), "broker-b".to_string(), listener_b.addr));
    let _ = b
        .other
        .set((Arc::clone(&pool_b), "broker-a".to_string(), listener_a.addr));

    const EACH_WAY: usize = 32;
    let mut forwards = Vec::new();
    for i in 0..EACH_WAY * 2 {
        let (pool, node, addr) = if i % 2 == 0 {
            (Arc::clone(&pool_a), "broker-b", listener_b.addr)
        } else {
            (Arc::clone(&pool_b), "broker-a", listener_a.addr)
        };
        forwards.push(tokio::spawn(async move {
            pool.request(node, addr, forward()).await
        }));
    }

    // Well inside one replication timeout: a forward that waited one out
    // has already lost.
    let all = tokio::time::timeout(Duration::from_millis(1_500), async {
        let mut answers = Vec::new();
        for forward in forwards {
            answers.push(forward.await.expect("join"));
        }
        answers
    })
    .await
    .expect("forwards stalled: replication queued behind them");
    for answer in all {
        assert!(
            matches!(answer, Ok(InternalMessage::ForwardPublishOk(_))),
            "{answer:?}"
        );
    }
    assert_eq!(a.replicated.load(Ordering::SeqCst), EACH_WAY);
    assert_eq!(b.replicated.load(Ordering::SeqCst), EACH_WAY);

    pool_a.shutdown().await;
    pool_b.shutdown().await;
    listener_a.stop().await;
    listener_b.stop().await;
}

/// Forwards at the in-flight limit must not shed replication: it has its own
/// allowance, and it is what lets those forwards finish.
#[tokio::test]
async fn forwards_at_their_limit_do_not_shed_replication() {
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
        streams_per_conn: 1,
        request_timeout: Duration::from_secs(10),
        forward_timeout: Duration::from_secs(10),
        ..config()
    });

    let mut held = Vec::new();
    for _ in 0..4 {
        let pool = Arc::clone(&pool);
        let addr = listener.addr;
        held.push(tokio::spawn(async move {
            pool.request(PEER, addr, forward()).await
        }));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    // `CountingHandler` delays everything, so this stub is answered by a
    // forward-shaped reply after 30 s. The point is only that it is admitted
    // and sent rather than shed at once.
    let sent = tokio::time::timeout(
        Duration::from_millis(300),
        pool.request(PEER, listener.addr, replicate()),
    )
    .await;
    assert!(
        sent.is_err(),
        "replication was refused instead of sent: {sent:?}"
    );

    pool.shutdown().await;
    for task in held {
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }
    listener.stop().await;
}

/// Past the broker-wide limit a forward is refused as `Overload`, which says
/// nothing was applied, rather than queued on its stream.
#[tokio::test]
async fn forwards_past_the_served_limit_are_refused_as_overload() {
    let listener = Listener::start_on(
        PEER,
        Arc::new(CountingHandler {
            seen: AtomicUsize::new(0),
            delay: Duration::from_secs(2),
        }),
        PeerTransportConfig {
            max_served_forwards: 2,
            ..config()
        },
    )
    .await;
    let pool = pool(PeerTransportConfig {
        forward_timeout: Duration::from_secs(5),
        ..config()
    });

    let mut held = Vec::new();
    for _ in 0..2 {
        let pool = Arc::clone(&pool);
        let addr = listener.addr;
        held.push(tokio::spawn(async move {
            pool.request(PEER, addr, forward()).await
        }));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let refused = tokio::time::timeout(
        Duration::from_millis(500),
        pool.request(PEER, listener.addr, forward()),
    )
    .await
    .expect("refused at once, not queued");
    assert!(
        matches!(
            refused,
            Ok(InternalMessage::ForwardPublishError(ref err)) if err.code == ErrorCode::Overload
        ),
        "{refused:?}"
    );
    for task in held {
        let answer = task.await.expect("join");
        assert!(
            matches!(answer, Ok(InternalMessage::ForwardPublishOk(_))),
            "{answer:?}"
        );
    }

    pool.shutdown().await;
    listener.stop().await;
}

/// **A batch past the frame limit is refused as too large**, not as a failed
/// handshake, which a client is told to retry. The peer never sees it, and the
/// connection still serves the next request.
#[tokio::test]
async fn a_batch_past_the_frame_limit_is_too_large() {
    let handler = Arc::new(CountingHandler::default());
    let listener = Listener::start("broker-b", handler.clone()).await;
    let pool = pool(config());
    pool.request("broker-b", listener.addr, forward())
        .await
        .expect("connected");

    let InternalMessage::ForwardPublish(mut batch) = forward() else {
        unreachable!("a forward");
    };
    batch.payloads = vec![bytes::Bytes::from(vec![7; 1 << 20]); 65];
    let answer = pool
        .request(
            "broker-b",
            listener.addr,
            InternalMessage::ForwardPublish(batch),
        )
        .await;
    assert!(
        matches!(answer, Err(PeerError::TooLarge { .. })),
        "{answer:?}"
    );
    assert_eq!(handler.seen.load(Ordering::SeqCst), 1, "it was sent");

    pool.request("broker-b", listener.addr, forward())
        .await
        .expect("still served");
    listener.stop().await;
}
