//! The limit on forwards served at once, with forwards that wait on a Raft
//! group's commit holding it.

use super::*;
use crate::shards::raft::tests as fixture;
use felix_replication::peer::{PeerPool, PeerRequester, PeerServer, PeerTransportConfig};
use tokio_util::sync::CancellationToken;

/// **A forward past the limit is refused as `Overload` with nothing
/// proposed, and one waiting for its commit counts against the limit until
/// it is answered.** If a proposal gave its place back, a group whose
/// followers lag would let forwards pile up on the owner without bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forwards_waiting_for_a_raft_commit_count_against_the_limit() {
    let (net, members, leader) = fixture::trio().await;
    let leading = &members[leader];
    let (router, ingress) = fixture::routes(&leading.shards);
    let engine = Arc::new(StreamEngine::new(Some(ingress)));
    engine.set_raft(Arc::clone(&leading.shards));
    let handler = ForwardingHandler::new(
        Arc::clone(&leading.broker),
        engine,
        router,
        "10.0.0.1:7001".to_string(),
        Duration::from_secs(20),
        Credentials::new().auth,
    );
    let config = PeerTransportConfig {
        max_served_forwards: 2,
        ..incarnation::transport()
    };
    let server =
        PeerServer::bind(leading.name.to_string(), &config, Arc::new(handler)).expect("bind");
    let addr = server.local_addr().expect("addr");
    let stop = CancellationToken::new();
    tokio::spawn(server.serve(stop.clone()));
    let pool = PeerPool::new(
        "requester".to_string(),
        PeerTransportConfig {
            forward_timeout: Duration::from_secs(20),
            ..incarnation::transport()
        },
        CancellationToken::new(),
    )
    .expect("pool");
    let forward = |payload: &'static [u8]| {
        let pool = Arc::clone(&pool);
        let owner = leading.name;
        async move {
            let publish = InternalMessage::ForwardPublish(ForwardPublish {
                payloads: vec![Bytes::from_static(payload)],
                ..forwarded()
            });
            PeerRequester::request(&*pool, owner, addr, publish).await
        }
    };

    // The followers take heartbeats but no entries: the leader keeps its
    // lease and writes, and nothing commits.
    for member in &members {
        if member.name != leading.name {
            net.starved.lock().insert(member.name.to_string());
        }
    }
    let raft = leading
        .shards
        .shard_for(&fixture::key(STREAM, 0))
        .expect("a member");
    let proposed = raft.proposals();
    let waiting = [b"one", b"two"].map(|payload| tokio::spawn(forward(payload)));
    fixture::until("both forwards to be proposed", || {
        raft.proposals() == proposed + 2
    })
    .await;

    let refused = tokio::time::timeout(Duration::from_secs(5), forward(b"three"))
        .await
        .expect("refused at once, not queued");
    assert!(
        matches!(
            &refused,
            Ok(InternalMessage::ForwardPublishError(err)) if err.code == ErrorCode::Overload
        ),
        "{refused:?}"
    );
    assert_eq!(raft.proposals(), proposed + 2, "the refusal was proposed");

    net.starved.lock().clear();
    for answer in waiting {
        let answer = answer.await.expect("join");
        assert!(
            matches!(answer, Ok(InternalMessage::ForwardPublishOk(_))),
            "{answer:?}"
        );
    }
    // Their places are free again.
    let after = forward(b"four").await;
    assert!(
        matches!(after, Ok(InternalMessage::ForwardPublishOk(_))),
        "{after:?}"
    );
    let stored = leading
        .broker
        .read_durable(TENANT, NAMESPACE, STREAM, 0, 0, 1 << 20)
        .await
        .expect("read");
    let mut stored: Vec<_> = stored.iter().map(|record| &record.payload[..]).collect();
    // The two that waited came on streams of their own, in either order.
    stored[..2].sort();
    assert_eq!(stored, [&b"one"[..], b"two", b"four"]);

    pool.shutdown().await;
    stop.cancel();
    fixture::stop(&members).await;
}
