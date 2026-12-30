use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::raft::types::{Entry, EntryPayload, Membership, Vote, test_log_id};

struct NullApp;

#[async_trait::async_trait]
impl AppStateMachine for NullApp {
    async fn apply(&self, _command: &[u8]) -> Vec<u8> {
        Vec::new()
    }
    async fn snapshot(&self) -> Vec<u8> {
        Vec::new()
    }
    async fn restore(&self, _snapshot: &[u8]) {}
}

fn settings(dir: &std::path::Path) -> RaftSettings {
    let mut settings = RaftSettings::new(
        1,
        dir.into(),
        PeerSecurity {
            cluster_id: "test-cluster".to_string(),
            token: Some("0123456789abcdef0123456789abcdef".to_string()),
            previous_token: None,
            next_token: None,
            tls: None,
        },
    );
    settings.heartbeat_interval = Duration::from_millis(50);
    settings.election_timeout = (Duration::from_millis(150), Duration::from_millis(300));
    settings
}

/// A peer that counts the vote requests it is sent and grants none.
async fn counting_peer(asked: Arc<AtomicUsize>) -> String {
    let app = axum::Router::new().route(
        &crate::raft::peer_route("vote"),
        axum::routing::post(move || {
            asked.fetch_add(1, Ordering::SeqCst);
            async { axum::http::StatusCode::SERVICE_UNAVAILABLE }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    tokio::spawn(async move { axum::serve(listener, app).await });
    addr
}

/// A store whose vote says member 1 led term 5 of a three-member group.
async fn store_of_a_former_leader(dir: &std::path::Path, peer: &str, vote_withheld: bool) {
    let nodes: BTreeMap<NodeId, crate::raft::types::MemberNode> = (1..=3)
        .map(|id| {
            let addr = peer.to_string();
            (id, crate::raft::types::MemberNode::at(addr))
        })
        .collect();
    let membership = Membership::new(vec![BTreeSet::from([1, 2, 3])], nodes).expect("membership");
    let entry = Entry {
        log_id: test_log_id(5, 0),
        payload: EntryPayload::Membership(membership),
    };
    let vote = Vote::new_committed(5, 1);
    store::seed(dir, "test-cluster", vote, vec![entry], vote_withheld, None).await;
}

/// openraft has a restarted leader campaign at once, whatever the election
/// switch says. A member withholding its vote may hold an empty log, so it
/// must not ask for votes, even with a stored vote that says it led.
#[tokio::test]
async fn a_member_withholding_its_vote_does_not_campaign_after_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let asked = Arc::new(AtomicUsize::new(0));
    let peer = counting_peer(Arc::clone(&asked)).await;
    store_of_a_former_leader(dir.path(), &peer, true).await;

    let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
        .await
        .expect("start");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(asked.load(Ordering::SeqCst), 0, "asked a peer for its vote");
    assert_eq!(handle.status().term, 5);
    handle.shutdown().await.expect("shutdown");
}

/// The same store without the flag: the member does campaign, which is what
/// the test above would see if the flag were not honoured.
#[tokio::test]
async fn a_restarted_leader_that_may_vote_campaigns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let asked = Arc::new(AtomicUsize::new(0));
    let peer = counting_peer(Arc::clone(&asked)).await;
    store_of_a_former_leader(dir.path(), &peer, false).await;

    let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
        .await
        .expect("start");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while asked.load(Ordering::SeqCst) == 0 {
        assert!(tokio::time::Instant::now() < deadline, "never campaigned");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(handle.status().term > 5);
    handle.shutdown().await.expect("shutdown");
}

/// A leader that cannot confirm a recent quorum refuses a proposal and names
/// no leader. The write path then tries again on this member instead of
/// forwarding.
#[tokio::test]
async fn a_lease_expired_refusal_is_not_forwarded() {
    use openraft::errors::{ClientWriteError, ForwardReason, ForwardToLeader, RaftError};

    let dir = tempfile::tempdir().expect("tempdir");
    let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
        .await
        .expect("start");
    let refusal = ForwardToLeader::empty().with_reason(ForwardReason::LeaseExpired);
    let err = RaftError::APIError(ClientWriteError::ForwardToLeader(refusal));
    assert_eq!(handle.forward_target(&err), None);

    let mut named = ForwardToLeader::empty();
    named.leader_id = Some(2);
    named.leader_node = Some(crate::raft::types::MemberNode::at(
        "10.0.0.2:7001".to_string(),
    ));
    let err = RaftError::APIError(ClientWriteError::ForwardToLeader(named));
    assert_eq!(
        handle.forward_target(&err),
        Some((2, "http://10.0.0.2:7001".to_string()))
    );
    handle.shutdown().await.expect("shutdown");
}

/// A start that fails once the node is running stops the node and closes
/// the store, so a retry in the same process can open it.
#[tokio::test]
async fn a_start_that_fails_after_the_node_runs_releases_the_store() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut failing = settings(dir.path());
    failing.faults.fail_after_node_start = true;
    RaftHandle::start(failing, Arc::new(NullApp))
        .await
        .err()
        .expect("the start fails");

    let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
        .await
        .expect("restart after the failed start");
    handle.shutdown().await.expect("shutdown");
}

/// A shutdown whose node stop fails still closes the store.
#[tokio::test]
async fn a_failed_stop_still_releases_the_store() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut failing = settings(dir.path());
    failing.faults.fail_node_stop = true;
    let stopping = RaftHandle::start(failing, Arc::new(NullApp))
        .await
        .expect("start");
    stopping.shutdown().await.expect_err("the stop fails");

    let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
        .await
        .expect("restart while the stopped handle is still held");
    handle.shutdown().await.expect("shutdown");
    drop(stopping);
}

/// A failed start asks the node to stop and still releases the store when
/// that stop never finishes: the wait is bounded.
#[tokio::test]
async fn a_start_whose_stop_is_stuck_still_fails_and_releases_the_store() {
    static STOPS: AtomicUsize = AtomicUsize::new(0);
    let dir = tempfile::tempdir().expect("tempdir");
    let mut failing = settings(dir.path());
    failing.faults.fail_after_node_start = true;
    failing.faults.stall_failed_start_stop = true;
    failing.faults.stop_probe = Some(&STOPS);
    let failed = tokio::time::timeout(
        Duration::from_secs(10),
        RaftHandle::start(failing, Arc::new(NullApp)),
    )
    .await
    .expect("the start does not hang on a stuck stop");
    failed.err().expect("the start fails");
    assert_eq!(STOPS.load(Ordering::SeqCst), 1);

    let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
        .await
        .expect("restart after the stuck stop");
    handle.shutdown().await.expect("shutdown");
}

/// A forwarding client that cannot be built fails the start, stops the
/// node it already started, and releases the store.
#[tokio::test]
async fn a_failed_forwarding_client_stops_the_node_and_releases_the_store() {
    static STOPS: AtomicUsize = AtomicUsize::new(0);
    let dir = tempfile::tempdir().expect("tempdir");
    let mut failing = settings(dir.path());
    failing.faults.fail_forward_client = true;
    failing.faults.stop_probe = Some(&STOPS);
    let err = RaftHandle::start(failing, Arc::new(NullApp))
        .await
        .err()
        .expect("the start fails");
    assert!(format!("{err:#}").contains("forwarding client"), "{err:#}");
    assert_eq!(STOPS.load(Ordering::SeqCst), 1, "the node was not stopped");

    let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
        .await
        .expect("restart after the failed client");
    handle.shutdown().await.expect("shutdown");
}

/// #2407: a member that starts with Raft state and may vote has the reached
/// flag on disk before its node exists, whatever path left it there (a crash
/// after `initialize`, a store from an older build). One still withholding
/// its vote does not get it.
#[tokio::test]
async fn a_member_that_may_vote_has_the_reached_flag_from_its_start() {
    for withheld in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        store_of_a_former_leader(dir.path(), "127.0.0.1:1", withheld).await;
        let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
            .await
            .expect("start");
        assert_eq!(
            handle.member.reached().await.expect("reached"),
            !withheld,
            "withheld {withheld}"
        );
        handle.shutdown().await.expect("shutdown");
    }
}

/// A store that applied through index 4 of `voters` and saved only index 1
/// as committed, as a crash inside the committed index's save interval
/// leaves it.
async fn store_with_an_unsaved_tail(dir: &std::path::Path, voters: &[NodeId]) {
    let nodes: BTreeMap<NodeId, crate::raft::types::MemberNode> = voters
        .iter()
        .map(|id| {
            let addr = "127.0.0.1:1".to_string();
            (*id, crate::raft::types::MemberNode::at(addr))
        })
        .collect();
    let membership =
        Membership::new(vec![voters.iter().copied().collect()], nodes).expect("membership");
    let mut entries = vec![Entry {
        log_id: test_log_id(5, 0),
        payload: EntryPayload::Membership(membership),
    }];
    entries.extend((1..=4).map(|index| Entry {
        log_id: test_log_id(5, index),
        payload: EntryPayload::Blank,
    }));
    let vote = Vote::new_committed(5, 1);
    store::seed(
        dir,
        "test-cluster",
        vote,
        entries,
        false,
        Some(test_log_id(5, 1)),
    )
    .await;
}

/// The committed index is saved behind, so after a crash it can trail what
/// the member applied and served. Replayed only to it, the member would
/// serve an older state than it showed before; it stays unavailable until
/// a leader commits its log tail.
#[tokio::test]
async fn a_restarted_member_is_not_ready_until_a_leader_commits_its_log_tail() {
    let dir = tempfile::tempdir().expect("tempdir");
    store_with_an_unsaved_tail(dir.path(), &[1, 2, 3]).await;

    let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
        .await
        .expect("start");
    // Past several election timeouts: no peer answers, so no leader.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let applied = handle.raft.metrics().borrow_watched().last_applied;
    assert!(
        applied.is_some_and(|id| id.index >= 1),
        "replayed to the saved index: {applied:?}"
    );
    let refused = handle.caught_up().expect_err("served below its log tail");
    assert!(refused.contains("log tail at 4"), "{refused}");
    assert!(handle.readiness().is_err());
    handle.shutdown().await.expect("shutdown");
}

/// The same store as the only voter: it elects itself, commits the tail
/// with its first entry, and serves again.
#[tokio::test]
async fn the_replay_gate_opens_once_the_log_tail_is_committed() {
    let dir = tempfile::tempdir().expect("tempdir");
    store_with_an_unsaved_tail(dir.path(), &[1]).await;

    let handle = RaftHandle::start(settings(dir.path()), Arc::new(NullApp))
        .await
        .expect("start");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while let Err(reason) = handle.caught_up() {
        assert!(tokio::time::Instant::now() < deadline, "{reason}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let applied = handle.raft.metrics().borrow_watched().last_applied;
    assert!(applied.is_some_and(|id| id.index >= 4), "{applied:?}");
    handle.shutdown().await.expect("shutdown");
}

/// #2887: `trigger().transfer_leader(to)` sends `transfer-leader` and then the
/// successor's `VoteRequest` carrying `leadership_transfer_from` over peer
/// HTTP, so a leader whose quorum is still acking heartbeats grants the vote
/// and leadership moves well before an election timeout could fire.
#[tokio::test]
async fn leader_transfer_moves_leadership_over_peer_http() {
    let mut dirs = Vec::new();
    let mut listeners = Vec::new();
    let mut peers = BTreeMap::new();
    for id in 1..=3u64 {
        dirs.push(tempfile::tempdir().expect("tempdir"));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr").to_string();
        peers.insert(id, addr);
        listeners.push(listener);
    }

    let mut handles = Vec::new();
    let mut servers = Vec::new();
    for (idx, listener) in listeners.into_iter().enumerate() {
        let id = (idx + 1) as u64;
        let mut cfg = settings(dirs[idx].path());
        cfg.node_id = id;
        cfg.peer_addrs = peers.clone();
        cfg.heartbeat_interval = Duration::from_millis(50);
        // Long enough that an organic election cannot fire during the transfer.
        cfg.election_timeout = (Duration::from_secs(4), Duration::from_secs(6));
        let handle = RaftHandle::start(cfg, Arc::new(NullApp))
            .await
            .expect("start");
        let router = handle.rpc_router();
        servers.push(tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        }));
        handles.push(handle);
    }

    let nodes: BTreeMap<NodeId, crate::raft::types::MemberNode> = peers
        .iter()
        .map(|(id, addr)| (*id, crate::raft::types::MemberNode::at(addr.clone())))
        .collect();
    handles[0].raft.initialize(nodes).await.expect("initialize");

    // Wait for a leader and for every member to commit and apply its initial log.
    let init_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let leader_idx = loop {
        assert!(
            tokio::time::Instant::now() < init_deadline,
            "no leader elected"
        );
        if let Some(idx) = handles.iter().position(|h| h.is_leader()) {
            let leader_id = (idx + 1) as u64;
            let leader_last = handles[idx]
                .raft
                .metrics()
                .borrow_watched()
                .last_applied
                .map(|id| id.index);
            if leader_last.is_some()
                && handles.iter().all(|h| {
                    let metrics = h.raft.metrics();
                    let m = metrics.borrow_watched();
                    m.current_leader == Some(leader_id)
                        && m.last_applied.map(|id| id.index) >= leader_last
                })
            {
                break idx;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    let target_idx = (leader_idx + 1) % handles.len();
    let target_id = (target_idx + 1) as u64;
    let term_before = handles[leader_idx].current_term();

    handles[leader_idx]
        .raft
        .trigger()
        .transfer_leader(target_id)
        .await
        .expect("trigger transfer_leader");

    // Strictly shorter than the 4s election timeout so only an authorized
    // leadership transfer can elect the target in time.
    let transfer_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if handles[target_idx].is_leader()
            && !handles[leader_idx].is_leader()
            && handles[leader_idx].status().leader == Some(target_id)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < transfer_deadline,
            "leadership did not transfer to {target_id} before election timeout: old={:?} target={:?}",
            handles[leader_idx].status(),
            handles[target_idx].status(),
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(handles[target_idx].current_term() > term_before);

    for handle in handles {
        handle.shutdown().await.expect("shutdown");
    }
    for server in servers {
        server.abort();
        let _ = server.await;
    }
}
