use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use super::*;
use crate::raft::{CLUSTER_ID_HEADER, PEER_PREFIX, PeerSecurity, RaftSettings, TARGET_HEADER};

const TOKEN: &str = "0123456789abcdef0123456789abcdef";

struct NullApp;

#[async_trait::async_trait]
impl crate::raft::AppStateMachine for NullApp {
    async fn apply(&self, _command: &[u8]) -> Vec<u8> {
        Vec::new()
    }
    async fn snapshot(&self) -> Vec<u8> {
        Vec::new()
    }
    async fn restore(&self, _snapshot: &[u8]) {}
}

async fn started(dir: &std::path::Path) -> RaftHandle {
    let security = PeerSecurity {
        cluster_id: "test-cluster".to_string(),
        token: Some(TOKEN.to_string()),
        previous_token: None,
        next_token: None,
        tls: None,
    };
    RaftHandle::start(
        RaftSettings::new(1, dir.into(), security),
        Arc::new(NullApp),
    )
    .await
    .expect("start")
}

async fn leads(handle: &RaftHandle) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !handle.is_leader() {
        assert!(tokio::time::Instant::now() < deadline, "no leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// POST `body` to `route` on member 1, with these incarnation headers.
async fn send(
    handle: &RaftHandle,
    route: &str,
    target: Option<&str>,
    sender: Option<&str>,
    body: serde_json::Value,
) -> (StatusCode, String) {
    let mut request = Request::post(format!("{PEER_PREFIX}/{route}"))
        .header(CLUSTER_ID_HEADER, "test-cluster")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .header(TARGET_HEADER, "1");
    if let Some(target) = target {
        request = request.header(TARGET_INCARNATION_HEADER, target);
    }
    if let Some(sender) = sender {
        request = request.header(INCARNATION_HEADER, sender);
    }
    let request = request.body(Body::from(body.to_string())).expect("request");
    let response = handle
        .rpc_router()
        .oneshot(request)
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

fn vote(term: u64) -> serde_json::Value {
    serde_json::json!({
        "vote": {"term": term, "voted_for": 2, "committed": false},
        "last_log_id": null,
    })
}

fn heartbeat(term: u64) -> serde_json::Value {
    serde_json::json!({
        "vote": {"term": term, "voted_for": 2, "committed": true},
        "prev_log_id": null,
        "entries": [],
        "leader_commit": null,
    })
}

fn node(handle: &RaftHandle, id: NodeId) -> MemberNode {
    handle
        .raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .get_node(&id)
        .cloned()
        .expect("node")
}

#[test]
fn a_directory_keeps_the_incarnation_it_was_given() {
    let dir = tempfile::tempdir().expect("tempdir");
    let first = load_or_create(dir.path()).expect("create");
    assert_eq!(first.len(), 32);
    assert_eq!(load_or_create(dir.path()).expect("load"), first);

    // A new directory, as after a wipe, gets another.
    let wiped = tempfile::tempdir().expect("tempdir");
    assert_ne!(load_or_create(wiped.path()).expect("create"), first);

    std::fs::write(dir.path().join(FILE), "not one").expect("write");
    assert!(load_or_create(dir.path()).is_err());
}

/// A vote or an append meant for another incarnation of this member is
/// refused, so a process that is not the one the sender's membership
/// records never has its vote or acknowledgement counted. One meant for
/// this incarnation, or naming none, is served.
#[tokio::test]
async fn a_stale_incarnation_is_refused_for_votes_and_appends() {
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = started(dir.path()).await;
    let own = handle.member.incarnation.to_string();
    let other = "0".repeat(32);

    let (status, body) = send(&handle, "vote", Some(&other), None, vote(5)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let (status, body) = send(&handle, "append-entries", Some(&other), None, heartbeat(5)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(handle.current_term(), 0, "a refused request moved the term");

    let (status, body) = send(&handle, "vote", Some(&own), None, vote(5)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains(r#""vote_granted":true"#), "{body}");
    let (status, body) = send(&handle, "append-entries", None, None, heartbeat(6)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    handle.shutdown().await.expect("shutdown");
}

/// A vote or an append sent by an incarnation the membership retired is
/// refused: the older process of a member that came back on a new volume
/// can neither win votes nor lead this member.
#[tokio::test]
async fn a_retired_incarnation_is_refused_as_a_sender() {
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = started(dir.path()).await;
    let (old, new) = ("a".repeat(32), "b".repeat(32));
    let nodes = BTreeMap::from([
        (1, MemberNode::at("127.0.0.1:1".into())),
        (
            2,
            MemberNode {
                addr: "127.0.0.1:2".into(),
                incarnation: Some(new.clone()),
                retired: vec![old.clone()],
                claims: 2,
            },
        ),
    ]);
    handle.raft.initialize(nodes).await.expect("initialize");

    let retired = format!("2:{old}");
    let (status, body) = send(&handle, "vote", None, Some(&retired), vote(9)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let (status, body) = send(
        &handle,
        "append-entries",
        None,
        Some(&retired),
        heartbeat(9),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

    let current = format!("2:{new}");
    let (status, body) = send(&handle, "vote", None, Some(&current), vote(9)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    handle.shutdown().await.expect("shutdown");
}

/// Once a slot records an incarnation, every other one at that claim count
/// or below is refused as a sender, retired or not: a slot claimed while it
/// recorded none retires nothing. A Raft RPC that names no sender is
/// refused too, since only a build before incarnations sends one.
#[tokio::test]
async fn a_stale_sender_is_refused_once_its_slot_records_another() {
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = started(dir.path()).await;
    let (old, new) = ("a".repeat(32), "b".repeat(32));
    let nodes = BTreeMap::from([
        (1, MemberNode::at("127.0.0.1:1".into())),
        (
            2,
            MemberNode {
                addr: "127.0.0.1:2".into(),
                incarnation: Some(new.clone()),
                retired: Vec::new(),
                claims: 1,
            },
        ),
    ]);
    handle.raft.initialize(nodes).await.expect("initialize");

    let stale = format!("2:{old}:1");
    let (status, body) = send(&handle, "vote", None, Some(&stale), vote(9)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let (status, body) = send(&handle, "vote", None, Some(&format!("2:{old}")), vote(9)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let (status, body) = send(&handle, "append-entries", None, Some(&stale), heartbeat(9)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let (status, body) = send(&handle, "vote", None, None, vote(9)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let (status, body) = send(&handle, "append-entries", None, None, heartbeat(9)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(
        handle.current_term() < 9,
        "a refused request moved the term"
    );

    let current = format!("2:{new}:1");
    let (status, body) = send(&handle, "vote", None, Some(&current), vote(9)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // A later claim this member has not applied yet: the newer process is
    // served, so a member that missed the claim can still follow it.
    let newer = format!("2:{}:2", "c".repeat(32));
    let (status, body) = send(&handle, "vote", None, Some(&newer), vote(10)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    handle.shutdown().await.expect("shutdown");
}

/// A slot that records no incarnation answers any process of the member.
/// Once a claim fills it, the old process is refused, though the claim
/// retired nothing.
#[tokio::test]
async fn an_unrecorded_slot_refuses_the_old_process_once_claimed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = started(dir.path()).await;
    let (old, new) = ("a".repeat(32), "b".repeat(32));
    handle
        .raft
        .initialize(BTreeMap::from([(1, MemberNode::at("127.0.0.1:1".into()))]))
        .await
        .expect("initialize");
    leads(&handle).await;
    assert!(
        handle
            .await_own_blank(handle.current_term(), Duration::from_secs(5))
            .await
    );
    handle
        .raft
        .add_learner(2, MemberNode::at("127.0.0.1:2".into()), false)
        .await
        .expect("learner");
    assert_eq!(handle.refuses_sender(2, &old, 0), None);
    assert!(!handle.records_incarnations());

    let claim = Claim {
        member: 2,
        incarnation: new.clone(),
        floor: 0,
        replaces: true,
    };
    assert_eq!(handle.take_claim(&claim).await, Taken::Done);
    assert!(node(&handle, 2).retired.is_empty());
    assert!(handle.refuses_sender(2, &old, 0).is_some());
    assert_eq!(handle.refuses_sender(2, &new, 1), None);
    assert!(handle.records_incarnations());
    handle.shutdown().await.expect("shutdown");
}

/// The old process of a member that came back on a new volume asks to
/// record its incarnation while its own view of the slot is empty. The
/// leader's slot holds the new one, so the claim is refused and the slot
/// keeps it.
#[tokio::test]
async fn a_record_claim_only_fills_an_empty_slot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = started(dir.path()).await;
    let (old, new) = ("a".repeat(32), "b".repeat(32));
    handle
        .raft
        .initialize(BTreeMap::from([(1, MemberNode::at("127.0.0.1:1".into()))]))
        .await
        .expect("initialize");
    leads(&handle).await;
    assert!(
        handle
            .await_own_blank(handle.current_term(), Duration::from_secs(5))
            .await
    );
    handle
        .raft
        .add_learner(2, MemberNode::at("127.0.0.1:2".into()), false)
        .await
        .expect("learner");
    let claim = |incarnation: &str, replaces| Claim {
        member: 2,
        incarnation: incarnation.to_string(),
        floor: 0,
        replaces,
    };
    assert_eq!(handle.take_claim(&claim(&new, true)).await, Taken::Done);
    assert!(matches!(
        handle.take_claim(&claim(&old, false)).await,
        Taken::Refused(_)
    ));
    assert_eq!(node(&handle, 2).incarnation, Some(new));
    assert!(node(&handle, 2).retired.is_empty());
    handle.shutdown().await.expect("shutdown");
}

/// The leader records a claimed incarnation in one entry, retires the one
/// it replaces, answers the same claim again once committed, and never
/// takes a retired one back.
#[tokio::test]
async fn a_claim_replaces_the_incarnation_and_retires_the_old_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = started(dir.path()).await;
    let own = handle.member.incarnation.to_string();
    let (old, new) = ("a".repeat(32), "b".repeat(32));
    // A lone voter with member 2 as a learner, so the leader commits alone.
    handle
        .raft
        .initialize(BTreeMap::from([(1, MemberNode::at("127.0.0.1:1".into()))]))
        .await
        .expect("initialize");
    leads(&handle).await;
    assert!(
        handle
            .await_own_blank(handle.current_term(), Duration::from_secs(5))
            .await
    );
    handle
        .raft
        .add_learner(2, MemberNode::at("127.0.0.1:2".into()), false)
        .await
        .expect("learner");

    let claim = |incarnation: &str, floor, replaces| Claim {
        member: 2,
        incarnation: incarnation.to_string(),
        floor,
        replaces,
    };
    assert_eq!(handle.take_claim(&claim(&old, 0, false)).await, Taken::Done);
    assert_eq!(node(&handle, 2).incarnation, Some(old.clone()));
    assert!(node(&handle, 2).retired.is_empty());

    // A leader below the claimant's floor does not take it.
    let floor = handle.current_term() + 1;
    assert!(matches!(
        handle.take_claim(&claim(&new, floor, true)).await,
        Taken::Retry(_)
    ));
    assert_eq!(handle.take_claim(&claim(&new, 0, true)).await, Taken::Done);
    assert_eq!(node(&handle, 2).incarnation, Some(new.clone()));
    assert_eq!(node(&handle, 2).retired, vec![old.clone()]);
    assert!(handle.refuses_sender(2, &old, 1).is_some());
    assert_eq!(node(&handle, 2).claims, 2);
    // Asked again, the same claim is answered from the committed membership.
    assert_eq!(handle.take_claim(&claim(&new, 0, true)).await, Taken::Done);
    assert!(matches!(
        handle.take_claim(&claim(&old, 0, true)).await,
        Taken::Refused(_)
    ));

    // The leader records its own incarnation in a slot that holds none,
    // and never replaces it.
    let mine = Claim {
        member: 1,
        incarnation: own.clone(),
        floor: 0,
        replaces: false,
    };
    assert_eq!(handle.take_claim(&mine).await, Taken::Done);
    assert_eq!(node(&handle, 1).incarnation, Some(own));
    let other = Claim {
        member: 1,
        incarnation: "c".repeat(32),
        floor: 0,
        replaces: true,
    };
    assert!(matches!(handle.take_claim(&other).await, Taken::Refused(_)));
    handle.shutdown().await.expect("shutdown");
}

/// Two claims for the same empty slot read it before either is written: the
/// new process replacing a lost volume, and the old process recording
/// itself. The first commits. The second was built from the membership
/// before it, so it is answered Retry instead of overwriting the first.
#[tokio::test]
async fn a_claim_built_before_another_commits_is_retried_not_written() {
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = started(dir.path()).await;
    let (old, new) = ("a".repeat(32), "b".repeat(32));
    handle
        .raft
        .initialize(BTreeMap::from([(1, MemberNode::at("127.0.0.1:1".into()))]))
        .await
        .expect("initialize");
    leads(&handle).await;
    assert!(
        handle
            .await_own_blank(handle.current_term(), Duration::from_secs(5))
            .await
    );
    handle
        .raft
        .add_learner(2, MemberNode::at("127.0.0.1:2".into()), false)
        .await
        .expect("learner");
    let claim = |incarnation: &str, replaces| Claim {
        member: 2,
        incarnation: incarnation.to_string(),
        floor: 0,
        replaces,
    };

    let stale = claim(&old, false);
    let (_, planned) = handle.plan_claim(&stale).expect("plan");
    assert_eq!(handle.take_claim(&claim(&new, true)).await, Taken::Done);
    assert!(matches!(
        handle.record_claim(&stale, planned).await,
        Taken::Retry(_)
    ));
    assert_eq!(node(&handle, 2).incarnation, Some(new.clone()));
    assert_eq!(node(&handle, 2).claims, 1);
    // Asked again, the old process sees the slot taken.
    assert!(matches!(handle.take_claim(&stale).await, Taken::Refused(_)));
    handle.shutdown().await.expect("shutdown");
}

/// Until its claim is committed, a member that lost its volume answers no
/// leader, even one at or above its floor.
#[tokio::test]
async fn a_claimant_answers_no_leader_until_its_claim_commits() {
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = started(dir.path()).await;
    handle.may_vote.store(false, Ordering::SeqCst);
    handle.floor.store(3, Ordering::SeqCst);
    assert!(!handle.serves_leader(5), "served a leader before the claim");
    handle.claimed.store(true, Ordering::SeqCst);
    assert!(handle.serves_leader(5));
    assert!(!handle.serves_leader(2), "served a leader below the floor");
    handle.shutdown().await.expect("shutdown");
}
