//! The Raft store backend as a group: transparent forwarding, single
//! leadership for background work, and honest failure when quorum is gone.
//!
//! Serialized, because each case runs a real multi-member group in this
//! process and `losing_quorum_fails_writes_loudly_not_silently` waits on a
//! *timing* signal — a leader noticing it has not heard a quorum in five
//! seconds. Three groups at once delay that past the bound it waits within,
//! and the wait is the thing under test, so widening it would only make the
//! test slower at noticing nothing. Costs no wall clock either way: that one
//! case is nearly all of the file's ten seconds.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use felix_controlplane_service::auth::jti::JtiClaim;
use felix_controlplane_service::model::{
    Node, NodeCapacity, NodeLifecycle, NodeSpec, NodeStatus, Tenant,
};
use felix_controlplane_service::raft::{
    AppStateMachine, LeadershipGate, NodeId, RaftHandle, RaftSettings,
};
use felix_controlplane_service::store::MetadataStore;
use felix_controlplane_service::store::StoreConfig;
use felix_controlplane_service::store::identity::GroupIdentity;
use felix_controlplane_service::store::memory::InMemoryStore;
use felix_controlplane_service::store::raft::state_machine::MetadataStateMachine;

struct TestNode {
    handle: RaftHandle,
    store: Arc<MetadataStore>,
    addr: std::net::SocketAddr,
    server: tokio::task::JoinHandle<()>,
}

/// Stamps a heartbeat with the node's own id instead of a clock.
///
/// Every member here runs in one process and reads the same wall clock, so a
/// real timestamp could not say *which* of them produced it. This substitutes
/// something that can: the recorded `at_millis` names the instance that
/// stamped the command.
struct StampsWithNodeId {
    inner: Arc<MetadataStateMachine>,
    id: NodeId,
}

#[async_trait::async_trait]
impl AppStateMachine for StampsWithNodeId {
    async fn apply(&self, command: &[u8]) -> Vec<u8> {
        self.inner.apply(command).await
    }
    async fn snapshot(&self) -> Vec<u8> {
        self.inner.snapshot().await
    }
    async fn restore(&self, snapshot: &[u8]) {
        self.inner.restore(snapshot).await
    }
    fn restamp(&self, command: &[u8], _now_millis: u64) -> Option<Vec<u8>> {
        self.inner.restamp(command, self.id)
    }
    fn version(&self) -> u16 {
        self.inner.version()
    }
}

async fn start_node(id: NodeId, dir: &std::path::Path) -> TestNode {
    let inner = Arc::new(InMemoryStore::new(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    }));
    let machine = Arc::new(MetadataStateMachine::new(inner));
    let mut settings = RaftSettings::new(id, dir.into(), peer_security());
    settings.heartbeat_interval = Duration::from_millis(50);
    settings.election_timeout = (Duration::from_millis(200), Duration::from_millis(400));
    // The seam sees `StampsWithNodeId`, the store sees the real machine
    // underneath it; both drive the same state. Only the wrapper's `restamp`
    // differs, and that is what `a_heartbeat_carries_the_leaders_clock` reads.
    let seam = Arc::new(StampsWithNodeId {
        inner: Arc::clone(&machine),
        id,
    });
    let handle = RaftHandle::start(settings, seam as Arc<dyn AppStateMachine>)
        .await
        .expect("start node");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let router = handle.rpc_router();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    TestNode {
        store: Arc::new(MetadataStore::raft(handle.clone(), machine)),
        handle,
        addr,
        server,
    }
}

async fn wait_for_leader(nodes: &[TestNode]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !nodes.iter().any(|n| n.handle.status().leader.is_some()) {
        assert!(Instant::now() < deadline, "no leader elected");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
#[serial_test::serial(raft_cluster)]
async fn a_follower_serves_writes_by_forwarding_and_reads_locally() {
    let dirs: Vec<tempfile::TempDir> = (0..3)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    let mut nodes = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        nodes.push(start_node((i + 1) as NodeId, dir.path()).await);
    }
    let members: BTreeMap<NodeId, String> = nodes
        .iter()
        .map(|n| (n.handle.status().id, n.addr.to_string()))
        .collect();
    nodes[0]
        .handle
        .initialize(members)
        .await
        .expect("initialize");
    wait_for_leader(&nodes).await;

    let leader_id = nodes
        .iter()
        .find_map(|n| n.handle.status().leader)
        .expect("leader");
    let follower = nodes
        .iter()
        .find(|n| n.handle.status().id != leader_id)
        .expect("follower");

    // The write lands on a follower's *store trait* — exactly what an API
    // handler behind a load balancer would do — and must succeed without the
    // caller knowing forwarding happened.
    let created = follower
        .store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("write through a follower");
    assert_eq!(created.tenant_id, "t1");

    // Every member serves the read locally once applied.
    let deadline = Instant::now() + Duration::from_secs(5);
    for node in &nodes {
        loop {
            let tenants = node.store.list_tenants().await.expect("list");
            if tenants.len() == 1 {
                break;
            }
            assert!(Instant::now() < deadline, "replica never applied the write");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // Exactly one member holds the leadership gate, and it is the leader: the
    // sweep and placement run once per cluster, not once per instance.
    //
    // Retried within a bound, and the two halves are not equally urgent. The
    // gate is a *linearizable* check — openraft's read-index — so a leader that
    // has not heard from a quorum in the last instant fails it. That is
    // ordinary and passes, and asserting once caught the group mid-blink. What
    // must never happen is **two** holders, so that is checked on every attempt
    // rather than only at the end.
    //
    // The leader is re-read here rather than compared against the one sampled
    // before the writes: an election in between moves it, and the gate is right
    // to follow it.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut holders = Vec::new();
        for node in &nodes {
            if LeadershipGate::Leader(node.handle.clone()).holds().await {
                holders.push(node.handle.status().id);
            }
        }
        assert!(
            holders.len() <= 1,
            "two members held the leadership gate at once, so the sweep would \
             run twice: {holders:?}",
        );
        if let [holder] = holders[..] {
            assert_eq!(
                Some(holder),
                nodes.iter().find_map(|node| node.handle.status().leader),
                "the gate is held by a member nobody believes is the leader",
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no member ever held the leadership gate, so nothing would sweep",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    for node in &nodes {
        let _ = node.handle.shutdown().await;
        node.server.abort();
    }
}

/// A formed group records exactly one identity, and every member reads the
/// same one.
#[tokio::test]
#[serial_test::serial(raft_cluster)]
async fn every_member_agrees_on_the_recorded_identity() {
    let dirs: Vec<tempfile::TempDir> = (0..3)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    let mut nodes = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        nodes.push(start_node((i + 1) as NodeId, dir.path()).await);
    }
    let members: BTreeMap<NodeId, String> = nodes
        .iter()
        .map(|n| (n.handle.status().id, n.addr.to_string()))
        .collect();
    nodes[0]
        .handle
        .initialize(members)
        .await
        .expect("initialize");
    wait_for_leader(&nodes).await;

    // Every member runs the recorder, as in production.
    let shutdown = tokio_util::sync::CancellationToken::new();
    for node in &nodes {
        drop(
            node.store
                .group()
                .expect("group")
                .spawn_identity_recorder("hybrid".to_string(), shutdown.clone()),
        );
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut seen = Vec::new();
    for node in &nodes {
        loop {
            if let GroupIdentity::Recorded(identity) =
                node.store.group_identity().await.expect("identity")
            {
                seen.push(identity);
                break;
            }
            assert!(Instant::now() < deadline, "a member never saw the identity");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    assert!(
        seen.windows(2).all(|pair| pair[0] == pair[1]),
        "members disagree: {seen:?}"
    );
    assert_eq!(seen[0].shard_engine, "hybrid");

    shutdown.cancel();
    for node in &nodes {
        let _ = node.handle.shutdown().await;
        node.server.abort();
    }
}

fn node_named(node_id: &str) -> Node {
    Node {
        node_id: node_id.to_string(),
        spec: NodeSpec {
            advertise_addr: "10.0.0.4:7000".to_string(),
            client_addr: None,
            kafka_addr: None,
            region: "r1".to_string(),
            zone: None,
            labels: Default::default(),
            capacity: NodeCapacity::default(),
        },
        status: NodeStatus {
            lifecycle: NodeLifecycle::Live,
            last_heartbeat_at_millis: 0,
            registered_at_millis: 1,
            incarnation: 0,
            features: Default::default(),
            storage_id: None,
        },
    }
}

/// A heartbeat carries the leader's clock, whoever received it.
///
/// Liveness is a comparison: this stamp against a cutoff the leader-gated
/// sweep computes from its own clock. If the instance that happens to receive
/// a broker's heartbeat stamps it, the comparison spans two machines' wall
/// clocks, and a broker is expired early or kept alive late by whatever they
/// disagree by — which is why the receiving instance must not be the one to
/// answer "what time is it".
#[tokio::test]
#[serial_test::serial(raft_cluster)]
async fn a_heartbeat_through_a_follower_reaches_the_leader_not_the_log() {
    // Two members: a leader and a follower that is not it, which is the whole
    // shape this needs.
    let dirs: Vec<tempfile::TempDir> = (0..2)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    let mut nodes = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        nodes.push(start_node((i + 1) as NodeId, dir.path()).await);
    }
    let members: BTreeMap<NodeId, String> = nodes
        .iter()
        .map(|n| (n.handle.status().id, n.addr.to_string()))
        .collect();
    nodes[0]
        .handle
        .initialize(members)
        .await
        .expect("initialize");
    wait_for_leader(&nodes).await;

    let leader_id = nodes
        .iter()
        .find_map(|n| n.handle.status().leader)
        .expect("leader");
    let follower = nodes
        .iter()
        .find(|n| n.handle.status().id != leader_id)
        .expect("follower");

    follower
        .store
        .register_node(node_named("broker-1"))
        .await
        .expect("register through a follower");

    // Straight at a follower's store trait, the way a heartbeat arrives when
    // the load balancer picks that instance. It reaches the leader's soft
    // state, not the log.
    let leader = nodes
        .iter()
        .find(|n| n.handle.status().id == leader_id)
        .expect("leader");
    let applied_before = leader.handle.status().last_applied_index;
    let recorded = follower
        .store
        .record_node_heartbeat("broker-1", 1, 999)
        .await
        .expect("heartbeat through a follower");

    assert_ne!(
        recorded.status.last_heartbeat_at_millis, 999,
        "the value the caller passed survived"
    );
    assert_eq!(
        leader
            .store
            .get_node("broker-1")
            .await
            .expect("leader view")
            .status
            .last_heartbeat_at_millis,
        recorded.status.last_heartbeat_at_millis,
        "the leader holds the heartbeat the follower forwarded"
    );
    assert_eq!(
        leader.handle.status().last_applied_index,
        applied_before,
        "a heartbeat became a log entry"
    );

    for node in &nodes {
        let _ = node.handle.shutdown().await;
        node.server.abort();
    }
}

/// With quorum gone, a write fails within its bounded retry budget instead
/// of hanging — the caller gets an error it can surface, and brokers keep
/// serving on their catalogs exactly as during any control-plane outage.
#[tokio::test]
#[serial_test::serial(raft_cluster)]
async fn losing_quorum_fails_writes_loudly_not_silently() {
    let dirs: Vec<tempfile::TempDir> = (0..3)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    let mut nodes = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        nodes.push(start_node((i + 1) as NodeId, dir.path()).await);
    }
    let members: BTreeMap<NodeId, String> = nodes
        .iter()
        .map(|n| (n.handle.status().id, n.addr.to_string()))
        .collect();
    nodes[0]
        .handle
        .initialize(members)
        .await
        .expect("initialize");
    wait_for_leader(&nodes).await;

    let leader_id = nodes
        .iter()
        .find_map(|n| n.handle.status().leader)
        .expect("leader");
    let survivor = nodes
        .iter()
        .position(|n| n.handle.status().id == leader_id)
        .expect("leader position");

    for (i, node) in nodes.iter().enumerate() {
        if i != survivor {
            let _ = node.handle.shutdown().await;
            node.server.abort();
        }
    }

    let refused = nodes[survivor]
        .store
        .create_tenant(Tenant {
            tenant_id: "t-after".to_string(),
            display_name: "After".to_string(),
        })
        .await;
    // And fails as "no quorum", which the API answers with a retryable 503,
    // not as an internal error.
    match refused {
        Err(felix_controlplane_service::store::StoreError::Unexpected(err)) => assert!(
            err.chain()
                .any(|cause| cause.is::<felix_controlplane_service::raft::NoQuorum>()),
            "a write without quorum failed, but not as no-quorum: {err:#}"
        ),
        other => panic!("a write without quorum must fail, not hang or pretend: {other:?}"),
    }

    // And readiness follows: the survivor still calls itself leader, but a
    // leader no quorum has acknowledged in the bound is a leader in name
    // only, and the probe must take it out of rotation.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if nodes[survivor].store.health_check().await.is_err() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "readiness kept passing on a quorumless leader"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let _ = nodes[survivor].handle.shutdown().await;
    nodes[survivor].server.abort();
}

/// Peer credentials every member of a test group shares.
fn peer_security() -> felix_controlplane_service::raft::PeerSecurity {
    felix_controlplane_service::raft::PeerSecurity {
        cluster_id: "test-cluster".to_string(),
        token: Some("0123456789abcdef0123456789abcdef".to_string()),
        previous_token: None,
        next_token: None,
        tls: None,
    }
}

/// **A delete served by a follower reads its fence from the leader**
/// (#3433). The follower forwards the delete, which the leader applies
/// first; read locally, a follower that has not applied it yet sees no
/// fence and would answer the delete as done while the old groups still
/// acknowledge writes. Here the follower is cut off from the leader's
/// appends, so it never applies the delete at all.
#[tokio::test]
#[serial_test::serial(raft_cluster)]
async fn a_follower_answering_a_delete_reads_the_leaders_fence() {
    use felix_controlplane_service::model::{
        ConsistencyLevel, DeliveryGuarantee, Namespace, RetentionPolicy, ShardAssignment, ShardKey,
        ShardKind, ShardState, Stream, StreamKey, StreamKind,
    };
    let dirs: Vec<tempfile::TempDir> = (0..3)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    let mut nodes = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        nodes.push(start_node((i + 1) as NodeId, dir.path()).await);
    }
    let members: BTreeMap<NodeId, String> = nodes
        .iter()
        .map(|n| (n.handle.status().id, n.addr.to_string()))
        .collect();
    nodes[0]
        .handle
        .initialize(members)
        .await
        .expect("initialize");
    wait_for_leader(&nodes).await;
    let shutdown = tokio_util::sync::CancellationToken::new();
    for node in &nodes {
        drop(
            node.store
                .group()
                .expect("group")
                .spawn_identity_recorder("raft".to_string(), shutdown.clone()),
        );
    }
    let leader_id = nodes
        .iter()
        .find_map(|n| n.handle.status().leader)
        .expect("leader");
    let leader = nodes
        .iter()
        .find(|n| n.handle.status().id == leader_id)
        .expect("leader node");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !matches!(
        leader.store.group_identity().await.expect("identity"),
        GroupIdentity::Recorded(_)
    ) {
        assert!(Instant::now() < deadline, "no identity recorded");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let store = &leader.store;
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "T1".to_string(),
        })
        .await
        .expect("tenant");
    store
        .create_namespace(Namespace {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            display_name: "ns".to_string(),
        })
        .await
        .expect("namespace");
    let stream = store
        .create_stream(Stream {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: "orders".to_string(),
            kind: StreamKind::Stream,
            shards: 1,
            replication_factor: 1,
            retention: RetentionPolicy {
                max_age_seconds: None,
                max_size_bytes: None,
            },
            consistency: ConsistencyLevel::Leader,
            delivery: DeliveryGuarantee::AtLeastOnce,
            durable: true,
            region: None,
            routing: Default::default(),
            incarnation: 0,
            mount: None,
        })
        .await
        .expect("stream");
    store.register_node(node_named("b1")).await.expect("node");
    store
        .put_shard_assignment(ShardAssignment {
            key: ShardKey {
                tenant_id: "t1".to_string(),
                namespace: "ns".to_string(),
                stream: "orders".to_string(),
                shard: 0,
                kind: ShardKind::Stream,
            },
            leader: "b1".to_string(),
            replicas: Vec::new(),
            generation: 0,
            state: ShardState::Assigning,
            successor: None,
            joining: None,
            move_started_at_millis: None,
            move_reason: None,
            incarnation: stream.incarnation,
            fence_storage_ids: Default::default(),
            member_storage_ids: Default::default(),
            learners: Default::default(),
            pending_set: None,
            previous_generation: None,
            readmitted: Default::default(),
            placed: None,
            switch: None,
            raft_copy_ids: Default::default(),
            raft_target_counter: 0,
            raft_target: None,
            raft_floor: None,
            raft_formed: None,
            raft_voters: None,
            raft_seed: None,
            raft_bases: None,
            raft_leader: None,
            raft_ordered: None,
        })
        .await
        .expect("assignment");
    // Its broker names its copy, so a target is stored and a group can
    // have formed: a shard that never had one has nothing to fence.
    let b1 = store.get_node("b1").await.expect("b1").status;
    store
        .record_raft_copy_id(
            &ShardKey {
                tenant_id: "t1".to_string(),
                namespace: "ns".to_string(),
                stream: "orders".to_string(),
                shard: 0,
                kind: ShardKind::Stream,
            },
            "b1",
            b1.registered_at_millis,
            b1.incarnation,
            1,
            Some(stream.incarnation),
            None,
        )
        .await
        .expect("copy id");

    let follower = nodes
        .iter()
        .find(|n| n.handle.status().id != leader_id)
        .expect("follower");
    let key = StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while follower.store.get_stream(&key).await.is_err() {
        assert!(
            Instant::now() < deadline,
            "the follower never applied the stream"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // From here the leader's appends no longer reach the follower.
    follower.server.abort();

    follower
        .store
        .delete_stream(&key)
        .await
        .expect("delete through the follower");
    assert!(
        follower
            .store
            .stream_delete_fences()
            .await
            .expect("local fences")
            .is_empty(),
        "the follower applied the delete, so this case shows nothing"
    );
    let confirmed = follower
        .store
        .confirmed_delete_fences()
        .await
        .expect("the leader's fences");
    assert_eq!(confirmed.len(), 1, "{confirmed:?}");
    assert_eq!(confirmed[0].key(), key);

    shutdown.cancel();
    for node in &nodes {
        let _ = node.handle.shutdown().await;
        node.server.abort();
    }
}

/// Starts a three-member group and waits for its leader.
async fn start_group(dirs: &[tempfile::TempDir]) -> Vec<TestNode> {
    let mut nodes = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        nodes.push(start_node((i + 1) as NodeId, dir.path()).await);
    }
    let members: BTreeMap<NodeId, String> = nodes
        .iter()
        .map(|n| (n.handle.status().id, n.addr.to_string()))
        .collect();
    nodes[0]
        .handle
        .initialize(members)
        .await
        .expect("initialize");
    wait_for_leader(&nodes).await;
    nodes
}

const IDP: &str = "https://idp.invalid";

async fn claim(node: &TestNode, jti: &str) -> JtiClaim {
    let now = chrono::Utc::now().timestamp();
    node.store
        .claim_jti(IDP, jti, now, now + 120, now)
        .await
        .expect("the claim commits")
}

/// **A single-use token is accepted once across the group** (#2844). A
/// replay sent to another member is refused, whichever member took the
/// first exchange, and of two exchanges of one token racing on two
/// members exactly one wins: the log orders them and the first to apply
/// takes the `jti`.
#[tokio::test]
#[serial_test::serial(raft_cluster)]
async fn a_single_use_token_is_accepted_once_across_members() {
    let dirs: Vec<tempfile::TempDir> = (0..3)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    let nodes = start_group(&dirs).await;

    assert_eq!(claim(&nodes[0], "a").await, JtiClaim::Claimed);
    // Straight away, on every other member: nothing waits for it to apply
    // there first, so this is the replay a per-member record lets through.
    for node in &nodes[1..] {
        assert_eq!(claim(node, "a").await, JtiClaim::Replayed);
    }

    for round in 0..5 {
        let jti = format!("race-{round}");
        let (left, right) = tokio::join!(claim(&nodes[1], &jti), claim(&nodes[2], &jti));
        let won = [left, right]
            .iter()
            .filter(|claim| **claim == JtiClaim::Claimed)
            .count();
        assert_eq!(won, 1, "round {round}: {left:?} and {right:?}");
    }

    for node in &nodes {
        let _ = node.handle.shutdown().await;
        node.server.abort();
    }
}

/// **A leader change keeps the record** (#2844). Routing every exchange to
/// the leader would not: a new leader would know nothing of the `jti`
/// values the old one accepted. The record is replicated state, so the new
/// leader refuses the replay.
#[tokio::test]
#[serial_test::serial(raft_cluster)]
async fn a_single_use_token_is_refused_after_a_leader_change() {
    let dirs: Vec<tempfile::TempDir> = (0..3)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    let nodes = start_group(&dirs).await;
    let leader_id = nodes
        .iter()
        .find_map(|n| n.handle.status().leader)
        .expect("leader");
    let leader = nodes
        .iter()
        .position(|n| n.handle.status().id == leader_id)
        .expect("leader position");
    assert_eq!(claim(&nodes[leader], "a").await, JtiClaim::Claimed);

    let _ = nodes[leader].handle.shutdown().await;
    nodes[leader].server.abort();
    let survivors: Vec<&TestNode> = nodes
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != leader)
        .map(|(_, node)| node)
        .collect();
    let deadline = Instant::now() + Duration::from_secs(15);
    let new_leader = loop {
        let elected = survivors.iter().find(|node| {
            let status = node.handle.status();
            status.leader == Some(status.id)
        });
        if let Some(node) = elected {
            break *node;
        }
        assert!(Instant::now() < deadline, "no new leader elected");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_ne!(new_leader.handle.status().id, leader_id);
    assert_eq!(claim(new_leader, "a").await, JtiClaim::Replayed);
    for node in survivors {
        assert_eq!(claim(node, "a").await, JtiClaim::Replayed);
    }

    for node in &nodes {
        let _ = node.handle.shutdown().await;
        node.server.abort();
    }
}
