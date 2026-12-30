use std::time::Duration;

use felix_router::{NodeRef, Route};

use super::*;

const ME: &str = "broker-a";

fn node(node_id: &str) -> NodeRef {
    NodeRef {
        node_id: node_id.to_string(),
        advertise_addr: "127.0.0.1:7000".parse().unwrap(),
        region: "local".to_string(),
        live: true,
    }
}

fn route(leader: &str, generation: u64) -> Route {
    Route {
        leader: node(leader),
        replicas: vec![node("broker-a"), node("broker-b"), node("broker-c")],
        generation,
        draining: false,
        successor: None,
        incarnation: 0,
        fence_storage_ids: None,
        member_storage_ids: None,
        pending: None,
        readmitted: Default::default(),
    }
}

/// A broker in a cluster whose routes name it the shard's leader at generation 42.
fn leading() -> Observed {
    Observed {
        node_id: Some(ME.to_string()),
        shards: 4,
        route: Some(route(ME, 42)),
        lease: Some(Lease {
            valid: true,
            remaining: Duration::from_millis(7100),
        }),
        ..Observed::default()
    }
}

fn why(view: &ShardInspection) -> (bool, Option<&str>) {
    (view.serving, view.reason.as_deref())
}

/// A group serves a shard it leads, so a leader by routes alone has not
/// opened it here yet.
#[test]
fn a_leader_by_routes_with_no_group_has_not_opened_the_shard() {
    let view = build(leading());
    assert_eq!(why(&view), (false, Some("opening")));
    assert_eq!(view.role, "leader");
    assert_eq!(view.phase, "unassigned");
    assert!(view.detail.is_some());
    assert_eq!(
        view.lease,
        Some(InspectedLease {
            held: true,
            remaining_ms: 7100
        })
    );
    let assignment = view.assignment.expect("assignment");
    assert_eq!(assignment.replicas, ["broker-b", "broker-c"]);
}

#[test]
fn a_follower_or_a_stranger_is_not_assigned_here() {
    let mut follower = leading();
    follower.route = Some(route("broker-b", 42));
    follower.committed = Some(10);
    let view = build(follower);
    assert_eq!(view.role, "follower");
    assert_eq!(why(&view), (false, Some("not_assigned_here")));
    assert_eq!(
        view.detail.as_deref(),
        Some("broker-b leads it at generation 42")
    );
    // Only a leader's mark is a commit mark.
    assert_eq!(view.committed, None);

    let mut stranger = leading();
    stranger.route = None;
    let view = build(stranger);
    assert_eq!(view.role, "none");
    assert_eq!(why(&view), (false, Some("not_assigned_here")));
}

#[test]
fn a_single_broker_leads_what_it_knows() {
    let known = build(Observed {
        shards: 1,
        ..Observed::default()
    });
    assert_eq!(
        (known.role.as_str(), known.serving, known.reason),
        ("leader", true, None)
    );
    let unknown = build(Observed::default());
    assert_eq!(why(&unknown), (false, Some("not_assigned_here")));
}

fn raft_member(role: &str, leader: &str) -> felix_wire::InspectedRaft {
    felix_wire::InspectedRaft {
        role: role.to_string(),
        term: 3,
        leader: Some(leader.to_string()),
        last_index: Some(9),
        committed: Some(9),
        voters: Vec::new(),
        stopped: None,
    }
}

/// A Raft shard's group elects its leader, so the route placement last
/// published can name another broker, or none yet.
#[test]
fn a_raft_member_reports_the_role_its_group_gave_it() {
    let elected = |role, route| {
        build(Observed {
            node_id: Some(ME.to_string()),
            shards: 4,
            route,
            raft: Some(raft_member(
                role,
                if role == "leader" { ME } else { "broker-b" },
            )),
            ..Observed::default()
        })
    };
    for route in [None, Some(route("broker-b", 7))] {
        let leader = elected("leader", route.clone());
        assert_eq!(
            (leader.role.as_str(), leader.phase.as_str(), why(&leader)),
            ("leader", "active", (true, None))
        );
        let follower = elected("follower", route);
        assert_eq!(follower.role, "follower");
        assert_eq!(why(&follower), (false, Some("not_assigned_here")));
        assert_eq!(
            follower.detail.as_deref(),
            Some("broker-b leads it at term 3")
        );
    }
}

/// **A copy that could not be opened is `failed`, with the error**, whether
/// this broker was to lead the shard or to follow.
#[test]
fn a_copy_that_could_not_open_is_failed_with_its_error() {
    for (leader, role) in [(ME, "leader"), ("broker-b", "follower")] {
        let view = build(Observed {
            route: Some(route(leader, 42)),
            open_failure: Some("frame checksum mismatch".to_string()),
            ..leading()
        });
        assert_eq!((view.role.as_str(), view.phase.as_str()), (role, "failed"));
        assert_eq!(why(&view), (false, Some("failed")));
        assert_eq!(view.detail.as_deref(), Some("frame checksum mismatch"));
    }
}

/// A stopped copy's detail carries the term and the error.
#[test]
fn a_stopped_copy_says_why_it_stopped() {
    let mut raft = raft_member("stopped", "broker-b");
    raft.leader = None;
    raft.stopped = Some(felix_wire::InspectedStop {
        term: 3,
        error: "fsync failure".to_string(),
    });
    let view = build(Observed {
        raft: Some(raft),
        ..leading()
    });
    assert_eq!(view.role, "none");
    assert_eq!(
        view.detail.as_deref(),
        Some("a storage error stopped this broker's copy at term 3: fsync failure")
    );
}

/// **A Raft leader lists the members its group replicates to**, which no
/// replication board holds, and a follower lists none.
#[test]
fn a_raft_leader_reports_its_groups_members() {
    let member = |node: &str, state: &str| felix_wire::InspectedReplica {
        node_id: node.to_string(),
        role: "follower".to_string(),
        next_offset: None,
        lag: None,
        fence: None,
        state: state.to_string(),
        halted: None,
    };
    let members = vec![
        member("broker-b", "shipping"),
        member("broker-c", "stalled"),
    ];
    let observed = |role: &str| Observed {
        node_id: Some(ME.to_string()),
        shards: 1,
        route: Some(route(ME, 0)),
        raft: Some(raft_member(role, ME)),
        raft_replicas: (role == "leader").then(|| members.clone()),
        ..Observed::default()
    };
    assert_eq!(build(observed("leader")).replicas, members);
    assert!(build(observed("follower")).replicas.is_empty());
}

/// **A Raft shard's leader reports its log's tail.** The log is opened at the
/// shard's incarnation, which the unversioned lookup does not find.
#[tokio::test]
async fn a_raft_leader_reports_its_tail() {
    use std::sync::Arc;

    use crate::config::BrokerConfig;
    use crate::serving::quic::ClusterContext;
    use crate::serving::quic::handlers::publish::build_publish_context;
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let at = fixture::write_batch(&shards, &orders, 1, 0, b"one").await;
    let publish_ctx = build_publish_context(
        Arc::clone(&broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: Arc::new(fixture::engine(&shards)),
            ..ClusterContext::default()
        },
    );

    let view = inspect(&broker, &publish_ctx, &orders).await;
    assert!(view.tail.is_some_and(|tail| tail > at), "{:?}", view.tail);
    assert!(
        view.committed.is_some_and(|committed| committed >= at),
        "{:?}",
        view.committed
    );
    EngineShards::shutdown(&*shards).await;
}

/// **A Raft shard reports its placement `assignment` in `shard_inspect` (#4004).**
/// Durable shards are taken out of the routing table, so `ingress.route` is
/// `None`; `inspect` reads the retained engine placement instead.
#[tokio::test]
async fn a_raft_shard_reports_its_placement_assignment() {
    use std::sync::Arc;

    use crate::config::BrokerConfig;
    use crate::serving::quic::ClusterContext;
    use crate::serving::quic::handlers::publish::build_publish_context;
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let mut assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    assigned.generation = 7;
    assigned.replicas = vec!["broker-b".to_string(), "broker-c".to_string()];
    assigned.state = "draining".to_string();
    assigned.successor = Some("broker-d".to_string());
    let mut fed = felix_common::random::HashMap::default();
    fed.insert(orders.clone(), assigned);
    let taken = shards.take(&mut fed).await;
    assert_eq!(taken.len(), 1);

    let ingress = fixture::ingress(&shards);
    assert!(ingress.route(&orders).is_none());
    assert!(ingress.replicated(&orders));

    let engine = crate::shards::routing::StreamEngine::new(Some(ingress));
    engine.set_raft(Arc::clone(&shards));
    let publish_ctx = build_publish_context(
        Arc::clone(&broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: Arc::new(engine),
            ..ClusterContext::default()
        },
    );

    let view = inspect(&broker, &publish_ctx, &orders).await;
    assert_eq!(
        view.assignment,
        Some(felix_wire::InspectedAssignment {
            generation: 7,
            leader: "broker-a".to_string(),
            replicas: vec!["broker-b".to_string(), "broker-c".to_string()],
            draining: true,
            successor: Some("broker-d".to_string()),
        })
    );
    EngineShards::shutdown(&*shards).await;
}
