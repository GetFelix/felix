//! Where requests go while a move outside the set brings a new broker in
//! (#3011).

use crate::shards::watch::RaftVoters;

use super::*;

fn voters_on(brokers: &[&str]) -> RaftVoters {
    RaftVoters {
        incarnation: INCARNATION,
        epoch: 0,
        index: 0,
        members: brokers
            .iter()
            .enumerate()
            .map(|(copy, broker)| (broker.to_string(), copy as u64 + 1))
            .collect(),
        starts: Default::default(),
    }
}

fn placed(leader: &str, voters: &[&str]) -> Placed {
    Placed {
        leader: leader.to_string(),
        voters: voters.iter().map(|broker| broker.to_string()).collect(),
        incarnation: INCARNATION,
        ..Placed::default()
    }
}

fn live(addr: SocketAddr) -> NodeAt {
    NodeAt { addr, live: true }
}

/// **A move's destination with no member sends requests to a voter, not
/// "not ready".** Placement names broker-a leader before the group has added
/// it; broker-b and broker-c are the voters its leader reported.
#[tokio::test]
async fn a_destination_with_no_member_forwards_to_a_reported_voter() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = held_shards(&broker);
    let orders = key("orders", 0);
    let mut moved = assigned(orders.clone(), INCARNATION);
    moved.replicas = vec!["broker-b".to_string(), "broker-c".to_string()];
    moved.raft_voters = Some(voters_on(&["broker-b", "broker-c"]));
    shards.take(&mut assignments([moved.clone()])).await;
    assert!(shards.shard_for(&orders).is_none());
    let addr: SocketAddr = "127.0.0.1:7000".parse().expect("addr");
    match shards.dispatch(&orders, &|_| Some(live(addr))) {
        Some(Dispatch::Forward { node_id, .. }) => assert_eq!(node_id, "broker-b"),
        other => panic!("expected a forward to broker-b, got {other:?}"),
    }

    // Another incarnation's voters say nothing about this group.
    moved.raft_voters = Some(RaftVoters {
        incarnation: INCARNATION + 1,
        ..voters_on(&["broker-b"])
    });
    shards.take(&mut assignments([moved])).await;
    assert!(matches!(
        shards.dispatch(&orders, &|_| Some(live(addr))),
        Some(Dispatch::Unavailable(Reason::NotReady))
    ));
    shards.shutdown().await;
}

/// **Every broker skips a placed leader the group does not hold yet.** A
/// voter placed here whose member is still opening is the one that will
/// serve, so it alone answers not ready.
#[test]
fn routes_skip_a_placed_leader_that_is_not_a_voter() {
    // Before any report: placement's leader, as before.
    assert_eq!(
        placed("broker-a", &[]).route("broker-b", &|_| true),
        Some("broker-a")
    );
    assert_eq!(placed("broker-a", &[]).route("broker-a", &|_| true), None);
    assert_eq!(placed("", &[]).route("broker-a", &|_| true), None);
    // A voter leads in placement: everyone else goes there.
    let settled = placed("broker-b", &["broker-b", "broker-c"]);
    assert_eq!(settled.route("broker-d", &|_| true), Some("broker-b"));
    assert_eq!(settled.route("broker-c", &|_| true), Some("broker-b"));
    assert_eq!(settled.route("broker-b", &|_| true), None);
    // Mid move: broker-a is named but holds no voter yet.
    let moving = placed("broker-a", &["broker-b", "broker-c"]);
    assert_eq!(moving.route("broker-d", &|_| true), Some("broker-b"));
    assert_eq!(moving.route("broker-a", &|_| true), Some("broker-b"));
    assert_eq!(moving.route("broker-b", &|_| true), Some("broker-c"));
}

/// **Mid move, a voter the cluster reports down is not named while another is
/// up.** The refusal a client gets for a broker that is down does not send it
/// to another broker, so it would stay on this one.
#[test]
fn routes_prefer_a_live_voter_mid_move() {
    let moving = placed("broker-a", &["broker-b", "broker-c"]);
    let b_down = |broker: &str| broker != "broker-b";
    assert_eq!(moving.route("broker-d", &b_down), Some("broker-c"));
    assert_eq!(moving.route("broker-a", &b_down), Some("broker-c"));
    // No voter is up: still a voter, never the destination.
    assert_eq!(moving.route("broker-d", &|_| false), Some("broker-b"));
    // Placement's leader votes, so it is the answer whatever its state.
    let settled = placed("broker-b", &["broker-b", "broker-c"]);
    assert_eq!(settled.route("broker-d", &b_down), Some("broker-b"));
}

/// **A member that was elected here but is not leading yet answers not
/// ready, though the voter report still names others.** Forwarding would
/// bounce between it and the voter that knows it leads.
#[tokio::test]
async fn an_elected_member_not_leading_yet_does_not_forward() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    shards.stall_leading(true);
    shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    until("the member leads", || {
        shards
            .runtime
            .status(&orders)
            .is_some_and(|status| status.role == Role::Leader)
    })
    .await;
    assert_eq!(shards.leading(&orders), None);
    shards.placed.lock().insert(
        orders.clone(),
        placed("broker-a", &["broker-b", "broker-c"]),
    );
    assert_eq!(
        shards.dispatch(&orders, &node_of),
        Some(Dispatch::Unavailable(Reason::NotReady))
    );
    EngineShards::shutdown(&*shards).await;
}

/// **A member that knows no leader and is not a reported voter forwards to
/// one.** Its peers are absent, so it never hears a leader.
#[tokio::test]
async fn a_non_voter_member_with_no_leader_forwards_to_a_voter() {
    let net = Arc::new(Loopback::default());
    let member = Member::start_with(
        &net,
        "broker-a",
        INCARNATION,
        ConsistencyLevel::Quorum,
        FsyncMode::None,
        false,
    )
    .await;
    let orders = key("orders", 0);
    member.shards.take(&mut assignments([replicated()])).await;
    until("the member opens", || member.shards.runtime.holds(&orders)).await;
    assert!(
        member
            .shards
            .runtime
            .status(&orders)
            .is_some_and(|status| status.leader_hint.is_none())
    );
    member.shards.placed.lock().insert(
        orders.clone(),
        placed("broker-a", &["broker-b", "broker-c"]),
    );
    match member.shards.dispatch(&orders, &node_of) {
        Some(Dispatch::Forward { node_id, .. }) => assert_eq!(node_id, "broker-b"),
        other => panic!("expected a forward to broker-b, got {other:?}"),
    }
    stop(&[member]).await;
}

/// **Voters reported for another epoch count for nothing.**
#[test]
fn placement_ignores_voters_from_another_epoch() {
    let mut moved = assigned(key("orders", 0), INCARNATION);
    moved.raft_voters = Some(voters_on(&["broker-b"]));
    assert_eq!(Placed::of(&moved).voters.len(), 1);
    moved.raft_voters = Some(RaftVoters {
        epoch: 1,
        ..voters_on(&["broker-b"])
    });
    assert!(Placed::of(&moved).voters.is_empty());
    moved.raft_voters = Some(RaftVoters {
        incarnation: INCARNATION + 1,
        ..voters_on(&["broker-b"])
    });
    assert!(Placed::of(&moved).voters.is_empty());
}

/// Delete `orders` on every member and form its group again at `incarnation`.
async fn created_again(members: &[Member], incarnation: u64) -> usize {
    for member in members {
        member
            .broker
            .delete_stream_through("t1", "ns", "orders", incarnation - 1)
            .await
            .expect("delete");
        let orders = StreamMetadata {
            durable: true,
            incarnation,
            replication_factor: Some(3),
            consistency: ConsistencyLevel::Quorum,
            ..StreamMetadata::default()
        };
        member
            .broker
            .register_stream("t1", "ns", "orders", orders)
            .await
            .expect("orders");
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    let again = ShardAssignment {
        incarnation,
        ..replicated()
    };
    form_on(&all, again).await;
    served(members).await
}

/// **A forward to a leader outside placement names the stream created
/// again, whether the leader was heard or read off the voters.** With the
/// deleted stream's incarnation, or none, the owner could not tell the two
/// streams apart (#3998). The address comes with it, for a follower and for
/// a member the move removed (#3992).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forward_outside_placement_names_the_stream_created_again() {
    const AGAIN: u64 = INCARNATION + 1;
    let (net, members, _) = trio().await;
    let leader = created_again(&members, AGAIN).await;
    let orders = key("orders", 0);
    let follower = &members[(leader + 1) % 3];
    let other = &members[(leader + 2) % 3];
    let leader = &members[leader];
    let to_leader = |generation| {
        Some(Dispatch::Forward {
            node_id: leader.name.to_string(),
            advertise_addr: addr_of(leader.name).expect("addr"),
            generation,
            incarnation: AGAIN,
        })
    };

    // Placement leaves the leader out; the follower still hears it.
    let mut moved = ShardAssignment {
        incarnation: AGAIN,
        ..replicated()
    };
    moved.leader = other.name.to_string();
    moved.replicas = vec![follower.name.to_string(), other.name.to_string()];
    follower
        .shards
        .take(&mut assignments([moved.clone()]))
        .await;
    let term = leader.shards.leading(&orders).expect("term");
    until("the follower forwards to the leader it hears", || {
        follower.shards.dispatch(&orders, &node_of) == to_leader(term)
    })
    .await;

    // Removed, and told nothing more by the group: it goes by the voters.
    isolate(&net, follower.name);
    until("the removed member hears no leader", || {
        follower.shards.runtime.hears_leader(&orders) == Some(false)
    })
    .await;
    moved.leader = "broker-d".to_string();
    moved.replicas = vec!["broker-d".to_string(), other.name.to_string()];
    moved.raft_voters = Some(RaftVoters {
        incarnation: AGAIN,
        ..voters_on(&[leader.name])
    });
    follower
        .shards
        .take(&mut assignments([moved.clone()]))
        .await;
    assert!(EngineShards::placed_elsewhere(&*follower.shards, &orders));
    assert_eq!(follower.shards.dispatch(&orders, &node_of), to_leader(0));

    // The deleted stream's voters do not route the new one.
    moved.raft_voters = Some(voters_on(&[leader.name]));
    follower.shards.take(&mut assignments([moved])).await;
    assert_eq!(
        follower.shards.dispatch(&orders, &node_of),
        Some(Dispatch::Unavailable(Reason::OwnerUnavailable(
            "broker-d".to_string()
        )))
    );
    stop(&members).await;
}
