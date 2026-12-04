//! An in-memory shard has one owner and no log: placed by `choose`, placed
//! again in the same pass once its owner cannot keep it, at a new generation.
use std::sync::Arc;

use felix_router::RegionRouter;

use super::reconciler::cluster;
use super::*;
use crate::store::ControlPlaneStore;

fn policies() -> [MovePolicy; 1] {
    [MovePolicy::default()]
}

fn in_memory(name: &str, shards: u32, replication_factor: u32) -> Stream {
    Stream {
        durable: false,
        ..replicated_stream(name, shards, replication_factor)
    }
}

fn decision_of<'a>(plan: &'a Plan, name: &str) -> &'a Decision {
    &plan
        .shards
        .iter()
        .find(|shard| shard.key.stream == name)
        .expect("planned")
        .decision
}

/// Applies a plan's placements as the store would, each at the next
/// generation.
fn apply(existing: &[ShardAssignment], plan: &Plan) -> Vec<ShardAssignment> {
    let mut next: Vec<ShardAssignment> = existing.to_vec();
    for (key, leader, replicas) in plan.to_place() {
        let generation = existing
            .iter()
            .find(|a| &a.key == key)
            .map_or(1, |a| a.generation + 1);
        next.retain(|a| &a.key != key);
        next.push(ShardAssignment {
            generation,
            ..assignment_for(key, leader, replicas.to_vec())
        });
    }
    next
}

/// **A new shard gets one owner and no followers**, whatever factor the
/// stream was created with: nothing replicates an in-memory shard.
#[test]
fn a_new_in_memory_shard_gets_one_owner_and_no_followers() {
    let streams = vec![in_memory("ticks", 1, 3)];
    let nodes = live(&["broker-a", "broker-b", "broker-c"]);
    for policy in policies() {
        let plan = plan_with(&streams, &[], &nodes, &[], &NothingCaughtUp, policy.clone());
        match &plan.shards[0].decision {
            Decision::Place(owner, followers) => {
                assert!(nodes.iter().any(|n| &n.node_id == owner));
                assert!(followers.is_empty(), "{followers:?}");
            }
            other => panic!("expected a placement, got {other:?}"),
        }
        // Not reported short of copies it never gets.
        let existing = apply(&[], &plan);
        let again = plan_with(&streams, &[], &nodes, &existing, &NothingCaughtUp, policy);
        assert!(again.under_replicated.is_empty(), "{again:?}");
        assert_eq!(again.missing_copies, 0);
    }
}

/// **A live owner keeps its shard.**
#[test]
fn a_live_owner_keeps_its_shard() {
    let streams = vec![in_memory("ticks", 1, 3)];
    let nodes = live(&["broker-a", "broker-b", "broker-c"]);
    let existing = vec![assigned("ticks", "broker-a", &["broker-b", "broker-c"])];
    for policy in policies() {
        let plan = plan_with(&streams, &[], &nodes, &existing, &AsOf(NOW), policy);
        assert_eq!(plan.shards[0].decision, Decision::Kept, "{plan:?}");
    }
}

/// **An owner that is down, gone or deregistered past its lease is replaced
/// in the same pass**, with or without a clock. Its lease has run out, so
/// nothing waits on it.
#[test]
fn a_lost_owner_is_replaced_in_the_same_pass() {
    let streams = vec![in_memory("ticks", 1, 1)];
    let existing = vec![assigned("ticks", "broker-a", &[])];
    for lifecycle in [Some(NodeLifecycle::Down), Some(NodeLifecycle::Left), None] {
        let mut nodes = live(&["broker-b"]);
        if let Some(lifecycle) = lifecycle {
            nodes.push(node("broker-a", lifecycle, None));
        }
        for policy in policies() {
            for caught_up in [&NothingCaughtUp as &dyn CaughtUp, &AsOf(NOW)] {
                let plan = plan_with(&streams, &[], &nodes, &existing, caught_up, policy.clone());
                assert_eq!(
                    plan.shards[0].decision,
                    Decision::Place("broker-b".to_string(), Vec::new()),
                    "{lifecycle:?}",
                );
            }
        }
    }
}

/// **An owner on an internal node, or outside the stream's region, is
/// released the way a draining one is**, and only to a node the stream may
/// use. With none, the shard says why and stays where it is.
#[test]
fn an_owner_that_may_not_hold_the_shard_is_replaced_within_its_region() {
    let homed = Stream {
        region: Some("eu".to_string()),
        ..in_memory("ticks", 1, 1)
    };
    let region = |id: &str, region: &str| {
        let mut n = node(id, NodeLifecycle::Live, None);
        n.spec.region = region.to_string();
        n
    };
    let regions = MovePolicy {
        regions: Arc::new(RegionRouter::new(String::new())),
        ..MovePolicy::default()
    };
    let existing = vec![assigned("ticks", "us-1", &[])];

    let nodes = vec![
        region("us-1", "us"),
        region("us-2", "us"),
        region("eu-1", "eu"),
    ];
    let plan = plan_with(
        std::slice::from_ref(&homed),
        &[],
        &nodes,
        &existing,
        &NothingCaughtUp,
        regions.clone(),
    );
    assert_eq!(
        released_to(&plan.shards[0].decision),
        Some(("us-1", "eu-1"))
    );

    let nodes = vec![region("us-1", "us"), region("us-2", "us")];
    let plan = plan_with(&[homed], &[], &nodes, &existing, &NothingCaughtUp, regions);
    assert_eq!(
        plan.shards[0].decision,
        Decision::Unplaceable(Unplaceable::NoNodeInRegion {
            region: "eu".to_string()
        })
    );

    let mut nodes = live(&["broker-a", "broker-b"]);
    nodes[0].spec.labels.insert(
        felix_common::membership::NODE_ROLE_LABEL.to_string(),
        felix_common::membership::NODE_ROLE_INTERNAL.to_string(),
    );
    let existing = vec![assigned("ticks", "broker-a", &[])];
    for policy in policies() {
        let plan = plan_with(
            &[in_memory("ticks", 1, 1)],
            &[],
            &nodes,
            &existing,
            &NothingCaughtUp,
            policy,
        );
        assert_eq!(
            released_to(&plan.shards[0].decision),
            Some(("broker-a", "broker-b"))
        );
    }
}

/// **A pause holds no replacement.** The owner is gone, so waiting would
/// leave the shard with nobody serving it. A live owner is not moved
/// either way.
#[test]
fn a_pause_does_not_hold_a_lost_owners_replacement() {
    let streams = vec![in_memory("ticks", 1, 1), in_memory("quotes", 1, 1)];
    let nodes = vec![
        node("broker-a", NodeLifecycle::Down, None),
        node("broker-b", NodeLifecycle::Live, None),
    ];
    let mut quotes = assigned("quotes", "broker-b", &[]);
    quotes.key.stream = "quotes".to_string();
    let existing = vec![assigned("ticks", "broker-a", &[]), quotes];
    for policy in policies() {
        let paused = MovePolicy {
            paused: true,
            ..policy
        };
        let plan = plan_with(&streams, &[], &nodes, &existing, &NothingCaughtUp, paused);
        assert_eq!(
            decision_of(&plan, "ticks"),
            &Decision::Place("broker-b".to_string(), Vec::new())
        );
        assert_eq!(decision_of(&plan, "quotes"), &Decision::Kept);
    }
}

/// **One copy is never short of a zone**, so zones neither move an owner
/// nor report it unspread, where a replicated durable shard is spread.
#[test]
fn zones_do_not_move_an_in_memory_owner() {
    let mut nodes = live(&["broker-a", "broker-b", "broker-c"]);
    for (node, zone) in nodes.iter_mut().zip(["z1", "z2", "z3"]) {
        node.spec.zone = Some(zone.to_string());
    }
    let streams = vec![in_memory("ticks", 3, 3)];
    for policy in policies() {
        let first = plan_with(&streams, &[], &nodes, &[], &NothingCaughtUp, policy.clone());
        assert!(first.unspread.is_empty(), "{first:?}");
        let existing = apply(&[], &first);
        let second = plan_with(&streams, &[], &nodes, &existing, &NothingCaughtUp, policy);
        assert_eq!(second.kept(), 3, "{second:?}");
        assert!(second.unspread.is_empty(), "{second:?}");
    }
}

/// **Passes fed their own decisions settle**: after the first placement and
/// after each owner loss, the next passes keep every shard where it is.
#[test]
fn repeated_passes_do_not_flap() {
    let streams = vec![in_memory("ticks", 8, 1), stream("orders", 4)];
    let mut nodes = live(&["broker-a", "broker-b", "broker-c"]);
    for policy in policies() {
        let mut existing = Vec::new();
        for lost in [None, Some(0), Some(1)] {
            if let Some(lost) = lost {
                nodes[lost].status.lifecycle = NodeLifecycle::Down;
            }
            let first = plan_with(
                &streams,
                &[],
                &nodes,
                &existing,
                &NothingCaughtUp,
                policy.clone(),
            );
            existing = apply(&existing, &first);
            for _ in 0..3 {
                let again = plan_with(
                    &streams,
                    &[],
                    &nodes,
                    &existing,
                    &NothingCaughtUp,
                    policy.clone(),
                );
                let ticks: Vec<&ShardPlan> = again
                    .shards
                    .iter()
                    .filter(|shard| shard.key.stream == "ticks")
                    .collect();
                assert!(
                    ticks.iter().all(|shard| shard.decision == Decision::Kept),
                    "{lost:?}: {ticks:?}"
                );
                existing = apply(&existing, &again);
            }
            let owners: BTreeSet<&str> = existing
                .iter()
                .filter(|a| a.key.stream == "ticks")
                .map(|a| a.leader.as_str())
                .collect();
            assert!(owners.iter().all(|owner| {
                nodes
                    .iter()
                    .any(|n| n.node_id == *owner && n.status.lifecycle == NodeLifecycle::Live)
            }));
        }
        for node in &mut nodes {
            node.status.lifecycle = NodeLifecycle::Live;
        }
    }
}

/// **A hybrid move left on an in-memory shard is ended in one write** that
/// names its live owner alone. A fenced one (`Draining`, with a successor)
/// reads as a release, which its owner now reports.
#[test]
fn a_hybrid_move_left_on_an_in_memory_shard_is_dropped() {
    let streams = vec![in_memory("ticks", 1, 1)];
    let nodes = live(&["broker-a", "broker-b"]);
    let mut staged = assigned("ticks", "broker-a", &["broker-b"]);
    staged.successor = Some("broker-b".to_string());
    for policy in policies() {
        let plan = plan_with(
            &streams,
            &[],
            &nodes,
            std::slice::from_ref(&staged),
            &NothingCaughtUp,
            policy,
        );
        assert_eq!(
            plan.shards[0].decision,
            Decision::Place("broker-a".to_string(), Vec::new())
        );
    }
    staged.state = ShardState::Draining;
    let plan = plan_with(
        &streams,
        &[],
        &nodes,
        std::slice::from_ref(&staged),
        &NothingCaughtUp,
        MovePolicy::default(),
    );
    assert_eq!(
        plan.shards[0].decision,
        Decision::Waiting(Blocked::LeaderStopping)
    );
}

/// **A live owner's shard is released, not placed elsewhere**: the owner is
/// named again `Draining` with its successor, and nothing more is written
/// while it is up. Once it is down the shard is placed at once, as any lost
/// owner's is; a successor that leaves meanwhile is chosen again.
#[test]
fn a_draining_owner_is_released_before_its_successor_is_named() {
    let streams = vec![in_memory("ticks", 1, 1)];
    let mut nodes = live(&["broker-a", "broker-b", "broker-c"]);
    nodes[0].status.lifecycle = NodeLifecycle::Draining;
    let existing = vec![assigned("ticks", "broker-a", &[])];
    let plan = plan_with(
        &streams,
        &[],
        &nodes,
        &existing,
        &AsOf(NOW),
        MovePolicy::default(),
    );
    let Decision::Move(MoveStep::OwnerReleased { from, to }, release) = &plan.shards[0].decision
    else {
        panic!("expected a release, got {plan:?}");
    };
    assert_eq!(from, "broker-a");
    assert_eq!(release.leader, "broker-a");
    assert_eq!(release.state, ShardState::Draining);
    assert_eq!(release.successor.as_ref(), Some(to));
    assert_eq!(release.replicas, vec![to.clone()]);

    let released = vec![release.clone()];
    let plan = plan_with(
        &streams,
        &[],
        &nodes,
        &released,
        &AsOf(NOW),
        MovePolicy::default(),
    );
    assert_eq!(
        plan.shards[0].decision,
        Decision::Waiting(Blocked::LeaderStopping)
    );

    // The successor drains too: released again, to the one broker left.
    let other = if to == "broker-b" {
        "broker-c"
    } else {
        "broker-b"
    };
    let mut moved_on = nodes.clone();
    for node in &mut moved_on {
        if node.node_id == *to {
            node.status.lifecycle = NodeLifecycle::Draining;
        }
    }
    let plan = plan_with(
        &streams,
        &[],
        &moved_on,
        &released,
        &AsOf(NOW),
        MovePolicy::default(),
    );
    assert_eq!(
        released_to(&plan.shards[0].decision),
        Some(("broker-a", other))
    );

    // The owner goes down: its lease is the fence now.
    nodes[0].status.lifecycle = NodeLifecycle::Down;
    let plan = plan_with(
        &streams,
        &[],
        &nodes,
        &released,
        &AsOf(NOW),
        MovePolicy::default(),
    );
    assert!(
        matches!(&plan.shards[0].decision, Decision::Place(owner, _) if owner != "broker-a"),
        "{plan:?}"
    );
}

/// **A release whose owner is live again and whose successor left goes back
/// to the owner**: nobody else opened it, so it simply serves again.
#[test]
fn a_release_with_no_successor_left_goes_back_to_a_live_owner() {
    let streams = vec![in_memory("ticks", 1, 1)];
    let mut nodes = live(&["broker-a", "broker-b"]);
    nodes[1].status.lifecycle = NodeLifecycle::Down;
    let mut release = assigned("ticks", "broker-a", &["broker-b"]);
    release.successor = Some("broker-b".to_string());
    release.state = ShardState::Draining;
    let plan = plan_with(
        &streams,
        &[],
        &nodes,
        &[release],
        &AsOf(NOW),
        MovePolicy::default(),
    );
    assert_eq!(
        plan.shards[0].decision,
        Decision::Place("broker-a".to_string(), Vec::new())
    );
}

/// **A durable shard never takes the in-memory step.** Its lost only copy
/// is waited for where an in-memory shard is replaced, and a Raft shard
/// keeps its own step.
#[test]
fn a_durable_shard_never_takes_the_in_memory_step() {
    let nodes = vec![
        node("broker-a", NodeLifecycle::Down, None),
        node("broker-b", NodeLifecycle::Live, None),
    ];
    let existing = vec![assigned("ticks", "broker-a", &[])];
    for policy in policies() {
        let durable = plan_with(
            &[stream("ticks", 1)],
            &[],
            &nodes,
            &existing,
            &NothingCaughtUp,
            policy.clone(),
        );
        // A Raft group with no live member keeps its leader named until one
        // is back.
        assert_eq!(durable.shards[0].decision, Decision::Kept);
    }

    // A Raft shard whose leader drains is renamed to a member, by its step.
    let streams = vec![replicated_stream("ticks", 1, 2)];
    let mut nodes = live(&["broker-a", "broker-b", "broker-c"]);
    nodes[0].status.lifecycle = NodeLifecycle::Draining;
    let existing = vec![assigned("ticks", "broker-a", &["broker-b"])];
    let raft = MovePolicy::default();
    let plan = plan_with(&streams, &[], &nodes, &existing, &NothingCaughtUp, raft);
    assert!(
        matches!(
            plan.shards[0].decision,
            Decision::Move(MoveStep::RaftLeader { .. }, _)
        ),
        "{plan:?}"
    );
}

/// **Every owner change is written at a higher generation**: a new owner
/// after a loss, and the release and the new owner after a drain.
#[tokio::test]
async fn every_owner_change_takes_a_new_generation() {
    let store = cluster(&["broker-a", "broker-b", "broker-c"]).await;
    store
        .create_stream(in_memory("ticks", 1, 1))
        .await
        .expect("stream");
    let policy = MovePolicy::default();
    reconcile_once(&store, &Default::default(), policy.clone()).await;
    let first = current(&store).await;

    store
        .set_node_lifecycle(&first.leader, NodeLifecycle::Down)
        .await
        .expect("down");
    reconcile_once(&store, &Default::default(), policy.clone()).await;
    let second = current(&store).await;
    assert_ne!(second.leader, first.leader);
    assert!(second.generation > first.generation, "{first:?} {second:?}");

    store
        .set_node_lifecycle(&second.leader, NodeLifecycle::Draining)
        .await
        .expect("drain");
    store.set_moves_paused(true).await.expect("pause");
    reconcile_once(&store, &Default::default(), policy.clone()).await;
    let released = current(&store).await;
    assert_eq!(released.leader, second.leader);
    assert_eq!(released.state, ShardState::Draining);
    assert!(released.generation > second.generation);
    let report = crate::api::types::ReleasedShard {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "ticks".to_string(),
        shard: 0,
        generation: released.generation,
    };
    let placed = place_released(&store, &second.leader, &[report])
        .await
        .expect("placed");
    assert_eq!(placed, 1);
    let third = current(&store).await;
    assert_ne!(third.leader, second.leader);
    assert_ne!(third.leader, first.leader);
    assert!(
        third.generation > released.generation,
        "{released:?} {third:?}"
    );

    // Nothing moves a live owner on the next pass.
    reconcile_once(&store, &Default::default(), policy).await;
    assert_eq!(current(&store).await.generation, third.generation);
}

/// **A shard its owner closed to move onto a memory group is named again at
/// the next generation**, on the same owner, so its new group never starts
/// empty under the generation the old path served. A report of an older
/// generation, or from another broker, changes nothing.
#[tokio::test]
async fn a_shard_closed_for_its_memory_group_is_named_again_at_a_new_generation() {
    let store = cluster(&["broker-a", "broker-b", "broker-c"]).await;
    store
        .create_stream(in_memory("ticks", 1, 1))
        .await
        .expect("stream");
    reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    let served = current(&store).await;
    let report = |generation| crate::api::types::ReleasedShard {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "ticks".to_string(),
        shard: 0,
        generation,
    };
    let other = ["broker-a", "broker-b", "broker-c"]
        .into_iter()
        .find(|node| *node != served.leader)
        .expect("another broker");
    let placed = place_released(&store, other, &[report(served.generation)])
        .await
        .expect("checked");
    assert_eq!(placed, 0, "another broker's report moved the shard");

    let placed = place_released(&store, &served.leader, &[report(served.generation)])
        .await
        .expect("placed");
    assert_eq!(placed, 1);
    let again = current(&store).await;
    assert_eq!(again.leader, served.leader);
    assert_ne!(again.state, ShardState::Draining);
    assert!(again.generation > served.generation, "{served:?} {again:?}");

    // The same report again is stale: one new generation, not one a beat.
    let placed = place_released(&store, &served.leader, &[report(served.generation)])
        .await
        .expect("checked");
    assert_eq!(placed, 0);
    assert_eq!(current(&store).await.generation, again.generation);
}

async fn current(store: &crate::store::memory::InMemoryStore) -> ShardAssignment {
    store
        .list_shard_assignments()
        .await
        .expect("list")
        .into_iter()
        .find(|a| a.key.stream == "ticks")
        .expect("placed")
}

/// **An operator's move releases the shard**: the owner is named again with
/// the destination as successor, which is named owner only on the owner's
/// report.
#[test]
fn an_operator_move_releases_an_in_memory_shard() {
    let streams = vec![in_memory("ticks", 1, 1)];
    let nodes = live(&["broker-a", "broker-b"]);
    let existing = vec![assigned("ticks", "broker-a", &[])];
    let catalog = Catalog {
        streams: &streams,
        caches: &[],
        nodes: &nodes,
        existing: &existing,
        caught_up: &AsOf(NOW),
        policy: MovePolicy::default(),
    };
    let step = start_move(&catalog, &existing[0].key, "broker-b").expect("moved");
    assert_eq!(
        step.step,
        MoveStep::OwnerReleased {
            from: "broker-a".to_string(),
            to: "broker-b".to_string(),
        }
    );
    assert_eq!(step.assignment.leader, "broker-a");
    assert_eq!(step.assignment.state, ShardState::Draining);
    assert_eq!(step.assignment.successor.as_deref(), Some("broker-b"));
    assert_eq!(
        step.assignment.move_reason,
        Some(crate::model::MoveReason::Operator)
    );
    assert_eq!(step.expected_generation, existing[0].generation);

    // Placement leaves it to the owner's report while the owner is live.
    let released = vec![step.assignment.clone()];
    let plan = plan_with(
        &streams,
        &[],
        &nodes,
        &released,
        &AsOf(NOW),
        MovePolicy::default(),
    );
    assert_eq!(
        plan.shards[0].decision,
        Decision::Waiting(Blocked::LeaderStopping)
    );
}

/// The owner and successor `decision` releases the shard between.
fn released_to(decision: &Decision) -> Option<(&str, &str)> {
    match decision {
        Decision::Move(MoveStep::OwnerReleased { from, to }, assignment) => {
            assert_eq!(assignment.successor.as_deref(), Some(to.as_str()));
            Some((from.as_str(), to.as_str()))
        }
        _ => None,
    }
}
