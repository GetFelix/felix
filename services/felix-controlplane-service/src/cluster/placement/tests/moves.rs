//! Planned moves: how many run at once, when a placed cluster needs none,
//! and what a drain does with nowhere to go.
use super::*;

fn one_shard(leader: &str, replicas: &[&str]) -> ShardAssignment {
    assigned("orders", leader, replicas)
}

fn only_decision(plan: &Plan) -> &Decision {
    assert_eq!(plan.shards.len(), 1);
    &plan.shards[0].decision
}

fn draining_cluster() -> Vec<Node> {
    vec![
        node("broker-a", NodeLifecycle::Draining, None),
        node("broker-b", NodeLifecycle::Live, None),
    ]
}

/// A fresh cluster is placed with leaders spread, so it never needs a move
/// to get there -- however the hash falls, and however many roles each node
/// holds. Replication factor equal to the node count is the case that used
/// to slip through: every node held a role for every shard, so the role
/// bound was met with every leader on one node.
#[test]
fn fresh_placement_needs_no_rebalance() {
    for (shards, nodes, rf) in [(4, 3, 3), (6, 2, 2), (5, 3, 1), (12, 4, 3), (7, 3, 2)] {
        let streams = vec![replicated_stream("orders", shards, rf)];
        let ids: Vec<String> = (0..nodes).map(|i| format!("broker-{i}")).collect();
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        let nodes = live(&ids);
        let plan = plan(&streams, &[], &nodes, &[], &NothingCaughtUp);
        let placed: Vec<ShardAssignment> = plan
            .to_place()
            .map(|(key, leader, replicas)| assignment_for(key, leader, replicas.to_vec()))
            .collect();
        assert_eq!(placed.len() as u32, shards);

        let again = super::plan(&streams, &[], &nodes, &placed, &NothingCaughtUp);
        assert_eq!(
            again.moves().count(),
            0,
            "{shards} shards over {} nodes at rf {rf} were placed unevenly: {:?}",
            nodes.len(),
            placed.iter().map(|a| a.leader.as_str()).collect::<Vec<_>>()
        );
        assert_eq!(again.kept() as u32, shards);
    }
}

/// One shard over is not an imbalance worth a move: the share is a ceiling,
/// and five shards on two nodes is three and two.
#[test]
fn a_cluster_within_one_of_balanced_is_left_alone() {
    let streams = vec![stream("orders", 5)];
    let nodes = live(&["broker-a", "broker-b"]);
    let existing: Vec<ShardAssignment> = (0..5)
        .map(|shard| {
            pinned(
                "orders",
                shard,
                if shard < 3 { "broker-a" } else { "broker-b" },
            )
        })
        .collect();

    let plan = plan(&streams, &[], &nodes, &existing, &NothingCaughtUp);
    assert_eq!(plan.kept(), 5);
    assert_eq!(plan.moves().count(), 0);
}

/// An ephemeral stream has no log to hand off, so a draining node's shard
/// of one is simply reassigned, as it always was.
#[test]
fn an_ephemeral_stream_is_reassigned_rather_than_moved() {
    let mut ephemeral = stream("orders", 1);
    ephemeral.durable = false;
    let existing = vec![one_shard("broker-a", &[])];

    let plan = plan(
        &[ephemeral],
        &[],
        &draining_cluster(),
        &existing,
        &NothingCaughtUp,
    );
    assert_eq!(
        only_decision(&plan),
        &Decision::Place("broker-b".to_string(), Vec::new())
    );
}

/// A draining node with nowhere to send its shards waits, and says so.
#[test]
fn a_drain_with_no_destination_waits() {
    let streams = vec![stream("orders", 1)];
    let nodes = vec![node("broker-a", NodeLifecycle::Draining, None)];
    let existing = vec![one_shard("broker-a", &[])];

    let plan = plan(&streams, &[], &nodes, &existing, &NothingCaughtUp);
    assert_eq!(
        only_decision(&plan),
        &Decision::Waiting(Blocked::NoDestination)
    );
}
