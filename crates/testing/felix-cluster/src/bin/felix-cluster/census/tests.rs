use felix_wire::{InspectedAssignment, ShardInspection};

use std::collections::HashMap;

use super::*;

fn view(node: &str, serving: bool, leader: &str) -> ShardInspection {
    ShardInspection {
        node_id: node.to_string(),
        shards: 1,
        role: if serving { "leader" } else { "follower" }.to_string(),
        phase: "active".to_string(),
        serving,
        reason: None,
        detail: None,
        generation: Some(1),
        assignment: Some(InspectedAssignment {
            generation: 1,
            leader: leader.to_string(),
            replicas: Vec::new(),
            draining: false,
            successor: None,
        }),
        fence: None,
        lease: None,
        tail: None,
        committed: None,
        accepted_generation: None,
        replicas: Vec::new(),
        raft: None,
    }
}

#[test]
fn a_shard_served_by_its_assigned_leader_is_placed() {
    let views = [view("a", false, "b"), view("b", true, "b")];
    assert_eq!(classify(Some("b"), &views), Serving::Placed);
}

#[test]
fn a_shard_served_by_another_broker_counts_as_available_only() {
    // Raft's first leader before the hand-over to the placed broker.
    let views = [view("a", true, "b"), view("b", false, "b")];
    assert_eq!(classify(Some("b"), &views), Serving::Elsewhere);
}

#[test]
fn a_shard_nobody_serves_is_not_available() {
    let views = [view("a", false, "b"), view("b", false, "b")];
    assert_eq!(classify(Some("b"), &views), Serving::Nobody);
    assert_eq!(classify(Some("b"), &[]), Serving::Nobody);
}

#[test]
fn a_tally_counts_the_shards_it_was_asked_about_even_when_no_broker_answered() {
    // Three shards, one broker that answered nothing: nothing is serving, and the total
    // stays three so a sweep of zero cannot read as "all of them".
    let answers = vec![vec![None; 3]];
    assert_eq!(
        tally(&HashMap::new(), &answers, 3),
        Tally {
            total: 3,
            serving: 0,
            placed: 0
        }
    );
    assert_eq!(tally(&HashMap::new(), &[], 3).total, 3);
}

#[test]
fn a_tally_separates_available_from_placed() {
    let owners: HashMap<u32, String> = [
        (0, "b".to_string()),
        (1, "a".to_string()),
        (2, "a".to_string()),
    ]
    .into();
    let a = vec![
        Some(view("a", true, "b")),
        Some(view("a", false, "a")),
        None,
    ];
    let b = vec![
        Some(view("b", false, "b")),
        Some(view("b", true, "a")),
        None,
    ];
    // Shard 0 is served by a, placed on b. Shard 1 is served by b, placed on a. Shard 2 by nobody.
    assert_eq!(
        tally(&owners, &[a, b], 3),
        Tally {
            total: 3,
            serving: 2,
            placed: 0
        }
    );
    // Once the hand-over lands shard 0 is served by b, its placed broker.
    let a = vec![Some(view("a", false, "b")), None, None];
    let b = vec![Some(view("b", true, "b")), None, None];
    assert_eq!(
        tally(&owners, &[a, b], 3),
        Tally {
            total: 3,
            serving: 1,
            placed: 1
        }
    );
}
