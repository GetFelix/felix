use felix_wire::{InspectedAssignment, InspectedRaft, ShardInspection};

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

fn raft_view(node: &str, role: &str, term: u64, leader: Option<&str>) -> ShardInspection {
    let mut v = view(node, role == "leader", node);
    v.raft = Some(InspectedRaft {
        role: role.to_string(),
        term,
        leader: leader.map(str::to_string),
        last_index: None,
        committed: None,
        voters: Vec::new(),
        stopped: None,
    });
    v
}

#[test]
fn a_deposed_leader_at_a_lower_term_does_not_count() {
    // a still says leader at term 3; b leads at term 4 and is the placed broker.
    let views = [
        raft_view("a", "leader", 3, Some("a")),
        raft_view("b", "leader", 4, Some("b")),
    ];
    assert_eq!(classify(Some("b"), &views), Serving::Placed);
    // The stale one is not the placed broker and must not make b read as elsewhere.
    assert_eq!(classify(Some("a"), &views), Serving::Elsewhere);
}

#[test]
fn a_term_whose_leader_has_not_named_itself_serves_nobody() {
    // c has moved on to term 5 and follows nobody yet; a's term-3 leadership is stale.
    let views = [
        raft_view("a", "leader", 3, Some("a")),
        raft_view("c", "follower", 5, None),
    ];
    assert_eq!(classify(Some("a"), &views), Serving::Nobody);
    // A leader view that names someone else is not self-naming.
    let views = [raft_view("a", "leader", 3, Some("b"))];
    assert_eq!(classify(Some("a"), &views), Serving::Nobody);
}

#[test]
fn the_placed_leader_counts_wherever_it_sits_in_broker_order() {
    let views = [
        raft_view("a", "follower", 4, Some("c")),
        raft_view("b", "follower", 4, Some("c")),
        raft_view("c", "leader", 4, Some("c")),
    ];
    assert_eq!(classify(Some("c"), &views), Serving::Placed);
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
fn a_tally_counts_only_the_shards_a_broker_answered_for() {
    // A census that reached no broker has a total of 0, which the gate fails.
    assert_eq!(
        tally(&HashMap::new(), &[vec![None; 3]], 3),
        Tally::default()
    );
    assert_eq!(tally(&HashMap::new(), &[], 3), Tally::default());
    // One broker answered for shard 1 only.
    let answers = vec![vec![None, Some(view("a", false, "a")), None]];
    assert_eq!(
        tally(&HashMap::new(), &answers, 3),
        Tally {
            total: 1,
            serving: 0,
            placed: 0
        }
    );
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
    // Shard 0 is served by a, placed on b. Shard 1 is served by b, placed on a. Shard 2 was not answered.
    assert_eq!(
        tally(&owners, &[a, b], 3),
        Tally {
            total: 2,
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
            total: 1,
            serving: 1,
            placed: 1
        }
    );
}
