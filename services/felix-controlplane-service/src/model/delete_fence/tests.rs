//! When a delete's fence is complete.
use std::collections::{BTreeMap, BTreeSet};

use super::*;

fn of<'a>(
    incarnation: u64,
    assignments: impl IntoIterator<Item = &'a ShardAssignment>,
) -> Option<StreamDeleteFence> {
    StreamDeleteFence::of(
        ShardKind::Stream,
        &key(),
        incarnation,
        false,
        assignments,
        |_| Vec::new(),
    )
}

fn none() -> BTreeSet<String> {
    BTreeSet::new()
}
use crate::model::{RaftTarget, RaftVoters};
use crate::store::reform::tests::shard;

fn key() -> StreamKey {
    StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "payments".to_string(),
        stream: "orders".to_string(),
    }
}

fn members(nodes: &[&str]) -> BTreeMap<String, u64> {
    nodes.iter().map(|node| (node.to_string(), 1)).collect()
}

fn stopped(mut fence: StreamDeleteFence, nodes: &[&str]) -> StreamDeleteFence {
    fence.stopped = nodes.iter().map(|node| node.to_string()).collect();
    fence
}

#[test]
fn a_group_is_fenced_once_a_majority_of_its_voters_stopped() {
    let assignment = shard();
    let fence =
        of(assignment.incarnation, [&assignment]).expect("a placed shard has a group to stop");
    assert!(!fence.complete(&none()));
    assert!(!stopped(fence.clone(), &["a"]).complete(&none()));
    // A broker no set names does not count.
    assert!(!stopped(fence.clone(), &["a", "z"]).complete(&none()));
    assert!(stopped(fence.clone(), &["a", "c"]).complete(&none()));
}

#[test]
fn a_group_mid_change_needs_a_majority_of_every_set() {
    // Placed on {a, b, d}, last committed {a, b, c}: a joint configuration
    // commits with a majority of both, so {b, d} stopped is not enough.
    let mut assignment = shard();
    assignment.replicas = vec!["b".to_string(), "d".to_string()];
    assignment.raft.set_target(Some(RaftTarget {
        counter: 2,
        members: members(&["a", "b", "d"]),
    }));
    assignment.raft.set_voters(Some(RaftVoters {
        incarnation: assignment.incarnation,
        epoch: 0,
        index: 9,
        members: members(&["a", "b", "c"]),
    }));
    let fence = of(assignment.incarnation, [&assignment]).unwrap();
    assert_eq!(fence.shards[0].voter_sets.len(), 2);
    assert!(!stopped(fence.clone(), &["c", "d"]).complete(&none()));
    assert!(stopped(fence.clone(), &["b", "c", "d"]).complete(&none()));
    assert!(stopped(fence, &["a", "b"]).complete(&none()));
}

#[test]
fn every_shard_must_be_fenced() {
    let first = shard();
    let mut second = shard();
    second.key.shard = 1;
    second.leader = "x".to_string();
    second.replicas = vec!["y".to_string(), "z".to_string()];
    let fence = of(first.incarnation, [&first, &second]).unwrap();
    assert!(!stopped(fence.clone(), &["a", "b"]).complete(&none()));
    assert!(stopped(fence, &["a", "b", "x", "y"]).complete(&none()));
}

#[test]
fn another_incarnations_shards_are_not_fenced() {
    let assignment = shard();
    assert!(of(assignment.incarnation + 1, [&assignment]).is_none());
    assert!(
        of(0, std::iter::empty::<&ShardAssignment>()).is_none(),
        "a stream never placed has no group to stop",
    );
}

#[test]
fn a_target_replaced_before_the_group_reached_it_is_still_fenced() {
    // Committed {a, b, c}, then target {a, b, d}, replaced by {a, b, e}
    // before the group reported reaching it. The group may still have
    // committed {a, b, d}, where a and d alone commit.
    let mut assignment = shard();
    assignment.replicas = vec!["b".to_string(), "e".to_string()];
    assignment.raft.set_target(Some(RaftTarget {
        counter: 3,
        members: members(&["a", "b", "e"]),
    }));
    assignment.raft.set_voters(Some(RaftVoters {
        incarnation: assignment.incarnation,
        epoch: 0,
        index: 9,
        members: members(&["a", "b", "c"]),
    }));
    let set = |nodes: &[&str]| nodes.iter().map(|node| node.to_string()).collect();
    let issued = vec![
        set(&["a", "b", "c"]),
        set(&["a", "b", "d"]),
        set(&["a", "b", "e"]),
    ];
    let without = of(assignment.incarnation, [&assignment]).unwrap();
    assert!(
        stopped(without, &["b", "c", "e"]).complete(&none()),
        "without the history the gap is real"
    );
    let fence = StreamDeleteFence::of(
        ShardKind::Stream,
        &key(),
        assignment.incarnation,
        false,
        [&assignment],
        |_| issued.clone(),
    )
    .unwrap();
    assert!(!stopped(fence.clone(), &["b", "c", "e"]).complete(&none()));
    assert!(stopped(fence, &["b", "c", "d", "e"]).complete(&none()));
}

#[test]
fn a_broker_declared_dead_counts_as_stopped() {
    let assignment = shard();
    let fence = of(assignment.incarnation, [&assignment]).unwrap();
    let dead: BTreeSet<String> = ["c".to_string()].into();
    assert!(!stopped(fence.clone(), &[]).complete(&dead));
    assert!(stopped(fence, &["a"]).complete(&dead));
}

#[test]
fn a_shard_whose_group_never_formed_has_nothing_to_stop() {
    let mut assignment = shard();
    assignment.raft.set_target(None);
    assignment.raft.set_voters(None);
    assignment.raft.set_formed(None);
    assignment.raft.set_bases(None);
    assignment.raft.set_seed(None);
    assert!(
        of(assignment.incarnation, [&assignment]).is_none(),
        "no target was ever stored, so no group formed"
    );
    // A target stored once and cleared since may have formed one.
    let set: BTreeSet<String> = ["a", "b", "c"].iter().map(|n| n.to_string()).collect();
    assert!(
        StreamDeleteFence::of(
            ShardKind::Stream,
            &key(),
            assignment.incarnation,
            false,
            [&assignment],
            |_| vec![set.clone()],
        )
        .is_some()
    );
}

#[test]
fn an_in_memory_stream_fences_its_placed_leader_without_a_raft_target() {
    let mut assignment = shard();
    assignment.replicas.clear();
    assignment.raft.set_target(None);
    assignment.raft.set_voters(None);
    assignment.raft.set_formed(None);
    assignment.raft.set_bases(None);
    assignment.raft.set_seed(None);
    let fence = StreamDeleteFence::of(
        ShardKind::Stream,
        &key(),
        assignment.incarnation,
        true,
        [&assignment],
        |_| Vec::new(),
    )
    .expect("in-memory stream has a placed leader to stop");
    assert!(!fence.complete(&none()));
    assert!(fence.names("a"));
    assert!(stopped(fence, &["a"]).complete(&none()));
}
