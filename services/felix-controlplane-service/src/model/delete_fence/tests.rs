//! When a delete's fence is complete.
use std::collections::BTreeMap;

use super::*;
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
    let fence = StreamDeleteFence::of(&key(), assignment.incarnation, [&assignment])
        .expect("a placed shard has a group to stop");
    assert!(!fence.complete());
    assert!(!stopped(fence.clone(), &["a"]).complete());
    // A broker no set names does not count.
    assert!(!stopped(fence.clone(), &["a", "z"]).complete());
    assert!(stopped(fence.clone(), &["a", "c"]).complete());
}

#[test]
fn a_group_mid_change_needs_a_majority_of_every_set() {
    // Placed on {a, b, d}, last committed {a, b, c}: a joint configuration
    // commits with a majority of both, so {b, d} stopped is not enough.
    let mut assignment = shard();
    assignment.replicas = vec!["b".to_string(), "d".to_string()];
    assignment.raft_target = Some(RaftTarget {
        counter: 2,
        members: members(&["a", "b", "d"]),
    });
    assignment.raft_voters = Some(RaftVoters {
        incarnation: assignment.incarnation,
        epoch: 0,
        index: 9,
        members: members(&["a", "b", "c"]),
    });
    let fence = StreamDeleteFence::of(&key(), assignment.incarnation, [&assignment]).unwrap();
    assert_eq!(fence.shards[0].voter_sets.len(), 2);
    assert!(!stopped(fence.clone(), &["c", "d"]).complete());
    assert!(stopped(fence.clone(), &["b", "c", "d"]).complete());
    assert!(stopped(fence, &["a", "b"]).complete());
}

#[test]
fn every_shard_must_be_fenced() {
    let first = shard();
    let mut second = shard();
    second.key.shard = 1;
    second.leader = "x".to_string();
    second.replicas = vec!["y".to_string(), "z".to_string()];
    let fence = StreamDeleteFence::of(&key(), first.incarnation, [&first, &second]).unwrap();
    assert!(!stopped(fence.clone(), &["a", "b"]).complete());
    assert!(stopped(fence, &["a", "b", "x", "y"]).complete());
}

#[test]
fn another_incarnations_shards_are_not_fenced() {
    let assignment = shard();
    assert!(StreamDeleteFence::of(&key(), assignment.incarnation + 1, [&assignment]).is_none());
    assert!(
        StreamDeleteFence::of(&key(), 0, std::iter::empty::<&ShardAssignment>()).is_none(),
        "a stream never placed has no group to stop",
    );
}
