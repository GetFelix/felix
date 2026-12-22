//! Which durable shards cannot serve: their group has no majority of its
//! voters on serving brokers.
use super::raft_leaders::{ABC, member_of, raft, settle};
use super::*;

/// The shards a pass over `existing` finds without a majority.
fn lost(streams: &[Stream], nodes: &[Node], existing: &[ShardAssignment]) -> Vec<ShardKey> {
    let plan = plan_with(streams, &[], nodes, existing, &NothingCaughtUp, raft());
    assert_eq!(
        plan.unplaceable().count(),
        0,
        "the shard keeps its assignment, so the unplaceable count misses it"
    );
    plan.without_majority
}

fn down(ids: &[&str]) -> Vec<Node> {
    let mut nodes = live(&ABC);
    for node in &mut nodes {
        if ids.contains(&node.node_id.as_str()) {
            node.status.lifecycle = NodeLifecycle::Down;
        }
    }
    nodes
}

/// **A formed shard that lost its majority is counted.** Placement keeps it
/// where it is, since no other broker holds its records.
#[test]
fn a_raft_shard_with_two_of_three_voters_down_has_no_majority() {
    let streams = vec![replicated_stream("orders", 1, 3)];
    let shard = member_of(0, "broker-a");
    let existing = std::slice::from_ref(&shard);
    let key = shard.key.clone();

    assert_eq!(lost(&streams, &down(&[]), existing), vec![]);
    assert_eq!(lost(&streams, &down(&["broker-a"]), existing), vec![]);
    assert_eq!(
        lost(&streams, &down(&["broker-a", "broker-c"]), existing),
        vec![key.clone()]
    );
    assert_eq!(lost(&streams, &down(&ABC), existing), vec![key]);
}

/// A draining broker still votes, and a shard with one copy needs only it.
#[test]
fn a_draining_voter_counts_and_a_lone_copy_is_its_own_majority() {
    let streams = vec![replicated_stream("orders", 1, 1)];
    let mut shard = member_of(0, "broker-a");
    shard.replicas.clear();
    settle(&mut shard);
    let existing = std::slice::from_ref(&shard);

    let mut nodes = live(&ABC);
    nodes[0].status.lifecycle = NodeLifecycle::Draining;
    assert_eq!(lost(&streams, &nodes, existing), vec![]);
    assert_eq!(
        lost(&streams, &down(&["broker-a"]), existing),
        vec![shard.key.clone()]
    );
}

/// **The voters decide, not the brokers placement names.** `broker-b` was
/// drained and `broker-c` named in its place, and `broker-b` stopped before
/// `broker-c` voted (#4011): both placed brokers are up, and the group has
/// one voter of two.
#[test]
fn a_broker_stopped_before_its_replacement_votes_takes_the_majority() {
    let streams = vec![replicated_stream("orders", 1, 2)];
    let mut shard = member_of(0, "broker-a");
    shard.replicas = vec!["broker-b".to_string()];
    settle(&mut shard);
    let voters = shard.raft.voters().cloned();
    shard.replicas = vec!["broker-c".to_string()];
    settle(&mut shard);
    shard.raft.set_voters(voters);
    let existing = std::slice::from_ref(&shard);

    assert_eq!(lost(&streams, &down(&[]), existing), vec![]);
    assert_eq!(
        lost(&streams, &down(&["broker-b"]), existing),
        vec![shard.key.clone()]
    );
}

/// A voter whose broker came back on a wiped disk holds another copy, which
/// has no vote.
#[test]
fn a_voter_back_under_another_copy_id_does_not_count() {
    let streams = vec![replicated_stream("orders", 1, 3)];
    let mut shard = member_of(0, "broker-a");
    let mut copies = shard.raft.voters().unwrap().members.clone();
    copies.insert("broker-b".to_string(), 8);
    shard.raft.set_copy_ids(copies);
    let existing = std::slice::from_ref(&shard);

    assert_eq!(lost(&streams, &down(&[]), existing), vec![]);
    assert_eq!(
        lost(&streams, &down(&["broker-c"]), existing),
        vec![shard.key.clone()]
    );
}

/// With no voters reported, the placed brokers stand in for them.
#[test]
fn a_shard_with_no_reported_voters_goes_by_its_placed_set() {
    let streams = vec![replicated_stream("orders", 1, 3)];
    let mut shard = member_of(0, "broker-a");
    shard.raft.set_voters(None);
    let existing = std::slice::from_ref(&shard);

    assert_eq!(lost(&streams, &down(&["broker-a"]), existing), vec![]);
    assert_eq!(
        lost(&streams, &down(&["broker-a", "broker-b"]), existing),
        vec![shard.key.clone()]
    );
}

/// An in-memory shard has no log to wait for, so it is placed again instead.
#[test]
fn an_in_memory_shard_is_never_without_a_majority() {
    let streams = vec![ephemeral_stream("orders", 1)];
    let existing = [pinned("orders", 0, "broker-a")];
    let plan = plan_with(
        &streams,
        &[],
        &down(&["broker-a"]),
        &existing,
        &NothingCaughtUp,
        raft(),
    );
    assert_eq!(plan.without_majority, vec![]);
}

/// An instance that loses the placement lease drops its count, or a critical
/// alert would stay up on a number nobody refreshes.
#[test]
fn losing_the_placement_lease_clears_the_count() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        metrics::gauge!(SHARDS_WITHOUT_MAJORITY).set(2.0);
        assert!(!crate::cluster::placement::reconciler::hold(
            "cp-1", false, None
        ));
        assert!(
            handle.render().contains("felix_shards_without_majority 2"),
            "an instance that never held the lease has nothing to clear"
        );
        assert!(!crate::cluster::placement::reconciler::hold(
            "cp-1", true, None
        ));
    });
    assert!(
        handle.render().contains("felix_shards_without_majority 0"),
        "{}",
        handle.render()
    );
}
