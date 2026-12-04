use super::{ClusterConfig, engine_named};

/// **A Raft cluster's start waits for the first hand-overs (#3157).** The
/// broker that forms a group leads its first term and then hands over to
/// placement's leader. A start that returned before that let a test read an
/// owner that was about to move, or publish into the election.
#[test]
fn a_start_waits_for_placed_leaders_unless_the_test_opts_out() {
    assert!(ClusterConfig::default().awaits_placed_raft_leaders());
    let pending = ClusterConfig {
        pending_raft_hand_overs: true,
        ..Default::default()
    };
    assert!(!pending.awaits_placed_raft_leaders());
}

#[test]
fn raft_is_the_default_test_engine() {
    assert_eq!(engine_named(None), "raft");
    assert_eq!(engine_named(Some("")), "raft");
    assert_eq!(engine_named(Some("raft")), "raft");
}

#[test]
#[should_panic(expected = "the hybrid shard engine was removed")]
fn a_hybrid_suite_run_is_refused() {
    engine_named(Some("hybrid"));
}
