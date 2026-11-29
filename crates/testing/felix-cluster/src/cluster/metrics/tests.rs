use super::*;

fn member(
    id: &str,
    role: &str,
    term: u64,
    leader: Option<&str>,
    last: Option<u64>,
) -> (String, felix_wire::InspectedRaft) {
    (
        id.to_string(),
        felix_wire::InspectedRaft {
            role: role.to_string(),
            term,
            leader: leader.map(str::to_string),
            last_index: last,
            committed: last,
            voters: Vec::new(),
            stopped: None,
        },
    )
}

/// **A fresh group is not settled while the broker that formed it still
/// leads (#3130).** `broker-0` forms every group it is lowest in and wins
/// the first term; the shard closes for an election when it hands over to
/// the broker placement names, so a publish sent before that can be refused.
#[test]
fn a_shard_is_not_led_as_placed_until_the_hand_over_lands() {
    // What `broker-1`, placed as leader, reports before the hand-over.
    let (_, following) = member("broker-1", "follower", 1, Some("broker-0"), Some(3));
    let short = raft_led_as_placed("broker-1", Some(&following)).unwrap_err();
    assert!(short.contains("broker-0 leads at term 1"), "{short}");

    // Mid hand-over: the old term is closed and nobody leads the next yet.
    let (_, electing) = member("broker-1", "candidate", 2, None, Some(3));
    let short = raft_led_as_placed("broker-1", Some(&electing)).unwrap_err();
    assert!(short.contains("is a candidate at term 2"), "{short}");

    let (_, leading) = member("broker-1", "leader", 2, Some("broker-1"), Some(4));
    assert_eq!(raft_led_as_placed("broker-1", Some(&leading)), Ok(2));
}

#[test]
fn a_placed_leader_with_no_member_or_no_following_does_not_lead() {
    let short = raft_led_as_placed("broker-1", None).unwrap_err();
    assert!(short.contains("has no member open"), "{short}");
    // Cut off or giving the term up: still a leader by role, heard by no one.
    let (_, deposed) = member("broker-1", "leader", 2, None, Some(4));
    assert!(raft_led_as_placed("broker-1", Some(&deposed)).is_err());
}

#[test]
fn a_raft_wait_names_the_leader_once_a_majority_holds_its_tail() {
    let members = [
        member("a", "leader", 3, Some("a"), Some(10)),
        member("b", "follower", 3, Some("a"), Some(10)),
        member("c", "follower", 3, Some("a"), Some(7)),
    ];
    assert_eq!(
        raft_leader_caught_up(&members, &members),
        Ok("a".to_string())
    );
}

#[test]
fn a_raft_wait_holds_while_only_the_leader_has_the_tail() {
    let members = [
        member("a", "leader", 3, Some("a"), Some(10)),
        member("b", "follower", 3, Some("a"), Some(7)),
        member("c", "follower", 3, Some("a"), Some(7)),
    ];
    assert!(raft_leader_caught_up(&members, &members).is_err());
}

#[test]
fn a_raft_wait_ignores_a_deposed_leader_that_hears_no_one() {
    let members = [
        member("a", "leader", 2, None, Some(10)),
        member("b", "leader", 3, Some("b"), Some(12)),
        member("c", "follower", 3, Some("b"), Some(12)),
    ];
    assert_eq!(
        raft_leader_caught_up(&members, &members),
        Ok("b".to_string())
    );
}

#[test]
fn a_raft_wait_needs_a_leader_and_does_not_count_learners() {
    assert!(raft_leader_caught_up(&[member("a", "follower", 1, None, Some(1))], &[]).is_err());
    let members = [
        member("a", "leader", 3, Some("a"), Some(10)),
        member("b", "follower", 3, Some("a"), Some(5)),
        member("c", "learner", 3, Some("a"), Some(10)),
    ];
    assert!(raft_leader_caught_up(&members, &members).is_err());
}

#[test]
fn a_raft_liveness_check_measures_the_commit_index_not_the_tail() {
    let mut members = vec![
        member("a", "leader", 4, Some("a"), Some(12)),
        member("b", "follower", 4, Some("a"), Some(10)),
        member("c", "follower", 4, Some("a"), Some(8)),
    ];
    members[0].1.committed = Some(10);
    assert!(raft_leader_caught_up(&members, &members).is_err());
    assert_eq!(
        raft_leader_committed(&members, &members),
        Ok(("a".to_string(), 4))
    );
    members[1].1.last_index = Some(9);
    assert!(raft_leader_committed(&members, &members).is_err());
}

/// `member`, as a leader that names its group's voters.
fn leading(id: &str, term: u64, last: u64, voters: &[&str]) -> (String, felix_wire::InspectedRaft) {
    let mut led = member(id, "leader", term, Some(id), Some(last));
    led.1.voters = voters.iter().map(|voter| voter.to_string()).collect();
    led
}

/// A drained broker's member is cut out of the group without hearing of it,
/// so it still calls itself a follower. The leader's voters leave it out.
#[test]
fn a_raft_liveness_check_does_not_count_a_removed_member() {
    let members = [
        member("broker-0", "follower", 4, Some("broker-2"), Some(1446)),
        member("broker-1", "follower", 3, None, Some(282)),
        leading("broker-2", 4, 1448, &["broker-0", "broker-2", "broker-3"]),
        member("broker-3", "follower", 4, Some("broker-2"), Some(1448)),
    ];
    assert_eq!(
        raft_leader_committed(&members, &members),
        Ok(("broker-2".to_string(), 4))
    );
}

/// A voter that could not be asked is still one of the voters.
#[test]
fn a_raft_liveness_check_counts_a_voter_it_could_not_ask() {
    let first = [
        member("a", "follower", 3, Some("b"), Some(9)),
        leading("b", 3, 10, &["a", "b", "c"]),
    ];
    assert!(raft_leader_committed(&first, &first).is_err());
    let then = [
        member("a", "follower", 3, Some("b"), Some(11)),
        leading("b", 3, 11, &["a", "b", "c"]),
    ];
    assert_eq!(
        raft_leader_committed(&first, &then),
        Ok(("b".to_string(), 3))
    );
}

/// Brokers are asked in turn, so under a workload a follower asked before
/// the leader trails what the leader then reports. The followers are read
/// again after the leader, and only that later look is measured.
#[test]
fn a_raft_liveness_check_reads_the_followers_after_the_leader() {
    let first = [
        member("a", "follower", 5, Some("c"), Some(241)),
        member("b", "follower", 5, Some("c"), Some(245)),
        leading("c", 5, 251, &["a", "b", "c"]),
    ];
    let then = [
        member("a", "follower", 5, Some("c"), Some(253)),
        member("b", "follower", 5, Some("c"), Some(250)),
        leading("c", 5, 258, &["a", "b", "c"]),
    ];
    assert_eq!(
        raft_leader_committed(&first, &then),
        Ok(("c".to_string(), 5))
    );
    assert_eq!(raft_leader_caught_up(&first, &then), Ok("c".to_string()));
}

#[test]
fn a_raft_leader_placement_named_serves_at_once() {
    let mut settle = LeaderSettle::default();
    assert!(settle.settled("b2", Some("b2"), Instant::now(), Duration::from_secs(2)));
}

#[test]
fn a_raft_leader_placement_did_not_name_serves_only_once_it_keeps_leading() {
    let settles = Duration::from_secs(2);
    let start = Instant::now();
    let mut settle = LeaderSettle::default();
    // The broker that formed the group, before the group-start transfer.
    assert!(!settle.settled("b0", Some("b2"), start, settles));
    assert!(!settle.settled("b0", Some("b2"), start + Duration::from_secs(1), settles));
    // A different leader starts the wait again.
    assert!(!settle.settled(
        "b1",
        Some("b2"),
        start + Duration::from_millis(1500),
        settles
    ));
    assert!(!settle.settled("b1", None, start + Duration::from_secs(3), settles));
    assert!(settle.settled("b1", None, start + Duration::from_millis(3500), settles));
}

#[test]
fn a_census_counts_a_group_led_elsewhere_as_led_but_not_placed() {
    let handed = [
        member("a", "follower", 2, Some("b"), Some(5)),
        member("b", "leader", 2, Some("b"), Some(5)),
    ];
    assert_eq!(classify_leadership(Some("b"), &handed), Leadership::Placed);
    // The broker that formed the group still leads, before the hand-over.
    let forming = [
        member("a", "leader", 1, Some("a"), Some(5)),
        member("b", "follower", 1, Some("a"), Some(5)),
    ];
    assert_eq!(
        classify_leadership(Some("b"), &forming),
        Leadership::Elsewhere
    );
}

#[test]
fn a_census_counts_no_leader_while_the_group_is_electing_or_cut_off() {
    let electing = [
        member("a", "candidate", 2, None, Some(5)),
        member("b", "follower", 1, Some("a"), Some(5)),
    ];
    assert_eq!(classify_leadership(Some("b"), &electing), Leadership::None);
    // A leader that names nobody was deposed.
    let deposed = [member("a", "leader", 1, None, Some(5))];
    assert_eq!(classify_leadership(Some("a"), &deposed), Leadership::None);
    assert_eq!(classify_leadership(Some("a"), &[]), Leadership::None);
}

#[test]
fn a_census_takes_the_later_term_when_two_members_claim_the_group() {
    let split = [
        member("a", "leader", 1, Some("a"), Some(5)),
        member("b", "leader", 2, Some("b"), Some(5)),
    ];
    assert_eq!(classify_leadership(Some("b"), &split), Leadership::Placed);
}
