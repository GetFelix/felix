use std::collections::BTreeSet;

use bytes::Bytes;
use openraft::entry::RaftEntry;
use openraft::type_config::alias::{CommittedLeaderIdOf, EntryOf, LogIdOf};

use super::*;
use crate::raft::membership::TargetVersion;
use crate::raft::types::{Command, Membership};

fn member(broker: &str) -> MemberId {
    MemberId::new(broker, 1)
}

fn log_id(index: u64) -> LogIdOf<ShardTypes> {
    LogIdOf::<ShardTypes> {
        leader_id: CommittedLeaderIdOf::<ShardTypes> { term: 2 },
        index,
    }
}

fn record(index: u64) -> EntryOf<ShardTypes> {
    EntryOf::<ShardTypes>::new_normal(
        log_id(index),
        Command {
            offset_rule: false,
            packed: 0,
            timestamp_micros: 1,
            payload: Bytes::from_static(b"r"),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
            cond: None,
        },
    )
}

fn voters(index: u64, brokers: &[&str]) -> EntryOf<ShardTypes> {
    let set: BTreeSet<MemberId> = brokers.iter().map(|b| member(b)).collect();
    let membership = Membership::new(vec![set], BTreeSet::new(), TargetVersion::default());
    EntryOf::<ShardTypes>::new_membership(log_id(index), membership)
}

fn indexes(entries: &[EntryOf<ShardTypes>]) -> Vec<u64> {
    entries.iter().map(|entry| entry.log_id.index).collect()
}

fn rule(to: &str, voter: &str) -> Vec<(String, String)> {
    vec![(to.to_string(), voter.to_string())]
}

#[test]
fn the_grown_set_and_all_after_it_are_kept_from_the_named_member() {
    let mut entries = vec![record(5), voters(6, &["a", "b", "c", "d"]), record(7)];
    let cut = cut_by(&rule("b", "d"), &member("b"), &mut entries);
    assert_eq!(cut, Cut::Withheld);
    assert_eq!(indexes(&entries), [5]);

    let mut only = vec![voters(6, &["a", "b", "c", "d"]), record(7)];
    assert_eq!(
        cut_by(&rule("b", "d"), &member("b"), &mut only),
        Cut::Withheld
    );
    assert!(only.is_empty(), "nothing is left to send");
}

#[test]
fn another_member_gets_the_change_whole_and_is_watched() {
    let mut entries = vec![voters(6, &["a", "b", "c", "d"]), record(7)];
    let cut = cut_by(&rule("b", "d"), &member("c"), &mut entries);
    assert_eq!(cut, Cut::Carries(log_id(6)));
    assert_eq!(indexes(&entries), [6, 7]);
}

#[test]
fn a_change_that_does_not_name_the_voter_goes_untouched() {
    // Adding `d` as a learner keeps it out of the voter sets.
    let set: BTreeSet<MemberId> = ["a", "b", "c"].iter().map(|b| member(b)).collect();
    let learner = Membership::new(vec![set], [member("d")].into(), TargetVersion::default());
    let mut entries = vec![
        EntryOf::<ShardTypes>::new_membership(log_id(6), learner),
        record(7),
    ];
    assert_eq!(
        cut_by(&rule("b", "d"), &member("b"), &mut entries),
        Cut::Untouched
    );
    assert_eq!(indexes(&entries), [6, 7]);
}

#[test]
fn the_file_takes_two_names_a_line_and_skips_the_rest() {
    assert_eq!(
        parse("b d\n\n  c   d  \nlonely\n"),
        vec![
            ("b".to_string(), "d".to_string()),
            ("c".to_string(), "d".to_string()),
        ]
    );
}
