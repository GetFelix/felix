//! The re-form rule against hand traces from `FelixRaftReform.tla` and
//! `FelixRaftWritten.tla`.

use crate::log::Index;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use super::*;
use crate::raft_log::LogPoint;

const INC: u64 = 7;

/// A copy whose entries `0..terms.len()` have these terms, read with every
/// index probed.
fn copy(name: &str, terms: &[u64], committed: Option<u64>, vote: Option<u64>) -> CopyRead {
    CopyRead {
        path: PathBuf::from(name),
        copy: Some(1),
        epoch: None,
        last: terms.last().map(|term| LogPoint {
            term: *term,
            index: Index::new(terms.len() as u64 - 1),
        }),
        next_offset: None,
        purged: None,
        committed,
        vote,
        reserved: None,
        reserved_offset: None,
        floor: None,
        rotated_by: None,
        terms: terms
            .iter()
            .enumerate()
            .map(|(index, term)| (index as u64, Some(*term)))
            .collect(),
        ends: BTreeMap::new(),
    }
}

/// [`copy`] holding entries at these indexes only, as a re-formed log holds
/// none in its gaps.
fn copy_from(name: &str, terms: &[(u64, u64)], vote: Option<u64>) -> CopyRead {
    let mut read = copy(name, &[], None, vote);
    for (index, term) in terms {
        read.terms.insert(*index, Some(*term));
    }
    read.last = terms.last().map(|(index, term)| LogPoint {
        term: *term,
        index: Index::new(*index),
    });
    read
}

fn kept(mut read: CopyRead, by: RotatedBy) -> CopyRead {
    read.rotated_by = Some(by);
    read
}

fn at_epoch(mut read: CopyRead, bases: &[EpochBase]) -> CopyRead {
    read.epoch = Some(EpochFile {
        incarnation: INC,
        bases: bases.to_vec(),
    });
    read
}

fn reserved(mut read: CopyRead, index: u64) -> CopyRead {
    read.reserved = Some(index);
    read
}

/// `read` reporting `next` as the offset after its last entry.
fn ending_at(mut read: CopyRead, next: u64) -> CopyRead {
    read.next_offset = Some(next);
    read
}

fn report(current: CopyRead, kept: Vec<CopyRead>) -> BrokerReport<&'static str> {
    BrokerReport {
        leads: false,
        names: BTreeSet::new(),
        memberships: Some(Vec::new()),
        copies: BrokerCopies { current, kept },
    }
}

fn floor(index: u64, epoch: u64, term: u64) -> Option<EpochLogId> {
    Some(EpochLogId { index, epoch, term })
}

fn record(
    placed: &[&'static str],
    dead: &[&'static str],
    bases: &[EpochBase],
    floor: Option<EpochLogId>,
) -> GroupRecord<&'static str> {
    GroupRecord {
        incarnation: INC,
        bases: bases.to_vec(),
        floor,
        offset_floor: None,
        placed: Some(placed.iter().copied().collect()),
        dead: dead.iter().copied().collect(),
        // These traces seed every placed broker as a voter, under the copy
        // id [`copy`] gives.
        seed: Some(set(placed)),
        ordered: Some(Vec::new()),
        restore: None,
        next_offset: None,
        offsets: false,
    }
}

fn plan(
    record: &GroupRecord<&'static str>,
    reports: Vec<(&'static str, BrokerReport<&'static str>)>,
) -> ReformPlan<&'static str> {
    let reports: BTreeMap<_, _> = reports.into_iter().collect();
    plan_reform(record, &reports).expect("a plan")
}

fn blank() -> CopyRead {
    copy("blank", &[], None, None)
}

/// The floor-holder shortcut's counterexample: `a` holds [X1 t1, Z t1], `b`
/// and `c` commit W at index 1 in t2 on a written majority, a power cut
/// takes W from both, and the floor still names index 0 of t1. Their kept
/// votes say t2, so `a` is cut to the floor and Z is never served where W
/// was delivered.
#[test]
fn a_kept_vote_above_every_entry_cuts_to_the_floor() {
    let rec = record(&["a", "b", "c"], &[], &[], floor(0, 0, 1));
    let cut = |name| {
        kept(
            reserved(copy(name, &[1], Some(0), Some(2)), 1),
            RotatedBy::PowerCut { to: 1 },
        )
    };
    let plan = plan(
        &rec,
        vec![
            ("a", report(copy("a", &[1, 1], Some(0), Some(1)), vec![])),
            ("b", report(blank(), vec![cut("b")])),
            ("c", report(blank(), vec![cut("c")])),
        ],
    );
    assert_eq!(plan.top, (0, 2));
    assert_eq!(plan.base_end(), 1);
    assert_eq!(plan.marked, None);
    assert!(plan.cut_by_vote, "W is lost, so the operator signs off");
    assert!(plan.needs_accept_loss());
    assert_eq!(plan.first_index, 2, "past the reservations that counted W");
    assert_eq!(plan.voters.len(), 3);
}

/// #3351: `a` led t1 and wrote three entries, `b` and `c` lost power with
/// only the first, and `a` then stood for election alone in t2 and lost.
/// Its t2 vote is the highest key read, but no majority voted at or above
/// t2, so t2 elected nobody and holds no entry. T is t1 and `a` vouches for
/// its whole log.
#[test]
fn a_lone_candidates_vote_never_cuts_the_tail() {
    let rec = record(&["a", "b", "c"], &[], &[], None);
    let cut = |name| {
        kept(
            copy(name, &[1], Some(0), Some(1)),
            RotatedBy::PowerCut { to: 1 },
        )
    };
    let plan = plan(
        &rec,
        vec![
            ("a", report(copy("a", &[1, 1, 1], Some(0), Some(2)), vec![])),
            ("b", report(blank(), vec![cut("b")])),
            ("c", report(blank(), vec![cut("c")])),
        ],
    );
    assert_eq!(plan.marked, None);
    assert_eq!(plan.top, (0, 1));
    assert_eq!(plan.base_end(), 3, "a keeps every entry");
    assert!(!plan.cut_by_vote);
    assert!(!plan.needs_accept_loss());
}

/// The same with `c` declared dead: its vote is unknown, so with `a` it can
/// be the majority that elected t2, and `a` is cut to its saved commit.
#[test]
fn a_lone_vote_counts_when_an_unknown_vote_can_make_the_majority() {
    let rec = record(&["a", "b", "c"], &["c"], &[], None);
    let b = kept(
        copy("b", &[1], Some(0), Some(1)),
        RotatedBy::PowerCut { to: 1 },
    );
    let plan = plan(
        &rec,
        vec![
            ("a", report(copy("a", &[1, 1, 1], Some(0), Some(2)), vec![])),
            ("b", report(blank(), vec![b])),
        ],
    );
    assert_eq!(plan.marked, None);
    assert_eq!(plan.top, (0, 2));
    assert_eq!(plan.base_end(), 1, "cut to the saved commit");
    assert!(plan.cut_by_vote);
}

/// The #3351 trace, but `a` also reads a membership naming only itself, as
/// a copy with no `raft-epoch` adds every membership it holds. In that set
/// `a`'s vote is a majority, so t2 counts and `a` is cut to its saved
/// commit. Cautious: it costs the unsaved tail, never safety (#3357).
#[test]
fn a_one_voter_membership_makes_a_lone_vote_count() {
    let rec = record(&["a", "b", "c"], &[], &[], None);
    let cut = |name| {
        kept(
            copy(name, &[1], Some(0), Some(1)),
            RotatedBy::PowerCut { to: 1 },
        )
    };
    let mut a = report(copy("a", &[1, 1, 1], Some(0), Some(2)), vec![]);
    a.memberships = Some(vec![set(&["a"])]);
    let plan = plan(
        &rec,
        vec![
            ("a", a),
            ("b", report(blank(), vec![cut("b")])),
            ("c", report(blank(), vec![cut("c")])),
        ],
    );
    assert_eq!(plan.marked, None);
    assert_eq!(plan.top, (0, 2));
    assert_eq!(plan.base_end(), 1, "cut to the saved commit");
    assert!(plan.needs_accept_loss());
}

/// The same with `b` and `c` restored from before t2: their votes say t1,
/// so T alone would vouch for `a`'s Z. A restored copy of the epoch marks
/// the group, and a marked group vouches only to the commit or the floor.
#[test]
fn a_restored_copy_of_the_epoch_marks_the_group() {
    let rec = record(&["a", "b", "c"], &[], &[], floor(0, 0, 1));
    let restored = |name| kept(copy(name, &[1], Some(0), Some(1)), RotatedBy::Restore);
    let plan = plan(
        &rec,
        vec![
            ("a", report(copy("a", &[1, 1], Some(0), Some(1)), vec![])),
            ("b", report(blank(), vec![restored("b")])),
            ("c", report(blank(), vec![restored("c")])),
        ],
    );
    assert_eq!(plan.top, (0, 1));
    assert!(plan.marked.is_some());
    assert_eq!(plan.base_end(), 1);
}

/// MUST 1 of the design, scaled down. Epoch 0: B led t2 with C and
/// committed 0..=14, the floor names index 8, A holds 0..4 of t1. B and C
/// were declared dead and re-form 1 took A's 0..4, first index 9. Epoch 1
/// acknowledged R at 9..=11 on A, then A power-cut rotated. B came back
/// under a new storage id with its epoch-0 copy kept as a restore, was
/// placed in epoch 1 as a learner of A's base, and power-cut rotated too.
/// Re-form 2 keeps R from A's epoch-1 kept copy: B's longer epoch-0 log is
/// capped at epoch 1's base end, and its restore, of epoch 0, leaves epoch
/// 1 unmarked.
#[test]
fn an_older_epochs_copy_is_capped_and_never_marks() {
    let bases = [EpochBase {
        base_last: Some(EpochLogId {
            index: 4,
            epoch: 0,
            term: 1,
        }),
        first_index: 9,
        first_offset: None,
        lost_end: None,
    }];
    let rec = record(&["a", "b"], &[], &bases, floor(8, 0, 2));
    let mut a_log = copy("a-kept", &[1; 5], Some(4), Some(3));
    for index in 9..=11 {
        a_log.terms.insert(index, Some(3));
    }
    a_log.last = Some(LogPoint {
        term: 3,
        index: Index::new(11),
    });
    let a_kept = kept(at_epoch(a_log, &bases), RotatedBy::PowerCut { to: 1 });
    let b_old = kept(
        copy(
            "b-kept",
            &[1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2],
            Some(14),
            Some(2),
        ),
        RotatedBy::Restore,
    );
    let b_learner = kept(
        at_epoch(copy("b-kept1", &[1; 5], Some(4), Some(3)), &bases),
        RotatedBy::PowerCut { to: 1 },
    );
    let plan = plan(
        &rec,
        vec![
            ("a", report(blank(), vec![a_kept])),
            ("b", report(blank(), vec![b_old, b_learner])),
        ],
    );
    assert_eq!(plan.marked, None);
    assert_eq!(plan.top, (1, 3));
    assert_eq!(
        plan.base_last,
        Some(EpochLogId {
            index: 11,
            epoch: 1,
            term: 3
        }),
        "R is in the base"
    );
    assert_eq!(plan.source, ("a", Source::Kept(PathBuf::from("a-kept"))));
    assert_eq!(plan.first_index, 15, "above B's epoch-0 records too");
    assert_eq!(plan.voters.len(), 1);
    assert_eq!(plan.learners, vec!["b"]);
}

/// `FelixRaftWritten.tla`'s counterexample to counting a written entry with
/// no reservation: `a` led t2 and committed its blank at index 0 on `b`'s
/// write, then was declared dead; `b` never learned the commit, and `b`
/// and `c` power-cut rotated, `b` losing the unsynced entry. Nothing holds
/// it, so the base is empty, and only `b`'s kept reservation keeps index 0
/// from being given out again.
#[test]
fn the_reservation_pads_above_an_entry_nothing_vouches_for() {
    let rec = record(&["a", "b", "c"], &["a"], &[], None);
    let reports = |b_reserved: Option<u64>| {
        let mut b = copy("b", &[], None, Some(2));
        b.reserved = b_reserved;
        vec![
            (
                "b",
                report(blank(), vec![kept(b, RotatedBy::PowerCut { to: 1 })]),
            ),
            (
                "c",
                report(
                    blank(),
                    vec![kept(
                        copy("c", &[], None, Some(2)),
                        RotatedBy::PowerCut { to: 1 },
                    )],
                ),
            ),
        ]
    };
    let padded = plan(&rec, reports(Some(0)));
    assert_eq!(padded.marked, None, "one dead broker of three");
    assert_eq!(padded.base_last, None);
    assert_eq!(padded.first_index, 1);

    // The model's trace: with no reservation the offset is reused.
    assert_eq!(plan(&rec, reports(None)).first_index, 0);

    // The offset floor a leader of an earlier epoch reported keeps it, even
    // with no reservation left on any disk.
    let mut floored = rec.clone();
    floored.offset_floor = Some(6);
    let floored = plan(&floored, reports(None));
    assert_eq!(floored.first_index, 7);
}

/// An index in a re-form's gap of a later epoch than the floor's stands for
/// the floor's entry.
#[test]
fn entry_epochs_are_derived_from_the_bases() {
    let bases = [
        EpochBase {
            base_last: Some(EpochLogId {
                index: 1,
                epoch: 0,
                term: 1,
            }),
            first_index: 5,
            first_offset: None,
            lost_end: None,
        },
        EpochBase {
            base_last: Some(EpochLogId {
                index: 6,
                epoch: 1,
                term: 2,
            }),
            first_index: 9,
            first_offset: None,
            lost_end: None,
        },
    ];
    let at = |epoch, index| EpochFile::epoch_at(&bases, epoch, index);
    assert_eq!(at(2, 0), EpochAt::Entry(0));
    assert_eq!(at(2, 3), EpochAt::Gap(1));
    assert_eq!(at(2, 6), EpochAt::Entry(1));
    assert_eq!(at(2, 7), EpochAt::Gap(2));
    assert_eq!(at(2, 9), EpochAt::Entry(2));
    assert_eq!(at(1, 9), EpochAt::Entry(1));
    assert_eq!(at(0, 9), EpochAt::Entry(0));

    let rec = record(&["a"], &[], &bases, floor(3, 0, 1));
    let a = at_epoch(
        copy_from("a", &[(0, 1), (1, 1), (5, 2), (6, 2), (9, 4)], Some(4)),
        &bases,
    );
    let plan = plan(&rec, vec![("a", report(a, vec![]))]);
    assert_eq!(plan.top, (2, 4));
    assert_eq!(plan.base_end(), 10);
}

#[test]
fn a_plan_refuses_before_vouching() {
    let rec = record(&["a", "b"], &[], &[], None);
    let one = |leads| {
        let mut r = report(copy("a", &[1], None, Some(1)), vec![]);
        r.leads = leads;
        BTreeMap::from([("a", r)])
    };
    assert_eq!(
        plan_reform(&rec, &one(false)),
        Err(Refused::Unaccounted("b"))
    );

    let rec = record(&["a"], &[], &[], None);
    assert_eq!(plan_reform(&rec, &one(true)), Err(Refused::Leads("a")));

    let mut reports = one(false);
    reports.get_mut("a").expect("a").names.insert("z");
    assert_eq!(
        plan_reform(&rec, &reports),
        Err(Refused::OffRecord {
            broker: "a",
            names: "z"
        })
    );

    let mut none = rec.clone();
    none.placed = None;
    assert_eq!(
        plan_reform(&none, &one(false)),
        Err(Refused::NoPlacedRecord)
    );

    let other = [EpochBase {
        base_last: None,
        first_index: 3,
        first_offset: None,
        lost_end: None,
    }];
    let mut ahead = one(false);
    ahead.get_mut("a").expect("a").copies.current.epoch = Some(EpochFile {
        incarnation: INC,
        bases: other.to_vec(),
    });
    assert_eq!(
        plan_reform(&rec, &ahead),
        Err(Refused::EpochAhead {
            broker: "a",
            epoch: 1
        })
    );
    let mut rec1 = rec.clone();
    rec1.bases = vec![EpochBase {
        base_last: None,
        first_index: 4,
        first_offset: None,
        lost_end: None,
    }];
    assert_eq!(plan_reform(&rec1, &ahead), Err(Refused::BasesDiffer("a")));

    let mut unprobed = one(false);
    let a = &mut unprobed.get_mut("a").expect("a").copies.current;
    *a = copy("a", &[1, 1, 2], Some(0), Some(2));
    a.terms.clear();
    let mut rec = rec.clone();
    rec.floor = floor(1, 0, 1);
    assert_eq!(
        plan_reform(&rec, &unprobed),
        Err(Refused::NotProbed {
            broker: "a",
            index: 1
        })
    );
}

/// Another incarnation's copy vouches for nothing and sets no key, but its
/// reservation still pads.
#[test]
fn another_incarnations_copy_only_pads() {
    let rec = record(&["a"], &[], &[], None);
    let mut foreign = reserved(copy("old", &[9, 9, 9], Some(2), Some(9)), 40);
    foreign.epoch = Some(EpochFile {
        incarnation: INC + 1,
        bases: vec![],
    });
    let plan = plan(
        &rec,
        vec![(
            "a",
            report(
                copy("a", &[1, 1], Some(0), Some(1)),
                vec![kept(foreign, RotatedBy::PowerCut { to: 1 })],
            ),
        )],
    );
    assert_eq!(plan.top, (0, 1));
    assert_eq!(plan.base_end(), 2);
    assert_eq!(plan.first_index, 41);
    assert_eq!(plan.voters[0].source, Source::Current);
}

#[test]
fn probes_cover_every_place_a_base_can_end() {
    let rec = record(&["a"], &[], &[], floor(3, 0, 1));
    let reports = BTreeMap::from([("a", report(copy("a", &[1; 6], Some(1), None), vec![]))]);
    assert_eq!(probes(&rec, &reports), BTreeSet::from([1, 3, 5]));
}

/// A copy of the epoch that never voted still puts T at (epoch, 0), so a
/// restored older-epoch copy with a higher term is not vouched whole. Epoch
/// 0: `s`, declared dead but running, wrote t3 at index 1 while `a` held
/// [t1, t2] committed. Re-form 1 took `a`'s log; `a` never voted in epoch 1.
#[test]
fn a_copy_that_never_voted_keys_its_epoch_at_term_zero() {
    let bases = [EpochBase {
        base_last: Some(EpochLogId {
            index: 1,
            epoch: 0,
            term: 2,
        }),
        first_index: 2,
        first_offset: None,
        lost_end: None,
    }];
    let rec = record(&["a"], &[], &bases, None);
    let a = at_epoch(copy("a", &[1, 2], Some(1), None), &bases);
    let s = kept(
        copy("s-kept", &[1, 3], Some(0), Some(3)),
        RotatedBy::Restore,
    );
    let plan = plan(
        &rec,
        vec![("a", report(a, vec![])), ("s", report(blank(), vec![s]))],
    );
    assert_eq!(plan.top, (1, 0));
    assert_eq!(plan.source, ("a", Source::Current));
    assert_eq!(
        plan.base_last,
        Some(EpochLogId {
            index: 1,
            epoch: 0,
            term: 2
        })
    );
}

/// A broker with no copy file holds the base yet has no id a membership
/// could name, so it is a learner.
#[test]
fn a_broker_without_a_copy_id_is_never_a_voter() {
    let rec = record(&["a", "b"], &[], &[], None);
    let mut b = copy("b", &[1, 1], Some(1), Some(1));
    b.copy = None;
    let plan = plan(
        &rec,
        vec![
            ("a", report(copy("a", &[1, 1], Some(1), Some(1)), vec![])),
            ("b", report(b, vec![])),
        ],
    );
    assert_eq!(plan.base_end(), 2);
    assert_eq!(
        plan.voters,
        vec![Voter {
            broker: "a",
            copy: 1,
            source: Source::Current
        }]
    );
    assert_eq!(plan.learners, vec!["b"]);
}

/// The base ends below what its source purged: the term there is not on
/// that disk, and the refusal says so.
#[test]
fn a_base_ending_in_a_purged_prefix_refuses_as_purged() {
    let bases = [EpochBase {
        base_last: Some(EpochLogId {
            index: 2,
            epoch: 0,
            term: 1,
        }),
        first_index: 5,
        first_offset: None,
        lost_end: None,
    }];
    let rec = record(&["a"], &[], &bases, None);
    let mut a = copy("a", &[1; 9], Some(8), Some(1));
    a.purged = Some(6);
    a.terms.retain(|index, _| *index >= 6);
    let reports = BTreeMap::from([("a", report(a, vec![]))]);
    assert_eq!(
        plan_reform(&rec, &reports),
        Err(Refused::Purged {
            broker: "a",
            index: 2
        })
    );
}

/// A vouch that ends inside a re-form's gap backs off to that epoch's base
/// end: the floor names index 3 of epoch 0, which re-form 1 put in its gap.
#[test]
fn a_base_never_ends_inside_a_gap() {
    let bases = [EpochBase {
        base_last: Some(EpochLogId {
            index: 1,
            epoch: 0,
            term: 1,
        }),
        first_index: 5,
        first_offset: None,
        lost_end: None,
    }];
    let rec = record(&["a", "d", "e"], &["d", "e"], &bases, floor(3, 0, 1));
    let a = at_epoch(copy_from("a", &[(0, 1), (1, 1), (5, 2)], Some(2)), &bases);
    let mut a = a;
    a.committed = Some(1);
    let plan = plan(&rec, vec![("a", report(a, vec![]))]);
    assert!(plan.marked.is_some());
    assert_eq!(
        plan.base_last,
        Some(EpochLogId {
            index: 1,
            epoch: 0,
            term: 1
        })
    );
    assert_eq!(plan.first_index, 6, "above the epoch-1 record at 5");
}

/// A vote above every entry flags a loss only when it cuts a copy: here the
/// one copy's commit already covers its whole log.
#[test]
fn a_vote_above_every_entry_that_cuts_nothing_needs_no_sign_off() {
    let rec = record(&["a"], &[], &[], None);
    let plan = plan(
        &rec,
        vec![("a", report(copy("a", &[1, 1], Some(1), Some(2)), vec![]))],
    );
    assert_eq!(plan.top, (0, 2));
    assert_eq!(plan.base_end(), 2);
    assert!(!plan.cut_by_vote);
    assert!(!plan.needs_accept_loss());
}

/// Epoch 0, placed {a, b, c}: `a` wrote X at 5 alone; `b`, elected by `b`
/// and `c`, committed W at 5, delivered, floor at 4; then `b` and `c` lost
/// their disks, which keeps no copy. Their empty currents never voted, so
/// the group is marked and `a` is cut to the floor, never served whole.
#[test]
fn a_wiped_copy_at_epoch_zero_marks_the_group() {
    let rec = record(&["a", "b", "c"], &[], &[], floor(4, 0, 1));
    let plan = plan(
        &rec,
        vec![
            ("a", report(copy("a", &[1; 6], Some(3), Some(1)), vec![])),
            ("b", report(blank(), vec![])),
            ("c", report(blank(), vec![])),
        ],
    );
    assert!(plan.marked.is_some());
    assert!(plan.needs_accept_loss());
    assert_eq!(plan.base_end(), 5, "X is not in the base");
    assert_eq!(plan.first_index, 6);
}

/// A re-form never gives out an index below an earlier epoch's first one,
/// even when no copy holds a record past that epoch's gap.
#[test]
fn the_first_index_never_goes_below_an_earlier_epochs() {
    let bases = [EpochBase {
        base_last: Some(EpochLogId {
            index: 1,
            epoch: 0,
            term: 1,
        }),
        first_index: 5,
        first_offset: None,
        lost_end: None,
    }];
    let rec = record(&["a"], &[], &bases, None);
    let a = at_epoch(copy("a", &[1, 1], Some(1), Some(2)), &bases);
    let plan = plan(&rec, vec![("a", report(a, vec![]))]);
    assert_eq!(plan.base_end(), 2);
    assert_eq!(plan.first_index, 5);
}

#[test]
fn a_plan_with_no_voter_refuses() {
    let rec = record(&["a"], &[], &[], None);
    let mut a = copy("a", &[1, 1], Some(1), Some(1));
    a.copy = None;
    let reports = BTreeMap::from([("a", report(a, vec![]))]);
    assert_eq!(plan_reform(&rec, &reports), Err(Refused::NoVoters));
}

/// `b` and `c` power-cut rotated in t1, and their kept copies (vote t1)
/// stay. Then `b` led t2 and committed W at 5 over `a`'s lone X at 5, and
/// only `b`'s and `c`'s shard directories were lost: the empty rotation
/// keeps nothing. The old power cuts name the copies they rotated into, not
/// the empty ones now current, so the group is marked and X is never
/// served whole. At epoch 0 and at a later epoch.
#[test]
fn an_older_power_cut_never_vouches_for_a_later_copy() {
    let bases = [EpochBase {
        base_last: Some(EpochLogId {
            index: 0,
            epoch: 0,
            term: 1,
        }),
        first_index: 1,
        first_offset: None,
        lost_end: None,
    }];
    for epoch in [0, 1] {
        let bases = &bases[..epoch];
        let rec = record(&["a", "b", "c"], &[], bases, floor(4, epoch as u64, 1));
        let lost = |name| {
            let old = copy(name, &[1; 5], Some(3), Some(1));
            let old = kept(at_epoch(old, bases), RotatedBy::PowerCut { to: 9 });
            let mut wiped = blank();
            wiped.copy = Some(10);
            report(wiped, vec![old])
        };
        let a = at_epoch(copy("a", &[1; 6], Some(3), Some(1)), bases);
        let plan = plan(
            &rec,
            vec![("a", report(a, vec![])), ("b", lost("b")), ("c", lost("c"))],
        );
        assert!(plan.marked.is_some(), "epoch {epoch}");
        assert!(plan.needs_accept_loss(), "epoch {epoch}");
        assert_eq!(plan.base_end(), 5, "epoch {epoch}: X is not in the base");
    }
}

/// Voters under the copy id [`copy`] gives.
fn set(brokers: &[&'static str]) -> BTreeSet<VoterId<&'static str>> {
    brokers.iter().map(|broker| (*broker, 1)).collect()
}

/// #2671: voters {a1, b1, c1}. A leads term 5 with uncommitted x at index 2
/// and is cut off; C wins term 6 on b1's vote and commits f at 2. B's disk
/// is replaced by b2, which keeps nothing; C dies. A, still leading term 5,
/// adds b2 as a learner, and b2 saves vote 5 and x. b2's vote is not b1's,
/// so b1 and c1 are an unknown majority and A's x is not served whole.
#[test]
fn a_replaced_disks_new_copy_never_stands_for_the_old_voter() {
    let rec = record(&["a", "b", "c"], &["c"], &[], None);
    let a = copy("a", &[1, 1, 5], Some(1), Some(5));
    let mut b2 = copy("b", &[1, 1, 5], Some(1), Some(5));
    b2.copy = Some(2);
    let plan = plan(
        &rec,
        vec![("a", report(a, vec![])), ("b", report(b2, vec![]))],
    );
    assert_eq!(
        plan.marked,
        Some(Marked::Majority {
            from: VoterSource::Seed,
            set: set(&["a", "b", "c"]),
            unknown: BTreeSet::from([("b", 1), ("c", 1)]),
        })
    );
    assert_eq!(plan.base_end(), 2, "x is not in the base");
    assert!(plan.needs_accept_loss());
}

/// At epoch 1, seed {a1, b1, c1}: b1 power-cuts into b2 and the control
/// plane orders {a1, b2, c1}. A, in term 5, commits the change, appends x at
/// 10 and is cut off. C wins term 7 on b2's vote and acks f at 10 on c1 and
/// b2. C is declared dead. b2's vote is of epoch 1 only if b2 reads as
/// epoch 1: one that reads as epoch 0 leaves it unknown, so {b2, c1} mark
/// the group and x is not served whole where f was acked. Read as epoch 1
/// (a power cut carries `raft-epoch`), b2's vote is the top and f is the base.
#[test]
fn a_current_copys_vote_counts_only_at_the_epoch_it_reads() {
    let bases = [EpochBase {
        base_last: Some(EpochLogId {
            index: 0,
            epoch: 0,
            term: 1,
        }),
        first_index: 1,
        first_offset: None,
        lost_end: None,
    }];
    let mut rec = record(&["a", "b", "c"], &["c"], &bases, None);
    rec.ordered = Some(vec![BTreeSet::from([("a", 1), ("b", 2), ("c", 1)])]);
    let mut terms = vec![1];
    terms.extend([5; 10]);
    let a = at_epoch(copy("a", &terms, Some(9), Some(5)), &bases);
    let b1 = kept(
        at_epoch(copy("b1", &terms[..10], Some(8), Some(5)), &bases),
        RotatedBy::PowerCut { to: 2 },
    );
    terms[10] = 7;
    let mut b2 = copy("b", &terms, Some(9), Some(7));
    b2.copy = Some(2);

    let without_epoch = plan(
        &rec,
        vec![
            ("a", report(a.clone(), vec![])),
            ("b", report(b2.clone(), vec![b1.clone()])),
        ],
    );
    assert!(without_epoch.marked.is_some());
    assert_eq!(without_epoch.base_end(), 10, "x is not in the base");
    assert!(without_epoch.needs_accept_loss());

    let carried = plan(
        &rec,
        vec![
            ("a", report(a, vec![])),
            ("b", report(at_epoch(b2, &bases), vec![b1])),
        ],
    );
    assert_eq!(carried.marked, None);
    assert_eq!(carried.top, (1, 7));
    assert_eq!(carried.base_last, floor(10, 1, 7), "f is the base");
}

/// A chain of power cuts from b1 to the running copy keeps b1's vote known:
/// each kept copy holds its newest vote.
#[test]
fn a_power_cut_chain_speaks_for_the_old_voter() {
    let rec = record(&["a", "b", "c"], &["c"], &[], None);
    let a = copy("a", &[1, 1, 5], Some(1), Some(5));
    let b1 = kept(
        copy("b1", &[1, 1], None, Some(5)),
        RotatedBy::PowerCut { to: 2 },
    );
    let mut b2 = kept(
        copy("b2", &[1, 1], None, Some(5)),
        RotatedBy::PowerCut { to: 3 },
    );
    b2.copy = Some(2);
    let mut b3 = copy("b", &[1, 1], None, None);
    b3.copy = Some(3);
    let plan = plan(
        &rec,
        vec![("a", report(a, vec![])), ("b", report(b3, vec![b1, b2]))],
    );
    assert_eq!(plan.marked, None);
    assert_eq!(plan.base_end(), 3, "a vouches for its whole log");
}

/// #2661: `a` led t1 and committed index 0 on `b`'s write; `b` fsynced and
/// reserved it but saved no commit; `c` held it unsynced. `a` is declared
/// dead and `c` loses power. One dead broker of three seeded voters leaves
/// every election needing a read vote, so `b` at the top term vouches for
/// its whole log and the base keeps index 0.
#[test]
fn one_dead_broker_of_three_keeps_a_read_copys_committed_entry() {
    let rec = record(&["a", "b", "c"], &["a"], &[], None);
    let b = reserved(copy("b", &[1], None, Some(1)), 0);
    let c = kept(copy("c", &[], None, Some(1)), RotatedBy::PowerCut { to: 1 });
    let plan = plan(
        &rec,
        vec![("b", report(b, vec![])), ("c", report(blank(), vec![c]))],
    );
    assert_eq!(plan.marked, None);
    assert_eq!(plan.base_end(), 1, "the committed entry is kept");
    assert_eq!(plan.source.0, "b");
    assert!(!plan.needs_accept_loss());
}

/// Two dead of three seeded voters could have elected a term no read vote
/// knows of, so `c` vouches only for its saved commit.
#[test]
fn two_dead_brokers_of_three_mark_the_group() {
    let rec = record(&["a", "b", "c"], &["a", "b"], &[], None);
    let c = copy("c", &[1], None, Some(1));
    let plan = plan(&rec, vec![("c", report(c, vec![]))]);
    assert_eq!(
        plan.marked,
        Some(Marked::Majority {
            from: VoterSource::Seed,
            set: set(&["a", "b", "c"]),
            unknown: set(&["a", "b"]),
        })
    );
    assert_eq!(plan.base_end(), 0);
}

/// A one-voter seed whose voter is dead is marked, though the placed set
/// (with a learner in it) would hold no dead majority.
#[test]
fn a_dead_single_seed_voter_marks_the_group() {
    let mut rec = record(&["a", "b"], &["a"], &[], None);
    rec.seed = Some(set(&["a"]));
    let b = copy("b", &[1], None, Some(1));
    let plan = plan(&rec, vec![("b", report(b, vec![]))]);
    assert_eq!(
        plan.marked,
        Some(Marked::Majority {
            from: VoterSource::Seed,
            set: set(&["a"]),
            unknown: set(&["a"]),
        })
    );
    assert_eq!(plan.base_end(), 0);
}

/// A joint change toward {c, d, e} with `d` and `e` dead: they are a
/// minority of the seed but a majority of the new half, which elects alone
/// in a joint config's second step. Both an ordered target and a membership
/// entry read mark the group.
#[test]
fn a_joint_target_with_a_dead_majority_marks_the_group() {
    let target = set(&["c", "d", "e"]);
    let mut rec = record(&["a", "b", "c", "d", "e"], &["d", "e"], &[], None);
    rec.seed = Some(set(&["a", "b", "c"]));
    let reports = || {
        ["a", "b", "c"]
            .map(|name| (name, report(copy(name, &[1], None, Some(1)), vec![])))
            .to_vec()
    };
    let majority = |from| Marked::Majority {
        from,
        set: target.clone(),
        unknown: set(&["d", "e"]),
    };

    rec.ordered = Some(vec![target.clone()]);
    let ordered = plan(&rec, reports());
    assert_eq!(ordered.marked, Some(majority(VoterSource::Ordered)));
    assert_eq!(ordered.base_end(), 0);

    rec.ordered = Some(Vec::new());
    let mut read = reports();
    read[2].1.memberships = Some(vec![set(&["a", "b", "c"]), target.clone()]);
    let member = plan(&rec, read);
    assert_eq!(member.marked, Some(majority(VoterSource::Membership("c"))));
    assert_eq!(member.base_end(), 0);
}

/// A voter set source that is not known marks the group.
#[test]
fn an_unknown_voter_set_marks_the_group() {
    let reports = || vec![("a", report(copy("a", &[1], None, Some(1)), vec![]))];
    let mut rec = record(&["a"], &[], &[], None);
    rec.seed = None;
    assert_eq!(
        plan(&rec, reports()).marked,
        Some(Marked::Unknown(VoterSource::Seed))
    );
    let mut rec = record(&["a"], &[], &[], None);
    rec.ordered = None;
    assert_eq!(
        plan(&rec, reports()).marked,
        Some(Marked::Unknown(VoterSource::Ordered))
    );
    let mut read = reports();
    read[0].1.memberships = None;
    assert_eq!(
        plan(&record(&["a"], &[], &[], None), read).marked,
        Some(Marked::Unknown(VoterSource::Membership("a")))
    );
}

/// #2602: `b` installed a purge snapshot whose trim was at 9 with floor 7,
/// then lost its log above it. The new epoch gives out nothing at or below
/// the trim, though no copy holds a record there.
#[test]
fn a_reform_after_a_purge_starts_past_the_carried_floor() {
    let rec = record(&["a", "b"], &[], &[], None);
    let mut b = copy("b", &[1, 1], Some(1), Some(1));
    b.floor = Some(crate::disk_log::CarriedFloor {
        offset: 9,
        floor: 7,
        headers: bytes::Bytes::new(),
    });
    let a = copy("a", &[1, 1], Some(1), Some(1));
    let plan = plan(
        &rec,
        vec![("a", report(a, vec![])), ("b", report(b, vec![]))],
    );
    assert!(
        plan.first_index >= 10,
        "first index {} reuses an offset below the carried trim",
        plan.first_index
    );
}

/// #2602 (ReformKeepsOwnFloor): copies with floors 3 and 5. The plan carries
/// 5, with the headers of the copy that held it, and gives out nothing at or
/// below its trim.
#[test]
fn a_reform_carries_the_highest_floor_read() {
    let floor = |offset, floor, headers: &'static [u8]| {
        Some(crate::disk_log::CarriedFloor {
            offset,
            floor,
            headers: bytes::Bytes::from_static(headers),
        })
    };
    let rec = record(&["a", "b"], &[], &[], None);
    let mut a = copy("a", &[1, 1], Some(1), Some(1));
    a.floor = floor(3, 3, b"three");
    let mut b = copy("b", &[1, 1], Some(1), Some(1));
    b.floor = floor(5, 5, b"five");
    let plan = plan(
        &rec,
        vec![("a", report(a, vec![])), ("b", report(b, vec![]))],
    );
    assert_eq!(plan.floor, floor(5, 5, b"five"));
    assert!(plan.first_index >= 6, "first index {}", plan.first_index);
}

/// The record the control plane builds at epoch 0 from level 47: the seed
/// is the epoch's first target and every target ordered since is on
/// `ordered`, here a second one after c's copy was wiped before the group
/// formed. With every broker alive and read, nothing is marked; the same
/// record without a seed (written below the level) is marked.
#[test]
fn a_recorded_seed_with_every_broker_read_is_unmarked() {
    let mut rec = record(&["a", "b", "c"], &[], &[], floor(1, 0, 1));
    let rewiped: BTreeSet<_> = [("a", 1), ("b", 1), ("c", 2)].into_iter().collect();
    rec.ordered = Some(vec![set(&["a", "b", "c"]), rewiped]);
    let mut c2 = copy("c", &[1, 1], Some(1), Some(1));
    c2.copy = Some(2);
    let reports = || {
        vec![
            ("a", report(copy("a", &[1, 1], Some(1), Some(1)), vec![])),
            ("b", report(copy("b", &[1, 1], Some(1), Some(1)), vec![])),
            ("c", report(c2.clone(), vec![])),
        ]
    };
    let plan = plan(&rec, reports());
    assert_eq!(plan.marked, None);
    assert!(!plan.needs_accept_loss());

    rec.seed = None;
    let reports: BTreeMap<_, _> = reports().into_iter().collect();
    let unseeded = plan_reform(&rec, &reports).expect("a plan");
    assert_eq!(unseeded.marked, Some(Marked::Unknown(VoterSource::Seed)));
}

/// A whole-cluster restore as `FelixRaftRestore.tla` has it: `a` was the
/// leader, its directory was copied and cut back to the point at 6, `b` and
/// `c` lost their copies. The restored floor names index 3 and the copy
/// reserved up to 7.
fn restored_trio(
    restore: RestoreAt,
) -> (
    GroupRecord<&'static str>,
    Vec<(&'static str, BrokerReport<&'static str>)>,
) {
    let mut rec = record(&["a", "b", "c"], &[], &[], floor(3, 0, 1));
    rec.restore = Some(restore);
    let cut = kept(
        reserved(ending_at(copy("a", &[1; 6], Some(5), Some(1)), 6), 7),
        RotatedBy::Restore,
    );
    let reports = vec![
        ("a", report(blank(), vec![cut])),
        ("b", report(blank(), vec![])),
        ("c", report(blank(), vec![])),
    ];
    (rec, reports)
}

/// A restore at `end` with `gap`, planned at the Unix epoch, so the time
/// line adds nothing past the gap.
fn restore_from(end: u64, gap: u64) -> RestoreAt {
    RestoreAt {
        end,
        gap,
        planned_at_millis: 0,
    }
}

const R: u64 = RESTORE_OFFSETS_PER_MILLI;

/// The fastest a shard is taken to give out offsets: half the time line's
/// slope.
const RATE: u64 = R / 2;

/// The first index `restored_trio` plans for `restore`.
fn restored_first(restore: RestoreAt) -> u64 {
    let (rec, reports) = restored_trio(restore);
    plan(&rec, reports).first_index
}

/// The last offset an epoch starting at `first` at `start` gives out by
/// `now`, at the fastest rate allowed.
fn last_given(first: u64, start: u64, now: u64) -> u64 {
    first + RATE * (now - start)
}

#[test]
fn a_restore_starts_its_epoch_past_the_point_plus_the_gap() {
    let (rec, reports) = restored_trio(restore_from(6, DEFAULT_OFFSET_GAP));
    let plan = plan(&rec, reports);
    assert_eq!(plan.base_end(), 6);
    assert_eq!(plan.first_index, DEFAULT_OFFSET_GAP);
    assert_eq!(plan.offset_gap, Some(DEFAULT_OFFSET_GAP));
    assert!(
        plan.needs_accept_loss(),
        "the rotated copies' votes are unknown"
    );

    let at = RestoreAt {
        planned_at_millis: 1_000,
        ..restore_from(6, DEFAULT_OFFSET_GAP)
    };
    assert_eq!(restored_first(at), R * 1_000 + DEFAULT_OFFSET_GAP);
}

/// `FelixRaftRestoreLeaderMoved`: `a` stopped leading after the point and
/// fell behind, `b` and `c` acknowledged 6..=9, and `a`'s directory was
/// copied with its reservation still at 7. Neither restored file knows of
/// 8 or 9, so a restore planned with no time line would give out 8 again;
/// one whose line does not clear the restored floor is refused instead. The
/// lost cluster gave those out before the plan, below the line.
#[test]
fn a_leader_that_moved_after_the_point_is_below_the_time_line() {
    let acked_after = 6..=9;
    let (rec, reports) = restored_trio(restore_from(6, 0));
    let reports: BTreeMap<_, _> = reports.into_iter().collect();
    assert_eq!(
        plan_reform(&rec, &reports),
        Err(Refused::LineBehind {
            line: 0,
            given: 3,
            gap: 0
        })
    );

    let at = RestoreAt {
        planned_at_millis: 1_800_000_000_000,
        ..restore_from(6, 0)
    };
    assert!(restored_first(at) > *acked_after.end());
}

/// Fable's first case: restore backup B, take backup A 17 hours later
/// from the restored epoch (so A ends past B's end plus 2^40), restore A,
/// then restore B again an hour after that. B's second epoch starts on the
/// time line, past everything A's epoch gave out.
#[test]
fn an_older_backup_restored_after_a_newer_one_starts_past_it() {
    let t0 = 1_800_000_000_000;
    let hour = 3_600_000;
    let b = RestoreAt {
        end: 6,
        gap: DEFAULT_OFFSET_GAP,
        planned_at_millis: t0,
    };
    let b_first = restored_first(b);
    let a_taken = t0 + 17 * hour;
    let a_end = last_given(b_first, t0, a_taken);
    assert!(a_end >= b.end + DEFAULT_OFFSET_GAP);

    let t1 = a_taken + 60_000;
    let a_first = RestoreAt {
        end: a_end,
        gap: DEFAULT_OFFSET_GAP,
        planned_at_millis: t1,
    }
    .first_index()
    .unwrap()
    .max(a_end + 1);
    let t2 = t1 + hour;
    let again = restored_first(RestoreAt {
        planned_at_millis: t2,
        ..b
    });
    let given = last_given(a_first, t1, t2);
    assert!(again > given, "{again} <= {given}");
}

/// Fable's second case: two drills of one backup. The point's time comes
/// from the operator's host, which may run ahead of the control plane;
/// the first index never reads it, so the drills differ by their plan
/// times alone.
#[test]
fn two_drills_of_one_backup_never_share_an_offset() {
    let backup = restore_from(6, DEFAULT_OFFSET_GAP);
    let t1 = 1_800_000_000_000;
    let first = restored_first(RestoreAt {
        planned_at_millis: t1,
        ..backup
    });
    let t2 = t1 + 60_000;
    let second = restored_first(RestoreAt {
        planned_at_millis: t2,
        ..backup
    });
    let given = last_given(first, t1, t2);
    assert!(second > given, "{second} <= {given}");
}

/// The control-plane leader that plans the second restore runs a slower
/// clock. A skew of `s` on each plan costs `4 s` of true time between the
/// restores at half the line's slope; a second restore 20 minutes later
/// with clocks 5 minutes off either way still starts past the first epoch.
#[test]
fn a_slower_leader_clock_within_the_bound_starts_past_the_first() {
    let t1 = 1_800_000_000_000;
    let skew = 5 * 60_000;
    let between = 4 * skew + 1;
    let first = restored_first(RestoreAt {
        planned_at_millis: t1 + skew,
        ..restore_from(6, DEFAULT_OFFSET_GAP)
    });
    let t2 = t1 + between;
    let second = restored_first(RestoreAt {
        planned_at_millis: t2 - skew,
        ..restore_from(6, DEFAULT_OFFSET_GAP)
    });
    let given = last_given(first, t1, t2);
    assert!(second > given, "{second} <= {given}");
}

#[test]
fn a_plan_time_past_the_last_index_refuses() {
    let late = RestoreAt {
        planned_at_millis: u64::MAX / R + 1,
        ..restore_from(6, 0)
    };
    let (rec, reports) = restored_trio(late);
    let reports: BTreeMap<_, _> = reports.into_iter().collect();
    assert_eq!(
        plan_reform(&rec, &reports),
        Err(Refused::RestoreTooLate {
            planned_at_millis: late.planned_at_millis
        })
    );
}

/// A copy cut anywhere but the point is refused rather than re-formed: below
/// it drops acknowledged records, above it keeps ones the point left out.
#[test]
fn a_restore_whose_base_misses_the_point_refuses() {
    for point in [5, 7] {
        let (rec, reports) = restored_trio(restore_from(point, DEFAULT_OFFSET_GAP));
        let reports: BTreeMap<_, _> = reports.into_iter().collect();
        assert_eq!(
            plan_reform(&rec, &reports),
            Err(Refused::NotAtPoint { base_end: 6, point })
        );
    }
}

#[test]
fn a_gap_past_the_last_index_refuses() {
    let (rec, reports) = restored_trio(RestoreAt {
        planned_at_millis: 1,
        ..restore_from(6, u64::MAX - 5)
    });
    let reports: BTreeMap<_, _> = reports.into_iter().collect();
    assert!(matches!(
        plan_reform(&rec, &reports),
        Err(Refused::RestoreTooLate { .. })
    ));
}

/// The control plane wrote the restore's epoch and went down before every
/// copy opened it, so the operator plans again without naming the point.
/// The written base carries the gap, and the next epoch starts past it.
#[test]
fn the_gap_outlives_a_crash_mid_restore() {
    let first = 6 + DEFAULT_OFFSET_GAP;
    let bases = [EpochBase {
        base_last: Some(EpochLogId {
            index: 5,
            epoch: 0,
            term: 1,
        }),
        first_index: first,
        first_offset: None,
        lost_end: None,
    }];
    let rec = record(&["a", "b", "c"], &[], &bases, None);
    let a = at_epoch(copy("a", &[1; 6], Some(5), Some(1)), &bases);
    let plan = plan(
        &rec,
        vec![
            ("a", report(a, vec![])),
            ("b", report(blank(), vec![])),
            ("c", report(blank(), vec![])),
        ],
    );
    assert_eq!(plan.base_end(), 6);
    assert_eq!(plan.first_index, first);
    assert_eq!(plan.offset_gap, None);
}

/// A restore whose record holds an earlier epoch on the time line: `a`'s
/// copy comes from a backup taken before that epoch, cut at the point 6.
fn restore_after_line_epoch(
    earlier_first: u64,
    restore: RestoreAt,
) -> Result<u64, Refused<&'static str>> {
    let bases = [EpochBase {
        base_last: floor(5, 0, 1),
        first_index: earlier_first,
        first_offset: None,
        lost_end: None,
    }];
    let mut rec = record(&["a", "b", "c"], &[], &bases, None);
    rec.restore = Some(restore);
    let cut = kept(
        ending_at(copy("a", &[1; 6], Some(5), Some(1)), 6),
        RotatedBy::Restore,
    );
    let reports: BTreeMap<_, _> = [
        ("a", report(blank(), vec![cut])),
        ("b", report(blank(), vec![])),
        ("c", report(blank(), vec![])),
    ]
    .into_iter()
    .collect();
    plan_reform(&rec, &reports).map(|plan| plan.first_index)
}

/// The earlier epoch was planned on a clock 2 minutes ahead, and the next
/// restore comes 2 minutes and 1 ms later on a correct clock. Its line is
/// only 1 ms above the earlier first index, while that epoch can have given
/// out 2 minutes of offsets past it. Being above the earlier first index is
/// not enough: the restore is refused until the line is a full gap past it,
/// and then it clears everything that epoch gave out.
#[test]
fn a_restore_after_an_epoch_planned_on_a_fast_clock_waits_for_a_full_gap() {
    let t0 = 1_800_000_000_000;
    let ahead = 2 * 60_000;
    let earlier = R * (t0 + ahead) + DEFAULT_OFFSET_GAP;
    let at = |now: u64| RestoreAt {
        end: 6,
        gap: DEFAULT_OFFSET_GAP,
        planned_at_millis: now,
    };
    let soon = t0 + ahead + 1;
    assert_eq!(
        restore_after_line_epoch(earlier, at(soon)),
        Err(Refused::LineBehind {
            line: earlier + R,
            given: earlier,
            gap: DEFAULT_OFFSET_GAP
        }),
        "{} offsets of the earlier epoch would be given out again",
        last_given(earlier, t0, soon) - (earlier + R)
    );
    let gap_millis = MIN_OFFSET_GAP / R;
    let later = t0 + ahead + gap_millis + 1;
    assert!(restore_after_line_epoch(earlier, at(later - 1)).is_err());
    let first = restore_after_line_epoch(earlier, at(later)).expect("a plan");
    assert!(first > last_given(earlier, t0, later));
}

/// Every mix of an earlier epoch's gap, this restore's gap and the earlier
/// clock running ahead by up to `MIN_OFFSET_GAP / R` (about four minutes):
/// the first plan the bound lets through starts past everything the earlier
/// epoch gave out, and the wait is bounded. An earlier gap larger than this
/// restore's is the case a full gap above the earlier first index alone
/// lets through 18 hours on with half a terabyte of offsets reused.
#[test]
fn the_first_restore_the_line_lets_through_clears_the_earlier_epoch() {
    let t0 = 1_800_000_000_000;
    let gaps = [MIN_OFFSET_GAP, 1 << 36, MAX_OFFSET_GAP];
    let skew_bound = MIN_OFFSET_GAP / R;
    for ahead in [0, skew_bound / 2, skew_bound] {
        for earlier_gap in gaps {
            for gap in gaps {
                let earlier = R * (t0 + ahead) + earlier_gap;
                let at = |elapsed: u64| RestoreAt {
                    end: 6,
                    gap,
                    planned_at_millis: t0 + elapsed,
                };
                let (mut low, mut high) = (0, 1 << 30);
                assert!(restore_after_line_epoch(earlier, at(high)).is_ok());
                while low + 1 < high {
                    let mid = (low + high) / 2;
                    match restore_after_line_epoch(earlier, at(mid)) {
                        Ok(_) => high = mid,
                        Err(Refused::LineBehind { .. }) => low = mid,
                        Err(other) => panic!("{other:?}"),
                    }
                }
                let first = restore_after_line_epoch(earlier, at(high)).expect("a plan");
                let given = last_given(earlier, t0, t0 + high);
                assert!(
                    first > given,
                    "ahead {ahead} ms, gaps {earlier_gap} then {gap}: \
                     {first} <= {given} after {high} ms"
                );
                assert!(high <= ahead + 2 * (MAX_OFFSET_GAP / R), "waited {high} ms");
            }
        }
    }
}

/// A floor reported near the line refuses the restore like an earlier
/// epoch's first index does: the floor is below what the epoch gave out.
#[test]
fn a_restore_waits_for_the_line_to_clear_the_floor() {
    let now = 1_800_000_000_000;
    let line = R * now + DEFAULT_OFFSET_GAP;
    let mut rec = record(&["a", "b", "c"], &[], &[], None);
    rec.offset_floor = Some(line - MIN_OFFSET_GAP);
    rec.restore = Some(RestoreAt {
        end: 6,
        gap: DEFAULT_OFFSET_GAP,
        planned_at_millis: now,
    });
    let cut = kept(
        ending_at(copy("a", &[1; 6], Some(5), Some(1)), 6),
        RotatedBy::Restore,
    );
    let reports: BTreeMap<_, _> = [
        ("a", report(blank(), vec![cut])),
        ("b", report(blank(), vec![])),
        ("c", report(blank(), vec![])),
    ]
    .into_iter()
    .collect();
    assert_eq!(
        plan_reform(&rec, &reports),
        Err(Refused::LineBehind {
            line,
            given: line - MIN_OFFSET_GAP,
            gap: DEFAULT_OFFSET_GAP
        })
    );
}

/// The refusal says how long until the line clears, that a short gap is
/// what makes a wait long, and points at the clock only when the wait is
/// longer than agreeing clocks need.
#[test]
fn a_line_behind_says_how_long_to_wait() {
    use crate::raft_copy::vouch::line_behind_reason;
    let given = R * 1_800_000_000_000 + DEFAULT_OFFSET_GAP;
    // Planned in the same millisecond as the epoch it follows: 2^18 ms, the
    // 4.4 minutes the docs give.
    let why = line_behind_reason(given, DEFAULT_OFFSET_GAP, given);
    assert!(why.contains("clears in about 4.4 min"), "{why}");
    assert!(!why.contains("default gap"), "{why}");
    assert!(!why.contains("clock"), "{why}");
    // The same moment with the smallest gap: about 37 hours, all of it the
    // gap's doing.
    let short = given - DEFAULT_OFFSET_GAP + MIN_OFFSET_GAP;
    let why = line_behind_reason(short, MIN_OFFSET_GAP, given);
    assert!(why.contains("clears in about 37.3 h"), "{why}");
    assert!(why.contains("which the default gap avoids"), "{why}");
    assert!(!why.contains("clock"), "{why}");
    // A clock an hour behind the one that planned the epoch.
    let behind = given - R * 3_600_000;
    let why = line_behind_reason(behind, DEFAULT_OFFSET_GAP, given);
    assert!(why.contains("clears in about 64.4 min"), "{why}");
    assert!(why.contains("check that this clock is not behind"), "{why}");
}

/// A plan records its first offset, which is its first index until the
/// bounds move to offsets, and where its lost offsets end: the record's
/// committed next offset, capped at the first offset.
#[test]
fn a_plan_records_its_first_offset_and_lost_end() {
    let mut rec = record(&["a"], &[], &[], None);
    let reports = || vec![("a", report(copy("a", &[1, 1, 1], Some(1), Some(1)), vec![]))];
    let planned = plan(&rec, reports());
    let first = planned.first_index;
    assert_eq!((planned.first_offset, planned.lost_end), (first, None));

    rec.next_offset = Some(first - 1);
    let planned = plan(&rec, reports());
    assert_eq!(planned.first_offset, first);
    let end = planned.base_last.map_or(0, |last| last.index + 1);
    assert_eq!(planned.lost_end, Some((first - 1).max(end)));

    rec.next_offset = Some(first + 50);
    assert_eq!(plan(&rec, reports()).lost_end, Some(first));

    // A committed next offset below the base's end loses nothing: the range
    // is empty at the base's end, never below it.
    rec.next_offset = Some(0);
    assert_eq!(plan(&rec, reports()).lost_end, Some(end));
}

/// A copy's bases match the record's by log id: a copy started before the
/// record kept the bases' offsets holds none, and is not refused for it.
#[test]
fn a_copy_without_the_bases_offsets_matches_a_record_with_them() {
    let bare = EpochBase::without_offsets(None, 3);
    let recorded = EpochBase {
        first_offset: Some(3),
        lost_end: Some(2),
        ..bare
    };
    let rec = record(&["a"], &[], &[recorded], None);
    let a = at_epoch(copy_from("a", &[(3, 1)], Some(1)), &[bare]);
    let reports: BTreeMap<_, _> = [("a", report(a, vec![]))].into_iter().collect();
    let planned = plan_reform(&rec, &reports);
    assert!(
        !matches!(planned, Err(Refused::BasesDiffer(_))),
        "{planned:?}"
    );
}

/// The relaxed crash in step 4 of `docs/raft-batch-entries-design.md`: the
/// base ends at index 100, where blanks leave its next offset at 95. The
/// lost tail at indexes 100 and 101 held batches that acknowledged offsets
/// 95 to 104, which `b` and `c` counted under a reservation through index
/// 101 and offset 105 before a power cut took them. No disk holds any of
/// it, so only the reservations say how far offsets went.
fn relaxed_crash(offsets: bool, reserved_offset: Option<u64>) -> ReformPlan<&'static str> {
    let mut rec = record(&["a", "b", "c"], &[], &[], floor(99, 0, 1));
    rec.offset_floor = Some(99);
    // The leader reported its commit at index 99 before the crash.
    rec.next_offset = Some(95);
    rec.offsets = offsets;
    let terms = [1; 100];
    let cut = |name| {
        let mut read = reserved(copy(name, &terms, Some(99), Some(1)), 101);
        read.reserved_offset = reserved_offset;
        kept(read, RotatedBy::PowerCut { to: 1 })
    };
    plan(
        &rec,
        vec![
            ("a", report(copy("a", &terms, Some(99), Some(1)), vec![])),
            ("b", report(blank(), vec![cut("b")])),
            ("c", report(blank(), vec![cut("c")])),
        ],
    )
}

/// Every acknowledged offset of the lost tail is below the new epoch's
/// first offset, though its first index (102) is not above them.
#[test]
fn a_relaxed_crash_never_gives_an_acknowledged_offset_out_again() {
    let plan = relaxed_crash(true, Some(105));
    assert_eq!(plan.base_end(), 100);
    assert_eq!(plan.first_index, 102, "past the reserved index");
    assert!(
        plan.first_offset > 104,
        "offsets 95..=104 were acknowledged; the epoch starts at {}",
        plan.first_offset
    );
    assert_eq!(plan.first_offset, 105);
    // Clamped at the base's end, read as its index.
    assert_eq!(plan.lost_end, Some(100));
}

/// A broker that predates the reservation's offset reports none, and the
/// reserved index plus one stands in, as `raft-reserved` v1 reads.
#[test]
fn a_reservation_without_an_offset_reads_as_its_index() {
    let plan = relaxed_crash(true, None);
    assert_eq!(plan.first_offset, 102);
}

/// Until the fleet finalizes `raft_reform_offsets` the plan starts the
/// offsets at the first index, which every broker derives by itself.
#[test]
fn without_the_fleet_gate_the_first_offset_is_the_first_index() {
    let plan = relaxed_crash(false, Some(105));
    assert_eq!(plan.first_offset, plan.first_index);
    assert_eq!(plan.first_offset, 102);
}

/// Each offset bound counts on its own: the floor's next offset, and an
/// earlier epoch's first offset, each above every index bound.
#[test]
fn the_first_offset_is_the_highest_offset_bound() {
    let base = EpochBase {
        base_last: None,
        first_index: 10,
        first_offset: Some(500),
        lost_end: None,
    };
    let mut rec = record(&["a"], &[], &[base], None);
    rec.offsets = true;
    let a = at_epoch(copy_from("a", &[(10, 1), (11, 1)], Some(1)), &[base]);
    let mut a = a;
    a.committed = Some(11);
    let planned = plan(&rec, vec![("a", report(a.clone(), vec![]))]);
    assert_eq!(planned.first_index, 12);
    assert_eq!(planned.first_offset, 500, "an earlier epoch's first offset");

    rec.next_offset = Some(900);
    let planned = plan(&rec, vec![("a", report(a, vec![]))]);
    assert_eq!(planned.first_offset, 900, "the floor's next offset");
    assert_eq!(planned.lost_end, Some(900));
}

/// A copy past the offset-rule marker, whose blanks left its next offset
/// at 60 by index 100, reports that offset with the survey.
fn marked_copy() -> CopyRead {
    let mut a = copy("a", &[1; 100], Some(99), Some(1));
    a.next_offset = Some(60);
    a.ends.insert(99, 60);
    a
}

/// The copy's reported next offset bounds the first offset, not its next
/// index, which runs ahead of it once blanks take no offset.
#[test]
fn a_copy_bounds_the_first_offset_by_its_reported_next_offset() {
    let mut rec = record(&["a"], &[], &[], None);
    rec.offsets = true;
    let planned = plan(&rec, vec![("a", report(marked_copy(), vec![]))]);
    assert_eq!(planned.base_end(), 100);
    assert_eq!(planned.first_index, 100);
    assert_eq!(planned.first_offset, 60);
}

/// The lost range starts at the base's next offset, read from the copy the
/// base came from, not at its next index.
#[test]
fn the_lost_range_starts_at_the_base_s_next_offset() {
    let mut rec = record(&["a"], &[], &[], None);
    rec.offsets = true;
    rec.next_offset = Some(70);
    let planned = plan(&rec, vec![("a", report(marked_copy(), vec![]))]);
    assert_eq!(planned.first_offset, 70);
    assert_eq!(planned.lost_end, Some(70), "offsets 60..70 were committed");

    // A floor behind the base loses nothing: the range is empty at 60.
    rec.next_offset = Some(50);
    let planned = plan(&rec, vec![("a", report(marked_copy(), vec![]))]);
    assert_eq!(planned.first_offset, 60);
    assert_eq!(planned.lost_end, Some(60));

    // The base ends below the source copy's last entry, at its saved
    // commit: `b`'s higher term cuts `a` there. Its next offset is the one
    // `a` reported at that index.
    let mut a = marked_copy();
    a.committed = Some(49);
    a.ends.insert(49, 30);
    let b = copy("b", &[2; 40], None, Some(2));
    let mut rec = record(&["a", "b"], &[], &[], None);
    rec.offsets = true;
    rec.next_offset = Some(40);
    let planned = plan(
        &rec,
        vec![("a", report(a, vec![])), ("b", report(b, vec![]))],
    );
    assert_eq!(planned.source.0, "a");
    assert_eq!(planned.base_end(), 50);
    assert_eq!(planned.first_offset, 60);
    assert_eq!(planned.lost_end, Some(40));
}

/// A restore of `cut`, the leader's copy as `restore-point` left it, at the
/// offset `point`: the other two brokers come back empty.
fn restored_at(
    cut: CopyRead,
    point: u64,
) -> Result<ReformPlan<&'static str>, Refused<&'static str>> {
    let mut rec = record(&["a", "b", "c"], &[], &[], None);
    rec.restore = Some(restore_from(point, DEFAULT_OFFSET_GAP));
    let reports: BTreeMap<_, _> = [
        ("a", report(blank(), vec![kept(cut, RotatedBy::Restore)])),
        ("b", report(blank(), vec![])),
        ("c", report(blank(), vec![])),
    ]
    .into_iter()
    .collect();
    plan_reform(&rec, &reports)
}

/// Eight entries that hold five records: a leader's blank and the
/// offset-rule marker below them, and a membership change at the tail. The
/// point is the offset 5, three below the base's next index.
#[test]
fn a_restored_base_with_entries_that_hold_no_record_ends_at_the_point() {
    let cut = ending_at(copy("a", &[1; 8], Some(7), Some(1)), 5);
    let plan = restored_at(cut.clone(), 5).expect("a plan");
    assert_eq!(plan.base_end(), 8);
    assert_eq!(plan.source.0, "a");

    // The next index is not the point, though it is where the log ends.
    assert_eq!(
        restored_at(cut.clone(), 8),
        Err(Refused::NotAtPoint {
            base_end: 5,
            point: 8
        })
    );
    // A copy cut one record short of the point, or one past it.
    for point in [4, 6] {
        assert_eq!(
            restored_at(cut.clone(), point),
            Err(Refused::NotAtPoint { base_end: 5, point })
        );
    }
}

/// Four entries that hold nine records, as batch entries do: the base's
/// next index is 4 and the point 9. A copy whose index happens to equal a
/// point is still held to its offset.
#[test]
fn a_restored_base_of_batch_entries_ends_at_the_point() {
    let cut = ending_at(copy("a", &[1; 4], Some(3), Some(1)), 9);
    assert_eq!(restored_at(cut.clone(), 9).expect("a plan").base_end(), 4);
    assert_eq!(
        restored_at(cut, 4),
        Err(Refused::NotAtPoint {
            base_end: 9,
            point: 4
        })
    );
}

/// The base ends below the copy's last entry, at its saved commit, so its
/// end comes from the probe there. Index 5 holds the last record below the
/// point 4, and 6 and 7 hold none: a base that ends at any of the three
/// holds every record below the point and none past it. One that ends at
/// index 4 is a record short.
#[test]
fn a_restored_base_may_end_at_any_entry_that_ends_at_the_point() {
    let read = |committed: u64| {
        let mut read = ending_at(copy("a", &[1; 8], Some(committed), Some(1)), 4);
        read.ends = [(4, 3), (5, 4), (6, 4)].into_iter().collect();
        read
    };
    for committed in [5, 6, 7] {
        let plan = restored_at(read(committed), 4).expect("a plan");
        assert_eq!(plan.base_end(), committed + 1);
    }
    assert_eq!(
        restored_at(read(4), 4),
        Err(Refused::NotAtPoint {
            base_end: 3,
            point: 4
        })
    );
}

/// A report that leaves out where the base ends in offsets is refused: the
/// index plus one is an upper bound, and equal to the point only by chance.
#[test]
fn a_restore_never_guesses_where_its_base_ends() {
    // The last entry's end, and a probed entry's.
    let unsaid = copy("a", &[1; 6], Some(5), Some(1));
    let mut below = ending_at(copy("a", &[1; 6], Some(4), Some(1)), 6);
    below.ends.insert(5, 6);
    for (cut, index) in [(unsaid, 5), (below, 4)] {
        assert_eq!(
            restored_at(cut, index + 1),
            Err(Refused::NoEndOffset { broker: "a", index })
        );
    }

    // The survey blocks the shard with the reason; no further probe helps.
    let rec = GroupRecord {
        incarnation: INC,
        bases: Vec::new(),
        floor: None,
        offset_floor: None,
        next_offset: None,
        placed: Some(["a".to_string()].into()),
        dead: BTreeSet::new(),
        seed: Some([("a".to_string(), 1)].into()),
        ordered: Some(Vec::new()),
        restore: Some(restore_from(6, DEFAULT_OFFSET_GAP)),
        offsets: false,
    };
    let cut = kept(copy("a", &[1; 6], Some(5), Some(1)), RotatedBy::Restore);
    let reports: BTreeMap<String, BrokerReport<String>> = [(
        "a".to_string(),
        BrokerReport {
            leads: false,
            names: BTreeSet::new(),
            memberships: Some(Vec::new()),
            copies: BrokerCopies {
                current: blank(),
                kept: vec![cut],
            },
        },
    )]
    .into_iter()
    .collect();
    let SurveyStep::Blocked(why) = survey_step(&rec, &reports, &BTreeSet::new()) else {
        panic!("a plan from a guessed end");
    };
    assert!(
        why.contains("at which offset the entry at index 5 ends"),
        "{why}"
    );
}

/// An empty base ends at offset 0, so only a point at 0 takes it.
#[test]
fn an_empty_restored_base_ends_at_offset_zero() {
    assert_eq!(restored_at(blank(), 0).expect("a plan").base_last, None);
    assert_eq!(
        restored_at(blank(), 1),
        Err(Refused::NotAtPoint {
            base_end: 0,
            point: 1
        })
    );
}
