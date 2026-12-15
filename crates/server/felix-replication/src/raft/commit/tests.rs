//! `Commits` driven by entry sequences alone, with no Raft group: the
//! offsets each entry takes, the read bound, the runs that hold no record
//! and the terms of offsets.

use std::ops::Range;

use felix_storage::raft_log::LogPoint;

use super::*;

/// A blank, a membership change or a trim: an entry that holds no record.
const QUIET: Holds = Holds::Nothing;

/// A member's tracker with what the state machine keeps beside it.
struct Member {
    commits: Commits,
    quiet: Range<u64>,
    skipped: Vec<(u64, u64)>,
}

impl Member {
    fn new() -> Self {
        Self::from(Commits::default())
    }

    fn from(commits: Commits) -> Self {
        Self {
            commits,
            quiet: 0..0,
            skipped: Vec::new(),
        }
    }

    /// Apply `holds` as the entry at `index` of `term`, and say what its
    /// write is told.
    fn apply(&mut self, term: u64, index: u64, holds: Holds) -> (u64, u64) {
        let at = LogPoint {
            term,
            index: Index::new(index),
        };
        let took = self
            .commits
            .apply(at, holds, &mut self.quiet, &mut self.skipped);
        (took.base, took.end)
    }

    /// Apply `entries` of `term` at the indexes after the last applied.
    fn run(&mut self, term: u64, entries: &[Holds]) -> Vec<(u64, u64)> {
        entries
            .iter()
            .map(|holds| {
                let index = self.commits.applied().map_or(0, |at| at.index.get() + 1);
                self.apply(term, index, *holds)
            })
            .collect()
    }
}

#[test]
fn below_the_marker_every_entry_takes_one_offset() {
    let mut member = Member::new();
    let took = member.run(
        1,
        &[
            QUIET,
            Holds::Record,
            QUIET,
            Holds::Record,
            Holds::Record,
            QUIET,
        ],
    );
    let expected: Vec<_> = (0..6).map(|index| (index, index + 1)).collect();
    assert_eq!(took, expected);
    for (index, (_, end)) in took.iter().enumerate() {
        assert_eq!(end_without_marker(Index::new(index as u64)), *end);
    }
    assert_eq!(member.commits.read_bound(), 6);
    assert!(!member.commits.switched());
    // The records at 1 and 3 each have one quiet offset just below them.
    assert_eq!(member.skipped, vec![(1, 1), (3, 1)]);
    assert_eq!(member.commits.records_end(6), 5);
}

#[test]
fn past_the_marker_only_records_take_offsets() {
    let mut member = Member::new();
    let took = member.run(
        1,
        &[
            QUIET,
            Holds::Marker,
            Holds::Record,
            QUIET,
            Holds::Record,
            Holds::Record,
            QUIET,
            Holds::Record,
        ],
    );
    assert_eq!(
        took,
        vec![
            (0, 1),
            (1, 1),
            (1, 2),
            (2, 2),
            (2, 3),
            (3, 4),
            (4, 4),
            (4, 5),
        ]
    );
    assert!(member.commits.switched());
    assert_eq!(
        member.commits.applied().map(|at| at.index),
        Some(Index::new(7))
    );
    assert_eq!(member.commits.read_bound(), 5);
    // Only the blank below the marker took an offset that holds no record.
    assert_eq!(member.skipped, vec![(1, 1)]);
    assert_eq!(member.commits.records_end(5), 5);
}

#[test]
fn a_term_starts_where_its_first_entry_does_even_if_it_takes_nothing() {
    let mut member = Member::new();
    member.run(1, &[QUIET, Holds::Marker, Holds::Record]);
    // A new leader's blank takes no offset, and its first record lands
    // at the offset the blank started at.
    let took = member.run(2, &[QUIET, Holds::Record]);
    assert_eq!(took, vec![(2, 2), (2, 3)]);
    let commits = &member.commits;
    assert_eq!(commits.term_at(1), TermAt::Term(1));
    assert_eq!(commits.term_at(2), TermAt::Term(2));
    assert_eq!(commits.term_at(3), TermAt::Pending);
    assert_eq!(commits.term_of_entry(2), TermAt::Term(1));
    assert_eq!(commits.term_of_entry(3), TermAt::Term(2));
    assert_eq!(commits.term_of_entry(5), TermAt::Pending);
}

#[test]
fn a_group_counts_from_its_first_index() {
    let mut member = Member::new();
    assert_eq!(member.apply(1, 1, QUIET), (1, 2));
    assert_eq!(member.apply(1, 2, Holds::Record), (2, 3));
    assert_eq!(end_without_marker(Index::new(2)), 3);
}

#[test]
fn a_resumed_member_counts_from_the_end_it_resumed_at() {
    // A snapshot past the marker: its last entry is 10, its records end
    // at 7, which the index does not say.
    let resumed = LogPoint {
        term: 3,
        index: Index::new(10),
    };
    let mut member = Member::from(Commits::resumed(Some(resumed), 7, true));
    assert_eq!(member.commits.read_bound(), 7);
    // Entries at or below the snapshot take nothing and change nothing.
    let before = member.commits.clone();
    assert_eq!(member.apply(3, 9, Holds::Record), (7, 7));
    assert_eq!(member.commits, before);
    let took = member.run(3, &[QUIET, Holds::Record]);
    assert_eq!(took, vec![(7, 7), (7, 8)]);
    // Below the snapshot nothing is known by term.
    assert_eq!(member.commits.term_at(6), TermAt::Forgotten);
    assert_eq!(member.commits.term_at(7), TermAt::Term(3));
}

#[test]
fn a_gap_in_the_indexes_does_not_move_the_offsets() {
    // Indexes need not be contiguous across an install: the next entry
    // starts where the applied ones end.
    let resumed = LogPoint {
        term: 2,
        index: Index::new(4),
    };
    let mut member = Member::from(Commits::resumed(Some(resumed), 5, false));
    assert_eq!(member.apply(2, 9, Holds::Record), (5, 6));
    assert_eq!(member.apply(2, 10, QUIET), (6, 7));
}
