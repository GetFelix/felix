//! The positions on their own: no log, offsets laid out by hand.

use std::io;

use super::*;
use crate::StorageError;

fn at(index: u64) -> Index {
    Index::new(index)
}

/// Entries 10 to 19 at offsets 4 to 13, one each, kept in memory from 15
/// up: what a store reopened with its commit at 15 keeps.
fn positions() -> Positions {
    let mut offsets = OffsetRuns::starting_at(at(15), 9);
    for index in 15..20 {
        offsets.wrote(at(index), index - 6, index - 5);
    }
    Positions::new(at(10), &offsets, 4)
}

/// A read the lookup must not make.
fn no_read(index: Index) -> Result<Option<Offset>> {
    panic!("read the log for {index}, which memory or the bounds answer")
}

fn failed_read(_: Index) -> Result<Option<Offset>> {
    Err(StorageError::Io(io::Error::other("an offset read failed")))
}

/// **An offset kept in memory, below the log or past its tail is answered
/// without reading the log.**
#[test]
fn memory_and_the_bounds_answer_without_a_read() {
    let positions = positions();
    assert_eq!(
        positions.exact_offset_at(at(17), no_read).expect("memory"),
        Some(11)
    );
    assert_eq!(
        positions.exact_offset_at(at(20), no_read).expect("tail"),
        Some(14)
    );
    assert_eq!(
        positions.exact_offset_at(at(25), no_read).expect("past"),
        Some(14)
    );
    assert_eq!(
        positions.exact_offset_at(at(9), no_read).expect("below"),
        None
    );
    assert_eq!(positions.next(), (at(20), 14));
    assert_eq!(positions.bounds(), (at(10), at(20)));
    assert_eq!(positions.known_from(), at(15));
}

/// **An offset between the oldest entry and what memory keeps is read from
/// the log.**
#[test]
fn an_offset_below_memory_is_read() {
    let positions = positions();
    let read = |index: Index| Ok(Some(index.get() - 6));
    assert_eq!(
        positions.exact_offset_at(at(12), read).expect("read"),
        Some(6)
    );
    assert_eq!(positions.bound_at("t", at(12), read), 6);
}

/// **A failed read of an entry's offset fails a caller that keeps the
/// offset, and holds a reader's bound back at the oldest offset.** A state
/// machine that resumed at the oldest offset instead would set its member
/// apart from the rest.
#[test]
fn a_failed_read_fails_the_lookup_and_holds_a_bound_back() {
    let positions = positions();
    positions
        .exact_offset_at(at(11), failed_read)
        .expect_err("an offset the log could not read");
    assert_eq!(positions.bound_at("t", at(12), failed_read), 4);
    // What memory keeps needs no read.
    assert_eq!(positions.bound_at("t", at(18), failed_read), 12);
}

/// **A purge between a lookup's two looks leaves the index below the log.**
/// The lookup saw the base before the purge and read the log after it: the
/// entry is gone, so the oldest offset is not its offset, and a reader's
/// bound stops at the oldest offset.
#[test]
fn a_purge_during_a_lookup_leaves_the_index_below_the_log() {
    let positions = positions();
    let purged = |_: Index| Ok(None);
    assert_eq!(
        positions.exact_offset_at(at(12), purged).expect("lookup"),
        None
    );
    assert_eq!(positions.bound_at("t", at(12), purged), 4);
}

/// **A bound below the log stops at the oldest offset, not at its index
/// read as an offset.** Past the offset-rule marker offsets can run behind
/// indexes: with the log from entry 60 at offset 40, a bound at entry 50
/// read as offset 50 would serve offsets 40 to 49, which entries 60 and up
/// hold and which may not be committed.
#[test]
fn a_bound_below_the_log_stops_at_the_oldest_offset() {
    let offsets = OffsetRuns::starting_at(at(60), 40);
    let positions = Positions::new(at(60), &offsets, 40);
    assert_eq!(positions.bound_at("t", at(50), no_read), 40);
}

/// **A reader between a move's stores sees one tail and one base.** `moved`
/// stores the lone next and oldest index before the pair, so a reader can
/// land in between; it must not pair one move's index with another's
/// offset, or one move's base with another's tail.
#[test]
fn a_reader_between_a_moves_stores_sees_one_move() {
    let positions = positions();
    // The state `moved` leaves for a moment: the lone indexes are out, the
    // pair is not yet.
    positions.tail.store(25, Ordering::Release);
    positions.base.store(12, Ordering::Release);
    assert_eq!(positions.next(), (at(20), 14));
    assert_eq!(positions.bounds(), (at(10), at(20)));
    assert_eq!(positions.tail_index(), at(25));
    assert_eq!(positions.base_index(), at(12));
}

/// **A move sets every position from one log state.**
#[test]
fn a_move_sets_every_position() {
    let positions = positions();
    let mut offsets = OffsetRuns::starting_at(at(15), 9);
    for index in 15..23 {
        offsets.wrote(at(index), index - 6, index - 5);
    }
    offsets.forget_below(at(16));
    positions.moved(at(16), &offsets, 10);
    assert_eq!(positions.tail_index(), at(23));
    assert_eq!(positions.base_index(), at(16));
    assert_eq!(positions.base_offset(), 10);
    assert_eq!(positions.next(), (at(23), 17));
    assert_eq!(positions.bounds(), (at(16), at(23)));
    assert_eq!(
        positions.exact_offset_at(at(15), no_read).expect("below"),
        None
    );
}
