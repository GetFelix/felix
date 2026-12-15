//! Where a Raft entry's index meets the record offsets it takes.
//!
//! An entry's index counts entries and its offset counts records. They are
//! equal while every entry takes one offset; past the offset-rule marker an
//! entry takes one per record it holds, so they drift apart and mixing them
//! up is a bug. This module is the one place both crates ask:
//!
//! - [`Index`] is its own type, so the compiler refuses the swap. It has no
//!   arithmetic with a bare `u64`: a step is named ([`Index::next`],
//!   [`Index::forward`]).
//! - [`offsets_taken`] and [`offset_after`] are the offset rule: how many
//!   offsets an entry takes, from the records it holds and whether it comes
//!   after the marker.
//! - [`one_per_entry`] is the mapping that holds where no entry has left
//!   the rule's first form: a record log, a group's first entries, and the
//!   fallback when neither a log nor a snapshot can say where an entry ends.
//! - `OffsetRuns` (with the `raft` feature) is a frame log's map from index
//!   to base offset, kept in memory.
//!
//! The rule is described in `docs/per-shard-raft.md`, "The offset rule".

use std::fmt;

use serde::{Deserialize, Serialize};

use super::Offset;

#[cfg(feature = "raft")]
mod runs;
#[cfg(test)]
mod tests;

#[cfg(all(feature = "raft", test))]
pub(crate) use runs::KEEP_RUNS;
#[cfg(feature = "raft")]
pub(crate) use runs::OffsetRuns;

/// The position of an entry in a Raft log: counts entries, never records.
#[repr(transparent)]
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Index(u64);

impl Index {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self(u64::MAX);

    /// The index openraft or a file calls `index`.
    #[inline]
    pub const fn new(index: u64) -> Self {
        Self(index)
    }

    /// The raw number, for openraft, a file, or a log line.
    #[inline]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The entry after this one.
    #[inline]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }

    /// The entry before this one, or `None` below the first index.
    #[inline]
    pub const fn prev(self) -> Option<Self> {
        match self.0.checked_sub(1) {
            Some(index) => Some(Self(index)),
            None => None,
        }
    }

    /// `entries` on from this one.
    #[inline]
    pub const fn forward(self, entries: u64) -> Self {
        Self(self.0 + entries)
    }

    /// `entries` back from this one, stopping at zero.
    #[inline]
    pub const fn saturating_back(self, entries: u64) -> Self {
        Self(self.0.saturating_sub(entries))
    }

    /// The entry after this one, or `None` at the end of the range.
    #[inline]
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(index) => Some(Self(index)),
            None => None,
        }
    }

    /// The entry after this one, staying at [`Index::MAX`].
    #[inline]
    pub const fn saturating_next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// How many entries from `earlier` up to this one, zero when `earlier`
    /// is not below it.
    #[inline]
    pub const fn entries_since(self, earlier: Self) -> u64 {
        self.0.saturating_sub(earlier.0)
    }
}

impl fmt::Display for Index {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// How many offsets an entry holding `records` records takes. Below the
/// offset-rule marker (`switched` unset) every entry takes at least one,
/// records or not, so offsets equal indexes as older builds wrote them. The
/// marker and every entry after it take one per record, none when they hold
/// none.
#[inline]
pub const fn offsets_taken(records: u32, switched: bool) -> u64 {
    if switched || records > 0 {
        records as u64
    } else {
        1
    }
}

/// The offset after an entry at `base` holding `records` records: the base
/// offset of the entry after it. `None` past `u64::MAX`.
#[inline]
pub const fn offset_after(base: Offset, records: u32, switched: bool) -> Option<Offset> {
    base.checked_add(offsets_taken(records, switched))
}

/// The mapping where every entry takes one offset, so an entry's offset is
/// its index.
///
/// It holds for a record log, which never switches its offset rule, and
/// for a group's first entries, where no snapshot sits below the first
/// index. Elsewhere it is only a fallback for when neither the log nor a
/// snapshot can say where an entry ends, and it is wrong past the marker:
/// a caller that has a log asks the log.
pub mod one_per_entry {
    use super::{Index, Offset};

    /// The base offset of the entry at `index`.
    #[inline]
    pub const fn offset_at(index: Index) -> Offset {
        index.get()
    }

    /// The offset after the entry at `index`: its next entry's base offset,
    /// and one past a read that must include it.
    #[inline]
    pub const fn offset_after(index: Index) -> Offset {
        index.get().saturating_add(1)
    }

    /// The entry whose base offset is `offset`.
    #[inline]
    pub const fn entry_at(offset: Offset) -> Index {
        Index::new(offset)
    }

    /// The entry whose record sits just below `end`, or `None` for an `end`
    /// of 0, which has no entry below it.
    #[inline]
    pub const fn entry_below(end: Offset) -> Option<Index> {
        match end.checked_sub(1) {
            Some(index) => Some(Index::new(index)),
            None => None,
        }
    }
}
