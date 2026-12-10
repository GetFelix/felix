//! A Raft entry's index, kept apart from the record offsets it takes.
//!
//! An entry's index counts entries and its offset counts records. They were
//! equal while every entry held one record; past the offset-rule marker they
//! drift apart, so mixing them up is a bug. [`Index`] is its own type so the
//! compiler refuses the swap. It has no arithmetic with a bare `u64`: a step
//! is named ([`Index::next`], [`Index::forward`]), and turning an index into
//! an offset goes through [`Index::get`], which is easy to find.

use std::fmt;

use serde::{Deserialize, Serialize};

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
