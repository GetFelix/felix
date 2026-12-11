//! The base offset of each entry from some index up to a frame log's tail,
//! kept in memory so a mark (committed, durable) turns into an offset with
//! no read.
//!
//! Most entries take one offset, so only the entries where that breaks are
//! kept: an entry after one that took none, or a re-form epoch's first
//! entry. Each run is an index and its base offset, and every entry after it
//! up to the next run takes one more.

use crate::log::Index;
use crate::log::Offset;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OffsetRuns {
    /// Sorted by index and never empty. The first is the lowest index known.
    runs: Vec<(Index, Offset)>,
    /// The log's next index and the base offset its next entry must carry.
    next: (Index, Offset),
}

impl OffsetRuns {
    /// Knowing nothing below `index`, the next entry's.
    pub(crate) fn starting_at(index: Index, offset: Offset) -> Self {
        Self {
            runs: vec![(index, offset)],
            next: (index, offset),
        }
    }

    /// Become a copy of `other`, keeping this one's allocation.
    pub(crate) fn copy_from(&mut self, other: &Self) {
        self.runs.clone_from(&other.runs);
        self.next = other.next;
    }

    /// The log's next index and next offset.
    pub(crate) fn next(&self) -> (Index, Offset) {
        self.next
    }

    /// The lowest index whose base offset is known.
    pub(crate) fn known_from(&self) -> Index {
        self.runs[0].0
    }

    /// The base offset of the entry at `index`, or the next offset when
    /// `index` is the next index. `None` outside what is known.
    pub(crate) fn offset_at(&self, index: Index) -> Option<Offset> {
        if index == self.next.0 {
            return Some(self.next.1);
        }
        if index < self.known_from() || index > self.next.0 {
            return None;
        }
        Some(self.by_runs(index))
    }

    /// The offset `index` gets if every entry since the run below it took
    /// one. Exact for an entry the runs cover; for the next entry it is
    /// only a guess, which [`Self::wrote`] checks.
    fn by_runs(&self, index: Index) -> Offset {
        let at = self.runs.partition_point(|&(run, _)| run <= index);
        let (run, offset) = self.runs[at.saturating_sub(1)];
        offset + index.entries_since(run)
    }

    /// The entry at `index` was written at `base`, and the entry after it
    /// carries `next`.
    pub(crate) fn wrote(&mut self, index: Index, base: Offset, next: Offset) {
        self.starts(index, base);
        self.next = (index.next(), next);
    }

    /// The next entry is at `index` and `offset`, past the end: a re-form
    /// epoch's first entry.
    pub(crate) fn jump(&mut self, index: Index, offset: Offset) {
        self.starts(index, offset);
        self.next = (index, offset);
    }

    fn starts(&mut self, index: Index, base: Offset) {
        if index < self.known_from() {
            *self = Self::starting_at(index, base);
        } else if self.by_runs(index) != base {
            self.runs.retain(|&(run, _)| run < index);
            self.runs.push((index, base));
        }
    }

    /// Entries from `next_index` on were cut, and the next one carries
    /// `next_offset`.
    pub(crate) fn cut_to(&mut self, next_index: Index, next_offset: Offset) {
        if next_index <= self.known_from() {
            *self = Self::starting_at(next_index, next_offset);
            return;
        }
        self.runs.retain(|&(run, _)| run < next_index);
        self.next = (next_index, next_offset);
    }

    /// Forget entries below `oldest`, which the log no longer holds.
    pub(crate) fn forget_below(&mut self, oldest: Index) {
        if oldest <= self.known_from() {
            return;
        }
        if oldest >= self.next.0 {
            *self = Self::starting_at(self.next.0, self.next.1);
            return;
        }
        let base = self.by_runs(oldest);
        self.runs.retain(|&(run, _)| run > oldest);
        self.runs.insert(0, (oldest, base));
    }

    /// Learn the base offsets of the entries just below what is known, read
    /// from the log in index order and ending where the runs begin.
    #[cfg(test)]
    pub(crate) fn extend_down(&mut self, entries: impl IntoIterator<Item = (Index, Offset)>) {
        let mut below: Option<Self> = None;
        for (index, base) in entries {
            if index >= self.known_from() {
                break;
            }
            Self::collect(&mut below, index, base);
        }
        self.extend_down_with(below);
    }

    /// Add the entry at `index`, read in index order, to the runs `below`
    /// builds for [`Self::extend_down_with`].
    pub(crate) fn collect(below: &mut Option<Self>, index: Index, base: Offset) {
        match below {
            Some(below) => below.wrote_unchecked(index, base),
            None => *below = Some(Self::starting_at(index, base)),
        }
    }

    /// Put the runs `below`, which end where these begin, under these.
    pub(crate) fn extend_down_with(&mut self, below: Option<Self>) {
        let Some(mut below) = below else { return };
        for &(index, base) in &self.runs {
            below.wrote_unchecked(index, base);
        }
        below.next = self.next;
        *self = below;
    }

    fn wrote_unchecked(&mut self, index: Index, base: Offset) {
        if self.by_runs(index) != base {
            self.runs.push((index, base));
        }
    }
}

#[cfg(test)]
mod tests;
