//! The base offset of each entry from some index up to a frame log's tail,
//! kept in memory so a mark (committed, durable) turns into an offset with
//! no read.
//!
//! Most entries take one offset, so only the entries where that breaks are
//! kept: an entry after one that took none or several (a batch entry), or a
//! re-form epoch's first entry. Each run is an index and its base offset,
//! and every entry after it up to the next run takes one more.
//!
//! A log of batch entries starts a run at nearly every entry and a stream
//! shard's log is rarely purged, so only the newest [`KEEP_RUNS`] are kept.
//! The marks sit near the tail; an older entry's offset is read from its
//! frame. An append and a copy cost only what they add, never the whole
//! list.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::log::Index;
use crate::log::Offset;

/// The runs kept once there are twice as many, so dropping the oldest
/// half costs one copy per [`KEEP_RUNS`] appends.
pub(crate) const KEEP_RUNS: usize = 1024;

#[derive(Debug, Clone)]
pub(crate) struct OffsetRuns {
    /// Sorted by index and never empty. The first is the lowest index known.
    runs: Vec<(Index, Offset)>,
    /// The log's next index and the base offset its next entry must carry.
    next: (Index, Offset),
    /// Changes whenever a run is removed or replaced, never on a push, so
    /// an earlier copy of the same lineage holds a prefix of `runs`.
    lineage: u64,
}

impl PartialEq for OffsetRuns {
    fn eq(&self, other: &Self) -> bool {
        self.runs == other.runs && self.next == other.next
    }
}

impl Eq for OffsetRuns {}

/// A lineage no other runs have had, in this process.
fn fresh_lineage() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

impl OffsetRuns {
    /// Knowing nothing below `index`, the next entry's.
    pub(crate) fn starting_at(index: Index, offset: Offset) -> Self {
        Self {
            runs: vec![(index, offset)],
            next: (index, offset),
            lineage: fresh_lineage(),
        }
    }

    /// Become a copy of `other`, keeping this one's allocation. When this is
    /// an earlier copy of `other` that only pushed since, only the new runs
    /// are copied. Returns how many runs were copied.
    pub(crate) fn copy_from(&mut self, other: &Self) -> usize {
        self.next = other.next;
        let held = self.runs.len();
        if self.lineage == other.lineage && held <= other.runs.len() {
            debug_assert_eq!(self.runs.last(), other.runs.get(held - 1));
            self.runs.extend_from_slice(&other.runs[held..]);
            return other.runs.len() - held;
        }
        self.runs.clone_from(&other.runs);
        self.lineage = other.lineage;
        other.runs.len()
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
            self.truncate_from(index);
            self.runs.push((index, base));
            if self.runs.len() >= 2 * KEEP_RUNS {
                self.forget_below(self.runs[self.runs.len() - KEEP_RUNS].0);
            }
        }
    }

    /// Drop the runs at `index` and above. An append past the last run
    /// drops none and costs no walk of the runs.
    fn truncate_from(&mut self, index: Index) {
        let keep = self.runs.partition_point(|&(run, _)| run < index);
        if keep < self.runs.len() {
            self.runs.truncate(keep);
            self.lineage = fresh_lineage();
        }
    }

    /// Entries from `next_index` on were cut, and the next one carries
    /// `next_offset`.
    pub(crate) fn cut_to(&mut self, next_index: Index, next_offset: Offset) {
        if next_index <= self.known_from() {
            *self = Self::starting_at(next_index, next_offset);
            return;
        }
        self.truncate_from(next_index);
        self.next = (next_index, next_offset);
    }

    /// Forget entries below `oldest`: the log no longer holds them, or
    /// their offsets are read from their frames.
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
        self.lineage = fresh_lineage();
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
