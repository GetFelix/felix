//! [`MemLog`]: an openraft log kept in memory, for a single-voter group whose
//! data does not outlive its process.
//!
//! Entries are kept whole, so there is no codec and no frame format. Written
//! is persisted: an append calls back before it returns. The vote is a field.
//! The contract asks that it outlive every later call, and a memory member
//! dies with the process that cast it, so that is all it can mean here. A
//! restart opens a new, empty log. The design is in
//! `docs/memory-groups-design.md`, "The memory log".
//!
//! A single voter's own writes may skip openraft: once openraft has applied
//! everything it wrote, the log can be held for direct writes
//! ([`MemLog::hold_for_direct`]). From then on [`MemLog::append_direct`] is
//! the only writer and openraft's appends are refused, so the two never take
//! the same index.

use std::collections::VecDeque;
use std::io;
use std::num::NonZeroUsize;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use openraft::LogId;
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{LogIdOf, VoteOf};
use openraft::{OptionalSend, RaftTypeConfig};
use parking_lot::Mutex;

/// An in-memory openraft log. Cheap to clone; every clone is the same log,
/// and a clone is its own reader.
///
/// It keeps every entry not yet applied and, of those applied, only as many
/// of the newest as fit in `keep` entries in all. Older applied entries are
/// dropped as [`MemLog::applied`] or an append passes them, without waiting
/// for openraft to purge: openraft purges only what a snapshot covers, and a
/// memory group should not build a snapshot each time its ring fills.
///
/// It serves exactly one voter. openraft reads the log state only at
/// startup, so it never learns what was dropped, and a follower would be
/// sent from there. A read that reaches into dropped entries is an error,
/// so Raft stops loudly rather than spinning or leaving a hole.
pub struct MemLog<C: RaftTypeConfig> {
    inner: Arc<Mutex<Inner<C>>>,
}

struct Inner<C: RaftTypeConfig> {
    /// Contiguous, and above `purged`.
    entries: VecDeque<C::Entry>,
    purged: Option<LogIdOf<C>>,
    /// The highest purged index openraft has been told of, by its own purge
    /// or by the log state. Entries between it and `purged` went without it
    /// knowing.
    told: Option<u64>,
    applied: Option<LogIdOf<C>>,
    /// Held for [`MemLog::append_direct`]: openraft may not write.
    direct: bool,
    keep: usize,
    /// openraft's suite appends into an empty log at any index; a group's
    /// first append is always at index 0.
    any_first: bool,
    vote: Option<VoteOf<C>>,
    committed: Option<LogIdOf<C>>,
}

impl<C: RaftTypeConfig> Clone for MemLog<C> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<C> MemLog<C>
where
    C: RaftTypeConfig,
    C::Entry: Clone,
{
    /// An empty log that keeps at most `keep` entries once they are applied.
    pub fn new(keep: NonZeroUsize) -> Self {
        Self::with_first(keep, false)
    }

    /// A log whose first append may be at any index, as openraft's storage
    /// suite writes them.
    #[cfg(test)]
    pub(crate) fn for_suite(keep: NonZeroUsize) -> Self {
        Self::with_first(keep, true)
    }

    fn with_first(keep: NonZeroUsize, any_first: bool) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                entries: VecDeque::new(),
                purged: None,
                told: None,
                applied: None,
                direct: false,
                keep: keep.get(),
                any_first,
                vote: None,
                committed: None,
            })),
        }
    }

    /// The state machine has applied every entry up to `log_id`, so entries
    /// at or below it may go once more than `keep` are held. Call it only
    /// after `RaftStateMachine::apply` has returned for that entry: the apply
    /// reads it from this log.
    pub fn applied(&self, log_id: LogIdOf<C>) {
        let mut inner = self.inner.lock();
        inner.raise_applied(log_id);
        inner.trim();
    }

    /// The last entry applied, by openraft's state machine or by
    /// [`MemLog::append_direct`]. A state machine over this log reports it,
    /// so an openraft started on the log reads what direct writes applied.
    pub fn last_applied(&self) -> Option<LogIdOf<C>> {
        self.inner.lock().applied.clone()
    }

    /// Hold the log for [`MemLog::append_direct`]. From here on openraft's
    /// append and truncate are refused, so a core whose view stopped here
    /// can never write at an index a direct write took.
    ///
    /// Refused unless every entry is committed and applied: openraft must
    /// have nothing in flight that would still write or apply.
    pub fn hold_for_direct(&self) -> io::Result<()> {
        let mut inner = self.inner.lock();
        let last = inner.last_log_id();
        if last.is_none() || inner.committed != last || inner.applied != last {
            return Err(io::Error::other(format!(
                "memory log: held for direct writes with last {last:?}, committed {:?} and \
                 applied {:?}; openraft has not finished",
                inner.committed, inner.applied
            )));
        }
        inner.direct = true;
        Ok(())
    }

    /// Give the log back to openraft. Direct writes are refused from here
    /// on, and an openraft started on the log reads every one already made.
    pub fn release_to_openraft(&self) {
        self.inner.lock().direct = false;
    }

    /// Append one entry per payload at the next indexes, under the leader of
    /// the last entry, and mark them committed and applied, in one step.
    /// These are the entries openraft's leader would build: its log ids
    /// carry the leader id of the entry it wrote when it took office, and
    /// one voter is a majority of itself. Returns the last one's log id.
    ///
    /// The index is taken and the entries pushed under one lock, so two
    /// direct writes never share an index. Refused, with nothing appended,
    /// unless the log is held for direct writes.
    ///
    /// Only the newest `keep` payloads are taken from `payloads` and built
    /// into entries. The rest would be dropped in this same step, since every
    /// entry is applied once appended, so they are counted as appended and
    /// dropped without being built: the log ends in the same state either way.
    pub fn append_direct<I>(&self, payloads: I) -> io::Result<LogIdOf<C>>
    where
        I: IntoIterator<Item = C::Payload>,
        I::IntoIter: ExactSizeIterator + DoubleEndedIterator,
    {
        let payloads = payloads.into_iter();
        let mut inner = self.inner.lock();
        if !inner.direct {
            return Err(io::Error::other("memory log: not held for direct writes"));
        }
        let Some(last) = inner.last_log_id() else {
            return Err(io::Error::other("memory log: no leader has written"));
        };
        let count = payloads.len() as u64;
        if count == 0 {
            return Err(io::Error::other("memory log: a direct write of nothing"));
        }
        let leader = last.leader_id.clone();
        let built = count.min(inner.keep as u64);
        let skipped = count - built;
        let mut pushed = 0;
        if skipped == 0 {
            for (index, payload) in (last.index + 1..).zip(payloads) {
                inner
                    .entries
                    .push_back(C::Entry::new(LogId::new(leader.clone(), index), payload));
                pushed += 1;
            }
        } else {
            // At least `keep` newer entries follow every held one, all
            // applied, so none of them would outlive the trim below.
            inner.entries.clear();
            inner.purged = Some(LogId::new(leader.clone(), last.index + skipped));
            let newest = last.index + count;
            for (index, payload) in (0..built).map(|back| newest - back).zip(payloads.rev()) {
                inner
                    .entries
                    .push_front(C::Entry::new(LogId::new(leader.clone(), index), payload));
                pushed += 1;
            }
            inner.shrink();
        }
        // The indexes come from `len`; an iterator that misreports it would
        // leave a hole or take an index twice.
        debug_assert_eq!(pushed, built, "the payloads' len was wrong");
        let written = LogId::new(leader, last.index + count);
        inner.committed = Some(written.clone());
        inner.raise_applied(written.clone());
        inner.trim();
        Ok(written)
    }

    /// The bytes this log holds beyond its handle: its shared block and the
    /// entry buffer. Entries' own heap data is not counted.
    #[cfg(test)]
    pub(crate) fn held_bytes(&self) -> usize {
        let inner = self.inner.lock();
        // An `Arc` block is the two counts and the value.
        2 * size_of::<usize>()
            + size_of::<Mutex<Inner<C>>>()
            + inner.entries.capacity() * size_of::<C::Entry>()
    }

    /// The indexes held, read without the dropped-entry check.
    #[cfg(test)]
    pub(crate) fn held(&self) -> Vec<u64> {
        let inner = self.inner.lock();
        inner.entries.iter().map(|entry| entry.index()).collect()
    }
}

impl<C> Inner<C>
where
    C: RaftTypeConfig,
    C::Entry: Clone,
{
    /// Whether an entry at `index` may be appended: the next one after the
    /// last, or after what was purged when nothing is held.
    fn follows(&self, index: u64) -> bool {
        match (self.entries.back(), &self.purged) {
            (Some(last), _) => index == last.index() + 1,
            (None, Some(purged)) if self.any_first => index > purged.index(),
            (None, Some(purged)) => index == purged.index() + 1,
            (None, None) => self.any_first || index == 0,
        }
    }

    fn raise_applied(&mut self, log_id: LogIdOf<C>) {
        if self
            .applied
            .as_ref()
            .is_none_or(|applied| applied.index < log_id.index)
        {
            self.applied = Some(log_id);
        }
    }

    /// Refuse openraft's write while the log is held for direct writes.
    fn openraft_may_write(&self, what: &str) -> io::Result<()> {
        if self.direct {
            return Err(io::Error::other(format!(
                "memory log: openraft's {what} refused, the log is held for direct writes \
                 after {:?}",
                self.last_log_id()
            )));
        }
        Ok(())
    }

    fn last_log_id(&self) -> Option<LogIdOf<C>> {
        match self.entries.back() {
            Some(last) => Some(last.log_id()),
            None => self.purged.clone(),
        }
    }

    /// Drop applied entries from the front while more than `keep` are held.
    fn trim(&mut self) {
        let Some(applied) = self.applied.as_ref().map(|applied| applied.index) else {
            return;
        };
        let mut dropped = None;
        while self.entries.len() > self.keep
            && self
                .entries
                .front()
                .is_some_and(|front| front.index() <= applied)
        {
            dropped = self.entries.pop_front();
        }
        if let Some(last) = dropped {
            self.purged = Some(last.log_id());
            self.shrink();
        }
    }

    /// Give back a buffer left large by a burst, but not on every drop.
    fn shrink(&mut self) {
        const SMALLEST: usize = 16;
        let floor = self.entries.len().max(SMALLEST);
        if self.entries.capacity() > 4 * floor {
            self.entries.shrink_to(2 * floor);
        }
    }

    fn read(&self, start: u64, end: u64) -> io::Result<Vec<C::Entry>> {
        if let Some(purged) = self.purged.as_ref().map(|id| id.index()) {
            let unknown_from = self.told.map_or(0, |told| told + 1);
            if start <= purged && end > unknown_from && unknown_from <= purged {
                return Err(io::Error::other(format!(
                    "memory log: read of {start}..{end} reaches entries dropped up to \
                     {purged}; a memory log serves one voter"
                )));
            }
        }
        let Some(first) = self.entries.front().map(|entry| entry.index()) else {
            return Ok(Vec::new());
        };
        let from = start.saturating_sub(first);
        let to = end.saturating_sub(first);
        let len = self.entries.len() as u64;
        let (from, to) = (from.min(len) as usize, to.min(len) as usize);
        if from >= to {
            return Ok(Vec::new());
        }
        Ok(self.entries.range(from..to).cloned().collect())
    }
}

impl<C> RaftLogReader<C> for MemLog<C>
where
    C: RaftTypeConfig,
    C::Entry: Clone,
{
    /// The entries held in `range`. A range that reaches entries dropped
    /// without openraft being told is an error.
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> io::Result<Vec<C::Entry>>
    where
        RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend,
    {
        let start = match range.start_bound() {
            Bound::Included(start) => *start,
            Bound::Excluded(start) => start.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(end) => end.saturating_add(1),
            Bound::Excluded(end) => *end,
            Bound::Unbounded => u64::MAX,
        };
        self.inner.lock().read(start, end)
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<C>>> {
        Ok(self.inner.lock().vote.clone())
    }
}

impl<C> RaftLogStorage<C> for MemLog<C>
where
    C: RaftTypeConfig,
    C::Entry: Clone,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<C>> {
        let mut inner = self.inner.lock();
        inner.told = inner.purged.as_ref().map(|id| id.index());
        Ok(LogState {
            last_purged_log_id: inner.purged.clone(),
            last_log_id: inner.last_log_id(),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> io::Result<()> {
        self.inner.lock().vote = Some(vote.clone());
        Ok(())
    }

    /// While the log is held for direct writes, a committed mark at or
    /// below the one held is stale and ignored; a higher one is refused.
    async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> io::Result<()> {
        let mut inner = self.inner.lock();
        if inner.direct {
            if committed <= inner.committed {
                return Ok(());
            }
            inner.openraft_may_write("committed mark")?;
        }
        inner.committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<C>>> {
        Ok(self.inner.lock().committed.clone())
    }

    /// A hole would let openraft read a log it did not write, so an entry
    /// that does not follow the last one is refused and nothing after it is
    /// kept.
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> io::Result<()>
    where
        I: IntoIterator<Item = C::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut inner = self.inner.lock();
        inner.openraft_may_write("append")?;
        for entry in entries {
            if !inner.follows(entry.index()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "memory log: entry {} does not follow {:?}",
                        entry.index(),
                        inner.last_log_id()
                    ),
                ));
            }
            inner.entries.push_back(entry);
        }
        inner.trim();
        drop(inner);
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> io::Result<()> {
        let mut inner = self.inner.lock();
        inner.openraft_may_write("truncate")?;
        let keep_to = last_log_id.map(|id| id.index());
        while let Some(last) = inner.entries.back() {
            if keep_to.is_some_and(|to| last.index() <= to) {
                break;
            }
            inner.entries.pop_back();
        }
        inner.shrink();
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> io::Result<()> {
        let mut inner = self.inner.lock();
        if inner.told.is_none_or(|told| told < log_id.index()) {
            inner.told = Some(log_id.index());
        }
        if inner
            .purged
            .as_ref()
            .is_some_and(|purged| purged.index() >= log_id.index())
        {
            return Ok(());
        }
        while inner
            .entries
            .front()
            .is_some_and(|front| front.index() <= log_id.index())
        {
            inner.entries.pop_front();
        }
        inner.purged = Some(log_id);
        inner.shrink();
        Ok(())
    }
}
