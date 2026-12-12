//! The producer table of a Raft log kept as frames.
//!
//! It has the same rules as a record log's table: built from the records
//! the log holds, with the forgotten file saved before the records it stands
//! for go. It keeps no snapshot, so an open, a truncation and a reset read
//! every record the log still holds.

use std::path::{Path, PathBuf};

use super::{
    CarriedFrom, ForgottenCuts, ProducerState, SavedForgotten, load_forgotten, marked_digest,
    store_forgotten,
};
use crate::log::{AppendRecord, LogRecord, Offset, RecordMark};

pub(crate) struct FrameProducers {
    dir: PathBuf,
    state: ProducerState,
    /// What the forgotten file holds.
    saved: SavedForgotten,
}

impl FrameProducers {
    /// The table of the log in `dir` whose oldest record is at `base` and
    /// whose next is at `tail`. Each call of `read` returns the next records
    /// in order from `base`, and none once past the end.
    pub(crate) fn rebuild(
        dir: &Path,
        base: Offset,
        tail: Offset,
        mut read: impl FnMut() -> crate::Result<Vec<LogRecord>>,
    ) -> crate::Result<Self> {
        let saved = load_forgotten(dir)?;
        let mut state = ProducerState {
            keeps_cuts: true,
            ..ProducerState::default()
        };
        state.restore(saved.clone());
        state.prune(base);
        loop {
            let records = read()?;
            if records.is_empty() {
                break;
            }
            for record in records {
                let digest = marked_digest(record.mark, &record.payload);
                state.observe(record.offset, record.mark, digest);
            }
        }
        state.settle(tail);
        Ok(Self {
            dir: dir.to_path_buf(),
            state,
            saved,
        })
    }

    /// The digests [`Self::observe`] takes, worked out before the log's
    /// lock is taken. None when no record is marked, as on a record log.
    pub(crate) fn digests(records: &[AppendRecord]) -> Vec<u64> {
        if records.iter().all(|record| record.mark == RecordMark::None) {
            return Vec::new();
        }
        records
            .iter()
            .map(|record| marked_digest(record.mark, &record.payload))
            .collect()
    }

    /// Account for `records`, just written one per entry, each at its
    /// entry's base offset in `offsets`. An unmarked record is skipped
    /// unless a batch is open, as a record log skips it.
    pub(crate) fn observe(
        &mut self,
        offsets: impl IntoIterator<Item = Offset>,
        records: &[AppendRecord],
        digests: &[u64],
    ) {
        for (at, (offset, record)) in offsets.into_iter().zip(records).enumerate() {
            if record.mark == RecordMark::None && !self.state.is_open() {
                continue;
            }
            let digest = digests.get(at).copied().unwrap_or(0);
            self.state.observe(offset, record.mark, digest);
        }
    }

    pub(crate) fn state(&self) -> &ProducerState {
        &self.state
    }

    /// Forget what a purge to `base` removes, saved before the records go.
    /// A failed save changes nothing.
    pub(crate) fn prune(&mut self, base: Offset) -> crate::Result<()> {
        let mut pruned = self.state.clone();
        pruned.prune(base);
        self.save(pruned.saved())?;
        self.state = pruned;
        Ok(())
    }

    /// Ahead of a reset to `base`: see [`ProducerState::forget_before`].
    pub(crate) fn forget_before(&mut self, base: Offset) -> crate::Result<()> {
        self.state.forget_before(base);
        self.save_current()
    }

    /// The reset after [`Self::forget_before`] has dropped the records.
    pub(crate) fn reset_done(&mut self) -> crate::Result<()> {
        self.state.reset_done();
        self.save_current()
    }

    /// Take in the cut batches a snapshot at `base` carries, ahead of the
    /// reset to `base`.
    pub(crate) fn install(&mut self, base: Offset, cuts: ForgottenCuts) -> crate::Result<()> {
        self.state.install(base, cuts);
        self.save_current()
    }

    /// Where [`crate::DiskLog::forgotten_cuts_from`]'s read starts from.
    pub(crate) fn carried_from(&self) -> CarriedFrom {
        CarriedFrom::new(self.state.carried())
    }

    fn save_current(&mut self) -> crate::Result<()> {
        let current = self.state.saved();
        self.save(current)
    }

    fn save(&mut self, current: SavedForgotten) -> crate::Result<()> {
        if self.saved != current {
            store_forgotten(&self.dir, &current)?;
            self.saved = current;
        }
        Ok(())
    }
}
