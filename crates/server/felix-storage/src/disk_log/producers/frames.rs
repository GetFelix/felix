//! The producer table of a Raft log kept as frames.
//!
//! It has the same rules as a record log's table: built from the records
//! the log holds, with the forgotten file saved before the records it stands
//! for go. It keeps no snapshot, so an open, a truncation and a reset read
//! every record the log still holds.

use std::path::{Path, PathBuf};

use super::{
    CarriedFrom, ForgottenProducers, ProducerState, SavedForgotten, load_forgotten, marked_digest,
    store_forgotten,
};
use crate::encryption::SegmentKeys;
use crate::log::{AppendRecord, LogRecord, Offset, ProducerBatch, RecordMark};
use crate::segment::frame::packed_payloads;

pub(crate) struct FrameProducers {
    dir: PathBuf,
    /// The keyring the forgotten file is sealed under, if the log has one.
    keys: Option<SegmentKeys>,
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
        keys: Option<SegmentKeys>,
        base: Offset,
        tail: Offset,
        mut read: impl FnMut() -> crate::Result<Vec<LogRecord>>,
    ) -> crate::Result<Self> {
        let saved = load_forgotten(
            dir,
            keys.as_ref()
                .map(crate::encryption::SegmentKeys::current)
                .as_deref(),
        )?;
        let mut state = ProducerState {
            raft: true,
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
            keys,
            state,
            saved,
        })
    }

    /// Seal `forgotten-producers` writes from now on under `keys`, when the
    /// log opened without a keyring.
    pub(crate) fn set_keys(&mut self, keys: SegmentKeys) {
        if self.keys.is_none() {
            self.keys = Some(keys);
        }
    }

    /// The digests [`Self::observe`] takes, worked out before the log's
    /// lock is taken. None when no record is marked, as on a record log.
    /// A producer's batch entry gives one digest per record it packs, in
    /// order, after the digests of the records before it.
    pub(crate) fn digests(records: &[AppendRecord]) -> Vec<u64> {
        if records.iter().all(|record| record.mark == RecordMark::None) {
            return Vec::new();
        }
        let mut digests = Vec::with_capacity(records.len());
        for record in records {
            match record.mark {
                RecordMark::Batch(batch) if batch.sequenced => {
                    // The frame check refuses a body that does not unpack,
                    // before anything is observed.
                    match packed_payloads(&record.payload, batch.count) {
                        Ok(payloads) => digests.extend(payloads.map(crate::log::record_digest)),
                        Err(_) => digests.push(0),
                    }
                }
                mark => digests.push(marked_digest(mark, &record.payload)),
            }
        }
        digests
    }

    /// Account for `records`, just written one per entry, each at its
    /// entry's base offset in `offsets`. An unmarked record is skipped
    /// unless a batch is open, as a record log skips it. A producer's batch
    /// entry is observed as the records a read of its frame returns: the
    /// batch's opening record and the records that continue it, at
    /// consecutive offsets.
    pub(crate) fn observe(
        &mut self,
        offsets: impl IntoIterator<Item = Offset>,
        records: &[AppendRecord],
        digests: &[u64],
    ) {
        let mut digests = digests.iter().copied();
        let mut next_digest = || digests.next().unwrap_or(0);
        for (offset, record) in offsets.into_iter().zip(records) {
            if let RecordMark::Batch(batch) = record.mark {
                if !batch.sequenced {
                    // Holds no producer's records: it ends an open batch, as
                    // an unmarked record does.
                    next_digest();
                    if self.state.is_open() {
                        self.state.observe(offset, RecordMark::None, 0);
                    }
                    continue;
                }
                for position in 0..batch.count {
                    let mark = if position == 0 {
                        RecordMark::Opens(ProducerBatch {
                            producer_id: batch.producer_id,
                            sequence: batch.sequence,
                            len: batch.count,
                        })
                    } else {
                        RecordMark::Continues
                    };
                    let digest = next_digest();
                    self.state
                        .observe(offset + u64::from(position), mark, digest);
                }
                continue;
            }
            let digest = next_digest();
            if record.mark == RecordMark::None && !self.state.is_open() {
                continue;
            }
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

    /// Take in the producers a snapshot at `base` carries, ahead of the
    /// reset to `base`.
    pub(crate) fn install(
        &mut self,
        base: Offset,
        carried: ForgottenProducers,
    ) -> crate::Result<()> {
        self.state.install(base, carried);
        self.save_current()
    }

    /// Where [`crate::DiskLog::forgotten_producers_from`]'s read starts from.
    pub(crate) fn carried_from(&self) -> CarriedFrom {
        CarriedFrom::new(self.state.carried())
    }

    fn save_current(&mut self) -> crate::Result<()> {
        let current = self.state.saved();
        self.save(current)
    }

    fn save(&mut self, current: SavedForgotten) -> crate::Result<()> {
        if self.saved != current {
            store_forgotten(
                &self.dir,
                self.keys
                    .as_ref()
                    .map(crate::encryption::SegmentKeys::current)
                    .as_deref(),
                &current,
            )?;
            self.saved = current;
        }
        Ok(())
    }
}
