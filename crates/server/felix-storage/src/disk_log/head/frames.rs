//! The head trims of a Raft log kept as frames.
//!
//! The rules are a record log's: the floor comes from the trim records the
//! log holds and the carried floor beside them, and a trim applies only
//! below a bound the store gives. There is no head file, so an open reads
//! every record, as the producer table does.
//!
//! Each trim is placed by its entry's Raft index, which the [`HeadEntry`]
//! calls its offset, and so are the store's bounds and a carried floor's
//! trim. Past the offset-rule marker a trim takes no offset, so two trims
//! with no record between them share one; their indexes still order them.

use std::path::{Path, PathBuf};

use super::{Head, HeadEntry};
use crate::disk_log::HeadTrim;
use crate::disk_log::carried_floor::{self, CarriedFloor};
use crate::encryption::SegmentKeys;
use crate::log::{AppendRecord, Index, LogRecord, Offset, RecordMark};
use crate::{Result, StorageError};

pub(crate) struct FrameHead {
    dir: PathBuf,
    /// The log's keyring, which `raft-floor` is sealed under.
    keys: Option<SegmentKeys>,
    head: Head,
}

impl FrameHead {
    /// Start an empty head for `dir`, loading its carried floor if any.
    /// Callers scanning a log incrementally feed trims via [`Self::observe_record`]
    /// and compact applied trims as they go with [`Self::apply`].
    pub(crate) fn open(dir: &Path, keys: Option<SegmentKeys>) -> Result<Self> {
        let mut head = Head::new(Vec::new());
        let held = keys.as_ref().map(crate::encryption::SegmentKeys::current);
        let keyring = held.as_deref();
        if let Some(carried) = carried_floor::load(dir, keyring).map_err(StorageError::Io)? {
            head.carry(entry_of(carried));
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            keys,
            head,
        })
    }

    /// Seal `raft-floor` writes from now on under `keys`, when the log opened
    /// without a keyring.
    pub(crate) fn set_keys(&mut self, keys: SegmentKeys) {
        if self.keys.is_none() {
            self.keys = Some(keys);
        }
    }

    /// Note a single trim record read during open or rebuild at entry `index`.
    pub(crate) fn observe_record(&mut self, index: Index, record: &LogRecord) {
        if let Some(entry) = HeadEntry::of(record) {
            self.head.observe(std::iter::once(HeadEntry {
                offset: index.get(),
                ..entry
            }));
        }
    }

    /// Note the trims among `records`, one per entry, just written from
    /// index `first`.
    pub(crate) fn observe(&mut self, first: Index, records: &[AppendRecord]) {
        self.head
            .observe((first.get()..).zip(records).filter_map(
                |(index, record)| match record.mark {
                    RecordMark::Trim { floor } => Some(HeadEntry {
                        offset: index,
                        floor,
                        headers: record.payload.clone(),
                    }),
                    _ => None,
                },
            ));
    }

    /// Keep only the trims from `base` to below `tail`: what a cut, a reset
    /// or a purge left.
    pub(crate) fn keep(&mut self, base: Index, tail: Index) {
        self.head.truncate_from(tail.get());
        self.head.prune_below(base.get());
    }

    /// Whether keeping only `base..tail` requires rebuilding from disk because
    /// superseded trims were compacted away.
    pub(crate) fn needs_rebuild_after_keep(&self, base: Index, tail: Index) -> bool {
        self.head.needs_rebuild_after_keep(base.get(), tail.get())
    }

    /// Apply every trim below `bound`, compacting superseded applied trims.
    /// True while one waits for it to rise.
    pub(crate) fn apply(&mut self, bound: Index) -> bool {
        self.head.apply(bound.get());
        self.head.compact_applied();
        self.head.has_pending()
    }

    pub(crate) fn floor(&self) -> Offset {
        self.head.floor()
    }

    pub(crate) fn trim(&self) -> Option<HeadTrim> {
        self.head.setter().map(|entry| HeadTrim {
            offset: entry.offset,
            floor: entry.floor,
            headers: entry.headers.clone(),
        })
    }

    pub(crate) fn pending_floor(&self) -> Option<Offset> {
        self.head.pending_floor()
    }

    #[cfg(test)]
    pub(crate) fn retained_entries(&self) -> usize {
        self.head.entries().len()
    }

    /// Whether in-memory entries plus `carried` can answer [`Self::floor_as_of`]
    /// at `index` without scanning the log on disk.
    pub(crate) fn covers_history_at(&self, index: Index) -> bool {
        self.head.covers_history_at(index.get())
    }

    /// The floor the trims in memory at or below entry `index` set. Exact
    /// whenever [`Self::covers_history_at`] is true.
    pub(crate) fn floor_as_of(&self, index: Index) -> Offset {
        self.head.floor_as_of(index.get())
    }

    /// The carried floor if its trim index is at or below `index`, else 0.
    pub(crate) fn carried_floor_as_of(&self, index: Index) -> Offset {
        self.head.carried_floor_as_of(index.get())
    }

    pub(crate) fn carried(&self) -> Option<CarriedFloor> {
        self.head.carried().map(|entry| CarriedFloor {
            offset: entry.offset,
            floor: entry.floor,
            headers: entry.headers.clone(),
        })
    }

    /// See [`crate::DiskLog::carry_floor`]: on disk before it applies.
    pub(crate) fn carry(&mut self, carried: CarriedFloor) -> Result<()> {
        let held = self
            .keys
            .as_ref()
            .map(crate::encryption::SegmentKeys::current);
        let keyring = held.as_deref();
        let kept = carried_floor::raise(&self.dir, keyring, carried).map_err(StorageError::Io)?;
        self.head.carry(entry_of(kept));
        Ok(())
    }
}

fn entry_of(carried: CarriedFloor) -> HeadEntry {
    HeadEntry {
        offset: carried.offset,
        floor: carried.floor,
        headers: carried.headers,
    }
}
