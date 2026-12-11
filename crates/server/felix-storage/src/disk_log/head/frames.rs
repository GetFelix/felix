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
use crate::log::{AppendRecord, Index, LogRecord, Offset, RecordMark};
use crate::{Result, StorageError};

pub(crate) struct FrameHead {
    dir: PathBuf,
    head: Head,
}

impl FrameHead {
    /// The head of the log in `dir`, from its trim records in order, each
    /// with its entry's index, and its carried floor.
    pub(crate) fn rebuild<'a>(
        dir: &Path,
        trims: impl IntoIterator<Item = &'a (Index, LogRecord)>,
    ) -> Result<Self> {
        let entries = trims
            .into_iter()
            .filter_map(|(index, record)| {
                HeadEntry::of(record).map(|entry| HeadEntry {
                    offset: index.get(),
                    ..entry
                })
            })
            .collect();
        let mut head = Head::new(entries);
        if let Some(carried) = carried_floor::load(dir).map_err(StorageError::Io)? {
            head.carry(entry_of(carried));
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            head,
        })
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

    /// Apply every trim below `bound`. True while one waits for it to rise.
    pub(crate) fn apply(&mut self, bound: Index) -> bool {
        self.head.apply(bound.get());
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

    /// The floor the trims at or below entry `index` set.
    pub(crate) fn floor_as_of(&self, index: Index) -> Offset {
        let index = index.get();
        self.head
            .entries()
            .iter()
            .chain(self.head.carried())
            .filter(|entry| entry.offset <= index)
            .map(|entry| entry.floor)
            .max()
            .unwrap_or(0)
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
        let kept = carried_floor::raise(&self.dir, carried).map_err(StorageError::Io)?;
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
