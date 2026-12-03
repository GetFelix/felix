//! The head trims of a Raft log kept as frames.
//!
//! The rules are a record log's: the floor comes from the trim records the
//! log holds and the carried floor beside them, and a trim applies only
//! below a bound the store gives. There is no head file, so an open reads
//! every record, as the producer table does.

use std::path::{Path, PathBuf};

use super::{Head, HeadEntry};
use crate::disk_log::HeadTrim;
use crate::disk_log::carried_floor::{self, CarriedFloor};
use crate::log::{AppendRecord, LogRecord, Offset, RecordMark};
use crate::{Result, StorageError};

pub(crate) struct FrameHead {
    dir: PathBuf,
    head: Head,
}

impl FrameHead {
    /// The head of the log in `dir`, from `records`, every record it holds
    /// in order, and its carried floor.
    pub(crate) fn rebuild<'a>(
        dir: &Path,
        records: impl IntoIterator<Item = &'a LogRecord>,
    ) -> Result<Self> {
        let mut head = Head::new(records.into_iter().filter_map(HeadEntry::of).collect());
        if let Some(carried) = carried_floor::load(dir).map_err(StorageError::Io)? {
            head.carry(entry_of(carried));
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            head,
        })
    }

    /// Note the trims among `records`, just written from `first`.
    pub(crate) fn observe(&mut self, first: Offset, records: &[AppendRecord]) {
        self.head.observe((first..).zip(records).filter_map(
            |(offset, record)| match record.mark {
                RecordMark::Trim { floor } => Some(HeadEntry {
                    offset,
                    floor,
                    headers: record.payload.clone(),
                }),
                _ => None,
            },
        ));
    }

    /// Keep only the trims from `base` to below `tail`: what a cut, a reset
    /// or a purge left.
    pub(crate) fn keep(&mut self, base: Offset, tail: Offset) {
        self.head.truncate_from(tail);
        self.head.prune_below(base);
    }

    /// Apply every trim below `bound`. True while one waits for it to rise.
    pub(crate) fn apply(&mut self, bound: Offset) -> bool {
        self.head.apply(bound);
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

    /// See [`crate::DiskLog::floor_as_of`].
    pub(crate) fn floor_as_of(&self, index: Offset) -> Offset {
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
