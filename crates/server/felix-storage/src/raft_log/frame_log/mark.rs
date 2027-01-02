//! How far the newest frame segment is known to be synced: the frame log's
//! durable mark, kept in `frames.mark`.
//!
//! A power cut can drop an unsynced page of the newest segment while a later
//! one lands. Recovery then finds a bad frame with sound-looking bytes after
//! it, which without the mark reads as rot. Past the mark nothing was ever
//! reported synced, so damage there is an unfinished write and is cut.
//!
//! The rules are the record log's (`disk_log/durable_mark.rs`): written only
//! after the sync it describes returns, with no sync of its own, so it can
//! lag after a power cut but never runs ahead; moved back durably when a
//! truncation cuts below it. See `docs/storage-format.md`, "A Raft log of
//! frames".

use std::io;
use std::path::Path;

use crate::disk_log::durable_mark::DurableMark;
use crate::fs::{File, OpenOptions};
use crate::io::{sync_data, sync_dir, write_at};
use crate::log::Index;
use crate::segment::frame::FRAME_SEGMENT_HEADER_LEN;

/// Its own name, so a record log's `durable.mark` left in the directory is
/// never read as one.
pub(crate) const FILE_NAME: &str = "frames.mark";

/// The mark as stored, or `None` when it is absent or does not decode. Both
/// mean the strict rules, as for a log written before the mark existed.
pub(super) fn load(dir: &Path) -> Option<DurableMark> {
    let bytes = crate::fs::read(dir.join(FILE_NAME)).ok()?;
    DurableMark::decode(&bytes)
}

/// Where damage in the segment that starts at index `first` stops being
/// possible rot. Only the newest segment is judged by it: every older one
/// was synced whole before the next got its live name.
///
/// A segment newer than the mark's has had nothing synced but its header,
/// which is synced before the segment gets its live name. A newest segment older than the mark's is
/// left by a truncation that removed the segments after it, or by an open
/// that removed an unfinished one; it was synced whole, so it is judged
/// strictly.
///
/// The plaintext header's length is the floor for a sealed segment too:
/// the longer sealed header is checked whole when the segment opens, never
/// judged as a tail.
pub(super) fn unsynced_from(mark: Option<DurableMark>, first: Index) -> Option<u64> {
    let mark = mark?;
    let first = first.get();
    if first == mark.segment {
        Some(mark.synced_bytes.max(FRAME_SEGMENT_HEADER_LEN))
    } else if first > mark.segment {
        Some(FRAME_SEGMENT_HEADER_LEN)
    } else {
        None
    }
}

/// The open mark file of one frame log.
#[derive(Debug)]
pub(super) struct MarkFile {
    file: File,
    /// The furthest mark written since the last rewind.
    last: Option<DurableMark>,
    /// How many times the mark was moved back. A sync point taken before a
    /// rewind must not record its mark after it.
    rewinds: u64,
}

impl MarkFile {
    /// Open the mark, skipping any write or sync when the existing on-disk
    /// mark already matches `mark` (clean reopen, #3443). Otherwise syncs
    /// `ensure_active_synced` before recording `mark` durably and syncing
    /// `dir` when the file was newly created.
    pub(super) fn open(
        dir: &Path,
        mark: DurableMark,
        ensure_active_synced: impl FnOnce() -> crate::Result<()>,
    ) -> crate::Result<(Self, bool)> {
        let path = dir.join(FILE_NAME);
        let existed = crate::fs::try_exists(&path)?;
        let existing = if existed { load(dir) } else { None };
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        if existed && existing == Some(mark) {
            return Ok((
                Self {
                    file,
                    last: Some(mark),
                    rewinds: 0,
                },
                true,
            ));
        }
        ensure_active_synced()?;
        let mut opened = Self {
            file,
            last: None,
            rewinds: 0,
        };
        opened.rewind(mark)?;
        if !existed {
            sync_dir(dir)?;
        }
        Ok((opened, false))
    }

    /// Open `durable.mark` for `active`, skipping the active sync, mark
    /// rewrite, and directory flush when the on-disk mark already matches
    /// (#3443).
    pub(super) fn open_for_active(
        dir: &Path,
        active: &mut crate::segment::frame::writer::FrameWriter,
    ) -> crate::Result<Self> {
        let opening_mark = DurableMark {
            segment: active.header().first_index.get(),
            synced_bytes: active.size_bytes(),
        };
        let (mark, matched) = Self::open(dir, opening_mark, || {
            if active.synced_bytes() < active.size_bytes() {
                active.sync()?;
            }
            Ok(())
        })?;
        if matched {
            active.synced_to(active.size_bytes());
        }
        Ok(mark)
    }

    pub(super) fn rewinds(&self) -> u64 {
        self.rewinds
    }

    /// Record that a sync covered `mark`, unless a rewind came since
    /// `rewinds` was read or the mark is already past it. Called only after
    /// the sync returned. Best effort: a mark that failed to move is only
    /// behind, which widens what recovery may cut after a power cut.
    pub(super) fn note(&mut self, mark: DurableMark, rewinds: u64, label: &str) {
        if rewinds != self.rewinds || self.last >= Some(mark) {
            return;
        }
        match write_at(&self.file, &mark.encode(), 0) {
            Ok(()) => self.last = Some(mark),
            Err(err) => {
                tracing::warn!(log = label, error = %err, "could not update the frame log's durable mark");
            }
        }
    }

    /// Move the mark to `mark` wherever it falls, and sync it. The caller
    /// synced the log through `mark` first. Called when a truncation cut
    /// below the mark, before anything is appended past the cut: a mark left
    /// past it would make the next open refuse a tail it could repair.
    pub(super) fn rewind(&mut self, mark: DurableMark) -> io::Result<()> {
        self.rewinds += 1;
        self.last = None;
        write_at(&self.file, &mark.encode(), 0)?;
        sync_data(&self.file)?;
        self.last = Some(mark);
        Ok(())
    }
}
