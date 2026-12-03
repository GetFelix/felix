//! A Raft log kept as segments of batch frames: one entry is one frame.
//!
//! Each frame carries its entry's Raft index and the base offset of its
//! records, and the two are separate numbers. The log derives every base
//! offset from the frame before ([`offset_after`]) and refuses an append
//! stamped with any other, so two members that agree on an entry agree on
//! the offsets after it. Three things set a base that is not derived: an
//! empty log's start, [`FrameLog::restart_at`], and the first entry of a
//! re-form epoch ([`EpochStart`]).
//!
//! Segments are named by the Raft index of their first frame. The rules
//! that keep the log free of holes, and what recovery may cut, are in
//! `docs/storage-format.md`, "A Raft log of frames".

use std::io;
use std::path::{Path, PathBuf};

use crate::fs::{OpenOptions, read_dir, remove_file};
use crate::io::{sync_data, sync_dir};
use crate::log::Offset;
use crate::segment::frame::index::FrameIndex;
use crate::segment::frame::reader::FrameReader;
use crate::segment::frame::scan::{FrameScan, scan_frames};
use crate::segment::frame::writer::FrameWriter;
use crate::segment::frame::{
    FRAME_SEGMENT_HEADER_LEN, Frame, FrameHeader, FrameKind, FrameSegmentHeader, PieceTag,
};
use crate::segment::scan::TailRepair;
use crate::{Corruption, CorruptionKind, Result, StorageError};

use crate::segment::frame::FRAME_SEGMENT_SUFFIX as SEGMENT_SUFFIX;
const INDEX_SUFFIX: &str = ".fidx";

pub use crate::segment::frame::offset_after;

/// How a [`FrameLog`] lays out its segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameLogConfig {
    /// A new segment starts once the active one holds this many bytes.
    pub segment_bytes: u64,
    /// Bytes of frames between two entries of a segment's sparse index.
    pub index_spacing_bytes: u64,
    /// Reserve a new segment's blocks up front.
    pub preallocate: bool,
    /// Mirrors [`crate::log::LogConfig::repair_checksum_tail`], for the
    /// active segment only.
    pub repair_checksum_tail: bool,
}

/// Where a log with no entry starts: the index and the base offset of its
/// first entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogStart {
    pub index: u64,
    pub offset: Offset,
}

/// Where a re-form epoch starts, from the copy's `raft-epoch` file: the
/// epoch's base ends at `after` (the index and offset after its last entry)
/// and the epoch's first entry is at `first`.
///
/// This is the only jump a log takes. The epoch's first entry begins a
/// segment of its own, and the log accepts that segment past the end of the
/// one before it only when the jump is exactly from `after` to `first` of an
/// epoch start the caller named, at open or through
/// [`FrameLog::add_epoch`]. Recovery checks the same pair between every two
/// segments, and inside a segment every entry is at its derived offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochStart {
    pub after: LogStart,
    pub first: LogStart,
}

impl EpochStart {
    /// A start that goes forward in both numbers: anything else would give
    /// an index or an offset out twice.
    fn check(&self) -> std::result::Result<(), &'static str> {
        if self.first.index <= self.after.index || self.first.offset < self.after.offset {
            return Err("an epoch must start past its base's end");
        }
        Ok(())
    }

    /// Whether a log whose next entry is at `next` may continue at `at`.
    fn spans(&self, next: LogStart, at: LogStart) -> bool {
        self.after == next && self.first == at
    }
}

/// The last entry a log holds: its index and generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LastEntry {
    pub index: u64,
    pub generation: u64,
}

/// See [`FrameLog::sync_point`].
#[derive(Debug)]
pub struct SyncPoint {
    /// The active segment when the point was taken.
    file: std::sync::Arc<crate::fs::File>,
    size: u64,
    last: Option<u64>,
}

impl SyncPoint {
    /// Sync the segment's data.
    pub fn sync(&self) -> std::io::Result<()> {
        crate::io::sync_data(&self.file)
    }
}

/// A directory of frame segments read and written as one Raft log.
///
/// Calls are blocking. Appends, truncation and purges take `&mut self`, so
/// they are serialized as openraft requires; reads take `&self`.
#[derive(Debug)]
pub struct FrameLog {
    dir: PathBuf,
    label: String,
    config: FrameLogConfig,
    /// Every segment before the active one, oldest first. Each was synced
    /// whole before the next was created.
    sealed: Vec<Sealed>,
    active: FrameWriter,
    /// The caller's purged id: entries at or below it are never read.
    purged: Option<u64>,
    last: Option<LastEntry>,
    /// The base offset the next entry must carry.
    next_offset: Offset,
    /// The last index a sync covered.
    synced: Option<u64>,
    /// Set when a truncation or restart failed part way; the segments in
    /// memory may no longer match the directory.
    poisoned: Option<String>,
    /// The re-form epochs whose first entry may start past the end of the
    /// entry before it.
    epochs: Vec<EpochStart>,
}

#[derive(Debug)]
struct Sealed {
    header: FrameSegmentHeader,
    index: FrameIndex,
    /// Where its last frame ends.
    end: u64,
    next_index: u64,
}

impl FrameLog {
    /// Open the log in `dir`, recovering it.
    ///
    /// `purged` is the caller's purged id, which it stores before asking for
    /// a purge. `start` is where the log continues when it holds no entry
    /// after `purged`: a new log's first entry, or after a purge past the
    /// end, the snapshot's next index and next offset.
    ///
    /// A newest segment whose creation never finished (no whole header, no
    /// frame) is removed. Segments whose every entry is at or below `purged`
    /// are removed, finishing an interrupted purge, unless `purged` is the
    /// entry just before an epoch's first. Only the active segment
    /// may have a torn tail, which is cut; a damaged sealed segment, an
    /// entry not at its derived offset, or segments that do not follow each
    /// other in both index and derived offset, fail the open. A segment may
    /// start past the one before it only at one of `epochs`. Last, a log
    /// that ends at or below `purged` restarts at `start`, finishing a
    /// restart a crash interrupted or never began, unless it ends at an
    /// epoch's base and `purged` is the entry just before that epoch: then
    /// the base stays below the purged id and the epoch's first append
    /// starts past it.
    pub fn open(
        dir: &Path,
        label: &str,
        config: FrameLogConfig,
        start: LogStart,
        purged: Option<u64>,
        epochs: &[EpochStart],
    ) -> Result<Self> {
        for epoch in epochs {
            epoch.check().map_err(StorageError::Unsupported)?;
        }
        let mut firsts = segment_firsts(dir)?;
        if let Some(&newest) = firsts.last()
            && unfinished(dir, newest)?
        {
            tracing::warn!(
                log = label,
                segment = newest,
                "discarding a segment whose creation never finished"
            );
            remove_segment(dir, newest)?;
            firsts.pop();
        }
        // A purged id just before an epoch's first entry is the epoch's
        // start, not a purge: the base below it stays, as the start left it.
        let starts_epoch = |purged: u64| {
            epochs
                .iter()
                .any(|epoch| epoch.first.index == purged.saturating_add(1))
        };
        if let Some(purged) = purged.filter(|&purged| !starts_epoch(purged)) {
            while firsts.len() > 1 && firsts[1] <= purged.saturating_add(1) {
                remove_segment(dir, firsts[0])?;
                firsts.remove(0);
            }
        }
        let Some((&last_first, older)) = firsts.split_last() else {
            let active = create_segment(dir, &config, start)?;
            let mut log = Self::with(dir, label, config, Vec::new(), active, purged);
            log.epochs = epochs.to_vec();
            return Ok(log);
        };
        let mut log = Self::recover(dir, label, config, last_first, older, purged, epochs)?;
        if purged.is_some_and(|purged| purged >= log.next_index())
            && purged
                .and_then(|purged| log.waiting_epoch(purged))
                .is_none()
        {
            log.restart_at(start)?;
        }
        Ok(log)
    }

    fn recover(
        dir: &Path,
        label: &str,
        config: FrameLogConfig,
        last_first: u64,
        older: &[u64],
        purged: Option<u64>,
        epochs: &[EpochStart],
    ) -> Result<Self> {
        let mut sealed = Vec::with_capacity(older.len());
        let mut last: Option<FrameHeader> = None;
        let mut expected: Option<(u64, Offset)> = None;
        for &first in older {
            let (segment, tail) = open_sealed(dir, label, &config, first)?;
            follows(label, first, &segment.header, expected, epochs)?;
            expected = Some((segment.next_index, derived(&tail)?));
            last = Some(tail);
            sealed.push(segment);
        }
        let scan = scan_segment(dir, label, &config, last_first, config.repair_checksum_tail)?;
        follows(label, last_first, &scan.header, expected, epochs)?;
        underived(label, last_first, &scan)?;
        if let Some(tail) = &scan.torn_tail {
            tracing::warn!(
                log = label,
                segment = last_first,
                position = tail.position,
                discarded_bytes = tail.discarded_bytes,
                cause = %tail.cause,
                "cutting a torn tail off a Raft frame log"
            );
        }
        last = scan.last_header.or(last);
        let active = FrameWriter::reopen(
            &segment_path(dir, last_first),
            &index_path(dir, last_first),
            scan,
        )?;
        let mut log = Self::with(dir, label, config, sealed, active, purged);
        log.epochs = epochs.to_vec();
        log.last = last.map(last_entry);
        log.next_offset = match last {
            Some(h) if h.index + 1 == log.active.next_index() => derived(&h)?,
            _ => log.active.header().base_offset,
        };
        // What the open read was synced by its reopen.
        log.synced = log.last.map(|last| last.index);
        Ok(log)
    }

    fn with(
        dir: &Path,
        label: &str,
        config: FrameLogConfig,
        sealed: Vec<Sealed>,
        active: FrameWriter,
        purged: Option<u64>,
    ) -> Self {
        let next_offset = active.header().base_offset;
        Self {
            dir: dir.to_path_buf(),
            label: label.to_owned(),
            config,
            sealed,
            active,
            purged,
            last: None,
            next_offset,
            synced: None,
            poisoned: None,
            epochs: Vec::new(),
        }
    }

    /// Name a re-form epoch whose first entry may start past the log's end,
    /// once the copy's `raft-epoch` file holds it. Naming one twice is a
    /// no-op.
    pub fn add_epoch(&mut self, epoch: EpochStart) -> Result<()> {
        epoch.check().map_err(StorageError::Unsupported)?;
        if !self.epochs.contains(&epoch) {
            self.epochs.push(epoch);
        }
        Ok(())
    }

    /// Begin `epoch`'s segment now, before its first entry arrives, with
    /// `purged` as the purged id: the entry just before the epoch. The log
    /// must end at the epoch's base. The base stays below the purged id,
    /// and the next entry is the epoch's first.
    ///
    /// The epoch must be in the copy's `raft-epoch` file already, so an open
    /// after a crash here names it too and accepts the new segment, empty or
    /// not.
    pub fn open_epoch(&mut self, epoch: EpochStart, purged: u64) -> Result<()> {
        self.check_usable()?;
        epoch.check().map_err(StorageError::Unsupported)?;
        let next = LogStart {
            index: self.next_index(),
            offset: self.next_offset,
        };
        if epoch.after != next || epoch.first.index != purged.saturating_add(1) {
            return Err(refused(format!(
                "{}: an epoch from {:?} to {:?} with purged id {purged} does not start where the log ends, at {next:?}",
                self.label, epoch.after, epoch.first
            )));
        }
        self.add_epoch(epoch)?;
        self.purged = Some(self.purged.map_or(purged, |held| held.max(purged)));
        self.start_epoch(epoch.first)
    }

    /// Take `purged` as the purged id without removing or restarting
    /// anything. For a caller that, like a Raft log on record segments,
    /// keeps what is below its purged id until its next purge or append:
    /// at open it cannot tell a re-form's base from a removal's leftovers.
    pub fn hide_through(&mut self, purged: u64) {
        self.purged = Some(self.purged.map_or(purged, |held| held.max(purged)));
    }

    /// Where the oldest segment starts, whatever the purged id.
    pub fn oldest_index(&self) -> u64 {
        self.sealed
            .first()
            .map_or(self.active.header().first_index, |s| s.header.first_index)
    }

    /// The last entry on disk, at or below the purged id too.
    pub fn last_held(&self) -> Option<LastEntry> {
        self.last
    }

    /// The epoch whose first entry the log waits for: one whose base ends
    /// where the log does and which starts just after `purged`.
    fn waiting_epoch(&self, purged: u64) -> Option<EpochStart> {
        let next = LogStart {
            index: self.next_index(),
            offset: self.next_offset,
        };
        self.epochs
            .iter()
            .copied()
            .find(|epoch| epoch.after == next && epoch.first.index == purged.saturating_add(1))
    }

    /// The index of the first entry the log holds or will hold.
    pub fn first_index(&self) -> u64 {
        let oldest = self.oldest_index();
        match self.purged {
            Some(purged) => oldest.max(purged.saturating_add(1)),
            None => oldest,
        }
    }

    /// The index the next entry must have.
    pub fn next_index(&self) -> u64 {
        self.active.next_index()
    }

    /// The base offset the next entry must carry.
    pub fn next_offset(&self) -> Offset {
        self.next_offset
    }

    /// The last entry the log holds above its purged id, if any.
    pub fn last(&self) -> Option<LastEntry> {
        self.last
            .filter(|last| self.purged.is_none_or(|purged| last.index > purged))
    }

    /// The last index a sync covered. An append's callback may fire once
    /// this reaches the append's last entry.
    pub fn synced(&self) -> Option<u64> {
        self.synced
    }

    pub fn purged(&self) -> Option<u64> {
        self.purged
    }

    /// Write `frames` after the last entry. Readable when this returns,
    /// durable only after [`Self::sync`].
    ///
    /// Each frame must have the next index, a generation no lower than the
    /// entry before it, and exactly the base offset the log derives. A
    /// frame stamped with another base means its writer and this log
    /// disagree about what came before, so the append is refused before
    /// anything is written.
    ///
    /// The one exception is a re-form epoch's first entry: when the log
    /// holds no entry above its purged id, the purged id is the entry just
    /// before the epoch, and the log ends at the epoch's base, the first
    /// frame may be at the epoch's first index and offset. It then begins a
    /// new segment.
    pub fn append(&mut self, frames: &[Frame]) -> Result<()> {
        self.check_usable()?;
        let jump = frames.first().and_then(|first| {
            let at = LogStart {
                index: first.index,
                offset: first.base_offset,
            };
            let epoch = self.waiting_epoch(self.purged?)?;
            (first.index != self.next_index() && epoch.first == at).then_some(at)
        });
        let (mut index, mut offset) = match jump {
            Some(first) => (first.index, first.offset),
            None => (self.next_index(), self.next_offset),
        };
        // The base below an epoch's purged id is no entry before it.
        let mut generation = match jump {
            Some(_) => None,
            None => self.last.map(|last| last.generation),
        };
        for frame in frames {
            if frame.index != index {
                return Err(refused(format!(
                    "{}: entry {} does not follow the log, whose next index is {index}",
                    self.label, frame.index
                )));
            }
            if frame.base_offset != offset {
                return Err(refused(format!(
                    "{}: entry {index} is stamped at offset {}, but the log derives {offset}",
                    self.label, frame.base_offset
                )));
            }
            if generation.is_some_and(|last| frame.generation < last) {
                return Err(refused(format!(
                    "{}: entry {index} has generation {}, below the entry before it",
                    self.label, frame.generation
                )));
            }
            frame.check().map_err(StorageError::Unsupported)?;
            index += 1;
            offset = offset_after(frame.base_offset, frame.count()).ok_or(
                StorageError::Unsupported("frame offsets run past the largest offset"),
            )?;
            generation = Some(frame.generation);
        }
        // Only once every frame checked out, so a refused append leaves the
        // log as it was.
        if let Some(first) = jump {
            self.start_epoch(first)?;
        }
        // A new segment starts between frames once the active one is full,
        // so a large append spans segments as a run of small ones would.
        let (mut from, mut size) = (0, self.active.size_bytes());
        for (at, frame) in frames.iter().enumerate() {
            let holds_any =
                at > from || self.active.next_index() > self.active.header().first_index;
            if size >= self.config.segment_bytes && holds_any {
                self.write(&frames[from..at])?;
                self.roll(LogStart {
                    index: frame.index,
                    offset: frame.base_offset,
                })?;
                (from, size) = (at, self.active.size_bytes());
            }
            size += frame.encoded_len();
        }
        self.write(&frames[from..])
    }

    fn write(&mut self, frames: &[Frame]) -> Result<()> {
        let Some(last) = frames.last() else {
            return Ok(());
        };
        self.active.append(frames)?;
        self.last = Some(LastEntry {
            index: last.index,
            generation: last.generation,
        });
        self.next_offset = offset_after(last.base_offset, last.count()).ok_or(
            StorageError::Unsupported("frame offsets run past the largest offset"),
        )?;
        Ok(())
    }

    /// Begin a segment at an epoch's first entry. The active segment is
    /// sealed, or replaced when it holds no frame, since a sealed segment
    /// always holds one. The empty one is removed before the new one is
    /// created: a crash between leaves the log ending where it did, with
    /// the epoch still waiting, and the next open picks it up from there.
    fn start_epoch(&mut self, first: LogStart) -> Result<()> {
        if self.active.next_index() > self.active.header().first_index {
            return self.roll(first);
        }
        self.poisoned = Some(format!(
            "starting the epoch at index {} failed",
            first.index
        ));
        let step = || crate::disk_log::crash_point::reached(&self.dir).map_err(StorageError::Io);
        remove_segment(&self.dir, self.active.header().first_index)?;
        step()?;
        self.active = create_segment(&self.dir, &self.config, first)?;
        step()?;
        self.next_offset = first.offset;
        self.poisoned = None;
        Ok(())
    }

    /// Make every appended entry durable.
    pub fn sync(&mut self) -> Result<()> {
        self.check_usable()?;
        self.active.sync()?;
        self.synced = self.last.map(|last| last.index);
        Ok(())
    }

    /// Whether the log takes appends: nothing poisoned it or its active
    /// segment. A write the disk refused leaves both usable.
    pub fn writable(&self) -> bool {
        self.check_usable().is_ok() && self.active.is_usable()
    }

    /// What a sync run without the log must cover: the active segment's file
    /// and its written length, and the last entry written. Sealed segments
    /// were synced when they were sealed.
    pub fn sync_point(&self) -> Result<SyncPoint> {
        self.check_usable()?;
        let (file, size) = self.active.sync_point()?;
        Ok(SyncPoint {
            file,
            size,
            last: self.last.map(|last| last.index),
        })
    }

    /// A sync of `point.file` returned. The caller makes sure nothing was cut
    /// from the log since the point was taken.
    pub fn synced_by(&mut self, point: &SyncPoint) {
        if let Ok((active, _)) = self.active.sync_point()
            && std::sync::Arc::ptr_eq(&active, &point.file)
        {
            self.active.synced_to(point.size);
        }
        self.synced = self.synced.max(point.last);
    }

    /// Seal the active segment and start the next. The sealed one is synced
    /// first: a later segment on disk means every one before it is whole.
    fn roll(&mut self, start: LogStart) -> Result<()> {
        self.active.sync()?;
        // A failed create may leave part of the new segment behind, which a
        // second try would trip over, so it stops the log.
        let next = create_segment(&self.dir, &self.config, start).inspect_err(|err| {
            self.poisoned = Some(format!(
                "creating the segment at index {} failed ({err})",
                start.index
            ));
        })?;
        let old = std::mem::replace(&mut self.active, next);
        self.sealed.push(sealed_from(&old));
        self.next_offset = start.offset;
        Ok(())
    }

    /// Remove every entry after `last_kept`, or every entry when it is
    /// `None`. Refused below the log's first index; naming the purged id
    /// removes every entry.
    ///
    /// Segments wholly past the cut go first, newest first, each removal
    /// synced, so a crash leaves a prefix and never a hole. Then the
    /// segment holding the cut is cut back to a frame boundary and synced
    /// before this returns, so nothing removed comes back after a crash.
    pub fn truncate_after(&mut self, last_kept: Option<u64>) -> Result<()> {
        self.check_usable()?;
        let first = self.first_index();
        let from = match last_kept {
            Some(index) => index.saturating_add(1),
            None => first,
        };
        if from < first {
            return Err(StorageError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{}: truncating after {last_kept:?} reaches below the log's first index {first}",
                    self.label
                ),
            )));
        }
        if from >= self.next_index() {
            return Ok(());
        }
        // From here a failure can leave memory and disk apart.
        self.poisoned = Some(format!("a truncation after {last_kept:?} failed"));
        let mut segments = self.firsts();
        while segments.len() > 1 && segments.last().is_some_and(|&first| first >= from) {
            let first = segments.pop().expect("more than one segment");
            remove_segment(&self.dir, first)?;
        }
        let target = *segments.last().expect("one segment is never removed");
        let (target_index, target_end, target_next) = match self.sealed.get(segments.len() - 1) {
            Some(sealed) => (&sealed.index, sealed.end, sealed.next_index),
            None => (
                self.active.index(),
                self.active.size_bytes(),
                self.active.next_index(),
            ),
        };
        // Below an epoch's first entry the segment before it ends short of
        // `from`, and keeps all it holds.
        let kept_next = from.min(target_next);
        let path = segment_path(&self.dir, target);
        let reader = FrameReader::open(&path, target, &self.label)?;
        let cut = reader
            .position_of(target_index, from, target_end)?
            .unwrap_or(target_end);
        drop(reader);
        let file = OpenOptions::new().write(true).open(&path)?;
        file.set_len(cut)?;
        sync_data(&file)?;
        drop(file);
        let scan = scan_segment(&self.dir, &self.label, &self.config, target, false)?;
        if scan.torn_tail.is_some() || scan.next_index != kept_next {
            return Err(corrupt(
                &self.label,
                target,
                scan.valid_bytes,
                CorruptionKind::IndexOutOfOrder {
                    expected: kept_next,
                    found: scan.next_index,
                },
            ));
        }
        let header = scan.last_header;
        let base = scan.header.base_offset;
        self.active = FrameWriter::reopen(&path, &index_path(&self.dir, target), scan)?;
        self.sealed.truncate(segments.len() - 1);
        self.last = header.map(last_entry).or_else(|| self.sealed_last_header());
        self.next_offset = match header {
            Some(h) => derived(&h)?,
            None => base,
        };
        // Sealed segments were synced whole and the cut one by its reopen.
        self.synced = self.last.map(|last| last.index);
        self.poisoned = None;
        Ok(())
    }

    /// The last entry of the newest sealed segment, after the active one
    /// was cut to nothing.
    fn sealed_last_header(&self) -> Option<LastEntry> {
        let sealed = self.sealed.last()?;
        let reader = FrameReader::open(
            &segment_path(&self.dir, sealed.header.first_index),
            sealed.header.first_index,
            &self.label,
        )
        .ok()?;
        let index = sealed.next_index.checked_sub(1)?;
        let frame = reader
            .frame_at_index(&sealed.index, index, sealed.end)
            .ok()??;
        Some(LastEntry {
            index: frame.index,
            generation: frame.generation,
        })
    }

    /// Where the oldest segment would start after [`Self::purge_through`]
    /// `index`, which removes nothing yet.
    pub fn oldest_after_purge(&self, index: u64) -> u64 {
        let firsts: Vec<u64> = self
            .sealed
            .iter()
            .map(|s| s.header.first_index)
            .chain([self.active.header().first_index])
            .collect();
        firsts
            .windows(2)
            .find(|pair| pair[1] > index.saturating_add(1))
            .map_or(self.active.header().first_index, |pair| pair[0])
    }

    /// Every sealed segment, oldest first, as the index after its last
    /// entry and its size in bytes, and the active segment's size: what a
    /// retention pass weighs.
    pub(crate) fn sealed_sizes(&self) -> (Vec<(u64, u64)>, u64) {
        let sealed = self
            .sealed
            .iter()
            .map(|sealed| (sealed.next_index, sealed.end))
            .collect();
        (sealed, self.active.size_bytes())
    }

    /// Drop every entry up to and including `index`.
    ///
    /// The caller stores `index` as its purged id before calling: from then
    /// on no read returns an entry at or below it, whatever is left on
    /// disk. Sealed segments go whole, oldest first, each removal synced
    /// before the next, so frames at or below `index` can stay in a segment
    /// that also holds later ones. The active segment is never removed.
    pub fn purge_through(&mut self, index: u64) -> Result<()> {
        let dropped = self.drop_through(index)?;
        remove_segments(&self.dir, &dropped)
    }

    /// [`Self::purge_through`], leaving the files on disk: the first index
    /// of each sealed segment it took off the list, oldest first, for the
    /// caller to pass to [`remove_segments`] once it lets the log go. Until
    /// then they hold only entries at or below the purged id, so an open
    /// after a crash hides them and the next purge removes them.
    pub(crate) fn drop_through(&mut self, index: u64) -> Result<Vec<u64>> {
        self.check_usable()?;
        self.purged = Some(self.purged.map_or(index, |purged| purged.max(index)));
        let mut dropped = Vec::new();
        while let Some(oldest) = self.sealed.first() {
            let next_first = self
                .sealed
                .get(1)
                .map_or(self.active.header().first_index, |s| s.header.first_index);
            if next_first > index.saturating_add(1) {
                break;
            }
            dropped.push(oldest.header.first_index);
            self.sealed.remove(0);
        }
        Ok(dropped)
    }

    /// Start the log again at `start`, after a purge past its last entry:
    /// openraft's purge after a snapshot install that the log never held.
    ///
    /// `start` comes from the snapshot: the index after its last entry and
    /// the next offset it carries. The purged id must be the entry just
    /// before `start.index`, and `start` must not go below the log's next
    /// index or offset. The new segment is created and synced before the old
    /// ones are removed, so a crash between the two leaves segments the next
    /// open removes as purged.
    pub fn restart_at(&mut self, start: LogStart) -> Result<()> {
        self.check_usable()?;
        if self
            .purged
            .is_none_or(|purged| purged.saturating_add(1) != start.index)
        {
            return Err(refused(format!(
                "{}: a restart at index {} needs the entry before it purged, and the purged id is {:?}",
                self.label, start.index, self.purged
            )));
        }
        let (next_index, next_offset) = (self.next_index(), self.next_offset);
        if start.index < next_index
            || start.offset < next_offset
            || (start.index == next_index && start.offset != next_offset)
        {
            return Err(refused(format!(
                "{}: a restart at index {} offset {} does not follow the log's next index {next_index} offset {next_offset}",
                self.label, start.index, start.offset
            )));
        }
        if start.index == next_index {
            return Ok(());
        }
        self.poisoned = Some(format!("a restart at index {} failed", start.index));
        let next = create_segment(&self.dir, &self.config, start)?;
        let old = std::mem::replace(&mut self.active, next);
        let mut firsts: Vec<u64> = self.sealed.iter().map(|s| s.header.first_index).collect();
        firsts.push(old.header().first_index);
        drop(old);
        for first in firsts {
            remove_segment(&self.dir, first)?;
        }
        self.sealed.clear();
        self.last = None;
        self.next_offset = start.offset;
        self.synced = None;
        self.poisoned = None;
        Ok(())
    }

    /// The entries with indexes in `from..until`. Refused below the first
    /// index; empty at or past the log's end.
    pub fn read_range(&self, from: u64, until: u64) -> Result<Vec<Frame>> {
        self.read_from(self.first_index(), from, until)
    }

    /// As [`Self::read_range`], below the purged id too: a re-formed copy
    /// serves the base it keeps below its purged id.
    pub fn read_held(&self, from: u64, until: u64) -> Result<Vec<Frame>> {
        self.read_from(self.oldest_index(), from, until)
    }

    /// The first index at or after `index` that some segment holds, below
    /// the purged id too. Only a re-form's gap lies between two segments'
    /// indexes, so this is how a read steps over one.
    pub(crate) fn next_held_index(&self, index: u64) -> Option<u64> {
        self.segments()
            .iter()
            .filter(|s| s.next_index > s.header.first_index && s.next_index > index)
            .map(|s| s.header.first_index.max(index))
            .min()
    }

    fn read_from(&self, first: u64, from: u64, until: u64) -> Result<Vec<Frame>> {
        self.check_usable()?;
        if from < first {
            return Err(StorageError::Trimmed {
                requested: from,
                oldest: first,
                trim_headers: None,
            });
        }
        let until = until.min(self.next_index());
        let mut frames = Vec::new();
        for segment in self.segments() {
            if from >= until {
                break;
            }
            if segment.next_index <= from {
                continue;
            }
            let reader = FrameReader::open(&segment.path, segment.header.first_index, &self.label)?;
            let read = reader.read_index_range(segment.index, from, until, segment.end)?;
            frames.extend(read);
        }
        Ok(frames)
    }

    /// Entries holding records at `offset` and after, up to about
    /// `max_bytes`, and always at least one when there is one. The first may
    /// start before `offset`; [`Frame::records_from`] gives its records from
    /// there. Entries that hold no record and entries at or below the
    /// purged id are passed over.
    ///
    /// A conditional batch stored as pieces is returned only whole: a read
    /// that starts inside one goes back to its first piece, one that ends
    /// inside one reads on until its last piece, a batch a leader change cut
    /// short is never returned, and one whose last piece is not yet in the
    /// log is held back.
    pub fn read_from_offset(&self, offset: Offset, max_bytes: u64) -> Result<Vec<Frame>> {
        self.check_usable()?;
        let mut raw = self.read_raw(offset, max_bytes)?;
        if let Some(first) = raw.first()
            && let Some(piece) = conditional_piece(first)
            && piece.position > 0
        {
            // Pieces sit at consecutive indexes and take one offset each.
            let batch_index = first.index.saturating_sub(u64::from(piece.position));
            if batch_index < self.first_index() {
                // The batch's first pieces were purged, so it can never be
                // read whole. Its offsets are gone like any purged ones.
                return Err(StorageError::Trimmed {
                    requested: offset,
                    oldest: first.base_offset + u64::from(piece.len - piece.position),
                    trim_headers: None,
                });
            }
            let start = first.base_offset.saturating_sub(u64::from(piece.position));
            raw = self.read_raw(start, max_bytes)?;
        }
        // A page that ends inside a batch reads the rest of that batch only,
        // so a read returns at most `max_bytes` and one batch more.
        if let Some(last) = raw.last()
            && let Some(piece) = conditional_piece(last)
            && piece.position + 1 < piece.len
        {
            let rest = u64::from(piece.len - 1 - piece.position);
            let more = self.read_range(last.index + 1, last.index + 1 + rest)?;
            raw.extend(more.into_iter().filter(|frame| frame.count() > 0));
        }
        let mut frames = whole_batches(raw);
        frames.retain(|frame| frame.end_offset().is_none_or(|end| end > offset));
        Ok(frames)
    }

    fn read_raw(&self, offset: Offset, max_bytes: u64) -> Result<Vec<Frame>> {
        let first = self.first_index();
        let segments = self.segments();
        // The newest segment that starts at or below `offset`: no earlier
        // one holds it.
        let from = segments
            .iter()
            .rposition(|s| s.header.base_offset <= offset)
            .unwrap_or(0);
        let mut frames = Vec::new();
        let mut bytes = 0u64;
        for segment in &segments[from..] {
            if !frames.is_empty() && bytes >= max_bytes {
                break;
            }
            if segment.next_index <= first {
                continue;
            }
            let reader = FrameReader::open(&segment.path, segment.header.first_index, &self.label)?;
            let budget = max_bytes.saturating_sub(bytes);
            for frame in reader.read_from_offset(segment.index, offset, segment.end, budget)? {
                if frame.index < first {
                    continue;
                }
                bytes += frame.encoded_len();
                frames.push(frame);
            }
        }
        Ok(frames)
    }

    fn segments(&self) -> Vec<SegmentView<'_>> {
        let mut views: Vec<SegmentView<'_>> = self
            .sealed
            .iter()
            .map(|s| SegmentView {
                path: segment_path(&self.dir, s.header.first_index),
                header: &s.header,
                index: &s.index,
                end: s.end,
                next_index: s.next_index,
            })
            .collect();
        views.push(SegmentView {
            path: segment_path(&self.dir, self.active.header().first_index),
            header: self.active.header(),
            index: self.active.index(),
            end: self.active.size_bytes(),
            next_index: self.active.next_index(),
        });
        views
    }

    fn firsts(&self) -> Vec<u64> {
        self.segments()
            .iter()
            .map(|s| s.header.first_index)
            .collect()
    }

    fn check_usable(&self) -> Result<()> {
        match &self.poisoned {
            Some(reason) => Err(StorageError::Poisoned {
                shard: self.label.clone(),
                reason: reason.clone(),
            }),
            None => Ok(()),
        }
    }
}

struct SegmentView<'a> {
    path: PathBuf,
    header: &'a FrameSegmentHeader,
    index: &'a FrameIndex,
    end: u64,
    next_index: u64,
}

fn sealed_from(writer: &FrameWriter) -> Sealed {
    Sealed {
        header: *writer.header(),
        index: writer.index().clone(),
        end: writer.size_bytes(),
        next_index: writer.next_index(),
    }
}

/// The piece tag of a conditional batch's record.
fn conditional_piece(frame: &Frame) -> Option<PieceTag> {
    match frame.kind {
        FrameKind::Piece(piece) if piece.conditional() => Some(piece),
        _ => None,
    }
}

/// `frames` with every conditional batch that is not whole taken out: one
/// cut short by a leader change, and one still waiting for its last piece.
/// A batch's pieces are at consecutive indexes, in order, with one length.
fn whole_batches(frames: Vec<Frame>) -> Vec<Frame> {
    let mut whole = Vec::with_capacity(frames.len());
    let mut pending: Vec<Frame> = Vec::new();
    for frame in frames {
        let Some(piece) = conditional_piece(&frame) else {
            pending.clear();
            whole.push(frame);
            continue;
        };
        let follows = pending.last().is_none_or(|before| {
            before.index + 1 == frame.index
                && conditional_piece(before).is_some_and(|b| b.len == piece.len)
        });
        if !follows || piece.position as usize != pending.len() {
            pending.clear();
        }
        if piece.position as usize == pending.len() {
            pending.push(frame);
            if piece.position + 1 == piece.len {
                whole.append(&mut pending);
            }
        }
    }
    whole
}

/// Whether the segment at `first` was created but its header never reached
/// the disk whole: shorter than a header, or exactly a header's length
/// that does not decode. Either way it holds no frame, since nothing is
/// written after a header before the header is synced.
pub(crate) fn unfinished(dir: &Path, first: u64) -> Result<bool> {
    let path = segment_path(dir, first);
    let len = crate::fs::metadata(&path)?.len();
    if len > FRAME_SEGMENT_HEADER_LEN {
        return Ok(false);
    }
    let bytes = crate::fs::read(&path)?;
    Ok(len < FRAME_SEGMENT_HEADER_LEN || FrameSegmentHeader::decode(&bytes).is_err())
}

/// A sealed segment and its last frame. As for record segments, only the
/// frames after its last index entry are checked here, and every read checks
/// the frames it returns. A missing or stale index, or a tail that does not
/// check out, costs a full scan, which decides whether the segment is sound.
fn open_sealed(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    first: u64,
) -> Result<(Sealed, FrameHeader)> {
    let path = segment_path(dir, first);
    let end = crate::fs::metadata(&path)?.len();
    let reader = FrameReader::open(&path, first, label)?;
    let header = *reader.header();
    if header.first_index == first
        && let Some(index) = FrameIndex::load(&index_path(dir, first), &header, end)
        && let Some(tail) = reader.check_tail(&index, end)?
    {
        let segment = Sealed {
            header,
            index,
            end,
            next_index: tail.last.index + 1,
        };
        return Ok((segment, tail.last));
    }
    drop(reader);
    let scan = scan_segment(dir, label, config, first, false)?;
    underived(label, first, &scan)?;
    if let Some(tail) = &scan.torn_tail {
        // Rollover syncs a segment before creating the next, so a sealed
        // segment's tail was never unfinished.
        return Err(corrupt(label, first, tail.position, tail.cause.clone()));
    }
    let Some(last) = scan.last_header else {
        return Err(corrupt(
            label,
            first,
            scan.valid_bytes,
            CorruptionKind::Truncated {
                needed: 1,
                available: 0,
            },
        ));
    };
    if let Err(err) = scan.index.persist(&index_path(dir, first), &scan.header) {
        tracing::warn!(log = label, segment = first, %err, "could not rewrite a frame index");
    }
    let segment = Sealed {
        header: scan.header,
        index: scan.index,
        end: scan.valid_bytes,
        next_index: scan.next_index,
    };
    Ok((segment, last))
}

fn last_entry(header: FrameHeader) -> LastEntry {
    LastEntry {
        index: header.index,
        generation: header.generation,
    }
}

fn derived(header: &FrameHeader) -> Result<Offset> {
    offset_after(header.base_offset, header.count).ok_or(StorageError::Unsupported(
        "frame offsets run past the largest offset",
    ))
}

/// Check that a segment starts where the one before it ends, in index and
/// in derived offset, or exactly at the first entry of an epoch whose base
/// ends there.
fn follows(
    label: &str,
    first: u64,
    header: &FrameSegmentHeader,
    expected: Option<(u64, Offset)>,
    epochs: &[EpochStart],
) -> Result<()> {
    if header.first_index != first {
        return Err(corrupt(
            label,
            first,
            0,
            CorruptionKind::IndexOutOfOrder {
                expected: first,
                found: header.first_index,
            },
        ));
    }
    let Some((index, offset)) = expected else {
        return Ok(());
    };
    let next = LogStart { index, offset };
    let at = LogStart {
        index: header.first_index,
        offset: header.base_offset,
    };
    if epochs.iter().any(|epoch| epoch.spans(next, at)) {
        return Ok(());
    }
    if header.first_index != index {
        return Err(corrupt(
            label,
            first,
            0,
            CorruptionKind::IndexOutOfOrder {
                expected: index,
                found: header.first_index,
            },
        ));
    }
    if header.base_offset != offset {
        return Err(corrupt(
            label,
            first,
            0,
            CorruptionKind::OffsetOutOfOrder {
                expected: offset,
                found: header.base_offset,
            },
        ));
    }
    Ok(())
}

/// Refuse a segment holding an entry that is not at its derived offset.
/// Every jump a Raft log takes is between segments.
fn underived(label: &str, first: u64, scan: &FrameScan) -> Result<()> {
    match scan.underived {
        None => Ok(()),
        Some(at) => Err(corrupt(
            label,
            first,
            0,
            CorruptionKind::OffsetOutOfOrder {
                expected: at.expected,
                found: at.found,
            },
        )),
    }
}

fn scan_segment(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    first: u64,
    checksum_tail: bool,
) -> Result<FrameScan> {
    scan_frames(
        &segment_path(dir, first),
        first,
        label,
        config.index_spacing_bytes,
        TailRepair {
            checksum_tail,
            unsynced_from: None,
        },
    )
}

fn create_segment(dir: &Path, config: &FrameLogConfig, start: LogStart) -> Result<FrameWriter> {
    let header = FrameSegmentHeader {
        base_offset: start.offset,
        first_index: start.index,
        created_at_micros: now_micros(),
    };
    let reserve = if config.preallocate {
        config.segment_bytes
    } else {
        0
    };
    FrameWriter::create(
        &segment_path(dir, start.index),
        &index_path(dir, start.index),
        header,
        reserve,
        config.index_spacing_bytes,
    )
}

/// Remove a segment and its index, the removal synced.
fn remove_segment(dir: &Path, first: u64) -> Result<()> {
    remove_file(segment_path(dir, first))?;
    match remove_file(index_path(dir, first)) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err.into()),
        _ => {}
    }
    sync_dir(dir)?;
    Ok(())
}

/// Remove the segments starting at `firsts`, oldest first, each removal
/// synced before the next, so a crash leaves a longer log and never a gap.
pub(crate) fn remove_segments(dir: &Path, firsts: &[u64]) -> Result<()> {
    for &first in firsts {
        remove_segment(dir, first)?;
    }
    Ok(())
}

/// The first indexes of the segments in `dir`, in order.
pub(crate) fn segment_firsts(dir: &Path) -> Result<Vec<u64>> {
    let mut firsts = Vec::new();
    for entry in read_dir(dir)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(first) = crate::segment::frame::parse_frame_segment_file_name(name) {
            firsts.push(first);
        }
    }
    firsts.sort_unstable();
    Ok(firsts)
}

pub(crate) fn segment_path(dir: &Path, first: u64) -> PathBuf {
    dir.join(format!("{first:020}{SEGMENT_SUFFIX}"))
}

fn index_path(dir: &Path, first: u64) -> PathBuf {
    dir.join(format!("{first:020}{INDEX_SUFFIX}"))
}

fn corrupt(label: &str, segment: u64, position: u64, kind: CorruptionKind) -> StorageError {
    StorageError::Corruption(
        Corruption::new(kind)
            .in_segment(label, segment)
            .at_position(position),
    )
}

fn refused(message: String) -> StorageError {
    StorageError::Io(io::Error::new(io::ErrorKind::InvalidData, message))
}

fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

#[cfg(test)]
mod tests;
