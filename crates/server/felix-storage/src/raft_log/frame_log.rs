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
use std::sync::Arc;

use crate::disk_log::SealedFiles;
use crate::disk_log::durable_mark::DurableMark;
pub use crate::encryption::SegmentKeys;
use crate::encryption::{OpenKeyring, SegmentKey, SegmentSalt};
use crate::fs::{OpenOptions, read_dir, remove_file, rename};
use crate::io::{sync_data, sync_dir};
pub(crate) use crate::log::position::OffsetRuns;
use crate::log::position::one_per_entry;
use crate::log::{LogConfig, Offset};
use crate::segment::frame::index::FrameIndex;
use crate::segment::frame::reader::FrameReader;
use crate::segment::frame::scan::{FrameScan, scan_frames};
use crate::segment::frame::writer::{BlankSegment, FrameWriter};
use crate::segment::frame::{
    Frame, FrameHeader, FrameKind, FrameSegmentHeader, MAX_FRAME_BYTES, SEAL_TAG_LEN,
    SEALED_FRAME_SEGMENT_HEADER_LEN, SegmentSeal, WriteFrame, parse_provisional_file_name,
    provisional_file_name,
};
use crate::segment::scan::TailRepair;
use crate::{Corruption, CorruptionKind, Result, StorageError};

use crate::segment::frame::FRAME_SEGMENT_SUFFIX as SEGMENT_SUFFIX;
const INDEX_SUFFIX: &str = ".fidx";

use crate::log::Index;
pub use crate::segment::frame::offset_after;
use crate::segment::frame::stamp;

mod examine;
mod mark;
mod sealed_index;
pub(crate) use examine::{entries_ending_at, examine, live_segment_paths};
pub(crate) use mark::FILE_NAME as MARK_FILE_NAME;
pub(crate) use sealed_index::{ColdSegment, ReadError, Repair, Warm};
use sealed_index::{IndexRef, Sealed, Seek};

/// How a [`FrameLog`] lays out its segments.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    /// Mirrors [`crate::log::LogConfig::verify_all_on_open`]: an open checks
    /// every frame of every sealed segment, not only those after its last
    /// index entry.
    pub verify_all: bool,
    /// The shard's open keyring. With one, every segment the log creates is
    /// sealed and sealed segments read under it; without one, new segments
    /// are plaintext and a sealed segment is refused. A log may hold both,
    /// oldest plaintext first. See `docs/storage-format.md`, "Sealed
    /// frames".
    pub keys: Option<SegmentKeys>,
}

impl FrameLogConfig {
    fn keyring(&self) -> Option<std::sync::Arc<OpenKeyring>> {
        self.keys.as_ref().map(SegmentKeys::current)
    }

    /// The header of a new segment at `start`, sealed under the newest data
    /// key with a fresh salt when the log has a keyring, the key its frames
    /// are sealed under, and the keys it came from. Hold those until the
    /// header is written: a held key is never pruned (see `SegmentKeys`).
    fn new_header(
        &self,
        start: LogStart,
        switched: bool,
    ) -> Result<(
        FrameSegmentHeader,
        Option<SegmentKey>,
        Option<std::sync::Arc<OpenKeyring>>,
    )> {
        let keyring = self.keys.as_ref().map(SegmentKeys::for_new_segment);
        let seal = match &keyring {
            Some(keys) => Some(SegmentSeal {
                key_id: keys.newest().0,
                salt: SegmentSalt::generate()
                    .map_err(|err| StorageError::Io(io::Error::other(err)))?,
            }),
            None => None,
        };
        let header = FrameSegmentHeader {
            seal,
            base_offset: start.offset,
            first_index: start.index,
            created_at_micros: now_micros(),
            switched,
        };
        let key = header.segment_key(keyring.as_deref())?;
        Ok((header, key, keyring))
    }

    /// Open the segment at `path` for reads, sealed or not.
    fn reader(&self, path: &Path, first: Index, label: &str) -> Result<FrameReader> {
        FrameReader::open_with(path, first.get(), label, self.keyring().as_deref())
    }
}

/// Where a log with no entry starts: the index and the base offset of its
/// first entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogStart {
    pub index: Index,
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
    /// Where the offsets the re-form lost end: from `after` up to here the
    /// control plane saw them committed and the base does not hold them.
    /// `None` when the re-form recorded no end. Read clamped to the jump.
    pub lost_end: Option<Offset>,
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

/// Why a run of offsets in a re-form's jump holds no record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReformSkip {
    /// Committed, but the re-form's base did not hold them.
    Lost,
    /// Padding above the base no one saw committed.
    Skipped,
}

/// A re-form epoch as the copy's `raft-epoch` file names it: its base ends
/// at index `after` and its first entry is at index `first`. When the file
/// records the epoch's first offset, the epoch starts there; otherwise the
/// offsets come from the log, which alone knows where the base ends. Either
/// way every member that holds the base derives the same [`EpochStart`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochGap {
    pub after: Index,
    pub first: Index,
    /// The first offset the re-form planned, from the base's
    /// `first_offset`. `None` pads by index ([`gap_end_offset`]).
    pub first_offset: Option<Offset>,
    /// The base's `lost_end`, see [`EpochStart::lost_end`].
    pub lost_end: Option<Offset>,
}

impl EpochGap {
    /// The epoch's start once its base is known to end at offset `after`.
    pub fn at(&self, after: Offset) -> EpochStart {
        let after = LogStart {
            index: self.after,
            offset: after,
        };
        EpochStart {
            after,
            first: LogStart {
                index: self.first,
                offset: epoch_offset(after, self.first, self.first_offset),
            },
            lost_end: self.lost_end,
        }
    }
}

/// Where an epoch at index `first` over a base that ends at `after` starts
/// its offsets: at `planned`, the first offset the re-form recorded, or by
/// index padding without one. A planned offset below the base's end is
/// kept as it is, so [`EpochStart`]'s check refuses it.
pub fn epoch_offset(after: LogStart, first: Index, planned: Option<Offset>) -> Offset {
    planned.unwrap_or_else(|| gap_end_offset(after, first))
}

/// The base offset of a re-form epoch's first entry, at index `first`,
/// when its base ends at `after`. Each index of the gap takes one offset,
/// as an entry that holds no record still does, and the epoch starts no
/// lower than `first`: an entry never takes more than one offset, so no
/// lost tail below `first` held an offset at or past it, whatever blanks
/// past the offset-rule marker left the base's offsets behind its indexes.
/// The gap snapshot carries the same offset, so a member that installs it
/// and one that keeps the base agree.
pub fn gap_end_offset(after: LogStart, first: Index) -> Offset {
    after
        .offset
        .saturating_add(first.entries_since(after.index))
        .max(one_per_entry::offset_at(first))
}

/// The epochs a log opens with: some named with their offsets, the rest by
/// index until the open finds where their base ends.
struct Epochs {
    known: Vec<EpochStart>,
    gaps: Vec<EpochGap>,
}

impl Epochs {
    /// Give an offset to every gap whose base ends at `next`.
    fn resolve(&mut self, next: LogStart) -> Result<()> {
        let mut i = 0;
        while i < self.gaps.len() {
            if self.gaps[i].after == next.index {
                let epoch = self.gaps.remove(i).at(next.offset);
                epoch.check().map_err(StorageError::Unsupported)?;
                if !self.known.contains(&epoch) {
                    self.known.push(epoch);
                }
            } else {
                i += 1;
            }
        }
        Ok(())
    }
}

/// The last entry a log holds: its index and generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LastEntry {
    pub index: Index,
    pub generation: u64,
}

/// See [`FrameLog::sync_point`].
#[derive(Debug)]
pub struct SyncPoint {
    /// The active segment when the point was taken.
    file: std::sync::Arc<crate::fs::File>,
    /// The active segment's first index, which names it in the mark.
    segment: Index,
    size: u64,
    last: Option<Index>,
    /// The mark's rewinds when the point was taken.
    rewinds: u64,
    /// The seal that was pending: its number and the sealed segment's file.
    seal: Option<(u64, std::sync::Arc<crate::fs::File>)>,
}

impl SyncPoint {
    /// Sync the segment's data. Tagged as a segment flush, as a record
    /// segment's is, so a test fault aimed at segment flushes takes it.
    pub fn sync(&self) -> std::io::Result<()> {
        crate::io::sync_data_at(crate::io::IoSite::Segment, &self.file)
    }

    /// The pending seal this point captured, if any.
    pub fn seal(&self) -> Option<u64> {
        self.seal.as_ref().map(|(seal, _)| *seal)
    }

    /// Sync the segment the captured seal retired, whole.
    pub fn sync_sealed(&self) -> std::io::Result<()> {
        match &self.seal {
            Some((_, file)) => crate::io::sync_data_at(crate::io::IoSite::Segment, file),
            None => Ok(()),
        }
    }
}

/// What [`FrameLog::append_until_sealed`] wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wrote {
    /// Every frame.
    All,
    /// The first `frames`; the rest would need a second roll while seal
    /// `seal` is pending, so they wait for it.
    Until { frames: usize, seal: u64 },
}

/// What a roll does while the seal before it is pending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Roll {
    /// Finish the seal inline.
    Inline,
    /// Grow the active segment up to the ceiling, then stop.
    UntilCeiling,
    /// Grow the active segment as far as the append needs.
    PastCeiling,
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
    /// whole before the next got its live name; the newest may still be
    /// waiting for that sync (`pending`).
    sealed: Vec<Sealed>,
    /// Where the sealed segments' indexes are kept between reads.
    indexes: Arc<SealedFiles>,
    /// What a lookup that finds an index file unusable asks, once set.
    repair: Option<Repair>,
    /// Under a provisional name while `pending` is not yet renamed.
    active: FrameWriter,
    /// The newest sealed segment while its sync and the active segment's
    /// rename are owed. See `docs/storage-format.md`, "A Raft log of frames".
    pending: Option<PendingSeal>,
    /// A blank segment for the next roll, and whether one is being built.
    spare: Option<BlankSegment>,
    spare_building: bool,
    /// The next provisional file number.
    provisional: u64,
    /// The last seal begun, and every seal at or below `settled` is no
    /// longer pending.
    seals: u64,
    settled: u64,
    overshoot: Overshoot,
    /// Frame bytes written since the last [`Self::take_written`].
    written: u64,
    /// Segment files a roll had to create because no spare was ready.
    #[cfg(test)]
    roll_creates: u64,
    /// The caller's purged id: entries at or below it are never read.
    purged: Option<Index>,
    last: Option<LastEntry>,
    /// The base offset the next entry must carry.
    next_offset: Offset,
    /// Whether the next entry comes after the offset-rule marker.
    next_switched: bool,
    /// The base offsets of the entries from some index up to the tail.
    offsets: OffsetRuns,
    /// The last index a sync covered.
    synced: Option<Index>,
    /// Set when a truncation or restart failed part way; the segments in
    /// memory may no longer match the directory.
    poisoned: Option<String>,
    /// The re-form epochs whose first entry may start past the end of the
    /// entry before it.
    epochs: Vec<EpochStart>,
    /// How far the active segment is known synced, for the next open.
    mark: mark::MarkFile,
}

/// A sealed segment whose sync is owed before the segment after it may
/// take its live name.
#[derive(Debug)]
struct PendingSeal {
    seal: u64,
    /// The sealed segment's writer, for its file and the index entries it
    /// writes once the segment is synced.
    writer: FrameWriter,
    /// The active segment has its live name, which may not be on disk yet.
    renamed: bool,
}

/// How far past `segment_bytes` the active segment may grow while a seal is
/// pending: twice the most written during one of the recent seals, between
/// a quarter of a segment and a whole one.
#[derive(Debug, Default)]
struct Overshoot {
    recent: std::collections::VecDeque<u64>,
    /// The most in `recent`, kept so the ceiling costs no scan per append.
    most: u64,
}

impl Overshoot {
    const SAMPLES: usize = 32;

    fn bytes(&self, segment_bytes: u64) -> u64 {
        self.most
            .saturating_mul(2)
            .clamp(segment_bytes / 4, segment_bytes.max(1))
    }

    fn record(&mut self, written: u64) {
        if self.recent.len() == Self::SAMPLES {
            self.recent.pop_front();
        }
        self.recent.push_back(written);
        self.most = self.recent.iter().copied().max().unwrap_or(0);
    }
}

impl FrameLog {
    /// The shard's keyring this log seals under, if it has one.
    pub(crate) fn keys(&self) -> Option<&SegmentKeys> {
        self.config.keys.as_ref()
    }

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
        purged: Option<Index>,
        epochs: &[EpochStart],
    ) -> Result<Self> {
        let epochs = Epochs {
            known: epochs.to_vec(),
            gaps: Vec::new(),
        };
        let indexes = SealedFiles::new(LogConfig::default().max_open_sealed_segments);
        Self::open_epochs(dir, label, config, indexes, (start, false), purged, epochs)
    }

    /// [`Self::open`] with the epochs named by index, as the copy's
    /// `raft-epoch` file names them. Each takes its offsets from where the
    /// log finds its base ending (see [`gap_end_offset`]); one whose base
    /// the log no longer holds and does not end at is dropped, since no
    /// segment the log keeps or writes can start at it. The sealed segments'
    /// indexes go in `indexes`, which other logs may share.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_with_gaps(
        dir: &Path,
        label: &str,
        config: FrameLogConfig,
        indexes: Arc<SealedFiles>,
        start: LogStart,
        switched: bool,
        purged: Option<Index>,
        gaps: &[EpochGap],
    ) -> Result<Self> {
        let epochs = Epochs {
            known: Vec::new(),
            gaps: gaps.to_vec(),
        };
        Self::open_epochs(
            dir,
            label,
            config,
            indexes,
            (start, switched),
            purged,
            epochs,
        )
    }

    /// `start` is where an empty log starts, and whether its first entry
    /// comes after the offset-rule marker.
    fn open_epochs(
        dir: &Path,
        label: &str,
        config: FrameLogConfig,
        indexes: Arc<SealedFiles>,
        (start, switched): (LogStart, bool),
        purged: Option<Index>,
        mut epochs: Epochs,
    ) -> Result<Self> {
        for epoch in &epochs.known {
            epoch.check().map_err(StorageError::Unsupported)?;
        }
        for gap in &epochs.gaps {
            if gap.first <= gap.after {
                return Err(StorageError::Unsupported(
                    "an epoch must start past its base's end",
                ));
            }
        }
        // Before the provisional files are settled: one is judged against
        // the newest segment that holds frames, not one a crash left
        // without a header, as `restart_at` can.
        if let Some(&newest) = segment_firsts(dir)?.last()
            && unfinished(dir, newest)?
        {
            tracing::warn!(
                log = label,
                segment = %newest,
                "discarding a segment whose creation never finished"
            );
            remove_segment(dir, newest)?;
        }
        let provisional = settle_provisional(dir, label, &config)?;
        let mut firsts = segment_firsts(dir)?;
        // A purged id just before an epoch's first entry is the epoch's
        // start, not a purge: the base below it stays, as the start left it.
        let starts_epoch = |purged: Index| {
            let first = purged.saturating_next();
            epochs.known.iter().any(|epoch| epoch.first.index == first)
                || epochs.gaps.iter().any(|gap| gap.first == first)
        };
        if let Some(purged) = purged.filter(|&purged| !starts_epoch(purged)) {
            while firsts.len() > 1 && firsts[1] <= purged.saturating_next() {
                remove_segment(dir, firsts[0])?;
                firsts.remove(0);
            }
        }
        let Some((&last_first, older)) = firsts.split_last() else {
            let active = create_segment(dir, &config, start, switched)?;
            let mut log = Self::with(dir, label, config, indexes, Vec::new(), active, purged)?;
            epochs.resolve(start)?;
            log.epochs = epochs.known;
            log.provisional = provisional;
            return Ok(log);
        };
        let mut log = Self::recover(
            dir,
            label,
            config,
            indexes,
            (older, last_first),
            purged,
            &mut epochs,
        )?;
        // A base that ends where the log does: its epoch is still to open.
        epochs.resolve(LogStart {
            index: log.next_index(),
            offset: log.next_offset,
        })?;
        log.epochs = epochs.known;
        log.provisional = provisional;
        if purged.is_some_and(|purged| purged >= log.next_index())
            && purged
                .and_then(|purged| log.waiting_epoch(purged))
                .is_none()
        {
            log.restart_at(start, switched)?;
        }
        Ok(log)
    }

    fn recover(
        dir: &Path,
        label: &str,
        config: FrameLogConfig,
        indexes: Arc<SealedFiles>,
        (older, last_first): (&[Index], Index),
        purged: Option<Index>,
        epochs: &mut Epochs,
    ) -> Result<Self> {
        let mark = mark::load(dir);
        let mut sealed = Vec::with_capacity(older.len());
        let mut last: Option<FrameHeader> = None;
        let mut expected: Option<(Index, Offset)> = None;
        // The rule the last sealed segment's tail leaves for the next.
        let mut rule: Option<bool> = None;
        for &first in older {
            let (segment, tail) = open_sealed(dir, label, &config, &indexes, first)?;
            resolve_at(epochs, expected)?;
            follows(label, first, &segment.header, expected, &epochs.known)?;
            follows_rule(label, first, &segment.header, rule)?;
            expected = Some((segment.next_index, derived(&tail)?));
            rule = Some(switched_after(&tail));
            last = Some(tail);
            sealed.push(segment);
        }
        let scan = scan_segment(
            dir,
            label,
            &config,
            last_first,
            TailRepair {
                checksum_tail: config.repair_checksum_tail,
                unsynced_from: mark::unsynced_from(mark, last_first),
            },
        )?;
        resolve_at(epochs, expected)?;
        follows(label, last_first, &scan.header, expected, &epochs.known)?;
        follows_rule(label, last_first, &scan.header, rule)?;
        underived(label, last_first, &scan)?;
        if let Some(tail) = &scan.torn_tail {
            tracing::warn!(
                log = label,
                segment = %last_first,
                position = tail.position,
                discarded_bytes = tail.discarded_bytes,
                cause = %tail.cause,
                "cutting a torn tail off a Raft frame log"
            );
            crate::fs::note_torn_tail(&segment_path(dir, last_first));
        }
        last = scan.last_header.or(last);
        let active = reserving(
            FrameWriter::reopen(
                &segment_path(dir, last_first),
                &index_path(dir, last_first),
                scan,
            )?,
            &config,
        );
        let mut log = Self::with(dir, label, config, indexes, sealed, active, purged)?;
        log.last = last.map(last_entry);
        (log.next_offset, log.next_switched) = match last {
            Some(h) if h.index.next() == log.active.next_index() => {
                (derived(&h)?, switched_after(&h))
            }
            _ => (
                log.active.header().base_offset,
                log.active.header().switched,
            ),
        };
        log.offsets = OffsetRuns::starting_at(log.next_index(), log.next_offset);
        // What the open read was synced by its reopen.
        log.synced = log.last.map(|last| last.index);
        Ok(log)
    }

    fn with(
        dir: &Path,
        label: &str,
        config: FrameLogConfig,
        indexes: Arc<SealedFiles>,
        sealed: Vec<Sealed>,
        mut active: FrameWriter,
        purged: Option<Index>,
    ) -> Result<Self> {
        let next_offset = active.header().base_offset;
        let next_switched = active.header().switched;
        let offsets = OffsetRuns::starting_at(active.next_index(), next_offset);
        // The active segment is already synced on a clean reopen whose mark
        // matches; otherwise `open_for_active` syncs it before recording the mark.
        let mark = mark::MarkFile::open_for_active(dir, &mut active)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            label: label.to_owned(),
            config,
            sealed,
            indexes,
            repair: None,
            active,
            pending: None,
            spare: None,
            spare_building: false,
            provisional: 0,
            seals: 0,
            settled: 0,
            overshoot: Overshoot::default(),
            written: 0,
            #[cfg(test)]
            roll_creates: 0,
            purged,
            last: None,
            next_offset,
            next_switched,
            offsets,
            synced: None,
            poisoned: None,
            epochs: Vec::new(),
            mark,
        })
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
    pub fn open_epoch(&mut self, epoch: EpochStart, purged: Index) -> Result<()> {
        self.check_usable()?;
        epoch.check().map_err(StorageError::Unsupported)?;
        let next = LogStart {
            index: self.next_index(),
            offset: self.next_offset,
        };
        if epoch.after != next || epoch.first.index != purged.saturating_next() {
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
    pub fn hide_through(&mut self, purged: Index) {
        self.purged = Some(self.purged.map_or(purged, |held| held.max(purged)));
    }

    /// Where the oldest segment starts, whatever the purged id.
    pub fn oldest_index(&self) -> Index {
        self.sealed
            .first()
            .map_or(self.active.header().first_index, |s| s.header.first_index)
    }

    /// The base offset of the oldest segment's first entry: the offset
    /// form of [`Self::oldest_index`].
    pub fn oldest_offset(&self) -> Offset {
        self.sealed
            .first()
            .map_or(self.active.header().base_offset, |s| s.header.base_offset)
    }

    /// Why a reader passing over `run` got none of its offsets, when any of
    /// them lies in a re-form's jump between an epoch's base and its first
    /// entry. A run that holds offsets the re-form lost is reported as lost,
    /// the more serious of the two.
    pub fn reform_skip(&self, run: std::ops::Range<Offset>) -> Option<ReformSkip> {
        let overlaps = |from: Offset, to: Offset| from < to && run.start < to && from < run.end;
        let mut found = None;
        for epoch in &self.epochs {
            let (after, first) = (epoch.after.offset, epoch.first.offset);
            let lost_end = epoch.lost_end.map_or(after, |end| end.clamp(after, first));
            if overlaps(after, lost_end) {
                return Some(ReformSkip::Lost);
            }
            if overlaps(after, first) {
                found = Some(ReformSkip::Skipped);
            }
        }
        found
    }

    /// The last entry on disk, at or below the purged id too.
    pub fn last_held(&self) -> Option<LastEntry> {
        self.last
    }

    /// The epoch whose first entry the log waits for: one whose base ends
    /// where the log does and which starts just after `purged`.
    fn waiting_epoch(&self, purged: Index) -> Option<EpochStart> {
        let next = LogStart {
            index: self.next_index(),
            offset: self.next_offset,
        };
        self.epochs
            .iter()
            .copied()
            .find(|epoch| epoch.after == next && epoch.first.index == purged.saturating_next())
    }

    /// The index of the first entry the log holds or will hold.
    pub fn first_index(&self) -> Index {
        let oldest = self.oldest_index();
        match self.purged {
            Some(purged) => oldest.max(purged.saturating_next()),
            None => oldest,
        }
    }

    /// The index the next entry must have.
    pub fn next_index(&self) -> Index {
        self.active.next_index()
    }

    /// The base offset the next entry must carry.
    pub fn next_offset(&self) -> Offset {
        self.next_offset
    }

    /// Whether the next entry comes after the offset-rule marker.
    pub fn next_switched(&self) -> bool {
        self.next_switched
    }

    /// Whether the entry at `index` comes after the offset-rule marker: the
    /// rule it was appended under. For the next index, from the log's end.
    /// `None` for an index the log does not hold.
    pub(crate) fn switched_at(&self, index: Index) -> Result<Option<bool>> {
        if index == self.next_index() {
            return Ok(Some(self.next_switched));
        }
        let Some(frame) = self
            .read_held(index, index.saturating_next())?
            .into_iter()
            .find(|frame| frame.index == index)
        else {
            return Ok(None);
        };
        if frame.kind != FrameKind::OffsetRule {
            return Ok(Some(frame.switched));
        }
        // A marker stamps itself switched, so the rule it came under is the
        // one the frame below it, or its segment, leaves.
        if let Some(segment) = self
            .segments_from(0)
            .find(|segment| segment.header.first_index == index)
        {
            return Ok(Some(segment.header.switched));
        }
        Ok(self
            .read_held(index.prev().expect("an index above the oldest"), index)?
            .first()
            .map(|below| below.switched))
    }

    /// The base offset of the entry at `index`, or the next offset when
    /// `index` is the next index. `None` for an index the log does not
    /// hold. Read from disk below what memory keeps.
    pub fn offset_at(&self, index: Index) -> Result<Option<Offset>> {
        if let Some(offset) = self.offsets.offset_at(index) {
            return Ok(Some(offset));
        }
        if index < self.oldest_index() || index > self.next_index() {
            return Ok(None);
        }
        let mut found = None;
        self.each_base(index, index.next(), |at, base, _| {
            if at == index {
                found = Some(base);
            }
        })?;
        Ok(found)
    }

    /// The base offsets memory keeps, for a reader that does not take the
    /// log's lock.
    pub(crate) fn offset_runs(&self) -> &OffsetRuns {
        &self.offsets
    }

    /// Keep the base offsets from `index` up in memory, reading the entries
    /// below what it keeps now.
    pub(crate) fn know_offsets_from(&mut self, index: Index) -> Result<()> {
        let from = index.max(self.oldest_index());
        let known = self.offsets.known_from();
        if from >= known {
            return Ok(());
        }
        // Headers only, folded into runs as they are read: with no commit
        // to start from this walks every retained segment.
        let mut below = None;
        self.each_base(from, known, |index, base, _| {
            OffsetRuns::collect(&mut below, index, base);
        })?;
        self.offsets.extend_down_with(below);
        Ok(())
    }

    /// The last entry the log holds above its purged id, if any.
    pub fn last(&self) -> Option<LastEntry> {
        self.last
            .filter(|last| self.purged.is_none_or(|purged| last.index > purged))
    }

    /// The last index a sync covered. An append's callback may fire once
    /// this reaches the append's last entry.
    pub fn synced(&self) -> Option<Index> {
        self.synced
    }

    pub fn purged(&self) -> Option<Index> {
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
    ///
    /// A roll syncs nothing. Its seal is finished inline by the next roll or
    /// [`Self::sync`]. A caller with a flush of its own uses
    /// [`Self::append_until_sealed`].
    pub fn append<F: WriteFrame>(&mut self, frames: &[F]) -> Result<()> {
        self.write_frames(frames, Roll::Inline).map(|_| ())
    }

    /// As [`Self::append`], but a roll syncs nothing: the segment it retires
    /// is sealed by the caller's flush ([`Self::sync_point`],
    /// [`Self::rename_sealed`], [`Self::finish_seal`]). While that seal is
    /// pending the active segment may grow past `segment_bytes` up to a
    /// ceiling. Frames that would pass it are not written, and the caller
    /// appends them once the seal settles.
    pub fn append_until_sealed<F: WriteFrame>(&mut self, frames: &[F]) -> Result<Wrote> {
        self.write_frames(frames, Roll::UntilCeiling)
    }

    /// As [`Self::append_until_sealed`], but while a seal is pending every
    /// frame goes into the active segment, past the ceiling if need be. A
    /// Raft core awaits the append, so it does not wait for the seal.
    pub fn append_past_ceiling<F: WriteFrame>(&mut self, frames: &[F]) -> Result<Wrote> {
        self.write_frames(frames, Roll::PastCeiling)
    }

    fn write_frames<F: WriteFrame>(&mut self, frames: &[F], roll: Roll) -> Result<Wrote> {
        self.check_usable()?;
        let jump = frames.first().and_then(|first| {
            let at = LogStart {
                index: first.index(),
                offset: first.base_offset(),
            };
            let epoch = self.waiting_epoch(self.purged?)?;
            (first.index() != self.next_index() && epoch.first == at).then_some(at)
        });
        let (mut index, mut offset) = match jump {
            Some(first) => (first.index, first.offset),
            None => (self.next_index(), self.next_offset),
        };
        // An epoch's first entry follows its base, so the rule carries over
        // the gap.
        let mut switched = self.next_switched;
        // The base below an epoch's purged id is no entry before it.
        let mut generation = match jump {
            Some(_) => None,
            None => self.last.map(|last| last.generation),
        };
        for frame in frames {
            if frame.index() != index {
                return Err(refused(format!(
                    "{}: entry {} does not follow the log, whose next index is {index}",
                    self.label,
                    frame.index()
                )));
            }
            if frame.base_offset() != offset {
                return Err(refused(format!(
                    "{}: entry {index} is stamped at offset {}, but the log derives {offset}",
                    self.label,
                    frame.base_offset()
                )));
            }
            switched = stamp(switched, frame.kind());
            if frame.switched() != switched {
                return Err(refused(format!(
                    "{}: entry {index} is stamped switched {}, but the log derives {switched}",
                    self.label,
                    frame.switched()
                )));
            }
            if generation.is_some_and(|last| frame.generation() < last) {
                return Err(refused(format!(
                    "{}: entry {index} has generation {}, below the entry before it",
                    self.label,
                    frame.generation()
                )));
            }
            frame.check().map_err(StorageError::Unsupported)?;
            if self.config.keys.is_some() && !fits_sealed(frame.encoded_len()) {
                return Err(StorageError::Unsupported(
                    "frame exceeds the maximum supported size once sealed",
                ));
            }
            index = index.next();
            offset =
                offset_after(frame.base_offset(), frame.count(), switched).ok_or_else(|| {
                    StorageError::Unsupported("frame offsets run past the largest offset")
                })?;
            generation = Some(frame.generation());
        }
        // Only once every frame checked out, so a refused append leaves the
        // log as it was.
        if let Some(first) = jump {
            self.start_epoch(first)?;
        } else if self.active_closed()
            && let Some(first) = frames.first()
        {
            self.leave_closed(LogStart {
                index: first.index(),
                offset: first.base_offset(),
            })?;
        }
        // A new segment starts between frames once the active one is full,
        // so a large append spans segments as a run of small ones would.
        let (mut from, mut size) = (0, self.active.size_bytes());
        // The rule entering each frame, which a segment it starts records.
        // Not the frame's own stamp: the marker stamps itself switched.
        let mut rule = self.next_switched;
        for (at, frame) in frames.iter().enumerate() {
            let entering = std::mem::replace(&mut rule, frame.switched());
            let holds_any =
                at > from || self.active.next_index() > self.active.header().first_index;
            if size >= self.config.segment_bytes && holds_any {
                if let Some(seal) = self.sealing() {
                    if roll == Roll::Inline {
                        self.write(&frames[from..at])?;
                        self.seal_now()?;
                    } else if roll == Roll::PastCeiling || size < self.ceiling() {
                        size += frame.encoded_len();
                        continue;
                    } else {
                        self.write(&frames[from..at])?;
                        metrics::counter!(crate::metrics_names::RAFT_LOG_SEAL_CEILING_TOTAL)
                            .increment(1);
                        tracing::debug!(
                            log = self.label,
                            seal,
                            "an append reached the ceiling of a segment whose predecessor is not yet sealed"
                        );
                        return Ok(Wrote::Until { frames: at, seal });
                    }
                } else {
                    self.write(&frames[from..at])?;
                }
                self.roll(
                    LogStart {
                        index: frame.index(),
                        offset: frame.base_offset(),
                    },
                    entering,
                )?;
                (from, size) = (at, self.active.size_bytes());
            }
            size += frame.encoded_len();
        }
        self.write(&frames[from..])?;
        Ok(Wrote::All)
    }

    /// Whether `frames` go into the active segment as they are, with no
    /// roll: then appending them is one write.
    pub(crate) fn fits_active<F: WriteFrame>(&self, frames: &[F]) -> bool {
        let bytes: u64 = frames.iter().map(F::encoded_len).sum();
        !self.active_closed()
            && self.active.size_bytes().saturating_add(bytes) <= self.config.segment_bytes
    }

    /// Whether the active segment takes no more frames: a sealed one that
    /// was reopened, cut or failed a write, or a plaintext one in a log that
    /// now has a keyring, so that nothing new is written in the clear.
    fn active_closed(&self) -> bool {
        !self.active.takes_appends()
            || (self.config.keys.is_some() && self.active.header().seal.is_none())
    }

    /// How far past a segment the active one may grow while a seal is
    /// pending.
    pub(crate) fn overshoot_bytes(&self) -> u64 {
        self.overshoot.bytes(self.config.segment_bytes)
    }

    /// Frame bytes written since the last call.
    pub(crate) fn take_written(&mut self) -> u64 {
        std::mem::take(&mut self.written)
    }

    /// The most the active segment holds while a seal is pending.
    fn ceiling(&self) -> u64 {
        let segment = self.config.segment_bytes;
        segment.saturating_add(self.overshoot.bytes(segment))
    }

    fn write<F: WriteFrame>(&mut self, frames: &[F]) -> Result<()> {
        let Some(last) = frames.last() else {
            return Ok(());
        };
        // `write_frames` checked every frame before writing any.
        let before = self.active.size_bytes();
        self.active.append_checked(frames)?;
        self.written += self.active.size_bytes() - before;
        for frame in frames {
            let next = offset_after(frame.base_offset(), frame.count(), frame.switched())
                .ok_or_else(|| {
                    StorageError::Unsupported("frame offsets run past the largest offset")
                })?;
            self.offsets.wrote(frame.index(), frame.base_offset(), next);
        }
        self.last = Some(LastEntry {
            index: last.index(),
            generation: last.generation(),
        });
        self.next_offset = offset_after(last.base_offset(), last.count(), last.switched())
            .ok_or_else(|| {
                StorageError::Unsupported("frame offsets run past the largest offset")
            })?;
        self.next_switched = last.switched();
        Ok(())
    }

    /// Begin a segment at an epoch's first entry. The active segment is
    /// sealed, or replaced when it holds no frame, since a sealed segment
    /// always holds one. The empty one is removed before the new one is
    /// created: a crash between leaves the log ending where it did, with
    /// the epoch still waiting, and the next open picks it up from there.
    ///
    /// A pending seal is finished first, and this roll syncs inline:
    /// re-forms are rare.
    fn start_epoch(&mut self, first: LogStart) -> Result<()> {
        self.seal_now()?;
        if self.active.next_index() > self.active.header().first_index {
            self.active.sync()?;
            let next = create_segment(&self.dir, &self.config, first, self.next_switched)
                .inspect_err(|err| {
                    self.poisoned = Some(format!(
                        "creating the segment at index {} failed ({err})",
                        first.index
                    ));
                })?;
            let old = std::mem::replace(&mut self.active, next);
            let sealed = Sealed::of(&self.indexes, &old);
            sealed.seed(old.into_index());
            self.sealed.push(sealed);
            self.next_offset = first.offset;
            self.offsets.jump(first.index, first.offset);
            return Ok(());
        }
        self.poisoned = Some(format!(
            "starting the epoch at index {} failed",
            first.index
        ));
        let step = || crate::disk_log::crash_point::reached(&self.dir).map_err(StorageError::Io);
        remove_segment(&self.dir, self.active.header().first_index)?;
        step()?;
        self.active = create_segment(&self.dir, &self.config, first, self.next_switched)?;
        step()?;
        self.next_offset = first.offset;
        self.offsets.jump(first.index, first.offset);
        self.poisoned = None;
        Ok(())
    }

    /// Begin a segment at `first`, the next entry, in place of an active
    /// segment that takes no more frames ([`Self::active_closed`]). Each
    /// frame of a sealed segment is sealed at its position, and bytes past
    /// its end may already be on the device, so one reopened, cut or whose
    /// write failed is never written again. One that holds frames is sealed
    /// as at a roll; one that holds none is replaced, as at an epoch's
    /// start.
    ///
    /// The pending seal is finished first and this roll syncs inline: it
    /// follows an open, a cut or a failed write.
    fn leave_closed(&mut self, first: LogStart) -> Result<()> {
        self.seal_now()?;
        if self.active.next_index() > self.active.header().first_index {
            return self.roll(first, self.next_switched);
        }
        debug_assert_eq!(first.index, self.active.header().first_index);
        self.poisoned = Some(format!(
            "replacing the empty sealed segment at index {} failed",
            first.index
        ));
        let step = || crate::disk_log::crash_point::reached(&self.dir).map_err(StorageError::Io);
        remove_segment(&self.dir, self.active.header().first_index)?;
        step()?;
        self.active = create_segment(&self.dir, &self.config, first, self.next_switched)?;
        step()?;
        self.poisoned = None;
        Ok(())
    }

    /// Make every appended entry durable, finishing a pending seal.
    pub fn sync(&mut self) -> Result<()> {
        self.check_usable()?;
        self.seal_now()?;
        self.active.sync()?;
        self.mark
            .note(active_mark(&self.active), self.mark.rewinds(), &self.label);
        self.synced = self.last.map(|last| last.index);
        Ok(())
    }

    /// Whether the log takes appends: nothing poisoned it or its active
    /// segment. A write the disk refused leaves both usable.
    pub fn writable(&self) -> bool {
        self.check_usable().is_ok() && self.active.is_usable()
    }

    /// What a sync run without the log must cover: the active segment's file
    /// and its written length, the last entry written, and a pending seal.
    /// Other sealed segments were synced when their seal finished.
    pub fn sync_point(&self) -> Result<SyncPoint> {
        self.check_usable()?;
        let (file, size) = self.active.sync_point()?;
        let seal = match &self.pending {
            Some(pending) => Some((pending.seal, pending.writer.sync_point()?.0)),
            None => None,
        };
        Ok(SyncPoint {
            file,
            segment: self.active.header().first_index,
            size,
            last: self.last.map(|last| last.index),
            rewinds: self.mark.rewinds(),
            seal,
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
        // A segment rolled away since the point was taken was synced whole,
        // so the mark may still name it.
        let synced = DurableMark {
            segment: point.segment.get(),
            synced_bytes: point.size,
        };
        self.mark.note(synced, point.rewinds, &self.label);
        self.synced = self.synced.max(point.last);
    }

    /// Seal the active segment and start the next, syncing nothing. The
    /// next one takes the spare, or a file made here, and keeps a
    /// provisional name until the seal finishes: a live name on disk means
    /// every segment before it is whole.
    fn roll(&mut self, start: LogStart, switched: bool) -> Result<()> {
        debug_assert!(self.pending.is_none(), "a roll while a seal is pending");
        let number = self.provisional;
        let blank = match self.spare.take() {
            Some(blank) => Ok(blank),
            None => {
                self.provisional += 1;
                metrics::counter!(crate::metrics_names::RAFT_LOG_ROLL_FALLBACK_TOTAL).increment(1);
                #[cfg(test)]
                {
                    self.roll_creates += 1;
                }
                BlankSegment::create(
                    &self.dir.join(provisional_file_name(number)),
                    self.reserve(),
                    false,
                )
            }
        };
        // A failed create or header write may leave a file behind, which a
        // second try would trip over, so it stops the log.
        let next = blank
            .and_then(|blank| {
                let (header, key, _held) = self.config.new_header(start, switched)?;
                let index = blank.path().with_extension(&INDEX_SUFFIX[1..]);
                FrameWriter::activate(blank, &index, header, key, self.config.index_spacing_bytes)
                    .map(|writer| reserving(writer, &self.config))
            })
            .inspect_err(|err| {
                self.poisoned = Some(format!(
                    "creating the segment at index {} failed ({err})",
                    start.index
                ));
            })?;
        let old = std::mem::replace(&mut self.active, next);
        self.sealed.push(Sealed::of(&self.indexes, &old));
        self.seals += 1;
        self.pending = Some(PendingSeal {
            seal: self.seals,
            writer: old,
            renamed: false,
        });
        self.next_offset = start.offset;
        self.offsets.jump(start.index, start.offset);
        Ok(())
    }

    /// The seal pending, if any.
    pub fn sealing(&self) -> Option<u64> {
        self.pending.as_ref().map(|pending| pending.seal)
    }

    /// Every seal up to this one has finished or was given up by a cut.
    pub fn settled(&self) -> u64 {
        self.settled
    }

    /// How many rolls had no spare and created their segment file.
    #[cfg(test)]
    pub(crate) fn roll_creates(&self) -> u64 {
        self.roll_creates
    }

    /// How many seals were begun.
    #[cfg(test)]
    pub(crate) fn seals(&self) -> u64 {
        self.seals
    }

    /// The first index of the active segment.
    /// The active segment's reservation steps that came due, to apply off
    /// the append path.
    pub(crate) fn take_extensions(&mut self) -> Vec<crate::segment::reservation::Extension> {
        self.active.take_extensions()
    }

    #[cfg(test)]
    pub(crate) fn active(&self) -> &FrameWriter {
        &self.active
    }

    pub(crate) fn active_first(&self) -> Index {
        self.active.header().first_index
    }

    pub(crate) fn active_size_bytes(&self) -> u64 {
        self.active.size_bytes()
    }

    #[cfg(test)]
    pub(crate) fn spare_path(&self) -> Option<&Path> {
        self.spare.as_ref().map(BlankSegment::path)
    }

    /// Give the active segment its live name, once a flush has synced the
    /// segment `seal` retired and the active one up to a point taken while
    /// the seal was pending. False when that seal is no longer pending. An
    /// active segment already renamed is left as it is: the caller still
    /// syncs the directory before it calls [`Self::finish_seal`].
    pub fn rename_sealed(&mut self, seal: u64) -> Result<bool> {
        self.check_usable()?;
        match &self.pending {
            Some(pending) if pending.seal == seal => {}
            _ => return Ok(false),
        }
        self.rename_active()?;
        Ok(true)
    }

    fn rename_active(&mut self) -> Result<()> {
        let Some(pending) = self.pending.as_mut() else {
            return Ok(());
        };
        if pending.renamed {
            return Ok(());
        }
        let first = self.active.header().first_index;
        let from = self.active.path().to_path_buf();
        let to = segment_path(&self.dir, first);
        if let Err(err) = rename(&from, &to) {
            self.poisoned = Some(format!(
                "naming the segment at index {first} failed ({err})"
            ));
            return Err(err.into());
        }
        match rename(
            from.with_extension(&INDEX_SUFFIX[1..]),
            index_path(&self.dir, first),
        ) {
            // An index is derived: a missing one is rebuilt at open.
            Err(err) if err.kind() != io::ErrorKind::NotFound => {
                tracing::warn!(log = self.label, segment = %first, %err, "could not rename a frame index");
            }
            _ => {}
        }
        self.active.renamed(to);
        pending.renamed = true;
        Ok(())
    }

    /// The seal `seal` is done: the directory was synced after its rename.
    /// The caller makes sure nothing was cut since its point was taken.
    pub fn finish_seal(&mut self, seal: u64) {
        if self.sealing() != Some(seal) {
            return;
        }
        let mut pending = self.pending.take().expect("a pending seal");
        let size = pending.writer.size_bytes();
        // Writes the sealed segment's last index entries, now that its
        // frames are on disk.
        pending.writer.synced_to(size);
        // The writer's index served reads until now.
        if let Some(sealed) = self.sealed.last() {
            sealed.seed(pending.writer.into_index());
        }
        self.overshoot
            .record(self.active.size_bytes() - self.active.header().encoded_len());
        self.settled = seal;
    }

    /// Finish a pending seal here: sync the sealed segment and then the
    /// active one, rename the active one, and sync the directory.
    fn seal_now(&mut self) -> Result<()> {
        let Some(pending) = self.pending.as_mut() else {
            return Ok(());
        };
        if !pending.renamed {
            if let Err(err) = pending.writer.sync().and_then(|()| self.active.sync()) {
                self.poisoned = Some(format!("sealing a segment failed ({err})"));
                return Err(err);
            }
            self.rename_active()?;
        }
        if let Err(err) = sync_dir(&self.dir) {
            self.poisoned = Some(format!("sealing a segment failed ({err})"));
            return Err(err.into());
        }
        let seal = self.sealing().expect("a pending seal");
        self.finish_seal(seal);
        Ok(())
    }

    /// Drop a pending seal whose active segment a cut removed.
    fn give_up_seal(&mut self) {
        if let Some(pending) = self.pending.take() {
            self.settled = pending.seal;
        }
    }

    /// A path for a spare segment, unless the log has one or one is being
    /// built. The caller builds it with [`BlankSegment::create`] without the
    /// log and hands it to [`Self::install_spare`].
    pub fn spare_wanted(&mut self) -> Option<(PathBuf, u64)> {
        if self.spare.is_some() || self.spare_building || self.check_usable().is_err() {
            return None;
        }
        self.spare_building = true;
        let number = self.provisional;
        self.provisional += 1;
        Some((self.dir.join(provisional_file_name(number)), self.reserve()))
    }

    /// Keep a built spare. One the log cannot use comes back for the caller
    /// to remove.
    pub fn install_spare(&mut self, built: Option<BlankSegment>) -> Option<BlankSegment> {
        self.spare_building = false;
        let built = built?;
        if self.spare.is_some() || self.check_usable().is_err() {
            return Some(built);
        }
        self.spare = Some(built);
        None
    }

    /// Take the spare, to remove it when the log closes.
    pub fn take_spare(&mut self) -> Option<BlankSegment> {
        self.spare.take()
    }

    /// What a new segment reserves before it holds a frame.
    fn reserve(&self) -> u64 {
        initial_reserve(&self.config)
    }

    /// Remove every entry after `last_kept`, or every entry when it is
    /// `None`. Refused below the log's first index; naming the purged id
    /// removes every entry.
    ///
    /// Segments wholly past the cut go first, newest first, each removal
    /// synced, so a crash leaves a prefix and never a hole. Then the
    /// segment holding the cut is cut back to a frame boundary and synced
    /// before this returns, so nothing removed comes back after a crash.
    ///
    /// A cut at or past the first entry of a segment whose seal is pending
    /// finishes the seal first, so every entry kept is durable. A cut below
    /// it removes that segment, provisional or not, and syncs the directory,
    /// so the removal sticks before the log can be filled again.
    pub fn truncate_after(&mut self, last_kept: Option<Index>) -> Result<()> {
        self.check_usable()?;
        let first = self.first_index();
        let from = match last_kept {
            Some(index) => index.saturating_next(),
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
        if self.pending.is_some() && from >= self.active.header().first_index {
            self.seal_now()?;
        }
        // From here a failure can leave memory and disk apart.
        self.poisoned = Some(format!("a truncation after {last_kept:?} failed"));
        let mut segments = self.firsts();
        if segments.len() > 1 && segments.last().is_some_and(|&first| first >= from) {
            segments.pop();
            remove_files(&self.dir, self.active.path())?;
            self.give_up_seal();
        }
        while segments.len() > 1 && segments.last().is_some_and(|&first| first >= from) {
            let first = segments.pop().expect("more than one segment");
            remove_segment(&self.dir, first)?;
        }
        let target = *segments.last().expect("one segment is never removed");
        let (target_index, target_end, target_next) = match self.sealed.get(segments.len() - 1) {
            Some(sealed) => (
                sealed.lookup(&self.dir, Seek::Index(from), || ()),
                sealed.end,
                sealed.next_index,
            ),
            None => (
                IndexRef::Writer(self.active.index()),
                self.active.size_bytes(),
                self.active.next_index(),
            ),
        };
        // Below an epoch's first entry the segment before it ends short of
        // `from`, and keeps all it holds.
        let kept_next = from.min(target_next);
        let path = segment_path(&self.dir, target);
        let reader = self.config.reader(&path, target, &self.label)?;
        let cut = reader
            .position_of(&target_index, from, target_end)?
            .unwrap_or(target_end);
        drop(reader);
        let file = OpenOptions::new().write(true).open(&path)?;
        file.set_len(cut)?;
        sync_data(&file)?;
        drop(file);
        let scan = scan_segment(
            &self.dir,
            &self.label,
            &self.config,
            target,
            TailRepair::default(),
        )?;
        if scan.torn_tail.is_some() || scan.next_index != kept_next {
            return Err(corrupt(
                &self.label,
                target,
                scan.valid_bytes,
                CorruptionKind::IndexOutOfOrder {
                    expected: kept_next.get(),
                    found: scan.next_index.get(),
                },
            ));
        }
        let header = scan.last_header;
        let (base, base_switched) = (scan.header.base_offset, scan.header.switched);
        self.active = reserving(
            FrameWriter::reopen(&path, &index_path(&self.dir, target), scan)?,
            &self.config,
        );
        // Before anything is appended past the cut: a mark left past it
        // would read a lost page there as rot after a power cut.
        self.mark.rewind(active_mark(&self.active))?;
        self.sealed.truncate(segments.len() - 1);
        self.last = header.map(last_entry).or_else(|| self.sealed_last_header());
        (self.next_offset, self.next_switched) = match header {
            Some(h) => (derived(&h)?, switched_after(&h)),
            None => (base, base_switched),
        };
        self.offsets.cut_to(self.next_index(), self.next_offset);
        // Sealed segments were synced whole and the cut one by its reopen.
        self.synced = self.last.map(|last| last.index);
        self.poisoned = None;
        Ok(())
    }

    /// The last entry of the newest sealed segment, after the active one
    /// was cut to nothing.
    fn sealed_last_header(&self) -> Option<LastEntry> {
        let sealed = self.sealed.last()?;
        let reader = self
            .config
            .reader(
                &segment_path(&self.dir, sealed.header.first_index),
                sealed.header.first_index,
                &self.label,
            )
            .ok()?;
        let index = sealed.next_index.prev()?;
        let frame = reader
            .frame_at_index(
                &sealed.lookup(&self.dir, Seek::Index(index), || ()),
                index,
                sealed.end,
            )
            .ok()??;
        Some(LastEntry {
            index: frame.index,
            generation: frame.generation,
        })
    }

    /// Where the oldest segment would start after [`Self::purge_through`]
    /// `index`, which removes nothing yet: its first index and base offset.
    pub fn oldest_after_purge(&self, index: Index) -> LogStart {
        let firsts: Vec<LogStart> = self
            .sealed
            .iter()
            .map(|s| &s.header)
            .chain([self.active.header()])
            .map(|header| LogStart {
                index: header.first_index,
                offset: header.base_offset,
            })
            .collect();
        firsts
            .windows(2)
            .find(|pair| pair[1].index > index.saturating_next())
            .map_or(firsts[firsts.len() - 1], |pair| pair[0])
    }

    /// Every sealed segment, oldest first, as the index after its last
    /// entry and its size in bytes, and the active segment's size: what a
    /// retention pass weighs.
    pub(crate) fn sealed_sizes(&self) -> (Vec<(Index, u64)>, u64) {
        let sealed = self
            .sealed
            .iter()
            .map(|sealed| (sealed.next_index, sealed.end))
            .collect();
        (sealed, self.active.size_bytes())
    }

    /// Whether the active segment holds at least one entry.
    pub(crate) fn active_holds_any(&self) -> bool {
        self.active.next_index() > self.active.header().first_index
    }

    pub(crate) fn segment_bytes(&self) -> u64 {
        self.config.segment_bytes
    }

    pub(crate) fn set_segment_bytes(&mut self, bytes: u64) {
        self.config.segment_bytes = bytes;
    }

    /// Bounds of the active segment when it holds at least one entry, or
    /// `None` when it is empty.
    pub(crate) fn active_info(&self) -> Option<ActiveSegmentInfo> {
        let header = self.active.header();
        let next_index = self.active.next_index();
        (next_index > header.first_index).then_some(ActiveSegmentInfo {
            first_index: header.first_index,
            next_index,
            base_offset: header.base_offset,
            next_offset: self.next_offset,
            switched: header.switched,
        })
    }

    /// Seal the active segment when it is still at `expected_next`, holds at
    /// least one entry, and no other seal is pending. Returns the new
    /// pending seal number, or `None` when nothing rolled.
    pub(crate) fn roll_active_if_at(&mut self, expected_next: Index) -> Result<Option<u64>> {
        self.check_usable()?;
        if self.pending.is_some() {
            return Ok(None);
        }
        if self.active.next_index() != expected_next
            || self.active.next_index() <= self.active.header().first_index
        {
            return Ok(None);
        }
        let start = LogStart {
            index: self.next_index(),
            offset: self.next_offset,
        };
        let switched = self.next_switched;
        self.roll(start, switched)?;
        Ok(self.sealing())
    }

    /// Drop every entry up to and including `index`.
    ///
    /// The caller stores `index` as its purged id before calling: from then
    /// on no read returns an entry at or below it, whatever is left on
    /// disk. Sealed segments go whole, oldest first, each removal synced
    /// before the next, so frames at or below `index` can stay in a segment
    /// that also holds later ones. The active segment is never removed, nor
    /// a sealed one whose seal is pending: its flush holds its file.
    pub fn purge_through(&mut self, index: Index) -> Result<()> {
        let keys_before = self.segment_key_ids();
        let plaintext_before = self.plaintext_segments();
        let dropped = self.drop_through(index)?;
        remove_segments(&self.dir, &dropped)?;
        // The last segment under a key went, or a plaintext segment aged out:
        // scan off this log's lock to drop unused keys and refresh the gauge.
        if (!keys_before.is_subset(&self.segment_key_ids())
            || self.plaintext_segments() < plaintext_before)
            && let Some(keys) = &self.config.keys
        {
            keys.prune_in_background();
        }
        Ok(())
    }

    /// The data keys this log's segments are sealed under.
    pub(crate) fn segment_key_ids(
        &self,
    ) -> std::collections::BTreeSet<crate::encryption::DataKeyId> {
        self.sealed
            .iter()
            .map(|sealed| &sealed.header)
            .chain(std::iter::once(self.active.header()))
            .filter_map(|header| header.seal.as_ref().map(|seal| seal.key_id))
            .collect()
    }

    /// Install `keys` on a log opened in the clear so subsequent segments are
    /// sealed. `active_closed()` immediately treats the plaintext active
    /// segment as closed, so the next append rolls to a sealed segment.
    pub(crate) fn set_keys(&mut self, keys: crate::encryption::SegmentKeys) {
        if self.config.keys.is_none() {
            self.config.keys = Some(keys);
        }
    }

    /// Finish a pending seal under the caller's cut locks.
    pub(crate) fn finish_pending_seal(&mut self) -> Result<()> {
        self.seal_now()
    }

    /// Count of segments (sealed and active) written without a seal.
    pub(crate) fn plaintext_segments(&self) -> usize {
        self.sealed
            .iter()
            .map(|sealed| &sealed.header)
            .chain(std::iter::once(self.active.header()))
            .filter(|header| header.seal.is_none())
            .count()
    }

    /// [`Self::purge_through`], leaving the files on disk: the first index
    /// of each sealed segment it took off the list, oldest first, for the
    /// caller to pass to [`remove_segments`] once it lets the log go. Until
    /// then they hold only entries at or below the purged id, so an open
    /// after a crash hides them and the next purge removes them.
    pub(crate) fn drop_through(&mut self, index: Index) -> Result<Vec<Index>> {
        self.check_usable()?;
        self.purged = Some(self.purged.map_or(index, |purged| purged.max(index)));
        let mut dropped = Vec::new();
        while let Some(oldest) = self.sealed.first() {
            if self.pending.is_some() && self.sealed.len() == 1 {
                break;
            }
            let next_first = self
                .sealed
                .get(1)
                .map_or(self.active.header().first_index, |s| s.header.first_index);
            if next_first > index.saturating_next() {
                break;
            }
            dropped.push(oldest.header.first_index);
            self.sealed.remove(0);
        }
        self.offsets.forget_below(self.oldest_index());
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
    pub fn restart_at(&mut self, start: LogStart, switched: bool) -> Result<()> {
        self.check_usable()?;
        if self
            .purged
            .is_none_or(|purged| purged.saturating_next() != start.index)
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
        // The rule never goes back: once the marker is below, it stays
        // below. A log that ends where the restart starts already says it.
        if (self.next_switched && !switched)
            || (start.index == next_index && switched != self.next_switched)
        {
            return Err(refused(format!(
                "{}: a restart at index {} switched {switched} does not follow the log, whose next entry is switched {}",
                self.label, start.index, self.next_switched
            )));
        }
        if start.index == next_index {
            return Ok(());
        }
        self.poisoned = Some(format!("a restart at index {} failed", start.index));
        let next = create_segment(&self.dir, &self.config, start, switched)?;
        let old = std::mem::replace(&mut self.active, next);
        let firsts: Vec<Index> = self.sealed.iter().map(|s| s.header.first_index).collect();
        // The old active segment may still have a provisional name.
        remove_files(&self.dir, old.path())?;
        drop(old);
        self.give_up_seal();
        for first in firsts {
            remove_segment(&self.dir, first)?;
        }
        self.sealed.clear();
        self.last = None;
        self.next_offset = start.offset;
        self.next_switched = switched;
        self.offsets = OffsetRuns::starting_at(start.index, start.offset);
        self.synced = None;
        self.poisoned = None;
        Ok(())
    }

    /// The entries with indexes in `from..until`. Refused below the first
    /// index; empty at or past the log's end.
    pub fn read_range(&self, from: Index, until: Index) -> Result<Vec<Frame>> {
        self.read_from(self.first_index(), from, until)
    }

    /// As [`Self::read_range`], below the purged id too: a re-formed copy
    /// serves the base it keeps below its purged id.
    pub fn read_held(&self, from: Index, until: Index) -> Result<Vec<Frame>> {
        self.read_from(self.oldest_index(), from, until)
    }

    /// The first index at or after `index` that some segment holds, below
    /// the purged id too. Only a re-form's gap lies between two segments'
    /// indexes, so this is how a read steps over one.
    pub(crate) fn next_held_index(&self, index: Index) -> Option<Index> {
        self.segments_from(0)
            .filter(|s| s.next_index > s.header.first_index && s.next_index > index)
            .map(|s| s.header.first_index.max(index))
            .min()
    }

    /// The offset after the entry at `index`, from its own frame header,
    /// below the purged id too. `None` for an entry no segment holds. The
    /// index after a re-form's base is a gap, so only the entry itself can
    /// say where the base ends.
    pub(crate) fn end_offset_of(&self, index: Index) -> Result<Option<Offset>> {
        if index < self.oldest_index() {
            return Ok(None);
        }
        let mut found = None;
        self.each_base(index, index.saturating_next(), |at, _, end| {
            if at == index {
                found = Some(end);
            }
        })?;
        found
            .map(|end| {
                end.ok_or_else(|| {
                    refused(format!(
                        "{}: entry {index} ends past the largest offset",
                        self.label
                    ))
                })
            })
            .transpose()
    }

    /// The index of the first entry not wholly below `offset`, below the
    /// purged id too: a re-formed copy's base is held below it. `None` when
    /// every entry is below `offset`. Headers only.
    pub(crate) fn held_index_at_offset(&self, offset: Offset) -> Result<Option<Index>> {
        self.check_usable()?;
        // The newest segment starting below `offset`: an earlier one ends
        // at or below it.
        let from = self.newest_segment(|header| header.base_offset < offset);
        for segment in self.segments_from(from) {
            if segment.next_index <= segment.header.first_index {
                continue;
            }
            // Where the reader starts: see `FrameReader::index_at_offset`.
            let index = segment.lookup(Seek::Offset(offset.saturating_sub(1)));
            let reader = segment.open(&self.config, &self.label)?;
            if let Some(index) = reader.index_at_offset(&index, offset, segment.end)? {
                return Ok(Some(index));
            }
        }
        Ok(None)
    }

    /// The index of the last held entry (including below the purged id) whose
    /// end offset is at or below `offset`. Zero-offset entries sitting at
    /// `offset` after the offset-rule marker are included. `None` when the log
    /// holds no entry ending at or below `offset`. Headers only.
    pub(crate) fn held_last_index_ending_by(&self, offset: Offset) -> Result<Option<Index>> {
        self.check_usable()?;
        // A segment starting at `offset` can begin with zero-offset entries
        // ending at `offset`.
        let from = self.newest_segment(|header| header.base_offset <= offset);
        for segment in self.segments_from(from) {
            if segment.next_index <= segment.header.first_index {
                continue;
            }
            let index = segment.lookup(Seek::Offset(offset.saturating_sub(1)));
            let reader = segment.open(&self.config, &self.label)?;
            if let Some(first_past) = reader.first_index_ending_past(&index, offset, segment.end)? {
                return Ok(first_past.prev());
            }
        }
        Ok(self.last_held().map(|last| last.index))
    }

    /// Whether purging through `through` drops at least one sealed segment or
    /// advances the log's readable start offset (purging an offset-consuming
    /// entry).
    pub(crate) fn purge_frees_record_or_segment(&self, through: Index) -> bool {
        let current_first = self.first_index();
        if through < current_first {
            return false;
        }
        if self
            .sealed
            .first()
            .is_some_and(|oldest| oldest.next_index <= through.saturating_next())
        {
            return true;
        }
        self.offset_at(through.saturating_next())
            .ok()
            .flatten()
            .zip(self.offset_at(current_first).ok().flatten())
            .is_some_and(|(after, before)| after > before)
    }

    /// Each held entry's index, base offset and next offset in
    /// `from..until`, from the frame headers.
    fn each_base(
        &self,
        from: Index,
        until: Index,
        mut each: impl FnMut(Index, Offset, Option<Offset>),
    ) -> Result<()> {
        self.check_usable()?;
        let until = until.min(self.next_index());
        for segment in self.segments_holding(from, until) {
            let index = segment.lookup(Seek::Index(from));
            let reader = segment.open(&self.config, &self.label)?;
            reader.index_bases(&index, from, until, segment.end, &mut each)?;
        }
        Ok(())
    }

    /// [`Self::read_held`] for a read of many entries, which has the indexes
    /// it needs loaded: it stops with [`ReadError::Cold`] at a segment whose
    /// index is neither cached nor in `warm`.
    pub(crate) fn read_page(
        &self,
        from: Index,
        until: Index,
        warm: &Warm,
    ) -> std::result::Result<Vec<Frame>, ReadError> {
        self.read_with(self.oldest_index(), from, until, |segment, seek| {
            segment.page(seek, warm)
        })
    }

    fn read_from(&self, first: Index, from: Index, until: Index) -> Result<Vec<Frame>> {
        self.read_with(first, from, until, |segment, seek| Ok(segment.lookup(seek)))
    }

    fn read_with<'a, E: From<StorageError>>(
        &'a self,
        first: Index,
        from: Index,
        until: Index,
        index_of: impl Fn(&SegmentView<'a>, Seek) -> std::result::Result<IndexRef<'a>, E>,
    ) -> std::result::Result<Vec<Frame>, E> {
        self.check_usable()?;
        if from < first {
            return Err(StorageError::Trimmed {
                requested: from.get(),
                oldest: first.get(),
                trim_headers: None,
            }
            .into());
        }
        let until = until.min(self.next_index());
        let mut frames = Vec::new();
        for segment in self.segments_holding(from, until) {
            let index = index_of(&segment, Seek::Index(from))?;
            let reader = segment.open(&self.config, &self.label)?;
            frames.extend(reader.read_index_range(&index, from, until, segment.end)?);
        }
        Ok(frames)
    }

    /// Entries holding records at `offset` and after, up to about
    /// `max_bytes`, and always at least one when there is one. The first may
    /// start before `offset`; [`Frame::records_from`] gives its records from
    /// there. Entries that hold no record and entries at or below the
    /// purged id are passed over.
    pub fn read_from_offset(&self, offset: Offset, max_bytes: u64) -> Result<Vec<Frame>> {
        self.check_usable()?;
        let mut frames = self.read_raw(offset, max_bytes)?;
        frames.retain(|frame| frame.end_offset().is_none_or(|end| end > offset));
        Ok(frames)
    }

    fn read_raw(&self, offset: Offset, max_bytes: u64) -> Result<Vec<Frame>> {
        let first = self.first_index();
        // The newest segment that starts at or below `offset`: no earlier
        // one holds it.
        let from = self.newest_segment(|header| header.base_offset <= offset);
        let mut frames = Vec::new();
        let mut bytes = 0u64;
        for segment in self.segments_from(from) {
            if !frames.is_empty() && bytes >= max_bytes {
                break;
            }
            if segment.next_index <= first {
                continue;
            }
            let index = segment.lookup(Seek::Offset(offset));
            let reader = segment.open(&self.config, &self.label)?;
            let budget = max_bytes.saturating_sub(bytes);
            for frame in reader.read_from_offset(&index, offset, segment.end, budget)? {
                if frame.index < first {
                    continue;
                }
                bytes += frame.encoded_len();
                frames.push(frame);
            }
        }
        Ok(frames)
    }

    /// The segments from the `from`th oldest up to the active one.
    fn segments_from(&self, from: usize) -> impl Iterator<Item = SegmentView<'_>> {
        (from..=self.sealed.len()).map(|at| match self.sealed.get(at) {
            Some(sealed) => SegmentView {
                header: &sealed.header,
                end: sealed.end,
                next_index: sealed.next_index,
                // The newest sealed segment's writer goes when its seal does.
                held: match &self.pending {
                    Some(pending) if at + 1 == self.sealed.len() => Held::Writer(&pending.writer),
                    _ => Held::Sealed(sealed, self),
                },
            },
            None => SegmentView {
                header: self.active.header(),
                end: self.active.size_bytes(),
                next_index: self.active.next_index(),
                held: Held::Writer(&self.active),
            },
        })
    }

    /// The segments that hold an entry in `from..until`.
    fn segments_holding(&self, from: Index, until: Index) -> impl Iterator<Item = SegmentView<'_>> {
        let oldest = self.sealed.partition_point(|s| s.next_index <= from);
        self.segments_from(oldest)
            .take_while(move |segment| from < until && segment.header.first_index < until)
            .filter(move |segment| segment.next_index > from)
    }

    /// The place of the newest segment whose header `is_below` holds for, or
    /// of the oldest when none is. It must hold for a prefix of them.
    fn newest_segment(&self, is_below: impl Fn(&FrameSegmentHeader) -> bool) -> usize {
        if is_below(self.active.header()) {
            return self.sealed.len();
        }
        self.sealed
            .partition_point(|s| is_below(&s.header))
            .saturating_sub(1)
    }

    fn firsts(&self) -> Vec<Index> {
        self.segments_from(0)
            .map(|s| s.header.first_index)
            .collect()
    }

    fn cold(&self, sealed: &Sealed) -> ColdSegment {
        sealed.cold(&self.dir, &self.label, &self.config)
    }

    /// Have lookups that find an index file unusable ask `repair`.
    pub(crate) fn repair_with(&mut self, repair: Repair) {
        self.repair = Some(repair);
    }

    /// The log is closed: drop its indexes from the cache now, though a
    /// clone of its store may keep it a while.
    pub(crate) fn forget_indexes(&self) {
        for sealed in &self.sealed {
            sealed.forget();
        }
    }

    pub(crate) fn check_usable(&self) -> Result<()> {
        match &self.poisoned {
            Some(reason) => Err(StorageError::Poisoned {
                shard: self.label.clone(),
                reason: reason.clone(),
            }),
            None => Ok(()),
        }
    }
}

/// One segment, as a read under the log's lock sees it.
struct SegmentView<'a> {
    header: &'a FrameSegmentHeader,
    end: u64,
    next_index: Index,
    held: Held<'a>,
}

/// Where a segment's index is.
enum Held<'a> {
    /// In memory with its writer: the active segment, and the newest sealed
    /// one until its seal is finished.
    Writer(&'a FrameWriter),
    /// On disk, in the directory of the log named, and perhaps in the cache.
    Sealed(&'a Sealed, &'a FrameLog),
}

impl<'a> SegmentView<'a> {
    fn open(&self, config: &FrameLogConfig, label: &str) -> Result<FrameReader> {
        let first = self.header.first_index;
        match self.held {
            Held::Writer(writer) => config.reader(writer.path(), first, label),
            Held::Sealed(_, log) => config.reader(&segment_path(&log.dir, first), first, label),
        }
    }

    /// See [`Sealed::lookup`].
    fn lookup(&self, seek: Seek) -> IndexRef<'a> {
        match self.held {
            Held::Writer(writer) => IndexRef::Writer(writer.index()),
            Held::Sealed(sealed, log) => sealed.lookup(&log.dir, seek, || {
                if let Some(repair) = &log.repair {
                    sealed.ask_for(repair, || log.cold(sealed));
                }
            }),
        }
    }

    /// The index for a page of entries at `seek`, if it is in memory.
    fn page(&self, seek: Seek, warm: &Warm) -> std::result::Result<IndexRef<'a>, ReadError> {
        match self.held {
            Held::Writer(writer) => Ok(IndexRef::Writer(writer.index())),
            Held::Sealed(sealed, log) => sealed
                .page(seek, warm)
                .ok_or_else(|| ReadError::Cold(Box::new(log.cold(sealed)))),
        }
    }
}

/// Whether the segment at `first` was created but its header never reached
/// the disk whole: no longer than the longest header, and what it holds
/// does not decode as one. Either way it holds no frame, since nothing is
/// written after a header before the header is synced. A plaintext header
/// with the start of a frame after it decodes, so it is not unfinished.
pub(crate) fn unfinished(dir: &Path, first: Index) -> Result<bool> {
    let path = segment_path(dir, first);
    let len = crate::fs::metadata(&path)?.len();
    if len > SEALED_FRAME_SEGMENT_HEADER_LEN {
        return Ok(false);
    }
    let bytes = crate::fs::read(&path)?;
    Ok(FrameSegmentHeader::decode(&bytes).is_err())
}

/// A sealed segment and its last frame. As for record segments, only the
/// frames after its last index entry are checked here, and every read checks
/// the frames it returns. A missing or stale index, or a tail that does not
/// check out, costs a full scan, which decides whether the segment is sound.
/// [`FrameLogConfig::verify_all`] always scans.
/// The index is not kept: the first read that needs it loads it again.
fn open_sealed(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    indexes: &Arc<SealedFiles>,
    first: Index,
) -> Result<(Sealed, FrameHeader)> {
    let path = segment_path(dir, first);
    let end = crate::fs::metadata(&path)?.len();
    let reader = config.reader(&path, first, label)?;
    let header = *reader.header();
    if !config.verify_all
        && header.first_index == first
        && let Some((index, true)) = FrameIndex::load_checked(&index_path(dir, first), &header, end)
        && let Some(tail) = reader.check_tail(&index, end)?
    {
        let segment = Sealed::new(indexes, header, &index, end, tail.last.index.next());
        return Ok((segment, tail.last));
    }
    drop(reader);
    let scan = scan_segment(dir, label, config, first, TailRepair::default())?;
    underived(label, first, &scan)?;
    if let Some(tail) = &scan.torn_tail {
        // A segment is synced before the next takes its live name, so a
        // sealed segment's tail was never unfinished.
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
        tracing::warn!(log = label, segment = %first, %err, "could not rewrite a frame index");
    }
    let segment = Sealed::new(
        indexes,
        scan.header,
        &scan.index,
        scan.valid_bytes,
        scan.next_index,
    );
    Ok((segment, last))
}

fn last_entry(header: FrameHeader) -> LastEntry {
    LastEntry {
        index: header.index,
        generation: header.generation,
    }
}

fn derived(header: &FrameHeader) -> Result<Offset> {
    offset_after(header.base_offset, header.count, header.switched).ok_or(
        StorageError::Unsupported("frame offsets run past the largest offset"),
    )
}

/// Whether the entry after `header`'s comes after the offset-rule marker.
pub(crate) fn switched_after(header: &FrameHeader) -> bool {
    header.switched
}

/// Check that a segment's rule flag is the one the segment before it
/// leaves: a segment never starts switched below the marker, and nothing
/// takes the rule back. Past a re-form's gap too, since the base the epoch
/// continues carries the rule across it.
fn follows_rule(
    label: &str,
    first: Index,
    header: &FrameSegmentHeader,
    rule: Option<bool>,
) -> Result<()> {
    match rule {
        Some(rule) if rule != header.switched => Err(refused(format!(
            "{label}: segment {first} starts switched {}, but the segment before it leaves switched {rule}",
            header.switched
        ))),
        _ => Ok(()),
    }
}

/// Give an offset to every epoch gap whose base ends at `expected`, the
/// end of the segment before the next one checked.
fn resolve_at(epochs: &mut Epochs, expected: Option<(Index, Offset)>) -> Result<()> {
    match expected {
        Some((index, offset)) => epochs.resolve(LogStart { index, offset }),
        None => Ok(()),
    }
}

/// Check that a segment starts where the one before it ends, in index and
/// in derived offset, or exactly at the first entry of an epoch whose base
/// ends there.
fn follows(
    label: &str,
    first: Index,
    header: &FrameSegmentHeader,
    expected: Option<(Index, Offset)>,
    epochs: &[EpochStart],
) -> Result<()> {
    if header.first_index != first {
        return Err(corrupt(
            label,
            first,
            0,
            CorruptionKind::IndexOutOfOrder {
                expected: first.get(),
                found: header.first_index.get(),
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
                expected: index.get(),
                found: header.first_index.get(),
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
fn underived(label: &str, first: Index, scan: &FrameScan) -> Result<()> {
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
    first: Index,
    repair: TailRepair,
) -> Result<FrameScan> {
    scan_frames(
        &segment_path(dir, first),
        first.get(),
        label,
        config.index_spacing_bytes,
        repair,
    )
}

/// The mark for a sync that covered everything written to `active`.
fn active_mark(active: &FrameWriter) -> DurableMark {
    DurableMark {
        segment: active.header().first_index.get(),
        synced_bytes: active.size_bytes(),
    }
}

fn create_segment(
    dir: &Path,
    config: &FrameLogConfig,
    start: LogStart,
    switched: bool,
) -> Result<FrameWriter> {
    let (header, key, _held) = config.new_header(start, switched)?;
    let writer = FrameWriter::create(
        &segment_path(dir, start.index),
        &index_path(dir, start.index),
        header,
        key,
        initial_reserve(config),
        config.index_spacing_bytes,
    )?;
    Ok(reserving(writer, config))
}

/// The blocks a new segment reserves: a megabyte or less, grown as it
/// fills. A whole segment for each shard's active segment and its spare
/// would fill a disk long before the shards held anything.
fn initial_reserve(config: &FrameLogConfig) -> u64 {
    if config.preallocate {
        crate::segment::reservation::Reservation::initial_bytes(config.segment_bytes)
    } else {
        0
    }
}

/// `writer`, reserving up to its segment's size as frames fill it.
fn reserving(writer: FrameWriter, config: &FrameLogConfig) -> FrameWriter {
    writer.reserve_up_to(if config.preallocate {
        config.segment_bytes
    } else {
        0
    })
}

/// Remove a segment and its index, the removal synced.
fn remove_segment(dir: &Path, first: Index) -> Result<()> {
    remove_files(dir, &segment_path(dir, first))
}

/// Remove the segment at `path`, live or provisional, and its index, the
/// removal synced.
fn remove_files(dir: &Path, path: &Path) -> Result<()> {
    remove_file(path)?;
    match remove_file(path.with_extension(&INDEX_SUFFIX[1..])) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err.into()),
        _ => {}
    }
    sync_dir(dir)?;
    Ok(())
}

/// Remove the segments starting at `firsts`, oldest first, each removal
/// synced before the next, so a crash leaves a longer log and never a gap.
pub(crate) fn remove_segments(dir: &Path, firsts: &[Index]) -> Result<()> {
    for &first in firsts {
        remove_segment(dir, first)?;
    }
    Ok(())
}

/// Settle the provisional files an earlier run left, before the segments
/// are listed, and return a provisional number no file in `dir` uses.
///
/// One provisional segment with a whole header is the one a roll started
/// after the newest live segment, N, before the seal of N finished. It is
/// synced and given its live name when N holds a frame, has no torn tail
/// and ends exactly where the header starts. Then N is whole in the page
/// cache (a process crash) or on disk (a power cut), and no written entry
/// is lost. Otherwise it is removed with every other provisional file. See
/// `docs/storage-format.md`, "A Raft log of frames".
fn settle_provisional(dir: &Path, label: &str, config: &FrameLogConfig) -> Result<u64> {
    let files = provisional_files(dir)?;
    let next = files
        .iter()
        .map(|file| file.number.saturating_add(1))
        .fold(now_micros(), u64::max);
    if files.is_empty() {
        return Ok(next);
    }
    let newest = segment_firsts(dir)?.last().copied();
    let kept = match (adoptable(dir, label, config, &files, newest)?, newest) {
        (Some((path, header)), Some(newest)) => {
            // The order a flush keeps: the sealed segment, then this one,
            // then the name.
            sync_data(
                &OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(segment_path(dir, newest))?,
            )?;
            sync_data(&OpenOptions::new().read(true).write(true).open(&path)?)?;
            rename(&path, segment_path(dir, header.first_index))?;
            tracing::info!(
                log = label,
                segment = %header.first_index,
                "kept a segment whose seal a crash interrupted"
            );
            Some(path)
        }
        _ => None,
    };
    for ProvisionalFile { path, .. } in &files {
        // Dealt with, for a simulation that tore it.
        crate::fs::note_torn_tail(path);
        if kept.as_ref() == Some(path) {
            continue;
        }
        match remove_file(path) {
            Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err.into()),
            _ => {}
        }
    }
    sync_dir(dir)?;
    Ok(next)
}

/// The header of the provisional segment at `path`, or `None` when the file
/// is gone, too short to hold one, or holds one that does not decode. Any
/// other read error fails the open: removing a file this run could not read
/// may lose written entries.
pub(crate) fn provisional_header(path: &Path) -> Result<Option<FrameSegmentHeader>> {
    // A closed store's spare build may remove its file after the listing.
    let file = match OpenOptions::new().read(true).open(path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        file => file?,
    };
    // A plaintext header is shorter than a sealed one; decode looks at
    // what it read and refuses a header cut short.
    let mut bytes = [0; SEALED_FRAME_SEGMENT_HEADER_LEN as usize];
    let read = crate::io::read_at(&file, &mut bytes, 0)?;
    Ok(FrameSegmentHeader::decode(&bytes[..read]).ok())
}

/// A provisional file, by the number and kind its name gives.
struct ProvisionalFile {
    path: PathBuf,
    number: u64,
    /// A segment, not an index.
    segment: bool,
}

fn provisional_files(dir: &Path) -> Result<Vec<ProvisionalFile>> {
    let mut files = Vec::new();
    for entry in read_dir(dir)? {
        let name = entry?.file_name();
        if let Some((number, segment)) = name.to_str().and_then(parse_provisional_file_name) {
            files.push(ProvisionalFile {
                path: dir.join(&name),
                number,
                segment,
            });
        }
    }
    Ok(files)
}

/// The one of `files` an open gives its live name, after `newest`: see
/// [`settle_provisional`].
fn adoptable(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    files: &[ProvisionalFile],
    newest: Option<Index>,
) -> Result<Option<(PathBuf, FrameSegmentHeader)>> {
    let mut headed = Vec::new();
    for file in files.iter().filter(|file| file.segment) {
        if let Some(header) = provisional_header(&file.path)? {
            headed.push((file.path.clone(), header));
        }
    }
    let (Some(newest), [(_, header)]) = (newest, headed.as_slice()) else {
        return Ok(None);
    };
    let follows = follows_newest(dir, label, config, newest, header)?;
    Ok(headed.pop().filter(|_| follows))
}

/// Whether segment `newest` holds a frame, has no torn tail, and ends
/// exactly where `header` starts, in index and in derived offset.
fn follows_newest(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    newest: Index,
    header: &FrameSegmentHeader,
) -> Result<bool> {
    // One that does not scan is judged by the open as if this were not here.
    // Without the mark: damage past it is a torn tail, which fails the
    // check as rot does.
    let repair = TailRepair {
        checksum_tail: config.repair_checksum_tail,
        unsynced_from: None,
    };
    let Ok(scan) = scan_segment(dir, label, config, newest, repair) else {
        return Ok(false);
    };
    let Some(last) = scan.last_header else {
        return Ok(false);
    };
    Ok(scan.torn_tail.is_none()
        && scan.underived.is_none()
        && last.index.next() == header.first_index
        && derived(&last)? == header.base_offset)
}

/// The first indexes of the segments in `dir`, in order.
pub(crate) fn segment_firsts(dir: &Path) -> Result<Vec<Index>> {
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

pub(crate) fn segment_path(dir: &Path, first: Index) -> PathBuf {
    dir.join(format!("{first:020}{SEGMENT_SUFFIX}"))
}

fn index_path(dir: &Path, first: Index) -> PathBuf {
    dir.join(format!("{first:020}{INDEX_SUFFIX}"))
}

fn corrupt(label: &str, segment: Index, position: u64, kind: CorruptionKind) -> StorageError {
    StorageError::Corruption(
        Corruption::new(kind)
            .in_segment(label, segment.get())
            .at_position(position),
    )
}

fn refused(message: String) -> StorageError {
    StorageError::Io(io::Error::new(io::ErrorKind::InvalidData, message))
}

/// Whether a frame of `encoded_len` plain bytes still fits once sealed.
fn fits_sealed(encoded_len: u64) -> bool {
    encoded_len - 4 + SEAL_TAG_LEN <= u64::from(MAX_FRAME_BYTES)
}

fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

/// Snapshot of the active segment's bounds for an age-retention check.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ActiveSegmentInfo {
    pub(crate) first_index: Index,
    pub(crate) next_index: Index,
    pub(crate) base_offset: Offset,
    pub(crate) next_offset: Offset,
    pub(crate) switched: bool,
}

#[cfg(test)]
mod tests;
