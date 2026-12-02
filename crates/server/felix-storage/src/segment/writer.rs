//! The append side of a single segment.
//!
//! A writer owns one data file plus its index and knows nothing about rollover,
//! retention, or fsync policy — it exposes `append` and `sync` and lets
//! `crate::disk_log` decide when to call them.
//!
//! Performance shape, and why:
//!
//! * **One `write` per batch, not per record.** Records are encoded into a
//!   reusable staging buffer and handed to the kernel in a single call. Syscall
//!   count is the thing that scales with batch size otherwise, and it dominates
//!   at small payloads.
//! * **`write` and `sync` are separate.** A `write` lands in the page cache and
//!   is cheap; only `sync` touches the device. Keeping them apart is what lets
//!   the log amortise one device flush across many appends (see
//!   `disk_log::sync`), which is the single largest lever on durable throughput.
//! * **Blocks are reserved ahead of the writes.** A small reservation up
//!   front, grown as the segment fills: see `crate::segment::reservation`.
//! * **The staging buffer is never freed.** Steady-state appends do no
//!   allocation at all beyond growing it once to the high-water batch size.

use crate::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::Result;
use crate::io::{preallocate, sync_data, sync_dir};
use crate::log::{AppendRecord, Offset, RecordMark, SegmentDescriptor, SegmentId};
use crate::segment::format::{
    BASELINE_VERSION, GENERATION_VERSION, HEADERS_VERSION, MAX_PUBLISHER_BYTES, PUBLISHER_VERSION,
    SEGMENT_HEADER_LEN, SegmentHeader, TRIM_VERSION, body_fits, body_len, encode_record_at,
    record_len_in,
};
use crate::segment::index::{IndexWriter, SparseIndex, UnwrittenEntries};
use crate::segment::known::{KnownGenerations, known_file_name};
use crate::segment::reservation::{Extension, Reservation};
use crate::segment::{index_file_name, segment_file_name};
use crate::{StorageError, metrics_names};

/// The active segment: the only file in a shard that accepts writes.
#[derive(Debug)]
pub struct SegmentWriter {
    id: SegmentId,
    base_offset: Offset,
    path: PathBuf,
    file: File,
    index: IndexWriter,
    /// Bytes handed to the kernel, i.e. the file's logical length.
    size_bytes: u64,
    /// Bytes known to be on stable storage.
    synced_bytes: u64,
    /// Offset the next appended record will take.
    next_offset: Offset,
    record_count: u64,
    /// Reused across appends so steady state allocates nothing.
    staging: Vec<u8>,
    /// A duplicate descriptor for work that runs without the lock that guards
    /// `file`: flushes, and a staged batch's write.
    sync_handle: Arc<File>,
    /// Blocks reserved ahead of the writes.
    reservation: Reservation,
    /// Set when this writer can no longer make truthful claims about the
    /// segment: an append that could not be rolled back, so its real length is
    /// unknown, or a failed sync.
    ///
    /// A failed sync counts because Linux may drop the dirty pages it could not
    /// write, and the *next* fsync then returns success having flushed nothing.
    /// Carrying on would report durability for bytes that are gone.
    poisoned: bool,
    /// Test-only: make the next `sync` take the failure path.
    #[cfg(test)]
    fail_next_sync: bool,
    /// The layout version in the segment header. A segment reopened from an
    /// older build is rolled before a record it cannot hold goes in: that
    /// build reading it would take the new flag bit for a bad length.
    version: u16,
    /// The generation of the last record this writer appended to a v9
    /// segment. A batch below it is refused, since the scan would then call
    /// the segment corrupt.
    last_generation: Option<u64>,
    /// Where this segment's first and last known generations sit, for the
    /// file written beside it at seal. `None` once a cut left it unknown.
    known: Option<KnownGenerations>,
}

impl SegmentWriter {
    /// Create a brand new segment starting at `base_offset`, reserving blocks
    /// for at most `reserve_limit_bytes` of it as it fills.
    pub fn create(
        dir: &Path,
        id: SegmentId,
        base_offset: Offset,
        created_at_micros: u64,
        reserve_limit_bytes: u64,
        index_spacing_bytes: u64,
    ) -> Result<Self> {
        Self::create_at_version(
            dir,
            id,
            base_offset,
            created_at_micros,
            reserve_limit_bytes,
            index_spacing_bytes,
            BASELINE_VERSION,
        )
    }

    /// [`Self::create`] with the header at `version`.
    pub(crate) fn create_at_version(
        dir: &Path,
        id: SegmentId,
        base_offset: Offset,
        created_at_micros: u64,
        reserve_limit_bytes: u64,
        index_spacing_bytes: u64,
        version: u16,
    ) -> Result<Self> {
        Self::create_with(
            dir,
            id,
            SegmentHeader::at_version(base_offset, created_at_micros, version),
            (reserve_limit_bytes, index_spacing_bytes),
            DirEntry::Sync,
        )
    }

    /// [`Self::create`] for the first segment of a log being opened, leaving
    /// its directory entry unsynced. The open syncs the directory once, after
    /// its other files are created and before it returns, which covers this
    /// entry too. Until then nothing can rely on the segment: a crash that
    /// loses it leaves a log that recovers as fresh.
    pub(crate) fn create_in_opening_log(
        dir: &Path,
        base_offset: Offset,
        created_at_micros: u64,
        (reserve_limit_bytes, index_spacing_bytes): (u64, u64),
        version: u16,
    ) -> Result<Self> {
        Self::create_with(
            dir,
            0,
            SegmentHeader::at_version(base_offset, created_at_micros, version),
            (reserve_limit_bytes, index_spacing_bytes),
            DirEntry::Deferred,
        )
    }

    /// [`Self::create_at_version`] with the whole header given, for a
    /// segment past a gap ([`SegmentHeader::follows_gap`]).
    pub(crate) fn create_with_header(
        dir: &Path,
        id: SegmentId,
        header: SegmentHeader,
        limits: (u64, u64),
    ) -> Result<Self> {
        Self::create_with(dir, id, header, limits, DirEntry::Sync)
    }

    fn create_with(
        dir: &Path,
        id: SegmentId,
        header: SegmentHeader,
        (reserve_limit_bytes, index_spacing_bytes): (u64, u64),
        entry: DirEntry,
    ) -> Result<Self> {
        let diag_t0 = std::time::Instant::now();
        let created =
            BlankSegment::create(dir, id, reserve_limit_bytes, index_spacing_bytes, entry)?
                .activate_with(header)
                .and_then(|mut writer| {
                    let diag_act = diag_t0.elapsed();
                    // The header must be durable before any record claims to live
                    // here.
                    sync_data(&writer.file)?;
                    tracing::warn!(target: "diag", segment = id, blank_and_activate_us = diag_act.as_micros() as u64,
                        header_sync_us = (diag_t0.elapsed() - diag_act).as_micros() as u64, "diag create steps");
                    writer.mark_synced(SEGMENT_HEADER_LEN);
                    Ok(writer)
                });
        if created.is_err() {
            remove_unused_segment(dir, id);
        }
        created
    }

    /// Reopen an existing, already validated segment for further appends,
    /// reserving blocks for at most `reserve_limit_bytes` of it as it fills.
    ///
    /// Trusts `resume` and does not re-validate.
    pub fn reopen(
        dir: &Path,
        id: SegmentId,
        resume: ResumeState,
        reserve_limit_bytes: u64,
        index_spacing_bytes: u64,
    ) -> Result<Self> {
        let ResumeState {
            base_offset,
            valid_bytes,
            next_offset,
            record_count,
            index,
            version,
            generation_floor,
            known,
        } = resume;
        let path = dir.join(segment_file_name(id));
        let file = OpenOptions::new().write(true).open(&path)?;
        // Recovery has already decided where valid data ends; make the file
        // agree so an append cannot land after a hole, and position the write
        // cursor there — a freshly opened handle starts at zero and would
        // otherwise overwrite the segment header.
        let mut file = file;
        file.set_len(valid_bytes)?;
        file.seek(SeekFrom::Start(valid_bytes))?;
        sync_data(&file)?;

        let index = IndexWriter::open(&dir.join(index_file_name(id)), index)?
            .with_spacing(index_spacing_bytes);
        let sync_handle = Arc::new(file.try_clone()?);
        // Counted from the records, not from whatever the file had reserved:
        // the first append re-reserves ahead of them.
        let reservation =
            Reservation::new(Arc::clone(&sync_handle), reserve_limit_bytes, valid_bytes);

        Ok(Self {
            id,
            base_offset,
            path,
            file,
            index,
            size_bytes: valid_bytes,
            synced_bytes: valid_bytes,
            next_offset,
            record_count,
            staging: Vec::new(),
            sync_handle,
            reservation,
            poisoned: false,
            #[cfg(test)]
            fail_next_sync: false,
            version,
            last_generation: generation_floor,
            known,
        })
    }

    pub fn id(&self) -> SegmentId {
        self.id
    }

    pub fn base_offset(&self) -> Offset {
        self.base_offset
    }

    pub fn next_offset(&self) -> Offset {
        self.next_offset
    }

    pub fn size_bytes(&self) -> u64 {
        self.size_bytes
    }

    pub fn record_count(&self) -> u64 {
        self.record_count
    }

    /// Whether a record with a producer mark may be appended here.
    pub fn holds_marks(&self) -> bool {
        self.version >= 3
    }

    /// Whether a generation-start record may be appended here.
    pub fn holds_generation_starts(&self) -> bool {
        self.version >= 4
    }

    /// Whether a commit record may be appended here.
    pub fn holds_commits(&self) -> bool {
        self.version >= 5
    }

    /// Whether a record carrying its publisher may be appended here.
    pub fn holds_publishers(&self) -> bool {
        self.version >= PUBLISHER_VERSION
    }

    /// Whether a record carrying a key and headers may be appended here.
    pub fn holds_headers(&self) -> bool {
        self.version >= HEADERS_VERSION
    }

    /// Whether a trim record may be appended here.
    pub fn holds_trims(&self) -> bool {
        self.version >= TRIM_VERSION
    }

    /// Whether this segment's records carry a generation, so appends must
    /// name one.
    pub fn holds_generations(&self) -> bool {
        self.version >= GENERATION_VERSION
    }

    /// The layout version in the segment header.
    pub fn version(&self) -> u16 {
        self.version
    }

    /// The lowest generation the next record may carry: that of the newest
    /// record in the log, in this segment or before it. `None` when the log
    /// holds no v9 record.
    pub(crate) fn last_generation(&self) -> Option<u64> {
        self.last_generation
    }

    /// Where this segment's first and last known generations sit, or `None`
    /// when a cut left that unknown.
    pub(crate) fn known_generations(&self) -> Option<KnownGenerations> {
        self.known
    }

    /// Carry the generation floor over from the segment this one follows, so
    /// a new segment cannot start below the one it continues.
    pub(crate) fn continue_generations(&mut self, floor: Option<u64>) {
        self.last_generation = floor;
    }

    /// The version a segment following this one is written at so that it
    /// holds `records`: never below this one's, v9 for a membership or
    /// counter record (which `DiskLog` refuses before it gets here), v8 when a record carries a
    /// key and headers, v7 when `records` include a
    /// trim record, v6 when a record carries its
    /// publisher, v5 when `records` include a commit record, v4 when they
    /// include a generation-start record, and [`BASELINE_VERSION`] otherwise.
    /// A log moves up only when it has to, so a build that predates a version
    /// reads it until then.
    pub fn successor_version(&self, records: &[AppendRecord]) -> u16 {
        let needed = records
            .iter()
            .map(|record| match record.mark {
                mark if mark.needs_generation() => GENERATION_VERSION,
                _ if record.headers.is_some() => HEADERS_VERSION,
                RecordMark::Trim { .. } => TRIM_VERSION,
                _ if record.publisher.is_some() => PUBLISHER_VERSION,
                RecordMark::Commit => 5,
                RecordMark::GenerationStart => 4,
                _ => BASELINE_VERSION,
            })
            .max()
            .unwrap_or(BASELINE_VERSION);
        needed.max(self.version).max(BASELINE_VERSION)
    }

    /// Whether every record in `records` may be appended here.
    pub fn holds(&self, records: &[AppendRecord]) -> bool {
        records.iter().all(|record| {
            let mark = match record.mark {
                RecordMark::None => true,
                RecordMark::Opens(_) | RecordMark::Continues => self.holds_marks(),
                RecordMark::GenerationStart => self.holds_generation_starts(),
                RecordMark::Commit => self.holds_commits(),
                RecordMark::Trim { .. } => self.holds_trims(),
                RecordMark::Piece(_)
                | RecordMark::CondPiece(_)
                | RecordMark::Membership
                | RecordMark::CounterDelta
                | RecordMark::CounterCheckpoint
                | RecordMark::Group => self.holds_generations(),
            };
            mark && (record.publisher.is_none() || self.holds_publishers())
                && (record.headers.is_none() || self.holds_headers())
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn index(&self) -> &SparseIndex {
        self.index.index()
    }

    #[cfg(test)]
    pub(crate) fn fail_next_sync(&mut self) {
        self.fail_next_sync = true;
    }

    /// True once a failed sync or an unrecoverable write has left this
    /// segment's on-disk state unknown.
    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// True when every byte written so far is on stable storage.
    pub fn is_synced(&self) -> bool {
        self.synced_bytes >= self.size_bytes
    }

    /// Bytes written but not yet synced — the exposure window of the current
    /// fsync policy.
    pub fn unsynced_bytes(&self) -> u64 {
        self.size_bytes.saturating_sub(self.synced_bytes)
    }

    pub fn descriptor(&self) -> SegmentDescriptor {
        SegmentDescriptor {
            id: self.id,
            base_offset: self.base_offset,
            // An empty segment has no last offset; report the base so the range
            // is empty rather than wrapping below zero.
            last_offset: self.next_offset.saturating_sub(1).max(self.base_offset),
            size_bytes: self.size_bytes,
            version: self.version,
        }
    }

    /// A second descriptor for the same file, for flushing off the write path.
    pub(crate) fn sync_handle(&self) -> Arc<File> {
        Arc::clone(&self.sync_handle)
    }

    /// How large this segment would become if `records` were appended.
    ///
    /// Used by rollover to decide *before* writing, so a batch is never split
    /// across two segments.
    pub fn projected_size(&self, records: &[AppendRecord]) -> u64 {
        records.iter().fold(self.size_bytes, |acc, record| {
            acc + record_len_in(
                body_len(
                    record.payload.len(),
                    record.headers.as_deref().map(|headers| &headers[..]),
                    record.publisher.as_deref(),
                ),
                &record.mark,
                self.version,
            )
        })
    }

    /// Append a batch, assigning consecutive offsets from `next_offset`.
    ///
    /// The bytes reach the page cache before this returns; they are *not*
    /// durable until [`SegmentWriter::sync`] succeeds. Callers that promise
    /// durability must sequence the two.
    pub fn append(&mut self, records: &[AppendRecord]) -> Result<(Offset, Offset)> {
        self.append_at(records, None)
    }

    /// [`Self::append`] with every record at `generation`, which a v9
    /// segment needs and an older one cannot hold. A generation below the
    /// last one appended is refused.
    pub(crate) fn append_at(
        &mut self,
        records: &[AppendRecord],
        generation: Option<u64>,
    ) -> Result<(Offset, Offset)> {
        let staged = self.stage_at(records, generation.map(Stamps::All))?;
        let written = staged.write();
        let (offsets, index) = self.finish(staged, written)?;
        index.write(self.id);
        Ok(offsets)
    }

    /// The first step of [`Self::append_at`], split out so a log can write a
    /// batch without holding the lock around this writer: encode `records`
    /// with `stamps` for the end of the segment and change nothing. Nothing
    /// else may change this segment until [`Self::finish`].
    pub(crate) fn stage_at(
        &mut self,
        records: &[AppendRecord],
        stamps: Option<Stamps<'_>>,
    ) -> Result<StagedAppend> {
        debug_assert!(!records.is_empty());

        if self.poisoned {
            return Err(StorageError::Unsupported(
                "segment writer is poisoned after a failed append could not be rolled back",
            ));
        }

        check_sizes(records)?;
        if !self.holds(records) {
            return Err(StorageError::Unsupported(
                "the record's mark is newer than the segment's version; roll first",
            ));
        }
        if stamps.is_some() != self.holds_generations() {
            return Err(StorageError::Unsupported(
                "a v9 segment's records need a generation, and an older segment cannot hold one",
            ));
        }
        let last_offset = self.next_offset + records.len() as u64 - 1;
        if let Some(stamps) = stamps {
            stamps.check(self.next_offset, last_offset, self.last_generation)?;
        }

        let mut bytes = std::mem::take(&mut self.staging);
        bytes.clear();
        // Record boundaries for the index, captured while encoding so the index
        // never needs a second pass over the batch.
        let mut boundaries = Vec::with_capacity(records.len());
        let mut position = self.size_bytes;
        let mut known = KnownGenerations::default();
        for (offset, record) in (self.next_offset..).zip(records) {
            let stamp = stamps.map(|stamps| stamps.at(offset));
            known.observe(position, stamp);
            let written = encode_record_at(
                &mut bytes,
                stamp,
                offset,
                record.timestamp_micros,
                &record.payload,
                record.headers.as_deref().map(|headers| &headers[..]),
                record.publisher.as_deref(),
                &record.mark,
            );
            boundaries.push((offset, position, written));
            position += written;
        }
        Ok(StagedAppend {
            bytes,
            boundaries,
            file: Arc::clone(&self.sync_handle),
            known,
            // An unknown writer leaves the floor where it was.
            generation: stamps
                .map(|stamps| stamps.at(last_offset))
                .filter(|generation| *generation != crate::log::UNKNOWN_WRITER),
        })
    }

    /// Take in a batch from [`Self::stage_at`] once its write has returned
    /// `written`. Returns its first and last offsets, and the index entries
    /// it added, for the caller to write once it has released the lock.
    pub(crate) fn finish(
        &mut self,
        staged: StagedAppend,
        written: std::io::Result<()>,
    ) -> Result<((Offset, Offset), UnwrittenEntries)> {
        let StagedAppend {
            bytes,
            boundaries,
            generation,
            known,
            ..
        } = staged;
        let len = bytes.len() as u64;
        self.staging = bytes;

        // A failed write can still have written some of the buffer: `write_all`
        // loops over partial writes, so an error means "some prefix landed",
        // not "nothing happened". Left alone, those bytes sit past the last
        // record this writer knows about, the file cursor points past them, and
        // the next append lands after the debris - turning a failed write into
        // interior corruption that recovery must refuse to start on, or into a
        // duplicate if the caller retries.
        //
        // So a failed append rewinds the file to the last good byte. If the
        // rewind itself fails there is no way to restore the invariant, and the
        // writer refuses further appends rather than building on a file whose
        // shape it no longer knows.
        if let Err(err) = written {
            self.rewind_after_failed_write()?;
            return Err(err.into());
        }

        let first_offset = self.next_offset;
        if generation.is_some() {
            self.last_generation = generation;
        }
        if let Some(segment) = &mut self.known {
            segment.first = segment.first.or(known.first);
            segment.last = known.last.or(segment.last);
        }
        self.size_bytes += len;
        self.next_offset += boundaries.len() as u64;
        self.record_count += boundaries.len() as u64;
        for &(offset, position, written) in &boundaries {
            self.index.observe_record(offset, position, written);
        }

        metrics::counter!(metrics_names::APPEND_RECORDS_TOTAL).increment(boundaries.len() as u64);
        metrics::counter!(metrics_names::APPEND_BYTES_TOTAL).increment(len);
        metrics::histogram!(metrics_names::APPEND_BATCH_RECORDS).record(boundaries.len() as f64);

        Ok((
            (first_offset, self.next_offset - 1),
            self.index.take_unwritten(),
        ))
    }

    /// Flush every written byte to stable storage.
    ///
    /// Cheap and idempotent when nothing has changed since the last call, which
    /// matters because the periodic syncer polls on a timer regardless of load.
    pub fn sync(&mut self) -> Result<()> {
        if self.poisoned {
            return Err(StorageError::Unsupported(
                "segment writer is poisoned; durability cannot be vouched for",
            ));
        }
        if self.is_synced() {
            return Ok(());
        }
        let pending = self.size_bytes;
        let started = std::time::Instant::now();
        #[cfg(test)]
        let result = if std::mem::take(&mut self.fail_next_sync) {
            Err(std::io::Error::other("injected"))
        } else {
            sync_data(&self.file)
        };
        #[cfg(not(test))]
        let result = sync_data(&self.file);
        if let Err(err) = result {
            // Poisoned rather than merely reported: the pages may be gone, and
            // a later sync would return success having flushed nothing.
            self.poison_after_failed_sync();
            return Err(StorageError::SyncFailed(err.to_string()));
        }
        // The index is rebuildable, so it gets a flush but not a device sync.
        self.index.flush()?;
        self.synced_bytes = pending;

        metrics::counter!(metrics_names::SYNC_TOTAL).increment(1);
        metrics::histogram!(metrics_names::SYNC_DURATION_SECONDS)
            .record(started.elapsed().as_secs_f64());
        Ok(())
    }

    /// Record that everything up to `bytes` is now durable.
    ///
    /// The log-level syncer flushes through a cloned descriptor so it can do so
    /// without holding the writer lock; this is how the result gets back.
    pub fn mark_synced(&mut self, bytes: u64) {
        if self.poisoned {
            return;
        }
        self.synced_bytes = self.synced_bytes.max(bytes.min(self.size_bytes));
    }

    /// The next step of this segment's reservation, if its writes have earned
    /// one. Hands it out once; the caller applies it off the append path.
    pub(crate) fn reservation_due(&mut self) -> Option<Extension> {
        self.reservation.due(self.size_bytes)
    }

    /// Finish this segment: sync data and index, then release any preallocated
    /// blocks past the last record so the file on disk is exactly its contents.
    ///
    /// Takes `&mut self` rather than consuming, so the caller can keep the
    /// sealed writer around to serve reads until it swaps in a replacement.
    pub fn seal(&mut self) -> Result<SegmentDescriptor> {
        let t0 = std::time::Instant::now();
        let dirty = self.size_bytes.saturating_sub(self.synced_bytes);
        let alloc = std::fs::metadata(&self.path)
            .map(|m| {
                use std::os::unix::fs::MetadataExt;
                m.blocks() * 512
            })
            .unwrap_or(0);
        self.sync()?;
        let t_data = t0.elapsed();
        self.index.sync()?;
        let t_index = t0.elapsed();
        self.reservation.close();
        self.file.set_len(self.size_bytes)?;
        let t_trunc = t0.elapsed();
        if let Err(err) = sync_data(&self.file) {
            self.poison_after_failed_sync();
            return Err(StorageError::SyncFailed(err.to_string()));
        }
        let t_trunc_sync = t0.elapsed();
        let us = |d: std::time::Duration| d.as_micros() as u64;
        tracing::warn!(target: "diag", segment = self.id, size = self.size_bytes, dirty_bytes = dirty, allocated_bytes = alloc,
            data_sync_us = us(t_data), index_sync_us = us(t_index - t_data), truncate_us = us(t_trunc - t_index),
            truncate_sync_us = us(t_trunc_sync - t_trunc), "diag seal steps");
        let diag_known = std::time::Instant::now();
        let _diag_guard = DiagOnDrop(diag_known, self.id);
        // Spares the next open a walk of the segment to find its generations.
        // Written once the records are durable, and derived, so a failure
        // costs only that walk.
        if self.holds_generations()
            && let Some(known) = self.known
            && let Err(err) = known.persist(
                &self.path.with_file_name(known_file_name(self.id)),
                self.base_offset,
                self.size_bytes,
            )
        {
            tracing::warn!(segment = self.id, error = %err, "could not write a sealed segment's known generations");
        }
        Ok(self.descriptor())
    }

    /// The kernel may have dropped the pages it could not write. The log is
    /// poisoned only at its next flush, and a process crash before then must
    /// not keep the storage id, so the boot is forgotten here.
    fn poison_after_failed_sync(&mut self) {
        self.poisoned = true;
        crate::run_state::forget_watched(&self.path);
    }

    /// Restore the file to the last byte this writer accounts for.
    ///
    /// Called only after a failed append, so that a partial write leaves no
    /// trace and the segment stays exactly as it was before the attempt.
    fn rewind_after_failed_write(&mut self) -> Result<()> {
        let valid = self.size_bytes;
        let restore = self
            .file
            .set_len(valid)
            .and_then(|()| self.file.seek(SeekFrom::Start(valid)).map(|_| ()));
        #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
        let restore = restore.and_then(|()| {
            crate::fault::refresh();
            crate::fault::injected_rewind_failure().map_or(Ok(()), Err)
        });
        match restore {
            Ok(()) => Ok(()),
            Err(err) => {
                // The segment's on-disk shape no longer matches this writer's
                // idea of it, and nothing here can reconcile them.
                self.poisoned = true;
                Err(StorageError::Io(std::io::Error::other(format!(
                    "append failed and the segment could not be rewound to {valid}: {err}"
                ))))
            }
        }
    }
}

/// A batch [`SegmentWriter::stage_at`] has encoded, to write and then hand to
/// [`SegmentWriter::finish`].
#[derive(Debug)]
pub(crate) struct StagedAppend {
    bytes: Vec<u8>,
    /// `(offset, position, length)` of each record.
    boundaries: Vec<(Offset, u64, u64)>,
    /// Shares the writer's cursor, which `stage_at` left at the end of the file.
    file: Arc<File>,
    /// The last record's generation, the floor for the next append.
    generation: Option<u64>,
    /// Where the batch's first and last known generations sit.
    known: KnownGenerations,
}

/// The generations a batch is stamped with in a v9 segment.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Stamps<'a> {
    /// Every record at one generation.
    All(u64),
    /// Runs, oldest first, each covering its records up to the next run's
    /// start. The first starts at or before the batch.
    Runs(&'a [crate::log::Epoch]),
}

impl Stamps<'_> {
    /// The generation of the record at `offset`.
    pub(crate) fn at(self, offset: Offset) -> u64 {
        match self {
            Self::All(generation) => generation,
            Self::Runs(runs) => runs
                .iter()
                .rev()
                .find(|run| run.start_offset <= offset)
                .or(runs.first())
                .map_or(0, |run| run.generation),
        }
    }

    /// Refuse stamps that do not cover `first..=last`, that fall within it,
    /// or that start below `floor`, the generation of the record before.
    fn check(self, first: Offset, last: Offset, floor: Option<u64>) -> Result<()> {
        if let Self::Runs(runs) = self {
            let covers = runs.first().is_some_and(|run| run.start_offset <= first);
            let rising = runs.windows(2).all(|pair| {
                pair[0].start_offset < pair[1].start_offset
                    && pair[0].generation < pair[1].generation
            });
            if !covers || !rising {
                return Err(StorageError::WriterUnknown(
                    "the batch's generations do not cover it in order",
                ));
            }
        }
        // Unknown records are exempt, so the batch's first known record is
        // the one the scan compares with the floor.
        let first_known = match self {
            Self::All(generation) => Some((first, generation)),
            Self::Runs(runs) => {
                let from = runs.iter().rposition(|run| run.start_offset <= first);
                runs[from.unwrap_or(0)..]
                    .iter()
                    .take_while(|run| run.start_offset <= last)
                    .find(|run| run.generation != crate::log::UNKNOWN_WRITER)
                    .map(|run| (run.start_offset.max(first), run.generation))
            }
        };
        match (first_known, floor) {
            (Some((offset, generation)), Some(floor))
                if generation < floor && generation != crate::log::UNKNOWN_WRITER =>
            {
                Err(StorageError::GenerationBelowFloor {
                    offset,
                    generation,
                    floor,
                })
            }
            _ => Ok(()),
        }
    }
}

impl StagedAppend {
    /// Write the batch, in one syscall: syscall count is what scales with
    /// batch size otherwise, and it dominates at small payloads.
    pub(crate) fn write(&self) -> std::io::Result<()> {
        crate::io::write_all_at(crate::io::WriteSite::Segment, &self.file, &self.bytes)
    }
}

/// A segment file that exists on disk but has no header yet, and so does not
/// yet claim a base offset.
///
/// This split is what lets a rollover be prepared without blocking appends.
/// Everything expensive about creating a segment — the file, its preallocated
/// blocks, its index, and the *directory* fsync that makes the entry durable —
/// happens here, with no lock held. What is left for [`Self::activate`] is a
/// 32-byte write into the page cache.
///
/// The reason the header cannot be written up front is that its `base_offset`
/// must be the log's tail *at the moment of the swap*, and the whole point of
/// preparing ahead is that appends keep advancing that tail meanwhile. Writing
/// the header early would pin the segment to an offset the log has already
/// passed, and the swap would have to be abandoned — which is exactly what
/// makes a prepare-ahead scheme with an early header no faster than rolling
/// inline.
///
/// A crash between `create` and `activate` leaves a headerless file. Recovery
/// treats one as an uninstalled rollover and deletes it; it can hold no
/// records, so nothing acknowledged is at stake.
#[derive(Debug)]
pub(crate) struct BlankSegment {
    id: SegmentId,
    path: PathBuf,
    file: File,
    index_path: PathBuf,
    index_spacing_bytes: u64,
    reserve_limit_bytes: u64,
}

/// Whether creating a segment syncs its directory entry itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirEntry {
    Sync,
    /// The caller syncs the directory before anything relies on the segment.
    Deferred,
}

impl BlankSegment {
    /// Create the file and its index, reserve the first blocks, and make the
    /// directory entry durable unless `entry` leaves that to the caller.
    pub(crate) fn create(
        dir: &Path,
        id: SegmentId,
        reserve_limit_bytes: u64,
        index_spacing_bytes: u64,
        entry: DirEntry,
    ) -> Result<Self> {
        let path = dir.join(segment_file_name(id));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let reserve = Reservation::initial_bytes(reserve_limit_bytes);
        let t0 = std::time::Instant::now();
        let pre = preallocate(&file, 0, reserve);
        let t_pre = t0.elapsed();
        let created = pre.and_then(|()| match entry {
            DirEntry::Sync => sync_dir(dir),
            DirEntry::Deferred => Ok(()),
        });
        tracing::warn!(target: "diag", segment = id, reserve, preallocate_us = t_pre.as_micros() as u64,
            dir_sync_us = (t0.elapsed() - t_pre).as_micros() as u64, "diag blank segment create");
        if let Err(err) = created {
            // On a full disk the reservation is what fails. A file left behind
            // would be a log's only segment with no header.
            drop(file);
            remove_unused_segment(dir, id);
            return Err(err.into());
        }
        Ok(Self {
            id,
            path,
            file,
            index_path: dir.join(index_file_name(id)),
            index_spacing_bytes,
            reserve_limit_bytes,
        })
    }

    #[cfg(test)]
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Write the header and become a writable segment based at `base_offset`.
    ///
    /// One page-cache write and no flush, so this is safe to call under the
    /// lock that appends contend on. The header reaches disk with the first
    /// sync of this segment, which under every fsync policy happens no later
    /// than the acknowledgement of the first record written to it.
    pub(crate) fn activate(
        self,
        base_offset: Offset,
        created_at_micros: u64,
        version: u16,
    ) -> Result<SegmentWriter> {
        self.activate_with(SegmentHeader::at_version(
            base_offset,
            created_at_micros,
            version,
        ))
    }

    /// [`Self::activate`] with the whole header given.
    fn activate_with(mut self, header: SegmentHeader) -> Result<SegmentWriter> {
        let SegmentHeader {
            base_offset,
            version,
            ..
        } = header;
        self.file.write_all(&header.encode())?;
        let index = IndexWriter::create(
            &self.index_path,
            SparseIndex::new(base_offset),
            self.index_spacing_bytes,
        )?;
        let sync_handle = Arc::new(self.file.try_clone()?);
        let reservation = Reservation::new(
            Arc::clone(&sync_handle),
            self.reserve_limit_bytes,
            Reservation::initial_bytes(self.reserve_limit_bytes),
        );
        Ok(SegmentWriter {
            id: self.id,
            base_offset,
            path: self.path,
            file: self.file,
            index,
            size_bytes: SEGMENT_HEADER_LEN,
            synced_bytes: 0,
            next_offset: base_offset,
            record_count: 0,
            staging: Vec::new(),
            sync_handle,
            reservation,
            poisoned: false,
            #[cfg(test)]
            fail_next_sync: false,
            version,
            last_generation: None,
            known: Some(KnownGenerations::default()),
        })
    }

    /// Delete a blank segment that will never be activated, durably.
    pub(crate) fn discard(self) -> Result<()> {
        let Self {
            path,
            file,
            index_path,
            ..
        } = self;
        drop(file);
        let dir = path.parent().map(Path::to_path_buf);
        for path in [path, index_path] {
            match crate::fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(StorageError::Io(err)),
            }
        }
        // `create` synced the directory entry, so an unsynced unlink can come
        // back after a power loss as an empty file in the middle of the chain.
        if let Some(dir) = dir {
            sync_dir(&dir)?;
        }
        Ok(())
    }
}

/// Best effort removal of a segment that never held a record, after its
/// creation failed. One that stays is headerless, and recovery discards it.
fn remove_unused_segment(dir: &Path, id: SegmentId) {
    for path in [
        dir.join(segment_file_name(id)),
        dir.join(index_file_name(id)),
    ] {
        let _ = crate::fs::remove_file(path);
    }
}

/// State a recovered segment resumes from, as produced by
/// [`crate::segment::scan_segment`].
///
/// Grouped into one type because the fields are only meaningful together: a
/// `valid_bytes` from one scan paired with a `next_offset` from another would
/// silently corrupt the segment.
#[derive(Debug)]
pub struct ResumeState {
    pub base_offset: Offset,
    pub valid_bytes: u64,
    pub next_offset: Offset,
    pub record_count: u64,
    pub index: SparseIndex,
    /// From the segment header: see [`SegmentWriter::holds`].
    pub version: u16,
    /// The generation of the newest record in the log, which appends here
    /// must not fall below. From a full scan of this segment, or the segment
    /// before it when this one holds no v9 record; a resume scan sees only
    /// part of a segment and must not supply it.
    pub generation_floor: Option<u64>,
    /// Where this segment's first and last known generations sit, from a
    /// full scan; `None` when they are not known.
    pub(crate) known: Option<KnownGenerations>,
}

/// Refuse a record too large to write. A log checks this before it rolls for
/// a batch, so a refused record never leaves the log on a newer version.
pub(crate) fn check_sizes(records: &[AppendRecord]) -> Result<()> {
    for record in records {
        let publisher = record.publisher.as_deref();
        let headers = record.headers.as_deref().map(|headers| &headers[..]);
        if !body_fits(
            body_len(record.payload.len(), headers, publisher),
            headers.is_some(),
        ) {
            return Err(StorageError::Unsupported(
                "record payload exceeds the maximum supported size",
            ));
        }
        if publisher.is_some_and(|publisher| publisher.len() > MAX_PUBLISHER_BYTES) {
            return Err(StorageError::Unsupported(
                "record publisher exceeds the maximum supported size",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;

struct DiagOnDrop(std::time::Instant, SegmentId);
impl Drop for DiagOnDrop {
    fn drop(&mut self) {
        tracing::warn!(target: "diag", segment = self.1, known_persist_us = self.0.elapsed().as_micros() as u64, "diag known persist");
    }
}
