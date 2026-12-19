//! Cutting a log back: dropping a suffix for replication, or discarding
//! everything to start again at a new base.

use std::sync::Arc;

use super::{SealedEntry, SegmentSet};
use crate::disk_log::now_micros;
use crate::io::sync_dir;
use crate::log::{Offset, SegmentId};
use crate::segment::format::SEGMENT_HEADER_LEN;
use crate::segment::known::known_file_name;
use crate::segment::scan::{TailRepair, record_generation_at, scan_segment_upto};
use crate::segment::writer::{ResumeState, new_header};
use crate::segment::{
    ScanStart, SegmentReader, SegmentWriter, SparseIndex, index_file_name, segment_file_name,
};
use crate::{Result, metrics_names};

impl SegmentSet {
    /// Drop every record at or after `offset`.
    ///
    /// Used by replication to discard a divergent suffix. Truncating to at or
    /// beyond the tail is a no-op; truncating below the base offset empties the
    /// log.
    pub(crate) fn truncate(&mut self, offset: Offset) -> Result<()> {
        self.check_open()?;
        if offset >= self.tail_offset() {
            return Ok(());
        }
        self.generation += 1;

        // Whole segments at or after the cut go, the active one first. The
        // newest survivor then becomes the active segment and is cut short.
        if self.active.base_offset() >= offset {
            let active_id = self.active.id();
            let mut doomed = vec![active_id];
            while let Some(entry) = self
                .sealed
                .pop_if(|entry| entry.descriptor.base_offset >= offset)
            {
                self.forget(&entry);
                doomed.push(entry.descriptor.id);
            }
            self.unlink_newest_first(&doomed)?;
            match self.sealed.pop() {
                Some(resume) => self.adopt_sealed_as_active(resume)?,
                None => {
                    // Nothing left at all: restart the log at `offset`.
                    self.replace_active(
                        active_id + 1,
                        offset,
                        (SEGMENT_HEADER_LEN, offset, 0),
                        None,
                    )?;
                    return Ok(());
                }
            }
        }
        self.truncate_active_to(offset)
    }

    /// Unlink segments newest first, syncing the directory after each.
    ///
    /// Unsynced, a power loss can keep an older unlink and undo a newer one,
    /// leaving a gap that recovery refuses. In this order it leaves a longer
    /// log ending at a segment boundary. It also makes every unlink durable
    /// before the survivor is cut short, so a crash cannot bring later
    /// segments back next to a shortened predecessor.
    fn unlink_newest_first(&self, ids: &[SegmentId]) -> Result<()> {
        debug_assert!(ids.is_sorted_by(|a, b| a > b), "not newest first: {ids:?}");
        for id in ids {
            #[cfg(test)]
            stop_point(&self.dir)?;
            self.remove_segment_files(*id)?;
            sync_dir(&self.dir)?;
        }
        Ok(())
    }

    /// Discard every record and start again, empty, at `base_offset`.
    ///
    /// For a follower rebuilding a shard whose copy is wrong rather than
    /// merely short: nothing here is worth keeping, and the leader's oldest
    /// record is where the new copy begins. Unlike `truncate`, the base may
    /// move in either direction.
    pub(crate) fn reset_to(&mut self, base_offset: Offset) -> Result<()> {
        self.check_open()?;
        self.generation += 1;
        let active_id = self.active.id();
        let mut doomed = vec![active_id];
        while let Some(entry) = self.sealed.pop() {
            self.forget(&entry);
            doomed.push(entry.descriptor.id);
        }
        // All of them before the new segment exists. Its base need not follow
        // the old chain, so an old segment a crash brought back beside it
        // would be a gap. This way a crash leaves a prefix of the old log or
        // the new empty one.
        self.unlink_newest_first(&doomed)?;
        self.replace_active(
            active_id + 1,
            base_offset,
            (SEGMENT_HEADER_LEN, base_offset, 0),
            None,
        )?;
        sync_dir(&self.dir)?;
        Ok(())
    }

    /// Reopen a sealed segment as the active one so appends resume inside it.
    fn adopt_sealed_as_active(&mut self, entry: SealedEntry) -> Result<()> {
        self.forget(&entry);
        // Appends will change what the file beside it describes. Durably gone,
        // so a crash cannot pair it with the segment once it is sealed again.
        match crate::fs::remove_file(self.dir.join(known_file_name(entry.descriptor.id))) {
            Ok(()) => sync_dir(&self.dir)?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        let outcome = scan_segment_upto(
            &self.dir.join(segment_file_name(entry.descriptor.id)),
            None,
            entry.descriptor.id,
            &self.label,
            self.config.index_spacing_bytes,
            ScanStart::Full,
            TailRepair {
                checksum_tail: self.config.repair_checksum_tail,
                unsynced_from: None,
            },
            self.config.keyring().as_deref(),
        )?;
        self.active = SegmentWriter::reopen(
            &self.dir,
            entry.descriptor.id,
            ResumeState {
                base_offset: entry.descriptor.base_offset,
                valid_bytes: outcome.valid_bytes,
                next_offset: outcome.next_offset,
                record_count: outcome.record_count,
                index: outcome.index,
                // A full scan, so its last generation is the segment's.
                generation_floor: outcome
                    .last_generation
                    .or_else(|| self.sealed.last().and_then(|entry| entry.last_generation)),
                known: Some(outcome.known),
            },
            self.config.reserve_limit_bytes(),
            self.config.index_spacing_bytes,
        )?;
        self.active_reader = Arc::new(SegmentReader::open_with(
            self.active.path(),
            self.active.id(),
            self.active.base_offset(),
            self.config.keys.as_ref(),
        )?);
        Ok(())
    }

    /// Cut the active segment back to `offset`, keeping records below it.
    fn truncate_active_to(&mut self, offset: Offset) -> Result<()> {
        if offset >= self.active.next_offset() {
            return Ok(());
        }

        // Seek with the index and walk headers forward, reading one index
        // interval rather than the whole segment. Offsets are contiguous
        // within a segment, so the count kept follows from the offset.
        let keep_bytes = self.active_reader.position_of(
            self.active.index(),
            offset,
            self.active.size_bytes(),
            &self.label,
        )?;
        let keep_count = offset.saturating_sub(self.active.base_offset());

        let id = self.active.id();
        let base_offset = self.active.base_offset();
        let floor = self.generation_before(offset)?;
        self.replace_active(id, base_offset, (keep_bytes, offset, keep_count), floor)
    }

    /// The generation of the record just below `offset`, which a cut there
    /// leaves newest: read from its header in the active segment, or the
    /// last one of the segment before when the cut empties the active one.
    fn generation_before(&self, offset: Offset) -> Result<Option<u64>> {
        if offset <= self.active.base_offset() {
            return Ok(self.sealed.last().and_then(|entry| entry.last_generation));
        }
        let before = || self.sealed.last().and_then(|entry| entry.last_generation);
        // A segment with no record of a known writer, such as any segment of
        // a log that is not a Raft log, has no floor of its own to find.
        if self
            .active
            .known_generations()
            .is_some_and(|known| known.last.is_none())
        {
            return Ok(before());
        }
        let position = self.active_reader.position_of(
            self.active.index(),
            offset - 1,
            self.active.size_bytes(),
            &self.label,
        )?;
        let generation =
            record_generation_at(self.active.path(), self.active.id(), &self.label, position)?;
        if generation != Some(crate::log::UNKNOWN_WRITER) {
            return Ok(generation);
        }
        // An unknown writer is no floor: walk the kept records for the last
        // known one, or fall back to the segment before.
        let end = self.active_reader.position_of(
            self.active.index(),
            offset,
            self.active.size_bytes(),
            &self.label,
        )?;
        let kept = scan_segment_upto(
            self.active.path(),
            Some(end),
            self.active.id(),
            &self.label,
            self.config.index_spacing_bytes,
            ScanStart::Full,
            TailRepair::default(),
            self.config.keyring().as_deref(),
        )?;
        Ok(kept.last_generation.or_else(before))
    }

    /// Swap in an active writer over segment `id`, either reopened at
    /// `valid_bytes` or created fresh when the file does not exist.
    fn replace_active(
        &mut self,
        id: SegmentId,
        base_offset: Offset,
        (valid_bytes, next_offset, record_count): (u64, Offset, u64),
        generation_floor: Option<u64>,
    ) -> Result<()> {
        let path = self.dir.join(segment_file_name(id));
        // A cut keeps the known generations only if they all sit below it.
        let known = self
            .active
            .known_generations()
            .filter(|_| self.active.id() == id)
            .and_then(|known| match known.first {
                Some((first, _)) if first >= valid_bytes => Some(Default::default()),
                _ => known
                    .last
                    .is_none_or(|(last, _)| last < valid_bytes)
                    .then_some(known),
            });
        self.active = if crate::fs::exists(&path) {
            let index = SparseIndex::load(&self.dir.join(index_file_name(id)), base_offset)
                .unwrap_or_else(|| SparseIndex::new(base_offset));
            SegmentWriter::reopen(
                &self.dir,
                id,
                ResumeState {
                    base_offset,
                    valid_bytes,
                    next_offset,
                    record_count,
                    // A truncation invalidates every index entry past the cut;
                    // rebuild from the surviving prefix rather than trusting it.
                    index: rebuild_index_prefix(index, valid_bytes),
                    generation_floor,
                    known,
                },
                self.config.reserve_limit_bytes(),
                self.config.index_spacing_bytes,
            )?
        } else {
            let mut created = SegmentWriter::create_with_header(
                &self.dir,
                id,
                new_header(
                    base_offset,
                    now_micros(),
                    self.config.keyring_for_new_segment().as_deref(),
                )?,
                (
                    self.config.reserve_limit_bytes(),
                    self.config.index_spacing_bytes,
                ),
            )?;
            created.continue_generations(generation_floor);
            created
        };
        self.active_reader = Arc::new(SegmentReader::open_with(
            self.active.path(),
            self.active.id(),
            self.active.base_offset(),
            self.config.keys.as_ref(),
        )?);
        self.bump_next_segment_id(id + 1);
        metrics::gauge!(metrics_names::SEGMENT_COUNT).set((self.sealed.len() + 1) as f64);
        Ok(())
    }
}

/// Logs whose next truncation stops after a number of unlinks.
#[cfg(test)]
static STOPS: parking_lot::Mutex<Vec<(std::path::PathBuf, usize)>> =
    parking_lot::Mutex::new(Vec::new());

/// Make the next truncation or reset of the log in `dir` fail after
/// `unlinks` unlinks, leaving the directory as a power loss at that moment
/// would find it. Keyed by directory, so parallel tests are unaffected.
#[cfg(test)]
pub(crate) fn stop_after_unlinks(dir: &std::path::Path, unlinks: usize) {
    STOPS.lock().push((dir.to_path_buf(), unlinks));
}

#[cfg(test)]
pub(crate) fn stop_point(dir: &std::path::Path) -> Result<()> {
    let mut stops = STOPS.lock();
    let Some(at) = stops.iter().position(|(stop, _)| stop == dir) else {
        return Ok(());
    };
    if stops[at].1 == 0 {
        stops.remove(at);
        return Err(crate::StorageError::Io(std::io::Error::other(
            "stopped for a simulated power loss",
        )));
    }
    stops[at].1 -= 1;
    Ok(())
}

/// Drop index entries that point past `valid_bytes`.
fn rebuild_index_prefix(index: SparseIndex, valid_bytes: u64) -> SparseIndex {
    let mut rebuilt = SparseIndex::new(index.base_offset());
    for entry in index.entries() {
        if entry.position < valid_bytes {
            rebuilt.push(*entry);
        }
    }
    rebuilt
}

#[cfg(test)]
mod tests;
