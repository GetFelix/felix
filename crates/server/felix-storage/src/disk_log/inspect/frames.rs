//! A Raft shard's directory: its frame log, and the small files an open of
//! the copy reads beside it.

use std::path::Path;

use super::{Action, ShardReport, Startup};
use crate::disk_log::{VoteFile, carried_floor, durable_mark, engine_marker, producers};
use crate::encryption::Keyring;
use crate::error::{Corruption, CorruptionKind, CorruptionSite};
use crate::log::Index;
use crate::log::LogConfig;
use crate::raft_copy::{check_files, copy_file};
use crate::raft_log::frame_store::{FrameStoreConfig, epochs, saved_committed};
use crate::raft_log::{frame_log, missing_entries, purged_point, snapshot};
use crate::{Result, StorageError};

/// What the Raft copy in `dir` holds and what an open would do with it. A
/// sealed file whose key `config` does not hold is checked as far as it can
/// be and named in [`ShardReport::unchecked`].
///
/// # Errors
/// When a file does not read or decode, which an open refuses too, or when
/// the copy has no log.
pub(super) fn inspect(dir: &Path, label: &str, config: &LogConfig) -> Result<ShardReport> {
    engine_marker::refuse_record_raft_log(dir)?;
    engine_marker::claimed_for_raft(dir, label)?;
    let copy = copy_file::load(dir)?;
    let keyring = config.keyring();
    let keys = keyring.as_deref();
    if let Err(err) = Keyring::load(dir) {
        return Err(StorageError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("the keyring in {} does not load: {err}", dir.display()),
        )));
    }
    let mut unchecked = Vec::new();
    check_files(dir)?;
    if keys.is_none() && producers::forgotten_sealed_in(dir)? {
        unchecked.push(producers::forgotten_file_name().to_string());
    } else {
        producers::load_forgotten(dir, keys)?;
    }
    if keys.is_none() && carried_floor::sealed_in(dir)? {
        unchecked.push(carried_floor::FILE_NAME.to_string());
    } else {
        carried_floor::load(dir, keys)?;
    }
    VoteFile::open(dir)?;
    saved_committed(dir)?;
    let frames = FrameStoreConfig::from(config).frames;
    let gaps = epochs(dir)?;
    let (mut report, next) = frame_log::examine(dir, label, &frames, gaps.clone())?;
    report.unchecked.append(&mut unchecked);
    if copy.is_some() && report.segments.is_empty() {
        return Err(StorageError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{} holds a Raft copy whose log is gone", dir.display()),
        )));
    }
    // In the order opposite to a purge's, which stores the snapshot, then
    // the id, then removes segments: on a live volume one that runs meanwhile
    // leaves no hole here.
    let purged = purged_point(dir)?.map(|id| id.index);
    let snapshot = if keys.is_none() && snapshot::sealed_in(dir)? {
        report.unchecked.push(snapshot::FILE_NAME.to_string());
        // What it covers is not known, so only the log and the id are compared.
        purged
    } else {
        snapshot::read(dir, keys)?
            .and_then(|stored| stored.last)
            .map(|id| id.index)
    };
    // The frames open over a hole; the member that reads them does not.
    if !matches!(report.startup, Startup::Refuse(_))
        && let (Some(first), Some(next)) = (report.segments.first(), next)
        && let Some((needed, found)) =
            missing_entries(dir, (Index::new(first.id), next), purged, snapshot, &gaps)?
    {
        report.startup = Startup::Refuse(Corruption {
            kind: CorruptionKind::EntriesMissing {
                first: needed.get(),
                last: found.get() - 1,
            },
            site: CorruptionSite {
                shard: Some(label.to_owned()),
                segment: Some(first.id),
                position: Some(0),
            },
        });
    }
    if copy.is_some() && durable_mark::left_poisoned(dir)? {
        report.actions = vec![Action::ReplaceCopy];
        if report.startup == Startup::Clean {
            report.startup = Startup::Repair;
        }
    }
    Ok(report)
}

/// Decode the records within `query.around` of `query.offset` in a Raft
/// `.frames` shard using [`crate::segment::frame::FrameReader`] (#4040).
///
/// Sealed frames read without a key have their headers and ciphertext
/// checksums verified and are returned with `RecordView::sealed == true` so
/// the caller can report exactly which offsets cannot be shown without the key.
pub(super) fn read_records(
    dir: &Path,
    query: &super::RecordsQuery,
    config: &LogConfig,
) -> Result<super::RecordsReport> {
    use super::records::{MAX_AROUND, MAX_AROUND_WITH_PAYLOAD};
    use super::{OffsetStatus, RecordsReport, Seek};

    let label = super::label_of(dir);
    let around = query.around.min(if query.payload {
        MAX_AROUND_WITH_PAYLOAD
    } else {
        MAX_AROUND
    });
    let shard = inspect(dir, &label, config)?;
    let default_seek = |segment| Seek {
        segment,
        position: crate::segment::frame::FRAME_SEGMENT_HEADER_LEN,
        via_index: false,
    };
    if shard.segments.is_empty() {
        return Ok(RecordsReport {
            log_start: None,
            log_end: None,
            records: Vec::new(),
            stop: None,
            offset: OffsetStatus::Empty,
            seek: default_seek(0),
            startup: shard.startup,
            actions: shard.actions,
        });
    }

    let log_start = shard.segments[0].base_offset;
    let lo = query
        .offset
        .saturating_sub(around)
        .max(log_start.unwrap_or(0));
    let hi = query.offset.saturating_add(around);
    let first = if log_start.is_none() {
        0
    } else {
        shard
            .segments
            .iter()
            .rposition(|segment| segment.base_offset.is_some_and(|base| base <= lo))
            .unwrap_or(0)
    };

    let newest = shard.segments.last().map_or(0, |segment| segment.id);
    let paths = frame_log::live_segment_paths(dir, &label, &FrameStoreConfig::from(config).frames)?;
    let keyring = config.keyring();
    let mut walk = FrameWalk {
        dir,
        label: &label,
        actions: &shard.actions,
        paths: &paths,
        newest,
        keep: true,
        payload: query.payload,
        lo,
        hi,
        keys: keyring.as_deref(),
        records: Vec::new(),
        expected: None,
        stop: None,
        window_done: false,
        seek: None,
    };
    for segment in &shard.segments[first..] {
        walk.segment(segment.id, segment.base_offset)?;
        if walk.stop.is_some() || walk.window_done {
            break;
        }
    }
    let log_end = (walk.stop.is_none() && !walk.window_done)
        .then(|| walk.expected.or(log_start).unwrap_or(0));
    let offset = if walk
        .records
        .iter()
        .any(|record| record.offset == query.offset)
    {
        OffsetStatus::Found
    } else if let Some(start) = log_start.filter(|start| query.offset < *start) {
        OffsetStatus::BelowStart { log_start: start }
    } else if let Some(end) = log_end.filter(|end| query.offset >= *end) {
        OffsetStatus::PastTail { log_end: end }
    } else if walk.stop.is_some() {
        OffsetStatus::Unreached
    } else {
        OffsetStatus::Missing
    };

    Ok(RecordsReport {
        log_start,
        log_end,
        records: walk.records,
        stop: walk.stop,
        offset,
        seek: walk
            .seek
            .unwrap_or_else(|| default_seek(shard.segments[first].id)),
        startup: shard.startup,
        actions: shard.actions,
    })
}

/// The first frame that does not verify, reading a Raft `.frames` shard from
/// its start. `None` when every frame does.
pub(super) fn first_damage(dir: &Path, config: &LogConfig) -> Result<Option<super::Stop>> {
    let label = super::label_of(dir);
    let shard = inspect(dir, &label, config)?;
    let newest = shard.segments.last().map_or(0, |segment| segment.id);
    let paths = frame_log::live_segment_paths(dir, &label, &FrameStoreConfig::from(config).frames)?;
    let keyring = config.keyring();
    let mut walk = FrameWalk {
        dir,
        label: &label,
        actions: &shard.actions,
        paths: &paths,
        newest,
        keep: false,
        payload: false,
        lo: 0,
        hi: u64::MAX,
        keys: keyring.as_deref(),
        records: Vec::new(),
        expected: None,
        stop: None,
        window_done: false,
        seek: None,
    };
    for segment in &shard.segments {
        walk.segment(segment.id, segment.base_offset)?;
        if walk.stop.is_some() {
            break;
        }
    }
    Ok(walk.stop)
}

struct FrameWalk<'a> {
    dir: &'a Path,
    label: &'a str,
    actions: &'a [Action],
    paths: &'a std::collections::HashMap<u64, std::path::PathBuf>,
    newest: crate::log::SegmentId,
    keep: bool,
    payload: bool,
    lo: crate::log::Offset,
    hi: crate::log::Offset,
    keys: Option<&'a crate::encryption::OpenKeyring>,
    records: Vec<super::RecordView>,
    expected: Option<crate::log::Offset>,
    stop: Option<super::Stop>,
    window_done: bool,
    seek: Option<super::Seek>,
}

impl FrameWalk<'_> {
    fn segment(
        &mut self,
        id: crate::log::SegmentId,
        base_offset: Option<crate::log::Offset>,
    ) -> Result<()> {
        use crate::segment::frame::index::FrameIndex;
        use crate::segment::frame::reader::{FrameReader, InspectedFrame};

        if self.expected.is_some_and(|expected| expected > self.hi) {
            self.window_done = true;
            return Ok(());
        }
        let path = self
            .paths
            .get(&id)
            .cloned()
            .unwrap_or_else(|| frame_log::segment_path(self.dir, Index::new(id)));
        let opened = match self.keys {
            Some(keys) => FrameReader::open_with(&path, id, self.label, Some(keys)),
            None => FrameReader::open_headers(&path, id, self.label),
        };
        let reader = match opened {
            Ok(reader) => reader,
            Err(StorageError::Corruption(detail)) => {
                self.stop = Some(super::Stop {
                    segment: id,
                    position: 0,
                    expected_offset: self.expected.or(base_offset).unwrap_or(0),
                    cause: detail.kind,
                    tail: false,
                });
                return Ok(());
            }
            Err(err) => return Err(err),
        };

        let is_first = self.seek.is_none();
        let seek_offset = (self.keep && is_first).then_some(self.lo);
        let index = if seek_offset.is_some() {
            let idx_path = path.with_extension("fidx");
            let valid_end = std::fs::metadata(&path).ok().map_or(0, |m| m.len());
            FrameIndex::load(&idx_path, reader.header(), valid_end)
        } else {
            None
        };
        let mut cur_expected = self.expected.unwrap_or(reader.header().base_offset);
        let mut stop: Option<super::Stop> = None;
        let mut window_done = false;
        let actions = self.actions;
        let newest = self.newest;
        let keep = self.keep;
        let want_payload = self.payload;
        let lo = self.lo;
        let hi = self.hi;
        let records = &mut self.records;

        let (start_pos, via_index) =
            reader.inspect_from(index.as_ref(), seek_offset, |position, result| {
                let inspected = match result {
                    Ok(inspected) => inspected,
                    Err((offset_hint, detail)) => {
                        let unfinished =
                            id == newest && matches!(detail.kind, CorruptionKind::Truncated { .. });
                        stop = Some(super::Stop {
                            segment: id,
                            position,
                            expected_offset: offset_hint.unwrap_or(cur_expected),
                            cause: detail.kind,
                            tail: unfinished || super::records::startup_cuts(actions, id, position),
                        });
                        return false;
                    }
                };
                let header = match &inspected {
                    InspectedFrame::Decoded { header, .. } | InspectedFrame::Sealed { header } => {
                        *header
                    }
                };
                if header.base_offset > hi {
                    window_done = true;
                    cur_expected = header.base_offset;
                    return false;
                }
                let next_offset = header.next_offset().unwrap_or(header.base_offset);
                cur_expected = next_offset;
                if !keep {
                    return true;
                }
                match inspected {
                    InspectedFrame::Decoded { header, frame } => {
                        push_decoded_frame(
                            records,
                            id,
                            position,
                            &header,
                            &frame,
                            lo,
                            hi,
                            want_payload,
                        );
                    }
                    InspectedFrame::Sealed { header } => {
                        push_sealed_frame(records, id, position, &header, lo, hi);
                    }
                }
                true
            })?;

        if self.seek.is_none() {
            self.seek = Some(super::Seek {
                segment: id,
                position: start_pos,
                via_index,
            });
        }
        self.expected = Some(cur_expected);
        self.stop = stop;
        self.window_done = window_done;
        Ok(())
    }
}

fn frame_record_mark(
    kind: crate::segment::frame::FrameKind,
    count: u32,
    index_in_frame: usize,
) -> crate::log::RecordMark {
    use crate::log::{ProducerBatch, RecordMark};
    use crate::segment::frame::FrameKind;

    match kind {
        FrameKind::Data { producer: None } | FrameKind::Cache => RecordMark::None,
        FrameKind::Data {
            producer: Some(tag),
        } => {
            if index_in_frame == 0 {
                RecordMark::Opens(ProducerBatch {
                    producer_id: tag.producer_id,
                    sequence: tag.first_sequence,
                    len: count,
                })
            } else {
                RecordMark::Continues
            }
        }
        FrameKind::Commit => RecordMark::Commit,
        FrameKind::Trim { floor } => RecordMark::Trim { floor },
        FrameKind::Membership => RecordMark::Membership,
        FrameKind::Group => RecordMark::Group,
        FrameKind::OffsetRule => RecordMark::OffsetRule,
        FrameKind::Blank | FrameKind::Refused { .. } => RecordMark::GenerationStart,
    }
}

#[allow(clippy::too_many_arguments)]
fn push_decoded_frame(
    out: &mut Vec<super::RecordView>,
    segment: crate::log::SegmentId,
    position: u64,
    header: &crate::segment::frame::FrameHeader,
    frame: &crate::segment::frame::Frame,
    lo: crate::log::Offset,
    hi: crate::log::Offset,
    want_payload: bool,
) {
    use super::records::PAYLOAD_PREVIEW_BYTES;
    use crate::segment::frame::FrameBody;

    if header.count > 0 {
        for (idx, record) in frame.records().iter().enumerate() {
            let offset = header.base_offset + idx as u64;
            if offset < lo || offset > hi {
                continue;
            }
            out.push(super::RecordView {
                segment,
                position,
                offset,
                timestamp_micros: record.timestamp_micros,
                mark: frame_record_mark(header.kind, header.count, idx),
                payload_len: record.payload.len() as u64,
                checksum: header.checksum(),
                publisher: record.publisher.as_deref().map(<[u8]>::to_vec),
                headers_len: record.headers.as_ref().map(|block| block.len() as u64),
                payload: want_payload.then(|| {
                    let keep = record.payload.len().min(PAYLOAD_PREVIEW_BYTES);
                    record.payload[..keep].to_vec()
                }),
                sealed: false,
            });
        }
    } else if (lo..=hi).contains(&header.base_offset) {
        let opaque = match &frame.body {
            FrameBody::Opaque(bytes) => bytes.as_ref(),
            _ => &[],
        };
        out.push(super::RecordView {
            segment,
            position,
            offset: header.base_offset,
            timestamp_micros: 0,
            mark: frame_record_mark(header.kind, 0, 0),
            payload_len: opaque.len() as u64,
            checksum: header.checksum(),
            publisher: None,
            headers_len: None,
            payload: want_payload.then(|| {
                let keep = opaque.len().min(PAYLOAD_PREVIEW_BYTES);
                opaque[..keep].to_vec()
            }),
            sealed: false,
        });
    }
}

fn push_sealed_frame(
    out: &mut Vec<super::RecordView>,
    segment: crate::log::SegmentId,
    position: u64,
    header: &crate::segment::frame::FrameHeader,
    lo: crate::log::Offset,
    hi: crate::log::Offset,
) {
    if header.count > 0 {
        for idx in 0..header.count {
            let offset = header.base_offset + u64::from(idx);
            if offset < lo || offset > hi {
                continue;
            }
            out.push(super::RecordView {
                segment,
                position,
                offset,
                timestamp_micros: 0,
                mark: frame_record_mark(header.kind, header.count, idx as usize),
                payload_len: 0,
                checksum: header.checksum(),
                publisher: None,
                headers_len: None,
                payload: None,
                sealed: true,
            });
        }
    } else if (lo..=hi).contains(&header.base_offset) {
        out.push(super::RecordView {
            segment,
            position,
            offset: header.base_offset,
            timestamp_micros: 0,
            mark: frame_record_mark(header.kind, 0, 0),
            payload_len: 0,
            checksum: header.checksum(),
            publisher: None,
            headers_len: None,
            payload: None,
            sealed: true,
        });
    }
}

#[cfg(test)]
mod tests;
