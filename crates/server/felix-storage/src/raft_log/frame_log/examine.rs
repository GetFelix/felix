//! What an open of a Raft log would find, without changing a file.
//!
//! The same checks as [`FrameLog::open_with_gaps`] in the same order, plus a
//! full read of every sealed segment, for `felix-broker inspect segments`.
//! A test holds the two to the same verdict.

use super::*;
use crate::disk_log::inspect::{
    Action, Damage, IndexState, SegmentReport, ShardReport, Startup, compare_entries,
};
use crate::segment::frame::SEALED_FORMAT_VERSION;
use crate::segment::scan::TornTail;

/// A live segment: where it is, and the index its name gives.
struct Live {
    path: PathBuf,
    first: Index,
}

/// Report on the log in `dir`, whose re-form epochs are `gaps`, and the
/// index after its last entry when it can be read that far.
///
/// A sealed segment has its headers, their order and the checksums over its
/// stored bytes checked. That needs no key and does not show that the bodies
/// open, so [`ShardReport::unchecked`] names it.
///
/// # Errors
/// When a file cannot be read, or when an open would refuse the log for a
/// reason other than corruption.
pub(crate) fn examine(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    gaps: Vec<EpochGap>,
) -> Result<(ShardReport, Option<Index>)> {
    let mark = mark::load(dir);
    let mut epochs = Epochs {
        known: Vec::new(),
        gaps,
    };
    let mut report = ShardReport {
        segments: Vec::new(),
        durable_mark: mark.map(|mark| (mark.segment, mark.synced_bytes)),
        startup: Startup::Clean,
        actions: Vec::new(),
        unchecked: Vec::new(),
    };
    let live = live_segments(dir, label, config, &mut report.actions)?;
    let Some((active, sealed)) = live.split_last() else {
        report.actions.push(Action::CreateFirstSegment);
        return Ok((report, None));
    };

    let mut refused = None;
    let mut expected: Option<(Index, Offset)> = None;
    let mut rule: Option<bool> = None;
    for segment in sealed {
        let (view, found) = examine_sealed(dir, label, config, segment, &mut report.actions)?;
        report.segments.push(view);
        let checked = found.and_then(|(header, tail)| {
            resolve_at(&mut epochs, expected)?;
            follows(label, segment.first, &header, expected, &epochs.known)?;
            follows_rule(label, segment.first, &header, rule)?;
            expected = Some((tail.index.next(), derived(&tail)?));
            rule = Some(switched_after(&tail));
            Ok(())
        });
        note(&mut refused, checked)?;
    }

    let repair = TailRepair {
        checksum_tail: config.repair_checksum_tail,
        unsynced_from: mark::unsynced_from(mark, active.first),
    };
    let scan = scan_at(&active.path, label, config, active.first, repair);
    let next = scan.as_ref().ok().map(|scan| match &scan.last_header {
        Some(last) => last.index.next(),
        None => active.first,
    });
    report
        .segments
        .push(view_of(dir, active, scan.as_ref().map_err(as_corruption))?);
    let checked = scan.and_then(|scan| {
        resolve_at(&mut epochs, expected)?;
        follows(label, active.first, &scan.header, expected, &epochs.known)?;
        follows_rule(label, active.first, &scan.header, rule)?;
        underived(label, active.first, &scan)?;
        Ok(scan.torn_tail)
    });
    let torn: Option<Option<TornTail>> = note(&mut refused, checked)?;
    report.unchecked = report
        .segments
        .iter()
        .filter(|segment| segment.version == Some(SEALED_FORMAT_VERSION))
        .filter_map(|segment| {
            let path = segment_path(dir, Index::new(segment.id));
            Some(path.file_name()?.to_string_lossy().into_owned())
        })
        .collect();
    match refused {
        Some(detail) => report.startup = Startup::Refuse(detail),
        None => {
            if let Some(tail) = torn.flatten() {
                report.actions.push(Action::TruncateTail {
                    segment: active.first.get(),
                    position: tail.position,
                    discarded_bytes: tail.discarded_bytes,
                    cause: tail.cause,
                });
            }
            let repairs = report.actions.iter().any(|action| {
                matches!(
                    action,
                    Action::RemoveSegment { .. } | Action::TruncateTail { .. }
                )
            });
            if repairs {
                report.startup = Startup::Repair;
            }
        }
    }
    Ok((report, next))
}

/// The segments an open settles on: the live ones without a newest it never
/// finished creating, then a provisional one it would give a live name.
fn live_segments(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    actions: &mut Vec<Action>,
) -> Result<Vec<Live>> {
    let mut live: Vec<Live> = segment_firsts(dir)?
        .into_iter()
        .map(|first| Live {
            path: segment_path(dir, first),
            first,
        })
        .collect();
    if let Some(newest) = live.last().map(|live| live.first)
        && unfinished(dir, newest)?
    {
        live.pop();
        actions.push(Action::RemoveSegment {
            segment: newest.get(),
            reason: "no whole header, its creation never finished",
        });
    }
    let provisional = provisional_files(dir)?;
    let newest = live.last().map(|live| live.first);
    if let Some((path, header)) = adoptable(dir, label, config, &provisional, newest)? {
        live.push(Live {
            path,
            first: header.first_index,
        });
    }
    Ok(live)
}

/// The index and generation of each entry of the segments at `firsts` that
/// ends at offset `point`: at most one with records, then blanks. The newest
/// segment ends where an open would cut it.
pub(crate) fn entries_ending_at(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    firsts: &[Index],
    point: Offset,
) -> Result<Vec<(Index, u64)>> {
    let live = live_segments(dir, label, config, &mut Vec::new())?;
    let mut entries = Vec::new();
    for (at, segment) in live.iter().enumerate() {
        let first = segment.first;
        if !firsts.contains(&first) {
            continue;
        }
        let repair = if at + 1 == live.len() {
            TailRepair {
                checksum_tail: config.repair_checksum_tail,
                unsynced_from: mark::unsynced_from(mark::load(dir), first),
            }
        } else {
            TailRepair::default()
        };
        let scan = scan_at(&segment.path, label, config, first, repair)?;
        let end = scan.valid_bytes;
        let reader = FrameReader::open_headers(&segment.path, first.get(), label)?;
        let mut indexes = Vec::new();
        let last = Index::new(u64::MAX);
        reader.index_bases(&scan.index, first, last, end, |index, _, next| {
            if next == Some(point) {
                indexes.push(index);
            }
        })?;
        for index in indexes {
            if let Some(frame) = reader.header_at_index(&scan.index, index, end)? {
                entries.push((index, frame.generation));
            }
        }
    }
    Ok(entries)
}

/// Keep the first corruption, which is where the open stops. Any other error
/// ends the examination.
fn note<T>(refused: &mut Option<Corruption>, checked: Result<T>) -> Result<Option<T>> {
    match checked {
        Ok(found) => Ok(Some(found)),
        // The open stops at the first refusal; what follows it is only
        // reported per segment.
        Err(_) if refused.is_some() => Ok(None),
        Err(StorageError::Corruption(detail)) => {
            *refused = Some(detail);
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

/// A sealed segment read in full, and what the open, which may check only
/// its tail, takes from it.
#[allow(clippy::type_complexity)]
fn examine_sealed(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    segment: &Live,
    actions: &mut Vec<Action>,
) -> Result<(SegmentReport, Result<(FrameSegmentHeader, FrameHeader)>)> {
    let first = segment.first;
    let scan = scan_at(&segment.path, label, config, first, TailRepair::default());
    let view = view_of(dir, segment, scan.as_ref().map_err(as_corruption))?;
    if !config.verify_all
        && let Some(found) = tail_only(dir, label, config, segment)?
    {
        return Ok((view, Ok(found)));
    }
    let found = scan.and_then(|scan| {
        underived(label, first, &scan)?;
        if let Some(tail) = scan.torn_tail {
            return Err(corrupt(label, first, tail.position, tail.cause));
        }
        let truncated = CorruptionKind::Truncated {
            needed: 1,
            available: 0,
        };
        let last = scan
            .last_header
            .ok_or_else(|| corrupt(label, first, scan.valid_bytes, truncated))?;
        Ok((scan.header, last))
    });
    if found.is_ok() {
        actions.push(Action::RebuildIndex {
            segment: first.get(),
            reason: if config.verify_all {
                "verify-all-on-open walks every segment"
            } else {
                "missing, or does not match its segment"
            },
        });
    }
    Ok((view, found))
}

/// The header and last frame of a sealed segment whose index leads to a
/// sound tail: all an open checks of it unless told to check everything.
fn tail_only(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
    segment: &Live,
) -> Result<Option<(FrameSegmentHeader, FrameHeader)>> {
    let first = segment.first;
    let end = crate::fs::metadata(&segment.path)?.len();
    let opened = if config.keys.is_some() {
        config.reader(&segment.path, first, label)
    } else {
        FrameReader::open_headers(&segment.path, first.get(), label)
    };
    let reader = match opened {
        Ok(reader) => reader,
        // The full scan reports it.
        Err(StorageError::Corruption(_)) => return Ok(None),
        Err(err) => return Err(err),
    };
    let header = *reader.header();
    if header.first_index != first {
        return Ok(None);
    }
    let Some(index) = FrameIndex::load(&index_path(dir, first), &header, end) else {
        return Ok(None);
    };
    Ok(reader
        .check_tail(&index, end)?
        .map(|tail| (header, tail.last)))
}

fn scan_at(
    path: &Path,
    label: &str,
    config: &FrameLogConfig,
    first: Index,
    repair: TailRepair,
) -> Result<FrameScan> {
    let scan = scan_frames(path, first.get(), label, config.index_spacing_bytes, repair)?;
    // An open refuses a segment whose key its keyring lacks.
    if let Some(keys) = config.keyring() {
        scan.header
            .segment_key(Some(&keys))
            .map_err(|err| StorageError::Corruption(err.in_segment(label, first.get())))?;
    }
    Ok(scan)
}

/// The corruption in `err`, if that is what it is.
fn as_corruption(err: &StorageError) -> Option<Corruption> {
    match err {
        StorageError::Corruption(detail) => Some(detail.clone()),
        _ => None,
    }
}

fn view_of(
    dir: &Path,
    segment: &Live,
    scan: std::result::Result<&FrameScan, Option<Corruption>>,
) -> Result<SegmentReport> {
    let header = provisional_header(&segment.path)?;
    let mut view = SegmentReport {
        id: segment.first.get(),
        size_bytes: crate::fs::metadata(&segment.path)?.len(),
        base_offset: header.map(|header| header.base_offset),
        created_at_micros: header.map(|header| header.created_at_micros),
        version: header.map(|header| match header.seal {
            Some(_) => SEALED_FORMAT_VERSION,
            None => crate::segment::FORMAT_VERSION,
        }),
        records: None,
        next_offset: None,
        index: IndexState::Unknown,
        damage: None,
    };
    match scan {
        Ok(scan) => {
            view.records = Some(scan.record_count);
            // Not `scan.next_offset`, which leaves out the offset a last
            // entry with no record takes.
            view.next_offset = match &scan.last_header {
                Some(last) => last.next_offset(),
                None => Some(scan.header.base_offset),
            };
            let index = FrameIndex::load(
                &index_path(dir, segment.first),
                &scan.header,
                view.size_bytes,
            );
            view.index = match index {
                Some(index) => compare_entries(index.entries(), scan.index.entries()),
                None => IndexState::Missing,
            };
            view.damage = scan.torn_tail.as_ref().map(|tail| Damage {
                position: tail.position,
                cause: tail.cause.clone(),
                tail: true,
            });
        }
        Err(Some(detail)) => {
            view.damage = Some(Damage {
                position: detail.site.position.unwrap_or(0),
                cause: detail.kind,
                tail: false,
            });
        }
        // The caller returns the error itself.
        Err(None) => {}
    }
    Ok(view)
}

/// The on-disk path of every live segment (including an adoptable provisional
/// segment that recovery would adopt on open), keyed by segment `first_index`.
pub(crate) fn live_segment_paths(
    dir: &Path,
    label: &str,
    config: &FrameLogConfig,
) -> Result<std::collections::HashMap<u64, PathBuf>> {
    Ok(live_segments(dir, label, config, &mut Vec::new())?
        .into_iter()
        .map(|segment| (segment.first.get(), segment.path))
        .collect())
}

#[cfg(test)]
mod tests;
