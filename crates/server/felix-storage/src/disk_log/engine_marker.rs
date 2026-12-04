//! Which engine writes a shard directory.
//!
//! A Raft member and the hybrid engine lay the same segments out
//! differently: a Raft log holds entries no majority agreed on above its
//! commit index, and the hybrid reads everything flushed as its own. So a
//! directory one engine wrote must never be opened by the other. Nothing in
//! the segments says which wrote them, hence this file.
//!
//! Only Raft writes one. A directory with segments and no marker is the
//! hybrid's, which is every directory from before the marker existed. A
//! directory the hybrid wrote becomes a Raft log only through the switch,
//! whose marker also names the base the member started from.

use std::io::Write;
use std::path::{Path, PathBuf};

use crate::error::{Result, StorageError};

use super::recovery::discover_segment_ids;

const FILE_NAME: &str = "engine";
const RAFT: &[u8] = b"raft\n";

/// Mark `dir` as a Raft member's log, creating it if it is not there.
///
/// Call before the log is opened for the first time. The marker is durable
/// when this returns, so no entry is ever written to an unmarked directory.
/// Refused when the directory already holds segments without a marker: the
/// hybrid engine wrote those.
///
/// The marker is written under the directory's lock, so it is refused with
/// [`std::io::ErrorKind::ResourceBusy`] while another log has an unmarked
/// directory open. A directory already marked is left as it is, open or not.
pub fn claim_for_raft(dir: &Path, label: &str) -> Result<()> {
    crate::fs::create_dir_all(dir).map_err(StorageError::Io)?;
    if marked_raft(dir, label)? {
        return refuse_record_raft_log(dir);
    }
    let lock = super::dir_lock::DirLock::take(dir).map_err(StorageError::Io)?;
    claim_for_raft_holding(dir, label, &lock)
}

/// [`claim_for_raft`], for a caller that holds `dir`'s lock.
pub(crate) fn claim_for_raft_holding(
    dir: &Path,
    label: &str,
    _held: &super::dir_lock::DirLock,
) -> Result<()> {
    if marked_raft(dir, label)? {
        return refuse_record_raft_log(dir);
    }
    if !discover_segment_ids(dir)?.is_empty() {
        return Err(refused(format!(
            "{label}: {} holds a log the hybrid engine wrote, and this broker runs the shard on \
             Raft; one shard's brokers must all run the same engine",
            dir.display()
        )));
    }
    write(dir, RAFT)
}

/// Refuse `dir` when a build that kept Raft logs as records wrote it
/// (0.8.0-preview.2 and older): it holds record segments or a `replica`
/// file. This build reads a Raft copy's log from frames only, so it would
/// open that copy empty, with its vote and copy id kept and its records
/// gone. A directory the switch started passes: it keeps the hybrid's
/// records below its base on purpose, and no released build ran the switch.
pub(crate) fn refuse_record_raft_log(dir: &Path) -> Result<()> {
    let label = dir.display().to_string();
    if switched_base(dir, &label)?.is_some() {
        return Ok(());
    }
    let segments = match discover_segment_ids(dir) {
        Ok(ids) => !ids.is_empty(),
        Err(StorageError::Io(err)) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(());
        }
        Err(err) => return Err(err),
    };
    if !segments && !crate::fs::try_exists(super::replica_state::path_in(dir))? {
        return Ok(());
    }
    Err(refused(format!(
        "{label}: holds record segments or a `replica` file, which only the hybrid engine and \
         Raft copies written by 0.8.0-preview.2 or older leave. This build reads a Raft log \
         from frame segments only and would open this one empty, so it refuses. There is no \
         in-place upgrade: run the release that wrote the directory, or move the data \
         directory aside and start this build on an empty one (see \"Upgrading from \
         0.8.0-preview.2\" in docs/durable-storage.md)"
    )))
}

/// Mark `dir`, which the hybrid wrote, as a Raft member's log that starts
/// after the switch's base: generation `generation` at offset `offset`.
///
/// The caller has already written everything the member opens on (the
/// purged id, the snapshot, the vote floor), so a marked directory is a
/// started member and an unmarked one is redone from the start. The base
/// is kept so a second start from another base is refused.
#[cfg(feature = "raft")]
pub(super) fn mark_switched(dir: &Path, generation: u64, offset: u64) -> Result<()> {
    let mut bytes = RAFT.to_vec();
    bytes.extend_from_slice(format!("base {generation} {offset}\n").as_bytes());
    write(dir, &bytes)
}

/// The base a switched directory's member started from, as
/// [`mark_switched`] wrote it: `None` for a directory not marked, or marked
/// by [`claim_for_raft`].
pub fn switched_base(dir: &Path, label: &str) -> Result<Option<(u64, u64)>> {
    Ok(read_marker(dir, label)?.flatten())
}

fn write(dir: &Path, bytes: &[u8]) -> Result<()> {
    let path = path_in(dir);
    let temporary = path.with_extension("tmp");
    {
        let mut file = crate::fs::File::create(&temporary).map_err(StorageError::Io)?;
        file.write_all(bytes).map_err(StorageError::Io)?;
        crate::io::sync_all(&file)?;
    }
    crate::fs::rename(&temporary, &path).map_err(StorageError::Io)?;
    crate::io::sync_dir(dir).map_err(StorageError::Io)?;
    Ok(())
}

/// Whether [`claim_for_raft`] has marked `dir`.
pub fn claimed_for_raft(dir: &Path, label: &str) -> Result<bool> {
    marked_raft(dir, label)
}

/// Whether `path` is `dir`'s marker or the temporary it is written through.
/// Neither is a record, so a directory holding only these holds no log.
#[cfg(feature = "raft")]
pub(crate) fn is_marker(dir: &Path, path: &Path) -> bool {
    let marker = path_in(dir);
    path == marker || path == marker.with_extension("tmp")
}

/// Whether `dir` holds a segment.
#[cfg(feature = "raft")]
pub(crate) fn holds_segments(dir: &Path) -> Result<bool> {
    match discover_segment_ids(dir) {
        Ok(ids) if !ids.is_empty() => return Ok(true),
        Ok(_) => {}
        Err(StorageError::Io(err)) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(false);
        }
        Err(err) => return Err(err),
    }
    // A Raft group's frame log is a log too.
    for entry in crate::fs::read_dir(dir)? {
        if let Some(name) = entry?.file_name().to_str()
            && crate::segment::frame::parse_frame_segment_file_name(name).is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Refuse to open `dir` as a hybrid log when a Raft member wrote it.
pub(super) fn refuse_raft_directory(dir: &Path, label: &str) -> Result<()> {
    if marked_raft(dir, label)? {
        return Err(refused(format!(
            "{label}: {} holds a Raft member's log, and this broker runs the shard on the \
             hybrid engine; one shard's brokers must all run the same engine",
            dir.display()
        )));
    }
    Ok(())
}

fn marked_raft(dir: &Path, label: &str) -> Result<bool> {
    Ok(read_marker(dir, label)?.is_some())
}

/// `None` with no marker, `Some(None)` for a Raft log claimed empty, and
/// `Some(Some(base))` for one switched from the hybrid at `base`.
pub(super) fn read_marker(dir: &Path, label: &str) -> Result<Option<Option<(u64, u64)>>> {
    let bytes = match crate::fs::read(path_in(dir)) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(StorageError::Io(err)),
    };
    if bytes == RAFT {
        return Ok(Some(None));
    }
    if let Some(base) = bytes.strip_prefix(RAFT).and_then(parse_base) {
        return Ok(Some(Some(base)));
    }
    // Written by a build that knows an engine this one does not.
    Err(refused(format!(
        "{label}: {} names an engine this build does not know: {:?}",
        path_in(dir).display(),
        String::from_utf8_lossy(&bytes)
    )))
}

fn parse_base(line: &[u8]) -> Option<(u64, u64)> {
    let line = std::str::from_utf8(line).ok()?.strip_suffix('\n')?;
    let mut words = line.strip_prefix("base ")?.split(' ');
    let generation = words.next()?.parse().ok()?;
    let offset = words.next()?.parse().ok()?;
    (words.next().is_none() && generation != 0).then_some((generation, offset))
}

fn refused(why: String) -> StorageError {
    StorageError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, why))
}

fn path_in(dir: &Path) -> PathBuf {
    dir.join(FILE_NAME)
}

#[cfg(test)]
mod tests;
