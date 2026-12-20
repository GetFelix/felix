//! Copying a closed frame log into a new directory, byte for byte.
//!
//! Every frame segment is copied whole, so each entry keeps its frame bytes,
//! its base offset and the generation that wrote it, and the destination
//! opens to exactly what the source would. Every other file an open reads
//! comes with it: the purged id, the re-form epochs, the adopted-base mark,
//! the reservation, the vote, the commit id, the snapshot, the carried floor,
//! the forgotten batches and the keyring they are sealed under. The copy id
//! and the start and rotation markers stay with the source: they belong to a copy, not to its log. Sparse
//! indexes are rebuilt at open, so they are not copied.
//!
//! The copy is built in a sibling directory and renamed into place only once
//! every file and that directory are synced, so a power cut leaves the
//! destination complete or absent. The source is a closed store
//! ([`ClosedFrameLog`]): a log written during the copy could be read part
//! old and part new. A close stops every clone of the store and waits for
//! a write already under way, such as a purge's segment removal.

use std::io;
use std::path::{Path, PathBuf};

use crate::encryption::KeyringSource;
use crate::encryption::census::Change;
use crate::raft_log::FrameStore;
use crate::segment::frame::parse_frame_segment_file_name;

/// The suffix of the directory a copy is built in.
const BUILDING: &str = crate::encryption::census::FRAME_COPY_SUFFIX;

/// A frame log whose store was closed, synced, so nothing writes it while
/// a copy reads it.
pub(crate) struct ClosedFrameLog {
    dir: PathBuf,
}

impl ClosedFrameLog {
    /// Close `store`, taken by value so the caller gives up its handle.
    pub(crate) async fn close(store: FrameStore) -> crate::Result<Self> {
        store.close().await?;
        Ok(Self {
            dir: store.dir().to_path_buf(),
        })
    }

    /// The log in `dir`, which no store has open, for a test.
    #[cfg(test)]
    pub(crate) fn closed_in(dir: &Path) -> Self {
        Self {
            dir: dir.to_path_buf(),
        }
    }
}

/// Copy the closed frame log `source` to `dest`, which must not exist.
/// A directory an earlier, interrupted copy to `dest` left is removed first.
/// `step` runs after each write that a power cut could split from the next,
/// for the crash tests.
///
/// With `keyrings`, the source's slot lock is held for the whole copy, so a
/// rewrap at rest never lands between the segments and the keyring.
pub(crate) fn copy_frame_log(
    source: &ClosedFrameLog,
    dest: &Path,
    keyrings: Option<&KeyringSource>,
    step: &dyn Fn() -> io::Result<()>,
) -> io::Result<()> {
    let slot = keyrings.map(|keyrings| keyrings.slot(&source.dir));
    let _held = slot.as_ref().map(|slot| slot.lock());
    if crate::fs::try_exists(dest)? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{}: a log copy never replaces a directory", dest.display()),
        ));
    }
    let parent = parent_of(dest)?;
    let building = building_dir(dest)?;
    if crate::fs::try_exists(&building)? {
        crate::fs::remove_dir_all(&building)?;
        step()?;
        crate::io::sync_dir(parent)?;
    }
    let source = &source.dir;
    let names = log_files(source)?;
    crate::fs::create_dir_all(&building)?;
    for name in &names {
        // A keyring copied here may be wrapped to a version its source has
        // since been rewrapped off, after a census walk passed this
        // directory: recorded so the census reads it again.
        let _change = (name == crate::encryption::KEYRING_FILE).then(|| Change::begin([&building]));
        let bytes = crate::fs::read(source.join(name))?;
        let mut file = crate::fs::File::create(building.join(name))?;
        io::Write::write_all(&mut file, &bytes)?;
        // Before the rename, which can reach the disk before the data does.
        crate::io::sync_all(&file)?;
        step()?;
    }
    // The files' entries, or the rename could publish an empty directory.
    crate::io::sync_dir(&building)?;
    step()?;
    crate::encryption::census::rename_dir(&building, dest)?;
    step()?;
    crate::io::sync_dir(parent)
}

/// The files of `dir`'s log that a copy carries, sorted.
fn log_files(dir: &Path) -> io::Result<Vec<String>> {
    let carried = [
        super::purged::FILE_NAME,
        crate::raft_copy::epoch_file::FILE_NAME,
        super::adopted::FILE_NAME,
        super::reserved::FILE_NAME,
        crate::disk_log::ballot_file_name(),
        super::frame_store::COMMITTED_FILE,
        super::snapshot::FILE_NAME,
        crate::disk_log::carried_floor::FILE_NAME,
        crate::disk_log::forgotten_file_name(),
        // The segments, the snapshot and the floor open only under it.
        crate::encryption::KEYRING_FILE,
    ];
    let mut names = Vec::new();
    for entry in crate::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if parse_frame_segment_file_name(name).is_some() || carried.contains(&name) {
            names.push(name.to_owned());
        }
    }
    names.sort();
    Ok(names)
}

fn parent_of(dest: &Path) -> io::Result<&Path> {
    dest.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{}: a log copy needs a parent directory", dest.display()),
            )
        })
}

fn building_dir(dest: &Path) -> io::Result<PathBuf> {
    let name = dest
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{}: a log copy needs a named directory", dest.display()),
            )
        })?;
    Ok(parent_of(dest)?.join(format!(".{name}{BUILDING}")))
}

#[cfg(test)]
mod tests;
