//! The syncs of each log directory: those running and whether one failed.
//! See [`super::sync_dir`]. An entry stays until the directory is tracked
//! again, which is small: one per log directory opened by the process.

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

#[derive(Default)]
struct Syncs {
    next: u64,
    dirs: HashMap<PathBuf, Dir>,
}

#[derive(Default)]
struct Dir {
    running: BTreeSet<u64>,
    failed: bool,
}

static SYNCS: LazyLock<(parking_lot::Mutex<Syncs>, parking_lot::Condvar)> =
    LazyLock::new(Default::default);

pub(super) fn track(dir: &Path) {
    SYNCS
        .0
        .lock()
        .dirs
        .insert(dir.to_path_buf(), Dir::default());
}

/// A ticket for a sync of `dir` about to start, if `dir` is tracked.
pub(super) fn started(dir: &Path) -> Option<u64> {
    let mut syncs = SYNCS.0.lock();
    let id = syncs.next;
    let tracked = syncs.dirs.get_mut(dir)?;
    tracked.running.insert(id);
    syncs.next += 1;
    Some(id)
}

/// `synced`, or a failure when another sync of `dir` failed. The outer
/// error is the open, which issued no sync.
pub(super) fn finished(
    dir: &Path,
    ticket: Option<u64>,
    synced: io::Result<io::Result<()>>,
) -> io::Result<io::Result<()>> {
    let Some(id) = ticket else {
        return synced;
    };
    let (syncs, done) = &*SYNCS;
    let mut syncs = syncs.lock();
    let end = syncs.next;
    // Gone when the directory was tracked afresh by a log opened since.
    let Some(tracked) = syncs.dirs.get_mut(dir) else {
        return synced;
    };
    if !tracked.running.remove(&id) {
        return synced;
    }
    if matches!(synced, Ok(Err(_))) {
        tracked.failed = true;
    }
    done.notify_all();
    if !matches!(synced, Ok(Ok(()))) {
        return synced;
    }
    // Only the syncs that started before this one ended.
    while syncs
        .dirs
        .get(dir)
        .is_some_and(|t| t.running.range(..end).next().is_some())
    {
        done.wait(&mut syncs);
    }
    if syncs.dirs.get(dir).is_some_and(|t| t.failed) {
        return Ok(Err(io::Error::other(format!(
            "a sync of {} failed, so this one may have passed on what it dropped",
            dir.display()
        ))));
    }
    synced
}
