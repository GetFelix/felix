//! The syncs of each open log's directory: those running and whether one
//! failed. See [`super::sync_dir`]. A directory is tracked from its log's
//! open until that log is dropped and its syncs have finished. A directory
//! whose sync failed stays
//! failed after that, so a log opened there again in this process cannot
//! trust what the failure dropped, until the directory is removed or moved
//! aside ([`forget_under`]). So the map holds the open logs and the few
//! directories that failed.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

#[derive(Default)]
struct Syncs {
    next: u64,
    dirs: BTreeMap<PathBuf, Dir>,
}

struct Dir {
    /// The open log that tracks it, so an older one dropped late leaves it
    /// be. `None` once that log is gone and only the failure is kept.
    owner: Option<u64>,
    running: BTreeSet<u64>,
    failed: bool,
}

static SYNCS: LazyLock<(parking_lot::Mutex<Syncs>, parking_lot::Condvar)> =
    LazyLock::new(Default::default);

/// Tracks a directory's syncs until dropped. Held by the log that opened it.
#[derive(Debug)]
pub(crate) struct TrackedDir {
    dir: PathBuf,
    owner: u64,
}

impl Drop for TrackedDir {
    fn drop(&mut self) {
        let mut syncs = SYNCS.0.lock();
        if let Some(tracked) = syncs.dirs.get_mut(&self.dir)
            && tracked.owner == Some(self.owner)
        {
            tracked.owner = None;
            // Kept while a sync it started runs, so a log opened there
            // next still waits for it.
            if !tracked.failed && tracked.running.is_empty() {
                syncs.dirs.remove(&self.dir);
            }
        }
        // A sync waiting on this directory's others now returns as it is.
        SYNCS.1.notify_all();
    }
}

/// Track `dir` for a log that opens it. With `keep_failure` a failure seen
/// there earlier in this process still stands. Syncs an older log started
/// there and has not finished count as this log's, and so does a failure
/// while that log is still alive: a closed log's clones can still sync.
pub(super) fn track(dir: &Path, keep_failure: bool) -> TrackedDir {
    let mut syncs = SYNCS.0.lock();
    let owner = syncs.next;
    syncs.next += 1;
    let (running, failed) = match syncs.dirs.remove(dir) {
        Some(old) => {
            let failed = old.failed && (keep_failure || old.owner.is_some());
            (old.running, failed)
        }
        None => (BTreeSet::new(), false),
    };
    syncs.dirs.insert(
        dir.to_path_buf(),
        Dir {
            owner: Some(owner),
            running,
            failed,
        },
    );
    TrackedDir {
        dir: dir.to_path_buf(),
        owner,
    }
}

/// Forget `path` and every directory below it: it was removed or moved
/// aside, so what is made there next is a new directory.
pub(crate) fn forget_under(path: &Path) {
    let mut syncs = SYNCS.0.lock();
    let gone: Vec<PathBuf> = syncs
        .dirs
        .range(path.to_path_buf()..)
        .map(|(dir, _)| dir)
        .take_while(|dir| dir.starts_with(path))
        .cloned()
        .collect();
    if gone.is_empty() {
        return;
    }
    for dir in gone {
        syncs.dirs.remove(&dir);
    }
    SYNCS.1.notify_all();
}

/// A ticket for a sync of `dir` about to start, if an open log tracks it.
pub(super) fn started(dir: &Path) -> Option<(u64, u64)> {
    let mut syncs = SYNCS.0.lock();
    let id = syncs.next;
    let tracked = syncs.dirs.get_mut(dir)?;
    let owner = tracked.owner?;
    tracked.running.insert(id);
    syncs.next += 1;
    Some((owner, id))
}

/// `synced`, or a failure when another sync of `dir` failed. The outer
/// error is the open, which issued no sync.
pub(super) fn finished(
    dir: &Path,
    ticket: Option<(u64, u64)>,
    synced: io::Result<io::Result<()>>,
) -> io::Result<io::Result<()>> {
    #[cfg(test)]
    tests::park(dir);
    let Some((owner, id)) = ticket else {
        return synced;
    };
    let (syncs, done) = &*SYNCS;
    let mut syncs = syncs.lock();
    let end = syncs.next;
    let current = |syncs: &Syncs| syncs.dirs.get(dir).is_some_and(|d| d.owner == Some(owner));
    // Still listed unless the directory was forgotten, even when a log
    // opened there since: that log's syncs wait for this one.
    if let Some(tracked) = syncs.dirs.get_mut(dir)
        && tracked.running.remove(&id)
    {
        if matches!(synced, Ok(Err(_))) {
            tracked.failed = true;
        }
        if tracked.owner.is_none() && !tracked.failed && tracked.running.is_empty() {
            syncs.dirs.remove(dir);
        }
        done.notify_all();
    }
    // The directory is another log's now, or gone, and this sync does not
    // wait for that log's.
    if !current(&syncs) || !matches!(synced, Ok(Ok(()))) {
        return synced;
    }
    // Only the syncs that started before this one ended.
    while current(&syncs) && syncs.dirs[dir].running.range(..end).next().is_some() {
        done.wait(&mut syncs);
    }
    if current(&syncs) && syncs.dirs[dir].failed {
        return Ok(Err(io::Error::other(format!(
            "a sync of {} failed, so this one may have passed on what it dropped",
            dir.display()
        ))));
    }
    synced
}

/// Whether `dir` is tracked, for a test.
#[cfg(all(test, feature = "sim"))]
pub(crate) fn tracked(dir: &Path) -> bool {
    SYNCS.0.lock().dirs.contains_key(dir)
}

#[cfg(test)]
pub(crate) mod tests;
