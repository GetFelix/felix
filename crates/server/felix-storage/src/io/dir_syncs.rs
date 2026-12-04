//! The syncs of each open log's directory: those running and whether one
//! failed. See [`super::sync_dir`]. A directory is tracked from its log's
//! open until every handle on that log is dropped and its syncs have
//! finished. A directory whose sync failed stays failed after that, so a log
//! opened there again in this process cannot trust what the failure
//! dropped, until the directory is removed or moved aside ([`forget_under`]).
//! So the map holds the live logs and the few directories that failed.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

#[derive(Default)]
struct Syncs {
    next: u64,
    /// By [`key`]: compared byte by byte, as a `Path` compared component by
    /// component would cost every commit file write thousands of
    /// instructions.
    dirs: BTreeMap<OsString, Dir>,
}

/// `dir` as the map's key: its bytes, normalized only when it has a
/// repeated or trailing separator or a `.` component, which no log's
/// directory has.
fn key(dir: &Path) -> Cow<'_, OsStr> {
    let bytes = dir.as_os_str().as_encoded_bytes();
    let mut plain =
        !(bytes.len() > 1 && bytes.ends_with(b"/")) && bytes != b"." && !bytes.starts_with(b"./");
    let mut at = 0;
    while plain && let Some(slash) = bytes[at..].iter().position(|&byte| byte == b'/') {
        let next = at + slash + 1;
        plain = match bytes.get(next) {
            Some(b'/') => false,
            Some(b'.') => !matches!(bytes.get(next + 1), None | Some(b'/')),
            _ => true,
        };
        at = next;
    }
    if plain {
        Cow::Borrowed(dir.as_os_str())
    } else {
        Cow::Owned(dir.components().collect::<PathBuf>().into_os_string())
    }
}

struct Dir {
    /// Its key, shared with the tickets of its syncs.
    key: Arc<OsStr>,
    /// The logs alive that opened it, closed or not: a closed log's clones
    /// can still sync it.
    handles: usize,
    /// Ascending: ids only grow, and one taken over from an older log is
    /// older than any this log starts.
    running: Vec<u64>,
    /// Syncs that passed and wait for the syncs they overlapped.
    waiting: usize,
    /// When it was first tracked, so a sync started before the directory
    /// was forgotten does not count toward a new one made there.
    epoch: u64,
    /// When a sync of it last failed, or `epoch`.
    failed_at: u64,
    /// Failures up to here do not fail a sync started since: the open of
    /// the log that cleared them took care of them.
    cleared: u64,
}

impl Dir {
    fn failed(&self) -> bool {
        self.failed_at > self.cleared
    }

    /// Take `id` off the running syncs; false if it was not there.
    fn stop(&mut self, id: u64) -> bool {
        match self.running.iter().position(|&running| running == id) {
            Some(at) => {
                self.running.remove(at);
                true
            }
            None => false,
        }
    }

    fn running_before(&self, end: u64) -> bool {
        self.running.first().is_some_and(|&first| first < end)
    }

    fn unused(&self) -> bool {
        self.handles == 0 && !self.failed() && self.running.is_empty() && self.waiting == 0
    }
}

static SYNCS: LazyLock<(parking_lot::Mutex<Syncs>, parking_lot::Condvar)> =
    LazyLock::new(Default::default);

/// Tracks a directory's syncs until dropped. Held by the log that opened it.
#[derive(Debug)]
pub(crate) struct TrackedDir {
    dir: Arc<OsStr>,
    epoch: u64,
}

impl Drop for TrackedDir {
    fn drop(&mut self) {
        let mut syncs = SYNCS.0.lock();
        if let Some(tracked) = syncs.dirs.get_mut(&*self.dir)
            && tracked.epoch == self.epoch
        {
            tracked.handles -= 1;
            // Kept while a sync runs, so a log opened there next still
            // waits for it.
            if tracked.unused() {
                syncs.dirs.remove(&*self.dir);
            }
        }
    }
}

/// Track `dir` for a log that opens it. With `keep_failure` a failure seen
/// there earlier in this process still stands; without it the log's open
/// took care of it. Either way, syncs that have not finished yet count, and
/// fail this log's syncs if they fail.
pub(super) fn track(dir: &Path, keep_failure: bool) -> TrackedDir {
    let mut syncs = SYNCS.0.lock();
    let seq = syncs.next;
    syncs.next += 1;
    let dir = key(dir).into_owned();
    let tracked = syncs.dirs.entry(dir.clone()).or_insert_with(|| Dir {
        key: Arc::from(dir),
        handles: 0,
        running: Vec::new(),
        waiting: 0,
        epoch: seq,
        failed_at: seq,
        cleared: seq,
    });
    tracked.handles += 1;
    if !keep_failure {
        tracked.cleared = tracked.failed_at;
    }
    TrackedDir {
        dir: Arc::clone(&tracked.key),
        epoch: tracked.epoch,
    }
}

std::thread_local! {
    /// Directories whose open is under way on this thread, with the failure
    /// it clears: `(dir, epoch, cleared)`. See [`track_opening`].
    static OPENING: std::cell::RefCell<Vec<(Arc<OsStr>, u64, u64)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Clears a failure for the syncs of the open that holds it, on its thread,
/// until [`Opening::succeeded`] clears it for every sync. Dropped first, as
/// when the open fails, the failure stands: a closed log's clone may still
/// sync the directory, and nothing has taken care of what the failure
/// dropped.
pub(crate) struct Opening {
    dir: Arc<OsStr>,
    epoch: u64,
    clears: u64,
    /// The syncs it clears are this thread's.
    _thread: std::marker::PhantomData<*const ()>,
}

impl Opening {
    /// The open took care of the failure: clear it for every sync.
    pub(crate) fn succeeded(self) {
        let mut syncs = SYNCS.0.lock();
        if let Some(tracked) = syncs.dirs.get_mut(&*self.dir)
            && tracked.epoch == self.epoch
        {
            tracked.cleared = tracked.cleared.max(self.clears);
        }
    }
}

impl Drop for Opening {
    fn drop(&mut self) {
        OPENING.with_borrow_mut(|opening| {
            opening.retain(|(dir, epoch, _)| !(*dir == self.dir && *epoch == self.epoch));
        });
    }
}

/// [`track`] for a log whose open takes care of a failure seen there before,
/// once it gets through: see [`Opening`].
pub(super) fn track_opening(dir: &Path) -> (TrackedDir, Opening) {
    let tracked = track(dir, true);
    let clears = SYNCS.0.lock().dirs[&*tracked.dir].failed_at;
    OPENING.with_borrow_mut(|opening| {
        opening.push((Arc::clone(&tracked.dir), tracked.epoch, clears));
    });
    let opening = Opening {
        dir: Arc::clone(&tracked.dir),
        epoch: tracked.epoch,
        clears,
        _thread: std::marker::PhantomData,
    };
    (tracked, opening)
}

/// Forget `path` and every directory below it: it was removed or moved
/// aside, so what is made there next is a new directory.
pub(crate) fn forget_under(path: &Path) {
    let path = key(path);
    let base = path.as_encoded_bytes();
    let base = base.strip_suffix(b"/").unwrap_or(base);
    let mut syncs = SYNCS.0.lock();
    // Every key that starts with `base` sorts together, `base/...` among
    // them; only those are below it.
    let gone: Vec<OsString> = syncs
        .dirs
        .range::<OsStr, _>((Bound::Included(&*path), Bound::Unbounded))
        .map(|(dir, _)| dir)
        .take_while(|dir| dir.as_encoded_bytes().starts_with(base))
        .filter(|dir| matches!(dir.as_encoded_bytes().get(base.len()), None | Some(b'/')))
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

/// A sync of a tracked directory, from its start until it is finished.
/// Dropped unfinished, as when its caller panics, it counts as failed:
/// the sync may have taken an error nobody saw, and a sync waiting on it
/// must not wait forever.
pub(super) struct Ticket {
    dir: Arc<OsStr>,
    id: u64,
    epoch: u64,
    /// The directory's `cleared` when it started. A later open that clears
    /// a failure does not clear it for this sync.
    cleared: u64,
    finished: bool,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut syncs = SYNCS.0.lock();
        let failed_at = syncs.next;
        syncs.next += 1;
        if let Some(tracked) = ours(&mut syncs, self)
            && tracked.stop(self.id)
        {
            tracked.failed_at = failed_at;
            SYNCS.1.notify_all();
        }
    }
}

/// A ticket for a sync of `dir` about to start, if a log opened it.
pub(super) fn started(dir: &Path) -> Option<Ticket> {
    let mut syncs = SYNCS.0.lock();
    let id = syncs.next;
    let tracked = syncs.dirs.get_mut(&*key(dir))?;
    tracked.running.push(id);
    let opening = OPENING.with_borrow(|opening| {
        opening
            .iter()
            .find(|(opened, epoch, _)| Arc::ptr_eq(opened, &tracked.key) && *epoch == tracked.epoch)
            .map(|(_, _, clears)| *clears)
    });
    let ticket = Ticket {
        dir: Arc::clone(&tracked.key),
        id,
        epoch: tracked.epoch,
        cleared: opening.map_or(tracked.cleared, |clears| clears.max(tracked.cleared)),
        finished: false,
    };
    syncs.next += 1;
    Some(ticket)
}

/// `synced`, or a failure when another sync of `dir` failed. The outer
/// error is the open, which issued no sync.
pub(super) fn finished(
    dir: &Path,
    ticket: Option<Ticket>,
    synced: io::Result<io::Result<()>>,
) -> io::Result<io::Result<()>> {
    #[cfg(test)]
    tests::park(dir);
    let Some(mut ticket) = ticket else {
        return synced;
    };
    ticket.finished = true;
    let (syncs, done) = &*SYNCS;
    let mut syncs = syncs.lock();
    let end = syncs.next;
    syncs.next += 1;
    let passed = matches!(synced, Ok(Ok(())));
    let Some(tracked) = ours(&mut syncs, &ticket) else {
        return synced;
    };
    tracked.stop(ticket.id);
    if matches!(synced, Ok(Err(_))) {
        tracked.failed_at = end;
    }
    done.notify_all();
    if !passed {
        if tracked.unused() {
            syncs.dirs.remove(&*ticket.dir);
        }
        return synced;
    }
    // Only the syncs that started before this one ended, whichever log
    // owns the directory now: one of them may have taken the error for
    // what this sync covered.
    let tracked = if tracked.running_before(end) {
        tracked.waiting += 1;
        while ours(&mut syncs, &ticket).is_some_and(|tracked| tracked.running_before(end)) {
            done.wait(&mut syncs);
        }
        let Some(tracked) = ours(&mut syncs, &ticket) else {
            return synced;
        };
        tracked.waiting -= 1;
        tracked
    } else {
        tracked
    };
    let failed = tracked.failed_at > ticket.cleared;
    if tracked.unused() {
        syncs.dirs.remove(&*ticket.dir);
    }
    if failed {
        return Ok(Err(io::Error::other(format!(
            "a sync of {} failed, so this one may have passed on what it dropped",
            dir.display()
        ))));
    }
    synced
}

/// The entry `ticket`'s sync counts toward. `None` once the directory was
/// forgotten: what the sync covered is gone.
fn ours<'a>(syncs: &'a mut Syncs, ticket: &Ticket) -> Option<&'a mut Dir> {
    syncs
        .dirs
        .get_mut(&*ticket.dir)
        .filter(|tracked| tracked.epoch == ticket.epoch)
}

/// Whether `dir` is tracked, for a test.
#[cfg(all(test, feature = "sim"))]
pub(crate) fn tracked(dir: &Path) -> bool {
    SYNCS.0.lock().dirs.contains_key(&*key(dir))
}

#[cfg(test)]
pub(crate) mod tests;
