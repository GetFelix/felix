//! Overlapping syncs of one directory, and how long a directory is tracked.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
#[cfg(feature = "sim")]
use std::time::Duration;

use super::*;

type Park = (mpsc::Sender<()>, mpsc::Receiver<()>);

/// By directory, so tests running at once each stop their own.
static PARK: LazyLock<parking_lot::Mutex<HashMap<PathBuf, Park>>> = LazyLock::new(Default::default);

/// Stop the next sync of `dir` once its fsync has returned, before it is
/// counted as finished: it says so on the first channel, then waits for the
/// second.
#[cfg(feature = "sim")]
pub(crate) fn park_next(dir: &Path) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (parked, at) = mpsc::channel();
    let (release, held) = mpsc::channel();
    PARK.lock().insert(dir.to_path_buf(), (parked, held));
    (at, release)
}

pub(super) fn park(dir: &Path) {
    let hold = PARK.lock().remove(dir);
    if let Some((parked, release)) = hold {
        let _ = parked.send(());
        let _ = release.recv();
    }
}

#[cfg(feature = "sim")]
struct Root(PathBuf);

#[cfg(feature = "sim")]
impl Root {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "felix-simfs-dir-syncs-{}-{name}",
            std::process::id()
        ));
        crate::sim_fs::register_root(&root);
        crate::io::create_dir_all_durable(&root.join("log")).expect("dir");
        Self(root)
    }

    fn log(&self) -> PathBuf {
        self.0.join("log")
    }
}

#[cfg(feature = "sim")]
impl Drop for Root {
    fn drop(&mut self) {
        crate::sim_fs::unregister_root(&self.0);
    }
}

#[cfg(feature = "sim")]
fn sync_on_a_thread(dir: &Path) -> std::thread::JoinHandle<io::Result<()>> {
    let dir = dir.to_path_buf();
    std::thread::spawn(move || crate::io::sync_dir(&dir))
}

/// **A sync that passes waits for an overlapping one, and fails with it.**
/// The first sync takes the one-time EIO and has not finished; the second
/// passes beside it and must not return until the first has, then fails.
#[cfg(feature = "sim")]
#[test]
fn a_passing_sync_waits_for_an_overlapping_one_that_failed() {
    let root = Root::new("waits");
    let _tracked = track(&root.log(), true);
    let (at, release) = park_next(&root.log());
    crate::sim_fs::fail_flush(&root.0, 0).expect("arm");
    let failing = sync_on_a_thread(&root.log());
    at.recv_timeout(Duration::from_secs(10))
        .expect("the first sync parked");

    let passing = sync_on_a_thread(&root.log());
    std::thread::sleep(Duration::from_millis(200));
    let early = passing.is_finished();
    drop(release);

    assert!(!early, "a passing sync returned beside one that failed");
    assert!(failing.join().expect("thread").is_err());
    let passed = passing.join().expect("thread");
    assert!(passed.is_err(), "a sync passed beside one that failed");
    assert!(crate::sim_fs::flush_failed(&root.0).expect("root"));
}

/// **A sync that passed fails when a sync that overlapped it fails.** The
/// first sync's fsync passes and it has not finished; a second, started
/// meanwhile, takes the one-time EIO. The first may have passed on what
/// the second's error dropped.
#[cfg(feature = "sim")]
#[test]
fn a_passed_sync_fails_when_an_overlapping_one_fails() {
    let root = Root::new("after");
    let _tracked = track(&root.log(), true);
    let (at, release) = park_next(&root.log());
    let passed = sync_on_a_thread(&root.log());
    at.recv_timeout(Duration::from_secs(10))
        .expect("the first sync parked");

    crate::sim_fs::fail_flush(&root.0, 0).expect("arm");
    let failed = crate::io::sync_dir(&root.log());
    drop(release);

    assert!(failed.is_err(), "the armed failure");
    let passed = passed.join().expect("thread");
    assert!(passed.is_err(), "a sync passed beside one that failed");
    assert!(crate::sim_fs::flush_failed(&root.0).expect("root"));
}

/// **A sync waiting on an overlapping one keeps waiting when a new log
/// opens the directory.** A closed log's clone syncs the directory beside
/// an earlier sync that takes the one-time EIO, and a log opens there
/// again while the clone's sync waits. The earlier sync may have taken the
/// error for what the clone's covered, so the clone's sync fails with it.
#[cfg(feature = "sim")]
#[test]
fn a_waiting_sync_fails_with_the_one_it_overlapped_after_a_reopen() {
    let root = Root::new("reopen-waits");
    let old = track(&root.log(), false);
    let (at, release) = park_next(&root.log());
    crate::sim_fs::fail_flush(&root.0, 0).expect("arm");
    let failing = sync_on_a_thread(&root.log());
    at.recv_timeout(Duration::from_secs(10))
        .expect("the first sync parked");
    let waiting = sync_on_a_thread(&root.log());
    std::thread::sleep(Duration::from_millis(200));
    assert!(!waiting.is_finished(), "the second sync did not wait");

    let new = track(&root.log(), false);
    std::thread::sleep(Duration::from_millis(200));
    let early = waiting.is_finished();
    drop(release);

    assert!(!early, "the reopen let the waiting sync return");
    assert!(
        failing.join().expect("thread").is_err(),
        "the armed failure"
    );
    let waited = waiting.join().expect("thread");
    assert!(
        waited.is_err(),
        "a sync passed after the one it overlapped failed: {waited:?}"
    );
    crate::io::sync_dir(&root.log()).expect_err("the new log's sync");
    drop(new);
    drop(old);
    assert!(crate::sim_fs::flush_failed(&root.0).expect("root"));
}

/// **A reopen that clears a failure does not clear it for a sync that
/// overlapped it.** An old log's sync passes and has not finished; another
/// takes the one-time EIO; the old log closes, a clone of it still alive,
/// and a log that starts clean opens there. The first sync may have passed
/// on what the second dropped. The new log's syncs pass.
#[cfg(feature = "sim")]
#[test]
fn a_cleared_failure_still_fails_a_sync_that_overlapped_it() {
    let root = Root::new("reopen-cleared");
    let old = track(&root.log(), false);
    let (at, release) = park_next(&root.log());
    let passed = sync_on_a_thread(&root.log());
    at.recv_timeout(Duration::from_secs(10))
        .expect("the first sync parked");
    crate::sim_fs::fail_flush(&root.0, 0).expect("arm");
    crate::io::sync_dir(&root.log()).expect_err("the armed failure");

    let new = track(&root.log(), false);
    drop(release);

    let passed = passed.join().expect("thread");
    assert!(
        passed.is_err(),
        "a sync passed beside one that failed before a reopen: {passed:?}"
    );
    crate::io::sync_dir(&root.log()).expect("the clean log's sync");
    drop(old);
    drop(new);
    assert!(
        !tracked(&root.log()),
        "a clean log left its directory tracked"
    );
    assert!(crate::sim_fs::flush_failed(&root.0).expect("root"));
}

/// **An old log's syncs are tracked after a newer log there is dropped.**
/// The old log was closed but a clone of it lives on; a log opened and
/// dropped since. Two syncs of the clone overlap, one takes the one-time
/// EIO, and the other must not pass beside it.
#[cfg(feature = "sim")]
#[test]
fn an_old_logs_syncs_are_tracked_after_a_newer_log_goes() {
    let root = Root::new("old-handle");
    let old = track(&root.log(), false);
    drop(track(&root.log(), false));
    let (at, release) = park_next(&root.log());
    let passed = sync_on_a_thread(&root.log());
    at.recv_timeout(Duration::from_secs(10))
        .expect("the first sync parked");
    crate::sim_fs::fail_flush(&root.0, 0).expect("arm");
    crate::io::sync_dir(&root.log()).expect_err("the armed failure");
    drop(release);

    let passed = passed.join().expect("thread");
    assert!(
        passed.is_err(),
        "an old log's sync passed beside one that failed: {passed:?}"
    );
    drop(old);
    assert!(crate::sim_fs::flush_failed(&root.0).expect("root"));
}

/// **A sync dropped before it finished counts as failed.** Its caller
/// panicked between the fsync and the bookkeeping, so nobody saw whether it
/// took an error. A later sync must not wait for it forever, and fails.
#[cfg(feature = "sim")]
#[test]
fn a_sync_dropped_before_it_finished_counts_as_failed() {
    let root = Root::new("dropped-ticket");
    let tracked = track(&root.log(), true);
    drop(started(&root.log()).expect("a ticket"));

    let later = sync_on_a_thread(&root.log());
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !later.is_finished() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(later.is_finished(), "a sync waited for a dropped one");
    let later = later.join().expect("thread");
    assert!(
        later.is_err(),
        "a sync passed after one was dropped unfinished: {later:?}"
    );
    drop(tracked);
    crate::fs::remove_dir_all(root.log()).expect("remove");
}

/// **A failure outlives the log that saw it, until its directory goes.** A
/// log opened there again in this process keeps the failure unless it asks
/// not to, and removing the directory forgets it. An older log dropped
/// after a newer one opened leaves the newer one tracked, and a log that
/// saw no failure leaves nothing behind.
#[cfg(feature = "sim")]
#[test]
fn a_failure_outlives_its_log_until_the_directory_goes() {
    let root = Root::new("lifecycle");
    let first = track(&root.log(), true);
    crate::sim_fs::fail_flush(&root.0, 0).expect("arm");
    crate::io::sync_dir(&root.log()).expect_err("the armed failure");
    crate::io::sync_dir(&root.log()).expect_err("a later sync of a failed directory");
    drop(first);
    assert!(
        tracked(&root.log()),
        "the failure was forgotten with its log"
    );

    let again = track(&root.log(), true);
    crate::io::sync_dir(&root.log()).expect_err("a reopen kept the failure");
    drop(again);
    let relaxed = track(&root.log(), false);
    crate::io::sync_dir(&root.log()).expect("a reopen that forgets it");
    drop(relaxed);
    assert!(
        !tracked(&root.log()),
        "a clean log left its directory tracked"
    );

    let failing = track(&root.log(), true);
    crate::sim_fs::fail_flush(&root.0, 0).expect("arm");
    crate::io::sync_dir(&root.log()).expect_err("the armed failure");
    drop(failing);
    crate::fs::remove_dir_all(root.log()).expect("remove");
    assert!(!tracked(&root.log()), "a removed directory stayed tracked");
    crate::io::create_dir_all_durable(&root.log()).expect("make it again");
    let fresh = track(&root.log(), true);
    crate::io::sync_dir(&root.log()).expect("a sync of the new directory");
    drop(fresh);

    let old = track(&root.log(), true);
    let new = track(&root.log(), true);
    drop(old);
    assert!(tracked(&root.log()), "an older log untracked the new one");
    crate::io::sync_dir(&root.log()).expect("a sync after a new open");
    drop(new);
    assert!(!tracked(&root.log()));
    assert!(crate::sim_fs::flush_failed(&root.0).is_ok());
}

/// **A directory is one entry however its path is spelled, and forgetting
/// it spares a sibling whose name it prefixes.** `b-x` sorts between `b`
/// and `b/c` byte by byte.
#[cfg(feature = "sim")]
#[test]
fn a_directory_is_one_entry_and_forgetting_it_spares_its_siblings() {
    let base = PathBuf::from(format!("/felix-dir-syncs-keys-{}", std::process::id()));
    let dir = base.join("b");
    let sibling = base.join("b-x");
    let child = dir.join("c");
    let _dir = track(&dir, true);
    let _sibling = track(&sibling, true);
    let _child = track(&child, true);
    assert!(tracked(Path::new(&format!("{}/", dir.display()))));
    assert!(tracked(Path::new(&format!("{}//./c", dir.display()))));

    forget_under(&dir);
    assert!(!tracked(&dir), "the directory stayed tracked");
    assert!(!tracked(&child), "a directory below it stayed tracked");
    assert!(tracked(&sibling), "a sibling was forgotten");
}
