//! A roll's seal runs in the flush, off the append path: what a flush
//! stopped at each step of it lets reads, truncation, purges and appends
//! do. The power cuts and process crashes at the same steps are in
//! `crash_points.rs`.

use crate::log::Index;
use std::time::Instant;

use super::*;
use crate::raft_log::tests::TestEntry;

/// Where a test stops the flush that seals the segment a roll retired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stop {
    /// Before the flush syncs anything.
    Rolled,
    /// After step 1, the retired segment synced.
    SealedSynced,
    /// After step 2, the active segment synced.
    ActiveSynced,
    /// Inside step 3, the seal lock held and `log` not yet taken.
    InRename,
    /// After the rename, before the directory sync.
    Renamed,
    /// After step 5.
    Finished,
}

/// The steps a power cut or a process crash is tried at.
pub(super) const STOPS: [Stop; 5] = [
    Stop::Rolled,
    Stop::SealedSynced,
    Stop::ActiveSynced,
    Stop::Renamed,
    Stop::Finished,
];

impl Stop {
    fn hold(self, store: &FrameStore) {
        match self {
            Stop::Rolled => store.hold_fsyncs(),
            Stop::SealedSynced => store.hold_seal(SealStep::SealedSynced),
            Stop::ActiveSynced => store.hold_seal(SealStep::BeforeRename),
            Stop::InRename => store.hold_seal(SealStep::InRename),
            Stop::Renamed => store.hold_seal(SealStep::Renamed),
            Stop::Finished => {}
        }
    }

    fn reached(self, store: &FrameStore) -> bool {
        match self {
            Stop::Rolled => store.sealing().is_some(),
            Stop::SealedSynced => store.seal_reached(SealStep::SealedSynced) > 0,
            Stop::ActiveSynced => store.seal_reached(SealStep::BeforeRename) > 0,
            Stop::InRename => store.seal_reached(SealStep::InRename) > 0,
            Stop::Renamed => store.seal_reached(SealStep::Renamed) > 0,
            Stop::Finished => store.sealing().is_none(),
        }
    }
}

/// Poll `done` until it holds, failing past [`BOUND`].
pub(super) async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + BOUND;
    while !done() {
        assert!(Instant::now() < deadline, "{what} never happened");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub(super) async fn spare_ready(store: &FrameStore) {
    until("a spare", || store.spare_path().is_some()).await;
}

/// Let every held flush go.
pub(super) fn release(store: &FrameStore) {
    store.release_fsyncs();
    store.release_seals();
}

/// Lets every held flush go when dropped, so a failed check unwinds
/// instead of leaving a blocking thread the runtime waits for.
pub(super) struct Releasing(pub(super) FrameStore);

impl Drop for Releasing {
    fn drop(&mut self) {
        release(&self.0);
    }
}

/// Append `entries` one at a time until one rolls the log, with the flush
/// that seals it stopped at `stop`. Returns how many were appended.
pub(super) async fn roll_to(raft: &mut Raft, entries: &[TestEntry], stop: Stop) -> usize {
    let store = raft.frame_store().clone();
    stop.hold(&store);
    for (at, entry) in entries.iter().enumerate() {
        drop(
            append(raft, std::slice::from_ref(entry))
                .await
                .expect("append"),
        );
        if store.seals() > 0 {
            until(&format!("{stop:?}"), || stop.reached(&store)).await;
            return at + 1;
        }
    }
    panic!("no roll in {} entries", entries.len());
}

pub(super) fn history(range: std::ops::Range<u64>) -> Vec<TestEntry> {
    range
        .map(|index| normal(1, index, &format!("{index}:{}", "x".repeat(40))))
        .collect()
}

/// **Reads find the active segment under either name.** With the seal
/// stopped before and after the rename, every entry of the new segment
/// reads back, by index and by offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_during_a_pending_seal_find_the_new_segment() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let store = raft.frame_store().clone();
    let _release = Releasing(store.clone());
    let written = history(0..40);
    spare_ready(&store).await;
    store.hold_seal(SealStep::Renamed);
    let appended = roll_to(&mut raft, &written, Stop::ActiveSynced).await;
    drop(
        append(&mut raft, &written[appended..appended + 1])
            .await
            .expect("append"),
    );
    let appended = appended + 1;
    let first = store.active_first();

    for step in ["before the rename", "after the rename"] {
        assert_eq!(all(&raft).await.expect(step), written[..appended], "{step}");
        let held = store
            .read_held(first, Index::new(appended as u64))
            .expect(step);
        assert_eq!(held.len(), appended - first.get() as usize, "{step}");
        let by_offset = store.read_from_offset(first.get(), u64::MAX).expect(step);
        assert_eq!(
            by_offset.first().map(|frame| frame.index),
            Some(Index::new(first.get())),
            "{step}"
        );
        store.release_seal(SealStep::BeforeRename);
        until("the rename", || store.seal_reached(SealStep::Renamed) > 0).await;
    }
    release(&store);
    store.close().await.expect("close");
}

/// **A roll uses the spare and creates no file under the lock.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_roll_with_a_spare_creates_no_file() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let store = raft.frame_store().clone();
    spare_ready(&store).await;
    roll_to(&mut raft, &history(0..40), Stop::Finished).await;
    assert_eq!(store.roll_creates(), 0);
    store.close().await.expect("close");
}

/// A runtime whose blocking tasks may outlive the test: a test that
/// deadlocks a blocking thread must fail, not hang at shutdown.
fn runtime(blocking_threads: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(blocking_threads)
        .enable_all()
        .build()
        .expect("runtime")
}

/// **Lock order: the seal lock, then `log`.** A truncation that arrives
/// while a flush holds the seal lock and waits for `log` finishes once the
/// flush goes on.
#[test]
fn a_truncation_and_a_rename_take_their_locks_in_one_order() {
    let runtime = runtime(8);
    runtime.block_on(async {
        let dir = tempdir().expect("dir");
        let mut raft = open_frames(&dir);
        let store = raft.frame_store().clone();
        let _release = Releasing(store.clone());
        spare_ready(&store).await;
        let appended = roll_to(&mut raft, &history(0..40), Stop::InRename).await;
        let cut = {
            let store = store.clone();
            tokio::spawn(async move { store.truncate(Index::new(appended as u64 - 1)).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        release(&store);
        tokio::time::timeout(BOUND, cut)
            .await
            .expect("the truncation finished")
            .expect("task")
            .expect("truncate");
    });
    runtime.shutdown_background();
}

/// **Step 4 holds no lock.** With a flush stopped after the rename, before
/// its directory sync, a purge and a truncation return at once.
#[test]
fn a_purge_and_a_truncation_do_not_wait_on_the_directory_sync() {
    let runtime = runtime(8);
    runtime.block_on(async {
        let dir = tempdir().expect("dir");
        let mut raft = open_frames(&dir);
        let store = raft.frame_store().clone();
        let _release = Releasing(store.clone());
        let written = history(0..40);
        spare_ready(&store).await;
        let appended = roll_to(&mut raft, &written, Stop::Renamed).await;
        drop(
            append(&mut raft, &written[appended..appended + 1])
                .await
                .expect("append"),
        );
        let first = store.active_first();

        let asked = Instant::now();
        tokio::time::timeout(Duration::from_secs(1), store.trim_before(Index::new(1)))
            .await
            .expect("the purge waited on the directory sync")
            .expect("purge");
        tokio::time::timeout(Duration::from_secs(1), store.truncate(first.next()))
            .await
            .expect("the truncation waited on the directory sync")
            .expect("truncate");
        assert!(
            asked.elapsed() < Duration::from_millis(500),
            "{:?}",
            asked.elapsed()
        );
        release(&store);
    });
    runtime.shutdown_background();
}

/// **A rename waits for an overlapping flush's failed sync to poison the
/// log.** Linux hands a writeback error to one fsync, so a second flush on
/// the same seal (one whose caller went away keeps running) can see its
/// sync of the retired segment pass. It must not rename meanwhile.
#[test]
fn a_rename_waits_for_a_failed_seal_sync_to_poison_the_log() {
    let runtime = runtime(8);
    runtime.block_on(async {
        let dir = tempdir().expect("dir");
        let mut raft = open_frames(&dir);
        let store = raft.frame_store().clone();
        let _release = Releasing(store.clone());
        spare_ready(&store).await;
        roll_to(&mut raft, &history(0..40), Stop::Rolled).await;
        let before = store.fsyncs_started();
        let flushes: Vec<_> = (0..2)
            .map(|_| {
                let inner = std::sync::Arc::clone(&store.inner);
                tokio::task::spawn_blocking(move || inner.sync_now())
            })
            .collect();
        until("two flushes at the fsync", || {
            store.fsyncs_started() >= before + 2
        })
        .await;
        store.fail_next_seal_sync();
        store.hold_seal(SealStep::SealSyncFailed);
        store.release_fsyncs();
        until("the failed sync", || {
            store.seal_reached(SealStep::SealSyncFailed) == 1
        })
        .await;
        until("a flush at the rename", || {
            store.seal_reached(SealStep::BeforeRename) > 0
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            store.seal_reached(SealStep::Renamed),
            0,
            "renamed before the failed sync poisoned the log"
        );
        // The waiting rename holds no seal lock.
        tokio::time::timeout(Duration::from_secs(1), store.truncate(Index::new(u64::MAX)))
            .await
            .expect("a truncation waited on the failed flush")
            .expect("truncate");
        tokio::time::timeout(Duration::from_secs(1), store.trim_before(Index::new(1)))
            .await
            .expect("a purge waited on the failed flush")
            .expect("purge");

        store.release_seal(SealStep::SealSyncFailed);
        for flush in flushes {
            let done = tokio::time::timeout(BOUND, flush)
                .await
                .expect("the flush finished")
                .expect("task");
            assert!(done.is_err(), "a flush passed a poisoned log: {done:?}");
        }
        assert_eq!(store.seal_reached(SealStep::Renamed), 0);
        assert!(store.sealing().is_some(), "the seal finished");
    });
    runtime.shutdown_background();
}

/// **A truncation that finishes a seal itself waits for an overlapping
/// flush's failed sync to poison the log.** Its own sync of the retired
/// segment can pass once the other flush took the error, so it must not
/// rename meanwhile.
#[test]
fn an_inline_seal_waits_for_a_failed_seal_sync_to_poison_the_log() {
    let runtime = runtime(8);
    runtime.block_on(async {
        let dir = tempdir().expect("dir");
        let mut raft = open_frames(&dir);
        let store = raft.frame_store().clone();
        let _release = Releasing(store.clone());
        let written = history(0..40);
        spare_ready(&store).await;
        let appended = roll_to(&mut raft, &written, Stop::Rolled).await;
        drop(
            append(&mut raft, &written[appended..appended + 1])
                .await
                .expect("append"),
        );
        let first = store.active_first();
        let before = store.fsyncs_started();
        let flush = {
            let inner = std::sync::Arc::clone(&store.inner);
            tokio::task::spawn_blocking(move || inner.sync_now())
        };
        until("a flush at the fsync", || store.fsyncs_started() > before).await;
        store.fail_next_seal_sync();
        store.hold_seal(SealStep::SealSyncFailed);
        store.release_fsyncs();
        until("the failed sync", || {
            store.seal_reached(SealStep::SealSyncFailed) == 1
        })
        .await;
        let cut = {
            let store = store.clone();
            tokio::spawn(async move { store.truncate(first.next()).await })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !cut.is_finished(),
            "the truncation sealed before the poison"
        );

        store.release_seal(SealStep::SealSyncFailed);
        let cut = tokio::time::timeout(BOUND, cut)
            .await
            .expect("the truncation finished")
            .expect("task");
        assert!(cut.is_err(), "a truncation passed a poisoned log");
        let flush = tokio::time::timeout(BOUND, flush)
            .await
            .expect("the flush finished")
            .expect("task");
        assert!(flush.is_err(), "a flush passed a poisoned log: {flush:?}");
        assert!(store.sealing().is_some(), "the seal finished");
    });
    runtime.shutdown_background();
}
