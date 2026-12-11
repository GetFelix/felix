//! The watermarks on their own: no log, no directory but the commit file's.

use std::cell::Cell;

use futures_util::FutureExt;
use tempfile::tempdir;

use super::*;

fn at(index: u64) -> Index {
    Index::new(index)
}

/// A store for [`CommitMark::persist`] that counts its writes.
fn counting(writes: &Cell<u32>) -> impl FnOnce((Index, u64)) -> Result<()> + '_ {
    move |_| {
        writes.set(writes.get() + 1);
        Ok(())
    }
}

fn failing((_, _): (Index, u64)) -> Result<()> {
    Err(StorageError::SyncFailed("injected".into()))
}

/// **A sync raises the durable mark and says how many bytes it made
/// durable.** One that began before a later sync returned raises nothing.
#[test]
fn a_sync_raises_the_durable_mark_by_what_it_covered() {
    let mark = DurableMark::new(at(3));
    assert_eq!((mark.through(), mark.bytes()), (at(3), 0));
    assert!(mark.covers(at(3)) && !mark.covers(at(4)));

    assert_eq!(mark.synced(at(7), 100), 100);
    assert_eq!((mark.through(), mark.bytes()), (at(7), 100));
    assert_eq!(mark.synced(at(9), 250), 150);
    assert_eq!(mark.synced(at(8), 200), 0);
    assert_eq!((mark.through(), mark.bytes()), (at(9), 250));
}

/// **A cut lowers the durable mark to the log's end; a reset raises it to
/// the new base.** Neither moves it the other way.
#[test]
fn a_cut_lowers_and_a_reset_raises_the_durable_mark() {
    let mark = DurableMark::new(at(10));
    mark.lower_to(at(12));
    assert_eq!(mark.through(), at(10));
    mark.lower_to(at(6));
    assert_eq!(mark.through(), at(6));
    mark.raise_to(at(4));
    assert_eq!(mark.through(), at(6));
    mark.raise_to(at(20));
    assert_eq!(mark.through(), at(20));
}

/// **A waiter wakes once a sync covers its target, or once the log stops.**
#[tokio::test]
async fn a_durable_waiter_wakes_on_a_sync_or_a_stop() {
    let mark = DurableMark::new(at(0));
    let wait = mark.wait_for(at(5));
    tokio::pin!(wait);
    assert!((&mut wait).now_or_never().is_none());
    mark.synced(at(4), 1);
    assert!((&mut wait).now_or_never().is_none());
    mark.synced(at(5), 2);
    assert!(wait.now_or_never().is_some());

    let wait = mark.wait_for(at(9));
    tokio::pin!(wait);
    let stopped = mark.wait_stopped();
    tokio::pin!(stopped);
    assert!((&mut wait).now_or_never().is_none());
    assert!((&mut stopped).now_or_never().is_none());
    assert!(!mark.is_stopped());
    mark.stop();
    assert!(mark.is_stopped());
    assert!(wait.now_or_never().is_some());
    assert!(stopped.now_or_never().is_some());
}

/// **The commit only rises, and is due for the file at most once per
/// interval.** A raise inside the interval is left for a trailing write.
#[tokio::test(start_paused = true)]
async fn the_commit_rises_and_is_due_once_per_interval() {
    let mark = CommitMark::new((at(3), 1));
    assert_eq!(mark.get(), (at(3), 1));
    assert_eq!(mark.raise(at(3), 2), None);
    assert_eq!(mark.raise(at(2), 2), None);
    assert_eq!(mark.get(), (at(3), 1));

    assert_eq!(mark.raise(at(5), 2), Some(true));
    assert_eq!(mark.raise(at(6), 2), Some(false));
    assert_eq!((mark.next(), mark.get().1), (at(6), 2));
    tokio::time::advance(COMMIT_PERSIST_INTERVAL).await;
    assert_eq!(mark.raise(at(7), 2), Some(true));

    // A trailing write that landed counts as the interval's write.
    mark.saved_now();
    assert_eq!(mark.raise(at(8), 2), Some(false));
}

/// **The file is written only when it holds another id, and a failed write
/// leaves what a restart reads back where it was.**
#[test]
fn the_commit_file_is_written_only_when_it_differs() {
    let mark = CommitMark::new((at(3), 1));
    let writes = Cell::new(0);
    mark.persist(counting(&writes)).expect("persist");
    assert_eq!(writes.get(), 0);

    mark.raise(at(5), 1);
    assert_eq!(mark.saved_next_index(), at(3));
    assert!(!mark.is_written());
    mark.persist(failing).expect_err("a failed write");
    assert_eq!(mark.saved_next_index(), at(3));
    mark.persist(counting(&writes)).expect("persist");
    assert_eq!(writes.get(), 1);
    assert_eq!(mark.saved_next_index(), at(5));
    assert!(mark.is_written());
    mark.persist(counting(&writes)).expect("persist");
    assert_eq!(writes.get(), 1);
}

/// **What a restart reads back is never above the commit in memory.**
#[test]
fn the_saved_commit_is_capped_at_the_one_in_memory() {
    let mark = CommitMark::new((at(8), 1));
    // No path lowers the commit in memory below the file but a reset, which
    // writes the file too, so set the state by hand.
    mark.state.lock().next = at(5);
    assert_eq!(mark.saved_next_index(), at(5));
}

/// **A reset sets the commit, lower or not, and writes the file first.** A
/// failed write leaves the commit as it was.
#[test]
fn a_reset_sets_the_commit_after_writing_it() {
    let mark = CommitMark::new((at(8), 2));
    mark.reset((at(4), 1), failing).expect_err("a failed write");
    assert_eq!(mark.get(), (at(8), 2));

    let writes = Cell::new(0);
    mark.reset((at(4), 1), counting(&writes)).expect("reset");
    assert_eq!((mark.get(), mark.saved_next_index()), ((at(4), 1), at(4)));
    assert_eq!(writes.get(), 1);
    mark.reset((at(4), 1), counting(&writes)).expect("reset");
    assert_eq!(writes.get(), 1);
}

/// **One trailing write is armed at a time.**
#[test]
fn one_trailing_write_is_armed_at_a_time() {
    let mark = CommitMark::new((at(0), 0));
    assert!(mark.arm_trailing());
    assert!(!mark.arm_trailing());
    mark.disarm_trailing();
    assert!(mark.arm_trailing());
}

/// **The commit file reads back what was stored; a missing one reads as
/// zeros and a damaged one fails.**
#[test]
fn the_commit_file_round_trips_and_refuses_damage() {
    let dir = tempdir().expect("dir");
    assert_eq!(saved_committed(dir.path()).expect("load"), (Index::ZERO, 0));
    store_committed(dir.path(), at(12), 3).expect("store");
    assert_eq!(saved_committed(dir.path()).expect("load"), (at(12), 3));

    let path = dir.path().join(COMMITTED_FILE);
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[3] ^= 1;
    std::fs::write(&path, &bytes).expect("write");
    let err = saved_committed(dir.path()).expect_err("a damaged file");
    assert!(err.to_string().contains("does not decode"), "{err}");
    std::fs::write(&path, &bytes[..10]).expect("write");
    saved_committed(dir.path()).expect_err("a short file");
}
