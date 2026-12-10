//! The watermarks on their own: no log, no directory but the commit file's.

use std::cell::Cell;

use futures_util::FutureExt;
use tempfile::tempdir;

use super::*;

/// A store for [`CommitMark::persist`] that counts its writes.
fn counting(writes: &Cell<u32>) -> impl FnOnce((Offset, u64)) -> Result<()> + '_ {
    move |_| {
        writes.set(writes.get() + 1);
        Ok(())
    }
}

fn failing((_, _): (Offset, u64)) -> Result<()> {
    Err(StorageError::SyncFailed("injected".into()))
}

/// **A sync raises the durable mark and says how many bytes it made
/// durable.** One that began before a later sync returned raises nothing.
#[test]
fn a_sync_raises_the_durable_mark_by_what_it_covered() {
    let mark = DurableMark::new(3);
    assert_eq!((mark.through(), mark.bytes()), (3, 0));
    assert!(mark.covers(3) && !mark.covers(4));

    assert_eq!(mark.synced(7, 100), 100);
    assert_eq!((mark.through(), mark.bytes()), (7, 100));
    assert_eq!(mark.synced(9, 250), 150);
    assert_eq!(mark.synced(8, 200), 0);
    assert_eq!((mark.through(), mark.bytes()), (9, 250));
}

/// **A cut lowers the durable mark to the log's end; a reset raises it to
/// the new base.** Neither moves it the other way.
#[test]
fn a_cut_lowers_and_a_reset_raises_the_durable_mark() {
    let mark = DurableMark::new(10);
    mark.lower_to(12);
    assert_eq!(mark.through(), 10);
    mark.lower_to(6);
    assert_eq!(mark.through(), 6);
    mark.raise_to(4);
    assert_eq!(mark.through(), 6);
    mark.raise_to(20);
    assert_eq!(mark.through(), 20);
}

/// **A waiter wakes once a sync covers its target, or once the log stops.**
#[tokio::test]
async fn a_durable_waiter_wakes_on_a_sync_or_a_stop() {
    let mark = DurableMark::new(0);
    let wait = mark.wait_for(5);
    tokio::pin!(wait);
    assert!((&mut wait).now_or_never().is_none());
    mark.synced(4, 1);
    assert!((&mut wait).now_or_never().is_none());
    mark.synced(5, 2);
    assert!(wait.now_or_never().is_some());

    let wait = mark.wait_for(9);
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
    let mark = CommitMark::new((3, 1));
    assert_eq!(mark.get(), (3, 1));
    assert_eq!(mark.raise(3, 2), None);
    assert_eq!(mark.raise(2, 2), None);
    assert_eq!(mark.get(), (3, 1));

    assert_eq!(mark.raise(5, 2), Some(true));
    assert_eq!(mark.raise(6, 2), Some(false));
    assert_eq!((mark.offset(), mark.get().1), (6, 2));
    tokio::time::advance(COMMIT_PERSIST_INTERVAL).await;
    assert_eq!(mark.raise(7, 2), Some(true));

    // A trailing write that landed counts as the interval's write.
    mark.saved_now();
    assert_eq!(mark.raise(8, 2), Some(false));
}

/// **The file is written only when it holds another id, and a failed write
/// leaves what a restart reads back where it was.**
#[test]
fn the_commit_file_is_written_only_when_it_differs() {
    let mark = CommitMark::new((3, 1));
    let writes = Cell::new(0);
    mark.persist(counting(&writes)).expect("persist");
    assert_eq!(writes.get(), 0);

    mark.raise(5, 1);
    assert_eq!(mark.saved_next_index(), 3);
    assert!(!mark.is_written());
    mark.persist(failing).expect_err("a failed write");
    assert_eq!(mark.saved_next_index(), 3);
    mark.persist(counting(&writes)).expect("persist");
    assert_eq!(writes.get(), 1);
    assert_eq!(mark.saved_next_index(), 5);
    assert!(mark.is_written());
    mark.persist(counting(&writes)).expect("persist");
    assert_eq!(writes.get(), 1);
}

/// **What a restart reads back is never above the commit in memory.**
#[test]
fn the_saved_commit_is_capped_at_the_one_in_memory() {
    let mark = CommitMark::new((8, 1));
    mark.move_offset(5);
    assert_eq!(mark.saved_next_index(), 5);
}

/// **A reset sets the commit, lower or not, and writes the file first.** A
/// failed write leaves the commit as it was.
#[test]
fn a_reset_sets_the_commit_after_writing_it() {
    let mark = CommitMark::new((8, 2));
    mark.reset((4, 1), failing).expect_err("a failed write");
    assert_eq!(mark.get(), (8, 2));

    let writes = Cell::new(0);
    mark.reset((4, 1), counting(&writes)).expect("reset");
    assert_eq!((mark.get(), mark.saved_next_index()), ((4, 1), 4));
    assert_eq!(writes.get(), 1);
    mark.reset((4, 1), counting(&writes)).expect("reset");
    assert_eq!(writes.get(), 1);
}

/// **One trailing write is armed at a time.**
#[test]
fn one_trailing_write_is_armed_at_a_time() {
    let mark = CommitMark::new((0, 0));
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
    assert_eq!(saved_committed(dir.path()).expect("load"), (0, 0));
    store_committed(dir.path(), 12, 3).expect("store");
    assert_eq!(saved_committed(dir.path()).expect("load"), (12, 3));

    let path = dir.path().join(COMMITTED_FILE);
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[3] ^= 1;
    std::fs::write(&path, &bytes).expect("write");
    let err = saved_committed(dir.path()).expect_err("a damaged file");
    assert!(err.to_string().contains("does not decode"), "{err}");
    std::fs::write(&path, &bytes[..10]).expect("write");
    saved_committed(dir.path()).expect_err("a short file");
}
