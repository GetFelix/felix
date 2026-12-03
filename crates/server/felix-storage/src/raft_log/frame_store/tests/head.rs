//! The head trims of a frame log: when a trim's floor applies, and what an
//! open, a truncation and a carried floor leave of it.

use super::*;

/// A trim at `at` asking that reads below `floor` be refused.
async fn trim(store: &FrameStore, at: u64, floor: u64) {
    let record = AppendRecord {
        payload: bytes::Bytes::from_static(b"why"),
        timestamp_micros: 0,
        mark: RecordMark::Trim { floor },
        publisher: None,
        headers: None,
    };
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(at, vec![record], writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(
        appended.is_some(),
        "the trim at {at} did not follow the log"
    );
}

/// **A trim applies once its entry is durable and committed.** Before
/// that a crash or a later leader can still take the entry, and its floor
/// would hide records nobody asked to hide.
#[tokio::test]
async fn a_trim_applies_once_durable_and_committed() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    trim(&store, 10, 5).await;
    assert_eq!(store.readable_base(), 0);
    assert_eq!(store.pending_trim_floor(), Some(5));

    store.save_committed(10, 1).await.expect("commit");
    assert_eq!(store.readable_base(), 0, "committed but not durable");

    RaftStore::sync(&store).await.expect("sync");
    assert_eq!(store.readable_base(), 5);
    let applied = store.head_trim().expect("a trim applies");
    assert_eq!((applied.offset, applied.floor), (10, 5));
    assert_eq!(store.pending_trim_floor(), None);
    assert_eq!(store.floor_as_of(9), 0);
    assert_eq!(store.floor_as_of(10), 5);
}

/// **A durable trim above the commit waits for it.**
#[tokio::test]
async fn a_durable_trim_waits_for_the_commit() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    trim(&store, 10, 5).await;
    RaftStore::sync(&store).await.expect("sync");
    store.save_committed(9, 1).await.expect("commit");
    assert_eq!(store.readable_base(), 0, "the trim is above the commit");
    assert!(store.head_trim().is_none());

    store.save_committed(10, 1).await.expect("commit");
    assert_eq!(store.readable_base(), 5);
}

/// **An open reads the trims back, and a truncation drops the ones it
/// cuts.**
#[tokio::test]
async fn trims_survive_a_reopen_and_go_with_a_truncation() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    trim(&store, 10, 5).await;
    put(&store, 11, 2).await;
    trim(&store, 13, 8).await;
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.pending_trim_floor(), Some(8));
    store.truncate(13).await.expect("truncate");
    assert_eq!(store.pending_trim_floor(), Some(5));
    store.save_committed(12, 1).await.expect("commit");
    assert_eq!(store.readable_base(), 5);
    assert_eq!(store.head_trim().map(|trim| trim.offset), Some(10));
}

/// **A carried floor applies at once, survives a reopen, and never goes
/// down.**
#[tokio::test]
async fn a_carried_floor_applies_at_once_and_only_rises() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    let carried = |offset, floor| CarriedFloor {
        offset,
        floor,
        headers: bytes::Bytes::from_static(b"carried"),
    };
    let applied = store.carry_floor(carried(6, 4)).expect("carry");
    assert_eq!(applied.floor, 4);
    assert_eq!(store.readable_base(), 4);
    store.carry_floor(carried(5, 2)).expect("carry");
    assert_eq!(store.carried_floor(), Some(carried(6, 4)));
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.readable_base(), 4);
    assert_eq!(store.carried_floor(), Some(carried(6, 4)));
}
