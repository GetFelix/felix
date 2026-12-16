//! A re-form epoch's offsets, which the log derives from where its base ends.

use super::*;
use crate::log::Index;

fn records(count: usize) -> Vec<AppendRecord> {
    (0..count)
        .map(|_| AppendRecord {
            payload: bytes::Bytes::from_static(b"x"),
            timestamp_micros: 0,
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        })
        .collect()
}

/// **An epoch starts past where its base ends, plus its gap, across
/// reopens.** The base's entries 4 to 7 hold offsets 3 to 6, so the base
/// ends at index 8 but offset 7. Its end plus the gap is 19, below the
/// epoch's first index, so the epoch from index 20 starts at offset 20.
/// `raft-epoch` names indexes only: taken as offsets, the reopened log
/// would not find the epoch its base waits for, and once the epoch is
/// written it would not open past the jump.
#[tokio::test]
async fn an_epoch_starts_at_its_bases_end_offset_across_reopens() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    store
        .reset_to_at_for_tests(Index::new(4), 3)
        .await
        .expect("reset");
    store
        .append_for_tests(Index::new(4), records(4), 1)
        .await
        .expect("base");
    store.close().await.expect("close");
    FrameStore::re_form_for_tests(dir.path(), Index::new(7), 7, Index::new(20)).expect("re-form");

    // Reopened before the epoch opens: it waits at the base's end.
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    store
        .open_epoch_for_tests(Index::new(20))
        .await
        .expect("epoch start");
    store
        .append_for_tests(Index::new(20), records(1), 2)
        .await
        .expect("epoch");
    assert_eq!(
        store.next_offset_after(Index::new(20)).expect("read"),
        Some(21)
    );
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(
        store.next_offset_after(Index::new(6)).expect("base"),
        Some(6)
    );
    assert_eq!(store.index_at_offset(20).expect("at 20"), Index::new(20));
    assert_eq!(
        store.next_offset_after(Index::new(20)).expect("read"),
        Some(21)
    );
    store.close().await.expect("close");
}

/// A base whose entries 96 to 99 hold offsets 91 to 94: it ends at index
/// 100 and offset 95, as blanks past the offset-rule marker leave it.
async fn base_at_100_offset_95(dir: &std::path::Path) {
    let store = open_store(dir, FsyncMode::OnCommit);
    store
        .reset_to_at_for_tests(Index::new(96), 91)
        .await
        .expect("reset");
    store
        .append_for_tests(Index::new(96), records(4), 1)
        .await
        .expect("base");
    assert_eq!(
        store.next_offset_after(Index::new(99)).expect("read"),
        Some(95)
    );
    store.close().await.expect("close");
}

/// **An epoch starts at the first offset its re-form planned, across
/// reopens.** The relaxed crash in step 4 of
/// `docs/raft-batch-entries-design.md`: offsets 95 to 99 were acknowledged
/// and lost, the reservation re-forms the group at index 105, and the plan
/// starts its offsets at 100. Derived from the base, as padding did, the
/// epoch would start at 105, and from the base's end alone at 95 again.
#[tokio::test]
async fn an_epoch_starts_at_its_planned_first_offset() {
    let dir = tempdir().expect("dir");
    base_at_100_offset_95(dir.path()).await;
    FrameStore::re_form_at_for_tests(dir.path(), Index::new(99), 95, Index::new(105), Some(100))
        .expect("re-form");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(
        store
            .epoch_first_offset(Some(Index::new(99)), Index::new(105), Some(100))
            .expect("read"),
        Some(100)
    );
    store
        .open_epoch_for_tests(Index::new(105))
        .await
        .expect("epoch start");
    store
        .append_for_tests(Index::new(105), records(1), 2)
        .await
        .expect("epoch");
    assert_eq!(store.index_at_offset(100).expect("at 100"), Index::new(105));
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.index_at_offset(100).expect("at 100"), Index::new(105));
    assert_eq!(
        store.next_offset_after(Index::new(105)).expect("read"),
        Some(101)
    );
    store.close().await.expect("close");
}

/// **A planned first offset below the base's end is refused**: the epoch
/// would give out offsets the base already holds.
#[tokio::test]
async fn a_planned_first_offset_below_the_base_is_refused() {
    let dir = tempdir().expect("dir");
    base_at_100_offset_95(dir.path()).await;
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert!(
        store
            .epoch_first_offset(Some(Index::new(99)), Index::new(105), Some(94))
            .is_err()
    );
    assert_eq!(
        store
            .epoch_first_offset(Some(Index::new(99)), Index::new(105), None)
            .expect("padded"),
        Some(105)
    );
    store.close().await.expect("close");
}

/// **A re-form survey reads where each entry ends in offsets**, from the
/// frames, without opening the log: the copy's next offset and the offset
/// after each probed entry. Read as indexes they would be 100 and 98,
/// above every offset the copy holds.
#[tokio::test]
async fn a_survey_reads_each_entry_s_next_offset() {
    let dir = tempdir().expect("dir");
    base_at_100_offset_95(dir.path()).await;
    let probes = std::collections::BTreeSet::from([97, 99, 120]);
    let read = crate::raft_copy::read_copy(dir.path(), 4096, &probes).expect("read");
    assert_eq!(read.last.map(|last| last.index), Some(Index::new(99)));
    assert_eq!(read.next_offset, Some(95));
    assert_eq!(
        read.ends,
        std::collections::BTreeMap::from([(97, 93), (99, 95)])
    );
}
