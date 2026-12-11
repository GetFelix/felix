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
