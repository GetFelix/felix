//! A frame log read as a stream's log: what a client read skips, refuses
//! and resolves.

use super::*;
use crate::log::Index;
use crate::log::{AppendOnlyLog, CondPiece, conditional};

async fn write(store: &FrameStore, first: u64, marks: &[RecordMark]) {
    let records = marks
        .iter()
        .map(|mark| AppendRecord {
            payload: bytes::Bytes::from_static(b"x"),
            timestamp_micros: 0,
            mark: *mark,
            publisher: None,
            headers: None,
        })
        .collect();
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(Index::new(first), records, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(appended.is_some());
}

fn offsets(records: &[LogRecord]) -> Vec<u64> {
    records.iter().map(|record| record.offset).collect()
}

/// **A client read skips trims and is refused below the floor**, with the
/// trim's headers, while a replication read still sees both.
#[tokio::test]
async fn a_client_read_skips_trims_and_stops_at_the_floor() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 4).await;
    write(&store, 4, &[RecordMark::Trim { floor: 2 }]).await;
    put(&store, 5, 2).await;
    store
        .save_committed(Index::new(6), 1)
        .await
        .expect("commit");
    RaftStore::sync(&store).await.expect("sync");

    let page = AppendOnlyLog::read_range(
        &store,
        ReadRange {
            start: 2,
            max_bytes: 1 << 20,
        },
    )
    .await
    .expect("read");
    assert_eq!(offsets(&page.records), [2, 3, 5, 6]);
    assert_eq!(page.next, 7);
    match AppendOnlyLog::read_range(
        &store,
        ReadRange {
            start: 1,
            max_bytes: 1 << 20,
        },
    )
    .await
    {
        Err(StorageError::Trimmed {
            requested: 1,
            oldest: 2,
            trim_headers: Some(headers),
        }) => assert_eq!(&headers[..], b"x"),
        other => panic!("not refused as trimmed: {other:?}"),
    }
    let all = AppendOnlyLog::read_range_with_trims(
        &store,
        ReadRange {
            start: 0,
            max_bytes: 1 << 20,
        },
    )
    .await
    .expect("read");
    assert_eq!(offsets(&all), [0, 1, 2, 3, 4, 5, 6]);
}

/// **A page of only trims moves the next read past them.**
#[tokio::test]
async fn a_page_of_trims_moves_past_them() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    write(&store, 0, &[RecordMark::Trim { floor: 0 }]).await;
    let page = AppendOnlyLog::read_range(
        &store,
        ReadRange {
            start: 0,
            max_bytes: 1,
        },
    )
    .await
    .expect("read");
    assert!(page.records.is_empty());
    assert_eq!(page.next, 1);
}

/// **A conditional batch resolves over frames as over records.** An
/// undecided batch is held back, and a whole one is read.
#[tokio::test]
async fn conditional_batches_resolve_over_frames() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    let piece = |position| RecordMark::CondPiece(CondPiece { position, len: 2 });
    put(&store, 0, 1).await;
    write(&store, 1, &[piece(0)]).await;
    let range = ReadRange {
        start: 0,
        max_bytes: 1 << 20,
    };
    let page = conditional::read_range(&store, range.clone(), u64::MAX)
        .await
        .expect("read");
    assert_eq!(offsets(&page.records), [0]);
    assert_eq!(page.next, 1, "the undecided batch waits");

    write(&store, 2, &[piece(1)]).await;
    let page = conditional::read_range(&store, range, u64::MAX)
        .await
        .expect("read");
    assert_eq!(offsets(&page.records), [0, 1, 2]);
}

/// **Writes and cuts go through the Raft log only.**
#[tokio::test]
async fn a_stream_write_or_cut_is_refused() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 2).await;
    assert!(AppendOnlyLog::append(&store, &[]).await.is_err());
    assert!(AppendOnlyLog::truncate(&store, 1).await.is_err());
    assert_eq!(store.tail_index_now(), Index::new(2));
}

/// **A batch entry reopens and reads back record by record.** One entry
/// holds three records at offsets 2 to 4, so offsets part from indexes
/// after it. The open reads every record for its producer table, and a read
/// that starts inside the entry returns only the records from its start.
#[tokio::test]
async fn a_batch_entry_reopens_and_reads_from_inside_it() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 2).await;
    let batch = (0..3)
        .map(|at| AppendRecord {
            payload: bytes::Bytes::from(vec![b'a' + at]),
            timestamp_micros: u64::from(at),
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        })
        .collect();
    store
        .append_batch_for_tests(Index::new(2), batch, 1)
        .await
        .expect("batch");
    store
        .save_committed(Index::new(2), 1)
        .await
        .expect("commit");
    RaftStore::sync(&store).await.expect("sync");
    let store = reopen(dir.path(), store).await;
    assert_eq!(
        store.next_offset_after(Index::new(2)).expect("offset"),
        Some(5)
    );

    let page = AppendOnlyLog::read_range(
        &store,
        ReadRange {
            start: 3,
            max_bytes: 1 << 20,
        },
    )
    .await
    .expect("read");
    assert_eq!(offsets(&page.records), [3, 4]);
    assert_eq!(&page.records[0].payload[..], b"b");
    assert_eq!(page.next, 5);
    let all = AppendOnlyLog::read_range_with_trims(
        &store,
        ReadRange {
            start: 0,
            max_bytes: 1 << 20,
        },
    )
    .await
    .expect("read");
    assert_eq!(offsets(&all), [0, 1, 2, 3, 4]);
}

/// **A client read from the oldest record past the offset-rule marker is
/// served, not refused as trimmed.** Entries that take no offset leave the
/// indexes ahead of the offsets, so after a purge the oldest index read as
/// an offset is past records the log still holds, and a reader resuming
/// from the refusal would skip them.
#[tokio::test]
async fn a_read_from_the_base_past_the_marker_is_served() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    write(&store, 10, &[RecordMark::OffsetRule]).await;
    write(&store, 11, &[RecordMark::Trim { floor: 0 }; 20]).await;
    put(&store, 31, 60).await;
    store
        .save_committed(Index::new(90), 1)
        .await
        .expect("commit");
    RaftStore::sync(&store).await.expect("sync");
    store.trim_before(Index::new(60)).await.expect("purge");
    let base_index = RaftStore::base_index(&store);
    let base = store.base_offset();
    assert!(base_index > Index::new(31), "the purge dropped too little");
    assert!(
        base < base_index.get(),
        "offsets run behind indexes: {base}"
    );

    let page = AppendOnlyLog::read_range(
        &store,
        ReadRange {
            start: base,
            max_bytes: 1 << 20,
        },
    )
    .await
    .expect("the oldest record held is readable");
    assert_eq!(page.records.first().map(|record| record.offset), Some(base));
    assert_eq!(page.next, store.tail_offset_now());
}
