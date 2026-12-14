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

/// **A read steps by the size of what it reads.** It starts with a few
/// entries, then takes only as many as the rest of its budget holds, up to
/// 64. Taking 64 batch entries at a time read and decoded megabytes a page
/// of 1 MiB then dropped.
#[test]
fn a_read_takes_as_many_entries_as_its_budget_holds() {
    use crate::segment::frame::{Frame, FrameBody, FrameKind, FrameRecord};
    let frame = |records: u32, bytes: usize| {
        let payload = bytes::Bytes::from(vec![0u8; bytes]);
        Frame {
            switched: true,
            kind: FrameKind::Data { producer: None },
            index: Index::new(1),
            generation: 1,
            base_offset: 0,
            body: FrameBody::Records(
                (0..records)
                    .map(|_| FrameRecord {
                        timestamp_micros: 0,
                        payload: payload.clone(),
                        headers: None,
                        publisher: None,
                    })
                    .collect(),
            ),
        }
    };
    let mut steps = ReadStep::default();
    assert_eq!(steps.next(1 << 20), ReadStep::FIRST);

    // Batch entries of 64 records of 1 KiB: a 1 MiB page holds 16.
    steps.saw(&vec![frame(64, 1024); 8]);
    assert_eq!(steps.next(1 << 20), 16);
    assert_eq!(steps.next(100), 1, "always at least one");

    // Entries of one small record: as many as a step takes.
    let mut small = ReadStep::default();
    small.saw(&vec![frame(1, 100); 8]);
    assert_eq!(small.next(1 << 20), ReadStep::MOST);
}

/// **Pages over batch entries return every record once, in order**, with a
/// budget that ends pages inside entries and steps sized by the entries.
#[tokio::test]
async fn pages_over_batch_entries_return_every_record_once() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 1).await;
    let mut next = 1u64;
    for entry in 0..40u64 {
        let records = (0..16u8)
            .map(|at| AppendRecord {
                payload: bytes::Bytes::from(vec![at; 1000]),
                timestamp_micros: entry,
                mark: RecordMark::None,
                publisher: None,
                headers: None,
            })
            .collect();
        store
            .append_batch_for_tests(Index::new(1 + entry), records, 1)
            .await
            .expect("batch");
        next += 16;
    }
    store
        .save_committed(Index::new(40), 1)
        .await
        .expect("commit");
    RaftStore::sync(&store).await.expect("sync");

    let mut at = 0;
    let mut read = Vec::new();
    while at < next {
        let page = AppendOnlyLog::read_range(
            &store,
            ReadRange {
                start: at,
                max_bytes: 5_500,
            },
        )
        .await
        .expect("read");
        assert!(!page.records.is_empty(), "a page at {at}");
        // A page stops at the record that reaches its budget.
        let before_last: usize = page.records[..page.records.len() - 1]
            .iter()
            .map(|record| record.payload.len())
            .sum();
        assert!(before_last < 5_500, "{before_last} bytes before the last");
        read.extend(offsets(&page.records));
        at = page.next;
    }
    assert_eq!(read, (0..next).collect::<Vec<_>>());
}

/// **An entry older than the offsets memory keeps resolves from its frame.**
/// Each batch entry starts an offset run and only the newest are kept
/// (#3846), so the first entries' offsets, and a read from inside one,
/// come from the log.
#[tokio::test]
async fn offsets_older_than_memory_keeps_are_read_from_frames() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 1).await;
    let entries = 2 * crate::log::position::KEEP_RUNS as u64 + 10;
    for entry in 0..entries {
        let records = (0..3u8)
            .map(|at| AppendRecord {
                payload: bytes::Bytes::from(vec![at; 4]),
                timestamp_micros: entry,
                mark: RecordMark::None,
                publisher: None,
                headers: None,
            })
            .collect();
        store
            .append_batch_for_tests(Index::new(1 + entry), records, 1)
            .await
            .expect("batch");
    }
    assert!(
        store.inner.positions.known_from() > Index::new(2),
        "the oldest runs were dropped"
    );
    // Entry 2 is the second batch entry: offsets 4 to 6.
    assert_eq!(
        store.next_offset_after(Index::new(2)).expect("offset"),
        Some(7)
    );
    assert_eq!(
        store
            .next_offset_after(Index::new(entries))
            .expect("offset"),
        Some(1 + 3 * entries)
    );
    store
        .save_committed(Index::new(entries), 1)
        .await
        .expect("commit");
    let page = AppendOnlyLog::read_range(
        &store,
        ReadRange {
            start: 5,
            max_bytes: 8,
        },
    )
    .await
    .expect("read");
    assert_eq!(offsets(&page.records), [5, 6]);
}
