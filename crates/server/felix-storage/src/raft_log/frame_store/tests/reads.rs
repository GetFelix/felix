//! A frame log read as a stream's log: what a client read skips, refuses
//! and resolves.

use super::*;
use crate::log::AppendOnlyLog;
use crate::log::Index;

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
/// of 1 MiB then dropped. The last step sizes the next, so a change in entry
/// size is followed at once.
#[test]
fn a_read_takes_as_many_entries_as_its_budget_holds() {
    let mut steps = ReadStep::default();
    assert_eq!(steps.next(1 << 20), ReadStep::FIRST);

    // Batch entries of 64 KiB: a 1 MiB page holds 16.
    steps.saw(8, 8 * 64 * 1024);
    assert_eq!(steps.next(1 << 20), 16);
    assert_eq!(steps.next(100), 1, "always at least one");

    // Entries of one small record: as many as a step takes.
    steps.saw(8, 8 * 100);
    assert_eq!(steps.next(1 << 20), ReadStep::MOST);

    // Entries that take no budget (blanks, trims) take a full step too.
    steps.saw(8, 0);
    assert_eq!(steps.next(1 << 20), ReadStep::MOST);
}

/// Append one entry of one record of `size` bytes at `index`.
async fn put_sized(store: &FrameStore, index: u64, size: usize) {
    let record = AppendRecord {
        payload: bytes::Bytes::from(vec![7u8; size]),
        timestamp_micros: 0,
        mark: RecordMark::None,
        publisher: None,
        headers: None,
    };
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(Index::new(index), vec![record], writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(appended.is_some());
}

/// **A catch-up page of large entries then small ones takes few steps.** The
/// step follows the last entries read, so the small entries after eight
/// 512 KiB ones are read 64 at a time, not one at a time until a running
/// average catches up. Each step is a `read_page` under the log's read lock.
#[tokio::test]
async fn a_page_of_large_then_small_entries_takes_few_steps() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    for index in 0..8 {
        put_sized(&store, index, 512 * 1024).await;
    }
    for index in 8..808 {
        put_sized(&store, index, 100).await;
    }
    let budget = 8 * 512 * 1024 + 64 * 1024;

    STEPS_TAKEN.with(|taken| taken.set(0));
    let entries = store
        .inner
        .read_entries(Index::new(0), budget)
        .expect("read");
    let steps = STEPS_TAKEN.with(|taken| taken.get());

    // The 64 KiB left holds 655 small entries, and the read stops past them.
    assert_eq!(entries.len(), 8 + 656);
    let indexes: Vec<u64> = entries.iter().map(|(index, _)| index.get()).collect();
    assert_eq!(indexes, (0..8 + 656).collect::<Vec<u64>>());
    assert!(steps <= 14, "{steps} steps for one page");
}

/// **Entries that hold no record take no budget** and are read in full steps:
/// a page over blanks and trims still returns the records between them.
#[tokio::test]
async fn a_page_over_entries_without_records_is_read_in_full_steps() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 1).await;
    for index in 1..200 {
        write(&store, index, &[RecordMark::Trim { floor: 0 }]).await;
    }
    put(&store, 200, 1).await;

    STEPS_TAKEN.with(|taken| taken.set(0));
    let (records, _) = store
        .inner
        .read_records(
            ReadRange {
                start: 0,
                max_bytes: 1 << 20,
            },
            TrimRecords::Skip,
        )
        .expect("read");
    let steps = STEPS_TAKEN.with(|taken| taken.get());
    assert_eq!(records.len(), 2, "{:?}", offsets(&records));
    assert!(steps <= 6, "{steps} steps over 200 entries");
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

/// **Tail-cache reads match cold segment reads across single records, packed
/// batches, offset-rule zero-offset entries, and tail-end reads, while head
/// trims and cuts fall back cleanly.**
#[tokio::test]
async fn tail_cache_reads_match_segment_reads_and_fall_back_on_trim_or_cut() {
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    let mut raft = RaftLog::on_frames(store, Codec, crate::raft_log::TailBudget::process())
        .expect("a Raft log");
    let store = raft.frame_store().clone();

    append_flushed(
        &mut raft,
        &[
            blank(1, 0),
            normal(1, 1, "one"),
            normal(1, 2, "rule"),
            blank(1, 3),
            normal(1, 4, "batch:3"),
            normal(1, 5, "trim:2"),
            normal(1, 6, "after"),
        ],
    )
    .await;
    store
        .save_committed(Index::new(6), 1)
        .await
        .expect("commit");
    RaftStore::sync(&store).await.expect("sync");

    // Probe full range, mid-batch start, post-trim start, and tail-end empty read.
    let mut cached_pages = Vec::new();
    for start in [2, 3, 4, 5, 6, store.tail_offset_now()] {
        let tail_before = store.tail_reads_for_tests();
        let disk_before = store.segment_page_reads_for_tests();
        let from_tail = AppendOnlyLog::read_range(
            &store,
            ReadRange {
                start,
                max_bytes: 1 << 20,
            },
        )
        .await
        .expect("tail read");
        assert_eq!(
            store.tail_reads_for_tests(),
            tail_before + 1,
            "start={start}"
        );
        assert_eq!(
            store.segment_page_reads_for_tests(),
            disk_before,
            "start={start}"
        );
        cached_pages.push((start, from_tail));
    }

    // Below the head trim floor must fall back to segments so `trim_headers` is preserved.
    let disk_before = store.segment_page_reads_for_tests();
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
        }) => assert_eq!(&headers[..], b"trim:2"),
        other => panic!("expected Trimmed fallback with headers, got {other:?}"),
    }
    assert_eq!(store.segment_page_reads_for_tests(), disk_before + 1);

    // Compare every cached result record-by-record against cold segment reads.
    store.clear_tail_for_tests();
    for (start, expected) in cached_pages {
        let disk_before = store.segment_page_reads_for_tests();
        let actual = AppendOnlyLog::read_range(
            &store,
            ReadRange {
                start,
                max_bytes: 1 << 20,
            },
        )
        .await
        .expect("disk read");
        assert_eq!(store.segment_page_reads_for_tests(), disk_before + 1);
        assert_eq!(
            actual.next, expected.next,
            "next mismatch for start={start}"
        );
        assert_eq!(
            actual.records.len(),
            expected.records.len(),
            "record count mismatch for start={start}"
        );
        for (a, b) in actual.records.iter().zip(&expected.records) {
            assert_eq!(a.offset, b.offset, "offset mismatch for start={start}");
            assert_eq!(
                a.timestamp_micros, b.timestamp_micros,
                "timestamp mismatch for start={start}"
            );
            assert_eq!(
                a.checksum, b.checksum,
                "checksum mismatch for start={start}"
            );
            assert_eq!(a.payload, b.payload, "payload mismatch for start={start}");
            assert_eq!(a.mark, b.mark, "mark mismatch for start={start}");
            assert_eq!(
                a.publisher, b.publisher,
                "publisher mismatch for start={start}"
            );
            assert_eq!(a.headers, b.headers, "headers mismatch for start={start}");
            assert_eq!(
                a.generation, b.generation,
                "generation mismatch for start={start}"
            );
        }
    }

    // Appending after clearing repopulates the tail, and truncating invalidates it.
    append_flushed(&mut raft, &[normal(1, 7, "tail-two")]).await;
    let tail_before = store.tail_reads_for_tests();
    let end = store.tail_offset_now();
    let page = AppendOnlyLog::read_range(
        &store,
        ReadRange {
            start: end - 1,
            max_bytes: 1 << 20,
        },
    )
    .await
    .expect("tail read");
    assert_eq!(store.tail_reads_for_tests(), tail_before + 1);
    assert_eq!(page.records[0].payload.as_ref(), b"tail-two");

    RaftStore::truncate(&store, Index::new(7))
        .await
        .expect("truncate");
    let disk_before = store.segment_page_reads_for_tests();
    let after_cut = AppendOnlyLog::read_range(
        &store,
        ReadRange {
            start: end - 1,
            max_bytes: 1 << 20,
        },
    )
    .await
    .expect("read after cut");
    assert_eq!(store.segment_page_reads_for_tests(), disk_before + 1);
    assert!(after_cut.records.is_empty());
}
