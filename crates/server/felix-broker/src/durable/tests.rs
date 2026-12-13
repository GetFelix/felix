use felix_storage::log::FsyncMode;
use tempfile::tempdir;

use super::*;

fn config() -> LogConfig {
    LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        ..LogConfig::default()
    }
}

fn payloads(values: &[&str]) -> Vec<Bytes> {
    values
        .iter()
        .map(|v| Bytes::copy_from_slice(v.as_bytes()))
        .collect()
}

#[tokio::test]
async fn appends_are_assigned_contiguous_offsets() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(dir.path(), config()).expect("open");
    let log = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");

    let first = log.append(&payloads(&["a", "b"])).await.expect("append");
    assert_eq!((first.first_offset, first.last_offset), (0, 1));
    let second = log.append(&payloads(&["c"])).await.expect("append");
    assert_eq!((second.first_offset, second.last_offset), (2, 2));
    assert_eq!(log.tail_offset().await.expect("tail"), 3);
}

#[tokio::test]
async fn an_empty_batch_is_rejected() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(dir.path(), config()).expect("open");
    let log = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");
    assert!(matches!(
        log.append(&[]).await.expect_err("empty"),
        BrokerError::Storage(_)
    ));
}

#[tokio::test]
async fn reopening_the_same_stream_shares_one_log() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(dir.path(), config()).expect("open");
    let first = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");
    let again = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");

    first.append(&payloads(&["one"])).await.expect("append");
    let result = again.append(&payloads(&["two"])).await.expect("append");
    // A second writer over the same directory would have restarted at zero.
    assert_eq!(result.first_offset, 1);
}

#[tokio::test]
async fn different_streams_are_isolated() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(dir.path(), config()).expect("open");
    let orders = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");
    let events = storage
        .open_stream("t1", "default", "events", 0)
        .expect("stream");
    let shard_one = storage
        .open_stream("t1", "default", "orders", 1)
        .expect("stream");

    orders.append(&payloads(&["o"])).await.expect("append");
    assert_eq!(events.tail_offset().await.expect("tail"), 0);
    assert_eq!(shard_one.tail_offset().await.expect("tail"), 0);
}

#[tokio::test]
async fn records_are_readable_after_reopening_storage() {
    let dir = tempdir().expect("dir");
    {
        let storage = DurableStorage::open(dir.path(), config()).expect("open");
        let log = storage
            .open_stream("t1", "default", "orders", 0)
            .expect("stream");
        log.append(&payloads(&["persisted", "twice"]))
            .await
            .expect("append");
        storage.shutdown().await.expect("shutdown");
    }

    let storage = DurableStorage::open(dir.path(), config()).expect("reopen");
    let log = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");
    let records = log.read_from(0, usize::MAX).await.expect("read");
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].payload, Bytes::from_static(b"persisted"));
    assert_eq!(records[1].payload, Bytes::from_static(b"twice"));
    assert_eq!(log.tail_offset().await.expect("tail"), 2);
}

#[tokio::test]
async fn on_commit_is_durable_by_the_time_append_returns() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(
        dir.path(),
        LogConfig {
            fsync_mode: FsyncMode::OnCommit,
            ..config()
        },
    )
    .expect("open");
    let log = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");

    let result = log.append(&payloads(&["a", "b"])).await.expect("append");
    assert!(log.durable_offset() > result.last_offset);
    assert_eq!(log.unsynced_bytes(), 0);
}

#[tokio::test]
async fn offset_for_time_finds_the_first_record_at_or_after_a_time() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(dir.path(), config()).expect("open");
    let log = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");
    let order = Arc::new(CommitSequencer::new(0));
    for (values, time) in [(&["a"][..], 100), (&["b", "c"][..], 200), (&["d"][..], 300)] {
        let (pending, turn) = log
            .begin_append(&payloads(values), &[], None, time, &order)
            .await
            .expect("append");
        log.commit(&pending).await.expect("commit");
        drop(turn);
    }
    let tail = log.tail_offset().await.expect("tail");
    assert_eq!(tail, 4);

    let at = |time| log.offset_for_time(time, tail);
    assert_eq!(at(0).await.expect("search"), Some((0, 100)));
    assert_eq!(at(100).await.expect("search"), Some((0, 100)));
    assert_eq!(at(101).await.expect("search"), Some((1, 200)));
    assert_eq!(at(250).await.expect("search"), Some((3, 300)));
    assert_eq!(at(301).await.expect("search"), None);
    // A record at or past the bound is not committed yet, so not an answer.
    assert_eq!(log.offset_for_time(250, 3).await.expect("search"), None);
    // Each record reads back with the time its batch was stamped with.
    let records = log.read_from(0, usize::MAX).await.expect("read");
    let times: Vec<u64> = records.iter().map(|r| r.timestamp_micros).collect();
    assert_eq!(times, [100, 200, 200, 300]);
}

/// One record of each v9 kind with a client record after it, in a v9
/// segment.
async fn append_v9_kinds(log: &StreamLog, after: &'static str) {
    let records: Vec<AppendRecord> = [
        (RecordMark::Membership, "set"),
        (RecordMark::CounterDelta, "add"),
        (RecordMark::CounterCheckpoint, "sums"),
        (RecordMark::None, after),
    ]
    .into_iter()
    .map(|(mark, payload)| AppendRecord {
        payload: Bytes::from(payload),
        timestamp_micros: 1,
        mark,
        publisher: None,
        headers: None,
    })
    .collect();
    log.append_at_generation_for_tests(&records, 1)
        .await
        .expect("v9 append");
}

/// **A replay never returns a membership or counter record.** Each keeps its
/// offset, so the records around them sit at their own offsets with a gap
/// between, and a read that starts on one of them returns the next client
/// record, not an empty page.
#[tokio::test]
async fn a_read_leaves_out_membership_and_counter_records() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(dir.path(), config()).expect("open");
    let log = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");
    log.append(&payloads(&["a"])).await.expect("append");
    append_v9_kinds(&log, "b").await;

    let seen = |records: Vec<LogRecord>| -> Vec<(Offset, Bytes)> {
        records.into_iter().map(|r| (r.offset, r.payload)).collect()
    };
    assert_eq!(
        seen(log.read_from(0, usize::MAX).await.expect("read")),
        vec![(0, Bytes::from("a")), (4, Bytes::from("b"))]
    );
    for start in 1..=3 {
        assert_eq!(
            seen(log.read_from(start, 1).await.expect("read")),
            vec![(4, Bytes::from("b"))],
            "from {start}"
        );
    }
}

/// The client records end before trailing membership and counter records,
/// so a reader waiting for the tail is not left waiting on them.
#[tokio::test]
async fn the_event_end_steps_back_over_membership_and_counter_records() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(dir.path(), config()).expect("open");
    let log = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");
    log.append(&payloads(&["a"])).await.expect("append");
    append_v9_kinds(&log, "b").await;
    let records: Vec<AppendRecord> = [RecordMark::Membership, RecordMark::CounterCheckpoint]
        .into_iter()
        .map(|mark| AppendRecord {
            payload: Bytes::from_static(b"x"),
            timestamp_micros: 1,
            mark,
            publisher: None,
            headers: None,
        })
        .collect();
    log.append_at_generation_for_tests(&records, 1)
        .await
        .expect("v9 append");

    assert_eq!(log.tail_offset().await.expect("tail"), 7);
    assert_eq!(log.event_end(0, 7).await.expect("end"), 5);
}

/// `marks` as v9 records, each with its payload.
async fn append_v9_marked(log: &StreamLog, marks: &[(RecordMark, &'static str)]) {
    let records: Vec<AppendRecord> = marks
        .iter()
        .map(|(mark, payload)| AppendRecord {
            payload: Bytes::from(*payload),
            timestamp_micros: 1,
            mark: *mark,
            publisher: None,
            headers: None,
        })
        .collect();
    log.append_at_generation_for_tests(&records, 1)
        .await
        .expect("v9 append");
}

fn cond(position: u32, len: u32) -> RecordMark {
    RecordMark::CondPiece(felix_storage::log::CondPiece { position, len })
}

/// **A read never returns part of a conditional batch.** A batch cut by a
/// blank where its last piece belonged is skipped like the blank, wherever
/// the read starts; a whole batch reads back whole; a batch the log ends
/// inside is undecided and not returned. The event end steps back over the
/// cut and the undecided pieces, so a reader waiting on them does not wait
/// for records that never come.
#[tokio::test]
async fn a_read_skips_a_cut_conditional_batch_and_stops_before_an_undecided_one() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(dir.path(), config()).expect("open");
    let log = storage
        .open_stream("t1", "default", "orders", 0)
        .expect("stream");
    append_v9_marked(
        &log,
        &[
            (RecordMark::None, "a"),
            (cond(0, 3), "c0"),
            (cond(1, 3), "c1"),
            (RecordMark::GenerationStart, "blank"),
            (cond(0, 2), "w0"),
            (cond(1, 2), "w1"),
            (RecordMark::None, "b"),
        ],
    )
    .await;
    let seen = |records: Vec<LogRecord>| -> Vec<Offset> {
        records.into_iter().map(|r| r.offset).collect()
    };
    assert_eq!(
        seen(log.read_from(0, usize::MAX).await.expect("read")),
        [0, 4, 5, 6]
    );
    for start in 1..=4 {
        assert_eq!(
            seen(log.read_from(start, 1).await.expect("read")),
            [4, 5],
            "from {start}: the whole batch, not the cut one"
        );
    }
    assert_eq!(log.event_end(0, 4).await.expect("end"), 1, "past the cut");
    assert_eq!(log.event_end(0, 7).await.expect("end"), 7);

    // A batch the log ends inside.
    append_v9_marked(&log, &[(cond(0, 3), "u0"), (cond(1, 3), "u1")]).await;
    assert_eq!(
        seen(log.read_from(0, usize::MAX).await.expect("read")),
        [0, 4, 5, 6]
    );
    assert!(log.read_from(7, usize::MAX).await.expect("read").is_empty());
    let page = log.read_log_from(6, usize::MAX).await.expect("read");
    assert_eq!(page.next, 7, "the page stops at the undecided batch");
    assert_eq!(log.event_end(0, 9).await.expect("end"), 7);
}

/// **A shard opened at a base begins there, and an existing shard keeps the
/// base of its own first segment**: a replica receiving a shard trimmed
/// everywhere starts where the surviving records do, and asking again with
/// another base never rewrites a log that is already there.
#[tokio::test]
async fn a_shard_opened_at_a_base_begins_there_and_keeps_it() {
    let dir = tempdir().expect("dir");
    let storage = DurableStorage::open(dir.path(), config()).expect("open");
    let log = storage
        .open_stream_at("t1", "default", "orders", 0, 100)
        .expect("stream at 100");
    assert_eq!(log.tail_offset().await.expect("tail"), 100);
    let appended = log.append(&payloads(&["a"])).await.expect("append");
    assert_eq!(appended.first_offset, 100);
    storage.shutdown().await.expect("shutdown");
    // A restart: nothing of the first run is left.
    drop((log, storage));

    let storage = DurableStorage::open(dir.path(), config()).expect("reopen");
    let again = storage
        .open_stream_at("t1", "default", "orders", 0, 5)
        .expect("existing stream");
    assert_eq!(
        again.tail_offset().await.expect("tail"),
        101,
        "the base on disk wins"
    );
}

#[cfg(feature = "raft")]
pub(crate) mod frames {
    use felix_storage::raft_log::frame_log::FrameLogConfig;
    use felix_storage::raft_log::{FrameStore, FrameStoreConfig};

    use super::*;

    fn store(dir: &std::path::Path) -> FrameStore {
        let config = FrameStoreConfig {
            frames: FrameLogConfig {
                segment_bytes: 1 << 20,
                index_spacing_bytes: 4096,
                preallocate: false,
                repair_checksum_tail: false,
            },
            fsync_mode: FsyncMode::None,
        };
        FrameStore::open(dir, "t/ns/raft/0", config).expect("open")
    }

    fn record(payload: &'static str, mark: RecordMark) -> AppendRecord {
        AppendRecord {
            payload: Bytes::from_static(payload.as_bytes()),
            timestamp_micros: 0,
            mark,
            publisher: None,
            headers: None,
        }
    }

    async fn filled(dir: &std::path::Path) -> StreamLog {
        let frames = store(dir);
        let records = vec![
            record("a", RecordMark::None),
            record("gen", RecordMark::GenerationStart),
            record("b", RecordMark::None),
        ];
        frames
            .append_for_tests(felix_storage::log::Index::ZERO, records, 1)
            .await
            .expect("append");
        StreamLog::from_frames(frames)
    }

    /// [`filled`]'s records, re-formed: the base ends at offset 3, and the
    /// epoch from index 20 starts at offset 20 with one record, `c`.
    pub(crate) async fn reformed(dir: &std::path::Path) -> StreamLog {
        reformed_losing(dir, None).await
    }

    /// [`reformed`], with the re-form recording that offsets from the base's
    /// end up to `lost_end` were committed and lost.
    pub(crate) async fn reformed_losing(dir: &std::path::Path, lost_end: Option<u64>) -> StreamLog {
        let frames = store(dir);
        let records = vec![
            record("a", RecordMark::None),
            record("gen", RecordMark::GenerationStart),
            record("b", RecordMark::None),
        ];
        frames
            .append_for_tests(felix_storage::log::Index::ZERO, records, 1)
            .await
            .expect("append");
        frames.close().await.expect("close");
        drop(frames);
        let base_last = felix_storage::log::Index::new(2);
        let first = felix_storage::log::Index::new(20);
        FrameStore::re_form_lost_for_tests(dir, base_last, 3, first, None, lost_end)
            .expect("re-form");
        let frames = store(dir);
        frames.open_epoch_for_tests(first).await.expect("epoch");
        frames
            .append_for_tests(first, vec![record("c", RecordMark::None)], 2)
            .await
            .expect("append");
        StreamLog::from_frames(frames)
    }

    /// **A run over a re-form's gap is skipped by the re-form; any other run
    /// is a removal.** A reader is told which, so it can tell the broker's
    /// own records and retention from offsets a re-form passed over.
    #[tokio::test]
    async fn a_run_over_a_reform_gap_is_skipped_by_the_reform() {
        let dir = tempdir().expect("dir");
        let log = reformed(dir.path()).await;
        let seen: Vec<_> = log
            .read_from(0, 1 << 20)
            .await
            .expect("read")
            .iter()
            .map(|r| r.offset)
            .collect();
        assert_eq!(seen, [0, 2, 20]);
        assert_eq!(
            log.skip_reason(3..20),
            felix_wire::SkipReason::SkippedByReform
        );
        assert_eq!(
            log.skip_reason(1..20),
            felix_wire::SkipReason::SkippedByReform
        );
        assert_eq!(log.skip_reason(1..2), felix_wire::SkipReason::Removed);
        assert_eq!(log.skip_reason(20..20), felix_wire::SkipReason::Removed);
    }

    /// **Offsets a re-form lost are reported lost**, the rest of its jump
    /// skipped. The control plane saw offsets 3 to 9 committed, and the base
    /// ends at 3: a reader passing over any of them is told acknowledged
    /// records are gone, not only that a re-form moved past them.
    #[tokio::test]
    async fn a_run_over_a_reform_loss_is_lost_in_reform() {
        let dir = tempdir().expect("dir");
        let log = reformed_losing(dir.path(), Some(10)).await;
        assert_eq!(log.skip_reason(3..20), felix_wire::SkipReason::LostInReform);
        assert_eq!(log.skip_reason(9..10), felix_wire::SkipReason::LostInReform);
        assert_eq!(
            log.skip_reason(10..20),
            felix_wire::SkipReason::SkippedByReform
        );
        assert_eq!(log.skip_reason(1..2), felix_wire::SkipReason::Removed);
    }

    #[tokio::test]
    async fn a_frame_log_reads_data_records_and_skips_the_rest() {
        let dir = tempdir().expect("dir");
        let log = filled(dir.path()).await;

        let records = log.read_from(0, 1 << 20).await.expect("read");
        let seen: Vec<_> = records
            .iter()
            .map(|r| (r.offset, r.payload.clone()))
            .collect();
        assert_eq!(
            seen,
            [(0, Bytes::from_static(b"a")), (2, Bytes::from_static(b"b"))]
        );
        assert_eq!(log.tail_offset().await.expect("tail"), 3);
        assert_eq!(log.settled_tail_offset().await.expect("tail"), 3);
        assert_eq!((log.physical_base(), log.readable_base()), (0, 0));
        assert!(log.holds_no_client_record(1).await.expect("classify"));
        assert!(!log.holds_no_client_record(2).await.expect("classify"));
        assert_eq!(log.event_end(0, 3).await.expect("end"), 3);
        assert!(log.disk_log().is_none());
        assert!(log.poisoned_read_end().is_none());
        assert!(!log.is_closed());
    }

    #[tokio::test]
    async fn a_frame_log_refuses_what_only_a_record_log_does() {
        let dir = tempdir().expect("dir");
        let log = filled(dir.path()).await;

        let refused = |result: Result<()>| match result {
            Err(BrokerError::Storage(detail)) => assert!(detail.contains("Raft log"), "{detail}"),
            other => panic!("not refused: {other:?}"),
        };
        refused(log.append(&payloads(&["x"])).await.map(drop));
        refused(log.truncate(1).await);
        refused(log.rebuild_at(0).await);
        refused(log.enforce_retention_now().await.map(drop));
        refused(log.record_generation(2, 3).map(drop));
        refused(log.advance_commit_offset(1).await);
        // Nothing was written.
        assert_eq!(log.tail_offset().await.expect("tail"), 3);
        assert_eq!((log.flushes(), log.unsynced_bytes()), (0, 0));
        assert!(log.generations().is_empty());
        log.sync().await.expect("sync");
        log.wait_durable(3).await.expect("durable");
    }
}
