//! Followers keep the generation that wrote each record, never their own.
use felix_storage::log::{FsyncMode, LogConfig, LogRecord, UNKNOWN_WRITER};
use felix_wire::internal::GenerationStart;
use tempfile::TempDir;

use super::*;
use crate::durable::DurableStorage;

/// A stream log holding one record of an unknown writer at offset 0.
async fn stream_log(shard: u32) -> (StreamLog, TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = DurableStorage::open(
        dir.path(),
        LogConfig {
            segment_size_bytes: 256,
            index_spacing_bytes: 256,
            fsync_mode: FsyncMode::OnCommit,
            preallocate_segments: false,
            ..LogConfig::default()
        },
    )
    .expect("storage");
    let log = storage
        .open_stream(TENANT, NAMESPACE, STREAM, shard)
        .expect("open the shard log");
    log.append(&[Bytes::from(vec![0u8; 512])])
        .await
        .expect("filler");
    (log, dir)
}

/// Make `log` lead `generation` from its tail, as a leader does before it serves.
async fn lead(log: &StreamLog, generation: u64) {
    log.accept_generation(generation, Some("a"))
        .await
        .expect("accept");
    let tail = log.tail_offset().await.expect("tail");
    log.record_generation(generation, tail).expect("record");
    log.lead_at(generation);
}

async fn read_all(log: &StreamLog) -> Vec<LogRecord> {
    log.read_from(0, 1 << 20).await.expect("read")
}

fn stamps(records: &[LogRecord]) -> Vec<u64> {
    records.iter().map(|record| record.generation).collect()
}

fn start(generation: u64, start_offset: u64) -> GenerationStart {
    GenerationStart {
        generation,
        start_offset,
    }
}

/// Ship `records` (a slice of a log) the way the shipper would, with the
/// writers their stamps give, into `to`.
async fn copy(to: &StreamLog, records: &[LogRecord]) -> std::result::Result<Applied, Divergence> {
    let (writers, covered) = writers_to_wire(records);
    assert_eq!(covered, records.len());
    let payloads: Vec<Bytes> = records.iter().map(|r| r.payload.clone()).collect();
    let checksum = felix_wire::internal::batch_checksum(&payloads, &[], &[], &[]);
    let times: Vec<u64> = records.iter().map(|r| r.timestamp_micros).collect();
    apply(
        to,
        records[0].offset,
        checksum,
        &payloads,
        &[],
        &[],
        &times,
        None,
        Some(&writers),
    )
    .await
    .expect("apply")
}

/// A log holding `values` from offset 1, written by `generation`. A log
/// that is not a Raft log stamps only what a sender names.
async fn leader_of(values: &[&str], generation: u64) -> (StreamLog, TempDir) {
    let (log, dir) = stream_log(0).await;
    let written: Vec<LogRecord> = batch(values)
        .into_iter()
        .zip(1u64..)
        .map(|(payload, offset)| LogRecord {
            payload,
            ..record(offset, generation)
        })
        .collect();
    copy(&log, &written).await.expect("applied");
    (log, dir)
}

/// A follower takes records 0..5 from the leader of generation 3, accepts
/// generation 4 from another node, and then gets 5..10 from that node, which
/// holds a copy of the leader's log. The records were all written at
/// generation 3, so that is what the follower must store for them.
#[tokio::test]
async fn a_follower_keeps_the_generation_that_wrote_the_records() {
    let values: Vec<String> = (0..10).map(|n| format!("r{n}")).collect();
    let refs: Vec<&str> = values.iter().map(String::as_str).collect();
    let (leader, _l) = leader_of(&refs, 3).await;
    let led = read_all(&leader).await[1..].to_vec();
    assert_eq!(stamps(&led), vec![3; 10]);

    let (follower, _f) = stream_log(1).await;
    copy(&follower, &led[..5]).await.expect("applied");
    follower
        .accept_generation(4, Some("n"))
        .await
        .expect("accept");
    follower.record_generation(4, 6).expect("record");

    // The other node holds a copy and ships what the follower lacks.
    let (node, _n) = stream_log(2).await;
    copy(&node, &led).await.expect("applied");
    let held = read_all(&node).await[1..].to_vec();
    copy(&follower, &held[5..]).await.expect("applied");

    assert_eq!(stamps(&read_all(&follower).await[1..]), stamps(&led));
}

/// A batch that does not say who wrote it is stored as written by an
/// unknown writer, never by a generation the follower leads: a log that is
/// not a Raft log stamps nothing it cannot vouch for.
#[tokio::test]
async fn a_batch_without_writers_is_stored_as_unknown_writers() {
    let (follower, _f) = stream_log(0).await;
    lead(&follower, 4).await;
    let payloads = batch(&["a", "b"]);
    let checksum = felix_wire::internal::batch_checksum(&payloads, &[], &[], &[]);
    apply(&follower, 1, checksum, &payloads, &[], &[], &[], None, None)
        .await
        .expect("apply")
        .expect("stored");
    assert_eq!(
        stamps(&read_all(&follower).await[1..]),
        vec![UNKNOWN_WRITER; 2]
    );
}

/// A writer below the generation of the record before it is a divergence,
/// and nothing is stored.
#[tokio::test]
async fn a_writer_below_the_floor_is_a_divergence() {
    let (follower, _f) = stream_log(0).await;
    let payloads = batch(&["a", "b", "c"]);
    let checksum = felix_wire::internal::batch_checksum(&payloads, &[], &[], &[]);
    apply(
        &follower,
        1,
        checksum,
        &payloads,
        &[],
        &[],
        &[],
        None,
        Some(&[start(5, 1)]),
    )
    .await
    .expect("apply")
    .expect("stored");

    let payloads = batch(&["d", "e"]);
    let checksum = felix_wire::internal::batch_checksum(&payloads, &[], &[], &[]);
    let refused = apply(
        &follower,
        4,
        checksum,
        &payloads,
        &[],
        &[],
        &[],
        None,
        Some(&[start(4, 4)]),
    )
    .await
    .expect("apply")
    .expect_err("refused");
    assert_eq!(
        refused,
        Divergence::GenerationBelowFloor {
            offset: 4,
            generation: 4,
            floor: 5
        }
    );
    assert_eq!(follower.tail_offset().await.expect("tail"), 4);
}

fn record(offset: u64, generation: u64) -> LogRecord {
    LogRecord {
        offset,
        timestamp_micros: 0,
        checksum: 0,
        payload: Bytes::new(),
        mark: RecordMark::None,
        publisher: None,
        headers: None,
        generation,
    }
}

#[test]
fn writers_merge_equal_generations_and_start_at_the_first_record() {
    let records: Vec<_> = [(7, 2), (8, 2), (9, 3), (10, 3), (11, 5)]
        .into_iter()
        .map(|(offset, generation)| record(offset, generation))
        .collect();
    let (runs, covered) = writers_to_wire(&records);
    assert_eq!(runs, vec![start(2, 7), start(3, 9), start(5, 11)]);
    assert_eq!(covered, 5);
}

#[test]
fn unstamped_records_go_as_unknown_writers() {
    let records = vec![
        record(10, UNKNOWN_WRITER),
        record(11, UNKNOWN_WRITER),
        record(12, 2),
        record(13, 3),
        record(14, UNKNOWN_WRITER),
    ];
    let (runs, covered) = writers_to_wire(&records);
    assert_eq!(
        runs,
        vec![start(UNKNOWN_WRITER, 10), start(2, 12), start(3, 13)]
    );
    // An unknown writer after a known one is a fall: it starts the next batch.
    assert_eq!(covered, 4);
    let (runs, covered) = writers_to_wire(&records[4..]);
    assert_eq!((runs, covered), (vec![start(UNKNOWN_WRITER, 14)], 1));
}

/// Replicas' histories can disagree about records of unknown writers: one
/// labels offset 12 with 5, another with 4. A follower that stamped 12 at 5
/// and then hears from a leader whose own copies are unstamped must not be
/// halted below its floor: the leader sends them as unknown writers, and the
/// follower stores them as such.
#[tokio::test]
async fn inherited_records_never_put_a_healthy_follower_below_its_floor() {
    let (follower, _f) = stream_log(0).await;
    let stamped: Vec<LogRecord> = batch(&["a", "b"])
        .into_iter()
        .zip(1u64..)
        .map(|(payload, offset)| LogRecord {
            payload,
            ..record(offset, 5)
        })
        .collect();
    copy(&follower, &stamped).await.expect("applied");

    // The new leader holds 3..5 unstamped, and its history says
    // generation 4 wrote them.
    let inherited: Vec<LogRecord> = batch(&["c", "d"])
        .into_iter()
        .zip(3u64..)
        .map(|(payload, offset)| LogRecord {
            payload,
            ..record(offset, UNKNOWN_WRITER)
        })
        .collect();
    copy(&follower, &inherited)
        .await
        .expect("not below the floor");
    assert_eq!(
        stamps(&read_all(&follower).await[1..]),
        vec![5, 5, UNKNOWN_WRITER, UNKNOWN_WRITER]
    );

    // The floor is still 5: a known writer below it is refused.
    let below: Vec<LogRecord> = batch(&["e"])
        .into_iter()
        .map(|payload| LogRecord {
            payload,
            ..record(5, 4)
        })
        .collect();
    assert!(matches!(
        copy(&follower, &below).await,
        Err(Divergence::GenerationBelowFloor { floor: 5, .. })
    ));
}

#[test]
fn a_fall_cuts_the_batch_before_it() {
    let records = vec![record(4, 3), record(5, 3), record(6, 2)];
    let (runs, covered) = writers_to_wire(&records);
    assert_eq!(runs, vec![start(3, 4)]);
    assert_eq!(covered, 2);
    assert_eq!(writers_to_wire(&[]), (Vec::new(), 0));
}
