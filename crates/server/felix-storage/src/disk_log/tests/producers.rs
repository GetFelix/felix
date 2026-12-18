//! Producer state derived from the log: what a restart, a truncation and
//! retention leave behind, and how much of the log an open has to read.

use super::*;
use crate::disk_log::{ForgottenProducers, ProducerSequence, crash_point};
use crate::log::Index;
use crate::log::{PayloadDigest, RecordMark};

/// One idempotent batch, marked as the broker marks it.
fn marked(producer: u64, sequence: u64, payloads: &[&str]) -> Vec<AppendRecord> {
    payloads
        .iter()
        .zip(RecordMark::for_batch(producer, sequence, payloads.len()))
        .map(|(payload, mark)| AppendRecord {
            mark,
            ..record(payload)
        })
        .collect()
}

/// Enough batches from producer 1 to roll several segments; returns the
/// offsets batch `i` landed at.
async fn fill(log: &DiskLog, batches: u64) -> Vec<(u64, u64)> {
    let mut landed = Vec::new();
    for sequence in 0..batches {
        let result = log
            .append(&marked(1, sequence, FILLED))
            .await
            .expect("append");
        landed.push((result.first_offset, result.last_offset));
    }
    landed
}

/// The payloads of every batch [`fill`] writes.
const FILLED: &[&str] = &["a", "b"];

fn digest(payloads: &[&str]) -> Option<PayloadDigest> {
    Some(PayloadDigest::of(payloads))
}

fn snapshot_path(dir: &TempDir) -> std::path::PathBuf {
    dir.path()
        .join(crate::disk_log::producers::snapshot_file_name())
}

#[tokio::test]
async fn marks_are_read_back_with_their_records() {
    let dir = tempdir().expect("dir");
    let log = open(&dir, FsyncMode::None);
    log.append(&records(&["plain"])).await.expect("append");
    log.append(&marked(5, 0, &["x", "y"]))
        .await
        .expect("append");

    let read = log
        .read_range(ReadRange {
            start: 0,
            max_bytes: usize::MAX,
        })
        .await
        .expect("read")
        .records;
    let marks: Vec<RecordMark> = read.iter().map(|record| record.mark).collect();
    let expected: Vec<RecordMark> = std::iter::once(RecordMark::None)
        .chain(RecordMark::for_batch(5, 0, 2))
        .collect();
    assert_eq!(marks, expected);
    assert_eq!(read[2].payload.as_ref(), b"y");
}

#[tokio::test]
async fn a_producer_is_known_again_after_a_restart() {
    let dir = tempdir().expect("dir");
    {
        let log = open(&dir, FsyncMode::OnCommit);
        log.append(&marked(5, 0, &["a"])).await.expect("append");
        log.append(&marked(5, 1, &["b", "c"]))
            .await
            .expect("append");
        log.shutdown().await.expect("shutdown");
    }
    let log = open(&dir, FsyncMode::OnCommit);
    assert_eq!(
        log.producer_sequence(5, 1),
        ProducerSequence::Held {
            first: 1,
            last: 2,
            digest: digest(&["b", "c"]),
        }
    );
    assert_eq!(log.producer_sequence(5, 2), ProducerSequence::Next);
}

/// The highest producer in a range is read from the records, so a restart
/// gives the same answer. The Kafka listener fences an older epoch by it.
#[tokio::test]
async fn the_highest_known_producer_in_a_range_survives_a_restart() {
    let dir = tempdir().expect("dir");
    {
        let log = open(&dir, FsyncMode::OnCommit);
        for producer in [0x10, 0x12, 0x20] {
            log.append(&marked(producer, 0, &["a"]))
                .await
                .expect("append");
        }
        assert_eq!(log.producer_highest_known(0x10..=0x1f), Some(0x12));
        log.shutdown().await.expect("shutdown");
    }
    let log = open(&dir, FsyncMode::OnCommit);
    assert_eq!(log.producer_highest_known(0x10..=0x1f), Some(0x12));
    assert_eq!(log.producer_highest_known(0x13..=0x1f), None);
}

/// The snapshot saved at each rollover is what keeps an open from reading the
/// whole log: with it current, the sealed segments are not read at all, which
/// shows here as a damaged sealed record going unnoticed. Without it the open
/// has to read them, and finds the damage.
#[tokio::test]
async fn with_a_current_snapshot_an_open_reads_only_the_active_segment() {
    let dir = tempdir().expect("dir");
    let landed = {
        let log = open(&dir, FsyncMode::OnCommit);
        let landed = fill(&log, 12).await;
        assert!(log.segments().len() > 3, "expected rollovers");
        log.shutdown().await.expect("shutdown");
        landed
    };
    assert!(snapshot_path(&dir).exists(), "a rollover saves a snapshot");

    // Damage the first record's payload in the oldest segment. Recovery only
    // checks a sealed segment's last records, so only a read reaches it.
    let oldest = dir.path().join(crate::segment::segment_file_name(0));
    let mut bytes = std::fs::read(&oldest).expect("read segment");
    let payload_at = (crate::segment::SEGMENT_HEADER_LEN
        + crate::segment::RECORD_HEADER_LEN
        + crate::segment::PRODUCER_TAG_LEN) as usize;
    bytes[payload_at] ^= 0xff;
    std::fs::write(&oldest, &bytes).expect("write segment");

    let log = open(&dir, FsyncMode::OnCommit);
    let (first, last) = landed[11];
    assert_eq!(
        log.producer_sequence(1, 11),
        ProducerSequence::Held {
            first,
            last,
            digest: digest(FILLED),
        }
    );
    assert_eq!(log.producer_sequence(1, 12), ProducerSequence::Next);
    drop(log);

    std::fs::remove_file(snapshot_path(&dir)).expect("remove snapshot");
    let err = DiskLog::open(dir.path(), "t/ns/s/0", config(FsyncMode::OnCommit))
        .expect_err("without a snapshot the open reads the damaged segment");
    assert!(
        matches!(err, StorageError::Corruption(_)),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn without_a_snapshot_the_state_is_rebuilt_from_every_segment() {
    let dir = tempdir().expect("dir");
    let landed = {
        let log = open(&dir, FsyncMode::OnCommit);
        let landed = fill(&log, 12).await;
        log.shutdown().await.expect("shutdown");
        landed
    };
    std::fs::remove_file(snapshot_path(&dir)).expect("remove snapshot");

    let log = open(&dir, FsyncMode::OnCommit);
    for (sequence, (first, last)) in landed.iter().enumerate() {
        assert_eq!(
            log.producer_sequence(1, sequence as u64),
            ProducerSequence::Held {
                first: *first,
                last: *last,
                digest: digest(FILLED),
            }
        );
    }
    assert_eq!(log.producer_sequence(1, 12), ProducerSequence::Next);
}

/// A truncation takes the batches it removes out of the producer's history,
/// and the snapshot with them: kept, it would describe records that were
/// replaced.
#[tokio::test]
async fn a_truncation_forgets_the_batches_it_removes() {
    let dir = tempdir().expect("dir");
    let log = open(&dir, FsyncMode::OnCommit);
    let landed = fill(&log, 12).await;
    assert!(snapshot_path(&dir).exists());

    // Cut inside batch 3, below the snapshot's offset.
    let (first, _) = landed[3];
    log.truncate(first + 1).await.expect("truncate");
    assert!(!snapshot_path(&dir).exists());
    assert_eq!(
        log.producer_sequence(1, 3),
        ProducerSequence::Partial {
            first,
            held: 1,
            len: 2,
            digest: digest(&FILLED[..1]),
        }
    );

    // Another producer's record lands where the rest of batch 3 would have.
    log.append(&marked(2, 0, &["other"])).await.expect("append");
    assert_eq!(log.producer_sequence(1, 3), ProducerSequence::Next);
    log.shutdown().await.expect("shutdown");
    drop(log);

    let log = open(&dir, FsyncMode::OnCommit);
    assert_eq!(log.producer_sequence(1, 3), ProducerSequence::Next);
    assert_eq!(
        log.producer_sequence(1, 2),
        ProducerSequence::Held {
            first: landed[2].0,
            last: landed[2].1,
            digest: digest(FILLED),
        }
    );
    assert_eq!(log.producer_sequence(2, 1), ProducerSequence::Next);
}

/// A batch whose records arrive in two appends -- a replica receiving a
/// shipment cut mid-batch -- is partial in between, including across a
/// restart, and held once the rest arrives.
#[tokio::test]
async fn a_batch_split_across_appends_is_partial_until_complete() {
    let dir = tempdir().expect("dir");
    let mut batch = marked(4, 0, &["a", "b", "c"]);
    let rest = batch.split_off(1);
    {
        let log = open(&dir, FsyncMode::OnCommit);
        log.append(&batch).await.expect("append");
        log.shutdown().await.expect("shutdown");
    }
    let log = open(&dir, FsyncMode::OnCommit);
    assert_eq!(
        log.producer_sequence(4, 0),
        ProducerSequence::Partial {
            first: 0,
            held: 1,
            len: 3,
            digest: digest(&["a"]),
        }
    );
    log.append(&rest).await.expect("append");
    assert_eq!(
        log.producer_sequence(4, 0),
        ProducerSequence::Held {
            first: 0,
            last: 2,
            digest: digest(&["a", "b", "c"]),
        }
    );
}

#[tokio::test]
async fn retention_forgets_a_producer_once_its_batches_are_gone() {
    let dir = tempdir().expect("dir");
    let config = LogConfig {
        retention_bytes: Some(400),
        retention_check_interval: Duration::from_secs(3600),
        ..config(FsyncMode::OnCommit)
    };
    let log = DiskLog::open(dir.path(), "t/ns/s/0", config.clone()).expect("open");
    log.append(&marked(9, 0, &["early"])).await.expect("append");
    fill(&log, 12).await;
    assert_eq!(log.producer_sequence(9, 1), ProducerSequence::Next);

    let outcome = log.enforce_retention_now().await.expect("retention");
    assert!(outcome.segments_deleted > 0);
    assert_eq!(log.producer_sequence(9, 1), ProducerSequence::Unknown);
    // A re-send of the forgotten batch is not taken as a new producer's.
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    // Its tombstone still says it was here.
    assert_eq!(log.producer_highest_known(9..=9), Some(9));
    assert_eq!(log.producer_sequence(1, 12), ProducerSequence::Next);
    log.shutdown().await.expect("shutdown");
    drop(log);

    let log = DiskLog::open(dir.path(), "t/ns/s/0", config.clone()).expect("reopen");
    assert_eq!(log.producer_sequence(9, 1), ProducerSequence::Unknown);
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    assert_eq!(log.producer_sequence(1, 12), ProducerSequence::Next);
    log.shutdown().await.expect("shutdown");
    drop(log);

    // The snapshot is not flushed; without it the records alone cannot say
    // producer 9 was ever here.
    std::fs::remove_file(snapshot_path(&dir)).expect("remove snapshot");
    let log = DiskLog::open(dir.path(), "t/ns/s/0", config).expect("reopen");
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
}

/// A Raft purge past every batch of a producer still refuses its re-send:
/// after a restart, and on a copy that starts from a snapshot past it.
#[tokio::test]
async fn a_raft_purge_past_a_producer_refuses_its_first_batch_again() {
    let dir = tempdir().expect("dir");
    let tail = {
        let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("open");
        lead(&log).await;
        log.append(&marked(9, 0, &["a", "b"]))
            .await
            .expect("append");
        let mut tail = 0;
        for _ in 0..12 {
            tail = log
                .append(&records(FILLED))
                .await
                .expect("append")
                .last_offset;
        }
        assert!(!log.trim_before(tail).await.expect("trim").is_empty());
        assert!(log.base_offset() > 1, "base {}", log.base_offset());
        assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
        assert_eq!(log.producer_sequence(9, 1), ProducerSequence::Unknown);
        log.shutdown().await.expect("shutdown");
        tail
    };
    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
    lead(&log).await;
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    let forgotten = log.forgotten_producers_from(tail).await.expect("forgotten");
    assert_eq!(forgotten.sequence(9), Some(0));
    assert_eq!(
        ForgottenProducers::decode(&forgotten.encode()),
        Ok(forgotten.clone())
    );
    log.shutdown().await.expect("shutdown");

    let copy_dir = tempdir().expect("dir");
    {
        let copy = DiskLog::open(copy_dir.path(), "t/ns/s/0", raft_config()).expect("open");
        copy.reset_to(tail).await.expect("reset");
        assert_eq!(copy.producer_sequence(9, 0), ProducerSequence::Unknown);
        copy.remember_forgotten_producers(tail, forgotten)
            .await
            .expect("remember");
        assert_eq!(copy.producer_sequence(9, 0), ProducerSequence::Retired);
        copy.shutdown().await.expect("shutdown");
    }
    let copy = DiskLog::open(copy_dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
    assert_eq!(copy.producer_sequence(9, 0), ProducerSequence::Retired);
    copy.shutdown().await.expect("shutdown");
}

/// A reset past a producer's batches, with no snapshot installed, forgets
/// it the way a purge does.
#[tokio::test]
async fn a_reset_past_a_producer_refuses_its_first_batch_again() {
    let dir = tempdir().expect("dir");
    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("open");
    lead(&log).await;
    log.append(&marked(9, 0, &["a", "b"]))
        .await
        .expect("append");
    let tail = log.tail_offset().await.expect("tail");
    log.reset_to(tail).await.expect("reset");
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.shutdown().await.expect("shutdown");
    drop(log);
    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.shutdown().await.expect("shutdown");
}

/// The rest of a partial batch is written only while the batch is still the
/// last thing in the log; once anything follows it, it can never be finished.
#[tokio::test]
async fn the_rest_of_a_batch_is_written_only_while_it_is_open_at_the_tail() {
    let dir = tempdir().expect("dir");
    let log = open(&dir, FsyncMode::OnCommit);
    let mut batch = marked(4, 0, &["a", "b", "c"]);
    let rest = batch.split_off(1);
    log.append(&batch).await.expect("append");

    let order = std::sync::Arc::new(crate::CommitSequencer::new(1));
    let (pending, _turn) = log
        .continue_claimed(4, 0, &rest[..1], &order)
        .await
        .expect("continue")
        .expect("open at the tail");
    log.commit(&pending).await.expect("commit");
    assert_eq!(
        log.producer_sequence(4, 0),
        ProducerSequence::Partial {
            first: 0,
            held: 2,
            len: 3,
            digest: digest(&["a", "b"]),
        }
    );

    log.append(&records(&["someone else"]))
        .await
        .expect("append");
    let refused = log
        .continue_claimed(4, 0, &rest[1..], &order)
        .await
        .expect("continue");
    assert!(refused.is_none());
    assert_eq!(log.tail_offset().await.expect("tail"), 3);
    assert_eq!(log.producer_sequence(4, 0), ProducerSequence::Unknown);
}

fn raft_config() -> LogConfig {
    LogConfig {
        raft_log: true,
        ..config(FsyncMode::OnCommit)
    }
}

/// Lead the log at a new generation, as a Raft leader does before it serves:
/// a Raft log refuses an append from a writer it does not know.
async fn lead(log: &DiskLog) {
    let generation = log.accepted_generation() + 1;
    log.accept_generation(generation, Some("a"))
        .await
        .expect("accept");
    let tail = log.tail_offset().await.expect("tail");
    log.record_generation(generation, tail).expect("record");
    log.lead_at(generation);
}

/// The producer state the snapshot file holds and the offset it is as of.
#[cfg(feature = "raft")]
fn saved(dir: &TempDir) -> (crate::disk_log::producers::ProducerState, Offset) {
    crate::disk_log::producers::load(dir.path(), None)
        .expect("load")
        .expect("a snapshot")
}

/// Appends producer 9's batch 0 and enough records after it for a purge to
/// pass it. Returns the log and the last offset written.
async fn batch_then_filled(dir: &TempDir) -> (DiskLog, Offset) {
    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("open");
    lead(&log).await;
    log.append(&marked(9, 0, &["a", "b"]))
        .await
        .expect("append");
    let mut tail = 0;
    for _ in 0..12 {
        tail = log
            .append(&records(FILLED))
            .await
            .expect("append")
            .last_offset;
    }
    (log, tail)
}

/// [`batch_then_filled`], purged past producer 9's batch.
async fn purged_past_a_batch(dir: &TempDir) -> DiskLog {
    let (log, tail) = batch_then_filled(dir).await;
    assert!(!log.trim_before(tail).await.expect("trim").is_empty());
    assert!(log.base_offset() > 1, "base {}", log.base_offset());
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log
}

async fn reads_from(log: &DiskLog, start: Offset) -> usize {
    log.read_range(ReadRange {
        start,
        max_bytes: 1 << 20,
    })
    .await
    .expect("read")
    .records
    .len()
}

/// A truncation discards the snapshot and reads the records again. None of
/// them has the purged batch, and its re-send is still refused, also when
/// the producer's next batch was among the records cut.
#[tokio::test]
async fn a_truncation_after_a_purge_still_refuses_the_purged_producer() {
    let dir = tempdir().expect("dir");
    let log = purged_past_a_batch(&dir).await;
    let next = log
        .append(&marked(9, 1, &["c"]))
        .await
        .expect("append")
        .last_offset;
    log.truncate(next).await.expect("truncate");
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.truncate(next - 1).await.expect("truncate");
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.shutdown().await.expect("shutdown");
    drop(log);

    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.shutdown().await.expect("shutdown");
}

/// The snapshot cannot be saved, so a reopen reads the records. The purged
/// batch is in none of them and is refused all the same.
#[tokio::test]
async fn a_purge_refuses_the_purged_producer_without_a_snapshot() {
    let dir = tempdir().expect("dir");
    // In the way of the snapshot's temporary file.
    std::fs::create_dir(snapshot_path(&dir).with_extension("tmp")).expect("blocker");
    let log = purged_past_a_batch(&dir).await;
    log.shutdown().await.expect("shutdown");
    drop(log);
    assert!(!snapshot_path(&dir).exists());

    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.shutdown().await.expect("shutdown");
}

/// A producer snapshot of an older version is refused, and the open rebuilds
/// the state from the log.
#[tokio::test]
async fn an_older_snapshot_version_is_refused_and_rebuilt() {
    use crate::disk_log::producers;

    let dir = tempdir().expect("dir");
    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("open");
    lead(&log).await;
    log.append(&marked(9, 0, &["a", "b"]))
        .await
        .expect("append");
    // Past a rollover, so the snapshot is as of a point after the batch.
    for _ in 0..8 {
        log.append(&records(&["p"; 512])).await.expect("append");
    }
    log.shutdown().await.expect("shutdown");
    drop(log);

    let (state, as_of) = producers::load(dir.path(), None)
        .expect("load")
        .expect("a snapshot");
    assert!(as_of > 1, "{as_of}");
    let mut bytes = producers::encode(&state, as_of);
    bytes[4..6].copy_from_slice(&4u16.to_be_bytes());
    assert!(producers::decode(&bytes).is_err());
    std::fs::write(dir.path().join(producers::snapshot_file_name()), &bytes).expect("write");

    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
    assert!(matches!(
        log.producer_sequence(9, 0),
        ProducerSequence::Held { first: 0, .. }
    ));
    assert!(!log.trim_before(as_of).await.expect("trim").is_empty());
    let base = log.base_offset();
    let carried = log.forgotten_producers_from(base).await.expect("carried");
    assert_eq!(carried.sequence(9), Some(0));
    log.shutdown().await.expect("shutdown");
}

/// An open refuses a producer snapshot that holds a cut batch, which only a
/// build before batch entries wrote, instead of rebuilding past it.
#[tokio::test]
async fn a_snapshot_that_holds_a_cut_fails_the_open() {
    use crate::disk_log::producers;

    let dir = tempdir().expect("dir");
    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("open");
    lead(&log).await;
    log.append(&marked(9, 0, &["a", "b"]))
        .await
        .expect("append");
    for _ in 0..8 {
        log.append(&records(&["p"; 512])).await.expect("append");
    }
    log.shutdown().await.expect("shutdown");
    drop(log);

    let path = dir.path().join(producers::snapshot_file_name());
    let mut bytes = std::fs::read(&path).expect("a snapshot");
    // The first cut table's count, after the open batch's flag (none open).
    let at = producers::SNAPSHOT_HEADER_LEN + 1;
    bytes[at..at + 4].copy_from_slice(&1u32.to_be_bytes());
    let crc = crate::segment::format::crc32(&[&bytes[producers::SNAPSHOT_HEADER_LEN..]]);
    bytes[20..24].copy_from_slice(&crc.to_be_bytes());
    std::fs::write(&path, &bytes).expect("write");
    let err = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect_err("refused");
    assert!(err.to_string().contains("cut by a leader change"), "{err}");
}

/// A purge that cannot save the producers it forgets changes nothing, and
/// succeeds once it can.
#[tokio::test]
async fn a_purge_that_cannot_save_what_it_forgets_fails() {
    let dir = tempdir().expect("dir");
    let (log, tail) = batch_then_filled(&dir).await;
    let temporary = dir
        .path()
        .join(crate::disk_log::producers::forgotten_temporary_name());
    std::fs::create_dir(&temporary).expect("blocker");
    let segments = std::fs::read_dir(dir.path()).expect("dir").count();
    let base = log.base_offset();
    log.trim_before(tail).await.expect_err("the purge fails");
    assert_eq!(
        std::fs::read_dir(dir.path()).expect("dir").count(),
        segments
    );
    assert_eq!(log.base_offset(), base);
    assert!(reads_from(&log, base).await > 0);
    assert!(matches!(
        log.producer_sequence(9, 0),
        ProducerSequence::Held { .. }
    ));

    std::fs::remove_dir(&temporary).expect("remove blocker");
    assert!(!log.trim_before(tail).await.expect("trim").is_empty());
    assert!(log.base_offset() > base);
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.shutdown().await.expect("shutdown");
}

/// A purge that forgets nothing new leaves the forgotten file alone, on a
/// Raft log and a hybrid one. A directory in its place fails any read.
#[tokio::test]
async fn a_purge_that_forgets_nothing_does_not_read_the_forgotten_file() {
    for raft in [true, false] {
        let dir = tempdir().expect("dir");
        let log = if raft {
            let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("open");
            lead(&log).await;
            log
        } else {
            open(&dir, FsyncMode::OnCommit)
        };
        let mut tail = 0;
        for sequence in 0..12 {
            tail = log
                .append(&marked(9, sequence, FILLED))
                .await
                .expect("append")
                .last_offset;
        }
        std::fs::create_dir(
            dir.path()
                .join(crate::disk_log::producers::forgotten_file_name()),
        )
        .expect("blocker");
        assert!(!log.trim_before(tail).await.expect("trim").is_empty());
        log.shutdown().await.expect("shutdown");
    }
}

/// A power loss after the forgotten producers are saved and before the
/// files go leaves a longer log. The producer is still not taken as new, and
/// the next purge finishes the job.
#[tokio::test]
async fn a_power_loss_between_the_save_and_the_unlinks_keeps_the_refusal() {
    let dir = tempdir().expect("dir");
    let (log, tail) = batch_then_filled(&dir).await;
    let base = log.base_offset();
    log.stop_after_unlinks(0);
    log.trim_before(tail).await.expect_err("stopped");
    drop(log);
    assert!(
        dir.path()
            .join(crate::disk_log::producers::forgotten_file_name())
            .exists()
    );

    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
    assert_eq!(log.base_offset(), base);
    let after = log.producer_sequence(9, 0);
    assert!(
        !matches!(after, ProducerSequence::Unknown | ProducerSequence::Next),
        "{after:?}"
    );
    lead(&log).await;
    assert!(!log.trim_before(tail).await.expect("trim").is_empty());
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.shutdown().await.expect("shutdown");
}

/// An open and a truncation's rebuild both refuse a damaged forgotten file:
/// without it a purged producer's re-send would be taken as new.
#[tokio::test]
async fn a_damaged_forgotten_file_fails_the_open_and_the_rebuild() {
    let dir = tempdir().expect("dir");
    let log = purged_past_a_batch(&dir).await;
    let forgotten = dir
        .path()
        .join(crate::disk_log::producers::forgotten_file_name());
    let saved = std::fs::read(&forgotten).expect("read");
    let mut damaged = saved.clone();
    *damaged.last_mut().expect("not empty") ^= 0xFF;
    std::fs::write(&forgotten, &damaged).expect("damage");
    let next = log
        .append(&records(&["c"]))
        .await
        .expect("append")
        .last_offset;
    log.truncate(next).await.expect_err("the rebuild fails");
    drop(log);

    DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect_err("the open fails");
    std::fs::write(&forgotten, &saved).expect("restore");
    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.shutdown().await.expect("shutdown");
}

/// A copy that starts past a producer's batches refuses its re-send once it
/// takes in the source's forgotten producers, and still after a reopen.
/// Without them it would know nothing of the producer and take sequence 0
/// as new, writing the batch a second time.
#[tokio::test]
async fn a_copy_past_a_batch_refuses_its_resend_with_the_carried_tombstones() {
    let source_dir = tempdir().expect("dir");
    let (source, tail) = batch_then_filled(&source_dir).await;
    // The batch is still in the source's log, so a copy from its first
    // record reads it. One from past it can only refuse it.
    assert!(
        source
            .forgotten_producers_from(0)
            .await
            .expect("forgotten")
            .is_empty()
    );
    let forgotten = source
        .forgotten_producers_from(tail)
        .await
        .expect("forgotten");
    assert_eq!(forgotten.sequence(9), Some(0));
    assert_eq!(
        ForgottenProducers::decode(&forgotten.encode()),
        Ok(forgotten.clone())
    );
    // Records past the base, here a batch left open at the tail, change
    // nothing: they may be uncommitted and cut back.
    let open = AppendRecord {
        mark: RecordMark::for_batch(9, 1, 3).next().expect("mark"),
        ..record("c")
    };
    source.append(&[open]).await.expect("append");
    assert_eq!(
        source
            .forgotten_producers_from(tail)
            .await
            .expect("forgotten"),
        forgotten
    );
    assert_eq!(
        source.forgotten_producers_from(0).await.expect("forgotten"),
        ForgottenProducers::default()
    );
    source.shutdown().await.expect("shutdown");

    let dir = tempdir().expect("dir");
    {
        let copy = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("open");
        copy.reset_to(tail).await.expect("reset");
        assert_eq!(copy.producer_sequence(9, 0), ProducerSequence::Unknown);
        copy.remember_forgotten_producers(tail, forgotten)
            .await
            .expect("remember");
        assert_eq!(copy.producer_sequence(9, 0), ProducerSequence::Retired);
        copy.shutdown().await.expect("shutdown");
    }
    let copy = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
    assert_eq!(copy.producer_sequence(9, 0), ProducerSequence::Retired);
    copy.shutdown().await.expect("shutdown");
}

/// A log holding a batch of producer 7 that `forgotten`' sender never had, then
/// `rounds` appends of [`FILLED`], which then takes in `forgotten` for a snapshot
/// at `base`, ahead of the reset.
async fn installed_over_a_stray_batch(
    dir: &TempDir,
    base: Offset,
    forgotten: &ForgottenProducers,
    rounds: usize,
) -> DiskLog {
    let log = DiskLog::open(dir.path(), "t/ns/s/0", raft_config()).expect("open");
    lead(&log).await;
    log.append(&marked(7, 0, &["x", "y"]))
        .await
        .expect("append");
    for _ in 0..rounds {
        log.append(&records(FILLED)).await.expect("append");
    }
    log.remember_forgotten_producers(base, forgotten.clone())
        .await
        .expect("remember");
    log
}

/// What a snapshot carries is what the committed records below it say, the
/// same from every sender. A sender that installed a snapshot over records
/// of its own, here a batch of producer 7 the leader never had, hands
/// on none of them, and the copy it is sent to answers producer 7 the way
/// the leader does.
#[tokio::test]
async fn a_snapshot_carries_nothing_its_sender_alone_held() {
    let leader_dir = tempdir().expect("dir");
    let (leader, tail) = batch_then_filled(&leader_dir).await;
    let base = tail + 1;
    let forgotten = leader
        .forgotten_producers_from(base)
        .await
        .expect("forgotten");
    assert_eq!(forgotten.sequence(9), Some(0));

    let sender_dir = tempdir().expect("dir");
    let sender = installed_over_a_stray_batch(&sender_dir, base, &forgotten, 1).await;
    sender.reset_to(base).await.expect("reset");
    let carried = sender
        .forgotten_producers_from(base)
        .await
        .expect("forgotten");
    assert_eq!(carried, forgotten);
    assert_eq!(
        sender.producer_sequence(7, 0),
        leader.producer_sequence(7, 0)
    );

    let copy_dir = tempdir().expect("dir");
    let copy = DiskLog::open(copy_dir.path(), "t/ns/s/0", raft_config()).expect("open");
    copy.remember_forgotten_producers(base, carried)
        .await
        .expect("remember");
    copy.reset_to(base).await.expect("reset");
    assert_eq!(copy.producer_sequence(9, 0), ProducerSequence::Retired);
    assert_eq!(copy.producer_sequence(7, 0), leader.producer_sequence(7, 0));
    assert_eq!(copy.producer_sequence(7, 0), ProducerSequence::Unknown);
    for log in [leader, sender, copy] {
        log.shutdown().await.expect("shutdown");
    }
}

/// How a purge past the tail stops short of its reset after an install.
#[cfg(feature = "raft")]
#[derive(Clone, Copy)]
enum Interrupted {
    /// The reset saved what it forgets, and the records were still there.
    InReset,
    /// The purged id was stored and the reset never began.
    BeforeReset,
    /// The log had rolled at its tail, the base, so a producer snapshot as
    /// of the base was saved, and the reset dropped the records and stopped.
    AfterDrop,
}

/// A Raft log that installed a snapshot at `base` over records of its own
/// stores the purged id below `base` and then resets to `base`. Interrupted
/// in between, the reopen finishes the reset, whether the log ends at `base`
/// (where a later append would not reset it) or short of it. Its snapshot
/// then carries what the leader's does, and opening again changes nothing.
#[cfg(feature = "raft")]
async fn a_reset_cut_short_is_finished_at_open(rounds: usize, interrupted: Interrupted) {
    let leader_dir = tempdir().expect("dir");
    let (leader, tail) = batch_then_filled(&leader_dir).await;
    let base = tail + 1;
    let forgotten = leader
        .forgotten_producers_from(base)
        .await
        .expect("forgotten");

    let sender_dir = tempdir().expect("dir");
    let sender = installed_over_a_stray_batch(&sender_dir, base, &forgotten, rounds).await;
    let held = sender.tail_offset().await.expect("tail");
    if let Interrupted::AfterDrop = interrupted {
        assert_eq!(held, base);
        assert_eq!(sender.roll_now().await.expect("roll"), base);
        assert_eq!(saved(&sender_dir).1, base);
    }
    crate::raft_log::store_purged(
        sender_dir.path(),
        Index::new(tail),
        sender.accepted_generation(),
        tail + 1,
        false,
    )
    .expect("store purged");
    // The pending-rewind marker's store and the offload step come first.
    let stop = match interrupted {
        Interrupted::BeforeReset => None,
        Interrupted::InReset => Some(5),
        Interrupted::AfterDrop => Some(6),
    };
    if let Some(stop) = stop {
        crash_point::watch(sender_dir.path(), Some(stop));
        let crashed = sender.reset_to(base).await;
        crash_point::unwatch(sender_dir.path());
        assert!(crashed.is_err(), "{crashed:?}");
    }
    drop(sender);

    for _ in 0..2 {
        let sender = DiskLog::open(sender_dir.path(), "t/ns/s/0", raft_config()).expect("reopen");
        assert_eq!(
            sender
                .forgotten_producers_from(base)
                .await
                .expect("forgotten"),
            forgotten
        );
        assert_eq!(
            sender.producer_sequence(7, 0),
            leader.producer_sequence(7, 0)
        );
        assert_eq!(sender.base_offset(), base, "held up to {held}");
        assert_eq!(sender.tail_offset().await.expect("tail"), base);
        sender.shutdown().await.expect("shutdown");
    }
    leader.shutdown().await.expect("shutdown");
}

#[cfg(feature = "raft")]
#[tokio::test]
async fn a_reset_cut_short_at_the_snapshot_base_is_finished_at_open() {
    // Two stray records and 12 appends of two end the log at the base.
    a_reset_cut_short_is_finished_at_open(12, Interrupted::BeforeReset).await;
    a_reset_cut_short_is_finished_at_open(12, Interrupted::InReset).await;
}

/// The reset is not redone once the base moved, so nothing it leaves may
/// pass for the new log's: here the snapshot a roll saved at the old tail.
#[cfg(feature = "raft")]
#[tokio::test]
async fn a_reset_cut_short_after_the_drop_leaves_no_snapshot_of_the_old_log() {
    a_reset_cut_short_is_finished_at_open(12, Interrupted::AfterDrop).await;
}

#[cfg(feature = "raft")]
#[tokio::test]
async fn a_reset_cut_short_below_the_snapshot_base_is_finished_at_open() {
    a_reset_cut_short_is_finished_at_open(1, Interrupted::BeforeReset).await;
    a_reset_cut_short_is_finished_at_open(1, Interrupted::InReset).await;
}
