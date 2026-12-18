//! A log with a keyring: every segment it creates is sealed, and a sealed
//! segment that was reopened or cut takes no more records, so the next
//! append starts a new segment.

use felix_keys::HybridPrivateKey;

use super::*;
use crate::CorruptionKind;
use crate::encryption::{Keyring, SegmentKeys};
use crate::segment::frame::SEALED_FORMAT_VERSION;
use crate::segment::{FORMAT_VERSION, segment_file_name};

const LABEL: &str = "t/ns/s/0";

fn keys() -> SegmentKeys {
    let tenant = HybridPrivateKey::generate().expect("tenant key");
    SegmentKeys::new(
        Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1,
    )
}

fn sealed_config(keys: &SegmentKeys) -> LogConfig {
    LogConfig {
        keys: Some(keys.clone()),
        ..config(FsyncMode::OnCommit)
    }
}

fn open_sealed(dir: &TempDir, keys: &SegmentKeys) -> Result<DiskLog> {
    DiskLog::open(dir.path(), LABEL, sealed_config(keys))
}

fn ids(log: &DiskLog) -> Vec<u64> {
    log.segments().iter().map(|segment| segment.id).collect()
}

/// The format version of segment `id`.
fn version(dir: &TempDir, id: u64) -> u16 {
    let bytes = std::fs::read(dir.path().join(segment_file_name(id))).expect("read");
    u16::from_be_bytes([bytes[4], bytes[5]])
}

fn in_the_clear(dir: &TempDir, needle: &[u8]) -> bool {
    std::fs::read_dir(dir.path())
        .expect("dir")
        .map(|entry| std::fs::read(entry.expect("entry").path()).unwrap_or_default())
        .any(|bytes| bytes.windows(needle.len()).any(|w| w == needle))
}

fn values(range: std::ops::Range<u32>) -> Vec<String> {
    range.map(|i| format!("value-{i:03}")).collect()
}

async fn append_values(log: &DiskLog, range: std::ops::Range<u32>) {
    for value in values(range) {
        log.append(&records(&[&value])).await.expect("append");
    }
}

#[tokio::test]
async fn a_sealed_log_round_trips_and_reopens_the_same() {
    let dir = tempdir().expect("dir");
    let keys = keys();
    let log = open_sealed(&dir, &keys).expect("open");
    append_values(&log, 0..30).await;
    let segments = ids(&log);
    assert!(segments.len() > 2, "the log rolled");
    assert!(
        segments
            .iter()
            .all(|&id| version(&dir, id) == SEALED_FORMAT_VERSION)
    );
    assert_eq!(read_all(&log, 0).await, values(0..30));
    assert_eq!(read_all(&log, 17).await, values(17..30));
    log.shutdown().await.expect("shutdown");
    assert!(!in_the_clear(&dir, b"value-0"));

    let log = open_sealed(&dir, &keys).expect("reopen");
    assert_eq!(read_all(&log, 0).await, values(0..30));
    assert_eq!(read_all(&log, 29).await, values(29..30));
    assert_eq!(log.tail_offset().await.expect("tail"), 30);
}

/// **An append after a reopen starts a new segment.** The reopened one may
/// have had bytes past its end on the device, sealed at the positions the
/// append would take.
#[tokio::test]
async fn an_append_after_a_reopen_starts_a_new_segment() {
    let dir = tempdir().expect("dir");
    let keys = keys();
    let log = open_sealed(&dir, &keys).expect("open");
    append_values(&log, 0..1).await;
    log.shutdown().await.expect("shutdown");
    let reopened = std::fs::read(dir.path().join(segment_file_name(0))).expect("read");

    let log = open_sealed(&dir, &keys).expect("reopen");
    assert_eq!(ids(&log), vec![0]);
    append_values(&log, 1..2).await;
    assert_eq!(ids(&log), vec![0, 1]);
    let after = std::fs::read(dir.path().join(segment_file_name(0))).expect("read");
    assert_eq!(reopened, after, "the reopened segment is left as it was");
    log.shutdown().await.expect("shutdown");

    let log = open_sealed(&dir, &keys).expect("reopen");
    assert_eq!(read_all(&log, 0).await, values(0..2));
}

/// A reopened sealed segment that holds no record is replaced, not rolled
/// from: a closed segment always holds one.
#[tokio::test]
async fn an_empty_reopened_segment_is_replaced() {
    let dir = tempdir().expect("dir");
    let keys = keys();
    open_sealed(&dir, &keys)
        .expect("open")
        .shutdown()
        .await
        .expect("shutdown");

    let log = open_sealed(&dir, &keys).expect("reopen");
    append_values(&log, 0..1).await;
    assert_eq!(ids(&log), vec![1]);
    assert!(!dir.path().join(segment_file_name(0)).exists());
    log.shutdown().await.expect("shutdown");
    let log = open_sealed(&dir, &keys).expect("reopen");
    assert_eq!(read_all(&log, 0).await, values(0..1));
}

/// A plaintext log that gains a keyring keeps its plaintext segments
/// readable and writes the next record into a new sealed one.
#[tokio::test]
async fn a_plaintext_log_given_a_keyring_seals_from_its_next_segment() {
    let dir = tempdir().expect("dir");
    let log = open(&dir, FsyncMode::OnCommit);
    append_values(&log, 0..3).await;
    log.shutdown().await.expect("shutdown");
    let plaintext =
        ids(&DiskLog::open(dir.path(), LABEL, config(FsyncMode::OnCommit)).expect("reopen"));
    assert!(
        plaintext
            .iter()
            .all(|&id| version(&dir, id) == FORMAT_VERSION)
    );

    let keys = keys();
    let log = open_sealed(&dir, &keys).expect("reopen with keys");
    append_values(&log, 3..6).await;
    let segments = ids(&log);
    let newest = *plaintext.last().expect("a segment");
    assert!(segments.iter().any(|&id| id > newest));
    for id in segments.iter().filter(|&&id| id > newest) {
        assert_eq!(version(&dir, *id), SEALED_FORMAT_VERSION);
    }
    log.shutdown().await.expect("shutdown");
    assert!(!in_the_clear(&dir, b"value-005"));

    let log = open_sealed(&dir, &keys).expect("reopen");
    assert_eq!(read_all(&log, 0).await, values(0..6));
}

/// Without its keyring a sealed log is refused for the key, never cut as
/// damage.
#[tokio::test]
async fn a_sealed_log_is_refused_without_its_keyring() {
    let dir = tempdir().expect("dir");
    let keys = keys();
    let log = open_sealed(&dir, &keys).expect("open");
    append_values(&log, 0..10).await;
    log.shutdown().await.expect("shutdown");
    let before: Vec<_> = std::fs::read_dir(dir.path())
        .expect("dir")
        .map(|entry| {
            let path = entry.expect("entry").path();
            (path.clone(), std::fs::read(path).expect("read"))
        })
        .collect();

    let refused =
        DiskLog::open(dir.path(), LABEL, config(FsyncMode::OnCommit)).expect_err("no keyring");
    let StorageError::Corruption(detail) = refused else {
        panic!("not a refusal: {refused:?}");
    };
    assert!(
        matches!(detail.kind, CorruptionKind::SegmentKey { .. }),
        "{detail:?}"
    );
    // Another shard's keyring numbers its keys the same way, so the header
    // finds a key and the first body will not open under it.
    let other = DiskLog::open(dir.path(), LABEL, sealed_config(&self::keys()))
        .expect_err("another keyring");
    assert!(
        matches!(
            other,
            StorageError::Corruption(ref detail)
                if matches!(detail.kind, CorruptionKind::BodyAuthentication { .. })
        ),
        "{other:?}"
    );
    for (path, bytes) in before {
        assert_eq!(std::fs::read(&path).ok(), Some(bytes), "{path:?} changed");
    }
    open_sealed(&dir, &keys).expect("its own keyring still opens it");
}

/// A cut inside the sealed active segment leaves it closed, so the record
/// that takes the cut offset goes in a new segment, not over the old bytes.
#[tokio::test]
async fn an_append_after_a_cut_starts_a_new_segment() {
    let dir = tempdir().expect("dir");
    let keys = keys();
    let log = open_sealed(&dir, &keys).expect("open");
    append_values(&log, 0..3).await;
    let active = *ids(&log).last().expect("active");
    log.truncate(2).await.expect("truncate");
    log.append(&records(&["after the cut"]))
        .await
        .expect("append");
    let newest = *ids(&log).last().expect("active");
    assert!(newest > active, "{:?}", ids(&log));
    let mut expected = values(0..2);
    expected.push("after the cut".to_owned());
    assert_eq!(read_all(&log, 0).await, expected);
    log.shutdown().await.expect("shutdown");

    let log = open_sealed(&dir, &keys).expect("reopen");
    assert_eq!(read_all(&log, 0).await, expected);
}

/// A reset starts again with a sealed segment.
#[tokio::test]
async fn a_reset_log_starts_again_sealed() {
    let dir = tempdir().expect("dir");
    let keys = keys();
    let log = open_sealed(&dir, &keys).expect("open");
    append_values(&log, 0..5).await;
    log.reset_to(100).await.expect("reset");
    log.append(&records(&["value-100"])).await.expect("append");
    let segments = ids(&log);
    assert!(
        segments
            .iter()
            .all(|&id| version(&dir, id) == SEALED_FORMAT_VERSION)
    );
    log.shutdown().await.expect("shutdown");
    let log = open_sealed(&dir, &keys).expect("reopen");
    assert_eq!(read_all(&log, 100).await, vec!["value-100".to_owned()]);
}

/// Inspection reads a sealed shard under its keyring, and without one
/// reports each sealed segment refused for its key.
#[tokio::test]
async fn inspection_reads_a_sealed_shard_under_its_keyring() {
    use crate::disk_log::inspect::{RecordsQuery, inspect_shard, read_records};

    let dir = tempdir().expect("dir");
    let keys = keys();
    let log = open_sealed(&dir, &keys).expect("open");
    append_values(&log, 0..8).await;
    log.shutdown().await.expect("shutdown");

    let report = inspect_shard(dir.path(), &sealed_config(&keys)).expect("inspect");
    assert_eq!(report.startup, crate::disk_log::inspect::Startup::Clean);
    assert!(report.segments.iter().all(|segment| {
        segment.version == Some(SEALED_FORMAT_VERSION) && segment.damage.is_none()
    }));
    let found: u64 = report.segments.iter().filter_map(|s| s.records).sum();
    assert_eq!(found, 8);
    let query = RecordsQuery {
        offset: 5,
        around: 1,
        payload: true,
    };
    let records = read_records(dir.path(), &query, &sealed_config(&keys)).expect("records");
    let payloads: Vec<_> = records
        .records
        .iter()
        .map(|record| String::from_utf8(record.payload.clone().expect("payload")).expect("utf8"))
        .collect();
    assert_eq!(payloads, values(4..7));

    let keyless = inspect_shard(dir.path(), &config(FsyncMode::OnCommit)).expect("inspect");
    assert!(matches!(
        keyless.startup,
        crate::disk_log::inspect::Startup::Refuse(ref detail)
            if matches!(detail.kind, CorruptionKind::SegmentKey { .. })
    ));
    assert!(keyless.segments.iter().all(|segment| matches!(
        segment.damage.as_ref().map(|damage| &damage.cause),
        Some(CorruptionKind::SegmentKey { .. })
    )));
}

/// A Raft log over a record log with a keyring marks the data root before
/// its first write, as one over frames does.
#[cfg(feature = "raft")]
#[test]
fn a_record_log_with_a_keyring_says_it_seals() {
    use crate::raft_log::RaftStore;

    let dir = tempdir().expect("dir");
    assert!(!RaftStore::seals(&open(&dir, FsyncMode::OnCommit)));
    let other = tempdir().expect("dir");
    assert!(RaftStore::seals(
        &open_sealed(&other, &keys()).expect("open")
    ));
}

/// Producer 9's batch 0, marked the way the broker marks it.
fn producer_batch() -> Vec<AppendRecord> {
    ["a", "b"]
        .iter()
        .zip(crate::log::RecordMark::for_batch(9, 0, 2))
        .map(|(payload, mark)| AppendRecord {
            mark,
            ..record(payload)
        })
        .collect()
}

fn sealed_raft_config(keys: &SegmentKeys) -> LogConfig {
    LogConfig {
        raft_log: true,
        ..sealed_config(keys)
    }
}

/// The producer snapshot and the forgotten-producers file a purge leaves are
/// sealed under the keyring, and a reopen reads them back.
#[tokio::test]
async fn a_sealed_log_seals_its_producer_files() {
    use crate::disk_log::ProducerSequence;
    use crate::disk_log::producers::{forgotten_file_name, snapshot_file_name};
    use crate::encryption::FileSeal;

    let dir = tempdir().expect("dir");
    let keys = keys();
    {
        let log = DiskLog::open(dir.path(), LABEL, sealed_raft_config(&keys)).expect("open");
        let generation = log.accepted_generation() + 1;
        log.accept_generation(generation, Some("a"))
            .await
            .expect("accept");
        let tail = log.tail_offset().await.expect("tail");
        log.record_generation(generation, tail).expect("record");
        log.lead_at(generation);
        log.append(&producer_batch()).await.expect("append");
        let mut tail = 0;
        for value in values(0..12) {
            tail = log
                .append(&records(&[&value]))
                .await
                .expect("append")
                .last_offset;
        }
        assert!(!log.trim_before(tail).await.expect("trim").is_empty());
        assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
        log.shutdown().await.expect("shutdown");
    }
    for name in [snapshot_file_name(), forgotten_file_name()] {
        let bytes = std::fs::read(dir.path().join(name)).expect(name);
        assert!(FileSeal::is_sealed(&bytes), "{name} is in the clear");
    }

    let log = DiskLog::open(dir.path(), LABEL, sealed_raft_config(&keys)).expect("reopen");
    assert_eq!(log.producer_sequence(9, 0), ProducerSequence::Retired);
    log.shutdown().await.expect("shutdown");
}
