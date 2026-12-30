use std::path::Path;

use bytes::Bytes;
use tempfile::TempDir;

use crate::StorageId;
use crate::disk_log::inspect::{Action, RecordsQuery, Startup, first_damage, inspect_shard};
use crate::disk_log::inspect::{ShardReport, read_records};
use crate::encryption::{KEYRING_FILE, Keyring, SegmentKeys};
use crate::error::CorruptionKind;
use crate::log::LogConfig;
use crate::raft_copy::{CopyFile, copy_file};
use crate::raft_log::tests::writes::append_flushed;
use crate::raft_log::tests::{normal, open_frames};
use crate::raft_log::{SnapshotStore, StoredSnapshot};
use crate::segment::frame::FRAME_SEGMENT_HEADER_LEN;

fn examine(dir: &Path) -> crate::Result<ShardReport> {
    inspect_shard(dir, &LogConfig::default())
}

/// A Raft copy with thirty entries over several segments, closed.
async fn raft_copy() -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let entries: Vec<_> = (0..30).map(|index| normal(1, index, "record")).collect();
    append_flushed(&mut raft, &entries).await;
    raft.frame_store().close().await.expect("close");
    let copy = CopyFile {
        copy: 7,
        minted: StorageId::from_bytes([1; 16]),
    };
    copy_file::store(dir.path(), &copy).expect("copy file");
    dir
}

fn first_segment(dir: &Path) -> std::path::PathBuf {
    std::fs::read_dir(dir)
        .expect("list")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "frames"))
        .min()
        .expect("a segment")
}

/// **A Raft copy's frames are what is checked.** Its directory has no record
/// segment, which once read as an empty and so clean log.
#[tokio::test]
async fn rot_in_a_raft_copy_is_damage() {
    let dir = raft_copy().await;
    let report = examine(dir.path()).expect("report");
    assert_eq!(report.startup, Startup::Clean);
    assert!(report.segments.len() > 1, "{report:?}");
    let records: u64 = report.segments.iter().filter_map(|s| s.records).sum();
    assert_eq!(records, 30);

    let first = first_segment(dir.path());
    let mut bytes = std::fs::read(&first).expect("read");
    bytes[FRAME_SEGMENT_HEADER_LEN as usize + 46] ^= 0xFF;
    std::fs::write(&first, bytes).expect("rot");
    let report = examine(dir.path()).expect("report");
    let damage = report.segments[0].damage.as_ref().expect("damage");
    assert!(!damage.tail);
}

/// **A log whose oldest segment is gone is refused.** The frames that are
/// left are sound and open, but the member that replays them does not start.
#[tokio::test]
async fn a_missing_oldest_segment_is_refused() {
    let dir = raft_copy().await;
    std::fs::remove_file(first_segment(dir.path())).expect("remove");
    let report = examine(dir.path()).expect("report");
    let next = report.segments[0].id;
    let Startup::Refuse(detail) = &report.startup else {
        panic!("{report:?}");
    };
    let missing = CorruptionKind::EntriesMissing {
        first: 0,
        last: next - 1,
    };
    assert_eq!(detail.kind, missing);
}

/// **What cannot be checked is an error, never a clean shard.**
#[tokio::test]
async fn a_raft_copy_that_cannot_be_read_is_an_error() {
    let dir = raft_copy().await;
    std::fs::write(dir.path().join("raft-purged"), b"not a purge point").expect("write");
    examine(dir.path()).expect_err("a file an open refuses");
    std::fs::remove_file(dir.path().join("raft-purged")).expect("remove");
    examine(dir.path()).expect("sound again");

    for entry in std::fs::read_dir(dir.path()).expect("list") {
        let path = entry.expect("entry").path();
        let name = path
            .file_name()
            .expect("name")
            .to_string_lossy()
            .into_owned();
        if name.ends_with(".frames") || name.ends_with(".fidx") {
            std::fs::remove_file(path).expect("remove");
        }
    }
    let err = examine(dir.path()).expect_err("no log");
    assert!(err.to_string().contains("whose log is gone"), "{err}");

    let unknown = tempfile::tempdir().expect("dir");
    std::fs::write(unknown.path().join("notes.txt"), b"?").expect("write");
    examine(unknown.path()).expect_err("no log this build knows");
    let empty = tempfile::tempdir().expect("dir");
    let report = examine(empty.path()).expect("an empty shard");
    assert_eq!(report.actions, [Action::CreateFirstSegment]);
}

async fn sealed_raft_copy() -> (TempDir, SegmentKeys) {
    let dir = tempfile::tempdir().expect("dir");
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let (keyring, keys) = Keyring::create(b"t", tenant.public_key(), 0).expect("keyring");
    keyring.store(dir.path()).expect("store");
    let segment_keys = SegmentKeys::new(keys);
    let mut cfg = crate::raft_log::tests::frame_config(crate::log::FsyncMode::OnCommit);
    cfg.frames.keys = Some(segment_keys.clone());
    let store = crate::raft_log::FrameStore::open(dir.path(), "t/ns/raft/0", cfg).expect("open");
    let mut raft = crate::raft_log::RaftLog::on_frames(
        store,
        crate::raft_log::tests::Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("raft log");
    let entries: Vec<_> = (0..12)
        .map(|index| normal(1, index, &format!("secret-{index:02}")))
        .collect();
    append_flushed(&mut raft, &entries).await;
    raft.frame_store().close().await.expect("close");
    let copy = CopyFile {
        copy: 7,
        minted: StorageId::from_bytes([2; 16]),
    };
    copy_file::store(dir.path(), &copy).expect("copy file");
    (dir, segment_keys)
}

#[tokio::test]
async fn reading_records_out_of_a_raft_log_decodes_window_and_payloads() {
    use crate::disk_log::inspect::OffsetStatus;

    let dir = raft_copy().await;
    let config = LogConfig::default();

    let query = RecordsQuery {
        offset: 15,
        around: 2,
        payload: true,
    };
    let report = read_records(dir.path(), &query, &config).expect("read");
    assert_eq!(report.offset, OffsetStatus::Found);
    assert!(report.stop.is_none());
    let offsets: Vec<u64> = report.records.iter().map(|r| r.offset).collect();
    assert_eq!(offsets, [13, 14, 15, 16, 17]);
    assert!(report.records.iter().all(|r| !r.sealed));
    assert!(
        report
            .records
            .iter()
            .all(|r| r.payload.as_deref() == Some(b"record".as_slice()))
    );

    // Offset past the tail reports the exact next offset.
    let past = read_records(
        dir.path(),
        &RecordsQuery {
            offset: 99,
            around: 2,
            payload: false,
        },
        &config,
    )
    .expect("past");
    assert_eq!(past.offset, OffsetStatus::PastTail { log_end: 30 });
    assert!(past.records.is_empty());

    // Clean log has no damage.
    assert!(first_damage(dir.path(), &config).expect("clean").is_none());
}

#[tokio::test]
async fn first_damage_and_read_records_catch_rot_and_torn_tail_in_raft_log() {
    let dir = raft_copy().await;
    let config = LogConfig::default();

    // Flip a byte inside the first segment's first frame body.
    let first = first_segment(dir.path());
    let mut bytes = std::fs::read(&first).expect("read");
    bytes[FRAME_SEGMENT_HEADER_LEN as usize + 46] ^= 0xFF;
    std::fs::write(&first, &bytes).expect("rot");

    let stop = first_damage(dir.path(), &config)
        .expect("damage")
        .expect("found");
    assert!(!stop.tail);
    assert_eq!(stop.expected_offset, 0);

    let report = read_records(
        dir.path(),
        &RecordsQuery {
            offset: stop.expected_offset,
            around: 3,
            payload: false,
        },
        &config,
    )
    .expect("read");
    let rstop = report.stop.expect("stop");
    assert!(!rstop.tail);
    assert_eq!(rstop.expected_offset, stop.expected_offset);

    // Torn tail on a fresh Raft copy is flagged as tail = true.
    let torn_dir = raft_copy().await;
    let newest = std::fs::read_dir(torn_dir.path())
        .expect("list")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "frames"))
        .max()
        .expect("newest");
    let mut tail_bytes = std::fs::read(&newest).expect("read");
    tail_bytes.extend_from_slice(&[0xAB; 11]);
    std::fs::write(&newest, &tail_bytes).expect("write");

    let torn = first_damage(torn_dir.path(), &config)
        .expect("torn")
        .expect("stop");
    assert!(torn.tail);
    assert_eq!(torn.expected_offset, 30);
}

#[tokio::test]
async fn sealed_raft_log_reports_sealed_without_key_and_decodes_with_key() {
    use crate::disk_log::inspect::OffsetStatus;
    use crate::segment::frame::SEALED_FRAME_SEGMENT_HEADER_LEN;

    let (dir, segment_keys) = sealed_raft_copy().await;
    let no_key = LogConfig::default();

    // Without the key: headers and ciphertext checksums verify, and every
    // record in the window is flagged sealed with no fabricated payload.
    let sealed_report = read_records(
        dir.path(),
        &RecordsQuery {
            offset: 5,
            around: 2,
            payload: true,
        },
        &no_key,
    )
    .expect("read without key");
    assert_eq!(sealed_report.offset, OffsetStatus::Found);
    assert!(sealed_report.stop.is_none());
    let offsets: Vec<u64> = sealed_report.records.iter().map(|r| r.offset).collect();
    assert_eq!(offsets, [3, 4, 5, 6, 7]);
    assert!(sealed_report.records.iter().all(|r| r.sealed));
    assert!(sealed_report.records.iter().all(|r| r.payload.is_none()));
    assert!(first_damage(dir.path(), &no_key).expect("clean").is_none());

    // With the key: records decode cleanly with plaintext payloads.
    let with_key = LogConfig {
        keys: Some(segment_keys),
        ..LogConfig::default()
    };
    let decoded = read_records(
        dir.path(),
        &RecordsQuery {
            offset: 5,
            around: 1,
            payload: true,
        },
        &with_key,
    )
    .expect("read with key");
    assert_eq!(decoded.offset, OffsetStatus::Found);
    assert!(decoded.records.iter().all(|r| !r.sealed));
    assert_eq!(
        decoded.records[1].payload.as_deref(),
        Some(b"secret-05".as_slice())
    );

    // Ciphertext bit rot is still caught even without the key.
    let first = first_segment(dir.path());
    let mut bytes = std::fs::read(&first).expect("read");
    bytes[SEALED_FRAME_SEGMENT_HEADER_LEN as usize + 46] ^= 0xFF;
    std::fs::write(&first, &bytes).expect("rot");
    let stop = first_damage(dir.path(), &no_key)
        .expect("damage")
        .expect("caught");
    assert!(!stop.tail);
}

/// **A sealed file read without its key is named, never passed over.**
#[tokio::test]
async fn a_sealed_snapshot_is_named_as_not_checked() {
    let dir = raft_copy().await;
    assert!(examine(dir.path()).expect("report").unchecked.is_empty());
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let (keyring, keys) = Keyring::create(b"t", tenant.public_key(), 0).expect("keyring");
    keyring.store(dir.path()).expect("store");
    let store =
        SnapshotStore::open_with(dir.path(), None, Some(SegmentKeys::new(keys))).expect("open");
    let snapshot = StoredSnapshot {
        last: None,
        meta: Bytes::new(),
        data: Bytes::from_static(b"state"),
    };
    assert!(store.install(snapshot).await.expect("install"));
    let report = examine(dir.path()).expect("report");
    assert_eq!(report.unchecked, ["raft-snapshot"]);

    std::fs::write(dir.path().join(KEYRING_FILE), b"not a keyring").expect("write");
    examine(dir.path()).expect_err("a keyring an open refuses");
}
