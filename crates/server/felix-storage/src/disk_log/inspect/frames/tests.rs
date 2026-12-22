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

#[tokio::test]
async fn reading_records_out_of_a_raft_log_is_refused() {
    let dir = raft_copy().await;
    let config = LogConfig::default();
    let err = first_damage(dir.path(), &config).expect_err("frames");
    assert!(err.to_string().contains("inspect segments"), "{err}");
    let query = RecordsQuery {
        offset: 0,
        around: 5,
        payload: false,
    };
    read_records(dir.path(), &query, &config).expect_err("frames");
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
