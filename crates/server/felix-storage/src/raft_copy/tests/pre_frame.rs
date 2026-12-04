//! A Raft copy written before frame logs (0.8.0-preview.2 and older) kept
//! its log in record segments beside a `replica` file. Every open and scan
//! refuses it instead of reading its log as empty.

use super::*;
use crate::disk_log::engine_marker;
use crate::log::{AppendOnlyLog, AppendRecord};
use crate::raft_log::held;

const LABEL: &str = "t/ns/orders/0";

/// A frame copy with its copy file, marks and vote, turned into what a
/// record-log build left: its frames swapped for record segments and a
/// `replica` file.
async fn pre_frame_copy(root: &Root, copies: &CopyRoot) -> PathBuf {
    let dir = root.shard_dir();
    engine_marker::claim_for_raft(&dir, LABEL).expect("claim");
    let opened = copies
        .open_copy(SHARD, &dir, LABEL, config())
        .await
        .expect("open copy");
    opened.log.save_vote(3, "1", false).await.expect("vote");
    opened.log.close().await.expect("close");
    for entry in std::fs::read_dir(&dir).expect("dir") {
        let path = entry.expect("entry").path();
        let name = path
            .file_name()
            .expect("name")
            .to_string_lossy()
            .into_owned();
        if name.contains(".frames") || name.starts_with("raft-committed") {
            std::fs::remove_file(&path).expect("remove a frame file");
        }
    }

    let records = tempfile::tempdir().expect("records");
    let hybrid = LogConfig {
        raft_log: false,
        ..config()
    };
    let log = crate::DiskLog::open(records.path(), LABEL, hybrid).expect("record log");
    let record = AppendRecord {
        payload: bytes::Bytes::from_static(b"acknowledged"),
        timestamp_micros: 1,
        mark: Default::default(),
        publisher: None,
        headers: None,
    };
    log.append(&[record]).await.expect("append");
    log.shutdown().await.expect("shutdown");
    drop(log);
    let mut segments = 0;
    for entry in std::fs::read_dir(records.path()).expect("dir") {
        let path = entry.expect("entry").path();
        let name = path.file_name().expect("name").to_owned();
        let name_str = name.to_string_lossy();
        if name_str.ends_with(".log") || name_str.ends_with(".index") {
            segments += usize::from(name_str.ends_with(".log"));
            std::fs::copy(&path, dir.join(&name)).expect("copy a segment");
        }
    }
    assert!(segments > 0, "the record log wrote no segment");
    std::fs::write(dir.join("replica"), b"replica state").expect("replica");
    dir
}

fn refused(err: impl std::fmt::Display) {
    let err = err.to_string();
    assert!(err.contains("0.8.0-preview.2 or older"), "{err}");
    assert!(err.contains("Upgrading from 0.8.0-preview.2"), "{err}");
}

#[tokio::test]
async fn a_copy_from_a_record_log_build_is_refused_everywhere() {
    let root = Root::new();
    let copies = root.open();
    let dir = pre_frame_copy(&root, &copies).await;
    let before: Vec<_> = std::fs::read_dir(&dir)
        .expect("dir")
        .map(|entry| entry.expect("entry").file_name())
        .collect();

    refused(engine_marker::claim_for_raft(&dir, LABEL).expect_err("claimed"));
    let Err(err) = frame_open(&dir, LABEL) else {
        panic!("opened");
    };
    refused(err);
    refused(held::read(&dir, LABEL, config().index_spacing_bytes).expect_err("read"));
    refused(
        copies
            .open_copy(SHARD, &dir, LABEL, config())
            .await
            .err()
            .expect("opened the copy"),
    );

    let mut after: Vec<_> = std::fs::read_dir(&dir)
        .expect("dir")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    let mut before = before;
    before.sort();
    after.sort();
    assert_eq!(after, before, "a refusal moved or wrote something");
}

/// The `replica` file alone is enough: a record log purged to its tail can
/// hold no segment with a record in it.
#[tokio::test]
async fn a_replica_file_alone_is_refused() {
    let root = Root::new();
    let copies = root.open();
    let dir = root.shard_dir();
    engine_marker::claim_for_raft(&dir, LABEL).expect("claim");
    let opened = copies
        .open_copy(SHARD, &dir, LABEL, config())
        .await
        .expect("open copy");
    opened.log.close().await.expect("close");
    std::fs::write(dir.join("replica"), b"replica state").expect("replica");

    refused(engine_marker::claim_for_raft(&dir, LABEL).expect_err("claimed"));
    let Err(err) = frame_open(&dir, LABEL) else {
        panic!("opened");
    };
    refused(err);
}
