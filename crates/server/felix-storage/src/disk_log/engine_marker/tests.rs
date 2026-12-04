use tempfile::tempdir;

use super::*;
use crate::disk_log::DiskLog;
use crate::log::{FsyncMode, LogConfig};

fn hybrid() -> LogConfig {
    LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        ..LogConfig::default()
    }
}

fn raft() -> LogConfig {
    LogConfig {
        raft_log: true,
        ..hybrid()
    }
}

fn why(err: StorageError) -> String {
    match err {
        StorageError::Io(err) => err.to_string(),
        other => panic!("not an open refusal: {other:?}"),
    }
}

#[tokio::test]
async fn a_raft_directory_is_refused_by_the_hybrid() {
    let root = tempdir().expect("tempdir");
    let dir = root.path().join("shard");
    claim_for_raft(&dir, "t/n/s/0").expect("claim");
    let log = DiskLog::open(&dir, "t/n/s/0", raft()).expect("open as raft");
    log.shutdown().await.expect("shutdown");
    drop(log);

    let Err(err) = DiskLog::open(&dir, "t/n/s/0", hybrid()) else {
        panic!("opened");
    };
    assert!(why(err).contains("holds a Raft member's log"));
    // A Raft shard's log in record segments is what 0.8.0-preview.2 left;
    // this build keeps Raft shards in frames and refuses it.
    let err = claim_for_raft(&dir, "t/n/s/0").expect_err("claimed again");
    assert!(why(err).contains("0.8.0-preview.2 or older"));
}

#[tokio::test]
async fn a_hybrid_directory_is_refused_by_raft() {
    let root = tempdir().expect("tempdir");
    let dir = root.path().join("shard");
    let log = DiskLog::open(&dir, "t/n/s/0", hybrid()).expect("open as hybrid");
    log.shutdown().await.expect("shutdown");
    drop(log);

    let err = claim_for_raft(&dir, "t/n/s/0").expect_err("refused");
    assert!(why(err).contains("the hybrid engine wrote"));
    assert!(!path_in(&dir).exists(), "a refused claim leaves no marker");
    DiskLog::open(&dir, "t/n/s/0", hybrid()).expect("still the hybrid's");
}

#[tokio::test]
async fn a_claim_on_a_directory_a_hybrid_log_holds_is_refused_as_busy() {
    let root = tempdir().expect("tempdir");
    let dir = root.path().join("shard");
    let log = DiskLog::open(&dir, "t/n/s/0", hybrid()).expect("open as hybrid");

    let err = claim_for_raft(&dir, "t/n/s/0").expect_err("refused");
    assert!(
        matches!(&err, StorageError::Io(e) if e.kind() == std::io::ErrorKind::ResourceBusy),
        "not a busy refusal: {err:?}"
    );
    assert!(!path_in(&dir).exists(), "a refused claim leaves no marker");
    log.close().await.expect("close");
}

#[test]
fn an_unknown_engine_is_refused_by_both() {
    let root = tempdir().expect("tempdir");
    std::fs::write(path_in(root.path()), b"paxos\n").expect("write");
    let err = claim_for_raft(root.path(), "t/n/s/0").expect_err("refused");
    assert!(why(err).contains("does not know"));
    let Err(err) = DiskLog::open(root.path(), "t/n/s/0", hybrid()) else {
        panic!("opened");
    };
    assert!(why(err).contains("does not know"));
}
