//! Commit records: stored with their mark.

use super::*;
use crate::log::RecordMark;

fn commit(payload: &'static str) -> AppendRecord {
    AppendRecord {
        payload: Bytes::from_static(payload.as_bytes()),
        timestamp_micros: 1,
        mark: RecordMark::Commit,
        publisher: None,
        headers: None,
    }
}

/// A commit record goes in after a generation start, and recovery reads the
/// marks back.
#[tokio::test]
async fn a_commit_record_reads_back_after_a_restart() {
    let dir = tempdir().expect("dir");
    let log = open(&dir, FsyncMode::OnCommit);
    log.append(&[AppendRecord {
        payload: Bytes::copy_from_slice(&3u64.to_be_bytes()),
        timestamp_micros: 1,
        mark: RecordMark::GenerationStart,
        publisher: None,
        headers: None,
    }])
    .await
    .expect("append");
    log.append(&[commit("c")]).await.expect("append");
    log.append(&records(&["after"])).await.expect("append");
    log.shutdown().await.expect("shutdown");
    drop(log);

    let log = open(&dir, FsyncMode::OnCommit);
    let marks: Vec<_> = log
        .read_range(ReadRange {
            start: 0,
            max_bytes: 1 << 20,
        })
        .await
        .expect("read")
        .records
        .iter()
        .map(|record| record.mark)
        .collect();
    assert_eq!(
        marks,
        vec![
            RecordMark::GenerationStart,
            RecordMark::Commit,
            RecordMark::None
        ]
    );
}
