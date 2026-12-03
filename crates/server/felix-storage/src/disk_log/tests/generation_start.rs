//! Generation-start records: stored with their mark.

use super::*;
use crate::log::RecordMark;

fn generation_start(generation: u64) -> AppendRecord {
    AppendRecord {
        payload: Bytes::copy_from_slice(&generation.to_be_bytes()),
        timestamp_micros: 1,
        mark: RecordMark::GenerationStart,
        publisher: None,
        headers: None,
    }
}

async fn marks(log: &DiskLog) -> Vec<RecordMark> {
    log.read_range(ReadRange {
        start: 0,
        max_bytes: 1 << 20,
    })
    .await
    .expect("read")
    .records
    .iter()
    .map(|record| record.mark)
    .collect()
}

/// A generation-start record goes in among ordinary records and reads back
/// with its mark, before and after a reopen.
#[tokio::test]
async fn a_generation_start_reads_back_with_its_mark() {
    let dir = tempdir().expect("dir");
    let log = open(&dir, FsyncMode::OnCommit);
    log.append(&records(&["old"])).await.expect("append");
    log.append(&[generation_start(7)]).await.expect("append");
    log.append(&records(&["new"])).await.expect("append");
    let expected = vec![
        RecordMark::None,
        RecordMark::GenerationStart,
        RecordMark::None,
    ];
    assert_eq!(marks(&log).await, expected);
    log.shutdown().await.expect("shutdown");
    drop(log);
    let log = open(&dir, FsyncMode::OnCommit);
    assert_eq!(marks(&log).await, expected);
    log.shutdown().await.expect("shutdown");
}
