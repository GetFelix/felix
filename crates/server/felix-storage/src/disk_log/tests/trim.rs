//! Trim records: written only when a caller appends one, and left out of a
//! normal read.

use super::*;
use crate::log::RecordMark;

fn trim(floor: Offset) -> AppendRecord {
    AppendRecord {
        payload: Bytes::from_static(b"headers"),
        timestamp_micros: 1,
        mark: RecordMark::Trim { floor },
        publisher: None,
        headers: None,
    }
}

/// A normal read leaves a trim out, the internal read returns it from below
/// the floor, and both hold after a restart.
#[tokio::test]
async fn a_trim_is_read_only_on_request() {
    let dir = tempdir().expect("dir");
    let log = open(&dir, FsyncMode::OnCommit);
    log.append(&records(&["a", "b"])).await.expect("append");
    let appended = log.append(&[trim(1)]).await.expect("append");
    assert_eq!(appended.first_offset, 2);
    log.append(&records(&["c"])).await.expect("append");
    log.shutdown().await.expect("shutdown");
    drop(log);

    let log = open(&dir, FsyncMode::OnCommit);
    // The trim's floor applies: offset 0 is refused, and offset 1 on reads.
    assert_eq!(log.readable_base(), 1);
    assert_eq!(read_all(&log, 1).await, vec!["b", "c"]);
    let all: Vec<_> = log
        .read_range_with_trims(ReadRange {
            start: 0,
            max_bytes: usize::MAX,
        })
        .await
        .expect("read")
        .into_iter()
        .map(|record| (record.offset, record.mark))
        .collect();
    assert_eq!(
        all,
        vec![
            (0, RecordMark::None),
            (1, RecordMark::None),
            (2, RecordMark::Trim { floor: 1 }),
            (3, RecordMark::None),
        ]
    );
    assert_eq!(log.tail_offset().await.expect("tail"), 4);
}
