use super::*;
use crate::disk_log::append::WRITEBACK_STEP_BYTES;

/// A record of `len` bytes.
fn sized(len: usize) -> Vec<AppendRecord> {
    vec![AppendRecord {
        payload: Bytes::from(vec![b'x'; len]),
        ..record("")
    }]
}

/// The active segment's writeback is started in steps as it fills, up to its
/// last whole page, and starts over in the segment a roll installs. Without
/// it the fsync that seals a full segment writes most of it, under the
/// append lock.
#[tokio::test]
async fn writeback_follows_the_active_segment_to_its_last_whole_page() {
    let dir = tempdir().expect("dir");
    let config = LogConfig {
        segment_size_bytes: 20 * 1024 * 1024,
        fsync_mode: FsyncMode::None,
        ..config(FsyncMode::None)
    };
    let log = DiskLog::open(dir.path(), "t/ns/s/0", config).expect("open");
    let page = crate::io::page_bytes();
    // Odd sizes, so the tail never sits on a page boundary.
    for _ in 0..12 {
        log.append(&sized(1024 * 1024 + 123)).await.expect("append");
    }
    let (segment, through) = log.inner.written_back();
    let size = log.inner.segments.read().active().size_bytes();
    assert_eq!(segment, log.inner.segments.read().active().id());
    assert!(through >= WRITEBACK_STEP_BYTES, "started through {through}");
    assert!(
        through <= size && through % page == 0,
        "{through} of {size}"
    );

    // Past the roll: the new segment is tracked from its start.
    for _ in 0..18 {
        log.append(&sized(1024 * 1024 + 123)).await.expect("append");
    }
    assert!(log.segments().len() > 1, "expected a roll");
    let (segment, through) = log.inner.written_back();
    let active = log.inner.segments.read().active().id();
    assert_eq!(segment, active);
    assert!(through >= WRITEBACK_STEP_BYTES && through % page == 0);
    log.shutdown().await.expect("shutdown");
}
