use bytes::Bytes;
use tempfile::{TempDir, tempdir};

use crate::disk_log::DiskLog;
use crate::log::{AppendOnlyLog, AppendRecord, FsyncMode, LogConfig, ReadRange};
use crate::segment::SEGMENT_HEADER_LEN;

/// Segments of a few records each, so a short run makes many of them.
fn config(max_open_sealed_segments: usize) -> LogConfig {
    LogConfig {
        segment_size_bytes: SEGMENT_HEADER_LEN + 120,
        index_spacing_bytes: 48,
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        max_open_sealed_segments,
        ..LogConfig::default()
    }
}

async fn fill(dir: &TempDir, records: usize) {
    let log = DiskLog::open(dir.path(), "t/ns/s/0", config(4)).expect("open");
    for i in 0..records {
        log.append(&[AppendRecord {
            payload: Bytes::from(format!("value-{i:03}")),
            timestamp_micros: 1,
            mark: Default::default(),
            publisher: None,
            headers: None,
        }])
        .await
        .expect("append");
    }
    log.shutdown().await.expect("shutdown");
}

async fn read_from(log: &DiskLog, start: u64) -> Vec<String> {
    log.read_range(ReadRange {
        start,
        max_bytes: usize::MAX,
    })
    .await
    .expect("read")
    .records
    .into_iter()
    .map(|record| String::from_utf8(record.payload.to_vec()).expect("utf8"))
    .collect()
}

/// Descriptors this process holds on the log's segment files.
#[cfg(target_os = "linux")]
fn open_segment_files(dir: &TempDir) -> usize {
    std::fs::read_dir("/proc/self/fd")
        .expect("fds")
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter(|target| {
            target.starts_with(dir.path()) && target.extension().is_some_and(|ext| ext == "log")
        })
        .count()
}

#[tokio::test]
async fn opening_a_log_opens_no_sealed_segment() {
    let dir = tempdir().expect("dir");
    fill(&dir, 60).await;

    let log = DiskLog::open(dir.path(), "t/ns/s/0", config(4)).expect("reopen");
    assert!(log.segments().len() > 10, "expected many segments");
    assert_eq!(log.open_sealed_segments(), 0);
    #[cfg(target_os = "linux")]
    {
        // The active segment's writer, its flush handle and its reader.
        assert!(open_segment_files(&dir) <= 3);
    }

    // The first read of a cold segment opens it.
    assert_eq!(read_from(&log, 5).await[0], "value-005");
    assert!(log.open_sealed_segments() >= 1);
}

#[tokio::test]
async fn reading_every_segment_keeps_no_more_than_the_limit_open() {
    let dir = tempdir().expect("dir");
    fill(&dir, 60).await;

    let log = DiskLog::open(dir.path(), "t/ns/s/0", config(2)).expect("reopen");
    let sealed = log.segments().len() - 1;
    assert!(sealed > 4);

    // One read per segment, oldest first, and then the whole log at once.
    for descriptor in log.segments() {
        let values = read_from(&log, descriptor.base_offset).await;
        assert_eq!(values[0], format!("value-{:03}", descriptor.base_offset));
        assert!(log.open_sealed_segments() <= 2);
    }
    let all = read_from(&log, 0).await;
    assert_eq!(all.len(), 60);
    assert!(
        all.iter()
            .enumerate()
            .all(|(i, v)| *v == format!("value-{i:03}"))
    );
    assert!(log.open_sealed_segments() <= 2);

    #[cfg(target_os = "linux")]
    {
        // The limit, plus the active segment's three.
        assert!(open_segment_files(&dir) <= 2 + 3);
    }
}

#[tokio::test]
async fn a_truncation_never_leaves_a_stale_index_for_a_reused_segment() {
    let dir = tempdir().expect("dir");
    fill(&dir, 30).await;
    let log = DiskLog::open(dir.path(), "t/ns/s/0", config(8)).expect("reopen");
    // Warm every sealed segment, indexes included.
    assert_eq!(read_from(&log, 0).await.len(), 30);

    // Cut into a sealed segment, which becomes the active one again, then
    // write different records over the cut and roll past it.
    let segments = log.segments();
    let cut = segments[1].base_offset + 1;
    log.truncate(cut).await.expect("truncate");
    for i in 0..30 {
        log.append(&[AppendRecord {
            payload: Bytes::from(format!("again-{i:03}-with-a-longer-payload")),
            timestamp_micros: 1,
            mark: Default::default(),
            publisher: None,
            headers: None,
        }])
        .await
        .expect("append");
    }

    let values = read_from(&log, 0).await;
    assert_eq!(values.len() as u64, cut + 30);
    assert_eq!(values[cut as usize - 1], format!("value-{:03}", cut - 1));
    assert_eq!(values[cut as usize], "again-000-with-a-longer-payload");
    assert_eq!(
        values.last().expect("last"),
        "again-029-with-a-longer-payload"
    );
}

#[tokio::test]
async fn a_cache_reduced_after_creation_holds_no_more_than_the_new_bound() {
    let dir = tempdir().expect("dir");
    fill(&dir, 60).await;

    let cache = crate::log::SealedFileCache::new(100);
    cache.set_capacity(3);
    let log = DiskLog::open(
        dir.path(),
        "t/ns/s/0",
        LogConfig {
            sealed_cache: Some(cache),
            ..config(100)
        },
    )
    .expect("reopen");
    assert!(log.segments().len() > 6);
    assert_eq!(read_from(&log, 0).await.len(), 60);
    assert!(log.open_sealed_segments() <= 3);
}

/// **A sealed segment's index is derived, never trusted**: one deleted after
/// the log opened is rebuilt from the segment on its first read, the read
/// answers the right records, and the rebuilt index is back on disk.
#[tokio::test]
async fn a_sealed_segment_with_its_index_gone_is_read_and_reindexed() {
    let dir = tempdir().expect("dir");
    fill(&dir, 60).await;
    let log = DiskLog::open(dir.path(), "t/ns/s/0", config(4)).expect("reopen");
    let active = log.segments().last().expect("segments").id;
    let mut removed = Vec::new();
    for entry in std::fs::read_dir(dir.path()).expect("list") {
        let path = entry.expect("entry").path();
        let sealed_index = path.extension().is_some_and(|ext| ext == "index")
            && path.file_stem().and_then(|s| s.to_str()) != Some(&format!("{active:020}"));
        if sealed_index {
            std::fs::remove_file(&path).expect("remove index");
            removed.push(path);
        }
    }
    assert!(!removed.is_empty(), "expected sealed segments with indexes");

    let records = read_from(&log, 5).await;
    assert_eq!(records[0], "value-005");
    assert_eq!(records.len(), 55);
    assert!(
        removed.iter().any(|path| path.exists()),
        "a read segment's index is rewritten"
    );
}

/// **Large indexes are held to a megabyte a slot**, all slots together, and
/// one is kept whatever its size.
#[cfg(feature = "raft")]
#[test]
fn index_memory_is_bounded_by_the_slots() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use super::{INDEX_BYTES_PER_SLOT, SealedFiles};
    use crate::log::Index;
    use crate::segment::frame::FrameSegmentHeader;
    use crate::segment::frame::index::{FrameIndex, FrameIndexEntry};

    let index = |bytes: usize| {
        let mut index = FrameIndex::new(&FrameSegmentHeader {
            seal: None,
            switched: false,
            base_offset: 0,
            first_index: Index::ZERO,
            created_at_micros: 0,
        });
        for at in 0..(bytes / size_of::<FrameIndexEntry>()) as u64 {
            index.push(FrameIndexEntry {
                index: Index::new(at),
                base_offset: at,
                position: 4096 * (at + 1),
            });
        }
        index.shrink();
        Arc::new(index)
    };
    let live = AtomicBool::new(false);
    let cache = SealedFiles::new(4);
    for _ in 0..10 {
        cache.insert_frames(
            SealedFiles::next_key(),
            &live,
            index(INDEX_BYTES_PER_SLOT * 3 / 2),
        );
        assert!(cache.index_bytes() <= 4 * INDEX_BYTES_PER_SLOT);
    }
    assert_eq!(cache.len(), 2);
    let huge = SealedFiles::next_key();
    cache.insert_frames(huge, &live, index(5 * INDEX_BYTES_PER_SLOT));
    assert_eq!(cache.len(), 1);
    assert!(cache.get_frames(huge).is_some());
    cache.forget_key(huge, &live);
    assert_eq!((cache.len(), cache.index_bytes()), (0, 0));
}
