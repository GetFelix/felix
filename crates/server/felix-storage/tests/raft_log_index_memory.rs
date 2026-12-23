//! The memory a Raft log holds for its sealed segments.
//!
//! Its own test binary, since it counts the process's live heap bytes.

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use felix_storage::log::{AppendOnlyLog, FsyncMode, Index, LogConfig, ReadRange, SealedFileCache};
use felix_storage::raft_log::frame_log::{FrameLog, LogStart};
use felix_storage::raft_log::{FrameStore, FrameStoreConfig};
use felix_storage::segment::frame::{Frame, FrameBody, FrameKind, FrameRecord};

const START: LogStart = LogStart {
    index: Index::ZERO,
    offset: 0,
};

struct Live;
static LIVE: AtomicU64 = AtomicU64::new(0);

// SAFETY: every call goes to the system allocator unchanged.
unsafe impl GlobalAlloc for Live {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Live = Live;

const MIB: u64 = 1 << 20;

/// An entry of one record.
fn frame(index: u64, payload: &bytes::Bytes) -> Frame {
    Frame {
        kind: FrameKind::Data { producer: None },
        index: Index::new(index),
        generation: 1,
        base_offset: index,
        switched: false,
        body: FrameBody::Records(vec![FrameRecord {
            timestamp_micros: 0,
            payload: payload.clone(),
            publisher: None,
            headers: None,
        }]),
    }
}

/// Write `bytes` of frames holding `payload` bytes each, at the segment
/// settings of `config`.
fn fill(dir: &Path, config: &LogConfig, bytes: u64, payload: usize) {
    let frames = FrameStoreConfig::from(config).frames;
    let mut log = FrameLog::open(dir, "t/ns/raft/0", frames, START, None, &[]).expect("open");
    let payload = bytes::Bytes::from(vec![7; payload]);
    let (mut index, mut written) = (0, 0);
    while written < bytes {
        let batch: Vec<Frame> = (0..64).map(|at| frame(index + at, &payload)).collect();
        written += batch.iter().map(Frame::encoded_len).sum::<u64>();
        index += batch.len() as u64;
        log.append(&batch).expect("append");
    }
    log.sync().expect("sync");
}

/// The heap bytes allocated and not freed since `before`.
fn held_since(before: u64) -> u64 {
    LIVE.load(Ordering::Relaxed).saturating_sub(before)
}

/// **The memory of open logs does not grow with what they retain.** Four
/// logs whose indexes would take several megabytes hold next to nothing once
/// open, and no more than their cache allows once every entry was read.
#[tokio::test]
async fn the_indexes_of_open_logs_stay_within_their_cache() {
    const LOGS: u64 = 4;
    const RETAINED: u64 = 12 * MIB;
    const SLOTS: usize = 4;
    let config = LogConfig {
        segment_size_bytes: MIB,
        // An index entry for each frame, so little data makes large indexes.
        index_spacing_bytes: 64,
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        sealed_cache: Some(SealedFileCache::new(SLOTS)),
        ..LogConfig::default()
    };
    let root = tempfile::tempdir().expect("dir");
    let dir = |n: u64| root.path().join(n.to_string());
    let mut indexes = 0;
    for n in 0..LOGS {
        std::fs::create_dir(dir(n)).expect("dir");
        fill(&dir(n), &config, RETAINED, 100);
        for entry in std::fs::read_dir(dir(n)).expect("dir") {
            let entry = entry.expect("entry");
            if entry.path().extension().is_some_and(|ext| ext == "fidx") {
                indexes += entry.metadata().expect("metadata").len();
            }
        }
    }
    let segment_index = indexes / (LOGS * RETAINED / MIB);
    // The active segments, what a read buffers, and the logs themselves.
    let allowed = LOGS * segment_index + MIB;
    assert!(indexes > 2 * (allowed + SLOTS as u64 * segment_index));

    let before = LIVE.load(Ordering::Relaxed);
    let stores: Vec<FrameStore> = (0..LOGS)
        .map(|n| {
            FrameStore::open(&dir(n), "t/ns/raft/0", FrameStoreConfig::from(&config)).expect("open")
        })
        .collect();
    let opened = held_since(before);
    assert!(opened <= allowed, "{opened} bytes held once open");

    for store in &stores {
        let (mut start, mut records) = (0, 0);
        loop {
            let page = store
                .read_range(ReadRange {
                    start,
                    max_bytes: 64 << 10,
                })
                .await
                .expect("read");
            if page.records.is_empty() {
                break;
            }
            records += page.records.len() as u64;
            start = page.next;
        }
        assert_eq!(records, store.next_position().1);
    }
    let read = held_since(before);
    assert!(
        read <= allowed + SLOTS as u64 * segment_index,
        "{read} bytes held once every entry was read, of {indexes} bytes of indexes"
    );
    println!("{indexes} bytes of indexes: {opened} held once open, {read} once read");
}

/// Prints the bytes an open log holds for each retained GiB at the default
/// segment size and index spacing. Writes 1 GiB, so it is run by hand.
#[test]
#[ignore = "writes 1 GiB; run by hand"]
fn index_memory_at_the_default_settings() {
    let config = LogConfig::default();
    for payload in [1 << 10, 4 << 10, 64 << 10] {
        let dir = tempfile::tempdir().expect("dir");
        fill(dir.path(), &config, 1 << 30, payload);
        let frames = FrameStoreConfig::from(&config).frames;
        let began = std::time::Instant::now();
        let before = LIVE.load(Ordering::Relaxed);
        let log =
            FrameLog::open(dir.path(), "t/ns/raft/0", frames, START, None, &[]).expect("open");
        let held = held_since(before);
        println!(
            "{payload}-byte entries: {} segments, {:.2} MiB held per retained GiB, open took {:?}",
            std::fs::read_dir(dir.path())
                .expect("dir")
                .filter(|e| e
                    .as_ref()
                    .expect("entry")
                    .path()
                    .extension()
                    .is_some_and(|x| x == "frames"))
                .count(),
            held as f64 / MIB as f64,
            began.elapsed()
        );
        drop(log);
    }
}
