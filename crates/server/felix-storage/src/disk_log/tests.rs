//! End-to-end behaviour of `DiskLog` through the `AppendOnlyLog` trait: the
//! durability guarantee each fsync mode actually delivers, restart semantics,
//! and the bounds on a range read.

mod append_and_read;
mod cancelled_flush;
mod commit;
mod conditional;
#[cfg(feature = "raft")]
mod dir_lock;
mod durability;
#[cfg(feature = "sim")]
mod flush_failures;
#[cfg(feature = "raft")]
mod gap;
mod generation_start;
mod head_floor;
mod headers;
mod inline_append;
mod offload;
mod placed_at_a_base_offset;
#[cfg(target_os = "linux")]
mod power_loss;
mod producers;
mod provider;
mod publisher;
mod record_generations;
mod replica_set;
mod replica_state;
mod reservation;
mod restore;
mod retention;
mod rollover;
#[cfg(feature = "sim")]
mod simulated_fs;
mod stalled_write;
mod trim;
mod truncation;
#[cfg(feature = "sim")]
mod v9_crash_points;
mod v9_kinds;
#[cfg(feature = "sim")]
mod vote_crash_points;
mod writeback;

use std::time::Duration;

use bytes::Bytes;
use tempfile::{TempDir, tempdir};

use super::*;
use crate::log::{AppendOnlyLog, FsyncMode, LogProvider, ShardKey};

fn record(payload: &str) -> AppendRecord {
    AppendRecord {
        payload: Bytes::copy_from_slice(payload.as_bytes()),
        timestamp_micros: 1_700_000_000,
        mark: Default::default(),
        publisher: None,
        headers: None,
    }
}

fn records(payloads: &[&str]) -> Vec<AppendRecord> {
    payloads.iter().map(|p| record(p)).collect()
}

/// A small-segment config so rollover is exercised without writing megabytes.
fn config(fsync_mode: FsyncMode) -> LogConfig {
    LogConfig {
        segment_size_bytes: crate::segment::SEGMENT_HEADER_LEN + 120,
        index_spacing_bytes: 48,
        fsync_mode,
        preallocate_segments: false,
        ..LogConfig::default()
    }
}

fn open(dir: &TempDir, fsync_mode: FsyncMode) -> DiskLog {
    DiskLog::open(dir.path(), "t/ns/s/0", config(fsync_mode)).expect("open")
}

/// For a test that holds the flush thread: a ring another test forces for
/// the process would otherwise take this log's flushes around it.
pub(super) fn pin_to_flush_thread(log: &DiskLog) {
    log.inner
        .flush_thread_only
        .store(true, std::sync::atomic::Ordering::Release);
}

async fn read_all(log: &DiskLog, start: Offset) -> Vec<String> {
    log.read_range(ReadRange {
        start,
        max_bytes: usize::MAX,
    })
    .await
    .expect("read")
    .records
    .into_iter()
    .map(|r| String::from_utf8(r.payload.to_vec()).expect("utf8"))
    .collect()
}

/// Start a roll and hold it at its seal. Returns the roll and the sender
/// that lets the seal go.
pub(super) async fn park_a_seal(
    log: &DiskLog,
) -> (
    tokio::task::JoinHandle<Result<crate::log::Offset>>,
    std::sync::mpsc::Sender<()>,
) {
    use std::sync::atomic::Ordering;

    use crate::disk_log::append::RollState;

    let (release, held) = std::sync::mpsc::channel();
    *log.inner.hold_next_seal.lock() = Some(held);
    let roller = log.clone();
    let roll = tokio::spawn(async move { roller.roll_now().await });
    for _ in 0..5_000 {
        if log.inner.hold_next_seal.lock().is_none()
            && log.inner.roll_state.load(Ordering::Acquire) == RollState::Sealing as u8
        {
            return (roll, release);
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    panic!("the roll never reached its seal");
}
