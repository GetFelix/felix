//! The same rules as `raft_log_refused_write.rs`, for a Raft log of batch
//! frames: a write the disk refuses is cut back off and tried again; a
//! failed flush or a failed rewind stops the log.
//!
//! Its own test binary because the faults go through the process-wide fault
//! file, which no other test may share.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use bytes::Bytes;
use felix_storage::StorageError;
use felix_storage::log::{AppendRecord, FsyncMode, LogRecord, RecordMark};
use felix_storage::raft_log::frame_log::FrameLogConfig;
use felix_storage::raft_log::{EntryCodec, FrameStore, FrameStoreConfig, RaftLog, TailBudget};
use openraft::entry::{Entry, EntryPayload, RaftEntry};
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::{CommittedLeaderIdOf, LogIdOf};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Blob(Vec<u8>);

impl fmt::Display for Blob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes", self.0.len())
    }
}

openraft::declare_raft_types!(
    Types:
        D = Blob,
        R = (),
        NodeId = u64,
        Node = openraft::impls::EmptyNode,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
);

type Membership = openraft::impls::Membership<u64, openraft::impls::EmptyNode>;
type BlobEntry = Entry<CommittedLeaderIdOf<Types>, EntryPayload<Blob, Membership>>;

#[derive(Clone, Copy)]
struct Codec;

impl EntryCodec<Types> for Codec {
    fn encode_data(&self, data: &Blob) -> io::Result<AppendRecord> {
        Ok(AppendRecord {
            payload: Bytes::from(data.0.clone()),
            timestamp_micros: 0,
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        })
    }

    fn decode_data(&self, record: LogRecord) -> io::Result<Blob> {
        Ok(Blob(record.payload.to_vec()))
    }

    fn encode_membership(&self, _: &Membership) -> io::Result<Bytes> {
        Err(io::Error::other("no membership here"))
    }

    fn decode_membership(&self, _: &[u8]) -> io::Result<Membership> {
        Err(io::Error::other("no membership here"))
    }

    fn encode_node_id(&self, node_id: &u64) -> String {
        node_id.to_string()
    }

    fn decode_node_id(&self, leader: &str) -> io::Result<u64> {
        leader.parse().map_err(io::Error::other)
    }
}

/// One test at a time: the fault file is the whole process's.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

type Log = RaftLog<Types, Codec, FrameStore>;

fn fault_file() -> &'static Path {
    static FILE: OnceLock<(tempfile::TempDir, PathBuf)> = OnceLock::new();
    &FILE
        .get_or_init(|| {
            let dir = tempfile::tempdir().expect("dir");
            let file = dir.path().join("faults");
            std::fs::write(&file, "").expect("fault file");
            // SAFETY: set before any log is opened, under `SERIAL`, and the
            // tests in this binary read no other environment.
            unsafe { std::env::set_var("FELIX_STORAGE_FAULT_FILE", &file) };
            (dir, file)
        })
        .1
}

/// Set the faults and wait out the interval the storage layer reuses its
/// last reading for.
fn set_faults(faults: &str) {
    std::fs::write(fault_file(), faults).expect("fault file");
    std::thread::sleep(Duration::from_millis(150));
}

fn open(dir: &tempfile::TempDir) -> Log {
    let config = FrameStoreConfig {
        frames: FrameLogConfig {
            segment_bytes: 1 << 20,
            index_spacing_bytes: 64,
            preallocate: false,
            repair_checksum_tail: false,
            verify_all: false,
            keys: None,
        },
        fsync_mode: FsyncMode::OnCommit,
        max_records_per_read: 10_000,
        sealed_cache: felix_storage::log::SealedFileCache::new(256),
    };
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", config).expect("open");
    RaftLog::on_frames(store, Codec, TailBudget::process()).expect("a Raft log")
}

/// A log holding the blank entry 0 a leader starts with.
async fn opened(dir: &tempfile::TempDir) -> Log {
    let mut raft = open(dir);
    let blank = BlobEntry::new_blank(LogIdOf::<Types>::new(1.into(), 0));
    let (tx, rx) = Types::oneshot();
    raft.append(vec![blank], IOFlushed::signal(tx))
        .await
        .expect("append the blank entry");
    rx.await
        .expect("callback")
        .expect("the blank entry flushed");
    raft
}

fn entry(index: u64) -> BlobEntry {
    let id = LogIdOf::<Types>::new(1.into(), index);
    BlobEntry::new_normal(id, Blob(format!("entry-{index}").into_bytes()))
}

async fn append(raft: &mut Log, index: u64) -> io::Result<()> {
    append_all(raft, vec![index]).await
}

async fn append_all(raft: &mut Log, indexes: Vec<u64>) -> io::Result<()> {
    let entries: Vec<BlobEntry> = indexes.into_iter().map(entry).collect();
    let (tx, rx) = Types::oneshot();
    raft.append(entries, IOFlushed::signal(tx)).await?;
    rx.await.expect("the callback was dropped")
}

/// Close the log and open it again, checking the open cut nothing off: a
/// retried write left no torn bytes behind.
async fn reopen(dir: &tempfile::TempDir, raft: Log) -> Log {
    let before = segment_sizes(dir.path());
    raft.frame_store().close().await.expect("close");
    drop(raft);
    let reopened = open(dir);
    assert_eq!(
        segment_sizes(dir.path()),
        before,
        "the reopened log cut bytes off its segments"
    );
    reopened
}

fn segment_sizes(dir: &Path) -> Vec<(PathBuf, u64)> {
    let mut sizes = Vec::new();
    for entry in std::fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.extension().is_some_and(|ext| ext == "frames") {
            let len = std::fs::metadata(&path).expect("metadata").len();
            // An empty spare holds no byte, and the close removes it.
            let spare = len == 0
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("pending-"));
            if !spare {
                sizes.push((path, len));
            }
        }
    }
    sizes.sort();
    sizes
}

/// Every normal entry's index and payload, as the log reads them.
async fn contents(raft: &mut Log) -> Vec<(u64, Vec<u8>)> {
    let mut reader = raft.get_log_reader().await;
    reader
        .try_get_log_entries(0..100)
        .await
        .expect("read")
        .into_iter()
        .filter_map(|entry| {
            let index = entry.index();
            match entry.payload {
                EntryPayload::Normal(Blob(bytes)) => Some((index, bytes)),
                _ => None,
            }
        })
        .collect()
}

fn expected(indexes: impl IntoIterator<Item = u64>) -> Vec<(u64, Vec<u8>)> {
    indexes
        .into_iter()
        .map(|index| (index, format!("entry-{index}").into_bytes()))
        .collect()
}

/// **A write refused by a full disk waits for the disk, then lands.** The
/// frame store cuts the refused bytes back off, so the retry writes the
/// entry once.
#[tokio::test]
async fn a_refused_write_is_held_and_lands_once_the_disk_takes_it() {
    let _serial = SERIAL.lock().await;
    set_faults("");
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = opened(&dir).await;
    append(&mut raft, 1)
        .await
        .expect("append on a healthy disk");

    set_faults("write=enospc\n");
    let held = tokio::spawn(async move {
        let appended = append(&mut raft, 2).await;
        (raft, appended)
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !held.is_finished(),
        "an append the disk refused returned instead of waiting for the disk"
    );

    set_faults("");
    let (mut raft, appended) = tokio::time::timeout(Duration::from_secs(10), held)
        .await
        .expect("the held append finished once the disk took it")
        .expect("task");
    appended.expect("the held append is written once the disk takes it");
    append(&mut raft, 3)
        .await
        .expect("the log goes on taking appends");
    assert_eq!(contents(&mut raft).await, expected(1..=3));

    let mut raft = reopen(&dir, raft).await;
    assert_eq!(contents(&mut raft).await, expected(1..=3));
}

/// **A batch refused part way through is written whole, once.** The fault
/// lands half the batch before it fails, so whole frames are on disk; the
/// rewind must take them off again or the retry duplicates them.
#[tokio::test]
async fn a_batch_refused_after_its_first_frame_lands_once() {
    let _serial = SERIAL.lock().await;
    set_faults("");
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = opened(&dir).await;
    append(&mut raft, 1)
        .await
        .expect("append on a healthy disk");

    set_faults("write=eio\n");
    let held = tokio::spawn(async move {
        let appended = append_all(&mut raft, vec![2, 3, 4]).await;
        (raft, appended)
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!held.is_finished(), "a refused batch was not held");

    set_faults("");
    let (mut raft, appended) = tokio::time::timeout(Duration::from_secs(10), held)
        .await
        .expect("the held batch finished once the disk took it")
        .expect("task");
    appended.expect("the held batch is written once the disk takes it");
    append(&mut raft, 5)
        .await
        .expect("the log goes on taking appends");
    assert_eq!(contents(&mut raft).await, expected(1..=5));

    let mut raft = reopen(&dir, raft).await;
    assert_eq!(contents(&mut raft).await, expected(1..=5));
}

/// **A member being stopped does not wait out a full disk**, and the
/// refused write leaves no bytes behind.
#[tokio::test]
async fn a_stop_ends_a_held_write_at_once() {
    let _serial = SERIAL.lock().await;
    set_faults("");
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = opened(&dir).await;
    let before = segment_sizes(dir.path());

    set_faults("write=enospc\n");
    let stopper = raft.clone();
    let held = tokio::spawn(async move { append(&mut raft, 1).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!held.is_finished(), "a refused write was not held");

    stopper.stop_retrying();
    let appended = tokio::time::timeout(Duration::from_secs(5), held)
        .await
        .expect("a stop ends the held write promptly")
        .expect("task");
    set_faults("");
    let err = appended.expect_err("a write the disk refused was reported written");
    let full = err
        .get_ref()
        .and_then(|err| err.downcast_ref::<StorageError>())
        .is_some_and(|err| matches!(err, StorageError::Full(_)));
    assert!(
        full,
        "the held write failed with something other than the disk's error: {err}"
    );
    assert_eq!(
        segment_sizes(dir.path()),
        before,
        "a refused write left part of itself in the segment"
    );
}

/// **A write whose rewind fails is not retried.** The segment's shape on
/// disk is unknown then, so the log stops.
#[tokio::test]
async fn a_write_whose_rewind_fails_stops_the_log() {
    let _serial = SERIAL.lock().await;
    set_faults("");
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = opened(&dir).await;

    set_faults("write=enospc\nrewind=fail\n");
    let appended = tokio::time::timeout(Duration::from_secs(5), append(&mut raft, 1))
        .await
        .expect("a write whose rewind failed answers at once");
    set_faults("");
    let err = appended.expect_err("a write whose rewind failed was reported written");
    assert!(
        err.to_string().contains("could not be rewound"),
        "the append failed with something other than the rewind: {err}"
    );
    let next = tokio::time::timeout(Duration::from_secs(5), append(&mut raft, 1))
        .await
        .expect("an append to a stopped log fails at once");
    assert!(next.is_err(), "a stopped log took an append");
}

/// **A failed flush is not retried.** The disk's state is unknown after it,
/// so the callback fails and the next append fails at once.
#[tokio::test]
async fn a_failed_flush_stops_the_log_and_is_not_retried() {
    let _serial = SERIAL.lock().await;
    set_faults("");
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = opened(&dir).await;

    set_faults("fsync=fail\n");
    let flushed = tokio::time::timeout(Duration::from_secs(10), append(&mut raft, 1))
        .await
        .expect("a failed flush answers");
    set_faults("");
    assert!(flushed.is_err(), "a failed flush was reported flushed");
    let next = tokio::time::timeout(Duration::from_secs(5), append(&mut raft, 2))
        .await
        .expect("an append to a stopped log fails at once");
    assert!(next.is_err(), "a stopped log took an append");
}
