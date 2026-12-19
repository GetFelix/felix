use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use bytes::Bytes;
use tempfile::tempdir;

use super::*;
use crate::log::{AppendOnlyLog, AppendRecord, FsyncMode, ReadRange, Retention};

fn config() -> LogConfig {
    LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        ..LogConfig::default()
    }
}

fn shard(stream: &str) -> ShardKey {
    ShardKey {
        tenant: "t".into(),
        namespace: "ns".into(),
        stream: stream.into(),
        shard: 0,
    }
}

fn record(payload: &str) -> AppendRecord {
    AppendRecord {
        payload: Bytes::copy_from_slice(payload.as_bytes()),
        timestamp_micros: 1,
        mark: Default::default(),
        publisher: None,
        headers: None,
    }
}

#[tokio::test]
async fn a_closed_shard_fences_old_handles_and_reopens_from_disk() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    let old = provider.open_shard(&shard("orders")).expect("open");
    old.append(&[record("a"), record("b")])
        .await
        .expect("append");

    provider.close_shard(&shard("orders")).await.expect("close");
    assert!(old.is_closed());
    assert!(provider.open_shards().is_empty());
    assert!(matches!(
        old.append(&[record("late")]).await,
        Err(StorageError::Closed(_))
    ));
    assert!(matches!(
        old.read_range(ReadRange {
            start: 0,
            max_bytes: 1024
        })
        .await,
        Err(StorageError::Closed(_))
    ));

    let fresh = provider.open_shard(&shard("orders")).expect("reopen");
    assert!(!fresh.is_closed());
    assert_eq!(fresh.tail_offset().await.expect("tail"), 2);
    let appended = fresh.append(&[record("c")]).await.expect("append");
    assert_eq!(appended.first_offset, 2);
}

#[tokio::test]
async fn closing_a_shard_that_is_not_open_is_a_no_op() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    provider.close_shard(&shard("never")).await.expect("close");
    let other = provider.open_shard(&shard("other")).expect("open");
    provider.close_shard(&shard("never")).await.expect("close");
    assert!(!other.is_closed());
}

/// Descriptors this process holds on files under `dir`.
#[cfg(target_os = "linux")]
fn open_files_under(dir: &std::path::Path) -> usize {
    std::fs::read_dir("/proc/self/fd")
        .expect("fds")
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter(|target| target.starts_with(dir))
        .count()
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn closing_a_shard_releases_its_files() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    let log = provider.open_shard(&shard("orders")).expect("open");
    log.append(&[record("a")]).await.expect("append");
    drop(log);
    assert!(open_files_under(dir.path()) > 0, "an open log holds files");

    provider.close_shard(&shard("orders")).await.expect("close");
    assert_eq!(open_files_under(dir.path()), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opening_one_shard_does_not_wait_on_a_slow_open_of_another() {
    let dir = tempdir().expect("dir");
    let provider = Arc::new(DiskLogProvider::new(dir.path(), config()).expect("provider"));
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let entered_tx = parking_lot::Mutex::new(entered_tx);
    let release_rx = parking_lot::Mutex::new(release_rx);
    provider.set_open_hook(move |key| {
        if key.stream == "slow" {
            entered_tx.lock().send(()).expect("signal");
            // Bounded, so a regression fails the test below rather than
            // hanging it.
            let _ = release_rx.lock().recv_timeout(Duration::from_secs(10));
        }
    });

    let slow = tokio::task::spawn_blocking({
        let provider = Arc::clone(&provider);
        move || provider.open_shard(&shard("slow"))
    });
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the slow open started");

    let fast = tokio::task::spawn_blocking({
        let provider = Arc::clone(&provider);
        move || provider.open_shard(&shard("fast"))
    });
    let fast = tokio::time::timeout(Duration::from_secs(5), fast)
        .await
        .expect("the open of another shard waited on the slow one")
        .expect("join");
    fast.expect("fast open");

    release_tx.send(()).expect("release");
    slow.await.expect("join").expect("slow open");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_opens_of_one_shard_open_it_once() {
    let dir = tempdir().expect("dir");
    let provider = Arc::new(DiskLogProvider::new(dir.path(), config()).expect("provider"));
    let opens = Arc::new(AtomicUsize::new(0));
    provider.set_open_hook({
        let opens = Arc::clone(&opens);
        move |_| {
            opens.fetch_add(1, Ordering::SeqCst);
            // Long enough that every caller below arrives mid-open.
            std::thread::sleep(Duration::from_millis(200));
        }
    });

    let callers: Vec<_> = (0..8)
        .map(|_| {
            let provider = Arc::clone(&provider);
            tokio::task::spawn_blocking(move || provider.open_shard(&shard("same")))
        })
        .collect();
    let mut logs = Vec::new();
    for caller in callers {
        logs.push(caller.await.expect("join").expect("open"));
    }
    assert_eq!(opens.load(Ordering::SeqCst), 1);

    // One log, not eight over the same files: a write through one is the
    // tail of all.
    logs[0].append(&[record("a")]).await.expect("append");
    for log in &logs {
        assert_eq!(log.tail_offset().await.expect("tail"), 1);
    }
}

/// A fresh node's stream root, and the acknowledged record in it, survive a
/// power loss that lands before anything else flushes the storage directory.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_fresh_root_keeps_its_acknowledged_record_through_a_power_loss() {
    use crate::io::power_loss::{PowerLoss, Writeback};

    let dir = tempdir().expect("dir");
    let observer = PowerLoss::install(dir.path()).expect("install");
    let config = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        ..config()
    };
    let provider =
        DiskLogProvider::new(dir.path().join("streams"), config.clone()).expect("provider");
    let log = provider.open_shard(&shard("orders")).expect("open");
    log.append(&[record("acked")]).await.expect("append");

    for seed in 0..32 {
        let image = tempdir().expect("image");
        observer
            .crash(seed, Writeback::AnySubset, image.path())
            .expect("crash");
        let root = image.path().join("streams");
        assert!(root.is_dir(), "seed {seed} lost the stream root");
        let recovered = DiskLogProvider::new(root, config.clone()).expect("reopen");
        let read = recovered
            .open_shard(&shard("orders"))
            .expect("open")
            .read_range(ReadRange {
                start: 0,
                max_bytes: 1024,
            })
            .await
            .expect("read")
            .records;
        assert_eq!(read.len(), 1, "seed {seed} lost the acknowledged record");
        recovered.shutdown().await.expect("shutdown");
    }
    provider.shutdown().await.expect("shutdown");
}

/// **A stream's own retention bounds its logs and no other stream's**, both
/// the shards already open when it is set and the ones opened after.
#[tokio::test]
async fn a_streams_retention_bounds_only_its_own_logs() {
    let dir = tempdir().expect("dir");
    let config = LogConfig {
        segment_size_bytes: crate::segment::SEGMENT_HEADER_LEN + 80,
        index_spacing_bytes: 32,
        retention_check_interval: Duration::from_secs(3600),
        ..config()
    };
    let provider = DiskLogProvider::new(dir.path(), config).expect("provider");
    let orders = provider.open_shard(&shard("orders")).expect("open");
    let events = provider.open_shard(&shard("events")).expect("open");

    let bound = Retention {
        bytes: Some(crate::segment::SEGMENT_HEADER_LEN + 120),
        age: None,
    };
    provider
        .set_stream_retention("t", "ns", "orders", bound)
        .expect("set retention");
    let later = provider
        .open_shard(&ShardKey {
            shard: 1,
            ..shard("orders")
        })
        .expect("open");
    assert_eq!(later.retention(), bound);
    assert_eq!(events.retention(), Retention::default());

    for log in [&orders, &events] {
        for payload in ["a", "b", "c", "d", "e", "f", "g", "h"] {
            log.append(&[record(payload)]).await.expect("append");
        }
    }
    assert!(
        orders
            .enforce_retention_now()
            .await
            .expect("sweep")
            .segments_deleted
            > 0
    );
    assert!(orders.base_offset() > 0);
    assert_eq!(
        events
            .enforce_retention_now()
            .await
            .expect("sweep")
            .segments_deleted,
        0
    );
    assert_eq!(events.base_offset(), 0);
}

/// A bound the stream leaves unset comes from the provider's configuration,
/// and a zero is refused rather than read as "keep nothing".
#[tokio::test]
async fn a_streams_retention_falls_back_per_bound_and_refuses_zero() {
    let dir = tempdir().expect("dir");
    let config = LogConfig {
        retention_age: Some(Duration::from_secs(60)),
        retention_check_interval: Duration::from_secs(3600),
        ..config()
    };
    let provider = DiskLogProvider::new(dir.path(), config).expect("provider");
    let orders = provider.open_shard(&shard("orders")).expect("open");

    provider
        .set_stream_retention(
            "t",
            "ns",
            "orders",
            Retention {
                bytes: Some(1 << 20),
                age: None,
            },
        )
        .expect("set retention");
    assert_eq!(
        orders.retention(),
        Retention {
            bytes: Some(1 << 20),
            age: Some(Duration::from_secs(60)),
        }
    );

    let zero = Retention {
        bytes: Some(0),
        age: None,
    };
    assert!(matches!(
        provider.set_stream_retention("t", "ns", "orders", zero),
        Err(StorageError::InvalidConfig(_))
    ));
}

/// Looking up a log that is not open neither opens it nor creates its
/// directory, so a read-only caller leaves nothing behind.
#[tokio::test]
async fn looking_for_an_open_log_creates_nothing() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    let before: Vec<_> = std::fs::read_dir(dir.path()).expect("read").collect();

    assert!(provider.opened_shard(&shard("orders")).is_none());
    let after: Vec<_> = std::fs::read_dir(dir.path()).expect("read").collect();
    assert_eq!(before.len(), after.len());

    provider.open_shard(&shard("orders")).expect("open");
    assert!(provider.opened_shard(&shard("orders")).is_some());
    provider.close_shard(&shard("orders")).await.expect("close");
    assert!(provider.opened_shard(&shard("orders")).is_none());
}

/// A stream's hold reaches its open shards at once, and the ones opened
/// later before their first sweep. Other streams keep their own.
#[tokio::test]
async fn a_streams_retention_hold_reaches_open_and_later_shards() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    let open = provider.open_shard(&shard("s")).expect("open");
    let other = provider.open_shard(&shard("other")).expect("open");

    provider
        .set_stream_retention_hold("t", "ns", "s", true)
        .await
        .expect("hold");
    assert!(open.retention_held_at_commit());
    assert!(!other.retention_held_at_commit());
    let later = provider
        .open_shard(&ShardKey {
            shard: 1,
            ..shard("s")
        })
        .expect("open");
    assert!(later.retention_held_at_commit());

    provider
        .set_stream_retention_hold("t", "ns", "s", false)
        .await
        .expect("lift");
    assert!(!open.retention_held_at_commit());
    assert!(!later.retention_held_at_commit());
}

/// A provider configured to lift every hold, as a broker that does not
/// replicate is, ignores a stream asking for one.
#[tokio::test]
async fn a_lifted_provider_ignores_a_streams_hold() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(
        dir.path(),
        LogConfig {
            retention_hold: crate::log::RetentionHold::Lifted,
            ..config()
        },
    )
    .expect("provider");
    let open = provider.open_shard(&shard("s")).expect("open");
    provider
        .set_stream_retention_hold("t", "ns", "s", true)
        .await
        .expect("hold");
    assert!(!open.retention_held_at_commit());
    let later = provider
        .open_shard(&ShardKey {
            shard: 1,
            ..shard("s")
        })
        .expect("open");
    assert!(!later.retention_held_at_commit());
}

#[tokio::test]
async fn a_new_incarnation_never_sees_the_old_ones_records() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    provider.set_stream_incarnation("t", "ns", "orders", Some(7));
    let old = provider.open_shard(&shard("orders")).expect("open");
    old.append(&[record("a"), record("b")])
        .await
        .expect("append");

    // A broker that missed the delete: the new incarnation is set while the
    // old log is still open, and still gets a log of its own.
    provider.set_stream_incarnation("t", "ns", "orders", Some(8));
    let new = provider.open_shard(&shard("orders")).expect("open new");
    assert_eq!(new.tail_offset().await.expect("tail"), 0);
    assert!(!old.is_closed());

    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect("retire");
    assert!(old.is_closed());
    let reopened = provider
        .opened_shard(&shard("orders"))
        .expect("new still open");
    assert_eq!(reopened.tail_offset().await.expect("tail"), 0);
}

#[tokio::test]
async fn a_retired_stream_opens_nothing_and_comes_back_empty() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    let old = provider.open_shard(&shard("orders")).expect("open");
    old.append(&[record("a")]).await.expect("append");

    provider.set_stream_incarnation("t", "ns", "orders", None);
    provider
        .retire_stream("t", "ns", "orders", 0)
        .await
        .expect("retire");
    assert!(old.is_closed());
    assert!(matches!(
        provider.open_shard(&shard("orders")),
        Err(StorageError::Closed(_))
    ));
    assert!(!layout::shard_dir(dir.path(), &shard("orders")).exists());

    // Created again at the same incarnation, as an older control plane does.
    provider.set_stream_incarnation("t", "ns", "orders", Some(0));
    let fresh = provider.open_shard(&shard("orders")).expect("open again");
    assert_eq!(fresh.tail_offset().await.expect("tail"), 0);
}

#[tokio::test]
async fn with_registration_required_an_unregistered_stream_opens_nothing() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    provider.require_registration();
    assert!(matches!(
        provider.open_shard(&shard("orders")),
        Err(StorageError::Closed(_))
    ));
    assert!(!layout::shard_dir(dir.path(), &shard("orders")).exists());

    provider.set_stream_incarnation("t", "ns", "orders", Some(3));
    provider.open_shard(&shard("orders")).expect("open");
    assert!(layout::incarnation_dir(dir.path(), &shard("orders"), 3).is_dir());
}

/// The directory index is read from disk once; one created after that is
/// still found and retired.
#[tokio::test]
async fn a_directory_opened_after_the_index_was_read_is_still_retired() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    provider.set_stream_incarnation("t", "ns", "orders", Some(7));
    assert!(
        provider
            .stream_incarnations_on_disk("t", "ns", "orders")
            .expect("scan")
            .is_empty()
    );
    let log = provider.open_shard(&shard("orders")).expect("open");
    log.append(&[record("a")]).await.expect("append");
    assert_eq!(
        provider
            .stream_incarnations_on_disk("t", "ns", "orders")
            .expect("scan")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![7]
    );
    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect("retire");
    assert!(!layout::incarnation_dir(dir.path(), &shard("orders"), 7).exists());
}

#[tokio::test]
async fn retiring_a_stream_deletes_its_offloaded_copies() {
    let dir = tempdir().expect("dir");
    let archive = dir.path().join("archive");
    let config = LogConfig {
        segment_size_bytes: crate::segment::SEGMENT_HEADER_LEN + 120,
        retention_check_interval: Duration::from_secs(3600),
        offload: Some(crate::log::OffloadTarget::LocalDir {
            dir: archive.clone(),
            node: "node-a".into(),
        }),
        ..config()
    };
    let provider = DiskLogProvider::new(dir.path().join("logs"), config).expect("provider");
    let mut copies = Vec::new();
    for stream in ["orders", "payments"] {
        provider.set_stream_incarnation("t", "ns", stream, Some(7));
        let log = provider.open_shard(&shard(stream)).expect("open");
        for i in 0..24 {
            log.append(&[record(&format!("record-{i:02}"))])
                .await
                .expect("append");
        }
        log.sync().await.expect("sync");
        log.enforce_retention_now().await.expect("offload pass");
        let name = layout::incarnation_dir(provider.root(), &shard(stream), 7)
            .file_name()
            .expect("name")
            .to_owned();
        let copied = archive.join("node-a").join(name);
        assert!(
            std::fs::read_dir(&copied).expect("copies").count() > 0,
            "{stream} offloaded nothing"
        );
        copies.push(copied);
    }

    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect("retire");
    assert!(!copies[0].exists(), "the deleted stream's copies stay");
    assert!(
        std::fs::read_dir(&copies[1]).expect("copies").count() > 0,
        "another stream's copies went too"
    );
    // Again, with nothing left to do.
    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect("retire again");
}

/// A provider offloading to `archive`, with `stream` at `incarnation` holding
/// offloaded copies. Returns the stream's copy directory in the archive.
async fn offloaded(
    provider: &DiskLogProvider,
    archive: &std::path::Path,
    stream: &str,
    incarnation: u64,
) -> std::path::PathBuf {
    provider.set_stream_incarnation("t", "ns", stream, Some(incarnation));
    let log = provider.open_shard(&shard(stream)).expect("open");
    for i in 0..24 {
        log.append(&[record(&format!("record-{i:02}"))])
            .await
            .expect("append");
    }
    log.sync().await.expect("sync");
    log.enforce_retention_now().await.expect("offload pass");
    let name = layout::incarnation_dir_name(&shard(stream), incarnation);
    let copied = archive.join("node-a").join(name);
    assert!(
        std::fs::read_dir(&copied).expect("copies").count() > 0,
        "{stream}/{incarnation} offloaded nothing"
    );
    copied
}

fn offloading_config(archive: &std::path::Path) -> LogConfig {
    LogConfig {
        segment_size_bytes: crate::segment::SEGMENT_HEADER_LEN + 120,
        retention_check_interval: Duration::from_secs(3600),
        offload: Some(crate::log::OffloadTarget::LocalDir {
            dir: archive.to_path_buf(),
            node: "node-a".into(),
        }),
        ..config()
    }
}

#[tokio::test]
async fn retiring_one_incarnation_keeps_the_copies_of_the_others() {
    let dir = tempdir().expect("dir");
    let archive = dir.path().join("archive");
    let provider = DiskLogProvider::new(dir.path().join("logs"), offloading_config(&archive))
        .expect("provider");
    let mut copies = Vec::new();
    for incarnation in [0, 7, 8] {
        copies.push(offloaded(&provider, &archive, "orders", incarnation).await);
    }

    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect("retire");
    assert!(!copies[1].exists(), "incarnation 7's copies stay");
    for kept in [&copies[0], &copies[2]] {
        assert!(
            std::fs::read_dir(kept).expect("copies").count() > 0,
            "{} lost its copies",
            kept.display()
        );
    }
}

#[tokio::test]
async fn a_manifest_that_cannot_be_read_keeps_the_shard_for_the_retry() {
    let dir = tempdir().expect("dir");
    let archive = dir.path().join("archive");
    let provider = DiskLogProvider::new(dir.path().join("logs"), offloading_config(&archive))
        .expect("provider");
    let copied = offloaded(&provider, &archive, "orders", 7).await;
    let local = layout::incarnation_dir(provider.root(), &shard("orders"), 7);
    let manifest = super::super::offload::manifest::path_in(&local);
    let saved = std::fs::read(&manifest).expect("manifest");
    // A directory in its place reads as an I/O error, not as bad content.
    std::fs::remove_file(&manifest).expect("remove");
    std::fs::create_dir(&manifest).expect("dir in its place");

    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect_err("an unreadable manifest must not retire the shard");
    assert!(local.exists(), "the local folder went");
    assert!(manifest.exists(), "the manifest went");
    assert!(copied.exists(), "the copies went");

    std::fs::remove_dir(&manifest).expect("clear");
    std::fs::write(&manifest, saved).expect("restore");
    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect("retry");
    assert!(!local.exists() && !copied.exists());
}

#[tokio::test]
async fn a_retire_that_fails_partway_completes_on_retry() {
    let dir = tempdir().expect("dir");
    let archive = dir.path().join("archive");
    let provider = DiskLogProvider::new(dir.path().join("logs"), offloading_config(&archive))
        .expect("provider");
    let copied = offloaded(&provider, &archive, "orders", 7).await;
    let local = layout::incarnation_dir(provider.root(), &shard("orders"), 7);
    let recorded = super::super::offload::manifest::load(&local).expect("manifest");
    assert!(recorded.entries().len() > 1, "need several copies");
    // The last recorded copy cannot be removed as a file, after the earlier
    // ones already were.
    let last = archive.join(&recorded.entries().last().expect("entry").key);
    std::fs::remove_file(&last).expect("remove");
    std::fs::create_dir(&last).expect("dir in its place");
    std::fs::write(last.join("pin"), b"x").expect("pin");

    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect_err("the copy that cannot be removed fails the retire");
    assert!(local.exists(), "the local folder went on a failed retire");
    assert!(
        super::super::offload::manifest::path_in(&local).exists(),
        "the manifest went on a failed retire"
    );

    std::fs::remove_dir_all(&last).expect("clear");
    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect("retry completes, copies already gone count as done");
    assert!(!local.exists() && !copied.exists());
}

#[tokio::test]
async fn logs_under_one_provider_share_the_open_sealed_segment_bound() {
    use crate::segment::SEGMENT_HEADER_LEN;

    let dir = tempdir().expect("dir");
    let config = LogConfig {
        segment_size_bytes: SEGMENT_HEADER_LEN + 120,
        max_open_sealed_segments: 3,
        ..config()
    };
    let provider = DiskLogProvider::new(dir.path(), config).expect("provider");
    let mut logs = Vec::new();
    for n in 0..4 {
        let log = provider.open_shard(&shard(&format!("s{n}"))).expect("open");
        for i in 0..30 {
            log.append(&[record(&format!("value-{i:03}"))])
                .await
                .expect("append");
        }
        logs.push(log);
    }
    // Every log has far more than 3 sealed segments; read them all back.
    for log in &logs {
        assert!(log.segments().len() > 6);
        for descriptor in log.segments() {
            log.read_range(ReadRange {
                start: descriptor.base_offset,
                max_bytes: usize::MAX,
            })
            .await
            .expect("read");
            assert!(provider.sealed_files.len() <= 3);
        }
    }
    assert!(provider.sealed_files.len() <= 3);
    assert!(
        logs.iter()
            .all(|log| log.uses_sealed_files(&provider.sealed_files))
    );

    // A closed shard leaves nothing of its own in the shared cache.
    for n in 0..4 {
        provider
            .close_shard(&shard(&format!("s{n}")))
            .await
            .expect("close");
    }
    assert_eq!(provider.sealed_files.len(), 0);
}

/// The marker has to land in the directory an open would use, or the hybrid
/// could still open the Raft member's log.
#[tokio::test]
async fn a_raft_claim_marks_the_directory_the_incarnation_opens() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    provider.set_stream_incarnation("t", "ns", "orders", Some(7));

    assert!(matches!(
        provider.claim_for_raft(&shard("orders"), 6),
        Err(StorageError::Closed(_))
    ));
    let (claimed, label) = provider.claim_for_raft(&shard("orders"), 7).expect("claim");
    assert_eq!(
        claimed,
        layout::incarnation_dir(dir.path(), &shard("orders"), 7)
    );
    assert_eq!(label, layout::shard_label(&shard("orders")));
    assert!(!layout::shard_dir(dir.path(), &shard("orders")).exists());

    let Err(StorageError::Io(err)) = provider.open_incarnation(&shard("orders"), None, 7) else {
        panic!("the hybrid opened a Raft member's directory");
    };
    assert!(err.to_string().contains("holds a Raft member's log"));

    // Found by a retire like any directory an open made.
    provider
        .retire_stream("t", "ns", "orders", 7)
        .await
        .expect("retire");
    assert!(!claimed.exists());
}

/// A re-form survey reads a claimed directory or an absent one, never a
/// hybrid log no Raft member claimed, and never another incarnation's.
#[tokio::test]
async fn a_raft_dir_is_claimed_or_absent() {
    let dir = tempdir().expect("dir");
    let provider = DiskLogProvider::new(dir.path(), config()).expect("provider");
    provider.set_stream_incarnation("t", "ns", "orders", Some(7));
    let expected = layout::incarnation_dir(dir.path(), &shard("orders"), 7);

    assert_eq!(provider.raft_dir(&shard("orders"), 6).expect("read"), None);
    assert_eq!(
        provider.raft_dir(&shard("orders"), 7).expect("read"),
        Some(expected.clone()),
        "nothing there reads as an empty copy"
    );
    assert!(!expected.exists(), "a survey created the directory");

    std::fs::create_dir_all(&expected).expect("hybrid dir");
    assert_eq!(provider.raft_dir(&shard("orders"), 7).expect("read"), None);
    std::fs::remove_dir(&expected).expect("remove");

    provider.claim_for_raft(&shard("orders"), 7).expect("claim");
    assert_eq!(
        provider.raft_dir(&shard("orders"), 7).expect("read"),
        Some(expected)
    );
}

/// Tenant keys for the keyring tests: `t` encrypts, every other tenant does
/// not.
struct OneTenant(Arc<felix_keys::HybridPrivateKey>);

impl crate::encryption::TenantKeys for OneTenant {
    fn current(&self, tenant: &str) -> Option<Arc<felix_keys::HybridPrivateKey>> {
        (tenant == "t").then(|| Arc::clone(&self.0))
    }

    fn by_id(
        &self,
        tenant: &str,
        id: felix_keys::KeyId,
    ) -> Option<Arc<felix_keys::HybridPrivateKey>> {
        (tenant == "t" && id == self.0.public_key().id()).then(|| Arc::clone(&self.0))
    }
}

fn keyring_config(key: &Arc<felix_keys::HybridPrivateKey>) -> LogConfig {
    let tenants = Arc::new(OneTenant(Arc::clone(key)));
    LogConfig {
        keyrings: Some(crate::encryption::Keyrings::new(
            crate::encryption::KeyringSource::new("cluster", tenants),
        )),
        ..config()
    }
}

/// Whether any file under `root` holds `needle` as it is.
fn in_the_clear(root: &std::path::Path, needle: &[u8]) -> bool {
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                dirs.push(path);
            } else if std::fs::read(&path)
                .unwrap_or_default()
                .windows(needle.len())
                .any(|window| window == needle)
            {
                return true;
            }
        }
    }
    false
}

#[tokio::test]
async fn a_shard_of_an_encrypting_tenant_is_sealed_under_its_own_keyring() {
    let dir = tempdir().expect("dir");
    let key = Arc::new(felix_keys::HybridPrivateKey::generate().expect("key"));
    let provider = DiskLogProvider::new(dir.path(), keyring_config(&key)).expect("provider");
    let log = provider.open_shard(&shard("orders")).expect("open");
    let keys = log.config().keys.clone().expect("the shard has a keyring");
    log.append(&[record("secret-order-payload")])
        .await
        .expect("append");

    let other = provider.open_shard(&shard("refunds")).expect("open");
    let other_keys = other.config().keys.clone().expect("a keyring");
    assert_ne!(keys.id(), other_keys.id(), "one keyring per shard");
    provider.shutdown().await.expect("shutdown");
    assert!(!in_the_clear(dir.path(), b"secret-order-payload"));

    let reopened = DiskLogProvider::new(dir.path(), keyring_config(&key)).expect("provider");
    let log = reopened.open_shard(&shard("orders")).expect("reopen");
    assert_eq!(log.config().keys.as_ref().map(|k| k.id()), Some(keys.id()));
    let read = log
        .read_range(ReadRange {
            start: 0,
            max_bytes: 1024,
        })
        .await
        .expect("read")
        .records;
    assert_eq!(read.len(), 1);
    assert_eq!(&read[0].payload[..], b"secret-order-payload");
    reopened.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn segments_rolled_after_a_rotation_seal_under_the_new_key_and_all_read_back() {
    let dir = tempdir().expect("dir");
    let key = Arc::new(felix_keys::HybridPrivateKey::generate().expect("key"));
    // Every bytes sealed bring a rotation, so each rolled segment gets a key.
    let rotating = |key: &Arc<felix_keys::HybridPrivateKey>| {
        let tenants = Arc::new(OneTenant(Arc::clone(key)));
        LogConfig {
            segment_size_bytes: 4096,
            keyrings: Some(crate::encryption::Keyrings::new(
                crate::encryption::KeyringSource::new("cluster", tenants).with_rotation(
                    crate::encryption::RotationPolicy {
                        max_age: std::time::Duration::from_secs(1 << 40),
                        max_bytes: 1,
                    },
                ),
            )),
            ..config()
        }
    };
    let payloads: Vec<String> = (0..40)
        .map(|n| format!("rotated-payload-{n:03}-{}", "x".repeat(300)))
        .collect();
    let provider = DiskLogProvider::new(dir.path(), rotating(&key)).expect("provider");
    let log = provider.open_shard(&shard("orders")).expect("open");
    let keys = log.config().keys.clone().expect("a keyring");
    for payload in &payloads {
        log.append(&[record(payload)]).await.expect("append");
        // A roll only starts a rotation; let it land before the next.
        keys.settle();
    }
    let held = keys.current().key_ids().count();
    assert!(held > 2, "rolled segments rotated the key, holds {held}");
    provider.shutdown().await.expect("shutdown");
    assert!(!in_the_clear(dir.path(), b"rotated-payload"));

    let reopened = DiskLogProvider::new(dir.path(), rotating(&key)).expect("provider");
    let log = reopened.open_shard(&shard("orders")).expect("reopen");
    assert_eq!(
        log.config()
            .keys
            .as_ref()
            .map(|keys| keys.current().key_ids().count()),
        Some(held),
        "every key was stored"
    );
    let mut read = Vec::new();
    while read.len() < payloads.len() {
        let batch = log
            .read_range(ReadRange {
                start: u64::try_from(read.len()).expect("small"),
                max_bytes: 1 << 20,
            })
            .await
            .expect("read")
            .records;
        assert!(!batch.is_empty(), "read stalled at {}", read.len());
        read.extend(batch);
    }
    for (record, payload) in read.iter().zip(&payloads) {
        assert_eq!(&record.payload[..], payload.as_bytes());
    }
    reopened.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn keys_of_segments_retention_removed_leave_the_keyring_and_the_rest_reads() {
    let dir = tempdir().expect("dir");
    let key = Arc::new(felix_keys::HybridPrivateKey::generate().expect("key"));
    let tenants = Arc::new(OneTenant(Arc::clone(&key)));
    let config = LogConfig {
        segment_size_bytes: 4096,
        retention_bytes: Some(8192),
        keyrings: Some(crate::encryption::Keyrings::new(
            crate::encryption::KeyringSource::new("cluster", tenants).with_rotation(
                // Never due on its own: the test rotates by hand, so which
                // segments a key covers does not hang on when a background
                // rotation lands.
                crate::encryption::RotationPolicy {
                    max_age: std::time::Duration::from_secs(1 << 40),
                    max_bytes: u64::MAX,
                },
            ),
        )),
        ..config()
    };
    let provider = DiskLogProvider::new(dir.path(), config).expect("provider");
    let log = provider.open_shard(&shard("orders")).expect("open");
    let payload = |n: u64| format!("kept-{n:03}-{}", "y".repeat(300));
    let keys = log.config().keys.clone().expect("a keyring");
    for n in 0..20 {
        log.append(&[record(&payload(n))]).await.expect("append");
    }
    // Segments from the next roll on take key 2; retention keeps far less
    // than the 60 records written after it, so every segment under key 1 goes.
    assert_eq!(keys.rotate().expect("rotate"), 2);
    for n in 20..80 {
        log.append(&[record(&payload(n))]).await.expect("append");
    }
    let before = keys.current().key_ids().count();
    assert_eq!(before, 2);
    let outcome = log.enforce_retention_now().await.expect("retention");
    assert!(outcome.segments_deleted > 0, "retention removed segments");
    let first = log.base_offset();
    assert!(first > 0);

    // Retention dropped the key of the segments it removed.
    let held = keys.current().key_ids().count();
    assert_eq!(
        keys.current().key_ids().collect::<Vec<_>>(),
        vec![2],
        "the removed segments' key goes: {held} of {before}"
    );
    assert_eq!(keys.prune().expect("prune"), 0, "nothing left to drop");
    let segments = std::fs::read_dir(log.dir())
        .expect("dir")
        .filter(|entry| {
            entry
                .as_ref()
                .is_ok_and(|entry| entry.file_name().to_string_lossy().ends_with(".log"))
        })
        .count();
    assert!(held <= segments + 1, "{held} keys for {segments} segments");

    let read = log
        .read_range(ReadRange {
            start: first,
            max_bytes: 1 << 20,
        })
        .await
        .expect("the retained records still read")
        .records;
    assert_eq!(&read[0].payload[..], payload(first).as_bytes());
    provider.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn a_shard_of_a_tenant_without_a_key_stays_plaintext() {
    let dir = tempdir().expect("dir");
    let key = Arc::new(felix_keys::HybridPrivateKey::generate().expect("key"));
    let provider = DiskLogProvider::new(dir.path(), keyring_config(&key)).expect("provider");
    let plain = ShardKey {
        tenant: "other".into(),
        ..shard("orders")
    };
    let log = provider.open_shard(&plain).expect("open");
    assert!(log.config().keys.is_none());
    log.append(&[record("open-payload")]).await.expect("append");
    provider.shutdown().await.expect("shutdown");
    assert!(in_the_clear(dir.path(), b"open-payload"));
}

#[tokio::test]
async fn a_reencrypted_shard_names_one_new_key_and_reads_back() {
    let dir = tempdir().expect("dir");
    let key = Arc::new(felix_keys::HybridPrivateKey::generate().expect("key"));
    let tenants = Arc::new(OneTenant(Arc::clone(&key)));
    let rotating = |tenants: &Arc<OneTenant>| LogConfig {
        segment_size_bytes: 4096,
        keyrings: Some(crate::encryption::Keyrings::new(
            crate::encryption::KeyringSource::new("cluster", Arc::clone(tenants) as _)
                .with_rotation(crate::encryption::RotationPolicy {
                    max_age: std::time::Duration::from_secs(1 << 40),
                    max_bytes: 1,
                }),
        )),
        ..config()
    };
    let payloads: Vec<String> = (0..40)
        .map(|n| format!("reencrypted-{n:03}-{}", "z".repeat(300)))
        .collect();
    let provider = DiskLogProvider::new(dir.path(), rotating(&tenants)).expect("provider");
    let log = provider.open_shard(&shard("orders")).expect("open");
    let keys = log.config().keys.clone().expect("a keyring");
    for payload in &payloads {
        log.append(&[record(payload)]).await.expect("append");
        // Rotations run in the background; settled, the next segment takes
        // the new key, and none is still being added when `before` is read.
        keys.settle();
    }
    let shard_dir = log.dir().to_path_buf();
    let before: Vec<_> = log
        .config()
        .keys
        .as_ref()
        .expect("a keyring")
        .current()
        .key_ids()
        .collect();
    assert!(before.len() > 2, "rotations gave segments their own keys");
    drop(log);
    provider.shutdown().await.expect("shutdown");
    // A run a crash stopped mid-file leaves this beside the file.
    std::fs::write(shard_dir.join("head.reencrypting"), b"torn").expect("leftover");
    // A store a crash stopped before its rename leaves a temporary sealed
    // for the final name, which opens under no other.
    let head = std::fs::read(shard_dir.join("head")).expect("a sealed head file");
    assert!(crate::encryption::FileSeal::is_sealed(&head));
    std::fs::write(shard_dir.join("head.tmp"), &head).expect("leftover");

    let keys = crate::encryption::KeyringSource::new("cluster", Arc::clone(&tenants) as _)
        .open(&shard_dir, "t")
        .expect("open the keyring")
        .expect("a sealed shard");
    let done = crate::encryption::reencrypt_shard(&shard_dir, &keys).expect("reencrypt");
    assert!(done.rewritten >= before.len(), "{done:?}");
    assert_eq!(done.dropped, before.len(), "every older key went: {done:?}");
    assert!(done.kept.is_empty(), "{done:?}");
    assert_eq!(keys.current().key_ids().collect::<Vec<_>>(), vec![done.key]);
    assert_eq!(
        crate::encryption::named_keys(&shard_dir).expect("scan"),
        crate::encryption::Named::Exactly([done.key].into()),
    );
    assert!(!shard_dir.join("head.reencrypting").exists());
    assert!(!shard_dir.join("head.tmp").exists());
    assert_eq!(done.removed, 2, "{done:?}");
    assert!(
        done.remaining.is_empty() && done.nested.is_empty(),
        "{done:?}"
    );
    assert!(!in_the_clear(dir.path(), b"reencrypted-"));
    drop(keys);

    let reopened = DiskLogProvider::new(dir.path(), rotating(&tenants)).expect("provider");
    let log = reopened.open_shard(&shard("orders")).expect("reopen");
    let mut read = Vec::new();
    while read.len() < payloads.len() {
        let batch = log
            .read_range(ReadRange {
                start: u64::try_from(read.len()).expect("small"),
                max_bytes: 1 << 20,
            })
            .await
            .expect("read")
            .records;
        assert!(!batch.is_empty(), "read stalled at {}", read.len());
        read.extend(batch);
    }
    for (record, payload) in read.iter().zip(&payloads) {
        assert_eq!(&record.payload[..], payload.as_bytes());
    }
    reopened.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn a_reencryption_refuses_offloaded_shards_and_stops_at_a_damaged_segment() {
    let dir = tempdir().expect("dir");
    let key = Arc::new(felix_keys::HybridPrivateKey::generate().expect("key"));
    let tenants = Arc::new(OneTenant(Arc::clone(&key)));
    let config = LogConfig {
        segment_size_bytes: 4096,
        keyrings: Some(crate::encryption::Keyrings::new(
            crate::encryption::KeyringSource::new("cluster", Arc::clone(&tenants) as _),
        )),
        ..config()
    };
    let provider = DiskLogProvider::new(dir.path(), config).expect("provider");
    let log = provider.open_shard(&shard("orders")).expect("open");
    for n in 0..20 {
        log.append(&[record(&format!("damaged-{n:03}-{}", "q".repeat(300)))])
            .await
            .expect("append");
    }
    let shard_dir = log.dir().to_path_buf();
    drop(log);
    provider.shutdown().await.expect("shutdown");
    let keys = || {
        crate::encryption::KeyringSource::new("cluster", Arc::clone(&tenants) as _)
            .open(&shard_dir, "t")
            .expect("open the keyring")
            .expect("a sealed shard")
    };

    let manifest = shard_dir.join(crate::disk_log::offload::manifest::FILE_NAME);
    std::fs::write(&manifest, b"{}").expect("manifest");
    let leftover = shard_dir.join("head.reencrypting");
    std::fs::write(&leftover, b"torn").expect("leftover");
    let snapshot = |dir: &std::path::Path| {
        let mut files: Vec<_> = std::fs::read_dir(dir)
            .expect("dir")
            .map(|entry| {
                let path = entry.expect("entry").path();
                let bytes = std::fs::read(&path).unwrap_or_default();
                (path, bytes)
            })
            .collect();
        files.sort();
        files
    };
    let untouched = snapshot(&shard_dir);
    let held = keys();
    let before = held.current().key_ids().count();
    let err = crate::encryption::reencrypt_shard(&shard_dir, &held).expect_err("offloaded");
    assert!(err.to_string().contains("offloaded"), "{err}");
    assert_eq!(held.current().key_ids().count(), before, "no key was added");
    assert_eq!(
        snapshot(&shard_dir),
        untouched,
        "the refusal changed nothing"
    );
    std::fs::remove_file(&manifest).expect("remove");
    std::fs::remove_file(&leftover).expect("remove");
    drop(held);

    // A sealed body flipped on disk does not open, so the run stops and the
    // damaged segment stays as it was.
    let segment = std::fs::read_dir(&shard_dir)
        .expect("dir")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
        .min()
        .expect("a segment");
    let original = std::fs::read(&segment).expect("read");
    let mut bytes = original.clone();
    let last = bytes.len() - 20;
    bytes[last] ^= 0xff;
    std::fs::write(&segment, &bytes).expect("damage");
    let err = crate::encryption::reencrypt_shard(&shard_dir, &keys()).expect_err("damaged");
    assert!(
        err.to_string().contains(&segment.display().to_string()),
        "{err}"
    );
    assert_eq!(
        std::fs::read(&segment).expect("read"),
        bytes,
        "left as it was"
    );

    // A body that does not open under a checksum that still holds: the
    // checksum is taken again over the flipped ciphertext.
    let mut bytes = original;
    let header = crate::segment::format::SegmentHeader::decode(&bytes).expect("header");
    let at = header.encoded_len() as usize;
    let record = crate::segment::format::RecordHeader::decode(&bytes[at..]).expect("record");
    let len = record.encoded_len() as usize;
    let header_len = crate::segment::format::RECORD_HEADER_LEN as usize;
    // The last body byte, just before the tag.
    bytes[at + len - crate::encryption::TAG_LEN - 1] ^= 0xff;
    let sum = {
        let rec = &bytes[at..at + len];
        crate::segment::format::crc32(&[&rec[..header_len - 4], &rec[header_len..]])
    };
    bytes[at + header_len - 4..at + header_len].copy_from_slice(&sum.to_be_bytes());
    std::fs::write(&segment, &bytes).expect("damage");
    let err = crate::encryption::reencrypt_shard(&shard_dir, &keys()).expect_err("damaged");
    assert!(
        err.to_string().contains(&segment.display().to_string()),
        "{err}"
    );
    assert_eq!(
        std::fs::read(&segment).expect("read"),
        bytes,
        "left as it was"
    );
}

/// Segment files under `dir` written in the clear (format 9).
fn plaintext_segment_files(dir: &std::path::Path) -> u64 {
    std::fs::read_dir(dir)
        .expect("dir")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
        .filter(|path| {
            let bytes = std::fs::read(path).expect("read");
            u16::from_be_bytes([bytes[4], bytes[5]]) != 10
        })
        .count() as u64
}

#[tokio::test]
async fn the_plaintext_gauge_counts_a_sealing_shards_old_segments_until_they_go() {
    let dir = tempdir().expect("dir");
    let plain = LogConfig {
        segment_size_bytes: 4096,
        ..config()
    };
    let provider = DiskLogProvider::new(dir.path(), plain).expect("provider");
    let log = provider.open_shard(&shard("orders")).expect("open");
    for n in 0..20 {
        log.append(&[record(&format!("before-{n:03}-{}", "b".repeat(300)))])
            .await
            .expect("append");
    }
    let shard_dir = log.dir().to_path_buf();
    drop(log);
    provider.shutdown().await.expect("shutdown");
    let before = plaintext_segment_files(&shard_dir);
    assert!(before > 1, "several segments in the clear");

    let key = Arc::new(felix_keys::HybridPrivateKey::generate().expect("key"));
    let sealing = LogConfig {
        segment_size_bytes: 4096,
        retention_bytes: Some(8192),
        keyrings: Some(crate::encryption::Keyrings::new(
            crate::encryption::KeyringSource::new("cluster", Arc::new(OneTenant(key)) as _),
        )),
        ..config()
    };
    let provider = DiskLogProvider::new(dir.path(), sealing).expect("provider");
    let log = provider.open_shard(&shard("orders")).expect("reopen");
    crate::encryption::plaintext::settle();
    assert_eq!(
        crate::encryption::plaintext::count_of(&shard_dir),
        Some(plaintext_segment_files(&shard_dir)),
        "counted as the shard opened"
    );

    for n in 0..20 {
        log.append(&[record(&format!("after-{n:03}-{}", "a".repeat(300)))])
            .await
            .expect("append");
    }
    let outcome = log.enforce_retention_now().await.expect("retention");
    assert!(outcome.segments_deleted > 0, "retention removed segments");
    crate::encryption::plaintext::settle();
    let left = plaintext_segment_files(&shard_dir);
    assert!(
        left < before,
        "retention removed old segments: {left} of {before}"
    );
    assert_eq!(
        crate::encryption::plaintext::count_of(&shard_dir),
        Some(left)
    );

    drop(log);
    provider.shutdown().await.expect("shutdown");
    drop(provider);
    assert_eq!(
        crate::encryption::plaintext::count_of(&shard_dir),
        None,
        "a closed shard leaves the count"
    );
}
