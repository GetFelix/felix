//! Offloading sealed segments to an object store. The property every test
//! comes back to: each record is either in the local log or in a copy the
//! manifest records and that verifies, never neither.

use std::path::{Path, PathBuf};

use super::*;
use crate::disk_log::offload::manifest::{self, Manifest};
use crate::disk_log::offload::test_hooks::Stop;
use crate::log::{OffloadTarget, SegmentId};
use crate::segment::{ReadBudget, SegmentReader};

const LABEL: &str = "t/ns/s/0";
const RECORDS: usize = 24;
const NODE: &str = "node-a";

/// A log under `root/log` copying to `root/store`.
fn offload_config(root: &Path, retention_bytes: Option<u64>) -> LogConfig {
    LogConfig {
        retention_bytes,
        // The tests drive passes themselves through `enforce_retention_now`.
        retention_check_interval: Duration::from_secs(3600),
        offload: Some(OffloadTarget::LocalDir {
            dir: root.join("store"),
            node: NODE.to_string(),
        }),
        ..config(FsyncMode::None)
    }
}

/// Small enough that retention wants every sealed segment gone.
fn tight_retention() -> Option<u64> {
    Some(crate::segment::SEGMENT_HEADER_LEN + 120)
}

fn payloads() -> Vec<String> {
    (0..RECORDS).map(|i| format!("record-{i:02}")).collect()
}

async fn filled_log(root: &Path, config: &LogConfig) -> DiskLog {
    let log = DiskLog::open(root.join("log"), LABEL, config.clone()).expect("open");
    for payload in payloads() {
        log.append(&records(&[&payload])).await.expect("append");
    }
    log.sync().await.expect("sync");
    log
}

fn offloader(log: &DiskLog) -> &crate::disk_log::offload::Offloader {
    log.inner.offloader.as_ref().expect("offload is on")
}

/// The records a recorded copy holds, after checking it against its entry.
fn read_copy(store: &Path, entry: &manifest::ManifestEntry) -> Vec<String> {
    let path = store.join(&entry.key);
    let bytes = std::fs::read(&path)
        .unwrap_or_else(|err| panic!("recorded copy {} is missing: {err}", entry.key));
    assert_eq!(
        bytes.len() as u64,
        entry.size_bytes,
        "size of {}",
        entry.key
    );
    assert_eq!(
        crate::segment::format::crc32(&[&bytes]),
        entry.checksum,
        "checksum of {}",
        entry.key
    );
    let reader =
        SegmentReader::open(&path, entry.segment_id, entry.base_offset).expect("open copy");
    let mut out = Vec::new();
    reader
        .read_from_position(
            crate::segment::SEGMENT_HEADER_LEN,
            entry.base_offset,
            entry.size_bytes,
            &mut ReadBudget::new(usize::MAX, usize::MAX),
            LABEL,
            &mut out,
        )
        .expect("read copy");
    out.into_iter()
        .map(|record| String::from_utf8(record.payload.to_vec()).expect("utf8"))
        .collect()
}

/// Open the log under `root` and check that every record written is in it
/// or in a recorded copy. Returns the log, open.
async fn assert_nothing_lost(root: &Path, config: &LogConfig, context: &str) -> DiskLog {
    let log = DiskLog::open(root.join("log"), LABEL, config.clone())
        .unwrap_or_else(|err| panic!("{context}: recovery failed: {err}"));
    let base = log.base_offset();
    let expected = payloads();
    assert_eq!(
        read_all(&log, base).await,
        expected[base as usize..],
        "{context}: local records"
    );
    let manifest = manifest::load(&root.join("log")).expect("manifest");
    assert!(
        manifest.covers(0, base),
        "{context}: offsets below the local base {base} have no recorded copy: {manifest:?}"
    );
    for entry in manifest.entries() {
        let held = read_copy(&root.join("store"), entry);
        assert_eq!(
            held,
            expected[entry.base_offset as usize..=entry.last_offset as usize],
            "{context}: records in {}",
            entry.key
        );
    }
    log
}

/// Copy a stopped log's whole tree, as a process crash would leave it.
fn crash_image(root: &Path) -> TempDir {
    let image = tempdir().expect("image");
    copy_tree(root, image.path());
    image
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("mkdir");
    for entry in std::fs::read_dir(from).expect("read dir") {
        let entry = entry.expect("entry");
        let target: PathBuf = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copy");
        }
    }
}

#[tokio::test]
async fn offload_is_off_by_default() {
    assert_eq!(LogConfig::default().offload, None);
    let dir = tempdir().expect("dir");
    let log = filled_log(dir.path(), &config(FsyncMode::None)).await;
    log.enforce_retention_now().await.expect("pass");
    assert!(log.inner.offloader.is_none());
    assert!(!dir.path().join("log").join(manifest::FILE_NAME).exists());
    log.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn a_pass_copies_every_sealed_segment_and_keeps_them_without_a_bound() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), None);
    let log = filled_log(dir.path(), &config).await;
    let sealed = log.inner.segments.read().descriptors().len() - 1;
    assert!(sealed >= 4, "too few segments to say much: {sealed}");

    log.enforce_retention_now().await.expect("pass");

    let recorded = log.inner.manifest.lock().clone();
    assert_eq!(recorded.entries().len(), sealed);
    assert_eq!(log.base_offset(), 0, "no bound, so nothing local goes");
    // A second pass finds nothing new to copy.
    log.enforce_retention_now().await.expect("pass");
    assert_eq!(*log.inner.manifest.lock(), recorded);
    log.shutdown().await.expect("shutdown");
    drop(log);
    assert_nothing_lost(dir.path(), &config, "after a pass")
        .await
        .shutdown()
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn retention_with_offload_deletes_only_recorded_segments() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), tight_retention());
    let log = filled_log(dir.path(), &config).await;

    let outcome = log.enforce_retention_now().await.expect("pass");
    assert!(outcome.segments_deleted >= 4, "{outcome:?}");
    let base = log.base_offset();
    assert!(base > 0);
    assert!(log.inner.manifest.lock().covers(0, base));
    // Below the local head a read is still `Trimmed`: cold reads are not
    // wired up.
    let err = log
        .read_range(ReadRange {
            start: 0,
            max_bytes: usize::MAX,
        })
        .await
        .expect_err("trimmed");
    assert!(matches!(err, StorageError::Trimmed { .. }), "{err}");
    log.shutdown().await.expect("shutdown");
    drop(log);
    assert_nothing_lost(dir.path(), &config, "after retention")
        .await
        .shutdown()
        .await
        .expect("shutdown");
}

/// Two brokers holding replicas of one shard: the same shard directory name,
/// the same segment ids and offsets, different records, one archive.
#[tokio::test]
async fn brokers_sharing_an_archive_do_not_overwrite_each_others_copies() {
    let dir = tempdir().expect("dir");
    let archive = dir.path().join("archive");
    let mut logs = Vec::new();
    for node in ["broker-a", "broker-b"] {
        let config = LogConfig {
            offload: Some(OffloadTarget::LocalDir {
                dir: archive.clone(),
                node: node.to_string(),
            }),
            ..offload_config(dir.path(), tight_retention())
        };
        let log = DiskLog::open(dir.path().join(node).join("log"), LABEL, config).expect("open");
        // Same lengths on both nodes, so the segments line up exactly.
        for i in 0..RECORDS {
            log.append(&records(&[&format!("{node}-{i:02}")]))
                .await
                .expect("append");
        }
        log.sync().await.expect("sync");
        logs.push((node, log));
    }

    // A copies and deletes. B's first copy fails verification, so B keeps its
    // segments; with a shared key it would also have damaged A's copy.
    let (_, a) = &logs[0];
    a.enforce_retention_now().await.expect("a's pass");
    assert!(a.base_offset() > 0);
    let (_, b) = &logs[1];
    offloader(b).faults.corrupt_next_upload();
    b.enforce_retention_now()
        .await
        .expect_err("b's copy fails verification");
    assert_eq!(b.base_offset(), 0, "b deleted a segment it has no copy of");
    b.enforce_retention_now().await.expect("b's pass");
    assert!(b.base_offset() > 0);

    for (node, log) in &logs {
        let base = log.base_offset();
        let manifest = log.inner.manifest.lock().clone();
        assert!(manifest.covers(0, base), "{node}: {manifest:?}");
        for entry in manifest.entries() {
            assert!(entry.key.starts_with(&format!("{node}/")), "{}", entry.key);
            let expected: Vec<String> = (entry.base_offset..=entry.last_offset)
                .map(|i| format!("{node}-{i:02}"))
                .collect();
            assert_eq!(
                read_copy(&archive, entry),
                expected,
                "{node}: {}",
                entry.key
            );
        }
    }
    for (_, log) in logs {
        log.shutdown().await.expect("shutdown");
    }
}

#[test]
fn an_offload_node_id_must_be_one_path_segment() {
    for node in ["", ".", "..", ".hidden", "a/b", "a b", "a\\b"] {
        let config = LogConfig {
            offload: Some(OffloadTarget::LocalDir {
                dir: PathBuf::from("store"),
                node: node.to_string(),
            }),
            ..LogConfig::default()
        };
        assert!(config.validate().is_err(), "{node:?} accepted");
    }
    for node in ["broker-a", "broker.example.com", "0f3a_b"] {
        let config = LogConfig {
            offload: Some(OffloadTarget::LocalDir {
                dir: PathBuf::from("store"),
                node: node.to_string(),
            }),
            ..LogConfig::default()
        };
        config.validate().expect(node);
    }
}

#[tokio::test]
async fn a_copy_that_fails_verification_is_not_recorded_and_its_segment_stays() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), tight_retention());
    let log = filled_log(dir.path(), &config).await;
    offloader(&log).faults.corrupt_next_upload();

    log.enforce_retention_now()
        .await
        .expect_err("the damaged copy fails verification");
    assert_eq!(
        log.base_offset(),
        0,
        "retention deleted a segment with no verified copy"
    );
    assert!(log.inner.manifest.lock().entries().is_empty());

    // The next pass copies it again, and only then does it go.
    log.enforce_retention_now().await.expect("pass");
    assert!(log.base_offset() > 0);
    log.shutdown().await.expect("shutdown");
    drop(log);
    assert_nothing_lost(dir.path(), &config, "after a retried copy")
        .await
        .shutdown()
        .await
        .expect("shutdown");
}

/// Stop a pass at `stop`, as a crash there would, and check what a restart
/// finds; then that a pass on the restarted log finishes the job.
async fn crash_at(stop: Stop) {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), tight_retention());
    let log = filled_log(dir.path(), &config).await;
    offloader(&log).faults.stop_at(stop);
    log.enforce_retention_now()
        .await
        .expect_err("the armed stop fires");
    let image = crash_image(dir.path());
    // A stop once the segment is off the list stops the log, as a failed
    // unlink does, so its shutdown reports it.
    let shut = log.shutdown().await;
    assert_eq!(
        shut.is_err(),
        matches!(stop, Stop::Unlinked),
        "{stop:?}: {shut:?}"
    );

    let config = offload_config(image.path(), tight_retention());
    let recovered = assert_nothing_lost(image.path(), &config, &format!("{stop:?}")).await;
    let manifest = recovered.inner.manifest.lock().clone();
    match stop {
        Stop::Uploaded => {
            assert!(manifest.entries().is_empty(), "{manifest:?}");
            assert_eq!(recovered.base_offset(), 0);
        }
        Stop::Recorded => {
            assert_eq!(manifest.entries().len(), 1, "{manifest:?}");
            assert_eq!(recovered.base_offset(), 0);
        }
        Stop::Unlinked => {
            assert!(recovered.base_offset() > 0);
        }
        _ => unreachable!("{stop:?} is a step of deleting copies; see `expiry`"),
    }

    recovered.enforce_retention_now().await.expect("pass");
    assert!(recovered.base_offset() > 0);
    recovered.shutdown().await.expect("shutdown");
    drop(recovered);
    assert_nothing_lost(image.path(), &config, &format!("{stop:?}, then a pass"))
        .await
        .shutdown()
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn a_crash_after_the_upload_and_before_the_manifest_keeps_the_segment() {
    crash_at(Stop::Uploaded).await;
}

#[tokio::test]
async fn a_crash_after_the_manifest_and_before_the_unlink_keeps_both() {
    crash_at(Stop::Recorded).await;
}

#[tokio::test]
async fn a_crash_after_the_unlink_leaves_a_recorded_copy() {
    crash_at(Stop::Unlinked).await;
}

/// Offload every sealed segment, then delete the second's files by hand,
/// leaving the first: an unlink that landed out of order.
async fn log_with_a_hole(root: &Path, config: &LogConfig) -> (SegmentId, Offset) {
    let log = filled_log(root, config).await;
    log.enforce_retention_now().await.expect("pass");
    let descriptors = log.inner.segments.read().descriptors();
    log.shutdown().await.expect("shutdown");
    drop(log);
    let hole = &descriptors[1];
    remove_segment_files_for_test(&root.join("log"), hole.id);
    (descriptors[0].id, hole.last_offset + 1)
}

fn remove_segment_files_for_test(dir: &Path, id: SegmentId) {
    super::segments::remove_segment_files(dir, id).expect("remove");
}

#[tokio::test]
async fn recovery_accepts_a_head_gap_the_manifest_covers() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), None);
    let (first, resumes_at) = log_with_a_hole(dir.path(), &config).await;

    let recovered = assert_nothing_lost(dir.path(), &config, "a covered gap").await;
    assert_eq!(recovered.base_offset(), resumes_at);
    assert!(
        !dir.path()
            .join("log")
            .join(crate::segment::segment_file_name(first))
            .exists(),
        "the segment below the gap is dropped; its copy is the record"
    );
    recovered.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn recovery_still_refuses_a_gap_the_manifest_does_not_cover() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), None);
    log_with_a_hole(dir.path(), &config).await;
    let log_dir = dir.path().join("log");
    let mut manifest = manifest::load(&log_dir).expect("manifest");
    // Forget the copy of the missing segment and of everything after it.
    let second = manifest.entries()[1].base_offset;
    manifest.forget_from(second);
    manifest::store(&log_dir, &manifest).expect("store");

    let err = DiskLog::open(&log_dir, LABEL, config).expect_err("an uncovered gap");
    assert!(
        matches!(err, StorageError::Corruption(_)),
        "expected the gap error, got {err}"
    );
}

#[tokio::test]
async fn truncation_forgets_the_copies_it_cuts_into() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), None);
    let log = filled_log(dir.path(), &config).await;
    log.enforce_retention_now().await.expect("pass");
    let cut = log.inner.manifest.lock().entries()[2].base_offset + 1;

    log.truncate(cut).await.expect("truncate");

    let in_memory = log.inner.manifest.lock().clone();
    assert!(in_memory.entries().iter().all(|e| e.last_offset < cut));
    assert_eq!(in_memory.entries().len(), 2);
    assert_eq!(
        manifest::load_as(
            &dir.path().join("log"),
            manifest::UploadedUnder::NoTenantKey
        )
        .expect("load"),
        in_memory
    );
    log.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn a_reset_forgets_every_copy() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), None);
    let log = filled_log(dir.path(), &config).await;
    log.enforce_retention_now().await.expect("pass");
    assert!(!log.inner.manifest.lock().entries().is_empty());

    log.reset_to(100).await.expect("reset");

    assert!(log.inner.manifest.lock().entries().is_empty());
    assert!(
        manifest::load(&dir.path().join("log"))
            .expect("load")
            .entries()
            .is_empty()
    );
    log.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn a_manifest_that_does_not_decode_fails_the_open() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), None);
    let log = filled_log(dir.path(), &config).await;
    log.enforce_retention_now().await.expect("pass");
    log.shutdown().await.expect("shutdown");
    drop(log);
    let path = dir.path().join("log").join(manifest::FILE_NAME);
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[0] ^= 0xff;
    std::fs::write(&path, bytes).expect("damage");

    DiskLog::open(dir.path().join("log"), LABEL, config).expect_err("damaged manifest");
}

/// An archive under `blocker`, which starts as a file, so the archive
/// directory cannot be created until the test removes it.
fn blocked_archive_config(root: &Path) -> (PathBuf, LogConfig) {
    let blocker = root.join("blocker");
    std::fs::write(&blocker, b"not a directory").expect("blocker");
    let config = LogConfig {
        offload: Some(OffloadTarget::LocalDir {
            dir: blocker.join("store"),
            node: NODE.to_string(),
        }),
        ..offload_config(root, tight_retention())
    };
    (blocker, config)
}

#[tokio::test]
async fn an_unreachable_archive_does_not_fail_the_open_or_publishes() {
    let dir = tempdir().expect("dir");
    let (_blocker, config) = blocked_archive_config(dir.path());
    let log = filled_log(dir.path(), &config).await;
    assert_eq!(read_all(&log, 0).await, payloads());
    log.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn retention_keeps_and_reports_segments_while_the_archive_is_down_then_resumes() {
    let dir = tempdir().expect("dir");
    let (blocker, config) = blocked_archive_config(dir.path());
    let log = filled_log(dir.path(), &config).await;

    for pass in 1..=2 {
        log.enforce_retention_now()
            .await
            .expect_err("the archive cannot be opened");
        assert_eq!(log.base_offset(), 0, "deleted a segment with no copy");
        let health = offloader(&log).health.lock();
        assert_eq!(health.consecutive_failures, pass);
        assert!(health.held_bytes > 0, "held bytes not reported");
    }
    // Publishes keep working through the outage.
    log.append(&records(&["during-outage"]))
        .await
        .expect("append");

    std::fs::remove_file(&blocker).expect("the archive comes back");
    log.enforce_retention_now().await.expect("pass");
    assert!(log.base_offset() > 0, "deletion did not resume");
    assert!(log.inner.manifest.lock().covers(0, log.base_offset()));
    {
        let health = offloader(&log).health.lock();
        assert_eq!(health.consecutive_failures, 0);
        assert_eq!(health.held_bytes, 0);
    }
    log.shutdown().await.expect("shutdown");
}

#[cfg(unix)]
#[tokio::test]
async fn a_read_only_archive_does_not_fail_the_open_and_nothing_is_deleted() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempdir().expect("dir");
    let archive = dir.path().join("store");
    std::fs::create_dir(&archive).expect("archive");
    std::fs::set_permissions(&archive, std::fs::Permissions::from_mode(0o555)).expect("chmod");
    if std::fs::write(archive.join("probe"), b"").is_ok() {
        // Root ignores the mode bits; there is nothing to test.
        return;
    }
    let config = offload_config(dir.path(), tight_retention());
    let log = filled_log(dir.path(), &config).await;
    log.enforce_retention_now()
        .await
        .expect_err("nothing can be written to the archive");
    assert_eq!(log.base_offset(), 0);
    assert_eq!(offloader(&log).health.lock().consecutive_failures, 1);

    std::fs::set_permissions(&archive, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    log.enforce_retention_now().await.expect("pass");
    assert!(log.base_offset() > 0);
    log.shutdown().await.expect("shutdown");
}

#[test]
fn offload_needs_a_check_interval() {
    let config = LogConfig {
        retention_check_interval: Duration::ZERO,
        offload: Some(OffloadTarget::LocalDir {
            dir: PathBuf::from("store"),
            node: NODE.to_string(),
        }),
        ..LogConfig::default()
    };
    assert!(config.validate().is_err());
    assert!(Manifest::default().entries().is_empty());
}

/// The same three stops under a power loss rather than a process crash:
/// unsynced pages and directory changes may be lost, in the log and in the
/// store alike. Every image must still hold each record somewhere.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_power_loss_at_any_offload_step_loses_nothing() {
    use crate::io::power_loss::{PowerLoss, Writeback};

    let dir = tempdir().expect("dir");
    let root = dir.path().join("tree");
    std::fs::create_dir_all(root.join("log")).expect("log dir");
    std::fs::create_dir_all(root.join("store")).expect("store dir");
    let observer = PowerLoss::install(&root).expect("install the power-loss observer");
    let config = offload_config(&root, tight_retention());
    let log = filled_log(&root, &config).await;

    for stop in [Stop::Uploaded, Stop::Recorded, Stop::Unlinked] {
        offloader(&log).faults.stop_at(stop);
        log.enforce_retention_now()
            .await
            .expect_err("the armed stop fires");
        for seed in 0x0ff1_0000..0x0ff1_0010u64 {
            for writeback in [Writeback::AnySubset, Writeback::InOrder] {
                let image = tempdir().expect("image dir");
                observer
                    .crash(seed, writeback, image.path())
                    .expect("build the crash image");
                let image_config = offload_config(image.path(), tight_retention());
                assert_nothing_lost(
                    image.path(),
                    &image_config,
                    &format!("{stop:?}, seed {seed:#x} ({writeback:?})"),
                )
                .await
                .shutdown()
                .await
                .expect("shutdown");
            }
        }
    }
    // The last stop was after the unlink began, which stops the log as a
    // failed unlink does, so its shutdown reports it.
    let shut = log.shutdown().await;
    assert!(
        matches!(&shut, Err(StorageError::Poisoned { reason, .. }) if reason.contains("segment removal")),
        "{shut:?}"
    );
}

/// A failed sync of an upload stops offloading to that archive: a retry
/// would sync directories it does not change again, and could then record a
/// copy that never reached the disk and let retention delete the segment.
#[tokio::test]
async fn a_failed_upload_sync_stops_offloading_to_the_archive() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), tight_retention());
    let log = filled_log(dir.path(), &config).await;
    offloader(&log).faults.fail_next_sync();

    for pass in 0..2 {
        let err = log.enforce_retention_now().await.expect_err("pass");
        assert!(err.is_sync_failure(), "pass {pass}: {err}");
        assert!(log.inner.manifest.lock().entries().is_empty());
        assert_eq!(log.base_offset(), 0, "pass {pass} deleted a segment");
    }
    log.shutdown().await.expect("shutdown");
}

/// A failed sync while creating the archive directory stops it too: the next
/// pass would find the directory there and sync its parent again.
#[tokio::test]
async fn a_failed_archive_creation_sync_stops_offloading() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), tight_retention());
    let log = filled_log(dir.path(), &config).await;
    offloader(&log).faults.fail_next_store_sync();

    for pass in 0..2 {
        let err = log.enforce_retention_now().await.expect_err("pass");
        assert!(err.is_sync_failure(), "pass {pass}: {err}");
        assert!(log.inner.manifest.lock().entries().is_empty());
        assert_eq!(log.base_offset(), 0, "pass {pass} deleted a segment");
    }
    log.shutdown().await.expect("shutdown");
}

/// A failed directory sync after removing a retired shard's copy stops the
/// archive too: the retry finds the file gone and would sync nothing.
#[tokio::test]
async fn a_failed_removal_sync_is_not_retried() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), None);
    let log = filled_log(dir.path(), &config).await;
    log.enforce_retention_now().await.expect("pass");
    assert!(!log.inner.manifest.lock().entries().is_empty());
    log.shutdown().await.expect("shutdown");

    let target = config.offload.clone().expect("offload");
    let shard_dir = dir.path().join("log");
    crate::disk_log::offload::test_hooks::fail_next_removal_sync();
    let first = crate::disk_log::offload::remove_copies(&target, &shard_dir);
    assert!(first.expect_err("removal").is_sync_failure());
    let again = crate::disk_log::offload::remove_copies(&target, &shard_dir);
    assert!(again.expect_err("retry").is_sync_failure());
}

mod expiry;

mod key_versions {
    use std::sync::Arc;

    use felix_keys::HybridPrivateKey;

    use super::*;
    use crate::disk_log::offload::manifest::UploadedUnder;
    use crate::encryption::{KeyringSource, TenantKeys};

    pub(super) struct OneKey(pub(super) Arc<HybridPrivateKey>);

    impl TenantKeys for OneKey {
        fn current(&self, _tenant: &str) -> Option<Arc<HybridPrivateKey>> {
            Some(Arc::clone(&self.0))
        }

        fn by_id(&self, _tenant: &str, id: felix_keys::KeyId) -> Option<Arc<HybridPrivateKey>> {
            (self.0.public_key().id() == id).then(|| Arc::clone(&self.0))
        }
    }

    /// An encrypting log with offload on, and the key its keyring starts under.
    pub(super) async fn sealed_log(root: &Path) -> (DiskLog, Arc<HybridPrivateKey>, LogConfig) {
        let key = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
        let source = KeyringSource::new("cluster-a", Arc::new(OneKey(Arc::clone(&key))) as _);
        std::fs::create_dir_all(root.join("log")).expect("dir");
        let keys = source
            .open(&root.join("log"), "acme")
            .expect("open keyring")
            .expect("sealed");
        let config = LogConfig {
            keys: Some(keys),
            ..offload_config(root, None)
        };
        let log = filled_log(root, &config).await;
        (log, key, config)
    }

    #[tokio::test]
    async fn an_upload_records_the_tenant_key_the_keyring_is_wrapped_to() {
        let dir = tempdir().expect("dir");
        let (log, key, _config) = sealed_log(dir.path()).await;
        log.enforce_retention_now().await.expect("pass");

        let recorded = log.inner.manifest.lock().clone();
        assert!(!recorded.entries().is_empty());
        let id = key.public_key().id();
        assert!(
            recorded
                .entries()
                .iter()
                .all(|e| e.uploaded_under == UploadedUnder::Tenant(id))
        );
        let keys = log.offloaded_tenant_keys();
        assert_eq!(keys.versions.into_iter().collect::<Vec<_>>(), vec![id]);
        assert!(!keys.unsure);
        log.shutdown().await.expect("shutdown");
    }

    /// A census taken between an upload and its manifest entry counts the
    /// version the entry will name.
    #[tokio::test]
    async fn a_census_during_an_upload_counts_its_version() {
        fn census_counts_the_upload(dir: &Path) {
            let version = crate::encryption::Keyring::load(dir)
                .expect("keyring")
                .expect("keyed")
                .tenant_key();
            let source = KeyringSource::new(
                "cluster-a",
                Arc::new(OneKey(Arc::new(
                    HybridPrivateKey::generate().expect("tenant key"),
                ))) as _,
            );
            let census = crate::encryption::Census::take(&[dir.to_path_buf()], &source);
            assert!(census.complete(), "{:?}", census.incomplete);
            assert_eq!(census.offloaded.get(&version), Some(&1));
        }
        let dir = tempdir().expect("dir");
        let (log, _key, _config) = sealed_log(dir.path()).await;
        offloader(&log).faults.on_uploaded(census_counts_the_upload);
        log.enforce_retention_now().await.expect("pass");
        assert!(!log.inner.manifest.lock().entries().is_empty());
        log.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn a_rewrap_leaves_recorded_entries_and_later_uploads_name_the_new_key() {
        let dir = tempdir().expect("dir");
        let (log, key, _config) = sealed_log(dir.path()).await;
        log.enforce_retention_now().await.expect("pass");
        let before = log.inner.manifest.lock().clone();

        let next = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
        let keys = log.config().keys.as_ref().expect("keys");
        assert!(keys.rewrap(Arc::clone(&next)).expect("rewrap"));
        assert_eq!(
            *log.inner.manifest.lock(),
            before,
            "a rewrap rewrites nothing"
        );

        for payload in payloads() {
            log.append(&records(&[&payload])).await.expect("append");
        }
        log.sync().await.expect("sync");
        log.enforce_retention_now().await.expect("pass");

        let after = log.inner.manifest.lock().clone();
        assert!(after.entries().len() > before.entries().len());
        assert_eq!(
            &after.entries()[..before.entries().len()],
            before.entries(),
            "the old entries keep the key they were uploaded under"
        );
        let named = log.offloaded_tenant_keys();
        let expected: std::collections::HashSet<_> =
            [key.public_key().id(), next.public_key().id()].into();
        assert_eq!(named.versions, expected);
        log.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn removing_the_last_entry_clears_the_version() {
        let dir = tempdir().expect("dir");
        let (log, _key, _config) = sealed_log(dir.path()).await;
        log.enforce_retention_now().await.expect("pass");
        assert!(!log.offloaded_tenant_keys().versions.is_empty());

        log.reset_to(100).await.expect("reset");

        assert_eq!(log.offloaded_tenant_keys(), Default::default());
        log.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn a_version_1_manifest_opens_and_reads_as_unsure() {
        let dir = tempdir().expect("dir");
        let (log, _key, config) = sealed_log(dir.path()).await;
        log.enforce_retention_now().await.expect("pass");
        log.shutdown().await.expect("shutdown");
        drop(log);
        // Rewrite the file as an older broker would have: no key per entry.
        let path = dir.path().join("log").join(manifest::FILE_NAME);
        let current = manifest::load(&dir.path().join("log")).expect("load");
        std::fs::write(&path, current.encode_v1()).expect("write v1");
        assert_eq!(
            u16::from_be_bytes(std::fs::read(&path).unwrap()[4..6].try_into().unwrap()),
            1
        );

        let log = DiskLog::open(dir.path().join("log"), LABEL, config).expect("open");
        let keys = log.offloaded_tenant_keys();
        assert!(keys.unsure);
        assert!(keys.versions.is_empty());
        log.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn a_version_1_manifest_of_a_shard_with_no_keyring_is_not_unsure() {
        let dir = tempdir().expect("dir");
        let config = offload_config(dir.path(), None);
        let log = filled_log(dir.path(), &config).await;
        log.enforce_retention_now().await.expect("pass");
        log.shutdown().await.expect("shutdown");
        drop(log);
        let path = dir.path().join("log").join(manifest::FILE_NAME);
        let bytes = std::fs::read(&path).expect("read");
        assert_eq!(
            u16::from_be_bytes(bytes[4..6].try_into().unwrap()),
            1,
            "a shard that never met a tenant key keeps the 0.8 format"
        );

        let log = DiskLog::open(dir.path().join("log"), LABEL, config).expect("open");
        assert_eq!(log.offloaded_tenant_keys(), Default::default());
        log.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn keys_with_no_tenant_key_to_name_record_the_upload_as_unknown() {
        let dir = tempdir().expect("dir");
        let (log, _key, config) = sealed_log(dir.path()).await;
        log.shutdown().await.expect("shutdown");
        drop(log);
        // The same keyring through a handle that does not rotate.
        let current = config.keys.as_ref().expect("keys").current();
        let config = LogConfig {
            keys: Some(crate::encryption::SegmentKeys::new((*current).clone())),
            ..config
        };
        let log = DiskLog::open(dir.path().join("log"), LABEL, config).expect("open");
        log.enforce_retention_now().await.expect("pass");

        let keys = log.offloaded_tenant_keys();
        assert!(
            keys.unsure,
            "an encrypting shard that names no key is unsure"
        );
        assert!(keys.versions.is_empty());
        log.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn a_plaintext_shard_that_offloaded_is_not_unsure_once_it_gets_a_keyring() {
        let dir = tempdir().expect("dir");
        let plain = offload_config(dir.path(), None);
        let log = filled_log(dir.path(), &plain).await;
        log.enforce_retention_now().await.expect("pass");
        log.shutdown().await.expect("shutdown");
        drop(log);
        let file = dir.path().join("log").join(manifest::FILE_NAME);
        let version =
            || u16::from_be_bytes(std::fs::read(&file).unwrap()[4..6].try_into().unwrap());
        assert_eq!(version(), 1);

        let key = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
        let source = KeyringSource::new("cluster-a", Arc::new(OneKey(Arc::clone(&key))) as _);
        // A keyring made and then no open before a crash.
        source
            .open(&dir.path().join("log"), "acme")
            .expect("keyring")
            .expect("sealed");
        assert_eq!(version(), 2, "tagged before the keyring was stored");
        for round in 0..2 {
            let keys = source
                .open(&dir.path().join("log"), "acme")
                .expect("keyring")
                .expect("sealed");
            let config = LogConfig {
                keys: Some(keys),
                ..plain.clone()
            };
            let log = DiskLog::open(dir.path().join("log"), LABEL, config).expect("open");
            let named = log.offloaded_tenant_keys();
            assert!(!named.unsure, "round {round}");
            assert!(named.versions.is_empty());
            log.shutdown().await.expect("shutdown");
            drop(log);
            assert_eq!(version(), 2, "explicit tags, so no later open guesses");
        }
    }
}
