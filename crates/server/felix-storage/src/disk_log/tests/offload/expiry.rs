//! Deleting copies past the offload bounds. At every point the manifest names
//! only copies that are there, and every copy that is there is named by the
//! manifest or by `offload.removing`. The key census counts both.

use std::collections::BTreeSet;
use std::sync::Arc;

use felix_keys::{HybridPrivateKey, KeyId};

use super::key_versions::{OneKey, sealed_log};
use super::*;
use crate::disk_log::now_micros;
use crate::encryption::{Census, KeyringSource};
use crate::log::Retention;

const CRASHES: [Stop; 6] = [
    Stop::Witnessed,
    Stop::Intended,
    Stop::Dropped,
    Stop::ObjectDeleted,
    Stop::AllDeleted,
    Stop::Cleared,
];

fn any_copy_is_too_much() -> Retention {
    Retention {
        bytes: Some(1),
        age: None,
    }
}

/// Local retention and the copies' own bound both want everything gone.
fn expiring_config(root: &Path) -> LogConfig {
    LogConfig {
        offload_retention: any_copy_is_too_much(),
        ..offload_config(root, tight_retention())
    }
}

/// Every file in the archive under `root`, as keys, split into copies and
/// deletion witnesses.
fn archive(root: &Path) -> (BTreeSet<String>, BTreeSet<String>) {
    fn walk(top: &Path, dir: &Path, out: &mut BTreeSet<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(top, &path, out);
            } else {
                let key = path.strip_prefix(top).expect("under the archive");
                out.insert(key.to_str().expect("utf8").to_string());
            }
        }
    }
    let mut all = BTreeSet::new();
    walk(&root.join("store"), &root.join("store"), &mut all);
    all.into_iter().partition(|key| key.ends_with(".segment"))
}

fn keys(manifest: &Manifest) -> BTreeSet<String> {
    manifest
        .entries()
        .iter()
        .map(|entry| entry.key.clone())
        .collect()
}

fn removing(root: &Path) -> BTreeSet<String> {
    manifest::load_removing(&root.join("log"))
        .expect("offload.removing")
        .map(|removing| keys(&removing))
        .unwrap_or_default()
}

/// The two halves of the invariant, from the files alone.
fn assert_archive_accounted_for(root: &Path, context: &str) {
    let recorded = keys(&manifest::load(&root.join("log")).expect("manifest"));
    let (copies, _) = archive(root);
    assert!(
        recorded.is_subset(&copies),
        "{context}: the manifest names a missing copy: {recorded:?} against {copies:?}"
    );
    let named: BTreeSet<_> = recorded.union(&removing(root)).cloned().collect();
    assert!(
        copies.is_subset(&named),
        "{context}: a copy nothing names: {copies:?} against {named:?}"
    );
}

fn census(root: &Path, key: &Arc<HybridPrivateKey>) -> Census {
    let source = KeyringSource::new("cluster-a", Arc::new(OneKey(Arc::clone(key))) as _);
    let census = Census::take(&[root.join("log")], &source);
    assert!(census.complete(), "{:?}", census.incomplete);
    census
}

fn reopen(root: &Path, config: LogConfig) -> DiskLog {
    DiskLog::open(root.join("log"), LABEL, config).expect("open")
}

/// A stopped log whose copies were made under one tenant key and whose
/// keyring was then rewrapped to another, with a pass interrupted at `stop`.
/// Returns the old key's id, the new key, and the config to reopen it with.
async fn interrupted_at(root: &Path, stop: Stop) -> (KeyId, Arc<HybridPrivateKey>, LogConfig) {
    let (log, old, config) = sealed_log(root).await;
    log.enforce_retention_now().await.expect("copies");
    let next = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
    let keyring = log.config().keys.clone().expect("keys");
    assert!(keyring.rewrap(Arc::clone(&next)).expect("rewrap"));
    log.shutdown().await.expect("shutdown");
    drop(log);

    let config = LogConfig {
        keys: config.keys,
        ..expiring_config(root)
    };
    let log = reopen(root, config.clone());
    offloader(&log).faults.stop_at(stop);
    log.enforce_retention_now()
        .await
        .expect_err("the armed stop fires");
    assert!(log.base_offset() > 0, "{stop:?}: nothing was trimmed");
    log.shutdown().await.expect("shutdown");
    (old.public_key().id(), next, config)
}

/// A crash at each step leaves the old key counted while any copy made under
/// it is there, and the next pass finishes and clears it.
#[tokio::test]
async fn a_crash_at_any_step_is_finished_by_the_next_pass() {
    for stop in CRASHES {
        let dir = tempdir().expect("dir");
        let root = dir.path();
        let (old, next, config) = interrupted_at(root, stop).await;

        assert_archive_accounted_for(root, &format!("{stop:?}"));
        let (copies, _) = archive(root);
        let gone = matches!(stop, Stop::AllDeleted | Stop::Cleared);
        assert_eq!(copies.is_empty(), gone, "{stop:?}: {copies:?}");
        let counted = census(root, &next).offloaded.contains_key(&old);
        assert_eq!(counted, stop != Stop::Cleared, "{stop:?}");
        let recorded = manifest::load(&root.join("log")).expect("manifest");
        assert_eq!(
            recorded.entries().is_empty(),
            !matches!(stop, Stop::Witnessed | Stop::Intended),
            "{stop:?}: {recorded:?}"
        );

        let log = reopen(root, config);
        let base = log.base_offset();
        assert_eq!(
            read_all(&log, base).await,
            payloads()[base as usize..],
            "{stop:?}: local records"
        );
        log.enforce_retention_now().await.expect("pass");
        assert_archive_accounted_for(root, &format!("{stop:?}, then a pass"));
        assert!(archive(root).0.is_empty(), "{stop:?}: copies left");
        assert!(removing(root).is_empty(), "{stop:?}");
        assert_eq!(log.offloaded_tenant_keys(), Default::default());
        let census = census(root, &next);
        assert!(census.offloaded.is_empty(), "{stop:?}: {census:?}");
        assert!(!census.dirs.contains_key(&old), "{stop:?}: {census:?}");
        log.shutdown().await.expect("shutdown");
    }
}

/// A crash before the manifest let go keeps the copies when the bound is
/// gone by the restart: nothing is deleted on an intent alone.
#[tokio::test]
async fn an_unfinished_deletion_the_manifest_never_took_is_dropped() {
    let dir = tempdir().expect("dir");
    let root = dir.path();
    let (old, next, config) = interrupted_at(root, Stop::Intended).await;
    let before = archive(root).0;

    let log = reopen(
        root,
        LogConfig {
            offload_retention: Retention::default(),
            ..config
        },
    );
    log.enforce_retention_now().await.expect("pass");
    assert_eq!(archive(root).0, before);
    assert_eq!(keys(&log.inner.manifest.lock()), before);
    assert!(removing(root).is_empty());
    assert!(census(root, &next).offloaded.contains_key(&old));
    log.shutdown().await.expect("shutdown");
}

/// Without a bound of their own, copies outlive local retention.
#[tokio::test]
async fn copies_are_kept_for_good_without_a_bound() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), tight_retention());
    let log = filled_log(dir.path(), &config).await;
    for _ in 0..2 {
        log.enforce_retention_now().await.expect("pass");
        assert!(log.inner.manifest.lock().covers(0, log.base_offset()));
    }
    assert_eq!(archive(dir.path()).0, keys(&log.inner.manifest.lock()));
    log.shutdown().await.expect("shutdown");
}

/// Deleting such a copy would only have the next pass make it again.
#[tokio::test]
async fn a_copy_whose_segment_is_still_local_is_kept() {
    let dir = tempdir().expect("dir");
    let config = LogConfig {
        offload_retention: any_copy_is_too_much(),
        ..offload_config(dir.path(), None)
    };
    let log = filled_log(dir.path(), &config).await;
    log.enforce_retention_now().await.expect("pass");
    let recorded = keys(&log.inner.manifest.lock());
    assert!(!recorded.is_empty());
    log.enforce_retention_now().await.expect("pass");
    assert_eq!(keys(&log.inner.manifest.lock()), recorded);
    assert_eq!(archive(dir.path()).0, recorded);
    log.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn a_size_bound_deletes_only_the_oldest_copies() {
    let dir = tempdir().expect("dir");
    let unbounded = offload_config(dir.path(), tight_retention());
    let log = filled_log(dir.path(), &unbounded).await;
    log.enforce_retention_now().await.expect("pass");
    let all = log.inner.manifest.lock().entries().to_vec();
    assert!(all.len() >= 4, "{all:?}");
    log.shutdown().await.expect("shutdown");
    drop(log);

    let newest_two = &all[all.len() - 2..];
    let log = reopen(
        dir.path(),
        LogConfig {
            offload_retention: Retention {
                bytes: Some(newest_two.iter().map(|entry| entry.size_bytes).sum()),
                age: None,
            },
            ..unbounded
        },
    );
    log.enforce_retention_now().await.expect("pass");
    assert_eq!(log.inner.manifest.lock().entries(), newest_two);
    assert_archive_accounted_for(dir.path(), "after a size bound");
    log.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn an_age_bound_stops_at_a_young_copy_and_at_an_unknown_age() {
    for third in [now_micros(), 0] {
        let dir = tempdir().expect("dir");
        let unbounded = offload_config(dir.path(), tight_retention());
        let log = filled_log(dir.path(), &unbounded).await;
        log.enforce_retention_now().await.expect("pass");
        let mut entries = log.inner.manifest.lock().entries().to_vec();
        assert!(entries.len() >= 4, "{entries:?}");
        log.shutdown().await.expect("shutdown");
        drop(log);

        // Every copy is old but the third.
        let mut aged = Manifest::default();
        for (at, entry) in entries.iter_mut().enumerate() {
            entry.newest_timestamp_micros = if at == 2 { third } else { 1 };
            aged.insert(entry.clone()).expect("entry");
        }
        manifest::store(&dir.path().join("log"), &aged).expect("store");

        let log = reopen(
            dir.path(),
            LogConfig {
                offload_retention: Retention {
                    bytes: None,
                    age: Some(Duration::from_secs(3600)),
                },
                ..unbounded
            },
        );
        log.enforce_retention_now().await.expect("pass");
        assert_eq!(
            keys(&log.inner.manifest.lock()),
            entries[2..].iter().map(|entry| entry.key.clone()).collect(),
            "third copy's newest record at {third}"
        );
        log.shutdown().await.expect("shutdown");
    }
}

/// An archive that is not mounted answers "not found" for every copy. Its
/// entries stay, before a deletion starts and in the middle of one.
#[tokio::test]
async fn an_unmounted_archive_never_passes_for_deleted_copies() {
    for stop in [Stop::Witnessed, Stop::Dropped, Stop::ObjectDeleted] {
        let dir = tempdir().expect("dir");
        let root = dir.path();
        let (old, next, config) = interrupted_at(root, stop).await;
        let (store, away) = (root.join("store"), root.join("away"));
        std::fs::rename(&store, &away).expect("unmount");
        // What is under a mount point can have the shard's directory too.
        std::fs::create_dir_all(store.join(NODE).join("log")).expect("mount point");

        let log = reopen(root, config);
        for _ in 0..2 {
            log.enforce_retention_now()
                .await
                .expect_err("the archive is not there");
            assert!(
                census(root, &next).offloaded.contains_key(&old),
                "{stop:?}: cleared while the copies exist"
            );
        }

        std::fs::remove_dir_all(&store).expect("mount point");
        std::fs::rename(&away, &store).expect("mount");
        log.enforce_retention_now().await.expect("pass");
        assert!(archive(root).0.is_empty(), "{stop:?}");
        assert!(census(root, &next).offloaded.is_empty(), "{stop:?}");
        log.shutdown().await.expect("shutdown");
    }
}

/// A log reset to offsets it held before can cut a segment with the key of a
/// copy still being deleted. It waits, or the deletion would take it.
#[tokio::test]
async fn a_key_still_being_deleted_is_not_uploaded_to() {
    let dir = tempdir().expect("dir");
    let config = offload_config(dir.path(), tight_retention());
    let log = filled_log(dir.path(), &config).await;
    log.enforce_retention_now().await.expect("pass");
    log.shutdown().await.expect("shutdown");
    drop(log);
    let log_dir = dir.path().join("log");
    let old = manifest::load(&log_dir).expect("manifest").entries()[0].clone();
    std::fs::remove_dir_all(&log_dir).expect("a fresh log");
    std::fs::create_dir_all(&log_dir).expect("dir");
    let mut removing = Manifest::default();
    removing.insert(old.clone()).expect("entry");
    std::fs::write(
        log_dir.join(manifest::REMOVING_FILE_NAME),
        removing.encode(),
    )
    .expect("an unfinished deletion");

    let log = filled_log(dir.path(), &config).await;
    log.enforce_retention_now()
        .await
        .expect_err("the deletion has no witness, so it cannot finish");
    let recorded = keys(&log.inner.manifest.lock());
    assert!(!recorded.is_empty(), "other segments are still copied");
    assert!(!recorded.contains(&old.key), "{recorded:?}");
    assert_eq!(log.base_offset(), 0, "deleted a segment with no copy");
    log.shutdown().await.expect("shutdown");
}

/// Retiring a stream mid-deletion takes the copies the manifest let go of,
/// under an earlier node id too.
#[tokio::test]
async fn retiring_a_shard_deletes_the_copies_it_was_deleting() {
    let dir = tempdir().expect("dir");
    let root = dir.path();
    interrupted_at(root, Stop::Dropped).await;
    assert!(!archive(root).0.is_empty());
    let target = OffloadTarget::LocalDir {
        dir: root.join("store"),
        node: "renamed".to_string(),
    };
    crate::disk_log::offload::remove_copies(&target, &root.join("log")).expect("retire");
    assert_eq!(archive(root), Default::default());
}

#[test]
fn a_zero_offload_bound_is_refused() {
    for offload_retention in [
        Retention {
            bytes: Some(0),
            age: None,
        },
        Retention {
            bytes: None,
            age: Some(Duration::ZERO),
        },
    ] {
        let config = LogConfig {
            offload_retention,
            ..LogConfig::default()
        };
        assert!(config.validate().is_err(), "{offload_retention:?}");
    }
}

/// The same steps under a power loss, where unsynced renames and unlinks may
/// be lost or land out of order, in the log and in the archive alike.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_power_loss_at_any_step_leaves_every_copy_named() {
    use crate::io::power_loss::{PowerLoss, Writeback};

    for stop in CRASHES {
        let dir = tempdir().expect("dir");
        let root = dir.path().join("tree");
        std::fs::create_dir_all(root.join("log")).expect("log dir");
        std::fs::create_dir_all(root.join("store")).expect("store dir");
        let observer = PowerLoss::install(&root).expect("install the power-loss observer");
        let log = filled_log(&root, &expiring_config(&root)).await;
        offloader(&log).faults.stop_at(stop);
        log.enforce_retention_now()
            .await
            .expect_err("the armed stop fires");
        for seed in 0x0ff2_0000..0x0ff2_0010u64 {
            for writeback in [Writeback::AnySubset, Writeback::InOrder] {
                let image = tempdir().expect("image dir");
                observer
                    .crash(seed, writeback, image.path())
                    .expect("build the crash image");
                let context = format!("{stop:?}, seed {seed:#x} ({writeback:?})");
                let root = image.path();
                assert_archive_accounted_for(root, &context);
                let log = reopen(root, expiring_config(root));
                log.enforce_retention_now()
                    .await
                    .unwrap_or_else(|err| panic!("{context}: {err}"));
                assert_archive_accounted_for(root, &context);
                assert!(archive(root).0.is_empty(), "{context}: copies left");
                log.shutdown().await.expect("shutdown");
            }
        }
        log.shutdown().await.expect("shutdown");
    }
}
