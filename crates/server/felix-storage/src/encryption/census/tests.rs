use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use felix_keys::{HybridPrivateKey, KeyId};
use parking_lot::Mutex;
use tempfile::tempdir;

use super::*;
use crate::encryption::{TenantKeys, TenantStatus};

/// Tenant keys held in memory: one tenant, `t`, whose current key can
/// change, with every key it ever had.
#[derive(Default)]
struct Held {
    current: Mutex<Option<Arc<HybridPrivateKey>>>,
    all: Mutex<HashMap<KeyId, Arc<HybridPrivateKey>>>,
    /// Calls to `status` that wait on the paired channels: the first sends,
    /// the second waits for a go.
    pause: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    statuses: std::sync::atomic::AtomicUsize,
    pause_at: std::sync::atomic::AtomicUsize,
}

impl Held {
    fn rotate(&self) -> KeyId {
        let key = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
        let id = key.public_key().id();
        self.all.lock().insert(id, Arc::clone(&key));
        *self.current.lock() = Some(key);
        id
    }

    fn key(&self, id: KeyId) -> Arc<HybridPrivateKey> {
        Arc::clone(&self.all.lock()[&id])
    }
}

impl TenantKeys for Held {
    fn current(&self, _: &str) -> Option<Arc<HybridPrivateKey>> {
        self.current.lock().clone()
    }

    fn status(&self, tenant: &str) -> TenantStatus {
        let call = 1 + self
            .statuses
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if call == self.pause_at.load(std::sync::atomic::Ordering::SeqCst) {
            let status = match self.current(tenant) {
                Some(key) => TenantStatus::Encrypts(key),
                None => TenantStatus::Plaintext,
            };
            let pause = self.pause.lock().take();
            if let Some((read, go)) = pause {
                read.send(()).expect("read");
                go.recv().expect("go");
            }
            return status;
        }
        match self.current(tenant) {
            Some(key) => TenantStatus::Encrypts(key),
            None => TenantStatus::Plaintext,
        }
    }

    fn by_id(&self, _: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>> {
        self.all.lock().get(&id).cloned()
    }

    fn tenant_of(&self, id: KeyId) -> Option<String> {
        self.all.lock().contains_key(&id).then(|| "t".to_owned())
    }
}

fn source(held: &Arc<Held>) -> KeyringSource {
    KeyringSource::new("cluster", Arc::clone(held) as Arc<dyn TenantKeys>)
}

/// A keyring wrapped to `version`, stored in `dir`, as a closed shard or a
/// copy leaves it.
fn keyring_in(dir: &Path, held: &Held, version: KeyId) {
    let scope = crate::encryption::scope("cluster", "t");
    let (keyring, _) = Keyring::create(&scope, held.key(version).public_key(), 1).expect("keyring");
    std::fs::create_dir_all(dir).expect("dir");
    keyring.store(dir).expect("store");
}

fn count(census: &Census, version: KeyId) -> usize {
    census.keyrings.get(&version).copied().unwrap_or(0)
}

#[test]
fn closed_shards_kept_copies_and_building_copies_are_counted() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    keyring_in(&root.join("t/ns/orders/0"), &held, old);
    keyring_in(&root.join(".kept/orders-1.7"), &held, old);
    keyring_in(&root.join(".orders-2.frame-copy"), &held, old);
    keyring_in(&root.join("caches/orders-3"), &held, old);

    let census = Census::take(&[root.to_path_buf()], &source(&held));
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, old), 4);
}

/// A census names where each version is needed, so a broker told to drop
/// one can say which directories still hold it.
#[test]
fn a_census_names_the_directories_behind_each_count() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let new = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    keyring_in(&root.join("t/ns/orders/0"), &held, old);
    keyring_in(&root.join(".kept/orders-1.7"), &held, old);
    keyring_in(&root.join("t/ns/orders/2"), &held, new);

    let census = Census::take(&[root.to_path_buf()], &source(&held));
    let names = |version| -> Vec<std::path::PathBuf> {
        census.dirs[&version]
            .iter()
            .map(|dir| dir.strip_prefix(root).unwrap().to_path_buf())
            .collect()
    };
    assert_eq!(
        names(old),
        vec![
            std::path::PathBuf::from(".kept/orders-1.7"),
            std::path::PathBuf::from("t/ns/orders/0"),
        ]
    );
    assert_eq!(names(new), vec![std::path::PathBuf::from("t/ns/orders/2")]);
}

#[test]
fn deleted_and_discarded_directories_are_not_counted() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    keyring_in(&root.join(".deleted/orders-0-1-0"), &held, old);
    keyring_in(&root.join("raft/.discarded/orders.0"), &held, old);

    let census = Census::take(&[root.to_path_buf()], &source(&held));
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, old), 0);
}

/// A leftover temporary is never loaded, so it is not a keyring.
#[test]
fn a_keyring_temporary_is_not_counted() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let shard = root.path().join("orders");
    keyring_in(&shard, &held, old);
    std::fs::rename(shard.join(KEYRING_FILE), shard.join("keyring.tmp")).unwrap();

    let census = Census::take(&[root.path().to_path_buf()], &source(&held));
    assert_eq!(count(&census, old), 0);
}

#[test]
fn a_keyring_that_does_not_decode_makes_the_census_incomplete() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    keyring_in(&root.path().join("a"), &held, old);
    std::fs::create_dir_all(root.path().join("b")).unwrap();
    std::fs::write(root.path().join("b").join(KEYRING_FILE), b"FLKR damaged").unwrap();

    let census = Census::take(&[root.path().to_path_buf()], &source(&held));
    assert!(
        matches!(&census.incomplete, Some(Incomplete::Undecodable(path)) if path.ends_with("b/keyring")),
        "{:?}",
        census.incomplete
    );
}

/// Every version is counted, the tenant's current one too: the broker's
/// view of which is current can be behind the control plane's.
#[test]
fn every_version_is_counted_current_included() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let current = held.rotate();
    let root = tempdir().unwrap();
    keyring_in(&root.path().join("a"), &held, old);
    keyring_in(&root.path().join("b"), &held, current);
    keyring_in(&root.path().join("c"), &held, current);

    let census = Census::take(&[root.path().to_path_buf()], &source(&held));
    assert_eq!(count(&census, old), 1);
    assert_eq!(count(&census, current), 2);
}

/// A rotation moves a shard into `.kept/` after the walk listed `.kept/`
/// and before it reached the shard: the rename's record sends the walk back
/// to the new place.
#[test]
fn a_rename_during_the_walk_is_read_again() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join(".kept")).unwrap();
    std::fs::create_dir_all(root.join("m")).unwrap();
    keyring_in(&root.join("z-orders"), &held, old);

    let census = Census::take_with(&[root.to_path_buf()], &source(&held), &mut |dir| {
        if dir.ends_with("m") {
            rename_dir(&root.join("z-orders"), &root.join(".kept/z-orders.1")).unwrap();
        }
    });
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, old), 1);
    assert_eq!(census.rounds, 1);
}

/// A keyring stored in a directory the walk already passed is read again.
#[test]
fn a_keyring_stored_during_the_walk_is_read_again() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join("a")).unwrap();
    std::fs::create_dir_all(root.join("m")).unwrap();

    let census = Census::take_with(&[root.to_path_buf()], &source(&held), &mut |dir| {
        if dir.ends_with("m") {
            keyring_in(&root.join("a"), &held, old);
        }
    });
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, old), 1);
    assert_eq!(census.rounds, 1);
}

/// A data key rotation keeps the wrap, so it sends the walk back nowhere.
#[test]
fn a_data_key_rotation_during_the_walk_is_not_read_again() {
    let held = Arc::new(Held::default());
    let current = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join("m")).unwrap();
    let source = source(&held);
    let keys = source.open(&root.join("a"), "t").unwrap().expect("keys");

    let census = Census::take_with(&[root.to_path_buf()], &source, &mut |dir| {
        if dir.ends_with("m") {
            keys.rotate().expect("rotate");
        }
    });
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, current), 1);
    assert_eq!(census.rounds, 0);
}

/// A source pinned while the tenant encrypted under the older key makes its
/// keyring after a rotation and after the walk passed its directory: it is
/// wrapped to the key current at its store, and counted.
#[test]
fn a_keyring_made_by_a_source_pinned_before_a_rotation_is_counted() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join("m")).unwrap();
    let source = source(&held);
    let pinned = source.pinned("t");
    let new = held.rotate();
    assert_ne!(old, new);

    let mut made = None;
    let census = Census::take_with(&[root.to_path_buf()], &source, &mut |dir| {
        if dir.ends_with("m") {
            made = pinned.open(&root.join("a"), "t").unwrap();
        }
    });
    let made = made.expect("keys");
    assert_eq!(made.wrapped_to(), Some(new));
    let stored = Keyring::load(&root.join("a")).unwrap().expect("stored");
    assert_eq!(stored.tenant_key(), new);
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, new), 1);
    assert_eq!(count(&census, old), 0);
}

/// A keyring made from a key read before a rotation, stored after the walk
/// passed it, its handle dropped before the census locks: the change log
/// still names it.
#[test]
fn a_keyring_made_with_a_stale_key_and_dropped_is_counted() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join("m")).unwrap();
    let source = source(&held);

    let census = Census::take_with(&[root.to_path_buf()], &source, &mut |dir| {
        if dir.ends_with("m") {
            drop(source.open(&root.join("a"), "t").unwrap().expect("keys"));
            held.rotate();
        }
    });
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, old), 1);
}

/// An open that read the current key before a rotation and stores its
/// keyring only after the census walked: the census waits for it on the
/// creation lock, and counts it.
#[test]
fn a_census_waits_for_a_keyring_being_made() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path().to_path_buf();
    let source = Arc::new(source(&held));
    let (read_tx, read_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    *held.pause.lock() = Some((read_tx, go_rx));
    // The open's second status read is the live read of the current key.
    held.statuses.store(0, std::sync::atomic::Ordering::SeqCst);
    held.pause_at.store(2, std::sync::atomic::Ordering::SeqCst);

    let opening = {
        let (source, dir) = (Arc::clone(&source), root.join("a"));
        std::thread::spawn(move || source.open(&dir, "t").unwrap().expect("keys"))
    };
    read_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("key read");
    held.rotate();
    let (done_tx, done_rx) = mpsc::channel();
    {
        let (source, root) = (Arc::clone(&source), root.clone());
        std::thread::spawn(move || done_tx.send(Box::new(Census::take(&[root], &source))));
    }
    assert!(
        done_rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "the census finished while a keyring was being made"
    );
    go_tx.send(()).unwrap();
    let keys = opening.join().unwrap();
    let census = done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("census");
    assert_eq!(keys.wrapped_to(), Some(old));
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, old), 1);
}

/// The census takes no slot lock, so an open holding one cannot stall it.
#[test]
fn a_census_does_not_wait_on_a_held_slot() {
    let held = Arc::new(Held::default());
    let current = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path().to_path_buf();
    let source = Arc::new(source(&held));
    let open = source.open(&root.join("a"), "t").unwrap().expect("keys");
    let slot = source.slot(&root.join("a"));
    let _held_slot = slot.lock();

    let (done_tx, done_rx) = mpsc::channel();
    {
        let (source, root) = (Arc::clone(&source), root.clone());
        std::thread::spawn(move || done_tx.send(Box::new(Census::take(&[root], &source))));
    }
    let census = done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the census finished while a slot was held");
    assert_eq!(count(&census, current), 1);
    drop(open);
}

/// A same-node copy takes the source's keyring, then the source is
/// rewrapped before the walk reaches it: the copy's records send the walk
/// back to the copy, which still holds the older version.
#[cfg(feature = "raft")]
#[test]
fn a_frame_copy_whose_source_is_rewrapped_mid_copy_is_counted() {
    use crate::raft_log::frame_copy::{ClosedFrameLog, copy_frame_log};
    use std::sync::atomic::{AtomicBool, Ordering};

    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join("m")).unwrap();
    let source = source(&held);
    let src = root.join("z-orders");
    let keys = source.open(&src, "t").unwrap().expect("keys");
    let new = held.rotate();

    let census = Census::take_with(&[root.to_path_buf()], &source, &mut |dir| {
        if !dir.ends_with("m") {
            return;
        }
        let rewrapped = AtomicBool::new(false);
        let building = root.join(".a-orders.frame-copy");
        let step = || {
            if building.join(KEYRING_FILE).exists() && !rewrapped.swap(true, Ordering::SeqCst) {
                keys.rewrap(held.key(new)).map_err(io::Error::other)?;
            }
            Ok(())
        };
        copy_frame_log(
            &ClosedFrameLog::closed_in(&src),
            &root.join("a-orders"),
            Some(&source),
            &step,
        )
        .expect("copy");
        assert!(rewrapped.load(Ordering::SeqCst));
    });
    let copied = Keyring::load(&root.join("a-orders"))
        .unwrap()
        .expect("copied");
    assert_eq!(copied.tenant_key(), old);
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, old), 1);
    assert_eq!(count(&census, new), 1);
}

/// Changes outside the census's roots do not send it back.
#[test]
fn changes_under_other_roots_are_ignored() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let other = tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("m")).unwrap();

    let census = Census::take_with(&[root.path().to_path_buf()], &source(&held), &mut |dir| {
        if dir.ends_with("m") {
            keyring_in(&other.path().join("a"), &held, old);
        }
    });
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(census.rounds, 0);
    assert_eq!(count(&census, old), 0);
}

/// A census that keeps seeing changes gives up as incomplete rather than
/// walking for ever.
#[test]
fn a_census_that_keeps_seeing_changes_is_incomplete() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join("m")).unwrap();
    keyring_in(&root.join("a"), &held, old);

    // Each re-read of `a` stores it again.
    let census = Census::take_with(&[root.to_path_buf()], &source(&held), &mut |dir| {
        if dir.ends_with("a") || dir.ends_with("m") {
            keyring_in(&root.join("a"), &held, old);
        }
    });
    assert_eq!(census.incomplete, Some(Incomplete::KeptChanging));
}

/// A rename that lands during the walk and is recorded only after the walk
/// ends: the census sees it under way and waits for its record.
#[test]
fn a_census_waits_for_a_change_under_way() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join(".kept")).unwrap();
    std::fs::create_dir_all(root.join("m")).unwrap();
    keyring_in(&root.join("z-orders"), &held, old);
    let (from, to) = (root.join("z-orders"), root.join(".kept/z-orders.1"));
    let mut change = Some(Change::begin([&from, &to]));

    let census = Census::take_with(&[root.to_path_buf()], &source(&held), &mut |dir| {
        if dir.ends_with("m") {
            crate::fs::rename(&from, &to).unwrap();
            let change = change.take().expect("once");
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(100));
                drop(change);
            });
        }
    });
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, old), 1);
}

/// A re-read of a directory holding a symbolic link to another directory
/// follows the link again, so what was read through it stays counted.
#[cfg(unix)]
#[test]
fn a_reread_follows_a_link_below_the_changed_directory_again() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let elsewhere = tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir_all(root.join("a")).unwrap();
    std::fs::create_dir_all(root.join("m")).unwrap();
    keyring_in(&elsewhere.path().join("orders"), &held, old);
    std::os::unix::fs::symlink(elsewhere.path().join("orders"), root.join("a/linked")).unwrap();

    let census = Census::take_with(&[root.to_path_buf()], &source(&held), &mut |dir| {
        if dir.ends_with("m") {
            keyring_in(&root.join("a"), &held, old);
        }
    });
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(census.rounds, 1);
    assert_eq!(count(&census, old), 2);
}

/// An offload manifest in `dir` with one entry uploaded under `under`. With
/// no entry naming a version it is written as version 1, as an older broker
/// wrote it.
fn manifest_in(dir: &Path, under: UploadedUnder) {
    use crate::disk_log::offload::manifest::{Manifest, ManifestEntry};
    std::fs::create_dir_all(dir).expect("dir");
    let mut manifest = Manifest::default();
    manifest
        .insert(ManifestEntry {
            segment_id: 0,
            base_offset: 0,
            last_offset: 9,
            size_bytes: 100,
            checksum: 0,
            oldest_timestamp_micros: 0,
            newest_timestamp_micros: 0,
            key: "node/orders/0".into(),
            uploaded_under: under,
        })
        .expect("entry");
    manifest::store(dir, &manifest).expect("manifest");
}

fn offloaded(census: &Census, version: KeyId) -> usize {
    census.offloaded.get(&version).copied().unwrap_or(0)
}

/// A shard rewrapped since its upload counts its keyring under the new
/// version and its offloaded segments under the old one, open or closed:
/// the manifest is read from disk either way.
#[test]
fn offloaded_segments_are_counted_by_the_version_they_were_uploaded_under() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let new = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    keyring_in(&root.join("orders-0"), &held, new);
    manifest_in(&root.join("orders-0"), UploadedUnder::Tenant(old));
    keyring_in(&root.join(".kept/orders-1.3"), &held, new);
    manifest_in(&root.join(".kept/orders-1.3"), UploadedUnder::Tenant(old));
    manifest_in(&root.join("plain"), UploadedUnder::NoTenantKey);
    manifest_in(&root.join(".deleted/orders-2"), UploadedUnder::Tenant(old));

    let census = Census::take(&[root.to_path_buf()], &source(&held));
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, new), 2);
    assert_eq!(count(&census, old), 0);
    assert_eq!(offloaded(&census, old), 2);
    assert_eq!(offloaded(&census, new), 0);
    assert!(census.unsure_tenants.is_empty());
}

/// Copies being deleted have left the manifest and may still be in the
/// store, so their version counts until `offload.removing` is gone, and one
/// that does not decode hides versions.
#[test]
fn copies_being_deleted_are_counted_until_their_list_is_gone() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let new = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    let shard = root.join("orders-0");
    keyring_in(&shard, &held, new);
    manifest_in(&shard, UploadedUnder::Tenant(old));
    let removing = shard.join(manifest::REMOVING_FILE_NAME);
    std::fs::rename(manifest::path_in(&shard), &removing).unwrap();

    let take = || Census::take(&[root.to_path_buf()], &source(&held));
    assert_eq!(offloaded(&take(), old), 1);

    std::fs::write(&removing, b"torn").unwrap();
    assert_eq!(
        take().incomplete,
        Some(Incomplete::UndecodableManifest(removing.clone()))
    );

    std::fs::remove_file(&removing).unwrap();
    let census = take();
    assert!(census.complete(), "{:?}", census.incomplete);
    assert!(census.offloaded.is_empty());
}

/// An entry from before manifests named a version, in a shard with a
/// keyring, makes its tenant unsure. Without a keyring it names no key.
#[test]
fn an_old_manifest_makes_a_keyed_shards_tenant_unsure() {
    let held = Arc::new(Held::default());
    let current = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    keyring_in(&root.join("orders-0"), &held, current);
    manifest_in(&root.join("orders-0"), UploadedUnder::Unknown);
    manifest_in(&root.join("plain"), UploadedUnder::Unknown);

    let census = Census::take(&[root.to_path_buf()], &source(&held));
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(
        census.unsure_tenants.iter().collect::<Vec<_>>(),
        ["t"],
        "only the keyed shard is unsure"
    );
    assert!(census.offloaded.is_empty());
}

/// An unsure shard whose tenant cannot be named blocks everything.
#[test]
fn an_unsure_shard_of_an_unknown_tenant_makes_the_census_incomplete() {
    let held = Arc::new(Held::default());
    held.rotate();
    let stranger = Arc::new(Held::default());
    let theirs = stranger.rotate();
    let root = tempdir().unwrap();
    let shard = root.path().join("orders-0");
    keyring_in(&shard, &stranger, theirs);
    manifest_in(&shard, UploadedUnder::Unknown);

    let census = Census::take(&[root.path().to_path_buf()], &source(&held));
    assert!(
        matches!(&census.incomplete, Some(Incomplete::UnsureOwner(dir)) if dir.ends_with("orders-0")),
        "{:?}",
        census.incomplete
    );
}

#[test]
fn a_manifest_that_does_not_decode_makes_the_census_incomplete() {
    let held = Arc::new(Held::default());
    let root = tempdir().unwrap();
    let shard = root.path().join("orders-0");
    std::fs::create_dir_all(&shard).unwrap();
    std::fs::write(manifest::path_in(&shard), b"not a manifest").unwrap();

    let census = Census::take(&[root.path().to_path_buf()], &source(&held));
    assert!(
        matches!(&census.incomplete, Some(Incomplete::UndecodableManifest(_))),
        "{:?}",
        census.incomplete
    );
}

/// An upload read its version before a rewrap and records its entry long
/// after: the census counts it while it runs, without waiting for it.
#[test]
fn an_upload_under_way_is_counted_by_the_version_it_read() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let shard = root.path().join("orders-0");
    keyring_in(&shard, &held, old);
    let upload = Upload::begin(&shard);
    upload.under(UploadedUnder::Tenant(old));
    let new = held.rotate();
    keyring_in(&shard, &held, new);

    let census = Census::take(&[root.path().to_path_buf()], &source(&held));
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(count(&census, old), 0);
    assert_eq!(offloaded(&census, old), 1);
    drop(upload);
}

/// The entry lands in a directory the walk already passed: the upload's
/// record sends the walk back to read the manifest.
#[test]
fn an_entry_recorded_after_the_walk_passed_its_shard_is_read_again() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    keyring_in(&root.join("a"), &held, old);
    std::fs::create_dir_all(root.join("m")).unwrap();
    let mut upload = Some(Upload::begin(&root.join("a")));
    upload.as_ref().unwrap().under(UploadedUnder::Tenant(old));

    let census = Census::take_with(&[root.to_path_buf()], &source(&held), &mut |dir| {
        if dir.ends_with("m")
            && let Some(upload) = upload.take()
        {
            manifest_in(&root.join("a"), UploadedUnder::Tenant(old));
            let mut upload = upload;
            upload.landed();
            drop(upload);
        }
    });
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(offloaded(&census, old), 1);
    assert_eq!(census.rounds, 1);
}

/// An upload that recorded nothing, or one of a plaintext shard, sends the
/// walk back nowhere.
#[test]
fn an_upload_that_changed_no_keyed_manifest_is_not_read_again() {
    let held = Arc::new(Held::default());
    let old = held.rotate();
    let root = tempdir().unwrap();
    let root = root.path();
    keyring_in(&root.join("a"), &held, old);
    std::fs::create_dir_all(root.join("m")).unwrap();
    std::fs::create_dir_all(root.join("plain")).unwrap();
    let refused = Upload::begin(&root.join("a"));
    refused.under(UploadedUnder::Tenant(old));
    let plain = Upload::begin(&root.join("plain"));
    plain.under(UploadedUnder::NoTenantKey);
    let mut ends = Some((refused, plain));

    let census = Census::take_with(&[root.to_path_buf()], &source(&held), &mut |dir| {
        if dir.ends_with("m")
            && let Some((refused, mut plain)) = ends.take()
        {
            drop(refused);
            plain.landed();
            drop(plain);
        }
    });
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(census.rounds, 0);
}
