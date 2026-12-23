use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use felix_keys::KeyId;
use parking_lot::Mutex;
use tempfile::tempdir;

use super::*;
use crate::disk_log::crash_point;
use crate::encryption::census::Census;
use crate::encryption::test_keys::TestKeys;
use crate::encryption::{SegmentKeys, TenantKeys};

fn source(held: &Arc<TestKeys>) -> KeyringSource {
    KeyringSource::new("cluster", Arc::clone(held) as Arc<dyn TenantKeys>)
}

/// A closed shard of `tenant` in `dir`, its keyring wrapped to the tenant's
/// current key.
fn closed_shard(source: &KeyringSource, dir: &Path, tenant: &str) {
    drop(source.open(dir, tenant).expect("open").expect("keys"));
}

fn wrapped_to(dir: &Path) -> KeyId {
    Keyring::load(dir)
        .expect("load")
        .expect("a keyring")
        .tenant_key()
}

/// A copy of the keyring in `from`, as a rotation or a frame copy leaves
/// one.
fn copy_keyring(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("dir");
    std::fs::copy(from.join(KEYRING_FILE), to.join(KEYRING_FILE)).expect("copy");
}

fn kept(shard: &Path) -> PathBuf {
    let name = shard.file_name().unwrap().to_str().unwrap();
    shard
        .parent()
        .unwrap()
        .join(KEPT_DIR)
        .join(format!("{name}.{:016x}", 7))
}

fn pass(source: &KeyringSource, root: &Path) -> RewrappedAtRest {
    source.rewrap_at_rest(&[root.to_path_buf()], Duration::ZERO, &|| false)
}

/// After a rotation and one pass, a closed shard and a kept copy open under
/// the new version alone. What the pass leaves alone keeps its wrap.
#[cfg(unix)]
#[test]
fn a_closed_shard_and_a_kept_copy_open_under_the_new_version_alone() {
    let held = Arc::new(TestKeys::default());
    let old = held.rotate("t");
    held.rotate("u");
    let root = tempdir().unwrap();
    let root = root.path();
    let source = source(&held);
    let shard = root.join("t/ns/orders/0");
    closed_shard(&source, &shard, "t");
    let kept = kept(&shard);
    copy_keyring(&shard, &kept);
    let open_dir = root.join("t/ns/orders/1");
    let open = source.open(&open_dir, "t").unwrap().expect("keys");
    let left = [
        root.join(".deleted/gone"),
        root.join("t/ns/.discarded/orders.1"),
        root.join("t/ns/orders/.2.frame-copy"),
    ];
    for dir in &left {
        copy_keyring(&shard, dir);
    }
    // Left alone but counted: a link's path is not the one its log locks,
    // and a kept copy whose shard cannot be named has no slot to take.
    let outside = tempdir().unwrap();
    copy_keyring(&shard, &outside.path().join("linked"));
    std::os::unix::fs::symlink(outside.path().join("linked"), root.join("t/ns/linked")).unwrap();
    let unnamed = shard.parent().unwrap().join(KEPT_DIR).join("0.not-a-copy");
    copy_keyring(&shard, &unnamed);
    let other = root.join("u/ns/orders/0");
    closed_shard(&source, &other, "u");
    let other_was = wrapped_to(&other);

    let new = held.rotate("t");
    held.rotate("u");
    // Unknown now: never rewritten.
    held.stop_encrypting("u");
    let done = pass(&source, root);
    // The open shard is left to the pass over open shards.
    assert_eq!(open.wrapped_to(), Some(old));
    assert_eq!(source.rewrap_open_shards().rewrapped, 1);
    // Skipped: the copy being built, the link and the unnamed kept copy,
    // which a later pass could rewrap if it reached them, and `u`'s shard,
    // which it could not.
    assert_eq!(
        done,
        RewrappedAtRest {
            rewrapped: 2,
            failed: 0,
            skipped: 4,
            unreachable: HashMap::from([(old, 3)]),
            whole: true,
        }
    );
    held.forget("t", old);

    assert_eq!(open.wrapped_to(), Some(new));
    drop(open);
    // A new source holds no handle, so the shard is read from disk.
    let fresh = self::source(&held);
    let reopened = fresh.open(&shard, "t").expect("open").expect("keys");
    assert_eq!(reopened.wrapped_to(), Some(new));
    assert_eq!(wrapped_to(&kept), new);
    let kept_ring = Keyring::load(&kept).unwrap().unwrap();
    let kept_open = kept_ring
        .open(&scope("cluster", "t"), &held.key("t", new))
        .expect("the kept copy opens under the new version");
    assert_eq!(kept_open.id(), reopened.current().id());
    for dir in &left {
        assert_eq!(wrapped_to(dir), old, "{}", dir.display());
    }
    assert_eq!(wrapped_to(&other), other_was);
    // With the old version gone, nothing left on it can be rewrapped here.
    assert_eq!(
        pass(&fresh, root),
        RewrappedAtRest {
            skipped: 4,
            whole: true,
            ..RewrappedAtRest::default()
        }
    );
}

/// An open of the shard while its keyring is being rewrapped waits for the
/// rewrap, then opens on the new version.
#[test]
fn an_open_during_a_rewrap_waits_then_opens() {
    let held = Arc::new(TestKeys::default());
    held.rotate("t");
    let root = tempdir().unwrap();
    let root = root.path();
    let source = source(&held);
    let shard = root.join("orders");
    closed_shard(&source, &shard, "t");
    let new = held.rotate("t");

    let opened: Mutex<Option<SegmentKeys>> = Mutex::new(None);
    std::thread::scope(|scope| {
        let mut opener = None;
        let done = source.rewrap_at_rest_with(
            &[root.to_path_buf()],
            Duration::ZERO,
            &|| false,
            &mut |_| {
                let handle = scope.spawn(|| {
                    let keys = source.open(&shard, "t").expect("open").expect("keys");
                    *opened.lock() = Some(keys);
                });
                std::thread::sleep(Duration::from_millis(300));
                assert!(
                    !handle.is_finished(),
                    "an open ran while the keyring was being rewrapped"
                );
                opener = Some(handle);
            },
        );
        assert_eq!(done.rewrapped, 1);
        opener.expect("the open started").join().expect("open");
    });
    let keys = opened.lock().take().expect("opened");
    assert_eq!(keys.wrapped_to(), Some(new));
    assert_eq!(wrapped_to(&shard), new);
}

/// A store that fails part way leaves the keyring as it was, still opening,
/// and the next pass rewraps it.
#[test]
fn a_failed_store_leaves_a_keyring_that_still_opens() {
    let held = Arc::new(TestKeys::default());
    let old = held.rotate("t");
    let root = tempdir().unwrap();
    let root = root.path();
    let source = source(&held);
    let shard = root.join("orders");
    closed_shard(&source, &shard, "t");
    let new = held.rotate("t");

    // Stop before the rename: the temporary is written and synced.
    crash_point::watch(&shard, Some(2));
    let done = pass(&source, root);
    crash_point::unwatch(&shard);
    assert_eq!((done.rewrapped, done.failed), (0, 1));
    // Read directly: an open would rewrap it itself.
    let left = Keyring::load(&shard).unwrap().expect("a keyring");
    assert_eq!(left.tenant_key(), old);
    left.open(&scope("cluster", "t"), &held.key("t", old))
        .expect("the keyring still opens");

    let done = pass(&source, root);
    assert_eq!((done.rewrapped, done.failed), (1, 0));
    held.forget("t", old);
    let keys = source.open(&shard, "t").expect("open").expect("keys");
    assert_eq!(keys.wrapped_to(), Some(new));
}

/// A census that runs while a pass rewraps keyrings it already read stays
/// complete and counts each keyring once, on the version it ends on.
#[test]
fn a_census_during_a_pass_stays_exact() {
    let held = Arc::new(TestKeys::default());
    let old = held.rotate("t");
    let root = tempdir().unwrap();
    let root = root.path();
    let source = source(&held);
    for name in ["a-orders", "z-orders"] {
        closed_shard(&source, &root.join(name), "t");
    }
    let kept = kept(&root.join("a-orders"));
    copy_keyring(&root.join("a-orders"), &kept);
    std::fs::create_dir_all(root.join("m")).unwrap();
    let new = held.rotate("t");

    let mut ran = false;
    let census = Census::take_with(&[root.to_path_buf()], &source, &mut |dir| {
        if dir.ends_with("m") && !ran {
            ran = true;
            assert_eq!(pass(&source, root).rewrapped, 3);
        }
    });
    assert!(ran);
    assert!(census.complete(), "{:?}", census.incomplete);
    assert_eq!(census.keyrings.get(&old), None);
    assert_eq!(census.keyrings.get(&new), Some(&3));
}

/// A pass stops between keyrings once asked to.
#[test]
fn a_pass_stops_when_asked() {
    let held = Arc::new(TestKeys::default());
    let old = held.rotate("t");
    let root = tempdir().unwrap();
    let root = root.path();
    let source = source(&held);
    closed_shard(&source, &root.join("orders"), "t");
    held.rotate("t");
    let done = source.rewrap_at_rest(&[root.to_path_buf()], Duration::ZERO, &|| true);
    assert_eq!(done, RewrappedAtRest::default());
    assert_eq!(wrapped_to(&root.join("orders")), old);
}

/// A same-node copy holds its source's slot lock throughout, so a pass that
/// reaches the source waits for the copy rather than rewrap it mid-copy.
#[cfg(feature = "raft")]
#[test]
fn a_pass_waits_for_a_same_node_copy_of_its_source() {
    use crate::raft_log::frame_copy::{ClosedFrameLog, copy_frame_log};

    let held = Arc::new(TestKeys::default());
    let old = held.rotate("t");
    let root = tempdir().unwrap();
    let root = root.path();
    let source = source(&held);
    let src = root.join("orders");
    closed_shard(&source, &src, "t");
    let new = held.rotate("t");
    let dest = root.join("orders-copy");

    std::thread::scope(|scope| {
        let started = std::sync::atomic::AtomicBool::new(false);
        let pass_thread = Mutex::new(None);
        copy_frame_log(
            &ClosedFrameLog::closed_in(&src),
            &dest,
            Some(&source),
            &|| {
                if !started.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    let handle = scope.spawn(|| pass(&source, root));
                    std::thread::sleep(Duration::from_millis(300));
                    assert!(
                        !handle.is_finished(),
                        "a pass rewrapped the source mid-copy"
                    );
                    *pass_thread.lock() = Some(handle);
                }
                Ok(())
            },
        )
        .expect("copy");
        let pass_thread = pass_thread.lock().take().expect("a pass");
        let done = pass_thread.join().expect("pass");
        assert_eq!(done.rewrapped, 1);
    });
    assert_eq!(wrapped_to(&src), new);
    assert_eq!(wrapped_to(&dest), old);
}

/// The current key changes twice during one pass: first with the copy of the
/// keys written, then without. The keyrings the pass has not reached stay
/// where they are, and the pass does not call itself whole.
#[test]
fn a_pass_moves_nothing_to_a_key_the_copy_does_not_hold_yet() {
    let held = Arc::new(TestKeys::default());
    let old = held.rotate("t");
    let root = tempdir().unwrap();
    let source = source(&held);
    let shards = [root.path().join("a"), root.path().join("b")];
    for shard in &shards {
        closed_shard(&source, shard, "t");
    }
    let written = held.rotate("t");
    let mut stores = 0;
    let done = source.rewrap_at_rest_with(
        &[root.path().to_path_buf()],
        Duration::ZERO,
        &|| false,
        &mut |_| {
            stores += 1;
            held.copy_behind.store(true, Ordering::SeqCst);
            held.rotate("t");
        },
    );
    assert_eq!(stores, 1, "a keyring moved to a key the copy lacks");
    assert_eq!(done.rewrapped, 1);
    assert!(!done.whole, "the rest is for the pass after the write");
    assert_eq!(shards.map(|shard| wrapped_to(&shard)), [written, old]);
    assert!(source.rewrappable(old), "a later pass moves it");

    held.copy_behind.store(false, Ordering::SeqCst);
    let done = pass(&source, root.path());
    assert_eq!((done.rewrapped, done.whole), (2, true));
}
