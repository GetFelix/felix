use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use felix_keys::{HybridPrivateKey, KeyId};
use tempfile::tempdir;

use super::*;
use crate::encryption::{
    Keyring, KeyringSource, SegmentKey, SegmentSalt, TenantKeys, TenantStatus,
};

const DAY_MS: u64 = 24 * 60 * 60 * 1000;

/// One tenant key, always current.
struct OneKey(Arc<HybridPrivateKey>);

impl TenantKeys for OneKey {
    fn current(&self, _tenant: &str) -> Option<Arc<HybridPrivateKey>> {
        Some(Arc::clone(&self.0))
    }

    fn status(&self, _tenant: &str) -> TenantStatus {
        TenantStatus::Encrypts(Arc::clone(&self.0))
    }

    fn by_id(&self, _tenant: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>> {
        (self.0.public_key().id() == id).then(|| Arc::clone(&self.0))
    }
}

fn source(now_ms: fn() -> u64, policy: RotationPolicy) -> KeyringSource {
    let key = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
    KeyringSource::new("cluster-a", Arc::new(OneKey(key)) as Arc<dyn TenantKeys>)
        .with_rotation(policy)
        .with_clock(now_ms)
}

fn days(n: u64) -> RotationPolicy {
    RotationPolicy {
        max_age: Duration::from_millis(n * DAY_MS),
        max_bytes: u64::MAX,
    }
}

fn stored_ids(dir: &std::path::Path) -> Vec<DataKeyId> {
    Keyring::load(dir)
        .expect("load")
        .expect("a keyring")
        .key_ids()
        .collect()
}

#[test]
fn a_key_past_its_age_is_replaced_before_the_next_segment() {
    static NOW: AtomicU64 = AtomicU64::new(10 * DAY_MS);
    fn now() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");

    NOW.store(16 * DAY_MS, Ordering::Relaxed);
    assert!(!keys.rotation_due(), "six days in, the key is still young");
    assert_eq!(keys.rotate_if_due().unwrap(), None);

    NOW.store(17 * DAY_MS, Ordering::Relaxed);
    assert!(keys.rotation_due());
    assert_eq!(keys.rotate_if_due().unwrap(), Some(2));
    assert_eq!(keys.current().newest().0, 2);
    assert_eq!(
        stored_ids(dir.path()),
        vec![1, 2],
        "stored before it is used"
    );
    assert!(
        !keys.rotation_due(),
        "the age runs from the new key, not the old one"
    );
}

#[test]
fn the_bytes_sealed_since_the_last_rotation_bring_one_on() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(
        now,
        RotationPolicy {
            max_age: Duration::from_secs(u64::MAX / 2_000),
            max_bytes: 1000,
        },
    );
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let current = keys.current();
    let salt = SegmentSalt::generate().unwrap();
    let key = SegmentKey::derive(&current, current.newest().0, 0, &salt).unwrap();

    let mut body = vec![0u8; 600];
    key.seal(0, b"header", &mut body);
    assert_eq!(keys.sealed_bytes(), 600);
    assert!(!keys.rotation_due());

    let mut body = vec![0u8; 400];
    key.seal(1000, b"header", &mut body);
    assert!(keys.rotation_due());
    assert_eq!(keys.rotate_if_due().unwrap(), Some(2));
    assert_eq!(keys.sealed_bytes(), 0, "the count starts again");

    // A segment still open under the old key counts toward the new one.
    let mut body = vec![0u8; 10];
    key.seal(2000, b"header", &mut body);
    assert_eq!(keys.sealed_bytes(), 10);
}

#[test]
fn a_segment_sealed_before_a_rotation_still_opens_after_it() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let before = keys.current();
    let salt = SegmentSalt::generate().unwrap();
    let sealer = SegmentKey::derive(&before, 1, 0, &salt).unwrap();
    let mut body = b"kept under the first key".to_vec();
    sealer.seal(0, b"header", &mut body);

    keys.rotate().unwrap();

    let after = keys.current();
    assert_eq!(after.newest().0, 2);
    let opener = SegmentKey::derive(&after, 1, 0, &salt).expect("key 1 stays");
    let plain = opener.open(0, b"header", &mut body).expect("opens");
    assert_eq!(plain, b"kept under the first key");
}

#[test]
fn a_reopened_shard_holds_every_key_a_rotation_stored() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    // A sealed file under key 1 keeps it through both rotations.
    let sealed = crate::encryption::FileSeal::seal(&keys.current(), "head", b"x").unwrap();
    std::fs::write(dir.path().join("head"), sealed).unwrap();
    keys.rotate().unwrap();
    keys.rotate().unwrap();
    drop(keys);

    let reopened = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let ids: Vec<_> = reopened.current().key_ids().collect();
    assert_eq!(ids, vec![1, 2, 3]);
    assert_eq!(reopened.current().newest().0, 3);
}

#[test]
fn a_key_no_file_names_is_dropped_and_one_a_file_names_stays() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    keys.rotate().unwrap(); // 1, 2
    let named_by_2 = crate::encryption::FileSeal::seal(&keys.current(), "head", b"x").unwrap();
    std::fs::write(dir.path().join("head"), named_by_2).unwrap();
    keys.rotate().unwrap(); // 1 unnamed and older than 2: dropped; 3 added
    keys.rotate().unwrap(); // 2 named; 3 the newest before: both stay; 4 added
    assert_eq!(keys.current().key_ids().collect::<Vec<_>>(), vec![2, 3, 4]);
    assert_eq!(stored_ids(dir.path()), vec![2, 3, 4]);

    std::fs::remove_file(dir.path().join("head")).unwrap();
    assert_eq!(keys.prune().unwrap(), 2, "2 and 3 no longer named");
    assert_eq!(stored_ids(dir.path()), vec![4], "the newest always stays");
    keys.prune().unwrap();
}

#[test]
fn nothing_is_dropped_when_the_scan_is_unsure() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    keys.rotate().unwrap();
    keys.rotate().unwrap();
    std::fs::write(dir.path().join("offload.manifest"), b"segments elsewhere").unwrap();
    keys.prune().unwrap();
    keys.rotate().unwrap();
    assert_eq!(
        stored_ids(dir.path()),
        vec![2, 3, 4],
        "pruned before the manifest, not after"
    );
}

#[test]
fn every_log_of_a_shard_shares_one_handle() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let frames = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let snapshot = source.open(dir.path(), "acme").unwrap().expect("sealed");
    assert_eq!(frames, snapshot, "one handle per directory");

    frames.rotate().unwrap();
    assert_eq!(snapshot.current().newest().0, 2, "seen by every log");
    let again = source.open(dir.path(), "acme").unwrap().expect("sealed");
    assert_eq!(again, frames);
    assert_eq!(source.open_shards().len(), 1);
}

#[test]
fn a_keyring_replaced_on_disk_is_not_rotated() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let other = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let _ = source.open(other.path(), "acme").unwrap().expect("sealed");
    let theirs = Keyring::load(other.path()).unwrap().unwrap();
    theirs.store(dir.path()).unwrap();

    assert!(matches!(keys.rotate(), Err(KeyringError::Replaced)));
    assert_eq!(
        Keyring::load(dir.path()).unwrap().unwrap(),
        theirs,
        "nothing written"
    );
    assert_eq!(keys.current().newest().0, 1);
}

#[test]
fn keys_opened_for_a_copy_do_not_rotate() {
    let dir = tempdir().unwrap();
    fn now() -> u64 {
        DAY_MS
    }
    let source = source(now, days(0));
    let opened = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let copy = SegmentKeys::new((*opened.current()).clone());
    assert!(!copy.rotation_due());
    assert!(matches!(copy.rotate(), Err(KeyringError::NotRotating)));
    assert_eq!(copy.rotate_if_due().unwrap(), None);
}

#[test]
fn a_new_segment_never_waits_for_a_rotation_and_a_later_one_takes_its_key() {
    static NOW: AtomicU64 = AtomicU64::new(DAY_MS);
    fn now() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");

    NOW.store(8 * DAY_MS, Ordering::Relaxed);
    assert_eq!(
        keys.for_new_segment().newest().0,
        1,
        "sealed under the old key"
    );
    keys.settle();
    assert_eq!(stored_ids(dir.path()), vec![1, 2]);
    assert_eq!(keys.for_new_segment().newest().0, 2);
}

#[test]
fn a_failed_rotation_is_not_retried_until_the_backoff_passes() {
    static NOW: AtomicU64 = AtomicU64::new(DAY_MS);
    fn now() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let ours = Keyring::load(dir.path()).unwrap().unwrap();
    std::fs::remove_file(dir.path().join(crate::encryption::KEYRING_FILE)).unwrap();

    NOW.store(8 * DAY_MS, Ordering::Relaxed);
    keys.for_new_segment();
    keys.settle();
    assert_eq!(keys.current().newest().0, 1, "the rotation failed");

    // The keyring is back, but the next segments do not try again yet.
    ours.store(dir.path()).unwrap();
    NOW.store(8 * DAY_MS + 59_000, Ordering::Relaxed);
    keys.for_new_segment();
    keys.settle();
    assert_eq!(
        stored_ids(dir.path()),
        vec![1],
        "no retry inside the backoff"
    );

    NOW.store(8 * DAY_MS + 61_000, Ordering::Relaxed);
    keys.for_new_segment();
    keys.settle();
    assert_eq!(stored_ids(dir.path()), vec![1, 2]);
    assert_eq!(keys.current().newest().0, 2);
}

#[test]
fn logs_due_at_once_add_one_key_between_them() {
    static NOW: AtomicU64 = AtomicU64::new(DAY_MS);
    fn now() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    for round in 0..8u64 {
        NOW.store(DAY_MS + round * 10 * DAY_MS, Ordering::Relaxed);
        let dir = tempdir().unwrap();
        let source = source(now, days(7));
        let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
        NOW.store(DAY_MS + round * 10 * DAY_MS + 8 * DAY_MS, Ordering::Relaxed);

        let start = Arc::new(std::sync::Barrier::new(4));
        let added: Vec<_> = (0..4)
            .map(|_| {
                let keys = keys.clone();
                let start = Arc::clone(&start);
                std::thread::spawn(move || {
                    start.wait();
                    keys.rotate_if_due().unwrap()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .filter_map(|thread| thread.join().unwrap())
            .collect();
        assert_eq!(added, vec![2], "round {round}");
        assert_eq!(stored_ids(dir.path()), vec![1, 2], "round {round}");
    }
}

#[test]
fn opens_of_one_shard_at_once_share_one_handle() {
    fn now() -> u64 {
        DAY_MS
    }
    for round in 0..8 {
        let dir = tempdir().unwrap();
        let source = Arc::new(source(now, days(7)));
        drop(source.open(dir.path(), "acme").unwrap().expect("sealed"));

        let start = Arc::new(std::sync::Barrier::new(4));
        let opened: Vec<SegmentKeys> = (0..4)
            .map(|_| {
                let source = Arc::clone(&source);
                let dir = dir.path().to_path_buf();
                let start = Arc::clone(&start);
                std::thread::spawn(move || {
                    start.wait();
                    source.open(&dir, "acme").unwrap().expect("sealed")
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        assert!(
            opened.iter().all(|keys| *keys == opened[0]),
            "round {round}: one handle per directory"
        );
    }
}

#[test]
fn an_open_during_a_rotation_answers_the_same_handle() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = Arc::new(source(now, days(7)));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let rotating = {
        let keys = keys.clone();
        std::thread::spawn(move || {
            for _ in 0..20 {
                keys.rotate().unwrap();
            }
        })
    };
    while !rotating.is_finished() {
        let again = source.open(dir.path(), "acme").unwrap().expect("sealed");
        assert!(again == keys, "a second handle for an open shard");
    }
    rotating.join().unwrap();
    assert_eq!(keys.current().newest().0, 21);
}

#[test]
fn a_key_a_writer_still_holds_is_not_dropped_before_its_file_names_it() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    // A writer took the keys to seal a file under key 1 and has not written
    // the bytes naming it yet.
    let writing = keys.for_new_segment();
    keys.rotate().unwrap();
    assert_eq!(keys.prune().unwrap(), 0, "key 1 is about to be named");
    assert_eq!(stored_ids(dir.path()), vec![1, 2]);

    let sealed = crate::encryption::FileSeal::seal(&writing, "head", b"x").unwrap();
    std::fs::write(dir.path().join("head"), sealed).unwrap();
    drop(writing);
    assert_eq!(keys.prune().unwrap(), 0, "now a file names it");
    std::fs::remove_file(dir.path().join("head")).unwrap();
    assert_eq!(keys.prune().unwrap(), 1);
    assert_eq!(stored_ids(dir.path()), vec![2]);
}

#[test]
fn a_prune_asked_for_in_the_background_drops_unnamed_keys() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    keys.rotate().unwrap();
    keys.prune_in_background();
    keys.settle();
    assert_eq!(stored_ids(dir.path()), vec![2]);
}

#[test]
fn a_store_that_fails_after_its_rename_leaves_memory_as_the_file_is() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");

    // Steps of a state-file store: create, written, before the rename,
    // after it. The directory sync after the rename fails.
    crate::disk_log::crash_point::watch(dir.path(), Some(3));
    let failed = keys.rotate();
    crate::disk_log::crash_point::unwatch(dir.path());
    assert!(failed.is_err());

    assert_eq!(
        stored_ids(dir.path()),
        vec![1, 2],
        "the file was renamed in"
    );
    assert_eq!(keys.current().key_ids().collect::<Vec<_>>(), vec![1, 2]);
    assert_eq!(keys.current().newest().0, 2);
    let again = source.open(dir.path(), "acme").unwrap().expect("sealed");
    assert!(again == keys, "still the one handle");
    assert_eq!(keys.rotate().unwrap(), 3, "and it still rotates");
}

/// A shard opened under one tenant key, and a second key to rewrap it to.
fn opened_for_rewrap(
    dir: &std::path::Path,
) -> (SegmentKeys, Arc<HybridPrivateKey>, Arc<HybridPrivateKey>) {
    let old = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
    let new = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
    let source = KeyringSource::new("cluster-a", Arc::new(OneKey(Arc::clone(&old))) as _);
    let keys = source.open(dir, "acme").unwrap().expect("sealed");
    (keys, old, new)
}

fn file_wrapped_to(dir: &std::path::Path) -> KeyId {
    Keyring::load(dir).unwrap().unwrap().tenant_key()
}

#[test]
fn a_rewrap_whose_store_fails_after_its_rename_answers_the_key_the_file_names() {
    let dir = tempdir().unwrap();
    let (keys, _old, new) = opened_for_rewrap(dir.path());

    // The directory sync after the rename fails.
    crate::disk_log::crash_point::watch(dir.path(), Some(3));
    let failed = keys.rewrap(Arc::clone(&new));
    crate::disk_log::crash_point::unwatch(dir.path());
    assert!(failed.is_err());

    assert_eq!(file_wrapped_to(dir.path()), new.public_key().id());
    assert_eq!(keys.wrapped_to(), Some(new.public_key().id()));
    assert!(
        !keys.rewrap(Arc::clone(&new)).unwrap(),
        "nothing left to do"
    );
    assert_eq!(keys.rotate().unwrap(), 2, "and it still rotates");
    assert_eq!(file_wrapped_to(dir.path()), new.public_key().id());
}

#[cfg(unix)]
#[test]
fn a_rewrap_whose_store_and_read_back_both_fail_heals_at_the_next_update() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempdir().unwrap();
    let (keys, _old, new) = opened_for_rewrap(dir.path());

    // The new file is unreadable once renamed in, and the directory sync
    // after the rename fails, so the read-back fails too.
    let temporary = crate::state_file::temporary(dir.path(), crate::encryption::KEYRING_FILE);
    let mut step = 0;
    crate::disk_log::crash_point::probe_under(dir.path(), move || {
        if step == 2 {
            std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o000)).unwrap();
        }
        step += 1;
    });
    crate::disk_log::crash_point::watch(dir.path(), Some(3));
    let failed = keys.rewrap(Arc::clone(&new));
    crate::disk_log::crash_point::unwatch(dir.path());
    crate::disk_log::crash_point::unprobe(dir.path());
    assert!(failed.is_err());
    let file = dir.path().join(crate::encryption::KEYRING_FILE);
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(file_wrapped_to(dir.path()), new.public_key().id());

    assert!(!keys.rewrap(Arc::clone(&new)).unwrap(), "already wrapped");
    assert_eq!(keys.wrapped_to(), Some(new.public_key().id()));
    assert_eq!(
        keys.rotate().unwrap(),
        2,
        "a rotation wraps to the file's key"
    );
    keys.prune().unwrap();
    assert_eq!(keys.rotate().unwrap(), 3, "and still after a store landed");
}

#[test]
fn a_rewrap_whose_store_fails_before_its_rename_is_tried_again() {
    let dir = tempdir().unwrap();
    let (keys, old, new) = opened_for_rewrap(dir.path());

    crate::disk_log::crash_point::watch(dir.path(), Some(2));
    let failed = keys.rewrap(Arc::clone(&new));
    crate::disk_log::crash_point::unwatch(dir.path());
    assert!(failed.is_err());

    assert_eq!(file_wrapped_to(dir.path()), old.public_key().id());
    assert_eq!(keys.wrapped_to(), Some(old.public_key().id()));
    assert_eq!(keys.rotate().unwrap(), 2, "it still rotates");
    assert!(keys.rewrap(Arc::clone(&new)).unwrap());
    assert_eq!(file_wrapped_to(dir.path()), new.public_key().id());
    assert_eq!(keys.wrapped_to(), Some(new.public_key().id()));
}

#[test]
fn a_background_job_that_panics_does_not_stop_later_ones() {
    static NOW: AtomicU64 = AtomicU64::new(DAY_MS);
    fn now() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let running = |keys: &SegmentKeys| {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let rotator = keys.0.rotator.as_ref().unwrap();
        while rotator.running.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        rotator.running.load(Ordering::Acquire)
    };

    NOW.store(8 * DAY_MS, Ordering::Relaxed);
    crate::disk_log::crash_point::probe_under(dir.path(), || panic!("a fault in the store"));
    keys.for_new_segment();
    assert!(!running(&keys), "the panic left the job marked running");
    crate::disk_log::crash_point::unprobe(dir.path());

    keys.for_new_segment();
    keys.settle();
    assert_eq!(keys.current().newest().0, 2);
}

#[test]
fn a_prune_alone_drops_keys_and_adds_none_while_a_rotation_is_due() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    let source = source(
        now,
        RotationPolicy {
            max_age: Duration::from_secs(u64::MAX / 2_000),
            max_bytes: 1,
        },
    );
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    keys.rotate().unwrap();
    // Bytes sealed under key 2 make a rotation due, but no new segment has
    // asked for one.
    let current = keys.current();
    let salt = SegmentSalt::generate().unwrap();
    let key = SegmentKey::derive(&current, current.newest().0, 0, &salt).unwrap();
    let mut body = vec![0u8; 10];
    key.seal(0, b"header", &mut body);
    assert!(keys.rotation_due());

    keys.prune_in_background();
    keys.settle();
    assert_eq!(
        stored_ids(dir.path()),
        vec![2],
        "key 1 went and none was added"
    );
    assert_eq!(keys.current().newest().0, 2);

    // The next segment asks for the rotation that is due.
    keys.for_new_segment();
    keys.settle();
    assert_eq!(stored_ids(dir.path()), vec![2, 3]);
}

#[test]
fn a_prune_asked_for_during_a_rotation_is_not_lost() {
    static NOW: AtomicU64 = AtomicU64::new(DAY_MS);
    fn now() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let head = dir.path().join("head");
    let sealed = crate::encryption::FileSeal::seal(&keys.current(), "head", b"x").unwrap();
    std::fs::write(&head, sealed).unwrap();

    // While the rotation stores its keyring, after its scan saw key 1 named,
    // the last file under key 1 goes and a purge asks for a prune.
    NOW.store(8 * DAY_MS, Ordering::Relaxed);
    let asked = keys.clone();
    let mut once = Some(head);
    crate::disk_log::crash_point::probe_under(dir.path(), move || {
        if let Some(head) = once.take() {
            std::fs::remove_file(head).unwrap();
            asked.prune_in_background();
        }
    });
    keys.for_new_segment();
    keys.settle();
    crate::disk_log::crash_point::unprobe(dir.path());

    assert_eq!(keys.current().newest().0, 2, "the rotation ran");
    assert_eq!(
        stored_ids(dir.path()),
        vec![2],
        "the prune asked for ran after it"
    );
}

#[test]
fn a_rotation_counts_the_plaintext_segments_again() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    for base in [0u64, 2] {
        let header = crate::segment::format::SegmentHeader::new(base, 1).encode();
        std::fs::write(dir.path().join(format!("{base:020}.log")), header).unwrap();
    }
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    crate::encryption::plaintext::settle();
    assert_eq!(crate::encryption::plaintext::count_of(dir.path()), Some(2));

    std::fs::remove_file(dir.path().join(format!("{:020}.log", 0))).unwrap();
    keys.rotate().unwrap();
    crate::encryption::plaintext::settle();
    assert_eq!(
        crate::encryption::plaintext::count_of(dir.path()),
        Some(1),
        "a rotation prunes, and a prune counts again"
    );
}

#[test]
fn a_prune_that_fails_still_counts_the_plaintext_segments_again() {
    fn now() -> u64 {
        DAY_MS
    }
    let dir = tempdir().unwrap();
    for base in [0u64, 2] {
        let header = crate::segment::format::SegmentHeader::new(base, 1).encode();
        std::fs::write(dir.path().join(format!("{base:020}.log")), header).unwrap();
    }
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    crate::encryption::plaintext::settle();
    assert_eq!(crate::encryption::plaintext::count_of(dir.path()), Some(2));

    std::fs::remove_file(dir.path().join(format!("{:020}.log", 0))).unwrap();
    // The keyring gone from disk: the prune fails before its scan.
    std::fs::remove_file(dir.path().join(crate::encryption::KEYRING_FILE)).unwrap();
    assert!(keys.prune().is_err());
    crate::encryption::plaintext::settle();
    assert_eq!(crate::encryption::plaintext::count_of(dir.path()), Some(1));
}

#[test]
fn requests_that_land_while_a_job_panics_are_dropped_not_left_pending() {
    static NOW: AtomicU64 = AtomicU64::new(DAY_MS);
    fn now() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(7));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");

    NOW.store(8 * DAY_MS, Ordering::Relaxed);
    let during = keys.clone();
    crate::disk_log::crash_point::probe_under(dir.path(), move || {
        // Asked for while the job runs, so no new thread starts for them.
        during.for_new_segment();
        during.prune_in_background();
        panic!("a fault in the store");
    });
    keys.for_new_segment();
    let (done, settled) = std::sync::mpsc::channel();
    let waiting = keys.clone();
    std::thread::spawn(move || {
        waiting.settle();
        let _ = done.send(());
    });
    let outcome = settled.recv_timeout(Duration::from_secs(5));
    crate::disk_log::crash_point::unprobe(dir.path());
    assert!(
        outcome.is_ok(),
        "a request left pending with no job to serve it"
    );
    let rotator = keys.0.rotator.as_ref().unwrap();
    assert!(!rotator.rotation_asked.load(Ordering::Acquire));
}

#[test]
fn a_rotation_asked_for_during_a_backoff_waits_for_it_to_pass() {
    static NOW: AtomicU64 = AtomicU64::new(8 * DAY_MS);
    fn now() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    let dir = tempdir().unwrap();
    let source = source(now, days(1));
    let keys = source.open(dir.path(), "acme").unwrap().expect("sealed");
    let rotator = keys.0.rotator.as_ref().unwrap();
    // A request that raced a failure: asked, then the backoff began.
    rotator.rotation_asked.store(true, Ordering::Release);
    rotator.retry_at_ms.store(9 * DAY_MS, Ordering::Release);

    NOW.store(8 * DAY_MS + 1, Ordering::Relaxed);
    keys.prune_in_background();
    keys.settle();
    assert!(
        rotator.rotation_asked.load(Ordering::Acquire),
        "kept for after the backoff"
    );
    assert_eq!(keys.current().newest().0, 1);

    NOW.store(9 * DAY_MS, Ordering::Relaxed);
    keys.prune_in_background();
    keys.settle();
    assert_eq!(
        keys.current().newest().0,
        2,
        "served once the backoff passed"
    );
}
