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
    assert_eq!(keys.prune().unwrap(), 0);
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
    assert_eq!(keys.prune().unwrap(), 0);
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
