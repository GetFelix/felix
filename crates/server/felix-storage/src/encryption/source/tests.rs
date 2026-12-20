use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use felix_keys::{HybridPrivateKey, KeyId};
use parking_lot::Mutex;
use tempfile::tempdir;

use super::*;
use crate::encryption::{KEYRING_FILE, Keyring, KeyringError};

/// Tenant keys held in memory: a current key per tenant and every key ever
/// current, by id.
#[derive(Default)]
struct Held {
    current: Mutex<HashMap<String, Arc<HybridPrivateKey>>>,
    all: Mutex<HashMap<(String, KeyId), Arc<HybridPrivateKey>>>,
    unknown: Mutex<std::collections::HashSet<String>>,
    rewraps_failed: Mutex<Vec<String>>,
    /// Tenants no control-plane answer has applied for, as after a start
    /// from the key copy.
    unanswered: Mutex<std::collections::HashSet<String>>,
    asked: Mutex<Vec<String>>,
}

impl Held {
    fn rotate(&self, tenant: &str) -> Arc<HybridPrivateKey> {
        let key = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
        self.current.lock().insert(tenant.into(), Arc::clone(&key));
        self.all
            .lock()
            .insert((tenant.into(), key.public_key().id()), Arc::clone(&key));
        key
    }

    fn forget(&self, tenant: &str, id: KeyId) {
        self.all.lock().remove(&(tenant.to_string(), id));
    }

    fn stop_encrypting(&self, tenant: &str) {
        self.current.lock().remove(tenant);
    }
}

impl TenantKeys for Held {
    fn status(&self, tenant: &str) -> TenantStatus {
        if self.unknown.lock().contains(tenant) {
            return TenantStatus::Unknown;
        }
        match self.current(tenant) {
            Some(key) => TenantStatus::Encrypts(key),
            None => TenantStatus::Plaintext,
        }
    }

    fn current(&self, tenant: &str) -> Option<Arc<HybridPrivateKey>> {
        self.current.lock().get(tenant).cloned()
    }

    fn by_id(&self, tenant: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>> {
        self.all.lock().get(&(tenant.to_string(), id)).cloned()
    }

    fn rewrap_failed(&self, tenant: &str) {
        self.rewraps_failed.lock().push(tenant.to_owned());
    }

    fn tenant_of(&self, id: KeyId) -> Option<String> {
        self.all
            .lock()
            .keys()
            .find(|(_, kid)| *kid == id)
            .map(|(tenant, _)| tenant.clone())
    }

    fn answered(&self, tenant: &str) -> bool {
        !self.unanswered.lock().contains(tenant)
    }

    fn unanswered(&self, tenant: &str) {
        self.asked.lock().push(tenant.to_owned());
    }
}

fn source(held: &Arc<Held>) -> KeyringSource {
    KeyringSource::new("cluster-a", Arc::clone(held) as Arc<dyn TenantKeys>)
}

fn same(a: &SegmentKeys, b: &SegmentKeys) -> bool {
    let (a, b) = (a.current(), b.current());
    a.id() == b.id()
        && a.key_ids().eq(b.key_ids())
        && a.key_ids()
            .all(|id| a.get(id).unwrap().expose() == b.get(id).unwrap().expose())
}

#[test]
fn a_shard_of_an_encrypted_tenant_gets_a_stored_keyring_that_reopens() {
    let held = Arc::new(Held::default());
    let tenant_key = held.rotate("t1");
    let root = tempdir().unwrap();
    let dir = root.path().join("not-yet-made");
    let source = source(&held);

    let made = source.open(&dir, "t1").unwrap().expect("a keyring");
    let stored = Keyring::load(&dir)
        .unwrap()
        .expect("stored before open returns");
    assert_eq!(stored.id(), made.id());
    assert_eq!(stored.tenant_key(), tenant_key.public_key().id());

    let reopened = source.open(&dir, "t1").unwrap().expect("a keyring");
    assert!(same(&made, &reopened));
}

#[test]
fn a_tenant_without_a_key_stays_plaintext_and_writes_nothing() {
    let held = Arc::new(Held::default());
    let root = tempdir().unwrap();
    let dir = root.path().join("shard");
    assert!(source(&held).open(&dir, "t1").unwrap().is_none());
    assert!(!dir.exists());
    assert!(!source(&held).encrypts("t1"));
}

#[test]
fn a_keyring_wrapped_before_a_rotation_still_opens() {
    let held = Arc::new(Held::default());
    held.rotate("t1");
    let dir = tempdir().unwrap();
    let source = source(&held);
    let made = source.open(dir.path(), "t1").unwrap().unwrap();

    held.rotate("t1");
    let reopened = source.open(dir.path(), "t1").unwrap().unwrap();
    assert!(same(&made, &reopened), "the keyring keeps its keys");
}

#[test]
fn a_keyring_stays_readable_after_its_tenant_stops_encrypting() {
    let held = Arc::new(Held::default());
    held.rotate("t1");
    let dir = tempdir().unwrap();
    let source = source(&held);
    let made = source.open(dir.path(), "t1").unwrap().unwrap();

    held.stop_encrypting("t1");
    assert!(!source.encrypts("t1"));
    let reopened = source.open(dir.path(), "t1").unwrap().unwrap();
    assert!(same(&made, &reopened), "sealed segments must still read");
}

#[test]
fn a_keyring_whose_tenant_key_is_gone_is_refused() {
    let held = Arc::new(Held::default());
    let old = held.rotate("t1");
    let dir = tempdir().unwrap();
    let source = source(&held);
    source.open(dir.path(), "t1").unwrap().unwrap();

    held.rotate("t1");
    held.forget("t1", old.public_key().id());
    let err = source.open(dir.path(), "t1").unwrap_err();
    assert!(
        matches!(err, KeyringError::MissingTenantKey(id) if id == old.public_key().id()),
        "{err}"
    );
    assert!(
        dir.path().join(KEYRING_FILE).exists(),
        "the keyring is never replaced"
    );
}

/// Two tenants sharing one key still get keyrings bound to their own scope,
/// so a keyring copied into the other tenant's shard does not open there.
#[test]
fn a_keyring_copied_to_another_tenants_shard_does_not_open() {
    let held = Arc::new(Held::default());
    let key = held.rotate("t1");
    held.current.lock().insert("t2".into(), Arc::clone(&key));
    held.all
        .lock()
        .insert(("t2".into(), key.public_key().id()), Arc::clone(&key));
    let from = tempdir().unwrap();
    let to = tempdir().unwrap();
    let source = source(&held);
    source.open(from.path(), "t1").unwrap().unwrap();
    std::fs::copy(from.path().join(KEYRING_FILE), to.path().join(KEYRING_FILE)).unwrap();

    let err = source.open(to.path(), "t2").unwrap_err();
    assert!(matches!(err, KeyringError::Keys(_)), "{err}");
}

#[test]
fn a_keyring_copied_to_another_cluster_does_not_open() {
    let held = Arc::new(Held::default());
    held.rotate("t1");
    let dir = tempdir().unwrap();
    source(&held).open(dir.path(), "t1").unwrap().unwrap();

    let other = KeyringSource::new("cluster-b", Arc::clone(&held) as Arc<dyn TenantKeys>);
    assert!(matches!(
        other.open(dir.path(), "t1"),
        Err(KeyringError::Keys(_))
    ));
}

#[test]
fn scopes_with_the_same_bytes_split_differently_differ() {
    assert_ne!(scope("ab", "c"), scope("a", "bc"));
    assert_eq!(
        scope("c1", "t1"),
        [&2u32.to_be_bytes()[..], b"c1", b"t1"].concat()
    );
}

#[test]
fn an_unknown_tenant_without_a_keyring_is_refused_and_writes_nothing() {
    let held = Arc::new(Held::default());
    held.unknown.lock().insert("t1".into());
    let root = tempdir().unwrap();
    let dir = root.path().join("shard");
    let err = source(&held).open(&dir, "t1").unwrap_err();
    assert!(
        matches!(&err, KeyringError::UnknownTenantKey(t) if t == "t1"),
        "{err}"
    );
    assert!(!dir.exists(), "nothing is created for a refused open");
    assert!(!source(&held).encrypts("t1"));
}

/// A start from the key copy holds K1 as current; the control plane, once
/// it answers, says K2. Until then no keyring is made or rewrapped, and
/// one already on disk still opens.
#[test]
fn no_keyring_is_made_or_rewrapped_before_an_answer_applies() {
    let held = Arc::new(Held::default());
    let k1 = held.rotate("t1").public_key().id();
    let root = tempdir().unwrap();
    let existing = root.path().join("existing");
    let source = source(&held);
    drop(source.open(&existing, "t1").unwrap().unwrap());

    held.unanswered.lock().insert("t1".into());
    let k2 = held.rotate("t1").public_key().id();
    let fresh = root.path().join("fresh");
    let err = source.open(&fresh, "t1").unwrap_err();
    assert!(
        matches!(&err, KeyringError::Unanswered(t) if t == "t1"),
        "{err}"
    );
    assert!(!fresh.exists(), "nothing is written for a refused open");
    assert_eq!(*held.asked.lock(), ["t1"]);

    // The existing keyring opens, and nothing moves it yet.
    let open = source.open(&existing, "t1").unwrap().unwrap();
    assert_eq!(source.rewrap_open_shards(), Rewrapped::default());
    drop(open);
    let done = source.rewrap_at_rest(&[root.path().to_path_buf()], Duration::ZERO, &|| false);
    assert_eq!(done.rewrapped, 0);
    assert_eq!(Keyring::load(&existing).unwrap().unwrap().tenant_key(), k1);

    // The answer applies: a new keyring is made under K2, and the old one
    // moves to it.
    held.unanswered.lock().clear();
    drop(source.open(&fresh, "t1").unwrap().unwrap());
    assert_eq!(Keyring::load(&fresh).unwrap().unwrap().tenant_key(), k2);
    let done = source.rewrap_at_rest(&[root.path().to_path_buf()], Duration::ZERO, &|| false);
    assert_eq!(done.rewrapped, 1);
    assert_eq!(Keyring::load(&existing).unwrap().unwrap().tenant_key(), k2);
}

#[test]
fn a_refused_open_is_told_apart_from_an_io_fault() {
    use crate::log::LogConfig;

    let held = Arc::new(Held::default());
    held.unknown.lock().insert("t1".into());
    let config = || LogConfig {
        keyrings: Some(Keyrings::new(source(&held))),
        ..LogConfig::default()
    };
    let root = tempdir().unwrap();
    let dir = root.path().join("shard");

    let refused = config().for_shard(&dir, "t1").unwrap_err();
    let crate::error::StorageError::Io(refused) = refused else {
        panic!("{refused}");
    };
    assert!(matches!(
        refused_keyring(&refused),
        Some(KeyringError::UnknownTenantKey(_))
    ));
    assert!(!dir.exists());

    // A plain I/O fault carries no keyring error.
    assert!(refused_keyring(&io::Error::other("disk")).is_none());
}

/// The Raft restore path opens through `keyed_in_as`; a refused keyring must
/// still be recognizable there.
#[cfg(feature = "raft")]
#[test]
fn a_refused_raft_open_stays_recognizable() {
    use crate::log::LogConfig;

    let held = Arc::new(Held::default());
    held.unknown.lock().insert("t1".into());
    let config = LogConfig {
        keyrings: Some(Keyrings::new(source(&held))),
        tenant: Some(Arc::from("t1")),
        ..LogConfig::default()
    };
    let root = tempdir().unwrap();
    let dir = root.path().join("shard");

    let status = config.tenant_status();
    let refused = config.keyed_in_as(&dir, status).unwrap_err();
    assert!(matches!(
        refused_keyring(&refused),
        Some(KeyringError::UnknownTenantKey(_))
    ));
    assert!(crate::error::StorageError::Io(refused).key_unavailable());
}

fn data_keys_equal(a: &crate::encryption::OpenKeyring, b: &crate::encryption::OpenKeyring) -> bool {
    a.id() == b.id()
        && a.key_ids().eq(b.key_ids())
        && a.key_ids()
            .all(|id| a.get(id).unwrap().expose() == b.get(id).unwrap().expose())
}

#[test]
fn a_tenant_key_rotation_rewraps_open_keyrings_and_keeps_their_data_keys() {
    let held = Arc::new(Held::default());
    let old = held.rotate("t1");
    let dir = tempdir().unwrap();
    let source = source(&held);
    let keys = source.open(dir.path(), "t1").unwrap().unwrap();
    let data_keys = keys.current();
    assert!(source.wrapped_to_older_keys().is_empty());

    let new = held.rotate("t1");
    let older = source.wrapped_to_older_keys();
    assert_eq!(
        older.into_iter().collect::<Vec<_>>(),
        vec![(("t1".to_string(), old.public_key().id().to_string()), 1)]
    );
    assert_eq!(
        source.rewrap_open_shards(),
        Rewrapped {
            rewrapped: 1,
            failed: 0
        }
    );
    let stored = Keyring::load(dir.path()).unwrap().unwrap();
    assert_eq!(stored.tenant_key(), new.public_key().id());
    assert_eq!(keys.wrapped_to(), Some(new.public_key().id()));
    assert!(source.wrapped_to_older_keys().is_empty());
    assert!(
        data_keys_equal(&data_keys, &keys.current()),
        "no data key changes"
    );
    assert_eq!(source.rewrap_open_shards(), Rewrapped::default());

    // The old tenant key can go: the keyring opens under the new one alone.
    held.forget("t1", old.public_key().id());
    drop(keys);
    let reopened = source.open(dir.path(), "t1").unwrap().unwrap();
    assert!(data_keys_equal(&data_keys, &reopened.current()));
    // A rotation after the rewrap wraps the new data key to the new key.
    reopened.rotate().unwrap();
    drop(reopened);
    let again = source.open(dir.path(), "t1").unwrap().unwrap();
    assert_eq!(again.current().key_ids().count(), 2);
}

#[test]
fn a_keyring_wrapped_to_an_older_tenant_key_is_rewrapped_as_it_opens() {
    let held = Arc::new(Held::default());
    held.rotate("t1");
    let dir = tempdir().unwrap();
    let source = source(&held);
    let made = source.open(dir.path(), "t1").unwrap().unwrap();
    let data_keys = made.current();
    drop(made);

    let new = held.rotate("t1");
    let reopened = source.open(dir.path(), "t1").unwrap().unwrap();
    let stored = Keyring::load(dir.path()).unwrap().unwrap();
    assert_eq!(stored.tenant_key(), new.public_key().id());
    assert!(data_keys_equal(&data_keys, &reopened.current()));
    assert!(held.rewraps_failed.lock().is_empty());
}

#[cfg(unix)]
#[test]
fn a_shard_that_opens_but_cannot_be_rewrapped_is_reported() {
    use std::os::unix::fs::PermissionsExt;
    let held = Arc::new(Held::default());
    let old = held.rotate("t1");
    let dir = tempdir().unwrap();
    let source = source(&held);
    drop(source.open(dir.path(), "t1").unwrap().unwrap());

    held.rotate("t1");
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
    let opened = source.open(dir.path(), "t1");
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    let keys = opened.unwrap().expect("the shard opens on its older key");
    assert_eq!(keys.wrapped_to(), Some(old.public_key().id()));
    assert_eq!(*held.rewraps_failed.lock(), ["t1"]);
}

/// A source pinned while its tenant encrypted keeps only that: a keyring it
/// makes after a rotation is wrapped to the key current at its store.
#[test]
fn a_pinned_source_wraps_a_new_keyring_to_the_live_current_key() {
    let held = Arc::new(Held::default());
    held.rotate("t1");
    let root = tempdir().unwrap();
    let source = source(&held);
    let pinned = source.pinned("t1");
    let current = held.rotate("t1");

    let made = pinned.open(&root.path().join("a"), "t1").unwrap().unwrap();
    assert_eq!(made.wrapped_to(), Some(current.public_key().id()));
    let stored = Keyring::load(&root.path().join("a")).unwrap().unwrap();
    assert_eq!(stored.tenant_key(), current.public_key().id());
}

/// A pin that says the tenant encrypts, while the live status gives no key,
/// refuses the open and writes nothing: never a keyring under a stale key,
/// never plaintext.
#[test]
fn a_pinned_source_whose_tenant_no_longer_gives_a_key_is_refused() {
    let held = Arc::new(Held::default());
    held.rotate("t1");
    let root = tempdir().unwrap();
    let source = source(&held);
    let pinned = source.pinned("t1");
    assert!(pinned.encrypts("t1"));
    let dir = root.path().join("a");

    held.unknown.lock().insert("t1".into());
    let refused = pinned.open(&dir, "t1").unwrap_err();
    assert!(
        matches!(refused, KeyringError::UnknownTenantKey(_)),
        "{refused}"
    );
    held.unknown.lock().clear();
    held.stop_encrypting("t1");
    let refused = pinned.open(&dir, "t1").unwrap_err();
    assert!(
        matches!(refused, KeyringError::UnknownTenantKey(_)),
        "{refused}"
    );
    assert!(Keyring::load(&dir).unwrap().is_none());
    // The pin still decides the marker: the tenant encrypts.
    assert!(pinned.encrypts("t1"));
}
