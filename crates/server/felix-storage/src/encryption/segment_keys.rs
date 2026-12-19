//! The keyring a shard's logs seal under while the shard is open, and the
//! rotation of its newest data key.
//!
//! A log takes [`SegmentKeys::current`] each time it makes a segment or
//! reads one, so a key added by a rotation is used by the next segment the
//! log makes and every later read finds it. Keys are only ever added here:
//! a segment made under an older key still opens, because the older key
//! stays until the segment is gone (see "Rotation and re-encryption" in
//! `docs/encryption-at-rest-design.md`).
//!
//! A rotation stores the keyring with the new key, synced, before the key is
//! published, so no segment names a key that is not on disk.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use felix_keys::HybridPrivateKey;
use parking_lot::{Mutex, RwLock};

use super::keyring::{DataKeyId, Keyring, KeyringError, KeyringId, OpenKeyring};

/// When a shard's newest data key is replaced by a fresh one. Whichever
/// comes first: the key's age, or the bytes sealed under the shard's keys
/// since the last rotation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RotationPolicy {
    /// The newest key's age at which the next segment gets a new key.
    pub max_age: Duration,
    /// The bytes sealed since the last rotation at which the next segment
    /// gets a new key. Counted in memory, so a restart starts the count
    /// again; `max_age` still bounds every key.
    pub max_bytes: u64,
}

impl Default for RotationPolicy {
    fn default() -> Self {
        Self {
            max_age: Duration::from_secs(7 * 24 * 60 * 60),
            max_bytes: 256 << 30,
        }
    }
}

/// The keyring a log seals its segments under, shared by its shard. Two are
/// equal only when they are the same keyring handle.
#[derive(Clone)]
pub struct SegmentKeys(Arc<Shared>);

struct Shared {
    id: KeyringId,
    current: RwLock<Arc<OpenKeyring>>,
    /// When the newest key was made, in milliseconds since the epoch.
    newest_created_ms: AtomicU64,
    /// Bytes sealed under this keyring since it opened or last rotated.
    sealed_bytes: Arc<AtomicU64>,
    rotator: Option<Rotator>,
}

impl Drop for Shared {
    fn drop(&mut self) {
        if let Some(rotator) = &self.rotator {
            super::plaintext::closed(&rotator.dir);
        }
    }
}

/// What a rotation needs to add a key and store it.
struct Rotator {
    dir: PathBuf,
    scope: Vec<u8>,
    /// The tenant the shard belongs to.
    tenant_name: String,
    /// The tenant key the keyring is wrapped to.
    tenant: RwLock<Arc<HybridPrivateKey>>,
    policy: RotationPolicy,
    now_ms: fn() -> u64,
    /// One rotation at a time.
    lock: Mutex<()>,
}

impl SegmentKeys {
    /// Keys that never rotate, for a copy or a test.
    pub fn new(keys: OpenKeyring) -> Self {
        Self::with(keys, 0, None)
    }

    /// Keys for the shard of `tenant_name` in `dir`, opened from `stored`
    /// with `tenant`, whose newest key rotates under `policy`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rotating(
        keys: OpenKeyring,
        stored: &Keyring,
        dir: PathBuf,
        scope: Vec<u8>,
        tenant_name: String,
        tenant: Arc<HybridPrivateKey>,
        policy: RotationPolicy,
        now_ms: fn() -> u64,
    ) -> Self {
        super::plaintext::opened(&dir);
        Self::with(
            keys,
            stored.newest_created_ms(),
            Some(Rotator {
                dir,
                scope,
                tenant_name,
                tenant: RwLock::new(tenant),
                policy,
                now_ms,
                lock: Mutex::new(()),
            }),
        )
    }

    fn with(keys: OpenKeyring, newest_created_ms: u64, rotator: Option<Rotator>) -> Self {
        let sealed_bytes = keys.sealed_counter();
        Self(Arc::new(Shared {
            id: keys.id(),
            current: RwLock::new(Arc::new(keys)),
            newest_created_ms: AtomicU64::new(newest_created_ms),
            sealed_bytes,
            rotator,
        }))
    }

    /// A handle that does not keep these keys open, for a registry.
    pub(crate) fn downgrade(&self) -> WeakSegmentKeys {
        WeakSegmentKeys(Arc::downgrade(&self.0))
    }

    /// The keyring's id, which never changes.
    pub fn id(&self) -> KeyringId {
        self.0.id
    }

    /// The keys as they are now. Hold it for one segment or one file, and
    /// take it again for the next.
    pub fn current(&self) -> Arc<OpenKeyring> {
        Arc::clone(&self.0.current.read())
    }

    /// The bytes sealed under these keys since they opened or last rotated.
    pub fn sealed_bytes(&self) -> u64 {
        self.0.sealed_bytes.load(Ordering::Relaxed)
    }

    /// Whether the newest key is due to be replaced under the policy.
    pub fn rotation_due(&self) -> bool {
        let Some(rotator) = &self.0.rotator else {
            return false;
        };
        let now = (rotator.now_ms)();
        let made = self.0.newest_created_ms.load(Ordering::Relaxed);
        let max_age_ms = u64::try_from(rotator.policy.max_age.as_millis()).unwrap_or(u64::MAX);
        now.saturating_sub(made) >= max_age_ms || self.sealed_bytes() >= rotator.policy.max_bytes
    }

    /// Add a fresh key when one is due, for the log about to make a segment.
    /// `None` when none was due or these keys do not rotate.
    pub fn rotate_if_due(&self) -> Result<Option<DataKeyId>, KeyringError> {
        if !self.rotation_due() {
            return Ok(None);
        }
        self.rotate().map(Some)
    }

    /// Add a fresh data key and make it the newest, now, dropping first the
    /// older keys no file names any more. The keyring is read again from
    /// disk under the lock and changed there, so a key another handle stored
    /// is kept. Refused when these keys do not rotate or the keyring on disk
    /// is not this one.
    pub fn rotate(&self) -> Result<DataKeyId, KeyringError> {
        self.update(|rotator, stored, open, newest| {
            prune_unnamed(rotator, stored, open, newest)?;
            let now = (rotator.now_ms)();
            let tenant = Arc::clone(&rotator.tenant.read());
            let id = stored.add_key(open, &rotator.scope, tenant.public_key(), now)?;
            Ok((id, Some(now)))
        })
    }

    /// The tenant these keys belong to, for keys that rotate.
    pub fn tenant(&self) -> Option<&str> {
        self.0.rotator.as_ref().map(|r| r.tenant_name.as_str())
    }

    /// The id of the tenant key the keyring is wrapped to, for keys that
    /// rotate.
    pub fn wrapped_to(&self) -> Option<felix_keys::KeyId> {
        self.0
            .rotator
            .as_ref()
            .map(|r| r.tenant.read().public_key().id())
    }

    /// Wrap the keyring's data keys to `tenant` instead, for a tenant key
    /// rotation, and store it. The data keys and the keyring's id stay, so
    /// every segment still opens and no data is rewritten. Answers whether
    /// anything changed: nothing does when the keyring is already wrapped
    /// to `tenant`.
    pub fn rewrap(&self, tenant: Arc<HybridPrivateKey>) -> Result<bool, KeyringError> {
        self.update(|rotator, stored, open, _| {
            if stored.tenant_key() == tenant.public_key().id() {
                return Ok((false, None));
            }
            *stored = stored.rewrap(open, &rotator.scope, tenant.public_key())?;
            *rotator.tenant.write() = tenant;
            Ok((true, None))
        })
    }

    /// Drop the keys older than the newest that no segment or sealed file
    /// names any more, in the shard's directory or its kept copies. Answers
    /// how many were dropped: none when the scan could not be sure.
    pub fn prune(&self) -> Result<usize, KeyringError> {
        let pruned = self.update(|rotator, stored, open, newest| {
            Ok((prune_unnamed(rotator, stored, open, newest)?, None))
        });
        if let Some(rotator) = &self.0.rotator {
            super::plaintext::measure_later(&rotator.dir);
        }
        pruned
    }

    /// Change the keyring under the rotation lock: read it again from disk,
    /// check it is still this keyring with every key held here, apply
    /// `change`, store it synced, then publish it. `change` answers its
    /// result and, when it added a key, when.
    fn update<T>(
        &self,
        change: impl FnOnce(
            &Rotator,
            &mut Keyring,
            &mut OpenKeyring,
            DataKeyId,
        ) -> Result<(T, Option<u64>), KeyringError>,
    ) -> Result<T, KeyringError> {
        let Some(rotator) = &self.0.rotator else {
            return Err(KeyringError::NotRotating);
        };
        let _one = rotator.lock.lock();
        let mut stored = Keyring::load(&rotator.dir)?.ok_or(KeyringError::Replaced)?;
        if stored.id() != self.0.id {
            return Err(KeyringError::Replaced);
        }
        let tenant = Arc::clone(&rotator.tenant.read());
        let mut open = stored.open(&rotator.scope, &tenant)?;
        // The file must still hold every key a segment may name.
        let current = self.current();
        if current.key_ids().any(|id| open.get(id).is_none()) {
            return Err(KeyringError::Replaced);
        }
        let before = stored.clone();
        let newest = open.newest().0;
        let (out, added_at) = change(rotator, &mut stored, &mut open, newest)?;
        if stored != before
            && let Err(err) = stored.store(&rotator.dir)
        {
            // The file still wraps to the key it named: a rewrap's new
            // tenant key must not open it next time.
            *rotator.tenant.write() = tenant;
            return Err(err);
        }
        open.share_sealed_counter(&self.0.sealed_bytes);
        *self.0.current.write() = Arc::new(open);
        if let Some(at) = added_at {
            self.0.newest_created_ms.store(at, Ordering::Relaxed);
            self.0.sealed_bytes.store(0, Ordering::Relaxed);
        }
        Ok(out)
    }
}

/// Remove from `stored` and `open` every key older than `newest` that no
/// file names. A log making a segment now seals under `newest` or a later
/// key, so those stay whatever the scan saw.
fn prune_unnamed(
    rotator: &Rotator,
    stored: &mut Keyring,
    open: &mut OpenKeyring,
    newest: DataKeyId,
) -> Result<usize, KeyringError> {
    let named = match super::named::named_keys(&rotator.dir)? {
        super::named::Named::Exactly(named) => named,
        super::named::Named::Unsure(why) => {
            tracing::debug!(dir = %rotator.dir.display(), %why, "kept every data key");
            return Ok(0);
        }
    };
    let unnamed: Vec<DataKeyId> = stored
        .key_ids()
        .filter(|id| *id < newest && !named.contains(id))
        .collect();
    for id in &unnamed {
        stored.remove_key(open, *id)?;
    }
    Ok(unnamed.len())
}

/// [`SegmentKeys`] that do not keep the keyring open.
pub(crate) struct WeakSegmentKeys(std::sync::Weak<Shared>);

impl WeakSegmentKeys {
    /// The keys, while some log still holds them.
    pub(crate) fn upgrade(&self) -> Option<SegmentKeys> {
        self.0.upgrade().map(SegmentKeys)
    }
}

impl std::fmt::Debug for SegmentKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.current().fmt(f)
    }
}

impl PartialEq for SegmentKeys {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for SegmentKeys {}

#[cfg(test)]
mod tests;
