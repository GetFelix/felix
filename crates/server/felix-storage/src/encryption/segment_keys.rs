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
//! published, so no segment names a key that is not on disk. It runs on a
//! thread of its own: a log making a segment only starts one, so the file
//! and directory syncs never sit on the append path.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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

/// What a rotation needs to add a key and store it.
struct Rotator {
    dir: PathBuf,
    scope: Vec<u8>,
    /// The tenant key the keyring is wrapped to.
    tenant: Arc<HybridPrivateKey>,
    policy: RotationPolicy,
    now_ms: fn() -> u64,
    /// One rotation at a time. The open registry also takes it, to compare
    /// the file with the keys in memory while neither can change.
    lock: Mutex<()>,
    /// A background rotation has been started and has not finished.
    running: AtomicBool,
    /// No background rotation starts before this time, in milliseconds
    /// since the epoch. Set after one fails, so a broken keyring is not
    /// retried on every segment.
    retry_at_ms: AtomicU64,
}

/// How long after a failed background rotation the next may start.
const RETRY_AFTER_FAILURE: Duration = Duration::from_secs(60);

impl SegmentKeys {
    /// Keys that never rotate, for a copy or a test.
    pub fn new(keys: OpenKeyring) -> Self {
        Self::with(keys, 0, None)
    }

    /// Keys for the shard in `dir`, opened from `stored` with `tenant`, whose
    /// newest key rotates under `policy`.
    pub(crate) fn rotating(
        keys: OpenKeyring,
        stored: &Keyring,
        dir: PathBuf,
        scope: Vec<u8>,
        tenant: Arc<HybridPrivateKey>,
        policy: RotationPolicy,
        now_ms: fn() -> u64,
    ) -> Self {
        Self::with(
            keys,
            stored.newest_created_ms(),
            Some(Rotator {
                dir,
                scope,
                tenant,
                policy,
                now_ms,
                lock: Mutex::new(()),
                running: AtomicBool::new(false),
                retry_at_ms: AtomicU64::new(0),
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

    /// The keys a new segment is sealed under: the current ones. When a
    /// rotation is due this also starts one in the background, and a later
    /// segment gets the new key. Never waits on the keyring file.
    pub fn for_new_segment(&self) -> Arc<OpenKeyring> {
        self.start_rotation_if_due();
        self.current()
    }

    fn start_rotation_if_due(&self) {
        let Some(rotator) = &self.0.rotator else {
            return;
        };
        if !self.rotation_due()
            || (rotator.now_ms)() < rotator.retry_at_ms.load(Ordering::Relaxed)
            || rotator.running.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let keys = self.clone();
        let spawned = std::thread::Builder::new()
            .name("keyring-rotate".to_owned())
            .spawn(move || keys.rotate_in_background());
        if let Err(err) = spawned {
            rotator.running.store(false, Ordering::Release);
            self.failed(rotator, &KeyringError::Io(err));
        }
    }

    fn rotate_in_background(&self) {
        let Some(rotator) = &self.0.rotator else {
            return;
        };
        let _running = Running(&rotator.running);
        match self.rotate_if_due() {
            Ok(Some(id)) => {
                tracing::info!(keyring = ?self.id(), key = id, "rotated the newest data key");
            }
            Ok(None) => {}
            Err(err) => self.failed(rotator, &err),
        }
    }

    fn failed(&self, rotator: &Rotator, err: &KeyringError) {
        let retry = u64::try_from(RETRY_AFTER_FAILURE.as_millis()).unwrap_or(u64::MAX);
        rotator
            .retry_at_ms
            .store((rotator.now_ms)().saturating_add(retry), Ordering::Relaxed);
        tracing::warn!(
            keyring = ?self.id(),
            error = %err,
            "could not rotate the newest data key; new segments keep the current one"
        );
    }

    /// Wait for a background rotation to finish, for a test.
    #[cfg(test)]
    pub(crate) fn settle(&self) {
        if let Some(rotator) = &self.0.rotator {
            while rotator.running.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }

    /// Add a fresh key now when one is due. `None` when none was due or
    /// these keys do not rotate. Whether one is due is decided again under
    /// the rotation lock, so two callers at once add one key, not two.
    pub fn rotate_if_due(&self) -> Result<Option<DataKeyId>, KeyringError> {
        let Some(rotator) = &self.0.rotator else {
            return Ok(None);
        };
        let _one = rotator.lock.lock();
        if !self.rotation_due() {
            return Ok(None);
        }
        self.rotate_locked(rotator).map(Some)
    }

    /// Add a fresh data key and make it the newest, now. The keyring is read
    /// again from disk under the lock and the key added to that copy, so a
    /// key another handle stored is kept. Refused when these keys do not
    /// rotate or the keyring on disk is not this one.
    pub fn rotate(&self) -> Result<DataKeyId, KeyringError> {
        let Some(rotator) = &self.0.rotator else {
            return Err(KeyringError::NotRotating);
        };
        let _one = rotator.lock.lock();
        self.rotate_locked(rotator)
    }

    fn rotate_locked(&self, rotator: &Rotator) -> Result<DataKeyId, KeyringError> {
        self.update_locked(rotator, add_key)
    }

    /// Change the keyring, with the rotation lock held: read it again from
    /// disk, check it is still this keyring with every key held here, apply
    /// `change`, store it synced, then publish it. `change` answers its
    /// result and, when it added a key, when.
    fn update_locked<T>(
        &self,
        rotator: &Rotator,
        change: impl FnOnce(
            &Rotator,
            &mut Keyring,
            &mut OpenKeyring,
        ) -> Result<(T, Option<u64>), KeyringError>,
    ) -> Result<T, KeyringError> {
        let mut stored = Keyring::load(&rotator.dir)?.ok_or(KeyringError::Replaced)?;
        if stored.id() != self.0.id {
            return Err(KeyringError::Replaced);
        }
        let mut open = stored.open(&rotator.scope, &rotator.tenant)?;
        // The file must still hold every key a segment may name.
        let current = self.current();
        if current.key_ids().any(|id| open.get(id).is_none()) {
            return Err(KeyringError::Replaced);
        }
        let before = stored.clone();
        let (out, added_at) = change(rotator, &mut stored, &mut open)?;
        if stored != before
            && let Err(err) = stored.store(&rotator.dir)
        {
            // The store may have failed after its rename, leaving the new
            // file in place. Publish whatever the file holds, so the keys
            // here and on disk agree.
            self.reload(rotator);
            return Err(err);
        }
        self.publish(open, added_at);
        Ok(out)
    }

    /// Make `open` the current keys. `added_at` is when a key was added to
    /// it, which restarts the age and byte count.
    fn publish(&self, mut open: OpenKeyring, added_at: Option<u64>) {
        open.share_sealed_counter(&self.0.sealed_bytes);
        *self.0.current.write() = Arc::new(open);
        if let Some(at) = added_at {
            self.0.newest_created_ms.store(at, Ordering::Relaxed);
            self.0.sealed_bytes.store(0, Ordering::Relaxed);
        }
    }

    /// Publish the keyring as the file holds it now, when it is still this
    /// one. Left as it is when the file cannot be read or opened.
    fn reload(&self, rotator: &Rotator) {
        let reloaded = Keyring::load(&rotator.dir)
            .ok()
            .flatten()
            .and_then(|stored| {
                (stored.id() == self.0.id)
                    .then(|| stored.open(&rotator.scope, &rotator.tenant).ok())
                    .flatten()
                    .map(|open| (stored.newest_created_ms(), open))
            });
        let Some((made, open)) = reloaded else {
            return;
        };
        let added = open.newest().0 != self.current().newest().0;
        self.publish(open, added.then_some(made));
    }

    /// Whether the keyring stored in `dir` is these keys as they are now:
    /// the same keyring holding the same keys. Read under the rotation lock,
    /// so a rotation between storing the file and publishing its key is not
    /// mistaken for a different keyring.
    pub(crate) fn is_stored_in(&self, dir: &std::path::Path) -> Result<bool, KeyringError> {
        let _one = self.0.rotator.as_ref().map(|rotator| rotator.lock.lock());
        let Some(stored) = Keyring::load(dir)? else {
            return Ok(false);
        };
        Ok(stored.id() == self.0.id && self.current().key_ids().eq(stored.key_ids()))
    }
}

/// The change a rotation makes: a fresh key, made the newest.
fn add_key(
    rotator: &Rotator,
    stored: &mut Keyring,
    open: &mut OpenKeyring,
) -> Result<(DataKeyId, Option<u64>), KeyringError> {
    let now = (rotator.now_ms)();
    let id = stored.add_key(open, &rotator.scope, rotator.tenant.public_key(), now)?;
    Ok((id, Some(now)))
}

/// Clears a background job's running flag when it ends, a panic included,
/// so the next due rotation can start one.
struct Running<'a>(&'a AtomicBool);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// [`SegmentKeys`] that do not keep the keyring open.
pub(crate) struct WeakSegmentKeys(std::sync::Weak<Shared>);

impl WeakSegmentKeys {
    /// A handle to no keys.
    pub(crate) fn none() -> Self {
        Self(std::sync::Weak::new())
    }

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
