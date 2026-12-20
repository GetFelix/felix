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

use std::collections::BTreeSet;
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
    /// The newest key's age at which the next segment gets a new key. A
    /// rotation is asked for only by a new segment, so this bounds how long
    /// new segments keep taking one key: a shard that starts no segment
    /// keeps its key however old it gets.
    pub max_age: Duration,
    /// The bytes sealed since the last rotation at which the next segment
    /// gets a new key. Counted in memory, so a restart starts the count
    /// again; `max_age` still bounds the segments one key is given to.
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
    /// Every copy of the keys `current` held before a change. A writer
    /// holds the copy it took until the header naming its key is written,
    /// so a key still held here is not dropped.
    handed_out: Mutex<Vec<std::sync::Weak<OpenKeyring>>>,
    rotator: Option<Rotator>,
    /// Set when this handle made its keyring, until a log's open that was
    /// the first to see the shard sealed claims it.
    created_unclaimed: AtomicBool,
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
    /// The key a rewrap moved the keyring off, until a store is known to
    /// have landed. A store can fail after its rename, so the file may name
    /// either one.
    previous: Mutex<Option<Arc<HybridPrivateKey>>>,
    policy: RotationPolicy,
    now_ms: fn() -> u64,
    /// One rotation at a time. The open registry also takes it, to compare
    /// the file with the keys in memory while neither can change.
    lock: Mutex<()>,
    /// A background rotation or prune has been started and has not
    /// finished.
    running: AtomicBool,
    /// A new segment found a rotation due and asked for one. A wake that
    /// only asks for a prune does not rotate, so dropping the keys of
    /// removed files never adds a key that no segment uses yet.
    rotation_asked: AtomicBool,
    /// Prunes asked for in the background, counted.
    prunes_asked: AtomicU64,
    /// How many of `prunes_asked` a scan that started after them has
    /// served.
    prunes_served: AtomicU64,
    /// No background rotation starts before this time, in milliseconds
    /// since the epoch. Set after one fails, so a broken keyring is not
    /// retried on every segment.
    retry_at_ms: AtomicU64,
}

impl Rotator {
    /// The tenant key `stored` is wrapped to, of the ones held here, made
    /// the one [`SegmentKeys::wrapped_to`] answers.
    fn wrapping(&self, stored: &Keyring) -> Option<Arc<HybridPrivateKey>> {
        let named = stored.tenant_key();
        let tenant = Arc::clone(&self.tenant.read());
        if tenant.public_key().id() == named {
            return Some(tenant);
        }
        let previous = self.previous.lock().clone()?;
        (previous.public_key().id() == named).then_some(previous)
    }

    /// Drop the requests no job will serve, when a job could not start or
    /// panicked. A new segment asks again while a rotation is due, and the
    /// next purge or rotation prunes; left set, they would make a later
    /// prune-only wake rotate.
    fn drop_requests(&self) {
        self.rotation_asked.store(false, Ordering::Release);
        self.prunes_served
            .fetch_max(self.prunes_asked.load(Ordering::Acquire), Ordering::AcqRel);
    }
}

/// How long after a failed background rotation the next may start.
const RETRY_AFTER_FAILURE: Duration = Duration::from_secs(60);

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
                previous: Mutex::new(None),
                policy,
                now_ms,
                lock: Mutex::new(()),
                running: AtomicBool::new(false),
                prunes_asked: AtomicU64::new(0),
                prunes_served: AtomicU64::new(0),
                retry_at_ms: AtomicU64::new(0),
                rotation_asked: AtomicBool::new(false),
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
            handed_out: Mutex::new(Vec::new()),
            rotator,
            created_unclaimed: AtomicBool::new(false),
        }))
    }

    /// Note that this handle made its keyring, so the shard was plaintext
    /// until now.
    pub(crate) fn mark_created(&self) {
        self.0.created_unclaimed.store(true, Ordering::Release);
    }

    /// Whether the keyring was made since a log last claimed it.
    pub(crate) fn created_unclaimed(&self) -> bool {
        self.0.created_unclaimed.load(Ordering::Acquire)
    }

    pub(crate) fn claim_created(&self) {
        self.0.created_unclaimed.store(false, Ordering::Release);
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

    /// Drop the keys no file names any more, on a thread of its own, for a
    /// log that just removed segments while holding its own lock.
    pub fn prune_in_background(&self) {
        let Some(rotator) = &self.0.rotator else {
            return;
        };
        rotator.prunes_asked.fetch_add(1, Ordering::AcqRel);
        self.start_background(rotator);
    }

    fn start_rotation_if_due(&self) {
        let Some(rotator) = &self.0.rotator else {
            return;
        };
        if self.rotation_due() && !self.backing_off(rotator) {
            rotator.rotation_asked.store(true, Ordering::Release);
            self.start_background(rotator);
        }
    }

    fn backing_off(&self, rotator: &Rotator) -> bool {
        (rotator.now_ms)() < rotator.retry_at_ms.load(Ordering::Relaxed)
    }

    fn start_background(&self, rotator: &Rotator) {
        if rotator.running.swap(true, Ordering::AcqRel) {
            return;
        }
        let keys = self.clone();
        let spawned = std::thread::Builder::new()
            .name("keyring-rotate".to_owned())
            .spawn(move || keys.in_background());
        if let Err(err) = spawned {
            rotator.drop_requests();
            rotator.running.store(false, Ordering::Release);
            self.failed(rotator, &KeyringError::Io(err));
        }
    }

    fn in_background(&self) {
        let Some(rotator) = &self.0.rotator else {
            return;
        };
        let _panic = ClearOnPanic(rotator);
        let pending = || {
            rotator.prunes_asked.load(Ordering::Acquire)
                > rotator.prunes_served.load(Ordering::Acquire)
        };
        loop {
            // Only a new segment asks for a rotation: a prune of the keys of
            // removed files must not add one.
            // A request that lands during a backoff stays for after it.
            if !self.backing_off(rotator) && rotator.rotation_asked.swap(false, Ordering::AcqRel) {
                // Read before the rotation's scan starts: a request after
                // this may come after the scan and is not served by it.
                let asked = rotator.prunes_asked.load(Ordering::Acquire);
                match self.rotate_if_due() {
                    Ok(Some(id)) => {
                        rotator.prunes_served.fetch_max(asked, Ordering::AcqRel);
                        tracing::info!(keyring = ?self.id(), key = id, "rotated the newest data key");
                    }
                    Ok(None) => {}
                    Err(err) => self.failed(rotator, &err),
                }
            }
            if pending() {
                let asked = rotator.prunes_asked.load(Ordering::Acquire);
                match self.prune() {
                    Ok(0) => {}
                    Ok(dropped) => tracing::info!(
                        keyring = ?self.id(),
                        keys = dropped,
                        "dropped data keys no file names"
                    ),
                    Err(err) => tracing::warn!(
                        keyring = ?self.id(),
                        error = %err,
                        "could not drop data keys no file names"
                    ),
                }
                // Served even when it failed: the next purge or rotation
                // tries again.
                rotator.prunes_served.fetch_max(asked, Ordering::AcqRel);
            }
            rotator.running.store(false, Ordering::Release);
            // A prune or rotation asked for after the checks above would
            // otherwise wait for the next request.
            let more = pending() || self.rotation_waiting(rotator);
            if !more || rotator.running.swap(true, Ordering::AcqRel) {
                return;
            }
        }
    }

    /// A rotation was asked for and no backoff holds it back.
    fn rotation_waiting(&self, rotator: &Rotator) -> bool {
        rotator.rotation_asked.load(Ordering::Acquire) && !self.backing_off(rotator)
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
            while rotator.running.load(Ordering::Acquire)
                || self.rotation_waiting(rotator)
                || rotator.prunes_asked.load(Ordering::Acquire)
                    > rotator.prunes_served.load(Ordering::Acquire)
            {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }

    /// Add a fresh key now when one is due, dropping first the older keys
    /// no file names any more. `None` when none was due or these keys do not
    /// rotate. Whether one is due is decided again under the rotation lock,
    /// so two callers at once add one key, not two.
    pub fn rotate_if_due(&self) -> Result<Option<DataKeyId>, KeyringError> {
        let Some(rotator) = &self.0.rotator else {
            return Ok(None);
        };
        let _one = rotator.lock.lock();
        if !self.rotation_due() {
            return Ok(None);
        }
        counted(rotator, self.update_locked(rotator, add_key)).map(Some)
    }

    /// Add a fresh data key and make it the newest, now, dropping first the
    /// older keys no file names any more. The keyring is read again from
    /// disk under the lock and changed there, so a key another handle stored
    /// is kept. Refused when these keys do not rotate or the keyring on disk
    /// is not this one.
    pub fn rotate(&self) -> Result<DataKeyId, KeyringError> {
        let Some(rotator) = &self.0.rotator else {
            return Err(KeyringError::NotRotating);
        };
        let _one = rotator.lock.lock();
        counted(rotator, self.update_locked(rotator, add_key))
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
        let Some(rotator) = &self.0.rotator else {
            return Err(KeyringError::NotRotating);
        };
        let _one = rotator.lock.lock();
        self.update_locked(rotator, |rotator, stored, open, _| {
            if stored.tenant_key() == tenant.public_key().id() {
                return Ok((false, None));
            }
            *stored = stored.rewrap(open, &rotator.scope, tenant.public_key())?;
            let old = std::mem::replace(&mut *rotator.tenant.write(), tenant);
            *rotator.previous.lock() = Some(old);
            Ok((true, None))
        })
    }

    /// Drop the keys older than the newest that no segment or sealed file
    /// names any more, in the shard's directory or its kept copies. Answers
    /// how many were dropped: none when the scan could not be sure.
    pub fn prune(&self) -> Result<usize, KeyringError> {
        let Some(rotator) = &self.0.rotator else {
            return Err(KeyringError::NotRotating);
        };
        let _one = rotator.lock.lock();
        counted(
            rotator,
            self.update_locked(rotator, |rotator, stored, open, in_use| {
                Ok((prune_unnamed(rotator, stored, open, in_use)?, None))
            }),
        )
    }

    /// Change the keyring, with the rotation lock held: read it again from
    /// disk, check it is still this keyring with every key held here, apply
    /// `change`, store it synced, then publish it. `change` gets the keys a
    /// writer may be sealing under now, and answers its result and, when it
    /// added a key, when.
    fn update_locked<T>(
        &self,
        rotator: &Rotator,
        change: impl FnOnce(
            &Rotator,
            &mut Keyring,
            &mut OpenKeyring,
            &BTreeSet<DataKeyId>,
        ) -> Result<(T, Option<u64>), KeyringError>,
    ) -> Result<T, KeyringError> {
        let mut stored = Keyring::load(&rotator.dir)?.ok_or(KeyringError::Replaced)?;
        if stored.id() != self.0.id {
            return Err(KeyringError::Replaced);
        }
        let tenant = rotator
            .wrapping(&stored)
            .ok_or(KeyringError::MissingTenantKey(stored.tenant_key()))?;
        let mut open = stored.open(&rotator.scope, &tenant)?;
        // The key that opened the file is the one it is wrapped to, even
        // after a failed store that could not be read back.
        let held = std::mem::replace(&mut *rotator.tenant.write(), Arc::clone(&tenant));
        if !Arc::ptr_eq(&held, &tenant) {
            *rotator.previous.lock() = Some(held);
        }
        // The file must still hold every key a segment may name.
        let current = self.current();
        if current.key_ids().any(|id| open.get(id).is_none()) {
            return Err(KeyringError::Replaced);
        }
        // Taken before `change` scans the files: a writer that lets go of its
        // keys after this has already written the header naming its key.
        let in_use = self.in_use(open.newest().0);
        let before = stored.clone();
        let (out, added_at) = change(rotator, &mut stored, &mut open, &in_use)?;
        if stored != before
            && let Err(err) = stored.store(&rotator.dir)
        {
            // Taken as not landed until the file says otherwise, so a rewrap
            // is tried again; both tenant keys stay to open the file with.
            let attempted = std::mem::replace(&mut *rotator.tenant.write(), Arc::clone(&tenant));
            if !Arc::ptr_eq(&attempted, &tenant) {
                *rotator.previous.lock() = Some(attempted);
            }
            // The store may have failed after its rename, leaving the new
            // file in place. Publish whatever the file holds, so the keys
            // here and on disk agree.
            self.reload(rotator);
            return Err(err);
        }
        if stored != before {
            *rotator.previous.lock() = None;
        }
        self.publish(open, added_at);
        Ok(out)
    }

    /// Make `open` the current keys. `added_at` is when a key was added to
    /// it, which restarts the age and byte count.
    fn publish(&self, mut open: OpenKeyring, added_at: Option<u64>) {
        open.share_sealed_counter(&self.0.sealed_bytes);
        let replaced = std::mem::replace(&mut *self.0.current.write(), Arc::new(open));
        self.0.handed_out.lock().push(Arc::downgrade(&replaced));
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
                    .then(|| {
                        let tenant = rotator.wrapping(&stored)?;
                        let open = stored.open(&rotator.scope, &tenant).ok()?;
                        *rotator.tenant.write() = tenant;
                        Some(open)
                    })
                    .flatten()
                    .map(|open| (stored.newest_created_ms(), open))
            });
        let Some((made, open)) = reloaded else {
            return;
        };
        let added = open.newest().0 != self.current().newest().0;
        self.publish(open, added.then_some(made));
    }

    /// The keys a writer may be sealing a new file under now: `newest` (the
    /// file's), the newest of the current keys, and the newest of every
    /// older copy someone still holds. The file's and the current newest
    /// differ only after a store that failed and could not be read back.
    fn in_use(&self, newest: DataKeyId) -> BTreeSet<DataKeyId> {
        let mut handed_out = self.0.handed_out.lock();
        handed_out.retain(|keys| keys.strong_count() > 0);
        let mut in_use: BTreeSet<DataKeyId> = handed_out
            .iter()
            .filter_map(|keys| Some(keys.upgrade()?.newest().0))
            .collect();
        in_use.insert(newest);
        in_use.insert(self.current().newest().0);
        in_use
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

/// `pruned`, the outcome of a change that prunes. One that failed may not
/// have reached the scan that updates the plaintext gauge, so the shard is
/// measured again apart.
fn counted<T>(rotator: &Rotator, pruned: Result<T, KeyringError>) -> Result<T, KeyringError> {
    if pruned.is_err() {
        super::plaintext::measure_later(&rotator.dir);
    }
    pruned
}

/// The change a rotation makes: a fresh key, made the newest, after the
/// keys no file names are dropped.
fn add_key(
    rotator: &Rotator,
    stored: &mut Keyring,
    open: &mut OpenKeyring,
    in_use: &BTreeSet<DataKeyId>,
) -> Result<(DataKeyId, Option<u64>), KeyringError> {
    prune_unnamed(rotator, stored, open, in_use)?;
    let now = (rotator.now_ms)();
    let tenant = Arc::clone(&rotator.tenant.read());
    let id = stored.add_key(open, &rotator.scope, tenant.public_key(), now)?;
    Ok((id, Some(now)))
}

/// Remove from `stored` and `open` every key older than the newest that no
/// file names and no writer may be sealing under (`in_use`).
fn prune_unnamed(
    rotator: &Rotator,
    stored: &mut Keyring,
    open: &mut OpenKeyring,
    in_use: &BTreeSet<DataKeyId>,
) -> Result<usize, KeyringError> {
    let generation = super::plaintext::generation();
    let scan = super::named::scan(&rotator.dir)?;
    // Every prune follows segments that may have gone (a rotation, a
    // retention pass, a purge), so the gauge takes the count this scan made.
    super::plaintext::measured(&rotator.dir, generation, scan.plaintext);
    let named = match scan.named {
        super::named::Named::Exactly(named) => named,
        super::named::Named::Unsure(why) => {
            tracing::debug!(dir = %rotator.dir.display(), %why, "kept every data key");
            return Ok(0);
        }
    };
    let unnamed: Vec<DataKeyId> = stored
        .key_ids()
        .filter(|id| !in_use.contains(id) && !named.contains(id))
        .collect();
    for id in &unnamed {
        stored.remove_key(open, *id)?;
    }
    Ok(unnamed.len())
}

/// Clears a background job's running flag and drops the requests it would
/// have served if it panics, so the next due rotation can start one. On a normal exit the job clears it itself: by
/// then the flag may belong to the next job.
struct ClearOnPanic<'a>(&'a Rotator);

impl Drop for ClearOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.drop_requests();
            self.0.running.store(false, Ordering::Release);
        }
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
