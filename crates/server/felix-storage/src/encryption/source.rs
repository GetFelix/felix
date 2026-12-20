//! Where a shard's keyring comes from when it opens: the `keyring` file in
//! its directory, opened with its tenant's key, or a new one made and stored
//! before the shard writes anything.
//!
//! The tenant keys themselves are behind [`TenantKeys`], so this module does
//! not know where they live. The broker answers from the metadata store,
//! with each private half unwrapped by the root key's custody; tests answer
//! from memory.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use felix_keys::{HybridPrivateKey, KeyId};
use parking_lot::{Mutex, RwLock};

use super::keyring::{Keyring, KeyringError};
use super::segment_keys::WeakSegmentKeys;
use super::{RotationPolicy, SegmentKeys};

/// What a node knows about whether a tenant's data is encrypted.
#[derive(Clone)]
pub enum TenantStatus {
    /// The tenant encrypts, and this is the key a new keyring is wrapped to.
    Encrypts(Arc<HybridPrivateKey>),
    /// The tenant does not encrypt.
    Plaintext,
    /// The node cannot tell: the tenant encrypts but the node does not hold
    /// its key yet, or the tenant's status has not been learned. A shard
    /// without a keyring must not open, because writing now could put
    /// plaintext in a tenant that encrypts.
    Unknown,
}

/// Whether a tenant encrypts, without its key: what a decision made once
/// and kept (a marker, then the keyring made after it) holds on to. The key
/// a new keyring is wrapped to is always read live, as it is made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Encrypting {
    Yes,
    No,
    Unknown,
}

impl From<&TenantStatus> for Encrypting {
    fn from(status: &TenantStatus) -> Self {
        match status {
            TenantStatus::Encrypts(_) => Encrypting::Yes,
            TenantStatus::Plaintext => Encrypting::No,
            TenantStatus::Unknown => Encrypting::Unknown,
        }
    }
}

/// The tenant keys a node holds.
pub trait TenantKeys: Send + Sync {
    /// The key a new keyring for `tenant` is wrapped to, or `None` when the
    /// tenant's data is not encrypted.
    ///
    /// Implementations that can be unsure must override [`Self::status`]:
    /// this cannot say "unknown", and [`KeyringSource`] only asks `status`.
    fn current(&self, tenant: &str) -> Option<Arc<HybridPrivateKey>>;

    /// Whether `tenant` encrypts, with its current key. Answers
    /// [`TenantStatus::Unknown`] when the node cannot tell yet, so
    /// [`KeyringSource::open`] fails closed. The default trusts
    /// [`Self::current`], which is only right for an implementation that is
    /// always sure.
    fn status(&self, tenant: &str) -> TenantStatus {
        match self.current(tenant) {
            Some(key) => TenantStatus::Encrypts(key),
            None => TenantStatus::Plaintext,
        }
    }

    /// The key with id `id`, current or older, for a keyring that was
    /// wrapped before the tenant's key rotated. `None` when the node no
    /// longer holds it.
    fn by_id(&self, tenant: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>>;

    /// A shard of `tenant` opened on a keyring wrapped to an older key and
    /// could not be rewrapped to the current one. The default does nothing;
    /// an implementation that counts such keyrings recounts them.
    fn rewrap_failed(&self, _tenant: &str) {}

    /// The tenant whose key has id `id`, current or older. A keyring on disk
    /// names only its version, and its wrapping scope needs the tenant: a
    /// keyring of a version this answers `None` for is not rewrapped at
    /// rest. Version ids are unique across tenants.
    fn tenant_of(&self, _id: KeyId) -> Option<String> {
        None
    }

    /// Whether a keyring may be rewrapped to its tenant's current key now.
    /// An implementation that keeps a copy of the keys answers false while
    /// a new current key is not yet in it: a keyring moved to that key
    /// would not open after a restart that reads only the copy.
    fn may_rewrap(&self) -> bool {
        true
    }

    /// Whether this process has applied an answer of the control plane for
    /// `tenant`. No keyring of the tenant is made or rewrapped until then:
    /// keys loaded from a copy at start may come from a restored backup and
    /// name as current a version retired since. Keyrings already on disk
    /// open either way. The default is true, for keys that have no copy.
    fn answered(&self, _tenant: &str) -> bool {
        true
    }

    /// A new keyring of `tenant` was refused because [`Self::answered`] is
    /// false, so the implementation can ask for an answer. The default does
    /// nothing.
    fn unanswered(&self, _tenant: &str) {}
}

/// A shard's keyring open that was refused, with the shard's directory. It
/// travels as the inner error of an [`io::Error`] so a caller can tell it
/// from an I/O fault: see [`refused_keyring`].
#[derive(Debug)]
pub struct ShardKeyringError {
    pub dir: PathBuf,
    pub error: KeyringError,
}

impl fmt::Display for ShardKeyringError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.dir.display(), self.error)
    }
}

impl std::error::Error for ShardKeyringError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// The keyring error behind `err`, when `err` is a refused keyring open and
/// not an I/O fault. Those are kept and alerted on, never retried.
pub fn refused_keyring(err: &io::Error) -> Option<&KeyringError> {
    err.get_ref()?
        .downcast_ref::<ShardKeyringError>()
        .map(|refused| &refused.error)
}

/// Opens or makes the keyring of each shard a provider opens.
///
/// Each shard directory has one open handle at a time: a second open of a
/// directory whose keyring is already open, unchanged on disk, answers the
/// same [`SegmentKeys`], so a rotation one log makes is seen by every log of
/// the shard. Opens of one directory take its slot's lock for the whole
/// look-up, open and insert, so two at once cannot make two handles whose
/// rotations would overwrite each other's file.
///
/// Lock order: a directory's `DirLock`, then its slot lock, then the
/// creation lock, then a handle's own locks. The census takes only the
/// creation lock, so it never waits on an open that holds a slot.
pub struct KeyringSource {
    cluster: String,
    tenants: Arc<dyn TenantKeys>,
    now_ms: fn() -> u64,
    rotation: RotationPolicy,
    open: Arc<Mutex<HashMap<PathBuf, Slot>>>,
    /// A tenant whose [`Encrypting`] was read once and is kept, for
    /// [`Self::pinned`].
    pin: Option<(String, Encrypting)>,
    /// Held shared from a new keyring's read of its tenant's current key
    /// until it is stored, recorded and registered; taken exclusively by a
    /// census to read the registry and the change log.
    creation: Arc<RwLock<()>>,
    /// Each new keyring's directory and its handle, while open. A census
    /// counts their versions, so a keyring made from a key read before a
    /// rotation is counted even if it was made after the walk passed it.
    registry: Arc<Mutex<Vec<(PathBuf, WeakSegmentKeys)>>>,
}

/// The open handle of one shard directory, locked across each open of it.
type Slot = Arc<Mutex<WeakSegmentKeys>>;

impl KeyringSource {
    /// A source for the shards of `cluster`, under the tenant keys in
    /// `tenants`.
    pub fn new(cluster: impl Into<String>, tenants: Arc<dyn TenantKeys>) -> Self {
        Self {
            cluster: cluster.into(),
            tenants,
            now_ms: unix_ms,
            rotation: RotationPolicy::default(),
            open: Arc::default(),
            pin: None,
            creation: Arc::default(),
            registry: Arc::default(),
        }
    }

    /// This source with each shard's newest data key rotating under
    /// `policy` instead of the default.
    #[must_use]
    pub fn with_rotation(mut self, policy: RotationPolicy) -> Self {
        self.rotation = policy;
        self
    }

    /// This source reading the time from `now_ms`, for a test.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, now_ms: fn() -> u64) -> Self {
        self.now_ms = now_ms;
        self
    }

    /// The keys of every shard open now, with its directory.
    pub fn open_shards(&self) -> Vec<(PathBuf, SegmentKeys)> {
        let slots: Vec<(PathBuf, Slot)> = {
            let mut open = self.open.lock();
            Self::clear_closed(&mut open);
            open.iter()
                .map(|(dir, slot)| (dir.clone(), Arc::clone(slot)))
                .collect()
        };
        slots
            .into_iter()
            .filter_map(|(dir, slot)| Some((dir, slot.lock().upgrade()?)))
            .collect()
    }

    /// The lock a census takes exclusively to read [`Self::registered`] and
    /// the change log while no keyring is being made.
    pub(crate) fn creation_lock(&self) -> &RwLock<()> {
        &self.creation
    }

    /// The directory of each new keyring still open, with the tenant key its
    /// handle is wrapped to. Entries of closed handles are dropped. Takes no
    /// slot lock.
    pub(crate) fn registered(&self) -> Vec<(PathBuf, KeyId)> {
        let mut registry = self.registry.lock();
        let mut out = Vec::with_capacity(registry.len());
        registry.retain(|(dir, keys)| {
            let Some(keys) = keys.upgrade() else {
                return false;
            };
            if let Some(version) = keys.wrapped_to() {
                out.push((dir.clone(), version));
            }
            true
        });
        out
    }

    /// The tenant whose key has id `version`, when this node holds it.
    pub(crate) fn tenant_of(&self, version: KeyId) -> Option<String> {
        self.tenants.tenant_of(version)
    }

    /// Note a new keyring's open handle, under the creation lock.
    fn register(&self, dir: &Path, keys: &SegmentKeys) {
        let dir = std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf());
        let mut registry = self.registry.lock();
        // Closed handles leave entries behind until a census; clearing them
        // at each doubling keeps the list near the number open.
        if registry.len() >= 64 && registry.len().is_power_of_two() {
            registry.retain(|(_, keys)| keys.upgrade().is_some());
        }
        registry.push((dir, keys.downgrade()));
    }

    /// The slot for `dir`, made if there is none. Keyed by the absolute
    /// path, so a rewrap at rest that reached `dir` from a data root locks
    /// the same slot as a log that opens it.
    pub(crate) fn slot(&self, dir: &Path) -> Slot {
        let dir = std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf());
        let mut open = self.open.lock();
        // Closed shards leave entries behind; clearing them at each doubling
        // keeps the map near the number open at a constant cost per open.
        if open.len() >= 64 && open.len().is_power_of_two() {
            Self::clear_closed(&mut open);
        }
        Arc::clone(
            open.entry(dir)
                .or_insert_with(|| Arc::new(Mutex::new(WeakSegmentKeys::none()))),
        )
    }

    /// Drop the slots of closed shards. A slot someone else holds is kept:
    /// they may be opening it, and a second slot for one directory would let
    /// two opens race.
    fn clear_closed(open: &mut HashMap<PathBuf, Slot>) {
        open.retain(|_, slot| {
            Arc::strong_count(slot) > 1
                || slot.try_lock().is_none_or(|keys| keys.upgrade().is_some())
        });
    }

    fn rotating(
        &self,
        open: super::OpenKeyring,
        stored: &Keyring,
        dir: &Path,
        scope: Vec<u8>,
        tenant: &str,
        key: Arc<HybridPrivateKey>,
    ) -> SegmentKeys {
        SegmentKeys::rotating(
            open,
            stored,
            dir.to_path_buf(),
            scope,
            tenant.to_owned(),
            key,
            self.rotation,
            self.now_ms,
        )
    }

    /// Wrap `keys` to their tenant's current key when they are wrapped to an
    /// older one, after a tenant key rotation. Answers whether they were.
    fn rewrap_to_current(&self, keys: &SegmentKeys) -> Result<bool, KeyringError> {
        let Some(tenant) = keys.tenant() else {
            return Ok(false);
        };
        if !self.tenants.may_rewrap() || !self.tenants.answered(tenant) {
            return Ok(false);
        }
        let Some(current) = self.tenants.current(tenant) else {
            return Ok(false);
        };
        if keys.wrapped_to() == Some(current.public_key().id()) {
            return Ok(false);
        }
        keys.rewrap(current)
    }

    /// Wrap every open shard's keyring to its tenant's current key, after a
    /// tenant key rotation. A shard opened later is wrapped as it opens.
    pub fn rewrap_open_shards(&self) -> Rewrapped {
        let mut done = Rewrapped::default();
        for (dir, keys) in self.open_shards() {
            match self.rewrap_to_current(&keys) {
                Ok(true) => done.rewrapped += 1,
                Ok(false) => {}
                Err(err) => {
                    tracing::warn!(dir = %dir.display(), error = %err, "could not rewrap a keyring to its tenant's current key");
                    done.failed += 1;
                }
            }
        }
        done
    }

    /// The open shards whose keyrings are wrapped to a tenant key other than
    /// their tenant's current one, counted by tenant and key id: the older
    /// keys a node still needs.
    pub fn wrapped_to_older_keys(&self) -> std::collections::BTreeMap<(String, String), usize> {
        let mut out = std::collections::BTreeMap::new();
        for (_, keys) in self.open_shards() {
            let (Some(tenant), Some(wrapped)) = (keys.tenant(), keys.wrapped_to()) else {
                continue;
            };
            let current = self
                .tenants
                .current(tenant)
                .map(|key| key.public_key().id());
            if current.is_some_and(|current| current != wrapped) {
                *out.entry((tenant.to_owned(), wrapped.to_string()))
                    .or_insert(0) += 1;
            }
        }
        out
    }

    /// The keyring of the shard in `dir`, which belongs to `tenant`.
    ///
    /// - With a `keyring` file, it is opened with the tenant key it names,
    ///   current or older. When the node no longer holds that key, the open
    ///   fails: sealed segments cannot be read without it.
    /// - Without one, and with a current tenant key, a new keyring is made
    ///   and stored, synced, before this returns, so no segment ever names a
    ///   key that is not on disk. `dir` is made if it does not exist.
    /// - Without one, and a tenant that does not encrypt, the shard is
    ///   plaintext and this answers `None`.
    /// - Without one, and a tenant whose status is unknown, the open is
    ///   refused with [`KeyringError::UnknownTenantKey`] and nothing is
    ///   written.
    /// - Without one, for a tenant [`TenantKeys::answered`] is false for, the
    ///   open is refused with [`KeyringError::Unanswered`] and nothing is
    ///   written.
    pub fn open(&self, dir: &Path, tenant: &str) -> Result<Option<SegmentKeys>, KeyringError> {
        self.open_with(dir, tenant, || self.encrypting(tenant))
    }

    /// [`Self::open`] with whether the tenant encrypts read by the caller,
    /// so one read can decide both a marker and the keyring made after it.
    /// The key a new keyring is wrapped to is read again as it is made.
    pub(crate) fn open_with(
        &self,
        dir: &Path,
        tenant: &str,
        status: impl FnOnce() -> Encrypting,
    ) -> Result<Option<SegmentKeys>, KeyringError> {
        let slot = self.slot(dir);
        let mut held = slot.lock();
        if let Some(keys) = held.upgrade()
            && keys.is_stored_in(dir)?
        {
            return Ok(Some(keys));
        }
        let keys = self.open_new(dir, tenant, status)?;
        if let Some(keys) = &keys {
            *held = keys.downgrade();
        }
        Ok(keys)
    }

    /// A new handle for `dir`, under its slot's lock.
    fn open_new(
        &self,
        dir: &Path,
        tenant: &str,
        status: impl FnOnce() -> Encrypting,
    ) -> Result<Option<SegmentKeys>, KeyringError> {
        let scope = scope(&self.cluster, tenant);
        if let Some(keyring) = Keyring::load(dir)? {
            let wrapped_to = keyring.tenant_key();
            let key = self
                .tenants
                .by_id(tenant, wrapped_to)
                .ok_or(KeyringError::MissingTenantKey(wrapped_to))?;
            let open = keyring.open(&scope, &key)?;
            let keys = self.rotating(open, &keyring, dir, scope, tenant, key);
            // Wrapped before the tenant's key rotated: wrap it to the
            // current one now. The shard opens either way.
            if let Err(err) = self.rewrap_to_current(&keys) {
                tracing::warn!(dir = %dir.display(), error = %err, "could not rewrap a keyring to its tenant's current key");
                self.tenants.rewrap_failed(tenant);
            }
            return Ok(Some(keys));
        }
        match status() {
            Encrypting::Yes => {}
            Encrypting::No => return Ok(None),
            Encrypting::Unknown => {
                return Err(KeyringError::UnknownTenantKey(tenant.to_string()));
            }
        }
        // Answers only ever arrive, so a check before the lock holds at the
        // key read under it.
        if !self.tenants.answered(tenant) {
            self.tenants.unanswered(tenant);
            return Err(KeyringError::Unanswered(tenant.to_string()));
        }
        // From the read of the current key until the handle is registered:
        // a census then finds the keyring on disk, in the change log or in
        // the registry, whatever key it was made with.
        let creating = self.creation.read();
        // Live, never the pin's: a key read before a rotation and held while
        // an operation awaits would make a keyring under the older version.
        // A pin that says the tenant encrypts while the live status gives no
        // key refuses the open; it never writes in the clear.
        let TenantStatus::Encrypts(key) = self.tenants.status(tenant) else {
            return Err(KeyringError::UnknownTenantKey(tenant.to_string()));
        };
        let (keyring, open) = Keyring::create(&scope, key.public_key(), (self.now_ms)())?;
        // Durable: the directory's own entry must survive a crash with the
        // keyring in it.
        crate::io::create_dir_all_durable(dir)?;
        // Before the keyring exists, so a crash between the two leaves either
        // a plaintext shard with explicit entries or a keyring over them.
        crate::disk_log::offload::manifest::tag_plaintext_entries(dir)
            .map_err(|err| KeyringError::Io(std::io::Error::other(err.to_string())))?;
        // Records the change before the creation lock is let go.
        keyring.store(dir)?;
        let keys = self.rotating(open, &keyring, dir, scope, tenant, key);
        self.register(dir, &keys);
        drop(creating);
        Ok(Some(keys))
    }

    /// A source that answers whether `tenant` encrypts as it does now for as
    /// long as it lives, so one decision (a marker, then the keyring) is made
    /// on one read. Only that is kept: a keyring it makes is wrapped to the
    /// tenant's current key as it is made.
    #[cfg(feature = "raft")]
    pub(crate) fn pinned(&self, tenant: &str) -> Self {
        Self {
            cluster: self.cluster.clone(),
            tenants: Arc::clone(&self.tenants),
            now_ms: self.now_ms,
            rotation: self.rotation,
            open: Arc::clone(&self.open),
            pin: Some((tenant.to_owned(), self.encrypting(tenant))),
            creation: Arc::clone(&self.creation),
            registry: Arc::clone(&self.registry),
        }
    }

    /// Whether `tenant` encrypts: as pinned, if this source pins it, and as
    /// the node knows now otherwise.
    pub(crate) fn encrypting(&self, tenant: &str) -> Encrypting {
        match &self.pin {
            Some((pinned, encrypting)) if pinned == tenant => *encrypting,
            _ => Encrypting::from(&self.tenants.status(tenant)),
        }
    }

    /// Whether `tenant` has a current key, so a shard it opens now is
    /// sealed. `false` for an unknown tenant: [`Self::open`] refuses those.
    pub fn encrypts(&self, tenant: &str) -> bool {
        self.encrypting(tenant) == Encrypting::Yes
    }
}

/// What [`KeyringSource::rewrap_open_shards`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rewrapped {
    /// Keyrings wrapped to their tenant's current key.
    pub rewrapped: usize,
    /// Keyrings that could not be; they keep their wrap and are tried again.
    pub failed: usize,
}

impl fmt::Debug for KeyringSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyringSource")
            .field("cluster", &self.cluster)
            .finish_non_exhaustive()
    }
}

/// A [`KeyringSource`] shared by the shards of a provider, for
/// [`crate::log::LogConfig::keyrings`]. Two are equal only when they are the
/// same source.
#[derive(Clone)]
pub struct Keyrings(pub Arc<KeyringSource>);

impl Keyrings {
    pub fn new(source: KeyringSource) -> Self {
        Self(Arc::new(source))
    }
}

impl fmt::Debug for Keyrings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl PartialEq for Keyrings {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Keyrings {}

/// The scope a shard's data keys are wrapped under: the cluster id's length
/// as a `u32`, the cluster id and the tenant name. A keyring copied to
/// another cluster or tenant does not open there, even under the same tenant
/// key, and the length keeps two pairs from giving the same bytes.
pub fn scope(cluster: &str, tenant: &str) -> Vec<u8> {
    let cluster_len = u32::try_from(cluster.len()).expect("a cluster id is under 64 KiB");
    let mut out = Vec::with_capacity(4 + cluster.len() + tenant.len());
    out.extend_from_slice(&cluster_len.to_be_bytes());
    out.extend_from_slice(cluster.as_bytes());
    out.extend_from_slice(tenant.as_bytes());
    out
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

mod at_rest;
pub use at_rest::RewrappedAtRest;
#[cfg(test)]
mod tests;
