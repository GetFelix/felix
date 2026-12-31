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

/// What a node knows about whether a tenant's data is encrypted. It carries
/// no key: [`TenantKeys::wrap_key`] is asked for that as a keyring is made,
/// so a status read earlier cannot bring an older key with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TenantStatus {
    /// The tenant encrypts, so its shards need a keyring.
    Encrypts,
    /// The tenant does not encrypt.
    Plaintext,
    /// The node cannot tell: the tenant encrypts but the node does not hold
    /// its key yet, or the tenant's status has not been learned. A shard
    /// without a keyring must not open, because writing now could put
    /// plaintext in a tenant that encrypts.
    Unknown,
    /// The tenant encrypts and this node has no root key, so it can never
    /// hold the tenant's key as it is configured. A shard without a keyring
    /// must not open.
    NoRootKey,
}

/// What a broker does with a shard already open in the clear when it checks
/// the shard's tenant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenPlaintextAction {
    /// Leave the shard running in the clear: the tenant does not encrypt, its
    /// key is not yet usable here, or the fleet has not finalized encrypted
    /// storage.
    Keep,
    /// Make or open the shard's keyring and seal segments written from now on.
    Seal,
    /// Close the shard: the tenant encrypts and this broker has no root key.
    CloseWithoutRootKey,
}

/// What a keyring may be wrapped to now, as [`TenantKeys::wrap_key`] answers.
#[derive(Clone)]
pub enum WrapKey {
    /// This key.
    This(Arc<HybridPrivateKey>),
    /// The keyring is on its tenant's current key already.
    Already,
    /// No key yet. Ask again later.
    NotYet(Wait),
    /// No key: the tenant does not encrypt.
    Never,
}

/// What [`WrapKey::NotYet`] waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    /// Whether the tenant encrypts is unknown, or its current key is not
    /// held.
    Status,
    /// No control-plane answer has applied for the tenant in this process.
    /// Keys loaded from a copy at start may come from a restored backup and
    /// name as current a version retired since.
    Answer,
}

/// The tenant keys a node holds.
///
/// No method has a default, so an implementation cannot leave a rule out
/// without saying so.
pub trait TenantKeys: Send + Sync {
    /// Whether `tenant` encrypts. Answers [`TenantStatus::Unknown`] when the
    /// node cannot tell yet, so [`KeyringSource::open`] fails closed.
    fn status(&self, tenant: &str) -> TenantStatus;

    /// What a broker should do with an open plaintext shard of `tenant`.
    fn open_plaintext_action(&self, tenant: &str) -> OpenPlaintextAction;

    /// What a keyring of `tenant` may be wrapped to now. `from` is the
    /// version an existing keyring is on, `None` for a new keyring. The
    /// answer is one read: the key and every rule about it are of the same
    /// moment, so callers never combine it with another question.
    ///
    /// The key answered must outlive a restart. An implementation that
    /// starts from a copy on disk answers a new current key only once the
    /// copy holds it: a keyring on any other may never open again.
    ///
    /// A new keyring that gets no key is a refused open, so an
    /// implementation that can ask for what it lacks asks here.
    fn wrap_key(&self, tenant: &str, from: Option<KeyId>) -> WrapKey;

    /// The key with id `id`, current or older, to open a keyring with.
    /// `None` when the node does not hold it.
    fn by_id(&self, tenant: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>>;

    /// The tenant whose key has id `id`, current or older. A keyring on disk
    /// names only its version, and its wrapping scope needs the tenant: a
    /// keyring of a version this answers `None` for is not rewrapped at
    /// rest. Version ids are unique across tenants.
    fn tenant_of(&self, id: KeyId) -> Option<String>;

    /// A shard of `tenant` opened on a keyring wrapped to an older key and
    /// could not be rewrapped to the current one, so it is to be tried again.
    fn rewrap_failed(&self, tenant: &str);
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
    /// A tenant whose [`TenantStatus`] was read once and is kept, for
    /// [`Self::pinned`].
    pin: Option<(String, TenantStatus)>,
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

    /// What a broker should do with an open plaintext shard of `tenant`.
    pub fn open_plaintext_action(&self, tenant: &str) -> OpenPlaintextAction {
        self.tenants.open_plaintext_action(tenant)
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
        // Keys that rotate name the version they are wrapped to.
        let Some(from) = keys.wrapped_to() else {
            return Ok(false);
        };
        match self.tenants.wrap_key(tenant, Some(from)) {
            WrapKey::This(current) => keys.rewrap(current),
            WrapKey::Already | WrapKey::NotYet(_) | WrapKey::Never => Ok(false),
        }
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
            let older = match self.tenants.wrap_key(tenant, Some(wrapped)) {
                WrapKey::This(_) | WrapKey::NotYet(Wait::Answer) => true,
                WrapKey::Already | WrapKey::NotYet(Wait::Status) | WrapKey::Never => false,
            };
            if older {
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
    /// - Without one, for a tenant that waits for a control-plane answer
    ///   ([`Wait::Answer`]), the open is refused with
    ///   [`KeyringError::Unanswered`] and nothing is written.
    /// - Without one, for a tenant that encrypts on a node without a root
    ///   key, the open is refused with [`KeyringError::NoRootKey`] and
    ///   nothing is written.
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
        status: impl FnOnce() -> TenantStatus,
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
        status: impl FnOnce() -> TenantStatus,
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
            TenantStatus::Encrypts => {}
            TenantStatus::Plaintext => return Ok(None),
            TenantStatus::Unknown => {
                return Err(KeyringError::UnknownTenantKey(tenant.to_string()));
            }
            TenantStatus::NoRootKey => {
                return Err(KeyringError::NoRootKey(tenant.to_string()));
            }
        }
        // From the read of the current key until the handle is registered:
        // a census then finds the keyring on disk, in the change log or in
        // the registry, whatever key it was made with.
        let creating = self.creation.read();
        // Live, never the pin's: a key read before a rotation and held while
        // an operation awaits would make a keyring under the older version.
        // A pin that says the tenant encrypts while there is no key now
        // refuses the open; it never writes in the clear.
        let key = match self.tenants.wrap_key(tenant, None) {
            WrapKey::This(key) => key,
            WrapKey::NotYet(Wait::Answer) => {
                return Err(KeyringError::Unanswered(tenant.to_string()));
            }
            WrapKey::Already | WrapKey::NotYet(_) | WrapKey::Never => {
                return Err(KeyringError::UnknownTenantKey(tenant.to_string()));
            }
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

    /// Open an existing `keyring` in `dir` for `tenant` without creating one,
    /// tagging plaintext entries, registering it, or rewrapping it to the
    /// current key. Strictly read-only.
    pub fn open_existing_read_only(
        &self,
        dir: &Path,
        tenant: &str,
    ) -> Result<Option<SegmentKeys>, KeyringError> {
        let Some(keyring) = Keyring::load(dir)? else {
            return Ok(None);
        };
        let wrapped_to = keyring.tenant_key();
        let key = self
            .tenants
            .by_id(tenant, wrapped_to)
            .ok_or(KeyringError::MissingTenantKey(wrapped_to))?;
        let scope = scope(&self.cluster, tenant);
        let open = keyring.open(&scope, &key)?;
        Ok(Some(self.rotating(open, &keyring, dir, scope, tenant, key)))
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
    pub(crate) fn encrypting(&self, tenant: &str) -> TenantStatus {
        match &self.pin {
            Some((pinned, encrypting)) if pinned == tenant => *encrypting,
            _ => self.tenants.status(tenant),
        }
    }

    /// Whether `tenant` has a current key, so a shard it opens now is
    /// sealed. `false` for an unknown tenant: [`Self::open`] refuses those.
    pub fn encrypts(&self, tenant: &str) -> bool {
        self.encrypting(tenant) == TenantStatus::Encrypts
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

    /// Open an existing `keyring` in `dir` for `tenant` read-only.
    pub fn open_existing_read_only(
        &self,
        dir: &Path,
        tenant: &str,
    ) -> Result<Option<SegmentKeys>, KeyringError> {
        self.0.open_existing_read_only(dir, tenant)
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
