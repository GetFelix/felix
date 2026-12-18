//! Where a shard's keyring comes from when it opens: the `keyring` file in
//! its directory, opened with its tenant's key, or a new one made and stored
//! before the shard writes anything.
//!
//! The tenant keys themselves are behind [`TenantKeys`], so this module does
//! not know where they live. The broker answers from the metadata store,
//! with each private half unwrapped by the root key's custody; tests answer
//! from memory.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use felix_keys::{HybridPrivateKey, KeyId};

use super::SegmentKeys;
use super::keyring::{Keyring, KeyringError};

/// The tenant keys a node holds.
pub trait TenantKeys: Send + Sync {
    /// The key a new keyring for `tenant` is wrapped to, or `None` when the
    /// tenant's data is not encrypted.
    fn current(&self, tenant: &str) -> Option<Arc<HybridPrivateKey>>;

    /// The key with id `id`, current or older, for a keyring that was
    /// wrapped before the tenant's key rotated. `None` when the node no
    /// longer holds it.
    fn by_id(&self, tenant: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>>;
}

/// Opens or makes the keyring of each shard a provider opens.
pub struct KeyringSource {
    cluster: String,
    tenants: Arc<dyn TenantKeys>,
    now_ms: fn() -> u64,
}

impl KeyringSource {
    /// A source for the shards of `cluster`, under the tenant keys in
    /// `tenants`.
    pub fn new(cluster: impl Into<String>, tenants: Arc<dyn TenantKeys>) -> Self {
        Self {
            cluster: cluster.into(),
            tenants,
            now_ms: unix_ms,
        }
    }

    /// The keyring of the shard in `dir`, which belongs to `tenant`.
    ///
    /// - With a `keyring` file, it is opened with the tenant key it names,
    ///   current or older. When the node no longer holds that key, the open
    ///   fails: sealed segments cannot be read without it.
    /// - Without one, and with a current tenant key, a new keyring is made
    ///   and stored, synced, before this returns, so no segment ever names a
    ///   key that is not on disk. `dir` is made if it does not exist.
    /// - Without one, and with no tenant key, the shard is plaintext and
    ///   this answers `None`.
    pub fn open(&self, dir: &Path, tenant: &str) -> Result<Option<SegmentKeys>, KeyringError> {
        let scope = scope(&self.cluster, tenant);
        if let Some(keyring) = Keyring::load(dir)? {
            let wrapped_to = keyring.tenant_key();
            let key = self
                .tenants
                .by_id(tenant, wrapped_to)
                .ok_or(KeyringError::MissingTenantKey(wrapped_to))?;
            let open = keyring.open(&scope, &key)?;
            return Ok(Some(SegmentKeys::new(open)));
        }
        let Some(key) = self.tenants.current(tenant) else {
            return Ok(None);
        };
        let (keyring, open) = Keyring::create(&scope, key.public_key(), (self.now_ms)())?;
        // Durable: the directory's own entry must survive a crash with the
        // keyring in it.
        crate::io::create_dir_all_durable(dir)?;
        keyring.store(dir)?;
        Ok(Some(SegmentKeys::new(open)))
    }

    /// Whether `tenant` has a current key, so a shard it opens now is
    /// sealed.
    pub fn encrypts(&self, tenant: &str) -> bool {
        self.tenants.current(tenant).is_some()
    }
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

#[cfg(test)]
mod tests;
