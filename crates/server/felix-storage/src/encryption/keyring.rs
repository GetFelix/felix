//! The `keyring` file a shard keeps beside its segments.
//!
//! Layout, all integers big-endian:
//!
//! ```text
//!  0  magic "FLKR"
//!  4  version u16 (1)
//!  6  flags u16 (0)
//!  8  keyring id [16]
//! 24  tenant key id [16]   the hybrid key every entry is wrapped to
//! 40  entry count u16
//! 42  entries, oldest first:
//!       data key id u32, created at (ms since the epoch) u64,
//!       wrapped length u16, wrapped key
//!  .. CRC-32 of everything before it
//! ```
//!
//! The file is replaced whole through [`crate::state_file::store`], so a
//! crash leaves the old keyring or the new one. A keyring is never rebuilt:
//! its keys cannot be, so one that is missing or does not decode while a
//! segment names it is damage.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use felix_keys::{HybridPrivateKey, HybridPublicKey, KeyError, KeyId, SecretKey, WrappedKey};

use crate::error::{Corruption, CorruptionKind};

/// The file's name in a shard directory.
pub const KEYRING_FILE: &str = "keyring";

/// The most data keys one keyring holds. Rotation every 7 days with keys
/// kept until retention drops their last segment stays far below this, and a
/// bound keeps a damaged count from asking for gigabytes.
pub const MAX_DATA_KEYS: usize = 1024;

const MAGIC: &[u8; 4] = b"FLKR";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 42;
const ENTRY_HEADER_LEN: usize = 4 + 8 + 2;
const CRC_LEN: usize = 4;
const CONTEXT_LABEL: &[u8] = b"felix keyring key v1";

/// A keyring's random id. Segment and file keys derive from it, so a
/// keyring copied with its segments to another directory still opens them.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyringId([u8; 16]);

impl KeyringId {
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    fn generate() -> Result<Self, KeyError> {
        let mut bytes = [0u8; 16];
        aws_lc_rs::rand::fill(&mut bytes).map_err(|_| KeyError::Random)?;
        Ok(Self(bytes))
    }
}

impl fmt::Display for KeyringId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for KeyringId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KeyringId({self})")
    }
}

/// A data key's id inside its keyring. Ids rise from 1 and are never
/// reused, so a segment header that names one names one key for good.
pub type DataKeyId = u32;

/// Why a keyring could not be made, changed or opened.
#[derive(Debug)]
pub enum KeyringError {
    /// The bytes on disk did not decode.
    Corrupt(Corruption),
    /// The key handling underneath failed: a wrapped key that does not open
    /// with this tenant key and scope, or no randomness.
    Keys(KeyError),
    /// The keyring's keys are wrapped to `found`, not to `expected`, the
    /// tenant key the caller holds.
    WrongTenant {
        expected: KeyId,
        found: KeyId,
    },
    /// The keyring already holds [`MAX_DATA_KEYS`].
    Full,
    /// No key with this id is in the keyring.
    UnknownKey(DataKeyId),
    /// The newest key is the one new data is written under, so it stays.
    NewestKey(DataKeyId),
    /// The keyring is wrapped to this tenant key, and the node does not hold
    /// it, so the shard's sealed data cannot be read.
    MissingTenantKey(KeyId),
    /// The shard has no keyring and the node cannot tell whether the tenant
    /// encrypts, so opening would risk writing plaintext.
    UnknownTenantKey(String),
    /// The shard has no keyring and the control plane has not answered for
    /// its tenant since this process started, so the current key may be one
    /// a copy from a restored backup names, retired since.
    Unanswered(String),
    /// The shard has no keyring, its tenant encrypts, and the node has no
    /// root key to open the tenant's key with.
    NoRootKey(String),
    /// A rotation was asked of keys that do not rotate: a copy's, or a
    /// test's.
    NotRotating,
    /// The shard's keyring file is gone, is another keyring, or lacks a key
    /// these keys hold, so a rotation would lose a key. Nothing was written.
    Replaced,
    Io(io::Error),
}

impl fmt::Display for KeyringError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeyringError::Corrupt(corruption) => write!(f, "keyring damaged: {corruption}"),
            KeyringError::Keys(err) => write!(f, "keyring: {err}"),
            KeyringError::WrongTenant { expected, found } => write!(
                f,
                "keyring is wrapped to tenant key {found}, not {expected}"
            ),
            KeyringError::Full => write!(f, "keyring already holds {MAX_DATA_KEYS} data keys"),
            KeyringError::UnknownKey(id) => write!(f, "keyring has no data key {id}"),
            KeyringError::NewestKey(id) => {
                write!(f, "data key {id} is the newest and cannot be removed")
            }
            KeyringError::MissingTenantKey(id) => {
                write!(
                    f,
                    "keyring is wrapped to tenant key {id}, which this node does not hold"
                )
            }
            KeyringError::UnknownTenantKey(tenant) => write!(
                f,
                "tenant {tenant} has no keyring here and the node does not know whether it encrypts"
            ),
            KeyringError::Unanswered(tenant) => write!(
                f,
                "tenant {tenant} has no keyring here and the control plane has not answered for \
                 it since this broker started; a new keyring is made only under a key the \
                 control plane named"
            ),
            KeyringError::NoRootKey(tenant) => write!(
                f,
                "tenant {tenant} has an encryption key and this broker has no encryption root \
                 key, so it does not open the shard rather than write it in the clear; set the \
                 root key and restart the broker"
            ),
            KeyringError::NotRotating => write!(f, "these keys do not rotate"),
            KeyringError::Replaced => write!(
                f,
                "the keyring on disk is not the one open here, so it was not rotated"
            ),
            KeyringError::Io(err) => write!(f, "keyring: {err}"),
        }
    }
}

impl std::error::Error for KeyringError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            KeyringError::Keys(err) => Some(err),
            KeyringError::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<KeyError> for KeyringError {
    fn from(err: KeyError) -> Self {
        KeyringError::Keys(err)
    }
}

impl From<io::Error> for KeyringError {
    fn from(err: io::Error) -> Self {
        KeyringError::Io(err)
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Entry {
    id: DataKeyId,
    created_ms: u64,
    wrapped: Vec<u8>,
}

/// A shard's data keys as stored: each wrapped to the tenant key. Holds no
/// secret, so it can be written, copied and decoded without a key.
#[derive(Clone, PartialEq, Eq)]
pub struct Keyring {
    id: KeyringId,
    tenant: KeyId,
    entries: Vec<Entry>,
}

/// A keyring's data keys unwrapped, held in memory while the shard is open.
///
/// A clone shares the keys, so a rotation can publish a new one with a key
/// added while segments opened under the old one keep reading.
#[derive(Clone)]
pub struct OpenKeyring {
    id: KeyringId,
    keys: BTreeMap<DataKeyId, Arc<SecretKey>>,
    /// Bytes sealed under these keys, for the rotation schedule. Shared by
    /// clones and by every segment key derived from them.
    sealed: Arc<AtomicU64>,
}

impl OpenKeyring {
    pub fn id(&self) -> KeyringId {
        self.id
    }

    /// The key new segments and files are sealed under.
    pub fn newest(&self) -> (DataKeyId, &SecretKey) {
        let (id, key) = self
            .keys
            .last_key_value()
            .expect("an open keyring always holds a key");
        (*id, &**key)
    }

    /// The key a segment header or sealed file names.
    pub fn get(&self, id: DataKeyId) -> Option<&SecretKey> {
        self.keys.get(&id).map(|key| &**key)
    }

    /// The ids it holds, oldest first.
    pub fn key_ids(&self) -> impl Iterator<Item = DataKeyId> + '_ {
        self.keys.keys().copied()
    }

    /// The counter of bytes sealed under these keys.
    pub(crate) fn sealed_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.sealed)
    }

    /// Count bytes sealed under these keys on `counter` from now on.
    pub(crate) fn share_sealed_counter(&mut self, counter: &Arc<AtomicU64>) {
        self.sealed = Arc::clone(counter);
    }
}

impl fmt::Debug for OpenKeyring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenKeyring")
            .field("id", &self.id)
            .field("keys", &self.keys.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Keyring {
    /// A new keyring with one fresh data key, wrapped to `tenant`.
    ///
    /// `scope` names the cluster and tenant the shard belongs to. It is bound
    /// into every wrap, so a keyring copied to another tenant or cluster does
    /// not open there even under the same tenant key.
    pub fn create(
        scope: &[u8],
        tenant: &HybridPublicKey,
        now_ms: u64,
    ) -> Result<(Keyring, OpenKeyring), KeyringError> {
        let id = KeyringId::generate()?;
        let mut keyring = Keyring {
            id,
            tenant: tenant.id(),
            entries: Vec::new(),
        };
        let mut open = OpenKeyring {
            id,
            keys: BTreeMap::new(),
            sealed: Arc::default(),
        };
        keyring.add_key(&mut open, scope, tenant, now_ms)?;
        Ok((keyring, open))
    }

    pub fn id(&self) -> KeyringId {
        self.id
    }

    /// The tenant key every entry is wrapped to.
    pub fn tenant_key(&self) -> KeyId {
        self.tenant
    }

    /// The ids it holds, oldest first.
    pub fn key_ids(&self) -> impl Iterator<Item = DataKeyId> + '_ {
        self.entries.iter().map(|entry| entry.id)
    }

    /// When the newest key was made, for the rotation schedule.
    pub fn newest_created_ms(&self) -> u64 {
        self.entries.last().map_or(0, |entry| entry.created_ms)
    }

    /// Add a fresh data key, which becomes the newest. The caller stores the
    /// keyring before any segment names the key.
    pub fn add_key(
        &mut self,
        open: &mut OpenKeyring,
        scope: &[u8],
        tenant: &HybridPublicKey,
        now_ms: u64,
    ) -> Result<DataKeyId, KeyringError> {
        self.check_tenant(tenant.id())?;
        if self.entries.len() >= MAX_DATA_KEYS {
            return Err(KeyringError::Full);
        }
        let id = self.entries.last().map_or(1, |entry| entry.id + 1);
        let key = SecretKey::generate()?;
        let wrapped = tenant.wrap(&key, &context(scope, self.id, id))?;
        self.entries.push(Entry {
            id,
            created_ms: now_ms,
            wrapped: wrapped.encode(),
        });
        open.keys.insert(id, Arc::new(key));
        Ok(id)
    }

    /// Drop a data key once no segment or file names it any more. The caller
    /// has unlinked them and synced the directory first.
    pub fn remove_key(
        &mut self,
        open: &mut OpenKeyring,
        id: DataKeyId,
    ) -> Result<(), KeyringError> {
        let Some(at) = self.entries.iter().position(|entry| entry.id == id) else {
            return Err(KeyringError::UnknownKey(id));
        };
        if at + 1 == self.entries.len() {
            return Err(KeyringError::NewestKey(id));
        }
        self.entries.remove(at);
        open.keys.remove(&id);
        Ok(())
    }

    /// The same data keys wrapped to `tenant` instead, for a tenant key
    /// rotation. The keyring's id and key ids stay, so every segment still
    /// opens.
    pub fn rewrap(
        &self,
        open: &OpenKeyring,
        scope: &[u8],
        tenant: &HybridPublicKey,
    ) -> Result<Keyring, KeyringError> {
        let mut entries = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            let key = open
                .get(entry.id)
                .ok_or(KeyringError::UnknownKey(entry.id))?;
            let wrapped = tenant.wrap(key, &context(scope, self.id, entry.id))?;
            entries.push(Entry {
                id: entry.id,
                created_ms: entry.created_ms,
                wrapped: wrapped.encode(),
            });
        }
        Ok(Keyring {
            id: self.id,
            tenant: tenant.id(),
            entries,
        })
    }

    /// Unwrap every data key with the tenant's private key.
    pub fn open(
        &self,
        scope: &[u8],
        tenant: &HybridPrivateKey,
    ) -> Result<OpenKeyring, KeyringError> {
        self.check_tenant(tenant.public_key().id())?;
        let mut keys = BTreeMap::new();
        for entry in &self.entries {
            let wrapped = WrappedKey::decode(&entry.wrapped)?;
            let key = tenant.unwrap(&wrapped, &context(scope, self.id, entry.id))?;
            keys.insert(entry.id, Arc::new(key));
        }
        Ok(OpenKeyring {
            id: self.id,
            keys,
            sealed: Arc::default(),
        })
    }

    fn check_tenant(&self, given: KeyId) -> Result<(), KeyringError> {
        if given == self.tenant {
            Ok(())
        } else {
            Err(KeyringError::WrongTenant {
                expected: given,
                found: self.tenant,
            })
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let len = HEADER_LEN
            + self
                .entries
                .iter()
                .map(|entry| ENTRY_HEADER_LEN + entry.wrapped.len())
                .sum::<usize>()
            + CRC_LEN;
        let mut out = Vec::with_capacity(len);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_be_bytes());
        out.extend_from_slice(&0u16.to_be_bytes());
        out.extend_from_slice(self.id.as_bytes());
        out.extend_from_slice(self.tenant.as_bytes());
        let count = u16::try_from(self.entries.len()).expect("bounded by MAX_DATA_KEYS");
        out.extend_from_slice(&count.to_be_bytes());
        for entry in &self.entries {
            out.extend_from_slice(&entry.id.to_be_bytes());
            out.extend_from_slice(&entry.created_ms.to_be_bytes());
            let wrapped_len = u16::try_from(entry.wrapped.len()).expect("a wrapped key is small");
            out.extend_from_slice(&wrapped_len.to_be_bytes());
            out.extend_from_slice(&entry.wrapped);
        }
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        out
    }

    /// Read a keyring. Checks the layout and checksum only: whether the
    /// wrapped keys open is [`Keyring::open`]'s question.
    pub fn decode(bytes: &[u8]) -> Result<Keyring, Corruption> {
        let damaged = |detail: &'static str| Corruption::new(CorruptionKind::Keyring { detail });
        // Never `Truncated`: that kind lets recovery cut a file, and a
        // keyring is never cut.
        if bytes.len() < HEADER_LEN + CRC_LEN {
            return Err(damaged("shorter than its header"));
        }
        if &bytes[..4] != MAGIC {
            return Err(damaged("bad magic"));
        }
        let (body, crc) = bytes.split_at(bytes.len() - CRC_LEN);
        let expected = u32::from_be_bytes(crc.try_into().expect("four bytes"));
        if crc32fast::hash(body) != expected {
            return Err(damaged("checksum mismatch"));
        }
        if u16::from_be_bytes([body[4], body[5]]) != VERSION {
            return Err(damaged("unknown version"));
        }
        if u16::from_be_bytes([body[6], body[7]]) != 0 {
            return Err(damaged("unknown flags"));
        }
        let id = KeyringId(body[8..24].try_into().expect("sixteen bytes"));
        let tenant = KeyId::from_bytes(body[24..40].try_into().expect("sixteen bytes"));
        let count = usize::from(u16::from_be_bytes([body[40], body[41]]));
        if count == 0 {
            return Err(damaged("no data keys"));
        }
        if count > MAX_DATA_KEYS {
            return Err(damaged("more data keys than a keyring holds"));
        }
        let mut rest = &body[HEADER_LEN..];
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            if rest.len() < ENTRY_HEADER_LEN {
                return Err(damaged("entry cut short"));
            }
            let id = u32::from_be_bytes(rest[..4].try_into().expect("four bytes"));
            let created_ms = u64::from_be_bytes(rest[4..12].try_into().expect("eight bytes"));
            let wrapped_len = usize::from(u16::from_be_bytes([rest[12], rest[13]]));
            rest = &rest[ENTRY_HEADER_LEN..];
            if rest.len() < wrapped_len {
                return Err(damaged("wrapped key cut short"));
            }
            if entries.last().is_some_and(|last: &Entry| last.id >= id) || id == 0 {
                return Err(damaged("data key ids do not rise"));
            }
            entries.push(Entry {
                id,
                created_ms,
                wrapped: rest[..wrapped_len].to_vec(),
            });
            rest = &rest[wrapped_len..];
        }
        if !rest.is_empty() {
            return Err(damaged("bytes after the last entry"));
        }
        Ok(Keyring {
            id,
            tenant,
            entries,
        })
    }

    /// Replace the keyring in `dir`. A crash leaves the old one or this one.
    /// Recorded as a keyring change for the census, since the file may now
    /// be wrapped to another tenant key.
    pub fn store(&self, dir: &Path) -> Result<(), KeyringError> {
        let _change = super::census::Change::begin([dir]);
        crate::state_file::store(dir, KEYRING_FILE, &[&self.encode()])?;
        Ok(())
    }

    /// [`Self::store`] over a keyring wrapped to the same tenant key, as a
    /// data key rotation or prune leaves it: not a change a census needs to
    /// see.
    pub(crate) fn store_same_wrap(&self, dir: &Path) -> Result<(), KeyringError> {
        crate::state_file::store(dir, KEYRING_FILE, &[&self.encode()])?;
        Ok(())
    }

    /// The keyring in `dir`, or `None` when the shard has none.
    pub fn load(dir: &Path) -> Result<Option<Keyring>, KeyringError> {
        let Some(bytes) = crate::state_file::load(dir, KEYRING_FILE)? else {
            return Ok(None);
        };
        Keyring::decode(&bytes)
            .map(Some)
            .map_err(KeyringError::Corrupt)
    }
}

impl fmt::Debug for Keyring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keyring")
            .field("id", &self.id)
            .field("tenant", &self.tenant)
            .field("keys", &self.key_ids().collect::<Vec<_>>())
            .finish()
    }
}

/// What a data key's wrap is bound to: the scope, the keyring and the key's
/// place in it. A wrapped key moved to another entry, keyring or scope does
/// not open.
fn context(scope: &[u8], keyring: KeyringId, key: DataKeyId) -> Vec<u8> {
    let scope_len = u32::try_from(scope.len()).expect("a scope is small");
    let mut out = Vec::with_capacity(CONTEXT_LABEL.len() + 4 + scope.len() + 16 + 4);
    out.extend_from_slice(CONTEXT_LABEL);
    out.extend_from_slice(&scope_len.to_be_bytes());
    out.extend_from_slice(scope);
    out.extend_from_slice(keyring.as_bytes());
    out.extend_from_slice(&key.to_be_bytes());
    out
}

#[cfg(test)]
mod tests;
