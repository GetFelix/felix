//! Encryption at rest: a shard's data keys and the keys its files are sealed
//! under. See `docs/encryption-at-rest-design.md`.
//!
//! - [`Keyring`] is the shard's `keyring` file: its data keys, each wrapped
//!   to the tenant's hybrid key, and [`OpenKeyring`] the same keys
//!   unwrapped in memory.
//! - [`SegmentKey`] seals and opens frame and record bodies in one segment
//!   file. Its nonce is the body's byte position, so a segment must never
//!   have bytes written twice at one position (see "Why the position is a
//!   safe nonce" in the design).
//! - [`FileSeal`] seals a file that is replaced whole, such as `keys.idx`,
//!   with a random nonce.
//! - [`SegmentKeys`] is an open keyring shared by the logs of one shard.
//! - [`KeyringSource`] opens or makes each shard's keyring as a provider
//!   opens it, under the tenant keys a [`TenantKeys`] holds.

mod body_key;
mod keyring;
mod source;

pub use body_key::{FileSeal, SALT_LEN, SegmentKey, SegmentSalt, SnapshotKey, TAG_LEN};
pub use keyring::{
    DataKeyId, KEYRING_FILE, Keyring, KeyringError, KeyringId, MAX_DATA_KEYS, OpenKeyring,
};
pub use source::{
    KeyringSource, Keyrings, ShardKeyringError, TenantKeys, TenantStatus, refused_keyring, scope,
};

use std::sync::Arc;

use crate::error::{Corruption, CorruptionKind};

/// The keyring a log seals its segments under, shared by its shard. Two are
/// equal only when they are the same keyring.
#[derive(Clone)]
pub struct SegmentKeys(pub Arc<OpenKeyring>);

impl SegmentKeys {
    pub fn new(keys: OpenKeyring) -> Self {
        Self(Arc::new(keys))
    }
}

impl std::fmt::Debug for SegmentKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl PartialEq for SegmentKeys {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for SegmentKeys {}

/// The bytes to store for a file replaced whole: sealed under `keys` when
/// there is a keyring, as given otherwise.
pub(crate) fn seal_whole_file(
    keys: Option<&OpenKeyring>,
    name: &str,
    plaintext: Vec<u8>,
) -> std::io::Result<Vec<u8>> {
    match keys {
        None => Ok(plaintext),
        Some(keys) => FileSeal::seal(keys, name, &plaintext)
            .map_err(|err| std::io::Error::other(format!("sealing {name}: {err}"))),
    }
}

/// The plaintext of a file replaced whole, as read from disk. A file without
/// the sealed magic was written in the clear, before its log had a keyring,
/// and is read as it is. A sealed one opens only under its keyring.
pub(crate) fn open_whole_file(
    keys: Option<&OpenKeyring>,
    name: &str,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, Corruption> {
    if !FileSeal::is_sealed(&bytes) {
        return Ok(bytes);
    }
    match keys {
        Some(keys) => FileSeal::open(keys, name, &bytes),
        None => Err(Corruption::new(CorruptionKind::SegmentKey {
            key_id: FileSeal::key_id(&bytes).unwrap_or(0),
            detail: "a sealed file read without its keyring",
        })),
    }
}
