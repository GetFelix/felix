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
mod named;
pub(crate) mod plaintext;
mod reencrypt;
mod segment_keys;
mod source;

pub use body_key::{FileSeal, SALT_LEN, SegmentKey, SegmentSalt, SnapshotKey, TAG_LEN};
pub use keyring::{
    DataKeyId, KEYRING_FILE, Keyring, KeyringError, KeyringId, MAX_DATA_KEYS, OpenKeyring,
};
pub use named::{Named, named_keys};
pub use reencrypt::{Reencrypted, reencrypt_shard};
pub use segment_keys::{RotationPolicy, SegmentKeys};
pub use source::{
    KeyringSource, Keyrings, Rewrapped, ShardKeyringError, TenantKeys, TenantStatus,
    refused_keyring, scope,
};

use crate::error::{Corruption, CorruptionKind};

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

/// The keys a new segment is sealed under: `keys` after a rotation when one
/// is due. A rotation that fails is logged and the segment is sealed under
/// the newest key there is, which is still sound: rotation only limits how
/// much one key seals.
pub(crate) fn rotated_for_new_segment(keys: &SegmentKeys) -> std::sync::Arc<OpenKeyring> {
    match keys.rotate_if_due() {
        Ok(Some(id)) => {
            tracing::info!(keyring = ?keys.id(), key = id, "rotated the newest data key")
        }
        Ok(None) => {}
        Err(err) => tracing::warn!(
            keyring = ?keys.id(),
            error = %err,
            "could not rotate the newest data key; sealing under the current one"
        ),
    }
    keys.current()
}
