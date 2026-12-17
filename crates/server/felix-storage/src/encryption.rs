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

mod body_key;
mod keyring;

pub use body_key::{FileSeal, SALT_LEN, SegmentKey, SegmentSalt, TAG_LEN};
pub use keyring::{
    DataKeyId, KEYRING_FILE, Keyring, KeyringError, KeyringId, MAX_DATA_KEYS, OpenKeyring,
};

use std::sync::Arc;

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
