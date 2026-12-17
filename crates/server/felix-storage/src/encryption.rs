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
//!
//! Nothing here touches the segment format yet: this is the key handling the
//! segment and state-file writers build on.

mod body_key;
mod keyring;

pub use body_key::{FileSeal, SALT_LEN, SegmentKey, SegmentSalt, TAG_LEN};
pub use keyring::{
    DataKeyId, KEYRING_FILE, Keyring, KeyringError, KeyringId, MAX_DATA_KEYS, OpenKeyring,
};
