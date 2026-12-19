//! Felix's cryptographic suites, shared by the server and the clients: the
//! 256-bit secret key type, the hybrid post-quantum wrap that protects one key
//! under another, the key id and the wrapped-key encoding.
//!
//! Encryption at rest wraps a shard's data keys with suite 1, and end-to-end
//! encryption wraps a publisher's data key to each reader group the same way,
//! so both use this crate. Custody of a root key stays in `felix-keys` on the
//! server. The designs are `docs/encryption-at-rest-design.md` and
//! `docs/end-to-end-encryption-design.md`.
//!
//! Every primitive comes from `aws-lc-rs`, the library rustls already links.
//! A wrapped key names its suite, so a suite can be added or retired without a
//! format change.

mod error;
mod hybrid;
mod secret;
mod wrapped;

pub use error::KeyError;
pub use hybrid::{
    HybridPrivateKey, HybridPublicKey, MLKEM_DECAPSULATION_KEY_LEN, P384_PRIVATE_KEY_LEN,
    PrivateParts,
};
pub use secret::{KeyId, SECRET_KEY_LEN, SecretKey};
pub use wrapped::{Suite, WRAPPED_KEY_LEN, WrappedKey};
