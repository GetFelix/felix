//! Custody of the root key for Felix's encryption at rest: the seam that
//! holds it, and the local key file.
//!
//! The key types and the hybrid post-quantum wrap are in `felix-suite`,
//! shared with the clients, and re-exported here. The design is in
//! `docs/encryption-at-rest-design.md`.

mod custody;

pub use custody::{KeyCustody, LocalCustody};
pub use felix_suite::{
    HybridPrivateKey, HybridPublicKey, KeyError, KeyId, SECRET_KEY_LEN, SecretKey, Suite,
    WRAPPED_KEY_LEN, WrappedKey,
};
