//! Custody of the root key for Felix's encryption at rest: the seam that
//! holds it, the local key file, and tenant keys sealed under it.
//!
//! The key types and the hybrid post-quantum wrap are in `felix-suite`,
//! shared with the clients, and re-exported here. The design is in
//! `docs/encryption-at-rest-design.md`.

mod custody;
mod tenant;

pub use custody::{KeyCustody, LocalCustody, RootSet};
#[cfg(feature = "transit")]
pub use custody::{TransitCustody, TransitSettings};
pub use felix_suite::{
    HybridPrivateKey, HybridPublicKey, KeyError, KeyId, SECRET_KEY_LEN, SecretKey, Suite,
    WRAPPED_KEY_LEN, WrappedKey,
};
pub use tenant::SealedTenantKey;
