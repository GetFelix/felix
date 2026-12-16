//! Keys for Felix's encryption at rest: the secret key type, the hybrid
//! post-quantum wrap that protects one key under another, and the custody
//! seam that holds the root key.
//!
//! The design is in `docs/encryption-at-rest-design.md`. Every primitive comes
//! from `aws-lc-rs`, the library rustls already links. A wrapped key names
//! its suite, so a suite can be added or retired without a format change.

mod custody;
mod error;
mod hybrid;
mod secret;
mod wrapped;

pub use custody::{KeyCustody, LocalCustody};
pub use error::KeyError;
pub use hybrid::{HybridPrivateKey, HybridPublicKey};
pub use secret::{KeyId, SECRET_KEY_LEN, SecretKey};
pub use wrapped::{Suite, WRAPPED_KEY_LEN, WrappedKey};
