//! The custody seam: what holds the root key, and wraps and opens the keys
//! directly below it.
//!
//! A backend's wrapped form is opaque bytes, so a KMS that returns its own
//! ciphertext fits the same seam as the local key file. Calls are blocking:
//! keys are unwrapped when a shard opens, on the open pool, never on a read.

mod local;
mod set;
#[cfg(feature = "transit")]
mod transit;

pub use local::LocalCustody;
pub use set::RootSet;
#[cfg(feature = "transit")]
pub use transit::{TransitCustody, TransitSettings};

use crate::{KeyError, KeyId, SecretKey};

/// Holds a root key and wraps keys under it.
///
/// `context` names what a key is for (the cluster, tenant and key it
/// protects). A key wrapped with one context never opens with another.
pub trait KeyCustody: Send + Sync {
    /// The id of the root key new wraps use.
    fn root_id(&self) -> KeyId;

    /// Wrap `key` under the root key.
    fn wrap(&self, key: &SecretKey, context: &[u8]) -> Result<Vec<u8>, KeyError>;

    /// Open a key [`KeyCustody::wrap`] wrapped.
    fn unwrap(&self, wrapped: &[u8], context: &[u8]) -> Result<SecretKey, KeyError>;

    /// Open a key that names `root` as the root key it was wrapped under. A
    /// custody that holds one root key ignores the hint; [`RootSet`] asks
    /// the root it names.
    fn unwrap_from(
        &self,
        root: KeyId,
        wrapped: &[u8],
        context: &[u8],
    ) -> Result<SecretKey, KeyError> {
        let _ = root;
        self.unwrap(wrapped, context)
    }
}
