//! A tenant's encryption keys for storage at rest.
//!
//! Each version is a hybrid key pair (ML-KEM-1024 and P-384) whose private
//! half is sealed under the cluster's root key (`felix_keys::SealedTenantKey`).
//! The store keeps the sealed form only, so its log, snapshots and exports
//! hold nothing a reader without the root key can open. Brokers fetch the
//! sealed keys and open them with their own root key custody; see
//! `docs/encryption-at-rest-design.md`.
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// One version of a tenant's encryption key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TenantEncryptionKey {
    /// The key's id: its public half's, as 32 hex digits.
    pub kid: String,
    /// The sealed key pair, base64.
    pub sealed: String,
    /// When the API made it, in seconds since the epoch.
    pub created_at_secs: i64,
}

/// Every tenant's encryption keys, for a broker's one read at start and on
/// each refresh. A tenant with none is absent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EncryptionKeysSnapshot {
    pub tenants: std::collections::BTreeMap<String, TenantEncryptionKeys>,
    /// The id of the root key the answering member seals new keys under,
    /// absent when it has none. A root rotation checks it before and after.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
}

/// A tenant's encryption key versions, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TenantEncryptionKeys {
    /// The version new shard keyrings wrap their data keys to.
    pub current: String,
    /// Every version a keyring may still name, the current one included.
    pub keys: Vec<TenantEncryptionKey>,
}

/// A tenant key version rewrapped under another root key, for
/// `PUT /v1/tenants/{t}/encryption-keys/{kid}` in a root rotation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResealEncryptionKeyRequest {
    /// The same key pair, with the same sealed private half, rewrapped under
    /// the current root key, base64.
    pub sealed: String,
}
