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
    /// The key counter's value when a later version replaced this one as
    /// current. 0 while it is current, and for a version replaced before
    /// metadata level 67, which counts as replaced at 1.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub superseded_seq: u64,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// Every tenant's encryption keys, for a broker's one read at start and on
/// each refresh. A tenant with none is absent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EncryptionKeysSnapshot {
    pub tenants: std::collections::BTreeMap<String, TenantEncryptionKeys>,
    /// Key ids of tenants deleted at metadata level 70 or above, by tenant id.
    /// Absent while empty. A broker uses these to distinguish a deleted tenant
    /// from one omitted by an older or damaged snapshot (#3956).
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub deleted_tenants: std::collections::BTreeMap<String, Vec<String>>,
    /// The id of the root key the answering member seals new keys under,
    /// absent when it has none. A root rotation checks it before and after.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    /// The key counter, which every key add raises, read together with
    /// `tenants`. A broker reports the `seq` of the last answer it applied
    /// with its census. Absent until the metadata group is at level 67 and
    /// the counter has started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

/// A tenant's encryption key versions, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TenantEncryptionKeys {
    /// The version new shard keyrings wrap their data keys to.
    pub current: String,
    /// Every version a keyring may still name, the current one included.
    pub keys: Vec<TenantEncryptionKey>,
    /// Versions retired, oldest first. Their sealed forms are gone; only
    /// the ids stay, so a broker can drop its own copy and no new version
    /// reuses an id. They do not count toward the 16-version cap. Level 68.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retired: Vec<RetiredEncryptionKey>,
}

/// What is left of a retired tenant key version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RetiredEncryptionKey {
    pub kid: String,
    /// When the version was made, in seconds since the epoch.
    pub created_at_secs: i64,
    /// When it was retired, by the proposer's clock.
    pub retired_at_secs: i64,
}

/// A tenant key version rewrapped under another root key, for
/// `PUT /v1/tenants/{t}/encryption-keys/{kid}` in a root rotation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResealEncryptionKeyRequest {
    /// The same key pair, with the same sealed private half, rewrapped under
    /// the current root key, base64.
    pub sealed: String,
}

/// One count a broker's census reports: the keyrings and the shards with
/// offloaded segments that name tenant key version `kid`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CensusVersion {
    pub kid: String,
    #[serde(default)]
    pub keyrings: u64,
    #[serde(default)]
    pub offloaded: u64,
}

/// A tenant whose last key answer did not apply on the broker, with the
/// `seq` of the last one that did (0 for none in this process).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BehindTenant {
    pub tenant: String,
    pub seq: u64,
}

/// A broker's count of every keyring it holds, by tenant key version, for
/// `PUT /v1/nodes/{node_id}/tenant-key-census`. Kept per node record until
/// the node registers again, is deleted, or an import clears it. See
/// `docs/tenant-key-retirement-design.md`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TenantKeyCensus {
    /// The node record's incarnation and first registration time, so a
    /// report from an earlier process, or from before a delete, is refused.
    pub incarnation: u64,
    pub registered_at_millis: u64,
    /// The storage id the node registered under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_id: Option<String>,
    /// The `seq` of the last key answer the broker applied before it
    /// started counting.
    pub keys_seq: u64,
    pub complete: bool,
    /// Every version some keyring or offloaded segment here names, the
    /// broker's current ones included.
    #[serde(default)]
    pub older: Vec<CensusVersion>,
    /// Tenants with offloaded segments that name no version.
    #[serde(default)]
    pub unsure_tenants: Vec<String>,
    /// Tenants whose last answer did not apply, each with its own `seq`.
    #[serde(default)]
    pub behind: Vec<BehindTenant>,
}

impl TenantKeyCensus {
    /// The key counter this census was taken against for `tenant`: its own
    /// `seq` when it is behind, `keys_seq` otherwise.
    pub fn seq_for(&self, tenant: &str) -> u64 {
        self.behind
            .iter()
            .find(|behind| behind.tenant == tenant)
            .map_or(self.keys_seq, |behind| behind.seq)
    }
}

/// Why a tenant key version cannot be retired now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RetireBlockReason {
    /// Some metadata member is below the level that retires (68).
    MetadataLevel,
    /// The version is the tenant's current one.
    Current,
    /// No node is registered, so nothing has been proven.
    NoNodes,
    /// The node does not report the `tenant_key_retire` fleet feature, so
    /// it would not keep a retired version it still needs.
    OldBuild,
    /// The node has no census from its current registration.
    NeverReported,
    /// The node's census was taken against keys from before the version
    /// stopped being current.
    ReportPredatesRotation,
    /// The node's census is not complete.
    Incomplete,
    /// The node holds keyrings wrapped to the version.
    HoldsKeyrings,
    /// The node has offloaded segments sealed under the version.
    HoldsOffloaded,
    /// The node has offloaded segments of the tenant that name no version.
    Unsure,
}

/// One thing that blocks a retire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RetireBlock {
    /// The node it is about, when it is about one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub reason: RetireBlockReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keyrings: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offloaded: Option<u64>,
}

/// `GET /v1/tenants/{t}/encryption-keys/{kid}/retirement`: whether the
/// version could be retired now, and what blocks it. Also the body of a
/// retire refused with 409.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct KeyRetirement {
    pub kid: String,
    pub retirable: bool,
    pub blocking: Vec<RetireBlock>,
    /// The version is retired already. `retirable` is then false with
    /// nothing blocking, and a retire answers 200.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retired: bool,
}

/// What applying a retire did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetireOutcome {
    /// This retire retired the version. The tenant's keys as they stand.
    Retired { keys: TenantEncryptionKeys },
    /// An earlier retire did; nothing changed. The tenant's keys.
    AlreadyRetired { keys: TenantEncryptionKeys },
    /// The check refused it at apply; nothing changed.
    Refused { check: KeyRetirement },
}
