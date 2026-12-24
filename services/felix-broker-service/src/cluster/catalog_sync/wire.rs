//! The control plane's snapshot and change-feed bodies, as this broker reads
//! them.

use serde::{Deserialize, Serialize};

/// Full snapshot response for streams; used to seed a cold-start broker.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct StreamSnapshotResponse {
    pub(super) items: Vec<Stream>,
    pub(super) next_seq: u64,
    /// The control plane's metadata group. Absent from a control plane with no
    /// group, or one that predates it: no claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) group_id: Option<String>,
    /// For each deleted name, the incarnation through which it is deleted.
    /// Absent from a control plane that predates them.
    #[serde(default)]
    pub(super) tombstones: Vec<StreamTombstone>,
    /// The tenants `items` name that have an encryption key. Absent from a
    /// control plane that predates it: no claim.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) encrypting_tenants: Vec<String>,
    /// The tenant key counter as of `encrypting_tenants`. Absent from a
    /// control plane that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) encrypting_tenants_seq: Option<u64>,
}

/// Every incarnation of a stream up to and including `incarnation` is
/// deleted.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct StreamTombstone {
    pub(super) tenant_id: String,
    pub(super) namespace: String,
    pub(super) stream: String,
    pub(super) incarnation: u64,
}

/// Full snapshot response for caches; used to seed a cold-start broker.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct CacheSnapshotResponse {
    pub(super) items: Vec<Cache>,
    pub(super) next_seq: u64,
    /// The control plane's metadata group. Absent from a control plane with no
    /// group, or one that predates it: no claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) group_id: Option<String>,
    /// For each deleted name, the incarnation through which it is deleted.
    /// Absent from a control plane that predates them.
    #[serde(default)]
    pub(super) tombstones: Vec<CacheTombstone>,
    /// The tenants `items` name that have an encryption key. Absent from a
    /// control plane that predates it: no claim.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) encrypting_tenants: Vec<String>,
    /// The tenant key counter as of `encrypting_tenants`. Absent from a
    /// control plane that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) encrypting_tenants_seq: Option<u64>,
}

/// Every incarnation of a cache up to and including `incarnation` is
/// deleted.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct CacheTombstone {
    pub(super) tenant_id: String,
    pub(super) namespace: String,
    pub(super) cache: String,
    pub(super) incarnation: u64,
}

/// Full snapshot response for tenants; used to seed a cold-start broker.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct TenantSnapshotResponse {
    pub(super) items: Vec<Tenant>,
    pub(super) next_seq: u64,
    /// The control plane's metadata group. Absent from a control plane with no
    /// group, or one that predates it: no claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) group_id: Option<String>,
}

/// Full snapshot response for namespaces; used to seed a cold-start broker.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct NamespaceSnapshotResponse {
    pub(super) items: Vec<Namespace>,
    pub(super) next_seq: u64,
    /// The control plane's metadata group. Absent from a control plane with no
    /// group, or one that predates it: no claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) group_id: Option<String>,
}

/// Incremental change feed response for streams; used after snapshot seeding.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct StreamChangesResponse {
    pub(super) items: Vec<StreamChange>,
    pub(super) next_seq: u64,
    /// The control plane's metadata group. Absent from a control plane with no
    /// group, or one that predates it: no claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) group_id: Option<String>,
    /// The tenants `items` name that have an encryption key. Absent from a
    /// control plane that predates it: no claim.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) encrypting_tenants: Vec<String>,
    /// The tenant key counter as of `encrypting_tenants`. Absent from a
    /// control plane that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) encrypting_tenants_seq: Option<u64>,
}

/// Incremental change feed response for caches; used after snapshot seeding.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct CacheChangesResponse {
    pub(super) items: Vec<CacheChange>,
    pub(super) next_seq: u64,
    /// The control plane's metadata group. Absent from a control plane with no
    /// group, or one that predates it: no claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) group_id: Option<String>,
    /// The tenants `items` name that have an encryption key. Absent from a
    /// control plane that predates it: no claim.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) encrypting_tenants: Vec<String>,
    /// The tenant key counter as of `encrypting_tenants`. Absent from a
    /// control plane that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) encrypting_tenants_seq: Option<u64>,
}

/// Incremental change feed response for tenants; used after snapshot seeding.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct TenantChangesResponse {
    pub(super) items: Vec<TenantChange>,
    pub(super) next_seq: u64,
    /// The control plane's metadata group. Absent from a control plane with no
    /// group, or one that predates it: no claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) group_id: Option<String>,
}

/// Incremental change feed response for namespaces; used after snapshot seeding.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct NamespaceChangesResponse {
    pub(super) items: Vec<NamespaceChange>,
    pub(super) next_seq: u64,
    /// The control plane's metadata group. Absent from a control plane with no
    /// group, or one that predates it: no claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) group_id: Option<String>,
}

/// Represents a single change-feed event for a tenant.
/// - `op` is the operation (Created/Deleted).
/// - `tenant_id` identifies the tenant.
/// - `tenant` is present for Created.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct TenantChange {
    /// Where this change sits in its feed. Absent from a control plane that
    /// predates it, which then advances only by whole pages.
    #[serde(default)]
    pub(super) seq: Option<u64>,
    pub(super) op: TenantChangeOp,
    pub(super) tenant_id: String,
    pub(super) tenant: Option<Tenant>,
}

/// Represents a single change-feed event for a namespace.
/// - `op` is the operation (Created/Deleted).
/// - `key` identifies the namespace (tenant_id + namespace).
/// - `namespace` is present for Created.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct NamespaceChange {
    /// Where this change sits in its feed. Absent from a control plane that
    /// predates it, which then advances only by whole pages.
    #[serde(default)]
    pub(super) seq: Option<u64>,
    pub(super) op: NamespaceChangeOp,
    pub(super) key: NamespaceKey,
    pub(super) namespace: Option<Namespace>,
}

/// Represents a single change-feed event for a stream.
/// - `op` is the operation (Created/Updated/Deleted).
/// - `key` identifies the stream (tenant_id + namespace + stream).
/// - `stream` is present for Created/Updated.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct StreamChange {
    /// Where this change sits in its feed. Absent from a control plane that
    /// predates it, which then advances only by whole pages.
    #[serde(default)]
    pub(super) seq: Option<u64>,
    pub(super) op: StreamChangeOp,
    pub(super) key: StreamKey,
    pub(super) stream: Option<Stream>,
    /// On a `Deleted` change once incarnations are finalized: every
    /// incarnation of the name up to this one is deleted.
    #[serde(default)]
    pub(super) deleted_through: Option<u64>,
}

/// Represents a single change-feed event for a cache.
/// - `op` is the operation (Created/Updated/Deleted).
/// - `key` identifies the cache (tenant_id + namespace + cache).
/// - `cache` is present for Created/Updated.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct CacheChange {
    /// Where this change sits in its feed. Absent from a control plane that
    /// predates it, which then advances only by whole pages.
    #[serde(default)]
    pub(super) seq: Option<u64>,
    pub(super) op: CacheChangeOp,
    pub(super) key: CacheKey,
    pub(super) cache: Option<Cache>,
    /// On a `Deleted` change once cache incarnations are finalized: every
    /// incarnation of the name up to this one is deleted.
    #[serde(default)]
    pub(super) deleted_through: Option<u64>,
}

/// Represents a tenant as registered in the broker registry.
/// Maps to the broker's tenant registry.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Tenant {
    pub(super) tenant_id: String,
}

/// Represents a namespace as registered in the broker registry.
/// Maps to the broker's namespace registry.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Namespace {
    pub(super) tenant_id: String,
    pub(super) namespace: String,
}

/// Represents a stream as registered in the broker registry.
/// Maps to the broker's stream registry.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct Stream {
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    pub(crate) stream: String,
    pub(crate) shards: u32,
    pub(crate) durable: bool,
    /// Absent from a control plane that predates replication, which reads as
    /// `Leader` -- the behaviour every stream had before this existed.
    #[serde(default)]
    pub(crate) consistency: Option<String>,
    /// Absent from a control plane that predates per-stream retention, which
    /// reads as the broker's own bounds.
    #[serde(default)]
    pub(crate) retention: Option<Retention>,
    /// Which creation of this name the stream is. Absent from a control
    /// plane that predates incarnations, which reads as 0.
    #[serde(default)]
    pub(crate) incarnation: u64,
    /// The MQTT topic prefix the stream is mounted at. Absent from a control
    /// plane that predates mounts, and from a stream that has none.
    #[serde(default)]
    pub(crate) mount: Option<String>,
    /// How many brokers hold each shard. Absent from a control plane that
    /// does not send it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) replication_factor: Option<u32>,
}

/// A stream's retention as the control plane stores it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct Retention {
    #[serde(default)]
    pub(crate) max_age_seconds: Option<u64>,
    #[serde(default)]
    pub(crate) max_size_bytes: Option<u64>,
}

impl Stream {
    /// What the broker registers this stream with.
    pub(crate) fn metadata(&self) -> anyhow::Result<felix_broker::StreamMetadata> {
        let retention = self.retention.as_ref();
        // Zero is no bound. The control plane refuses it, and one stored
        // before it did must not fail the whole sync.
        let bound = |value: Option<u64>| value.filter(|value| *value > 0);
        Ok(felix_broker::StreamMetadata {
            durable: self.durable,
            shards: self.shards,
            consistency: super::apply::read_consistency(self.consistency.as_deref())?,
            retention: felix_storage::log::Retention {
                bytes: bound(retention.and_then(|r| r.max_size_bytes)),
                age: bound(retention.and_then(|r| r.max_age_seconds))
                    .map(std::time::Duration::from_secs),
            },
            incarnation: self.incarnation,
            mount: self.mount.clone(),
            replication_factor: self.replication_factor,
        })
    }

    /// The entry a stream registered with `metadata` came from, so
    /// [`Self::metadata`] gives `metadata` back.
    pub(crate) fn of(
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        metadata: &felix_broker::StreamMetadata,
    ) -> Self {
        let retention = &metadata.retention;
        Self {
            tenant_id: tenant_id.to_owned(),
            namespace: namespace.to_owned(),
            stream: stream.to_owned(),
            shards: metadata.shards,
            durable: metadata.durable,
            consistency: Some(consistency_name(metadata.consistency).to_owned()),
            retention: (retention.bytes.is_some() || retention.age.is_some()).then(|| Retention {
                max_age_seconds: retention.age.map(|age| age.as_secs()),
                max_size_bytes: retention.bytes,
            }),
            incarnation: metadata.incarnation,
            mount: metadata.mount.clone(),
            replication_factor: metadata.replication_factor,
        }
    }
}

/// The name [`super::apply::read_consistency`] reads back as `level`.
fn consistency_name(level: felix_broker::ConsistencyLevel) -> &'static str {
    match level {
        felix_broker::ConsistencyLevel::Leader => "Leader",
        felix_broker::ConsistencyLevel::Quorum => "Quorum",
    }
}

/// Represents a cache as registered in the broker registry.
/// Maps to the broker's cache registry.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct Cache {
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    pub(crate) cache: String,
    /// Absent from a control plane that predates cache consistency, which reads
    /// as `Leader`, the only guarantee a cache had before.
    #[serde(default)]
    pub(crate) consistency: Option<String>,
    /// Which creation of this name the cache is. Absent from a control plane
    /// that predates cache incarnations, which reads as 0.
    #[serde(default)]
    pub(crate) incarnation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) replication_factor: Option<u32>,
}

impl Cache {
    /// What the broker registers this cache with.
    pub(crate) fn metadata(&self) -> anyhow::Result<felix_broker::CacheMetadata> {
        Ok(felix_broker::CacheMetadata {
            consistency: super::apply::read_consistency(self.consistency.as_deref())?,
            incarnation: self.incarnation,
            replication_factor: self.replication_factor,
        })
    }

    /// The entry a cache registered with `metadata` came from.
    pub(crate) fn of(
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        metadata: &felix_broker::CacheMetadata,
    ) -> Self {
        Self {
            tenant_id: tenant_id.to_owned(),
            namespace: namespace.to_owned(),
            cache: cache.to_owned(),
            consistency: Some(consistency_name(metadata.consistency).to_owned()),
            incarnation: metadata.incarnation,
            replication_factor: metadata.replication_factor,
        }
    }
}

/// Identifies a stream (tenant_id, namespace, stream).
/// Used as a key in broker registries.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct StreamKey {
    pub(super) tenant_id: String,
    pub(super) namespace: String,
    pub(super) stream: String,
}

/// Identifies a cache (tenant_id, namespace, cache).
/// Used as a key in broker registries.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct CacheKey {
    pub(super) tenant_id: String,
    pub(super) namespace: String,
    pub(super) cache: String,
}

/// Identifies a namespace (tenant_id, namespace).
/// Used as a key in broker registries.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct NamespaceKey {
    pub(super) tenant_id: String,
    pub(super) namespace: String,
}

/// Change operation for tenants.
///
/// Serialized in camelCase for wire compatibility.
/// Only Created and Deleted are valid (no update).
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum TenantChangeOp {
    Created,
    Deleted,
}

/// Change operation for namespaces.
///
/// Serialized in camelCase for wire compatibility.
/// Only Created and Deleted are valid (no update).
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum NamespaceChangeOp {
    Created,
    Deleted,
}

/// Change operation for streams.
///
/// Serialized in camelCase for wire compatibility.
/// Streams may be Created, Updated, or Deleted.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum StreamChangeOp {
    Created,
    Updated,
    Deleted,
}

/// Change operation for caches.
///
/// Serialized in camelCase for wire compatibility.
/// Caches may be Created, Updated, or Deleted.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum CacheChangeOp {
    Created,
    Updated,
    Deleted,
}
