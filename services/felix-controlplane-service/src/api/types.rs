//! HTTP API request/response types.
//!
//! Defines shared payload shapes for the control-plane REST API and OpenAPI
//! schema generation.
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::model::{
    Cache, CacheChange, ConsistencyLevel, DeliveryGuarantee, Namespace, NamespaceChange,
    NodeLifecycle, RetentionPolicy, Stream, StreamChange, StreamKind, Tenant, TenantChange,
};

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct FeatureFlags {
    pub durable_storage: bool,
    pub tiered_storage: bool,
    pub bridges: bool,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct SystemInfo {
    pub region_id: String,
    pub api_version: String,
    pub features: FeatureFlags,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct HealthStatus {
    pub status: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct Region {
    pub region_id: String,
    pub display_name: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ListRegionsResponse {
    pub items: Vec<Region>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ErrorResponse {
    pub code: String,
    pub message: String,
    pub request_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct TenantCreateRequest {
    pub tenant_id: String,
    pub display_name: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NamespaceCreateRequest {
    pub namespace: String,
    pub display_name: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct StreamCreateRequest {
    pub stream: String,
    pub kind: StreamKind,
    pub shards: u32,
    /// Brokers holding each shard, leader included. Defaults to leader-only.
    #[serde(default = "crate::model::default_replication_factor")]
    pub replication_factor: u32,
    pub retention: RetentionPolicy,
    /// `Quorum` holds each publish's acknowledgement until a majority of the
    /// shard's replicas have it; `Leader` does not wait for them. Omitted
    /// means `Quorum` for a durable stream and `Leader` for one kept in
    /// memory, and on a repeated create it matches the stream's own level.
    /// `Quorum` protects against losing a broker only with a
    /// `replication_factor` of at least 3.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consistency: Option<ConsistencyLevel>,
    pub delivery: DeliveryGuarantee,
    pub durable: bool,
    /// The region the stream's data belongs to. Placement keeps every copy
    /// in it, or in a region it has a bridge to. Omitted means any region.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// The MQTT topic prefix to mount the stream at. Only a durable stream can
    /// be mounted, and no two mounts of a tenant may overlap. Omitted means no
    /// mount.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount: Option<String>,
    /// How routing keys map to shards. Omitted means `jump_hash` once the
    /// `jump_hash_routing` fleet feature is finalized and `modulo` before.
    /// Asking for `jump_hash` before then is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing: Option<crate::model::StreamRouting>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct CacheCreateRequest {
    pub cache: String,
    pub display_name: String,
    /// How many shards to split the keyspace across. Omitted means one.
    #[serde(default = "crate::model::default_cache_shards")]
    pub shards: u32,
    /// How many brokers hold each shard, leader included. Omitted means one.
    #[serde(default = "crate::model::default_cache_replication_factor")]
    pub replication_factor: u32,
    /// The level recorded for the cache. A write is acknowledged once the
    /// shard's group has committed it at either level. Omitted means
    /// `Quorum`, and on a repeated create it matches the cache's own level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consistency: Option<crate::model::ConsistencyLevel>,
}

/// Matches the serde defaults, so a caller that fills in `..Default::default()`
/// gets the same cache a caller that omits the fields from JSON gets. Deriving
/// this instead would default both counts to zero, which places nothing.
impl Default for CacheCreateRequest {
    fn default() -> Self {
        Self {
            cache: String::new(),
            display_name: String::new(),
            shards: crate::model::default_cache_shards(),
            replication_factor: crate::model::default_cache_replication_factor(),
            consistency: None,
        }
    }
}

/// Streams and caches to create in one namespace, all or none.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, Default)]
pub struct ResourceBatchRequest {
    #[serde(default)]
    pub streams: Vec<StreamCreateRequest>,
    #[serde(default)]
    pub caches: Vec<CacheCreateRequest>,
}

/// Every item of a batch, in request order, with what the batch did to it.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct ResourceBatchResponse {
    pub streams: Vec<BatchStream>,
    pub caches: Vec<BatchCache>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct BatchStream {
    pub status: BatchItemStatus,
    pub stream: Stream,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct BatchCache {
    pub status: BatchItemStatus,
    pub cache: Cache,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BatchItemStatus {
    /// The batch created it.
    Created,
    /// It already existed with the same configuration and was left alone.
    Unchanged,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct TenantListResponse {
    pub items: Vec<Tenant>,
    /// Where the next page starts; absent on the last page. Pass it back as
    /// `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct TenantSnapshotResponse {
    pub items: Vec<Tenant>,
    pub next_seq: u64,
    /// The metadata group's id, once recorded, so a broker can tell it has
    /// reached a different group than the one it kept data from. Left out
    /// where there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct TenantChangesResponse {
    pub items: Vec<TenantChange>,
    /// Where to ask from next: the seq after the last item when the page is
    /// full, otherwise the feed's tail.
    pub next_seq: u64,
    /// The metadata group's id, once recorded, so a broker can tell it has
    /// reached a different group than the one it kept data from. Left out
    /// where there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NamespaceListResponse {
    pub items: Vec<Namespace>,
    /// Where the next page starts; absent on the last page. Pass it back as
    /// `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NamespaceSnapshotResponse {
    pub items: Vec<Namespace>,
    pub next_seq: u64,
    /// The metadata group's id, once recorded, so a broker can tell it has
    /// reached a different group than the one it kept data from. Left out
    /// where there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NamespaceChangesResponse {
    pub items: Vec<NamespaceChange>,
    /// Where to ask from next: the seq after the last item when the page is
    /// full, otherwise the feed's tail.
    pub next_seq: u64,
    /// The metadata group's id, once recorded, so a broker can tell it has
    /// reached a different group than the one it kept data from. Left out
    /// where there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
}

/// A created stream, and any warnings about it. `warnings` is left out when
/// empty, so a create with nothing to warn about answers the stream's own
/// fields and nothing else.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct StreamCreateResponse {
    #[serde(flatten)]
    pub stream: Stream,
    /// Advisory only: the stream was created. Set when its replication factor
    /// exceeds the live brokers, since no Raft group forms until
    /// placement names that many.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct StreamListResponse {
    pub items: Vec<Stream>,
    /// Where the next page starts; absent on the last page. Pass it back as
    /// `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct StreamSnapshotResponse {
    pub items: Vec<Stream>,
    pub next_seq: u64,
    /// For each deleted name, the incarnation through which it is deleted:
    /// a broker that missed the delete deletes the data from these. Left out
    /// while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tombstones: Vec<crate::model::StreamTombstone>,
    /// The metadata group's id, once recorded, so a broker can tell it has
    /// reached a different group than the one it kept data from. Left out
    /// where there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// The tenants `items` name that have an encryption key, read after
    /// `items`: a broker opens no shard of these in the clear. Left out
    /// while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub encrypting_tenants: Vec<String>,
    /// The tenant key counter when `encrypting_tenants` was read, as
    /// `GET /v1/encryption-keys` answers it in `seq`. Left out with
    /// `encrypting_tenants`, and before the counter starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encrypting_tenants_seq: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct StreamChangesResponse {
    pub items: Vec<StreamChange>,
    /// Where to ask from next: the seq after the last item when the page is
    /// full, otherwise the feed's tail.
    pub next_seq: u64,
    /// The metadata group's id, once recorded, so a broker can tell it has
    /// reached a different group than the one it kept data from. Left out
    /// where there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// The tenants `items` name that have an encryption key, read after
    /// `items`: a broker opens no shard of these in the clear. Left out
    /// while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub encrypting_tenants: Vec<String>,
    /// The tenant key counter when `encrypting_tenants` was read, as
    /// `GET /v1/encryption-keys` answers it in `seq`. Left out with
    /// `encrypting_tenants`, and before the counter starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encrypting_tenants_seq: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct CacheListResponse {
    pub items: Vec<Cache>,
    /// Where the next page starts; absent on the last page. Pass it back as
    /// `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct CacheSnapshotResponse {
    pub items: Vec<Cache>,
    pub next_seq: u64,
    /// For each deleted name, the incarnation through which it is deleted:
    /// a broker that missed the delete deletes the data from these. Left out
    /// while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tombstones: Vec<crate::model::CacheTombstone>,
    /// The metadata group's id, once recorded, so a broker can tell it has
    /// reached a different group than the one it kept data from. Left out
    /// where there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// The tenants `items` name that have an encryption key, read after
    /// `items`: a broker opens no shard of these in the clear. Left out
    /// while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub encrypting_tenants: Vec<String>,
    /// The tenant key counter when `encrypting_tenants` was read, as
    /// `GET /v1/encryption-keys` answers it in `seq`. Left out with
    /// `encrypting_tenants`, and before the counter starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encrypting_tenants_seq: Option<u64>,
}

/// The cluster's identity, recorded once when the metadata group forms.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct ClusterIdentityResponse {
    /// Left out where there is no group (the in-memory backend).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// `hybrid` or `raft`.
    pub shard_engine: String,
    /// The group recorded its id over streams or caches it already held (an
    /// in-place upgrade), so a broker whose directory holds data and records
    /// no group adopts this one. Left out when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adopts_existing: bool,
}

#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct CacheChangesResponse {
    pub items: Vec<CacheChange>,
    /// Where to ask from next: the seq after the last item when the page is
    /// full, otherwise the feed's tail.
    pub next_seq: u64,
    /// The metadata group's id, once recorded, so a broker can tell it has
    /// reached a different group than the one it kept data from. Left out
    /// where there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// The tenants `items` name that have an encryption key, read after
    /// `items`: a broker opens no shard of these in the clear. Left out
    /// while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub encrypting_tenants: Vec<String>,
    /// The tenant key counter when `encrypting_tenants` was read, as
    /// `GET /v1/encryption-keys` answers it in `seq`. Left out with
    /// `encrypting_tenants`, and before the counter starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encrypting_tenants_seq: Option<u64>,
}

/// A broker's report that it is alive.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NodeHeartbeatRequest {
    /// The reporting process's own incarnation, from its last registration.
    ///
    /// Carried so a heartbeat that was delayed past a restart is rejected
    /// rather than counted for the process that replaced it.
    pub incarnation: u64,
    /// Asks for `assignment_seq` in the answer. Absent from a broker that
    /// does not need it, or predates it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub want_assignment_seq: bool,
    /// The broker's data root and its last synced root sequence, for the
    /// per-shard Raft restore gate. Absent from a broker that runs no Raft
    /// groups, or predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<RootReport>,
    /// The highest placement incarnation the broker has durably
    /// acknowledged in its Raft data root. Absent from a broker with no
    /// Raft root open, or that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_incarnation: Option<u64>,
    /// `registered_at_millis` from the reporting process's registration.
    /// Sending it says the broker understands `register_again`. Absent
    /// from a broker that predates it, which is never told.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registered_at_millis: Option<u64>,
    /// Deleted stream incarnations this broker holds no member of and opens
    /// none of again, answering the `stream_fences` it was given. Absent from
    /// a broker with none, or that predates it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stopped_streams: Vec<crate::model::StreamTombstone>,
    /// As `stopped_streams`, for the `cache_fences` it was given.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stopped_caches: Vec<crate::model::CacheTombstone>,
    /// In-memory stream shards released from this broker that it has
    /// closed, each at the release's generation. Placement names the
    /// successor only once one is reported. Also the shards it closed when
    /// it moved them onto memory groups, each at the generation it served,
    /// which the control plane names it owner of again at the next one.
    /// Absent from a broker with none, or that predates it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub released_shards: Vec<ReleasedShard>,
}

/// An in-memory stream shard a broker closed after the control plane
/// released it, at the release's generation, or when it moved the shard
/// onto a memory group, at the generation it served.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct ReleasedShard {
    pub tenant_id: String,
    pub namespace: String,
    pub stream: String,
    pub shard: u32,
    pub generation: u64,
}

/// A data root's storage id and last synced root sequence, as a heartbeat
/// carries them.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct RootReport {
    /// 32 lowercase hex digits.
    pub storage_id: String,
    pub sequence: u64,
}

/// What the control plane tells a broker in return.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NodeHeartbeatResponse {
    pub node_id: String,
    /// The node's lifecycle as the cluster sees it. A broker that reads `down`
    /// here has been expired and must register again.
    pub lifecycle: NodeLifecycle,
    /// How soon the next heartbeat is expected, so the interval is configured
    /// in one place rather than on every broker.
    pub heartbeat_interval_ms: u64,
    /// Silence beyond this marks the node down.
    pub expiry_timeout_ms: u64,
    /// The fleet features an operator has enabled ([`crate::cluster::fleet`]).
    /// May lag a moment behind a finalize on a Raft follower, so a broker
    /// only ever adds to what it has from this.
    #[serde(default)]
    pub fleet_features: std::collections::BTreeSet<String>,
    /// The shard-assignment feed's `next_seq`, read after this heartbeat was
    /// accepted: every assignment change committed before then has a lower
    /// seq. Only when asked for, and left out by a Raft leader that predates
    /// it. A broker marked down serves again only on routes built from the
    /// feed at or past it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment_seq: Option<u64>,
    /// The control plane's placement incarnation, left out while 0. A
    /// broker acknowledges it on disk before its next heartbeat reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_incarnation: Option<u64>,
    /// The beat came from above the node record's incarnation, as one does
    /// after a restore put back a record older than the broker's last
    /// registration. The broker registers again, keeping its lease, so its
    /// reports count as the record's process. Only for a live node whose
    /// beat sent the record's `registered_at_millis`; left out otherwise.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub register_again: bool,
    /// Deleted stream incarnations whose delete waits on this broker's word
    /// that its members stopped. The broker answers with `stopped_streams`
    /// once it has applied the delete and closed them. Left out while none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stream_fences: Vec<crate::model::StreamTombstone>,
    /// As `stream_fences`, for deleted caches. Left out while none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cache_fences: Vec<crate::model::CacheTombstone>,
}

/// A broker claiming its identity on boot.
///
/// Carries only spec fields. Observed status is the control plane's to set: a
/// broker that could declare itself live could outlive its own expiry.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NodeRegistrationRequest {
    pub node_id: String,
    /// `host:port` the broker-internal QUIC listener is reachable on.
    pub advertise_addr: String,
    /// `host:port` the client-facing QUIC listener is reachable on.
    ///
    /// Optional so that a broker predating client discovery registers exactly
    /// as it did before, and is left out of what clients are told rather than
    /// being refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_addr: Option<String>,
    /// `host:port` Kafka clients are told to connect to. Set only by a broker
    /// running its Kafka listener; absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kafka_addr: Option<String>,
    pub region: String,
    /// The broker's failure domain within its region. Absent from a broker
    /// that predates zones, which is then placed as it always was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    #[serde(default)]
    pub labels: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub capacity: crate::model::NodeCapacity,
    /// The fleet features this broker implements (`felix_common::fleet`).
    /// Absent from a broker that predates them, which reads as none.
    ///
    /// A broker lacking a feature an operator has enabled is refused with
    /// 409, so an enabled feature is never withdrawn by a late joiner.
    #[serde(default)]
    pub features: std::collections::BTreeSet<String>,
    /// The identity of the broker's data directory, 32 lowercase hex digits.
    /// A restart keeps it and a wipe changes it. Absent from a broker that
    /// predates it, and a registration without one clears the stored one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_id: Option<String>,
    /// The storage id this broker rotated from before registering, when its
    /// data directory turned out to be an older copy of itself (its
    /// `replaced-storage` marker). From metadata level 67 a registration
    /// whose rotated-from id was declared dead is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_storage_id: Option<String>,
}

/// What a broker learns from registering.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NodeRegistrationResponse {
    pub node: crate::model::Node,
    /// The cadence expected of this broker, so it is configured in one place.
    pub heartbeat_interval_ms: u64,
    pub expiry_timeout_ms: u64,
    /// The fleet features enabled as of this registration.
    #[serde(default)]
    pub fleet_features: std::collections::BTreeSet<String>,
}

/// Which fleet features the serving brokers support, and which are enabled.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct FleetFeaturesResponse {
    /// Every live or draining broker reported it. Supported is not enabled:
    /// nothing changes until an operator finalizes it.
    pub supported: std::collections::BTreeSet<String>,
    /// Finalized by an operator. Brokers act on these, and a broker lacking
    /// one is refused at registration.
    pub enabled: std::collections::BTreeSet<String>,
    /// How many brokers are live or draining, and so counted.
    pub serving_nodes: usize,
}

/// The outcome, or with `dry_run` the preview, of finalizing a feature.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct FleetFinalizeResponse {
    pub feature: String,
    pub dry_run: bool,
    /// Whether the feature is enabled now. With `dry_run`, whether it
    /// already was.
    pub enabled: bool,
    /// Whether a real finalize would be accepted now.
    pub would_enable: bool,
    /// Serving brokers that did not report the feature. Finalizing is
    /// refused while any are listed.
    pub lacking: Vec<String>,
    /// Features this one is used only alongside that are not enabled yet.
    /// Finalizing is refused while any are listed.
    #[serde(default)]
    pub requires: Vec<String>,
    /// How many brokers are live or draining.
    pub serving_nodes: usize,
}

/// Why a node is or is not a placement candidate.
///
/// The point of the endpoint: "this broker is registered but shards are not
/// landing on it" is otherwise answered by reading a lifecycle string and doing
/// heartbeat arithmetic by hand.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NodePlacement {
    pub eligible: bool,
    /// Whether other brokers may send it requests for the shards it leads:
    /// live or draining, with its heartbeat inside the window. A draining
    /// node takes no new placement but serves each shard until the shard is
    /// handed off.
    #[serde(default)]
    pub routable: bool,
    /// Empty when eligible. One entry per reason it is not.
    pub reasons: Vec<String>,
    /// How long since the last accepted heartbeat, against the control plane's
    /// clock at the time of the request.
    pub heartbeat_age_ms: u64,
}

/// A node as an operator sees it: the record, plus what it means.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct NodeView {
    pub node: crate::model::Node,
    pub placement: NodePlacement,
    /// The highest root sequence the node's heartbeats carried, with the
    /// storage id it was carried for. Only on a single node's detail, and
    /// absent while none is held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_sequence: Option<crate::model::RootSequence>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct NodeListResponse {
    pub items: Vec<NodeView>,
    /// Where the next page starts; absent on the last page. Pass it back as
    /// `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// A shard assignment as the control plane serves it: the stored record with
/// its stream's key mapping alongside.
///
/// The mapping travels with the assignment, not only with the stream catalog,
/// so a broker learns a stream's width and mapping from the same record and
/// can never resolve a key against one without the other.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct RoutedShardAssignment {
    #[serde(flatten)]
    pub assignment: crate::model::ShardAssignment,
    /// The stream's routing. Absent is `modulo`, and always absent for a cache.
    #[serde(
        default,
        skip_serializing_if = "crate::model::StreamRouting::is_modulo"
    )]
    pub routing: crate::model::StreamRouting,
    /// The voters the shard's Raft group should have, with the version a
    /// broker compares targets by. Absent for a hybrid shard, for one with
    /// no target yet, and while some registered broker has not acknowledged
    /// the placement incarnation. The record's own `raft_target`,
    /// `raft_copy_ids` and `raft_floor` are never sent here. The version counts within the
    /// shard at the stream incarnation `incarnation` beside it, so a broker
    /// keys a target by shard key and stream incarnation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<RaftTargetView>,
    /// The target was left out on purpose: some registered broker has not
    /// acknowledged the placement incarnation, a restore landed during the
    /// read, or the read was a confirmed one. A broker then learns nothing
    /// about the shard's target and keeps what it holds. Absent otherwise,
    /// and from a control plane that predates it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub targets_withheld: bool,
}

/// A Raft target as a broker reads it.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct RaftTargetView {
    pub version: RaftTargetVersion,
    /// Copy id by node id.
    pub members: std::collections::BTreeMap<String, u64>,
}

/// Compared by `incarnation`, then `counter`.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, Copy, PartialEq, Eq)]
pub struct RaftTargetVersion {
    /// The placement incarnation the target is current under.
    pub incarnation: u64,
    /// [`crate::model::RaftTarget::counter`].
    pub counter: u64,
}

/// [`crate::model::ShardAssignmentChange`] with [`RoutedShardAssignment`].
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct RoutedShardAssignmentChange {
    pub seq: u64,
    pub op: crate::model::ShardAssignmentChangeOp,
    pub key: crate::model::ShardKey,
    pub assignment: Option<RoutedShardAssignment>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ShardAssignmentListResponse {
    pub items: Vec<RoutedShardAssignment>,
    /// Where the next page starts; absent on the last page. Pass it back as
    /// `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// A [`RoutedShardAssignment`] in a snapshot.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct SnapshotShardAssignment {
    #[serde(flatten)]
    pub assigned: RoutedShardAssignment,
    /// The shard's first assignment: written when the control plane had none
    /// for it, so no set came before this one. The snapshot's counterpart of
    /// an `assigned` change. Absent means not known, never "not first": the
    /// change that would show it may have left the retained log.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub first_assignment: bool,
    /// The set of the assignment right before this one, as the change log
    /// holds it: the generation below, or the one `previous_generation`
    /// names. A broker that learns the shard here takes it as the set this
    /// generation leaves, as a watching broker does from the change before
    /// (#2024). Absent when the change log no longer holds it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<PreviousSet>,
}

/// The set of an assignment a snapshot item replaced.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct PreviousSet {
    pub generation: u64,
    pub leader: String,
    #[serde(default)]
    pub replicas: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub successor: Option<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub fence_storage_ids: std::collections::BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub member_storage_ids: std::collections::BTreeMap<String, String>,
}

impl PreviousSet {
    /// `before`'s set, when it is the assignment right before `current`.
    pub(crate) fn of(
        before: &crate::model::ShardAssignment,
        current: &crate::model::ShardAssignment,
    ) -> Option<Self> {
        let right_before = before.generation.checked_add(1) == Some(current.generation)
            || current.previous_generation == Some(before.generation);
        (before.key == current.key && before.incarnation == current.incarnation && right_before)
            .then(|| Self {
                generation: before.generation,
                leader: before.leader.clone(),
                replicas: before.replicas.clone(),
                successor: before.successor.clone(),
                fence_storage_ids: before.fence_storage_ids.clone(),
                member_storage_ids: before.member_storage_ids.clone(),
            })
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ShardAssignmentSnapshotResponse {
    pub items: Vec<SnapshotShardAssignment>,
    /// Where to start polling changes. A consumer that applies this snapshot and
    /// then polls from here sees every committed change exactly once.
    pub next_seq: u64,
    /// The tenants `items` name that have an encryption key, read after
    /// `items`: a broker opens no shard of these in the clear. Left out
    /// while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub encrypting_tenants: Vec<String>,
    /// The tenant key counter when `encrypting_tenants` was read, as
    /// `GET /v1/encryption-keys` answers it in `seq`. Left out with
    /// `encrypting_tenants`, and before the counter starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encrypting_tenants_seq: Option<u64>,
}

/// A seal leader's report of its shard's seal.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct SealReportRequest {
    pub key: crate::model::ShardKey,
    pub report: crate::model::SealReport,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct SealReportResponse {
    /// This report is the one recorded for the seal. False when the seal no
    /// longer stands.
    pub accepted: bool,
}

/// A broker's Raft copy id for a shard on Raft.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct RaftCopyIdRequest {
    pub key: crate::model::ShardKey,
    /// The id of the copy the broker holds for the shard, the member id it
    /// votes under.
    pub copy_id: u64,
    /// The reporting process's own incarnation, from its last registration.
    /// A report from an earlier process is refused, so a delayed retry of a
    /// wiped copy's old id cannot replace the id its successor reported.
    pub incarnation: u64,
    /// `status.registered_at_millis` from the same registration. A node
    /// registered again after a delete starts at incarnation 0 once more,
    /// so the incarnation alone would match a process from before the
    /// delete.
    pub registered_at_millis: u64,
    /// The stream incarnation of the group the copy is a member of. A
    /// report for another incarnation is refused. With it a shard that
    /// started on Raft takes ids too; without it, only one that switched
    /// from the hybrid. Needs metadata version 41.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard_incarnation: Option<u64>,
    /// The group epoch the copy runs, from its `raft-epoch` file; absent
    /// means 0. A report for another epoch than the shard's is refused.
    /// Needs metadata version 47.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_epoch: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct RaftCopyIdResponse {
    /// The id was new for this broker and is now on the shard's record.
    /// False when the record already held it.
    pub changed: bool,
}

/// The committed log id of each Raft group a broker leads.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct RaftFloorsRequest {
    pub floors: Vec<crate::model::RaftFloorReport>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct RaftFloorsResponse {
    /// How many entries raised a shard's floor. An entry at or below the
    /// floor, or one the control plane skipped, is not counted.
    pub raised: u32,
}

/// A seal leader giving up the seal ordered at `generation`.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct SealGiveUpRequest {
    pub key: crate::model::ShardKey,
    pub generation: u64,
    /// Why, for the control plane's log.
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct SealGiveUpResponse {
    /// This request gave the seal up. False when none stood at that
    /// generation.
    pub given_up: bool,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ShardAssignmentChangesResponse {
    pub items: Vec<RoutedShardAssignmentChange>,
    pub next_seq: u64,
    /// The tenants `items` name that have an encryption key, read after
    /// `items`: a broker opens no shard of these in the clear. Left out
    /// while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub encrypting_tenants: Vec<String>,
    /// The tenant key counter when `encrypting_tenants` was read, as
    /// `GET /v1/encryption-keys` answers it in `seq`. Left out with
    /// `encrypting_tenants`, and before the counter starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encrypting_tenants_seq: Option<u64>,
}

/// Where a move in progress has got to.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ShardMoveStep {
    /// The destination is copying the log; the leader still serves.
    Staged,
    /// The leader has stopped serving; the move waits for its drained report
    /// and then cuts over.
    Fenced,
    /// A follower on a draining node is being replaced; leadership stays.
    Replacing,
    /// A copy is being added to bring the shard back to its replication
    /// factor; leadership stays.
    Restoring,
    /// A Raft shard's leadership is being handed to another member of its
    /// set, as an operator asked. `leader` is the member the group last
    /// reported leading.
    Leading,
}

/// One move or follower replacement in progress.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct ShardMove {
    #[serde(flatten)]
    pub key: crate::model::ShardKey,
    pub leader: String,
    /// The node the shard is moving to, or the follower being copied in.
    /// Absent for a fenced move whose destination died: it cuts over to a
    /// follower that holds the log, or back to the leader.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination: Option<String>,
    /// For a replacement, the follower on the draining node it replaces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacing: Option<String>,
    pub step: ShardMoveStep,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<crate::model::MoveReason>,
    /// The store's clock when the move started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_millis: Option<u64>,
    pub generation: u64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ShardMoveListResponse {
    /// Whether placement's own moves are paused.
    pub paused: bool,
    pub items: Vec<ShardMove>,
}

/// Move a shard's leadership to `destination`.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ShardMoveRequest {
    #[serde(flatten)]
    pub key: crate::model::ShardKey,
    pub destination: String,
    /// Decide the move and answer what it would write, without writing it.
    #[serde(default)]
    pub dry_run: bool,
}

/// The assignment an operator's request wrote, and which step it was.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ShardMoveResponse {
    /// `stage` or `fence` for a start; `cancel` or `retake` for a cancel;
    /// `discard` for an abandoned log.
    pub step: String,
    pub assignment: crate::model::ShardAssignment,
    /// Set when the request was a dry run: `assignment` is what it would
    /// have written, and nothing was.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    /// Failure domains the shard's live copies span now, for a started move,
    /// when any broker the shard may use reports a zone. A broker without a
    /// zone counts as one of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zones_before: Option<usize>,
    /// Failure domains placement expects them to span once the move cuts
    /// over. Below `zones_before`, the move narrows the shard's spread: it is
    /// still started, and logged as a warning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zones_after: Option<usize>,
}

/// One shard in a placement plan.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PlannedShard {
    #[serde(flatten)]
    pub key: crate::model::ShardKey,
    /// `place`, a move step (`stage`, `fence`, `cut_over`, `abandon`,
    /// `timed_out`, `reseat`, `seat`), `waiting`, `settling` (a new shard
    /// waiting for more brokers to register) or `unplaceable`.
    pub action: String,
    /// What the step would write, for `place` and move steps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<crate::model::ShardAssignment>,
    /// Why nothing can be done yet, for `waiting`, `settling` and
    /// `unplaceable`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// What the next placement pass would do, shard by shard. Shards it would
/// leave alone are not listed.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PlacementPlanResponse {
    pub paused: bool,
    pub items: Vec<PlannedShard>,
}

/// One shard's copies against its replication factor.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct ShardReplication {
    #[serde(flatten)]
    pub key: crate::model::ShardKey,
    pub leader: String,
    /// The replication factor the stream or cache asks for.
    pub desired_replicas: u32,
    /// Copies on a serving broker that the shard's group reports voting,
    /// the leader's included. A learner does not count.
    pub current_replicas: u32,
    /// `current_replicas < desired_replicas`.
    pub under_replicated: bool,
    /// Members of the replica set whose broker is not serving.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ShardReplicationResponse {
    /// How many shards are under-replicated, whatever the filter.
    pub under_replicated: usize,
    pub items: Vec<ShardReplication>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PlacementStatusResponse {
    /// Whether placement's own moves are paused.
    pub paused: bool,
}

/// A page of RBAC policy rules, answered when the request names `limit` or
/// `cursor`.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct PolicyListResponse {
    pub items: Vec<crate::auth::rbac::policy_store::PolicyRule>,
    /// Where the next page starts; absent on the last page. Pass it back as
    /// `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// A page of RBAC role assignments, answered when the request names `limit`
/// or `cursor`.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
pub struct GroupingListResponse {
    pub items: Vec<crate::auth::rbac::policy_store::GroupingRule>,
    /// Where the next page starts; absent on the last page. Pass it back as
    /// `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// The RBAC policy listing: every rule as a bare array when the request names
/// neither `limit` nor `cursor`, as it always has, and a page otherwise.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
#[serde(untagged)]
pub enum PolicyListing {
    All(Vec<crate::auth::rbac::policy_store::PolicyRule>),
    Page(PolicyListResponse),
}

/// The RBAC role-assignment listing, shaped as [`PolicyListing`] is.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
#[serde(untagged)]
pub enum GroupingListing {
    All(Vec<crate::auth::rbac::policy_store::GroupingRule>),
    Page(GroupingListResponse),
}
