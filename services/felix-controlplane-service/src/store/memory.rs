//! In-memory implementation of the control-plane store.
//!
//! This is the applied state behind [`MetadataStore`](super::MetadataStore), held
//! in memory in `HashMap`s guarded by `tokio::sync::RwLock`. It exists for:
//! - local development and tests (no external dependencies)
//! - deployments where durability is not required
//! - the state machine under the Raft backend, which replicates it
//!
//! # Durability and consistency
//! - **Not durable**: all state is lost on process restart.
//! - **Single-process consistency**: operations are consistent within one process. We use write locks
//!   for mutations and read locks for reads.
//! - **No multi-node coordination**: multiple controlplane instances each have independent state.
//!
//! # Change streams
//! The controlplane exposes two ways to consume state:
//! 1) A full **snapshot** of current state.
//! 2) An incremental **change stream** since a sequence number (`seq`).
//!
//! This store maintains per-entity in-memory change logs with a bounded retention window
//! (`StoreConfig::change_window`). When the window overflows, old changes are evicted.
//! Consumers that fall behind past the window must re-bootstrap via snapshot.
//!
//! # Performance characteristics
//! - Reads are cheap and concurrent (many readers).
//! - Writes are serialized per map/log (write lock per structure).
//! - Deletes cascade by scanning keys to find dependents; this is acceptable for small in-memory
//!   dev workloads but would be inefficient at very large scale.
//!
//! # Metrics
//! This store updates a small set of gauges/counters to keep observability behavior consistent with
//! durable backends.
mod auth;
pub(crate) use auth::install_signing_keys_if_absent;
mod caches;
mod change_log;
mod delete_fences;
mod encryption_keys;
#[cfg(test)]
pub(crate) use encryption_keys::MAX_KEYS_PER_TENANT;
mod export;
mod key_census;
mod namespaces;
mod nodes;
mod pages;
mod port;
mod refresh_tokens;
mod resources;
mod revocations;
mod shards;
pub(crate) use shards::SetHold;
mod streams;
mod switch;
pub(crate) use switch::FloorRules;
mod tenants;

pub(crate) use nodes::{DeadRule, FleetRule};

use felix_common::random::HashMap;
use std::sync::Arc;

use tokio::sync::RwLock;

use super::{ChangeSet, Page, PageRequest, Snapshot, StoreConfig, StoreError, StoreResult};
use crate::auth::felix_token::{SigningKey, TenantSigningKeys};
use crate::auth::idp_registry::IdpIssuerConfig;
use crate::auth::jti::JtiClaim;
use crate::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use crate::auth::refresh_token::{RefreshToken, RefreshTokenTake};
use crate::model::{
    Cache, CacheChange, CacheKey, CachePatchRequest, Namespace, NamespaceChange, NamespaceKey,
    Node, NodeChange, NodeChangeOp, NodeLifecycle, NodePatchRequest, ShardAssignment,
    ShardAssignmentChange, ShardAssignmentChangeOp, ShardKey, ShardKind, Stream, StreamChange,
    StreamKey, StreamPatchRequest, Tenant, TenantChange,
};
use change_log::ChangeLog;

/// In-memory control-plane store.
///
/// ## Data structures
/// - Authoritative state is stored in `HashMap`s.
/// - Change streams are stored in `ChangeLog`s.
///
/// All maps/logs are wrapped in `Arc<RwLock<...>>` so:
/// - the store can be cloned and shared across async request handlers
/// - reads can proceed concurrently
/// - writes are serialized to preserve invariants
///
/// ## Cascading deletes
/// Deleting a tenant/namespace removes dependent namespaces/streams/caches by scanning keys.
/// This keeps behavior correct and predictable for dev/test usage.
/// Durable backends should implement cascades via SQL constraints/transactions.
pub struct InMemoryStore {
    /// Store-level configuration (change window, paging limit, etc.).
    config: StoreConfig,
    /// Failures a test asks for.
    #[cfg(test)]
    pub(crate) faults: Faults,
    /// Authoritative tenant objects keyed by `tenant_id`.
    tenants: Arc<RwLock<HashMap<String, Tenant>>>,
    /// Authoritative namespaces keyed by `(tenant_id, namespace)`.
    namespaces: Arc<RwLock<HashMap<NamespaceKey, Namespace>>>,
    /// Authoritative streams keyed by `(tenant_id, namespace, stream)`.
    streams: Arc<RwLock<HashMap<StreamKey, Stream>>>,
    /// For each deleted stream name, the incarnation through which it is
    /// deleted. Written only once the fleet finalized `stream_incarnations`.
    stream_tombstones: Arc<RwLock<HashMap<StreamKey, u64>>>,
    /// Authoritative caches keyed by `(tenant_id, namespace, cache)`.
    caches: Arc<RwLock<HashMap<CacheKey, Cache>>>,
    /// As `stream_tombstones`, for caches, once the fleet finalized
    /// `cache_incarnations`.
    cache_tombstones: Arc<RwLock<HashMap<CacheKey, u64>>>,
    /// Every stream name deleted, so one is not created again before the
    /// fleet finalized `stream_incarnations` (#1447).
    deleted_stream_names: Arc<RwLock<felix_common::random::HashSet<StreamKey>>>,
    /// As `deleted_stream_names`, for caches and `cache_incarnations`.
    deleted_cache_names: Arc<RwLock<felix_common::random::HashSet<CacheKey>>>,
    /// Deleted stream incarnations whose Raft groups may still commit, by
    /// name. A name here is not created again until its fence completes.
    stream_fences: Arc<RwLock<HashMap<(ShardKind, StreamKey), crate::model::StreamDeleteFence>>>,
    /// Broker membership keyed by `node_id`, with its change log.
    ///
    /// One lock over both, unlike the entities above: a snapshot has to read
    /// the records and the log position as one value, or a change committed
    /// between the two reads is missed by every consumer that resumes from it.
    nodes: Arc<RwLock<NodeState>>,
    /// Committed audit records (`crate::audit`).
    audit: Arc<RwLock<crate::audit::AuditLog>>,
    /// Shard ownership and its change log, under one lock for the same reason
    /// as `nodes`: a snapshot must read records and log position as one value.
    shards: Arc<RwLock<ShardState>>,
    /// What each broker last said about the leaders it cannot reach. As
    /// transient as the reports, and not exported for the same reason.
    /// Bounded change log for tenant changes.
    ///
    /// `next_seq` is per-entity-type (not a global sequence across all entities).
    tenant_changes: Arc<RwLock<ChangeLog<TenantChange>>>,
    /// Bounded change log for namespace changes.
    ///
    /// `next_seq` is per-entity-type (not a global sequence across all entities).
    namespace_changes: Arc<RwLock<ChangeLog<NamespaceChange>>>,
    /// Bounded change log for stream changes.
    ///
    /// `next_seq` is per-entity-type (not a global sequence across all entities).
    stream_changes: Arc<RwLock<ChangeLog<StreamChange>>>,
    /// Bounded change log for cache changes.
    ///
    /// `next_seq` is per-entity-type (not a global sequence across all entities).
    cache_changes: Arc<RwLock<ChangeLog<CacheChange>>>,
    /// Per-tenant identity provider issuer configs.
    idp_issuers: Arc<RwLock<HashMap<String, Vec<IdpIssuerConfig>>>>,
    /// Per-tenant signing keys for Felix tokens.
    tenant_signing_keys: Arc<RwLock<HashMap<String, TenantSigningKeys>>>,
    /// Per-tenant encryption keys for storage at rest, sealed.
    tenant_encryption_keys: Arc<RwLock<HashMap<String, crate::model::TenantEncryptionKeys>>>,
    /// Key ids of tenants deleted at metadata level 70 or above, so brokers
    /// can drop them without mistaking the absence for a shrunken snapshot
    /// (#3956). Lock order: after `tenant_encryption_keys`, before
    /// `tenant_key_counter`.
    deleted_tenant_encryption_keys:
        Arc<RwLock<std::collections::BTreeMap<String, std::collections::BTreeSet<String>>>>,
    /// The tenant key counter and the report floor (level 67). Taken after
    /// the tenant keys and after the nodes, never before either.
    tenant_key_counter: Arc<RwLock<KeyCounter>>,
    /// Per-tenant RBAC policy rules.
    rbac_policies: Arc<RwLock<HashMap<String, Vec<PolicyRule>>>>,
    /// Per-tenant RBAC group bindings.
    rbac_groupings: Arc<RwLock<HashMap<String, Vec<GroupingRule>>>>,
    /// Per-tenant auth bootstrap completion.
    auth_bootstrapped: Arc<RwLock<HashMap<String, bool>>>,
    /// Serializes `bootstrap_tenant_auth`, making the check and the write one
    /// step. Held across the whole operation; nothing else
    /// acquires it, so it cannot deadlock against the field locks above.
    bootstrap_serial: Arc<tokio::sync::Mutex<()>>,
    /// Upstream `jti` values already accepted; see `MetadataStore::claim_jti`.
    used_jtis: Arc<RwLock<crate::auth::jti::UsedJtis>>,
    /// When this store was created, in seconds. Only the store serving
    /// alone reads it; a Raft apply never does.
    started_at: i64,
    /// Refresh tokens keyed by `(tenant_id, token_id)`.
    ///
    /// One lock over the whole map, because `take_refresh_token` has to read a
    /// record and mark it spent without anything in between — a single-use
    /// token checked and then marked under separate locks is a token two
    /// concurrent refreshes can both spend.
    refresh_tokens: Arc<RwLock<HashMap<(String, String), RefreshToken>>>,
    /// Whether placement starts moves of its own; see
    /// `MetadataStore::moves_paused`.
    moves_paused: Arc<RwLock<bool>>,
    /// Principal revocations; see `MetadataStore::revoke_principals`.
    revocations: Arc<RwLock<revocations::Revocations>>,
    /// The group's recorded identity; see `store::identity`.
    identity: Arc<RwLock<Option<crate::store::identity::ClusterIdentity>>>,
    /// Each node's highest root sequence; see
    /// `MetadataStore::root_sequence`.
    root_sequences: Arc<RwLock<std::collections::BTreeMap<String, crate::model::RootSequence>>>,
    /// The placement incarnation and each node's acknowledgement of one;
    /// see `MetadataStore::placement_incarnation`.
    placement: Arc<RwLock<PlacementIncarnation>>,
    /// The engine this instance is configured for, reported where no group
    /// records one.
    shard_engine: String,
    /// Re-form plans, when this store serves the API alone.
    reform_plans: Arc<crate::store::reform::ReformPlans>,
    /// Tenant storage usage table, when this store serves the API alone.
    storage_usage: std::sync::Mutex<crate::store::storage_usage::StorageUsageTable>,
    /// Configured cluster-default, tenant, and namespace storage limits (level 74).
    storage_limits: Arc<RwLock<crate::model::StorageLimits>>,
}

/// The placement incarnation and what each node has acknowledged of it.
#[derive(Debug, Default)]
struct PlacementIncarnation {
    current: u64,
    acks: std::collections::BTreeMap<String, crate::model::PlacementAck>,
}

/// `placement_acked_by` over every registered broker, from guards already
/// held.
fn all_registered_acked(nodes: &NodeState, placement: &PlacementIncarnation) -> bool {
    unacked_brokers(nodes, placement).is_empty()
}

/// The registered brokers that have not acknowledged the placement
/// incarnation, in order.
fn unacked_brokers(nodes: &NodeState, placement: &PlacementIncarnation) -> Vec<String> {
    let acked = placement
        .acks
        .iter()
        .filter(|(node, ack)| {
            nodes
                .records
                .get(*node)
                .is_some_and(|record| record.status.incarnation == ack.node_incarnation)
        })
        .map(|(node, ack)| (node.clone(), ack.incarnation))
        .collect();
    let mut unacked: Vec<String> = nodes
        .records
        .keys()
        .filter(|node| {
            !felix_storage::raft_copy::all_acked_placement_incarnation(
                placement.current,
                [*node],
                &acked,
            )
        })
        .cloned()
        .collect();
    unacked.sort();
    unacked
}

/// Why a re-form's epoch start waits for `unacked`, and what to do about it.
pub(crate) fn epoch_target_waits(unacked: &[String]) -> String {
    format!(
        "{} not acknowledged the placement incarnation, and the epoch's Raft target waits for \
         every registered broker; a running broker does so once it reaches the control plane, \
         so try again. If one is gone for good, declare it dead and delete its node, or if a \
         shard still names it, declare it dead first and then start a broker under its node id \
         on an empty data directory",
        match unacked {
            [one] => format!("{one} has"),
            many => format!("{} have", many.join(", ")),
        }
    )
}

/// Heartbeats repeat a refused acknowledgement, so the warning is limited to
/// once per node per minute.
fn out_of_bound_warning_due(node_id: &str) -> bool {
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, Instant};
    static LAST: OnceLock<Mutex<std::collections::HashMap<String, Instant>>> = OnceLock::new();
    let mut last = LAST.get_or_init(Default::default).lock().expect("warn log");
    let now = Instant::now();
    match last.get(node_id) {
        Some(at) if now.duration_since(*at) < Duration::from_secs(60) => false,
        _ => {
            last.insert(node_id.to_string(), now);
            true
        }
    }
}

/// Whether `heard` may be kept at all: from the node's current process
/// (`current_process`, the incarnation its record holds), and not so far above
/// `current` that it could walk the incarnation to its limit
/// ([`felix_storage::raft_copy::MAX_PLACEMENT_ACK_AHEAD`]). Applied, so a
/// late beat of an earlier process cannot replace a later one's.
pub(crate) fn placement_ack_heard(
    node_id: &str,
    current_process: Option<u64>,
    current: u64,
    heard: &crate::model::PlacementAck,
) -> bool {
    if current_process != Some(heard.node_incarnation) {
        return false;
    }
    if !felix_storage::raft_copy::placement_ack_in_bound(current, heard.incarnation) {
        if out_of_bound_warning_due(node_id) {
            tracing::warn!(
                node_id,
                acknowledged = heard.incarnation,
                current,
                "refused a placement acknowledgement far above the control plane's incarnation",
            );
        }
        return false;
    }
    true
}

impl InMemoryStore {
    /// Keep no target history until [`Self::record_targets`] turns it on,
    /// as a Raft state machine starts. Called before the store is shared.
    pub(crate) fn without_target_history(&self) {
        if let Ok(mut shards) = self.shards.try_write() {
            shards.records_targets = false;
            shards.issued.clear();
        }
    }

    /// Record each shard's stored targets for delete fences from now on,
    /// or stop. The Raft state machine sets it from its applied level.
    /// Turn the target history on, as the first applied level-57 entry does,
    /// seeded with each shard's last reported committed voters and its
    /// current target. Every member applies that entry at the same index
    /// from the same records, so all of them seed the same history.
    pub(crate) async fn start_target_history(&self) {
        let mut shards = self.shards.write().await;
        if shards.records_targets {
            return;
        }
        shards.records_targets = true;
        let mut keys: Vec<ShardKey> = shards.records.keys().cloned().collect();
        keys.sort_by(|a, b| {
            (
                a.kind == ShardKind::Cache,
                &a.tenant_id,
                &a.namespace,
                &a.stream,
                a.shard,
            )
                .cmp(&(
                    b.kind == ShardKind::Cache,
                    &b.tenant_id,
                    &b.namespace,
                    &b.stream,
                    b.shard,
                ))
        });
        for key in keys {
            let assignment = shards.records[&key].clone();
            if let Some(voters) = assignment
                .raft
                .voters()
                .filter(|voters| voters.incarnation == assignment.incarnation)
            {
                let set: std::collections::BTreeSet<String> =
                    voters.members.keys().cloned().collect();
                let issued = shards.issued.entry(key.clone()).or_insert_with(|| {
                    crate::model::IssuedTargets {
                        key: key.clone(),
                        incarnation: assignment.incarnation,
                        sets: Vec::new(),
                    }
                });
                if !set.is_empty() && !issued.sets.contains(&set) {
                    issued.sets.push(set);
                }
            }
            shards.note_target(&key, &assignment);
        }
    }

    pub(crate) async fn record_targets(&self, on: bool) {
        let mut shards = self.shards.write().await;
        if shards.records_targets && !on {
            shards.issued.clear();
        }
        shards.records_targets = on;
    }

    /// [`MetadataStore::create_tenant`] as applied.
    pub(crate) async fn apply_create_tenant(&self, tenant: Tenant) -> StoreResult<Tenant> {
        tenants::create_tenant(self, tenant).await
    }

    /// [`MetadataStore::create_namespace`] as applied.
    pub(crate) async fn apply_create_namespace(
        &self,
        namespace: Namespace,
    ) -> StoreResult<Namespace> {
        namespaces::create_namespace(self, namespace).await
    }

    /// [`MetadataStore::delete_tenant`], taking `cleanup` of its shards.
    pub(crate) async fn apply_delete_tenant(
        &self,
        tenant_id: &str,
        cleanup: ShardCleanup,
        decide: Decide,
        fence: bool,
        fence_memory: bool,
        retire_keys: bool,
    ) -> StoreResult<()> {
        tenants::delete_tenant(
            self,
            tenant_id,
            cleanup,
            decide,
            fence,
            fence_memory,
            retire_keys,
        )
        .await
    }

    /// [`MetadataStore::delete_namespace`], taking `cleanup` of its shards.
    pub(crate) async fn apply_delete_namespace(
        &self,
        key: &NamespaceKey,
        cleanup: ShardCleanup,
        decide: Decide,
        fence: bool,
        fence_memory: bool,
    ) -> StoreResult<()> {
        namespaces::delete_namespace(self, key, cleanup, decide, fence, fence_memory).await
    }

    /// [`MetadataStore::create_stream`], with incarnations decided by `decide`.
    pub(crate) async fn apply_create_stream(
        &self,
        stream: Stream,
        decide: Decide,
    ) -> StoreResult<Stream> {
        streams::create_stream(self, stream, decide).await
    }

    /// [`MetadataStore::patch_stream`]. `fence`: a change of consistency
    /// or durability advances the placement token, as every backend does
    /// once a Raft group can apply it.
    pub(crate) async fn apply_patch_stream(
        &self,
        key: &StreamKey,
        patch: StreamPatchRequest,
        fence: bool,
    ) -> StoreResult<Stream> {
        streams::patch_stream(self, key, patch, fence).await
    }

    /// [`MetadataStore::create_cache`], with incarnations decided by `decide`.
    pub(crate) async fn apply_create_cache(
        &self,
        cache: Cache,
        decide: Decide,
    ) -> StoreResult<Cache> {
        caches::create_cache(self, cache, decide).await
    }

    /// [`MetadataStore::create_resources`], with incarnations decided by
    /// `decide`.
    pub(crate) async fn apply_create_resources(
        &self,
        streams: Vec<Stream>,
        caches: Vec<Cache>,
        decide: Decide,
    ) -> StoreResult<(Vec<Stream>, Vec<Cache>)> {
        resources::create_resources(self, streams, caches, decide).await
    }

    /// [`MetadataStore::delete_stream`], taking `cleanup` of its shards.
    pub(crate) async fn apply_delete_stream(
        &self,
        key: &StreamKey,
        cleanup: ShardCleanup,
        decide: Decide,
        fence: bool,
        fence_memory: bool,
    ) -> StoreResult<()> {
        streams::delete_stream(self, key, cleanup, decide, fence, fence_memory).await
    }

    /// [`MetadataStore::record_stream_stopped`], as a Raft entry applies it.
    pub(crate) async fn apply_record_stream_stopped(
        &self,
        node_id: &str,
        kind: ShardKind,
        key: &StreamKey,
        incarnation: u64,
    ) -> bool {
        delete_fences::stopped(self, node_id, kind, key, incarnation).await
    }

    /// [`MetadataStore::patch_cache`] as applied.
    pub(crate) async fn apply_patch_cache(
        &self,
        key: &CacheKey,
        patch: CachePatchRequest,
    ) -> StoreResult<Cache> {
        caches::patch_cache(self, key, patch).await
    }

    /// [`MetadataStore::delete_cache`], taking `cleanup` of its shards.
    pub(crate) async fn apply_delete_cache(
        &self,
        key: &CacheKey,
        cleanup: ShardCleanup,
        decide: Decide,
        fence: bool,
    ) -> StoreResult<()> {
        caches::delete_cache(self, key, cleanup, decide, fence).await
    }

    /// [`MetadataStore::register_node`], with the fleet check optional
    /// for the Raft apply of entries that predate it.
    pub(crate) async fn apply_register_node(
        &self,
        node: Node,
        rule: FleetRule,
        dead: DeadRule<'_>,
    ) -> StoreResult<Node> {
        nodes::register_node(self, node, rule, dead).await
    }

    /// `RecordAudit`: append, on every member alike.
    /// The deterministic half of `MetadataStore::claim_jti`, which a Raft apply
    /// calls: it reads only its arguments and the record.
    pub(crate) async fn apply_claim_jti(
        &self,
        issuer: &str,
        jti: &str,
        until: i64,
        now_secs: i64,
    ) -> JtiClaim {
        self.used_jtis.write().await.claim(
            issuer,
            jti,
            until,
            now_secs,
            crate::auth::jti::MAX_TRACKED_JTIS_PER_ISSUER,
        )
    }

    pub(crate) async fn apply_record_audit(&self, entries: Vec<crate::audit::AuditEntry>) {
        self.audit.write().await.append(entries);
    }

    /// The audit log, for an import to keep (an import replaces the store,
    /// never its record of who did what).
    pub(crate) async fn audit_log(&self) -> crate::audit::AuditLog {
        self.audit.read().await.clone()
    }

    /// `DeclareNodeDead`, decided against this member's node record.
    pub(crate) async fn apply_declare_node_dead(
        &self,
        node_id: &str,
        unstored: bool,
    ) -> StoreResult<crate::model::DeclaredDead> {
        nodes::declare_node_dead(self, node_id, unstored).await
    }

    /// `RecordClusterIdentity`: the first identity recorded stays, and every
    /// later one is answered with it.
    pub(crate) async fn apply_record_identity(
        &self,
        proposed: crate::store::identity::ClusterIdentity,
    ) -> crate::store::identity::ClusterIdentity {
        self.identity.write().await.get_or_insert(proposed).clone()
    }

    /// Whether the store holds, or has held, a stream or a cache: what a
    /// broker could have data for.
    pub(crate) async fn held_data_catalog(&self) -> bool {
        !self.streams.read().await.is_empty()
            || !self.caches.read().await.is_empty()
            || self.stream_changes.read().await.next_seq > 0
            || self.cache_changes.read().await.next_seq > 0
    }

    /// The identity recorded so far, if any.
    pub(crate) async fn recorded_identity(
        &self,
    ) -> Option<crate::store::identity::ClusterIdentity> {
        self.identity.read().await.clone()
    }

    /// Forget every deleted name, so a test can replace a fixture's stream
    /// under the same name before the finalize.
    #[cfg(test)]
    pub(crate) async fn forget_deleted_names(&self) {
        self.deleted_stream_names.write().await.clear();
        self.deleted_cache_names.write().await.clear();
    }

    /// The engine this instance reports as the cluster's, which a store with
    /// no group has no record to say otherwise.
    pub fn with_shard_engine(mut self, shard_engine: &str) -> Self {
        self.shard_engine = shard_engine.to_string();
        self
    }

    pub fn new(config: StoreConfig) -> Self {
        let capacity = config.change_window();
        // The change window is a retention bound for incremental sync consumers.
        // Once capacity is exceeded, oldest changes are evicted.
        Self {
            config,
            #[cfg(test)]
            faults: Faults::default(),
            tenants: Arc::new(RwLock::new(HashMap::default())),
            namespaces: Arc::new(RwLock::new(HashMap::default())),
            streams: Arc::new(RwLock::new(HashMap::default())),
            stream_tombstones: Arc::new(RwLock::new(HashMap::default())),
            caches: Arc::new(RwLock::new(HashMap::default())),
            cache_tombstones: Arc::new(RwLock::new(HashMap::default())),
            deleted_stream_names: Default::default(),
            deleted_cache_names: Default::default(),
            stream_fences: Arc::new(RwLock::new(HashMap::default())),
            audit: Default::default(),
            nodes: Arc::new(RwLock::new(NodeState {
                records: HashMap::default(),
                changes: ChangeLog::new(capacity),
                fleet_enabled: Default::default(),
                dead: Default::default(),
                censuses: Default::default(),
            })),
            shards: Arc::new(RwLock::new(ShardState {
                records: HashMap::default(),
                changes: ChangeLog::new(capacity),
                unplaced: Default::default(),
                placement: PlacementState::default(),
                written: Arc::new(tokio::sync::watch::Sender::new(0)),
                issued: HashMap::default(),
                records_targets: true,
            })),
            tenant_changes: Arc::new(RwLock::new(ChangeLog::new(capacity))),
            namespace_changes: Arc::new(RwLock::new(ChangeLog::new(capacity))),
            stream_changes: Arc::new(RwLock::new(ChangeLog::new(capacity))),
            cache_changes: Arc::new(RwLock::new(ChangeLog::new(capacity))),
            idp_issuers: Arc::new(RwLock::new(HashMap::default())),
            tenant_signing_keys: Arc::new(RwLock::new(HashMap::default())),
            tenant_encryption_keys: Arc::new(RwLock::new(HashMap::default())),
            deleted_tenant_encryption_keys: Default::default(),
            tenant_key_counter: Default::default(),
            rbac_policies: Arc::new(RwLock::new(HashMap::default())),
            rbac_groupings: Arc::new(RwLock::new(HashMap::default())),
            auth_bootstrapped: Arc::new(RwLock::new(HashMap::default())),
            bootstrap_serial: Arc::new(tokio::sync::Mutex::new(())),
            refresh_tokens: Arc::new(RwLock::new(HashMap::default())),
            used_jtis: Default::default(),
            started_at: chrono::Utc::now().timestamp(),
            moves_paused: Arc::new(RwLock::new(false)),
            revocations: Arc::new(RwLock::new(Default::default())),
            identity: Default::default(),
            root_sequences: Default::default(),
            placement: Default::default(),
            shard_engine: "hybrid".to_string(),
            reform_plans: Default::default(),
            storage_usage: Default::default(),
            storage_limits: Default::default(),
        }
    }

    pub(crate) async fn storage_limits(&self) -> crate::model::StorageLimits {
        self.storage_limits.read().await.clone()
    }

    async fn require_storage_quotas_feature(&self) -> StoreResult<()> {
        if self
            .nodes
            .read()
            .await
            .fleet_enabled
            .contains(felix_common::fleet::STORAGE_QUOTAS.name())
        {
            Ok(())
        } else {
            Err(StoreError::Conflict(
                "storage_quotas fleet feature must be finalized before setting storage limits"
                    .into(),
            ))
        }
    }

    pub(crate) async fn apply_set_default_storage_limit(
        &self,
        bytes: Option<u64>,
    ) -> StoreResult<()> {
        if bytes.is_some() {
            self.require_storage_quotas_feature().await?;
        }
        self.storage_limits.write().await.default_bytes = bytes;
        Ok(())
    }

    pub(crate) async fn apply_set_tenant_storage_limit(
        &self,
        tenant_id: &str,
        limit: Option<crate::model::TenantStorageLimit>,
    ) -> StoreResult<()> {
        if !self.tenant_exists(tenant_id).await? {
            return Err(StoreError::NotFound("tenant".into()));
        }
        if limit.is_some() {
            self.require_storage_quotas_feature().await?;
        }
        let mut limits = self.storage_limits.write().await;
        match limit {
            Some(limit) => {
                limits.tenants.insert(tenant_id.to_string(), limit);
            }
            None => {
                limits.tenants.remove(tenant_id);
            }
        }
        Ok(())
    }

    pub(crate) async fn apply_set_namespace_storage_limit(
        &self,
        tenant_id: &str,
        namespace: &str,
        bytes: Option<u64>,
    ) -> StoreResult<()> {
        if !self.tenant_exists(tenant_id).await? {
            return Err(StoreError::NotFound("tenant".into()));
        }
        let key = NamespaceKey {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
        };
        if !self.namespaces.read().await.contains_key(&key) {
            return Err(StoreError::NotFound("namespace".into()));
        }
        if bytes.is_some() {
            self.require_storage_quotas_feature().await?;
        }
        let mut limits = self.storage_limits.write().await;
        match bytes {
            Some(bytes) => {
                limits
                    .namespaces
                    .insert((tenant_id.to_string(), namespace.to_string()), bytes);
            }
            None => {
                limits.remove_namespace(tenant_id, namespace);
            }
        }
        Ok(())
    }

    pub(crate) fn prune_storage_usage(
        &self,
        scope: &crate::store::storage_usage::StorageUsagePrune,
    ) {
        self.storage_usage
            .lock()
            .expect("storage usage lock")
            .prune(scope);
    }

    pub(crate) async fn storage_catalog_view(&self) -> crate::store::storage_usage::CatalogView {
        let assignments: Vec<ShardAssignment> =
            self.shards.read().await.records.values().cloned().collect();
        let streams: Vec<Stream> = self.streams.read().await.values().cloned().collect();
        let caches: Vec<Cache> = self.caches.read().await.values().cloned().collect();
        let limits = self.storage_limits.read().await.clone();
        crate::store::storage_usage::CatalogView::from_parts(assignments, &streams, &caches, limits)
    }

    /// Forget every shard assignment belonging to a stream or cache that has
    /// just been deleted.
    ///
    /// Ownership records for shards that no longer exist leave placement
    /// chasing ghosts.
    ///
    /// [`ShardCleanup::Unassign`] records an unassignment for each shard: a broker follows the shard change log, not the stream's,
    /// and without one keeps leading a shard of a stream that is gone (#1435).
    ///
    /// Anything but [`ShardCleanup::Legacy`] also drops the shards' replica
    /// reports: a name created again can start at
    /// the same generation after a restore, and the old log's report would
    /// read as the new one's.
    async fn drop_shard_assignments_for(
        &self,
        kind: ShardKind,
        tenant_id: &str,
        namespace: &str,
        name: &str,
        cleanup: ShardCleanup,
    ) {
        let of_it = |key: &ShardKey| {
            key.kind == kind
                && key.tenant_id == tenant_id
                && key.namespace == namespace
                && key.stream == name
        };
        let mut state = self.shards.write().await;
        let mut dropped: Vec<ShardKey> = state
            .records
            .keys()
            .filter(|key| of_it(key))
            .cloned()
            .collect();
        state.records.retain(|key, _| !of_it(key));
        state.issued.retain(|key, _| !of_it(key));
        if cleanup == ShardCleanup::Unassign {
            // Sorted so every Raft member records them at the same seqs.
            dropped.sort_by_key(|key| key.shard);
            for key in &dropped {
                state.record(ShardAssignmentChangeOp::Unassigned, key, None);
            }
        }
    }

    fn limit(&self) -> usize {
        // Max number of changes returned per `*_changes()` call.
        // This prevents unbounded responses and keeps polling predictable.
        self.config.changes_limit as usize
    }
}

impl InMemoryStore {
    pub(crate) async fn apply_patch_node(
        &self,
        node_id: &str,
        patch: NodePatchRequest,
    ) -> StoreResult<Node> {
        nodes::patch_node(self, node_id, patch).await
    }

    pub(crate) async fn apply_delete_node(
        &self,
        node_id: &str,
        needs_dead: bool,
    ) -> StoreResult<()> {
        nodes::delete_node(self, node_id, needs_dead).await
    }

    pub(crate) async fn apply_expire_stale_nodes(
        &self,
        expiry_before_millis: u64,
    ) -> StoreResult<Vec<Node>> {
        nodes::expire_stale_nodes(self, expiry_before_millis).await
    }

    pub(crate) async fn apply_set_node_lifecycle(
        &self,
        node_id: &str,
        lifecycle: NodeLifecycle,
    ) -> StoreResult<Option<Node>> {
        nodes::set_node_lifecycle(self, node_id, lifecycle).await
    }

    pub(crate) async fn apply_set_moves_paused(&self, paused: bool) -> StoreResult<()> {
        *self.moves_paused.write().await = paused;
        Ok(())
    }

    pub(crate) async fn apply_delete_shard_assignment(&self, key: &ShardKey) -> StoreResult<()> {
        shards::delete_shard_assignment(self, key).await
    }

    pub(crate) async fn apply_finalize_fleet_feature(
        &self,
        feature: &str,
    ) -> StoreResult<std::collections::BTreeSet<String>> {
        #[cfg(test)]
        Faults::take(&self.faults.fleet_finalizes)?;
        nodes::finalize_fleet_feature(self, feature).await
    }
}

impl InMemoryStore {
    pub(crate) async fn list_tenants(&self) -> StoreResult<Vec<Tenant>> {
        tenants::list_tenants(self).await
    }

    pub(crate) async fn list_tenants_page(
        &self,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Tenant>> {
        pages::tenants(self, page).await
    }

    pub(crate) async fn tenant_snapshot(&self) -> StoreResult<Snapshot<Tenant>> {
        tenants::tenant_snapshot(self).await
    }

    pub(crate) async fn tenant_changes(&self, since: u64) -> StoreResult<ChangeSet<TenantChange>> {
        tenants::tenant_changes(self, since).await
    }

    pub(crate) async fn list_namespaces(&self, tenant_id: &str) -> StoreResult<Vec<Namespace>> {
        namespaces::list_namespaces(self, tenant_id).await
    }

    pub(crate) async fn list_namespaces_page(
        &self,
        tenant_id: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Namespace>> {
        pages::namespaces(self, tenant_id, page).await
    }

    pub(crate) async fn namespace_snapshot(&self) -> StoreResult<Snapshot<Namespace>> {
        namespaces::namespace_snapshot(self).await
    }

    pub(crate) async fn namespace_changes(
        &self,
        since: u64,
    ) -> StoreResult<ChangeSet<NamespaceChange>> {
        namespaces::namespace_changes(self, since).await
    }

    pub(crate) async fn list_streams(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> StoreResult<Vec<Stream>> {
        streams::list_streams(self, tenant_id, namespace).await
    }

    pub(crate) async fn count_tenant_streams(&self, tenant_id: &str) -> StoreResult<usize> {
        streams::count_tenant_streams(self, tenant_id).await
    }

    pub(crate) async fn list_streams_page(
        &self,
        tenant_id: &str,
        namespace: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Stream>> {
        pages::streams(self, tenant_id, namespace, page).await
    }

    pub(crate) async fn get_stream(&self, key: &StreamKey) -> StoreResult<Stream> {
        streams::get_stream(self, key).await
    }

    pub(crate) async fn stream_delete_fences(
        &self,
    ) -> StoreResult<Vec<crate::model::StreamDeleteFence>> {
        Ok(delete_fences::all(self).await)
    }

    pub(crate) async fn stream_snapshot(&self) -> StoreResult<Snapshot<Stream>> {
        streams::stream_snapshot(self).await
    }

    pub(crate) async fn stream_tombstones(
        &self,
    ) -> StoreResult<Vec<crate::model::StreamTombstone>> {
        Ok(streams::stream_tombstones(self).await)
    }

    pub(crate) async fn stream_changes(&self, since: u64) -> StoreResult<ChangeSet<StreamChange>> {
        streams::stream_changes(self, since).await
    }

    pub(crate) async fn list_caches(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> StoreResult<Vec<Cache>> {
        caches::list_caches(self, tenant_id, namespace).await
    }

    pub(crate) async fn list_caches_page(
        &self,
        tenant_id: &str,
        namespace: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Cache>> {
        pages::caches(self, tenant_id, namespace, page).await
    }

    pub(crate) async fn get_cache(&self, key: &CacheKey) -> StoreResult<Cache> {
        caches::get_cache(self, key).await
    }

    pub(crate) async fn cache_snapshot(&self) -> StoreResult<Snapshot<Cache>> {
        caches::cache_snapshot(self).await
    }

    pub(crate) async fn cache_tombstones(&self) -> StoreResult<Vec<crate::model::CacheTombstone>> {
        Ok(caches::cache_tombstones(self).await)
    }

    pub(crate) async fn deleted_stream_names(&self) -> StoreResult<Vec<StreamKey>> {
        Ok(streams::deleted_stream_names(self).await)
    }

    pub(crate) async fn deleted_cache_names(&self) -> StoreResult<Vec<CacheKey>> {
        Ok(caches::deleted_cache_names(self).await)
    }

    pub(crate) async fn cache_changes(&self, since: u64) -> StoreResult<ChangeSet<CacheChange>> {
        caches::cache_changes(self, since).await
    }

    pub(crate) async fn enabled_fleet_features(
        &self,
    ) -> StoreResult<std::collections::BTreeSet<String>> {
        Ok(self.nodes.read().await.fleet_enabled.clone())
    }

    pub(crate) async fn declared_dead(&self) -> StoreResult<Vec<crate::model::DeclaredDead>> {
        Ok(self.nodes.read().await.dead.iter().cloned().collect())
    }

    pub(crate) async fn audit_records(
        &self,
        after: u64,
        limit: usize,
    ) -> StoreResult<crate::audit::AuditPage> {
        Ok(self.audit.read().await.page(after, limit))
    }

    pub(crate) async fn get_node(&self, node_id: &str) -> StoreResult<Node> {
        nodes::get_node(self, node_id).await
    }

    pub(crate) async fn list_nodes(&self) -> StoreResult<Vec<Node>> {
        nodes::list_nodes(self).await
    }

    pub(crate) async fn list_nodes_page(
        &self,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Node>> {
        pages::nodes(self, page).await
    }

    pub(crate) async fn clamp_future_heartbeats(&self, now_millis: u64) -> StoreResult<u64> {
        nodes::clamp_future_heartbeats(self, now_millis).await
    }

    pub(crate) async fn node_snapshot(&self) -> StoreResult<Snapshot<Node>> {
        nodes::node_snapshot(self).await
    }

    pub(crate) async fn node_changes(&self, since: u64) -> StoreResult<ChangeSet<NodeChange>> {
        nodes::node_changes(self, since).await
    }

    pub(crate) async fn get_shard_assignment(
        &self,
        key: &ShardKey,
    ) -> StoreResult<ShardAssignment> {
        #[cfg(test)]
        Faults::take(&self.faults.shard_reads)?;
        shards::get_shard_assignment(self, key).await
    }

    pub(crate) async fn confirmed_shard_assignment_head(&self) -> StoreResult<Option<u64>> {
        Ok(Some(self.shards.read().await.changes.next_seq))
    }

    pub(crate) async fn list_shard_assignments(&self) -> StoreResult<Vec<ShardAssignment>> {
        shards::list_shard_assignments(self).await
    }

    pub(crate) async fn list_shard_assignments_page(
        &self,
        leader: Option<&str>,
        page: PageRequest<ShardKey>,
    ) -> StoreResult<Page<ShardAssignment>> {
        pages::shard_assignments(self, leader, page).await
    }

    pub(crate) async fn list_shard_assignments_for_node(
        &self,
        node_id: &str,
    ) -> StoreResult<Vec<ShardAssignment>> {
        shards::list_shard_assignments_for_node(self, node_id).await
    }

    pub(crate) async fn shard_assignment_snapshot(&self) -> StoreResult<Snapshot<ShardAssignment>> {
        shards::shard_assignment_snapshot(self).await
    }

    pub(crate) async fn first_shard_assignments(&self) -> StoreResult<Vec<(ShardKey, u64, u64)>> {
        shards::first_shard_assignments(self).await
    }

    pub(crate) async fn previous_shard_assignments(&self) -> StoreResult<Vec<ShardAssignment>> {
        shards::previous_shard_assignments(self).await
    }

    pub(crate) async fn shard_assignment_changes(
        &self,
        since: u64,
    ) -> StoreResult<ChangeSet<ShardAssignmentChange>> {
        shards::shard_assignment_changes(self, since).await
    }

    pub(crate) async fn watch_shard_assignment_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.shards.read().await.written.subscribe()
    }

    pub(crate) async fn root_sequence(
        &self,
        node_id: &str,
    ) -> StoreResult<Option<crate::model::RootSequence>> {
        Ok(self.root_sequences.read().await.get(node_id).cloned())
    }

    pub(crate) async fn record_root_sequence(
        &self,
        node_id: &str,
        heard: crate::model::RootSequence,
    ) -> StoreResult<bool> {
        let mut held = self.root_sequences.write().await;
        if !crate::model::RootSequence::moved_by(held.get(node_id), &heard) {
            return Ok(false);
        }
        held.insert(node_id.to_string(), heard);
        Ok(true)
    }

    pub(crate) async fn root_sequences(
        &self,
    ) -> StoreResult<Vec<(String, crate::model::RootSequence)>> {
        Ok(self
            .root_sequences
            .read()
            .await
            .iter()
            .map(|(node, held)| (node.clone(), held.clone()))
            .collect())
    }

    pub(crate) async fn placement_incarnation(&self) -> StoreResult<u64> {
        Ok(self.placement.read().await.current)
    }

    pub(crate) async fn record_placement_ack(
        &self,
        node_id: &str,
        heard: crate::model::PlacementAck,
    ) -> StoreResult<bool> {
        // The node lock is held so a registration cannot start a new process
        // between the check and the write.
        let nodes = self.nodes.read().await;
        let mut placement = self.placement.write().await;
        let current_process = nodes
            .records
            .get(node_id)
            .map(|node| node.status.incarnation);
        if !placement_ack_heard(node_id, current_process, placement.current, &heard)
            || !crate::model::PlacementAck::moved_by(placement.acks.get(node_id), &heard)
        {
            return Ok(false);
        }
        // A broker that acknowledged more than this store ever issued saw a
        // control plane this one was not restored from. Moving past it keeps
        // a delete told there from passing as current here.
        if heard.incarnation > placement.current {
            // In bound, so at least MAX - MAX_PLACEMENT_ACK_AHEAD is left.
            placement.current = felix_storage::raft_copy::restored_placement_incarnation(
                placement.current,
                heard.incarnation,
            )
            .ok_or_else(|| {
                super::StoreError::Conflict("the placement incarnation is at its limit".into())
            })?;
        }
        placement.acks.insert(node_id.to_string(), heard);
        Ok(true)
    }

    /// Whether every broker in `brokers` has acknowledged the current
    /// placement incarnation. A Raft target write, its delivery and a copy
    /// delete go out only while this holds: a broker still on an older
    /// incarnation could take a target or delete issued before the restore
    /// as current. Only an acknowledgement from the process the node record
    /// holds counts, so a broker that registered again (its root perhaps
    /// wiped) is not counted at its predecessor's. A broker with none counts
    /// as 0, which is only enough before the first restore. An
    /// acknowledgement above the incarnation does not count; recording one
    /// raises the incarnation past it. The answer is this copy's own: callers
    /// act on it only where that copy is current, as on the Raft leader
    /// after a confirmed read.
    pub(crate) async fn placement_acked_by(&self, brokers: &[String]) -> StoreResult<bool> {
        let incarnation = self.placement_incarnation().await?;
        let processes: std::collections::BTreeMap<String, u64> = self
            .list_nodes()
            .await?
            .into_iter()
            .map(|node| (node.node_id, node.status.incarnation))
            .collect();
        let acked = self
            .placement_acks()
            .await?
            .into_iter()
            .filter(|(node, ack)| processes.get(node) == Some(&ack.node_incarnation))
            .map(|(node, ack)| (node, ack.incarnation))
            .collect();
        Ok(felix_storage::raft_copy::all_acked_placement_incarnation(
            incarnation,
            brokers,
            &acked,
        ))
    }

    /// The nodes whose registered storage id was declared dead, and those
    /// declared dead and since deleted: the dead set a re-form plans with
    /// ([`ShardAssignment::reform_record`]). A node that registered again
    /// under a new storage id is not in it.
    pub(crate) async fn dead_nodes(&self) -> StoreResult<std::collections::BTreeSet<String>> {
        Ok(self.nodes.read().await.dead_node_ids())
    }

    /// From one view of the nodes and acknowledgements, so a registration
    /// or a restore cannot land between the two reads.
    pub(crate) async fn placement_acked_by_all(&self) -> StoreResult<bool> {
        let nodes = self.nodes.read().await;
        let placement = self.placement.read().await;
        Ok(all_registered_acked(&nodes, &placement))
    }

    /// The registered brokers [`Self::placement_acked_by_all`] waits for.
    pub(crate) async fn placement_unacked(&self) -> Vec<String> {
        let nodes = self.nodes.read().await;
        let placement = self.placement.read().await;
        unacked_brokers(&nodes, &placement)
    }

    pub(crate) async fn placement_acks(
        &self,
    ) -> StoreResult<Vec<(String, crate::model::PlacementAck)>> {
        Ok(self
            .placement
            .read()
            .await
            .acks
            .iter()
            .map(|(node, ack)| (node.clone(), *ack))
            .collect())
    }

    pub(crate) async fn moves_paused(&self) -> StoreResult<bool> {
        Ok(*self.moves_paused.read().await)
    }

    pub(crate) async fn placement_token(&self) -> StoreResult<u64> {
        Ok(self.shards.read().await.placement.token)
    }

    pub(crate) async fn tenant_exists(&self, tenant_id: &str) -> StoreResult<bool> {
        tenants::tenant_exists(self, tenant_id).await
    }

    pub(crate) async fn namespace_exists(&self, key: &NamespaceKey) -> StoreResult<bool> {
        namespaces::namespace_exists(self, key).await
    }
}

impl InMemoryStore {
    pub(crate) async fn apply_upsert_idp_issuer(
        &self,
        tenant_id: &str,
        issuer: IdpIssuerConfig,
    ) -> StoreResult<()> {
        auth::upsert_idp_issuer(self, tenant_id, issuer).await
    }

    pub(crate) async fn apply_delete_idp_issuer(
        &self,
        tenant_id: &str,
        issuer: &str,
    ) -> StoreResult<()> {
        auth::delete_idp_issuer(self, tenant_id, issuer).await
    }

    pub(crate) async fn apply_add_rbac_policy(
        &self,
        tenant_id: &str,
        policy: PolicyRule,
    ) -> StoreResult<()> {
        auth::add_rbac_policy(self, tenant_id, policy).await
    }

    pub(crate) async fn apply_add_rbac_grouping(
        &self,
        tenant_id: &str,
        grouping: GroupingRule,
    ) -> StoreResult<()> {
        auth::add_rbac_grouping(self, tenant_id, grouping).await
    }

    pub(crate) async fn apply_remove_rbac_policy(
        &self,
        tenant_id: &str,
        policy: PolicyRule,
    ) -> StoreResult<()> {
        auth::remove_rbac_policy(self, tenant_id, &policy).await
    }

    pub(crate) async fn apply_remove_rbac_grouping(
        &self,
        tenant_id: &str,
        grouping: GroupingRule,
    ) -> StoreResult<()> {
        auth::remove_rbac_grouping(self, tenant_id, &grouping).await
    }

    pub(crate) async fn apply_change_auth(
        &self,
        tenant_id: &str,
        change: crate::store::AuthChange,
        revocation: Option<crate::store::Revocation>,
    ) -> StoreResult<()> {
        #[cfg(test)]
        if revocation.is_some() {
            Faults::take(&self.faults.revocation_writes)?;
        }
        auth::change_auth(self, tenant_id, change).await?;
        // Nothing below can fail, so the pair is all or nothing.
        if let Some(revocation) = revocation {
            revocations::revoke_principals(
                self,
                tenant_id,
                revocation.principal_ids,
                revocation.revoked_at,
                false,
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn apply_stage_signing_key(
        &self,
        tenant_id: &str,
        key: SigningKey,
    ) -> StoreResult<TenantSigningKeys> {
        auth::stage_signing_key(self, tenant_id, key).await
    }

    pub(crate) async fn apply_activate_signing_key(
        &self,
        tenant_id: &str,
        kid: &str,
    ) -> StoreResult<TenantSigningKeys> {
        auth::activate_signing_key(self, tenant_id, kid).await
    }

    pub(crate) async fn apply_retire_signing_key(
        &self,
        tenant_id: &str,
        kid: &str,
    ) -> StoreResult<TenantSigningKeys> {
        auth::retire_signing_key(self, tenant_id, kid).await
    }

    pub(crate) async fn apply_set_tenant_signing_keys(
        &self,
        tenant_id: &str,
        keys: TenantSigningKeys,
    ) -> StoreResult<()> {
        auth::set_tenant_signing_keys(self, tenant_id, keys).await
    }

    pub(crate) async fn apply_set_tenant_auth_bootstrapped(
        &self,
        tenant_id: &str,
        bootstrapped: bool,
    ) -> StoreResult<()> {
        auth::set_tenant_auth_bootstrapped(self, tenant_id, bootstrapped).await
    }

    pub(crate) async fn apply_seed_rbac_policies_and_groupings(
        &self,
        tenant_id: &str,
        policies: Vec<PolicyRule>,
        groupings: Vec<GroupingRule>,
    ) -> StoreResult<()> {
        auth::seed_rbac_policies_and_groupings(self, tenant_id, policies, groupings).await
    }

    pub(crate) async fn apply_bootstrap_tenant_auth(
        &self,
        tenant_id: &str,
        seed: crate::store::TenantAuthSeed,
    ) -> StoreResult<TenantSigningKeys> {
        auth::bootstrap_tenant_auth(self, tenant_id, seed).await
    }

    pub(crate) async fn apply_insert_refresh_token(&self, token: RefreshToken) -> StoreResult<()> {
        #[cfg(test)]
        Faults::take(&self.faults.refresh_writes)?;
        refresh_tokens::insert_refresh_token(self, token).await
    }

    pub(crate) async fn apply_take_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
        now_secs: i64,
    ) -> StoreResult<RefreshTokenTake> {
        refresh_tokens::take_refresh_token(self, tenant_id, token_id, now_secs).await
    }

    pub(crate) async fn apply_rotate_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
        now_secs: i64,
        next: RefreshToken,
    ) -> StoreResult<RefreshTokenTake> {
        #[cfg(test)]
        Faults::take(&self.faults.refresh_writes)?;
        refresh_tokens::rotate_refresh_token(self, tenant_id, token_id, now_secs, next).await
    }

    pub(crate) async fn apply_revoke_refresh_family(
        &self,
        tenant_id: &str,
        family_id: &str,
    ) -> StoreResult<u64> {
        refresh_tokens::revoke_refresh_family(self, tenant_id, family_id).await
    }

    pub(crate) async fn apply_revoke_refresh_tokens_for_principal(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<u64> {
        refresh_tokens::revoke_refresh_tokens_for_principal(self, tenant_id, principal_id).await
    }

    pub(crate) async fn apply_purge_expired_refresh_tokens(
        &self,
        before_secs: i64,
    ) -> StoreResult<u64> {
        refresh_tokens::purge_expired_refresh_tokens(self, before_secs).await
    }

    pub(crate) async fn apply_revoke_principals(
        &self,
        tenant_id: &str,
        principal_ids: Vec<String>,
        revoked_at: i64,
    ) -> StoreResult<()> {
        #[cfg(test)]
        Faults::take(&self.faults.revocation_writes)?;
        revocations::revoke_principals(self, tenant_id, principal_ids, revoked_at, false).await
    }

    pub(crate) async fn apply_revoke_principals_explicitly(
        &self,
        tenant_id: &str,
        principal_ids: Vec<String>,
        revoked_at: i64,
    ) -> StoreResult<()> {
        #[cfg(test)]
        Faults::take(&self.faults.revocation_writes)?;
        revocations::revoke_principals(self, tenant_id, principal_ids, revoked_at, true).await
    }
}

impl InMemoryStore {
    pub(crate) async fn list_idp_issuers(
        &self,
        tenant_id: &str,
    ) -> StoreResult<Vec<IdpIssuerConfig>> {
        auth::list_idp_issuers(self, tenant_id).await
    }

    pub(crate) async fn list_rbac_policies(&self, tenant_id: &str) -> StoreResult<Vec<PolicyRule>> {
        #[cfg(test)]
        Faults::take(&self.faults.rbac_reads)?;
        auth::list_rbac_policies(self, tenant_id).await
    }

    pub(crate) async fn list_rbac_groupings(
        &self,
        tenant_id: &str,
    ) -> StoreResult<Vec<GroupingRule>> {
        auth::list_rbac_groupings(self, tenant_id).await
    }

    pub(crate) async fn list_rbac_policies_page(
        &self,
        tenant_id: &str,
        page: PageRequest<PolicyRule>,
    ) -> StoreResult<Page<PolicyRule>> {
        pages::rbac_policies(self, tenant_id, page).await
    }

    pub(crate) async fn list_rbac_groupings_page(
        &self,
        tenant_id: &str,
        page: PageRequest<GroupingRule>,
    ) -> StoreResult<Page<GroupingRule>> {
        pages::rbac_groupings(self, tenant_id, page).await
    }

    pub(crate) async fn get_tenant_signing_keys(
        &self,
        tenant_id: &str,
    ) -> StoreResult<TenantSigningKeys> {
        auth::get_tenant_signing_keys(self, tenant_id).await
    }

    pub(crate) async fn get_tenant_encryption_keys(
        &self,
        tenant_id: &str,
    ) -> StoreResult<crate::model::TenantEncryptionKeys> {
        encryption_keys::get(self, tenant_id).await
    }

    pub(crate) async fn all_tenant_encryption_keys(
        &self,
    ) -> (
        std::collections::BTreeMap<String, crate::model::TenantEncryptionKeys>,
        std::collections::BTreeMap<String, Vec<String>>,
        u64,
    ) {
        encryption_keys::all(self).await
    }

    pub(crate) async fn deleted_tenant_encryption_keys(&self) -> Vec<(String, Vec<String>)> {
        encryption_keys::deleted(self).await
    }

    pub(crate) async fn encrypting_tenants(
        &self,
        tenants: &std::collections::BTreeSet<&str>,
    ) -> (Vec<String>, u64) {
        encryption_keys::encrypting(self, tenants).await
    }

    pub(crate) async fn apply_add_tenant_encryption_key(
        &self,
        tenant_id: &str,
        key: crate::model::TenantEncryptionKey,
        count: bool,
    ) -> StoreResult<crate::model::TenantEncryptionKeys> {
        encryption_keys::add(self, tenant_id, key, count).await
    }

    /// `RetireTenantEncryptionKey`, checked against the state as it is now.
    pub(crate) async fn apply_retire_tenant_encryption_key(
        &self,
        tenant_id: &str,
        kid: &str,
        at_secs: i64,
        level: u16,
    ) -> StoreResult<crate::model::RetireOutcome> {
        key_census::retire(self, tenant_id, kid, at_secs, level).await
    }

    /// `StartTenantKeyCounter`: 1 if it has not started.
    pub(crate) async fn apply_start_tenant_key_counter(&self) -> u64 {
        key_census::start_counter(self).await
    }

    /// `RecordTenantKeyCensus`.
    pub(crate) async fn apply_record_tenant_key_census(
        &self,
        node_id: &str,
        census: crate::model::TenantKeyCensus,
    ) -> StoreResult<()> {
        key_census::record(self, node_id, census).await
    }

    /// The tenant key counter, 0 until it starts.
    pub(crate) async fn tenant_keys_seq(&self) -> u64 {
        self.tenant_key_counter.read().await.seq
    }

    /// The census held for `node_id`'s current registration, if any.
    pub(crate) async fn tenant_key_census(
        &self,
        node_id: &str,
    ) -> Option<crate::model::TenantKeyCensus> {
        self.nodes.read().await.censuses.get(node_id).cloned()
    }

    /// Whether tenant key version `kid` could be retired now, and what
    /// blocks it, for a group at `level`.
    pub(crate) async fn tenant_key_retirement(
        &self,
        tenant_id: &str,
        kid: &str,
        level: Option<u16>,
    ) -> StoreResult<crate::model::KeyRetirement> {
        key_census::retirement(self, tenant_id, kid, level).await
    }

    /// Start the key counter in a store with no group, which is always at
    /// the newest level. Only at construction, before anything else holds
    /// the lock.
    pub(crate) fn start_key_counter_standalone(&self) {
        if let Ok(mut counter) = self.tenant_key_counter.try_write() {
            counter.seq = counter.seq.max(1);
        }
    }

    pub(crate) async fn apply_reseal_tenant_encryption_key(
        &self,
        tenant_id: &str,
        kid: &str,
        sealed: String,
    ) -> StoreResult<crate::model::TenantEncryptionKeys> {
        encryption_keys::reseal(self, tenant_id, kid, sealed).await
    }

    pub(crate) async fn tenant_auth_is_bootstrapped(&self, tenant_id: &str) -> StoreResult<bool> {
        auth::tenant_auth_is_bootstrapped(self, tenant_id).await
    }

    pub(crate) async fn peek_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
    ) -> StoreResult<Option<RefreshToken>> {
        refresh_tokens::peek_refresh_token(self, tenant_id, token_id).await
    }

    pub(crate) async fn used_jtis(&self) -> StoreResult<crate::auth::jti::UsedJtiState> {
        Ok(self.used_jtis.read().await.export())
    }

    pub(crate) async fn principal_cutoffs(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<crate::store::PrincipalCutoffs> {
        #[cfg(test)]
        self.faults
            .cutoff_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        revocations::principal_cutoffs(self, tenant_id, principal_id).await
    }

    pub(crate) async fn principal_revocations(
        &self,
        since: u64,
    ) -> StoreResult<ChangeSet<crate::auth::revocation::PrincipalRevocation>> {
        revocations::principal_revocations(self, since).await
    }

    pub(crate) async fn principals_revoked_at(
        &self,
        tenant_id: &str,
        principal_ids: &[String],
    ) -> StoreResult<Vec<Option<i64>>> {
        #[cfg(test)]
        self.faults
            .cutoff_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut cutoffs = Vec::with_capacity(principal_ids.len());
        for principal_id in principal_ids {
            cutoffs.push(revocations::principal_revoked_at(self, tenant_id, principal_id).await?);
        }
        Ok(cutoffs)
    }
}

/// How much of a deleted stream's or cache's shard state a delete takes.
///
/// The store's own deletes take everything. A Raft entry says which, so every
/// member applies it the same way whatever build it runs; see
/// `MetaCommand::DeleteTenant`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShardCleanup {
    /// What a member before metadata level 10 does: a stream or cache delete
    /// takes its assignments and leaves its replica reports, and a namespace
    /// or tenant delete takes neither.
    Legacy,
    /// Assignments and replica reports, on every delete.
    Full,
    /// As `Full`, and an unassignment on the shard change log for each
    /// assignment taken. Metadata level 17.
    Unassign,
}

impl ShardCleanup {
    /// Whether every delete takes assignments and replica reports.
    pub(crate) fn takes_shards(self) -> bool {
        self != Self::Legacy
    }
}

/// Who decides incarnations and tombstones on a create or delete.
///
/// A Raft entry from a proposer at metadata level 14 says so, and then
/// decides from its own fields; an entry without it applies as a member
/// before level 14 applies it, which keeps such a member identical even after
/// `cache_incarnations` is finalized under it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Decide {
    /// The store's own call: the finalizes as they stand.
    Here,
    /// A level-14 entry: as `Here`, but only a proposed incarnation gives one.
    Entry,
    /// An entry from before level 14. A stream proposing nothing stays at 0
    /// and an unincarnated stream's delete writes no tombstone, as a member
    /// before incarnations applies them; a proposal still gets one, as at
    /// levels 10 to 13. Caches are never incarnated or tombstoned.
    Legacy,
    /// A level-18 entry: as `Entry`, and deleted names are recorded and
    /// refused for a create before the finalize, as `Here` does.
    Named,
}

impl Decide {
    /// Whether this records deleted names and refuses to create one again
    /// before incarnations are finalized (`streams::refuse_reused_name`).
    pub(crate) fn guards_names(self) -> bool {
        matches!(self, Self::Here | Self::Named)
    }
}

/// Node records and their change log under one lock.
///
/// Kept together so a snapshot cannot observe a record set and a `next_seq`
/// that disagree.
#[derive(Debug)]
struct NodeState {
    records: HashMap<String, Node>,
    changes: ChangeLog<NodeChange>,
    /// Enabled fleet features. Under the node lock so a finalize and a
    /// registration cannot interleave.
    fleet_enabled: std::collections::BTreeSet<String>,
    /// Data directories declared dead. Never shrinks: a node delete keeps
    /// them, so the node cannot come back under the same storage id.
    dead: std::collections::BTreeSet<crate::model::DeclaredDead>,
    /// Each node record's last accepted tenant key census. Under the node
    /// lock, so a registration or a delete clears it in the same step.
    censuses: std::collections::BTreeMap<String, crate::model::TenantKeyCensus>,
}

/// The tenant key counter, which every key add raises from level 67, and the
/// lowest `seq` a census may carry, set by an import.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct KeyCounter {
    pub(crate) seq: u64,
    pub(crate) floor: u64,
}

impl NodeState {
    /// The nodes whose registered data directory is declared dead, and those
    /// declared dead and not registered: `MetadataStore::dead_nodes`.
    fn dead_node_ids(&self) -> std::collections::BTreeSet<String> {
        self.dead
            .iter()
            .filter(|dead| {
                self.records
                    .get(&dead.node_id)
                    .is_none_or(|node| self.is_declared_dead(node))
            })
            .map(|dead| dead.node_id.clone())
            .collect()
    }

    /// Whether `node`'s current registration is declared dead: its node id
    /// with its storage id, or with none for a node that reported none.
    fn is_declared_dead(&self, node: &Node) -> bool {
        let storage_id = node.status.storage_id.as_deref().unwrap_or_default();
        self.dead
            .iter()
            .any(|dead| dead.node_id == node.node_id && dead.storage_id == storage_id)
    }

    fn record(&mut self, op: NodeChangeOp, node_id: &str, node: Option<Node>) {
        self.changes.record(|seq| NodeChange {
            seq,
            op,
            node_id: node_id.to_string(),
            node,
        });
    }
}

/// Shard assignments and their change log under one lock.
#[derive(Debug)]
struct ShardState {
    records: HashMap<ShardKey, ShardAssignment>,
    changes: ChangeLog<ShardAssignmentChange>,
    /// The streams and caches an import restored: see
    /// [`ExportedState::forget_placed`](crate::store::export::ExportedState::forget_placed).
    unplaced: std::collections::BTreeSet<crate::model::ShardOwner>,
    /// Under the same lock as the records, so a fenced write checks and
    /// advances the token in the same step as it writes.
    placement: PlacementState,
    /// Bumped on every change recorded or imported. Under Raft every member
    /// writes only by applying, so this is what wakes a long-poll on a
    /// member other than the one that took the write.
    written: Arc<tokio::sync::watch::Sender<u64>>,
    /// Per shard, every distinct target stored at its current incarnation
    /// ([`crate::model::IssuedTargets`]). Kept until the shard's assignment
    /// goes; a delete's fence reads it first.
    issued: HashMap<ShardKey, crate::model::IssuedTargets>,
    /// Whether `issued` records targets. Always on outside Raft. Under Raft
    /// the state machine turns it on once an applied entry needed metadata
    /// level 57, a fact every member reaches at the same log index, so every
    /// member records from the same write.
    records_targets: bool,
}

/// The placement lease and token (`MetadataStore::acquire_placement_lease`).
#[derive(Debug, Default)]
struct PlacementState {
    token: u64,
    holder: Option<String>,
    /// Process clock. Not exported: under Raft the leader holds the lease
    /// and expiry is not used.
    expires_at_millis: u64,
}

impl ShardState {
    fn record(
        &mut self,
        op: ShardAssignmentChangeOp,
        key: &ShardKey,
        assignment: Option<ShardAssignment>,
    ) {
        if self.records_targets
            && let Some(assignment) = assignment.as_ref()
        {
            self.note_target(key, assignment);
        }
        self.changes.record(|seq| ShardAssignmentChange {
            seq,
            op,
            key: key.clone(),
            assignment,
        });
        self.wake();
    }

    /// Keep `assignment`'s stored target in its shard's history. Nothing is
    /// dropped within an incarnation: a stale leader or a lagging member may
    /// still run any earlier target, so a fence counts them all.
    fn note_target(&mut self, key: &ShardKey, assignment: &ShardAssignment) {
        let Some(target) = assignment.raft.target() else {
            return;
        };
        let set: std::collections::BTreeSet<String> = target.members.keys().cloned().collect();
        if set.is_empty() {
            return;
        }
        let issued =
            self.issued
                .entry(key.clone())
                .or_insert_with(|| crate::model::IssuedTargets {
                    key: key.clone(),
                    incarnation: assignment.incarnation,
                    sets: Vec::new(),
                });
        if issued.incarnation != assignment.incarnation {
            issued.incarnation = assignment.incarnation;
            issued.sets.clear();
        }
        if !issued.sets.contains(&set) {
            issued.sets.push(set);
        }
    }

    /// Every target stored for `assignment`'s shard at its incarnation.
    fn issued_targets(
        &self,
        assignment: &ShardAssignment,
    ) -> Vec<std::collections::BTreeSet<String>> {
        self.issued
            .get(&assignment.key)
            .filter(|issued| issued.incarnation == assignment.incarnation)
            .map(|issued| issued.sets.clone())
            .unwrap_or_default()
    }

    fn wake(&self) {
        self.written
            .send_modify(|count| *count = count.wrapping_add(1));
    }
}

/// How many of the next calls of each kind fail, for tests of what a caller
/// does with a store error.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Faults {
    /// Every applied read, every write and the health probe fail, except the
    /// reads a request's credential and scope checks make
    /// (`MetadataStore::gated`), so a test reaches the handler's own call.
    pub(crate) unavailable: std::sync::atomic::AtomicBool,
    /// A stream or cache create answers that its namespace is gone.
    pub(crate) creates_not_found: std::sync::atomic::AtomicBool,
    pub(crate) rbac_reads: std::sync::atomic::AtomicU32,
    pub(crate) revocation_writes: std::sync::atomic::AtomicU32,
    pub(crate) refresh_writes: std::sync::atomic::AtomicU32,
    pub(crate) shard_reads: std::sync::atomic::AtomicU32,
    /// Counts reads of revocation cutoffs, not a failure.
    pub(crate) cutoff_reads: std::sync::atomic::AtomicU32,
    pub(crate) fleet_finalizes: std::sync::atomic::AtomicU32,
    /// Once set, the next shard write says it has read its stream or cache,
    /// then waits to be resumed (or 300 ms) before it writes.
    pub(crate) shard_write_pause: std::sync::Mutex<Option<ShardWritePause>>,
    /// Once set, the next import says it has replaced the shard records,
    /// then waits to be resumed (or 300 ms) before it writes the placement
    /// incarnation.
    pub(crate) import_pause: std::sync::Mutex<Option<ShardWritePause>>,
}

#[cfg(test)]
pub(crate) struct ShardWritePause {
    pub(crate) reached: tokio::sync::oneshot::Sender<()>,
    pub(crate) resume: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(test)]
impl Faults {
    fn failure() -> crate::store::StoreError {
        crate::store::StoreError::Unexpected(anyhow::anyhow!("fail"))
    }

    pub(crate) fn refuse_reads(&self) -> StoreResult<()> {
        if self.unavailable.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Self::failure());
        }
        Ok(())
    }

    pub(crate) fn refuse_health(&self) -> StoreResult<()> {
        self.refuse_reads()
    }

    pub(crate) fn refuse_creates(
        &self,
        command: &crate::store::raft::command::MetaCommand,
    ) -> StoreResult<()> {
        use crate::store::raft::command::MetaCommand;
        use std::sync::atomic::Ordering;
        if self.creates_not_found.load(Ordering::SeqCst)
            && matches!(
                command,
                MetaCommand::CreateStream { .. }
                    | MetaCommand::CreateCache { .. }
                    | MetaCommand::CreateResources { .. }
            )
        {
            return Err(crate::store::StoreError::NotFound(
                "namespace not found".to_string(),
            ));
        }
        self.refuse_reads()
    }

    async fn pause_shard_write(&self) {
        Self::pause(&self.shard_write_pause).await;
    }

    async fn pause_import(&self) {
        Self::pause(&self.import_pause).await;
    }

    async fn pause(slot: &std::sync::Mutex<Option<ShardWritePause>>) {
        let pause = slot.lock().expect("pause").take();
        if let Some(pause) = pause {
            let _ = pause.reached.send(());
            let _ = tokio::time::timeout(std::time::Duration::from_millis(300), pause.resume).await;
        }
    }

    fn take(remaining: &std::sync::atomic::AtomicU32) -> StoreResult<()> {
        use std::sync::atomic::Ordering;
        match remaining.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
            left.checked_sub(1)
        }) {
            Ok(_) => Err(crate::store::StoreError::Unexpected(anyhow::anyhow!(
                "injected store failure"
            ))),
            Err(_) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
