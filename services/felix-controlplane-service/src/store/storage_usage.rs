//! Leader-side tenant storage usage accounting, pagination, and checkpointing.
//!
//! Brokers periodically report the measured sizes of durable stream and cache
//! shards they lead (plus kept-copy bytes and whether their disk is low). The
//! control-plane Raft leader keeps these figures in memory as soft state,
//! computes per-tenant and per-namespace totals (`max(bytes, 1 MiB) * replicas`),
//! serves paginated/delta answers back to brokers, and checkpoints rows that
//! moved by at least 1 MiB into the metadata log once a minute in entries of at
//! most 1024 rows each.
//!
//! See `docs/tenant-storage-quotas-design.md`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::model::{Cache, Node, ShardAssignment, ShardKey, ShardKind, Stream};
use crate::store::{StoreError, StoreResult};

/// Minimum size counted for any durable shard (1 MiB).
pub const MIN_SHARD_STORAGE_BYTES: u64 = 1024 * 1024;

/// Maximum rows carried in one broker request, one answer page (across all row
/// kinds), or one checkpoint log entry.
pub const MAX_STORAGE_USAGE_ROWS: usize = 1024;

/// How often the control-plane leader checkpoints changed rows to the log.
pub const CHECKPOINT_EVERY: Duration = Duration::from_secs(60);

/// Minimum byte change before a previously checkpointed shard is written again.
pub const CHECKPOINT_MIN_DELTA_BYTES: u64 = 1024 * 1024;

/// Metric names for tenant storage usage and configured limits on the control plane.
const TENANT_STORAGE_USED_BYTES: &str = "felix_tenant_storage_used_bytes";
const TENANT_STORAGE_LIMIT_BYTES: &str = "felix_tenant_storage_limit_bytes";
const DEFAULT_TENANT_METRICS_MAX: usize = 100;

/// Prefix on `StoreError::Conflict` messages emitted when a resource create is
/// refused because its 1 MiB-per-shard-copy minimum exceeds a tenant or
/// namespace storage limit.
pub(crate) const STORAGE_QUOTA_PREFIX: &str = "storage_quota_exceeded: ";

/// Canonical sortable key for one durable shard incarnation in the usage table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StorageUsageShardKey {
    pub tenant_id: String,
    pub namespace: String,
    pub stream: String,
    pub kind: ShardKind,
    pub shard: u32,
    pub incarnation: u64,
}

impl StorageUsageShardKey {
    pub fn from_shard_key(key: &ShardKey, incarnation: u64) -> Self {
        Self {
            tenant_id: key.tenant_id.clone(),
            namespace: key.namespace.clone(),
            stream: key.stream.clone(),
            kind: key.kind,
            shard: key.shard,
            incarnation,
        }
    }

    pub fn shard_key(&self) -> ShardKey {
        ShardKey {
            tenant_id: self.tenant_id.clone(),
            namespace: self.namespace.clone(),
            stream: self.stream.clone(),
            kind: self.kind,
            shard: self.shard,
        }
    }
}

/// One checkpointed shard size row written to the metadata log (level 73) and
/// carried in Raft snapshots (excluded from backup exports).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageUsageCheckpoint {
    pub key: ShardKey,
    pub incarnation: u64,
    pub term: u64,
    pub bytes: u64,
}

/// Scope of rows to prune when a tenant, namespace, stream, cache, or whole
/// state is deleted or replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageUsagePrune {
    Tenant(String),
    Namespace {
        tenant_id: String,
        namespace: String,
    },
    Resource {
        tenant_id: String,
        namespace: String,
        name: String,
        kind: ShardKind,
    },
    All,
}

impl StorageUsagePrune {
    pub fn matches(&self, key: &StorageUsageShardKey) -> bool {
        match self {
            Self::Tenant(tenant_id) => key.tenant_id == *tenant_id,
            Self::Namespace {
                tenant_id,
                namespace,
            } => key.tenant_id == *tenant_id && key.namespace == *namespace,
            Self::Resource {
                tenant_id,
                namespace,
                name,
                kind,
            } => {
                key.tenant_id == *tenant_id
                    && key.namespace == *namespace
                    && key.stream == *name
                    && key.kind == *kind
            }
            Self::All => true,
        }
    }
}

/// One shard's size reported by its leader broker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ShardStorageReport {
    pub tenant_id: String,
    pub namespace: String,
    pub stream: String,
    pub kind: ShardKind,
    pub shard: u32,
    pub incarnation: u64,
    pub term: u64,
    pub bytes: u64,
}

impl ShardStorageReport {
    pub fn storage_key(&self) -> StorageUsageShardKey {
        StorageUsageShardKey {
            tenant_id: self.tenant_id.clone(),
            namespace: self.namespace.clone(),
            stream: self.stream.clone(),
            kind: self.kind,
            shard: self.shard,
            incarnation: self.incarnation,
        }
    }

    pub fn shard_key(&self) -> ShardKey {
        ShardKey {
            tenant_id: self.tenant_id.clone(),
            namespace: self.namespace.clone(),
            stream: self.stream.clone(),
            kind: self.kind,
            shard: self.shard,
        }
    }
}

/// Body of `POST /v1/nodes/{node_id}/storage-usage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StorageUsageReportRequest {
    pub incarnation: u64,
    pub storage_id: String,
    pub sequence: u64,
    #[serde(default)]
    pub control_plane_term: u64,
    #[serde(default)]
    pub full: bool,
    #[serde(default)]
    pub disk_low: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answers_after: Option<String>,
    #[serde(default)]
    pub shards: Vec<ShardStorageReport>,
    /// Bytes held in `.kept/` copies on this broker, keyed by `tenant_id`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub kept_bytes: BTreeMap<String, u64>,
}

/// Per-tenant total row in a broker storage-usage answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TenantUsageAnswer {
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_bytes: Option<u64>,
    pub used_bytes: u64,
    pub settled: bool,
}

/// Per-namespace total row in a broker storage-usage answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct NamespaceUsageAnswer {
    pub tenant_id: String,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_bytes: Option<u64>,
    pub used_bytes: u64,
}

/// Per-shard figure held by the control-plane leader for a shard assigned to
/// the reporting broker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ShardUsageAnswer {
    pub tenant_id: String,
    pub namespace: String,
    pub stream: String,
    pub kind: ShardKind,
    pub shard: u32,
    pub incarnation: u64,
    pub term: u64,
    pub bytes: u64,
    pub replicas: u32,
}

/// Response of `POST /v1/nodes/{node_id}/storage-usage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StorageUsageReportResponse {
    pub control_plane_term: u64,
    pub answer_version: String,
    pub full: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(default)]
    pub tenants: Vec<TenantUsageAnswer>,
    #[serde(default)]
    pub namespaces: Vec<NamespaceUsageAnswer>,
    #[serde(default)]
    pub shards: Vec<ShardUsageAnswer>,
    #[serde(default)]
    pub low_disk_nodes: Vec<String>,
}

/// Per-namespace breakdown in `GET /v1/tenants/{tenant_id}/storage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct NamespaceStorageUsage {
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_bytes: Option<u64>,
    pub used_bytes: u64,
}

/// Response of `GET /v1/tenants/{tenant_id}/storage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TenantStorageUsageResponse {
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_bytes: Option<u64>,
    pub used_bytes: u64,
    pub settled: bool,
    pub kept_bytes: u64,
    pub namespaces: Vec<NamespaceStorageUsage>,
}

/// Live shard entry held in memory by the control-plane leader.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ShardEntry {
    term: u64,
    broker_incarnation: u64,
    sequence: u64,
    bytes: u64,
    reported_this_term: bool,
}

/// Frozen snapshot of what one broker's answer covers.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct BrokerAnswerSnapshot {
    tenants: BTreeMap<String, TenantUsageAnswer>,
    namespaces: BTreeMap<(String, String), NamespaceUsageAnswer>,
    shards: BTreeMap<StorageUsageShardKey, ShardUsageAnswer>,
    low_disk_nodes: BTreeSet<String>,
}

#[derive(Debug, Clone)]
enum AnswerRow {
    Tenant(TenantUsageAnswer),
    Namespace(NamespaceUsageAnswer),
    Shard(ShardUsageAnswer),
    LowDiskNode(String),
}

#[derive(Debug, Clone)]
struct PendingAnswer {
    answer_version: String,
    full: bool,
    snapshot: BrokerAnswerSnapshot,
    rows: Vec<AnswerRow>,
}

#[derive(Debug, Default)]
struct BrokerAnswerState {
    last_sent_version: Option<String>,
    last_sent_snapshot: Option<BrokerAnswerSnapshot>,
    pending: Option<PendingAnswer>,
}

/// Minimal durable resource metadata needed to account for placed and
/// newly created (unplaced) shards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableResourceMeta {
    pub incarnation: u64,
    pub shards: u32,
    pub replication_factor: u32,
}

/// Metadata catalog snapshot passed into table operations so the table never
/// awaits while holding its own lock.
pub struct CatalogView {
    pub assignments: Vec<ShardAssignment>,
    pub durable_streams: BTreeMap<(String, String, String), DurableResourceMeta>,
    pub durable_caches: BTreeMap<(String, String, String), DurableResourceMeta>,
    pub limits: crate::model::StorageLimits,
}

impl CatalogView {
    pub fn from_parts(
        assignments: Vec<ShardAssignment>,
        streams: &[Stream],
        caches: &[Cache],
        limits: crate::model::StorageLimits,
    ) -> Self {
        let durable_streams = streams
            .iter()
            .filter(|s| s.durable)
            .map(|s| {
                (
                    (s.tenant_id.clone(), s.namespace.clone(), s.stream.clone()),
                    DurableResourceMeta {
                        incarnation: s.incarnation,
                        shards: s.shards.max(1),
                        replication_factor: s.replication_factor.max(1),
                    },
                )
            })
            .collect();
        let durable_caches = caches
            .iter()
            .map(|c| {
                (
                    (c.tenant_id.clone(), c.namespace.clone(), c.cache.clone()),
                    DurableResourceMeta {
                        incarnation: c.incarnation,
                        shards: c.shards.max(1),
                        replication_factor: c.replication_factor.max(1),
                    },
                )
            })
            .collect();
        Self {
            assignments,
            durable_streams,
            durable_caches,
            limits,
        }
    }

    fn is_durable_assignment(&self, assignment: &ShardAssignment) -> bool {
        let scope = (
            assignment.key.tenant_id.clone(),
            assignment.key.namespace.clone(),
            assignment.key.stream.clone(),
        );
        match assignment.key.kind {
            ShardKind::Stream => self
                .durable_streams
                .get(&scope)
                .is_some_and(|meta| meta.incarnation == assignment.incarnation),
            ShardKind::Cache => self
                .durable_caches
                .get(&scope)
                .is_some_and(|meta| meta.incarnation == assignment.incarnation),
        }
    }
}

/// Leader-owned soft state for tenant storage usage accounting.
pub struct StorageUsageTable {
    term: u64,
    next_answer_seq: u64,
    shards: BTreeMap<StorageUsageShardKey, ShardEntry>,
    /// Last byte value written to the metadata log for each shard.
    checkpointed: BTreeMap<StorageUsageShardKey, u64>,
    last_checkpoint: Instant,
    low_disk_nodes: BTreeSet<String>,
    /// Kept-copy bytes per tenant as reported by each broker.
    kept_by_node: HashMap<String, BTreeMap<String, u64>>,
    /// Per-broker answer versioning and multi-page cursor state.
    brokers: HashMap<String, BrokerAnswerState>,
    /// Bounded tenant label set for Prometheus gauge emission.
    metric_tenants: BTreeSet<String>,
    metric_max: usize,
}

impl Default for StorageUsageTable {
    fn default() -> Self {
        Self::new(0, std::iter::empty())
    }
}

impl StorageUsageTable {
    pub fn new(term: u64, checkpoints: impl IntoIterator<Item = StorageUsageCheckpoint>) -> Self {
        let mut shards = BTreeMap::new();
        let mut checkpointed = BTreeMap::new();
        for row in checkpoints {
            let key = StorageUsageShardKey::from_shard_key(&row.key, row.incarnation);
            let bytes = row.bytes.max(MIN_SHARD_STORAGE_BYTES);
            shards.insert(
                key.clone(),
                ShardEntry {
                    term: row.term,
                    broker_incarnation: 0,
                    sequence: 0,
                    bytes,
                    reported_this_term: false,
                },
            );
            checkpointed.insert(key, bytes);
        }
        let metric_max = std::env::var("FELIX_TENANT_METRICS_MAX")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(DEFAULT_TENANT_METRICS_MAX);
        Self {
            term,
            next_answer_seq: 1,
            shards,
            checkpointed,
            last_checkpoint: Instant::now(),
            low_disk_nodes: BTreeSet::new(),
            kept_by_node: HashMap::new(),
            brokers: HashMap::new(),
            metric_tenants: BTreeSet::new(),
            metric_max,
        }
    }

    pub fn term(&self) -> u64 {
        self.term
    }

    /// Re-seed the table when a new Raft term starts, carrying forward the
    /// persisted checkpoint rows so shards whose brokers are down still count.
    pub fn reset_for_term(
        &mut self,
        term: u64,
        checkpoints: impl IntoIterator<Item = StorageUsageCheckpoint>,
    ) {
        *self = Self::new(term, checkpoints);
    }

    /// Apply one broker's storage-usage report and build its (possibly
    /// paginated or delta) answer from one frozen copy of the table.
    pub fn apply_report(
        &mut self,
        node_id: &str,
        node: &Node,
        catalog: &CatalogView,
        request: &StorageUsageReportRequest,
    ) -> StoreResult<StorageUsageReportResponse> {
        if request.shards.len() > MAX_STORAGE_USAGE_ROWS {
            return Err(StoreError::Conflict(format!(
                "storage usage report carries {} shards, max is {MAX_STORAGE_USAGE_ROWS}",
                request.shards.len()
            )));
        }
        fence_node(node_id, node, request)?;

        // Track node's low-disk state and kept-copy bytes.
        if request.disk_low {
            self.low_disk_nodes.insert(node_id.to_string());
        } else {
            self.low_disk_nodes.remove(node_id);
        }
        if !request.kept_bytes.is_empty() || request.answers_after.is_none() {
            if request.kept_bytes.is_empty() {
                self.kept_by_node.remove(node_id);
            } else {
                self.kept_by_node
                    .insert(node_id.to_string(), request.kept_bytes.clone());
            }
        }

        // Index durable assignments by shard key for O(log N) membership checks.
        let assignment_map: BTreeMap<ShardKey, &ShardAssignment> = catalog
            .assignments
            .iter()
            .filter(|a| catalog.is_durable_assignment(a))
            .map(|a| (a.key.clone(), a))
            .collect();

        // Ingest each reported shard if this broker is assigned to it and the
        // report is fresher than what we hold.
        for report in &request.shards {
            let shard_key = report.shard_key();
            let Some(assignment) = assignment_map.get(&shard_key) else {
                continue;
            };
            if assignment.incarnation != report.incarnation {
                continue;
            }
            if !assignment_includes(assignment, node_id) {
                continue;
            }
            let key = report.storage_key();
            let bytes = report.bytes.max(MIN_SHARD_STORAGE_BYTES);
            let accept = match self.shards.get(&key) {
                None => true,
                Some(existing) => {
                    if report.term > existing.term {
                        true
                    } else if report.term < existing.term {
                        false
                    } else if request.incarnation > existing.broker_incarnation {
                        true
                    } else if request.incarnation < existing.broker_incarnation {
                        false
                    } else {
                        request.sequence > existing.sequence
                    }
                }
            };
            if accept {
                self.shards.insert(
                    key,
                    ShardEntry {
                        term: report.term,
                        broker_incarnation: request.incarnation,
                        sequence: request.sequence,
                        bytes,
                        reported_this_term: true,
                    },
                );
            }
        }

        // If continuing a multi-page answer, serve the next slice from the
        // frozen snapshot captured on page 0.
        if let Some(cursor) = request.answers_after.as_deref()
            && let Some(page) = self.continue_paginated_answer(node_id, cursor)
        {
            return Ok(page);
        }

        // Build one frozen answer snapshot for this broker.
        let snapshot = self.build_broker_snapshot(node_id, &assignment_map, catalog);
        self.emit_tenant_metrics(&snapshot);

        let broker = self.brokers.entry(node_id.to_string()).or_default();
        let is_delta = !request.full
            && request.answer_version.is_some()
            && request.answer_version == broker.last_sent_version
            && broker.last_sent_snapshot.is_some();

        let rows = if is_delta {
            let prev = broker.last_sent_snapshot.as_ref().expect("checked");
            diff_snapshot(prev, &snapshot)
        } else {
            flatten_snapshot(&snapshot)
        };
        let full = !is_delta;

        let answer_version = format!("{}:{}", self.term, self.next_answer_seq);
        self.next_answer_seq = self.next_answer_seq.saturating_add(1);

        if rows.len() <= MAX_STORAGE_USAGE_ROWS {
            let response = build_page(self.term, answer_version.clone(), full, None, &rows);
            broker.last_sent_version = Some(answer_version);
            broker.last_sent_snapshot = Some(snapshot);
            broker.pending = None;
            Ok(response)
        } else {
            let first = &rows[..MAX_STORAGE_USAGE_ROWS];
            let next_cursor = format!("{answer_version}:{MAX_STORAGE_USAGE_ROWS}");
            let response = build_page(
                self.term,
                answer_version.clone(),
                full,
                Some(next_cursor),
                first,
            );
            broker.pending = Some(PendingAnswer {
                answer_version,
                full,
                snapshot,
                rows,
            });
            Ok(response)
        }
    }

    fn continue_paginated_answer(
        &mut self,
        node_id: &str,
        cursor: &str,
    ) -> Option<StorageUsageReportResponse> {
        let broker = self.brokers.get_mut(node_id)?;
        let pending = broker.pending.as_ref()?;
        let prefix = format!("{}:", pending.answer_version);
        let offset: usize = cursor.strip_prefix(&prefix)?.parse().ok()?;
        if offset == 0 || offset >= pending.rows.len() {
            return None;
        }
        let end = (offset + MAX_STORAGE_USAGE_ROWS).min(pending.rows.len());
        let slice = &pending.rows[offset..end];
        let next_cursor = if end < pending.rows.len() {
            Some(format!("{}:{end}", pending.answer_version))
        } else {
            None
        };
        let response = build_page(
            self.term,
            pending.answer_version.clone(),
            pending.full,
            next_cursor.clone(),
            slice,
        );
        if next_cursor.is_none() {
            let finished = broker.pending.take().expect("pending");
            broker.last_sent_version = Some(finished.answer_version);
            broker.last_sent_snapshot = Some(finished.snapshot);
        }
        Some(response)
    }

    fn build_broker_snapshot(
        &self,
        node_id: &str,
        assignments: &BTreeMap<ShardKey, &ShardAssignment>,
        catalog: &CatalogView,
    ) -> BrokerAnswerSnapshot {
        let mut assigned_tenants: BTreeSet<String> = BTreeSet::new();
        let mut peer_nodes: BTreeSet<String> = BTreeSet::new();
        let mut broker_shards: Vec<&ShardAssignment> = Vec::new();

        for assignment in assignments.values() {
            if assignment_includes(assignment, node_id) {
                assigned_tenants.insert(assignment.key.tenant_id.clone());
                broker_shards.push(*assignment);
                peer_nodes.insert(assignment.leader.clone());
                for replica in &assignment.replicas {
                    peer_nodes.insert(replica.clone());
                }
            }
        }

        let mut snapshot = BrokerAnswerSnapshot::default();
        for tenant_id in &assigned_tenants {
            let usage = self.tenant_usage_from_map(tenant_id, assignments, catalog);
            snapshot.tenants.insert(
                tenant_id.clone(),
                TenantUsageAnswer {
                    tenant_id: tenant_id.clone(),
                    limit_bytes: usage.limit_bytes,
                    used_bytes: usage.used_bytes,
                    settled: usage.settled,
                },
            );
            for ns in usage.namespaces {
                snapshot.namespaces.insert(
                    (tenant_id.clone(), ns.namespace.clone()),
                    NamespaceUsageAnswer {
                        tenant_id: tenant_id.clone(),
                        namespace: ns.namespace,
                        limit_bytes: ns.limit_bytes,
                        used_bytes: ns.used_bytes,
                    },
                );
            }
        }

        for assignment in broker_shards {
            let storage_key =
                StorageUsageShardKey::from_shard_key(&assignment.key, assignment.incarnation);
            let (term, bytes) = match self.shards.get(&storage_key) {
                Some(entry) => (entry.term, entry.bytes.max(MIN_SHARD_STORAGE_BYTES)),
                None => (0, MIN_SHARD_STORAGE_BYTES),
            };
            let replicas = replica_count(assignment);
            snapshot.shards.insert(
                storage_key,
                ShardUsageAnswer {
                    tenant_id: assignment.key.tenant_id.clone(),
                    namespace: assignment.key.namespace.clone(),
                    stream: assignment.key.stream.clone(),
                    kind: assignment.key.kind,
                    shard: assignment.key.shard,
                    incarnation: assignment.incarnation,
                    term,
                    bytes,
                    replicas,
                },
            );
        }

        for low in &self.low_disk_nodes {
            if peer_nodes.contains(low) {
                snapshot.low_disk_nodes.insert(low.clone());
            }
        }

        snapshot
    }

    /// Check whether creating a new durable stream or cache requiring at least
    /// `added_min_bytes` (`shards * replication_factor * 1 MiB`) fits within
    /// the tenant's effective storage limit and the namespace's storage limit.
    ///
    /// Uses carried/reported totals even while `settled == false` and never
    /// refuses solely for lack of a report.
    pub fn check_create_quota(
        &self,
        tenant_id: &str,
        namespace: &str,
        added_min_bytes: u64,
        catalog: &CatalogView,
    ) -> StoreResult<()> {
        if added_min_bytes == 0 {
            return Ok(());
        }
        let tenant_limit = catalog.limits.effective_tenant_limit(tenant_id);
        let ns_limit = catalog.limits.namespace_limit(tenant_id, namespace);
        if tenant_limit.is_none() && ns_limit.is_none() {
            return Ok(());
        }
        let usage = self.tenant_usage(tenant_id, catalog);
        if let Some(limit) = tenant_limit
            && usage.used_bytes.saturating_add(added_min_bytes) > limit
        {
            return Err(StoreError::Conflict(format!(
                "{STORAGE_QUOTA_PREFIX}tenant {tenant_id} storage usage ({} bytes) plus new resource minimum ({added_min_bytes} bytes) exceeds tenant limit ({limit} bytes)",
                usage.used_bytes
            )));
        }
        if let Some(limit) = ns_limit {
            let ns_used = usage
                .namespaces
                .iter()
                .find(|ns| ns.namespace == namespace)
                .map_or(0, |ns| ns.used_bytes);
            if ns_used.saturating_add(added_min_bytes) > limit {
                return Err(StoreError::Conflict(format!(
                    "{STORAGE_QUOTA_PREFIX}namespace {tenant_id}/{namespace} storage usage ({ns_used} bytes) plus new resource minimum ({added_min_bytes} bytes) exceeds namespace limit ({limit} bytes)"
                )));
            }
        }
        Ok(())
    }

    /// Compute one tenant's live usage breakdown for `GET /v1/tenants/{tenant_id}/storage`.
    pub fn tenant_usage(
        &self,
        tenant_id: &str,
        catalog: &CatalogView,
    ) -> TenantStorageUsageResponse {
        let assignments: BTreeMap<ShardKey, &ShardAssignment> = catalog
            .assignments
            .iter()
            .filter(|a| a.key.tenant_id == tenant_id && catalog.is_durable_assignment(a))
            .map(|a| (a.key.clone(), a))
            .collect();
        self.tenant_usage_from_map(tenant_id, &assignments, catalog)
    }

    fn tenant_usage_from_map(
        &self,
        tenant_id: &str,
        assignments: &BTreeMap<ShardKey, &ShardAssignment>,
        catalog: &CatalogView,
    ) -> TenantStorageUsageResponse {
        let mut total_bytes: u64 = 0;
        let mut settled = true;
        let mut ns_totals: BTreeMap<String, u64> = BTreeMap::new();
        let mut placed_shards: BTreeSet<(ShardKind, &str, &str, u32)> = BTreeSet::new();

        for assignment in assignments
            .values()
            .filter(|a| a.key.tenant_id == tenant_id)
        {
            placed_shards.insert((
                assignment.key.kind,
                assignment.key.namespace.as_str(),
                assignment.key.stream.as_str(),
                assignment.key.shard,
            ));
            let key = StorageUsageShardKey::from_shard_key(&assignment.key, assignment.incarnation);
            let (shard_bytes, shard_settled) = match self.shards.get(&key) {
                Some(entry) => (
                    entry.bytes.max(MIN_SHARD_STORAGE_BYTES),
                    entry.reported_this_term,
                ),
                None => (MIN_SHARD_STORAGE_BYTES, false),
            };
            if !shard_settled {
                settled = false;
            }
            let replicas = u64::from(replica_count(assignment));
            let counted = shard_bytes.saturating_mul(replicas);
            total_bytes = total_bytes.saturating_add(counted);
            let ns_entry = ns_totals
                .entry(assignment.key.namespace.clone())
                .or_insert(0);
            *ns_entry = ns_entry.saturating_add(counted);
        }

        // Count durable shards of newly created streams and caches that have not
        // yet been placed onto brokers at their 1 MiB * replication_factor
        // minimum so back-to-back creates cannot overshoot the limit.
        for (kind, resources) in [
            (ShardKind::Stream, &catalog.durable_streams),
            (ShardKind::Cache, &catalog.durable_caches),
        ] {
            for ((tenant, namespace, name), meta) in resources {
                if tenant != tenant_id {
                    continue;
                }
                for shard in 0..meta.shards {
                    if placed_shards.contains(&(kind, namespace.as_str(), name.as_str(), shard)) {
                        continue;
                    }
                    settled = false;
                    let counted =
                        MIN_SHARD_STORAGE_BYTES.saturating_mul(u64::from(meta.replication_factor));
                    total_bytes = total_bytes.saturating_add(counted);
                    let ns_entry = ns_totals.entry(namespace.clone()).or_insert(0);
                    *ns_entry = ns_entry.saturating_add(counted);
                }
            }
        }

        // Ensure namespaces with a configured limit appear even with zero shards.
        for (tenant, namespace) in catalog.limits.namespaces.keys() {
            if tenant == tenant_id {
                ns_totals.entry(namespace.clone()).or_insert(0);
            }
        }

        let kept_bytes: u64 = self
            .kept_by_node
            .values()
            .filter_map(|by_tenant| by_tenant.get(tenant_id).copied())
            .fold(0u64, u64::saturating_add);

        let namespaces = ns_totals
            .into_iter()
            .map(|(namespace, used_bytes)| {
                let limit_bytes = catalog.limits.namespace_limit(tenant_id, &namespace);
                NamespaceStorageUsage {
                    namespace,
                    limit_bytes,
                    used_bytes,
                }
            })
            .collect();

        TenantStorageUsageResponse {
            tenant_id: tenant_id.to_string(),
            limit_bytes: catalog.limits.effective_tenant_limit(tenant_id),
            used_bytes: total_bytes,
            settled,
            kept_bytes,
            namespaces,
        }
    }

    fn emit_tenant_metrics(&mut self, snapshot: &BrokerAnswerSnapshot) {
        for tenant in snapshot.tenants.values() {
            let label = if self.metric_tenants.contains(&tenant.tenant_id) {
                tenant.tenant_id.as_str()
            } else if self.metric_tenants.len() < self.metric_max {
                self.metric_tenants.insert(tenant.tenant_id.clone());
                tenant.tenant_id.as_str()
            } else {
                "_other"
            };
            metrics::gauge!(TENANT_STORAGE_USED_BYTES, "tenant_id" => label.to_owned())
                .set(tenant.used_bytes as f64);
            if let Some(limit) = tenant.limit_bytes {
                metrics::gauge!(TENANT_STORAGE_LIMIT_BYTES, "tenant_id" => label.to_owned())
                    .set(limit as f64);
            }
        }
    }

    /// Whether the 1-minute checkpoint interval has elapsed.
    pub fn checkpoint_due(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.last_checkpoint) >= CHECKPOINT_EVERY
    }

    /// Collect checkpoint batches of at most [`MAX_STORAGE_USAGE_ROWS`] rows
    /// for shards that are new or moved by at least [`CHECKPOINT_MIN_DELTA_BYTES`].
    /// Call [`Self::mark_checkpointed`] after each batch commits to the log.
    pub fn collect_checkpoint_batches(
        &mut self,
        now: Instant,
        force: bool,
    ) -> Vec<Vec<StorageUsageCheckpoint>> {
        if !force && !self.checkpoint_due(now) {
            return Vec::new();
        }
        self.last_checkpoint = now;
        let dirty: Vec<StorageUsageCheckpoint> = self
            .shards
            .iter()
            .filter(|(key, entry)| match self.checkpointed.get(*key) {
                None => true,
                Some(&prev) => entry.bytes.abs_diff(prev) >= CHECKPOINT_MIN_DELTA_BYTES,
            })
            .map(|(key, entry)| StorageUsageCheckpoint {
                key: key.shard_key(),
                incarnation: key.incarnation,
                term: entry.term,
                bytes: entry.bytes,
            })
            .collect();
        dirty
            .chunks(MAX_STORAGE_USAGE_ROWS)
            .map(|chunk| chunk.to_vec())
            .collect()
    }

    /// Record that `batch` was committed to the metadata log.
    pub fn mark_checkpointed(&mut self, batch: &[StorageUsageCheckpoint]) {
        for row in batch {
            let key = StorageUsageShardKey::from_shard_key(&row.key, row.incarnation);
            self.checkpointed.insert(key, row.bytes);
        }
    }

    /// Remove rows matching `scope` when a tenant, namespace, stream, cache,
    /// or full state is deleted or replaced.
    pub fn prune(&mut self, scope: &StorageUsagePrune) {
        self.shards.retain(|k, _| !scope.matches(k));
        self.checkpointed.retain(|k, _| !scope.matches(k));
        if matches!(scope, StorageUsagePrune::All) {
            self.low_disk_nodes.clear();
            self.kept_by_node.clear();
            self.brokers.clear();
        } else if let StorageUsagePrune::Tenant(tenant_id) = scope {
            for kept in self.kept_by_node.values_mut() {
                kept.remove(tenant_id);
            }
        }
    }

    /// Drop per-node state when a node re-registers or is removed.
    pub fn forget_node(&mut self, node_id: Option<&str>) {
        match node_id {
            Some(node_id) => {
                self.low_disk_nodes.remove(node_id);
                self.kept_by_node.remove(node_id);
                self.brokers.remove(node_id);
            }
            None => {
                self.low_disk_nodes.clear();
                self.kept_by_node.clear();
                self.brokers.clear();
            }
        }
    }

    /// Number of shard rows currently tracked in the table (for tests).
    #[cfg(test)]
    pub fn shard_row_count(&self) -> usize {
        self.shards.len()
    }
}

fn fence_node(node_id: &str, node: &Node, request: &StorageUsageReportRequest) -> StoreResult<()> {
    if request.incarnation != node.status.incarnation {
        return Err(StoreError::Conflict(format!(
            "storage usage report for incarnation {} of {node_id}, which is at {}",
            request.incarnation, node.status.incarnation
        )));
    }
    if let Some(registered_id) = node.status.storage_id.as_deref()
        && registered_id != request.storage_id
    {
        return Err(StoreError::Conflict(format!(
            "storage usage report for storage id {} of {node_id}, which is registered with {registered_id}",
            request.storage_id
        )));
    }
    Ok(())
}

fn assignment_includes(assignment: &ShardAssignment, node_id: &str) -> bool {
    assignment.leader == node_id || assignment.replicas.iter().any(|r| r == node_id)
}

fn replica_count(assignment: &ShardAssignment) -> u32 {
    let mut nodes: BTreeSet<&str> = BTreeSet::new();
    if !assignment.leader.is_empty() {
        nodes.insert(assignment.leader.as_str());
    }
    for replica in &assignment.replicas {
        nodes.insert(replica.as_str());
    }
    u32::try_from(nodes.len().max(1)).unwrap_or(u32::MAX)
}

fn flatten_snapshot(snapshot: &BrokerAnswerSnapshot) -> Vec<AnswerRow> {
    let mut rows = Vec::with_capacity(
        snapshot.tenants.len()
            + snapshot.namespaces.len()
            + snapshot.shards.len()
            + snapshot.low_disk_nodes.len(),
    );
    for tenant in snapshot.tenants.values() {
        rows.push(AnswerRow::Tenant(tenant.clone()));
    }
    for ns in snapshot.namespaces.values() {
        rows.push(AnswerRow::Namespace(ns.clone()));
    }
    for shard in snapshot.shards.values() {
        rows.push(AnswerRow::Shard(shard.clone()));
    }
    for node in &snapshot.low_disk_nodes {
        rows.push(AnswerRow::LowDiskNode(node.clone()));
    }
    rows
}

fn diff_snapshot(prev: &BrokerAnswerSnapshot, next: &BrokerAnswerSnapshot) -> Vec<AnswerRow> {
    let mut rows = Vec::new();
    for (k, tenant) in &next.tenants {
        if prev.tenants.get(k) != Some(tenant) {
            rows.push(AnswerRow::Tenant(tenant.clone()));
        }
    }
    for (k, ns) in &next.namespaces {
        if prev.namespaces.get(k) != Some(ns) {
            rows.push(AnswerRow::Namespace(ns.clone()));
        }
    }
    for (k, shard) in &next.shards {
        if prev.shards.get(k) != Some(shard) {
            rows.push(AnswerRow::Shard(shard.clone()));
        }
    }
    // Always carry current low-disk peers so the broker's 30 s freshness
    // window stays warm while a peer remains low.
    for node in &next.low_disk_nodes {
        rows.push(AnswerRow::LowDiskNode(node.clone()));
    }
    rows
}

fn build_page(
    control_plane_term: u64,
    answer_version: String,
    full: bool,
    next_cursor: Option<String>,
    slice: &[AnswerRow],
) -> StorageUsageReportResponse {
    let mut tenants = Vec::new();
    let mut namespaces = Vec::new();
    let mut shards = Vec::new();
    let mut low_disk_nodes = Vec::new();
    for row in slice {
        match row {
            AnswerRow::Tenant(t) => tenants.push(t.clone()),
            AnswerRow::Namespace(n) => namespaces.push(n.clone()),
            AnswerRow::Shard(s) => shards.push(s.clone()),
            AnswerRow::LowDiskNode(id) => low_disk_nodes.push(id.clone()),
        }
    }
    StorageUsageReportResponse {
        control_plane_term,
        answer_version,
        full,
        next_cursor,
        tenants,
        namespaces,
        shards,
        low_disk_nodes,
    }
}

#[cfg(test)]
mod tests;
