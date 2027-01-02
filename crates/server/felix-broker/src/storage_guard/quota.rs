//! Broker-side running storage estimate, pending-write accounting, and
//! failover hold-high state for tenant and namespace storage quotas.
//!
//! See `docs/tenant-storage-quotas-design.md`, "The broker's estimate" and
//! "The report".

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::{StorageGuard, StorageLimit};

/// Minimum counted storage bytes for a durable shard (1 MiB).
pub const MIN_SHARD_STORAGE_BYTES: u64 = 1024 * 1024;

/// How long a broker holds the higher pre-failover estimate after a
/// control-plane leader change before trusting an unsettled new total
/// (two 5-second report intervals).
pub const HOLD_HIGH_DURATION: Duration = Duration::from_secs(10);

/// Key identifying one durable shard on this broker for quota accounting and
/// peer low-disk checks.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ShardQuotaKey {
    pub tenant: String,
    pub namespace: String,
    pub stream: String,
    pub is_cache: bool,
    pub shard: u32,
}

impl ShardQuotaKey {
    pub fn new(
        tenant: impl Into<String>,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        is_cache: bool,
        shard: u32,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            namespace: namespace.into(),
            stream: stream.into(),
            is_cache,
            shard,
        }
    }
}

/// Snapshot of one open durable shard on this broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalShardSample {
    pub key: ShardQuotaKey,
    pub incarnation: Option<u64>,
    pub counted_bytes: u64,
    pub leading: bool,
    pub replicas: u32,
}

/// One tenant row from a control-plane storage-usage answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantAnswerInput {
    pub tenant_id: String,
    pub limit_bytes: Option<u64>,
    pub used_bytes: u64,
    pub settled: bool,
}

/// One namespace row from a control-plane storage-usage answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceAnswerInput {
    pub tenant_id: String,
    pub namespace: String,
    pub limit_bytes: Option<u64>,
    pub used_bytes: u64,
}

/// One shard figure from a control-plane storage-usage answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardAnswerInput {
    pub key: ShardQuotaKey,
    pub incarnation: u64,
    pub bytes: u64,
    pub replicas: u32,
}

/// Complete control-plane storage-usage answer ready to apply to
/// [`StorageGuard`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StorageAnswerInput {
    pub control_plane_term: u64,
    pub full: bool,
    pub tenants: Vec<TenantAnswerInput>,
    pub namespaces: Vec<NamespaceAnswerInput>,
    pub shards: Vec<ShardAnswerInput>,
}

/// RAII handle for an admitted write whose encoded bytes are counted in
/// `pending` until the write is appended to the log or fails.
pub struct PendingWrite {
    inner: Option<ActivePending>,
}

struct ActivePending {
    guard: Arc<StorageGuard>,
    key: ShardQuotaKey,
    entry_bytes: u64,
}

impl std::fmt::Debug for PendingWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingWrite")
            .field("active", &self.inner.is_some())
            .finish()
    }
}

impl PendingWrite {
    pub(crate) fn none() -> Self {
        Self { inner: None }
    }

    pub(crate) fn active(guard: Arc<StorageGuard>, key: ShardQuotaKey, entry_bytes: u64) -> Self {
        Self {
            inner: Some(ActivePending {
                guard,
                key,
                entry_bytes,
            }),
        }
    }

    /// Whether this guard is tracking pending bytes against an active quota.
    pub fn is_active(&self) -> bool {
        self.inner.is_some()
    }

    /// Release pending bytes and, when `counted_bytes` is known, refresh this
    /// shard's local log size under the same tenant lock so the running
    /// estimate never dips between append and release.
    pub fn finish(mut self, counted_bytes: Option<u64>) {
        if let Some(active) = self.inner.take() {
            active
                .guard
                .release_pending(&active.key, active.entry_bytes, counted_bytes);
        }
    }
}

impl Drop for PendingWrite {
    fn drop(&mut self) {
        if let Some(active) = self.inner.take() {
            active
                .guard
                .release_pending(&active.key, active.entry_bytes, None);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ShardFigure {
    pub(super) incarnation: u64,
    pub(super) bytes: u64,
    pub(super) replicas: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LocalShard {
    pub(super) incarnation: Option<u64>,
    pub(super) counted_bytes: u64,
    pub(super) pending_bytes: u64,
    pub(super) leading: bool,
    pub(super) replicas: u32,
}

impl LocalShard {
    fn effective_local(&self) -> u64 {
        self.counted_bytes
            .max(MIN_SHARD_STORAGE_BYTES)
            .saturating_add(self.pending_bytes)
    }

    fn contrib(&self, figure: Option<&ShardFigure>) -> i128 {
        let matched = figure.filter(|f| {
            self.incarnation.is_none()
                || f.incarnation == 0
                || self.incarnation == Some(f.incarnation)
        });
        let fig_bytes = matched.map_or(0, |f| f.bytes);
        let replicas = matched.map(|f| f.replicas).unwrap_or(self.replicas).max(1) as i128;
        let diff = (self.effective_local() as i128) - (fig_bytes as i128);
        if self.leading {
            diff * replicas
        } else {
            diff.max(0) * replicas
        }
    }

    fn replicas_for(&self, figure: Option<&ShardFigure>) -> u32 {
        let matched = figure.filter(|f| {
            self.incarnation.is_none()
                || f.incarnation == 0
                || self.incarnation == Some(f.incarnation)
        });
        matched.map(|f| f.replicas).unwrap_or(self.replicas).max(1)
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct ScopeSnapshot {
    pub(super) total: u64,
    pub(super) settled: bool,
    pub(super) figures: HashMap<ShardQuotaKey, ShardFigure>,
    pub(super) delta: i128,
}

impl ScopeSnapshot {
    pub(super) fn estimate(&self) -> u64 {
        let sum = (self.total as i128) + self.delta;
        if sum <= 0 {
            0
        } else if sum > u64::MAX as i128 {
            u64::MAX
        } else {
            sum as u64
        }
    }

    fn recompute_delta(
        &mut self,
        shards: &HashMap<ShardQuotaKey, LocalShard>,
        ns_filter: Option<&str>,
    ) {
        let mut delta: i128 = 0;
        for (key, local) in shards {
            if ns_filter.is_some_and(|ns| key.namespace != ns) {
                continue;
            }
            delta += local.contrib(self.figures.get(key));
        }
        self.delta = delta;
    }

    fn adjust_shard(
        &mut self,
        key: &ShardQuotaKey,
        old: Option<&LocalShard>,
        new: Option<&LocalShard>,
    ) {
        let fig = self.figures.get(key);
        let before = old.map_or(0, |s| s.contrib(fig));
        let after = new.map_or(0, |s| s.contrib(fig));
        self.delta += after - before;
    }

    fn estimate_with_additional(
        &self,
        key: &ShardQuotaKey,
        local: Option<&LocalShard>,
        entry_bytes: u64,
    ) -> u64 {
        let fig = self.figures.get(key);
        let (before, after) = match local {
            Some(existing) => {
                let mut updated = existing.clone();
                updated.pending_bytes = updated.pending_bytes.saturating_add(entry_bytes);
                (existing.contrib(fig), updated.contrib(fig))
            }
            None => {
                let synthetic = LocalShard {
                    incarnation: None,
                    counted_bytes: MIN_SHARD_STORAGE_BYTES,
                    pending_bytes: entry_bytes,
                    leading: true,
                    replicas: fig.map_or(1, |f| f.replicas.max(1)),
                };
                (0, synthetic.contrib(fig))
            }
        };
        let sum = (self.total as i128) + self.delta + (after - before);
        if sum <= 0 {
            0
        } else if sum > u64::MAX as i128 {
            u64::MAX
        } else {
            sum as u64
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct HeldSnapshot {
    pub(super) snapshot: ScopeSnapshot,
    pub(super) expires_at: Instant,
}

#[derive(Debug, Default)]
pub(super) struct NamespaceQuotaState {
    pub(super) limit: Option<u64>,
    pub(super) current: ScopeSnapshot,
    pub(super) held: Option<HeldSnapshot>,
}

impl NamespaceQuotaState {
    fn estimate(&mut self, now: Instant) -> u64 {
        let cur = self.current.estimate();
        if self.current.settled {
            self.held = None;
            return cur;
        }
        if let Some(held) = &self.held {
            if now < held.expires_at {
                return cur.max(held.snapshot.estimate());
            }
            self.held = None;
        }
        cur
    }

    fn estimate_with_additional(
        &mut self,
        key: &ShardQuotaKey,
        local: Option<&LocalShard>,
        entry_bytes: u64,
        now: Instant,
    ) -> u64 {
        let cur = self
            .current
            .estimate_with_additional(key, local, entry_bytes);
        if self.current.settled {
            self.held = None;
            return cur;
        }
        if let Some(held) = &self.held {
            if now < held.expires_at {
                return cur.max(
                    held.snapshot
                        .estimate_with_additional(key, local, entry_bytes),
                );
            }
            self.held = None;
        }
        cur
    }
}

/// Per-tenant quota state protected by a single mutex covering the tenant and
/// all of its namespaces.
#[derive(Debug, Default)]
pub(super) struct TenantQuotaState {
    pub(super) limit: Option<u64>,
    pub(super) control_plane_term: u64,
    pub(super) current: ScopeSnapshot,
    pub(super) held: Option<HeldSnapshot>,
    pub(super) namespaces: HashMap<String, NamespaceQuotaState>,
    pub(super) shards: HashMap<ShardQuotaKey, LocalShard>,
}

impl TenantQuotaState {
    pub(super) fn has_any_limit(&self) -> bool {
        self.limit.is_some() || self.namespaces.values().any(|ns| ns.limit.is_some())
    }

    fn tenant_estimate(&mut self, now: Instant) -> u64 {
        let cur = self.current.estimate();
        if self.current.settled {
            self.held = None;
            return cur;
        }
        if let Some(held) = &self.held {
            if now < held.expires_at {
                return cur.max(held.snapshot.estimate());
            }
            self.held = None;
        }
        cur
    }

    fn tenant_estimate_with_additional(
        &mut self,
        key: &ShardQuotaKey,
        entry_bytes: u64,
        now: Instant,
    ) -> u64 {
        let local = self.shards.get(key);
        let cur = self
            .current
            .estimate_with_additional(key, local, entry_bytes);
        if self.current.settled {
            self.held = None;
            return cur;
        }
        if let Some(held) = &self.held {
            if now < held.expires_at {
                return cur.max(
                    held.snapshot
                        .estimate_with_additional(key, local, entry_bytes),
                );
            }
            self.held = None;
        }
        cur
    }

    fn adjust_deltas(
        &mut self,
        key: &ShardQuotaKey,
        old: Option<&LocalShard>,
        new: Option<&LocalShard>,
    ) {
        self.current.adjust_shard(key, old, new);
        if let Some(held) = &mut self.held {
            held.snapshot.adjust_shard(key, old, new);
        }
        if let Some(ns) = self.namespaces.get_mut(&key.namespace) {
            ns.current.adjust_shard(key, old, new);
            if let Some(held) = &mut ns.held {
                held.snapshot.adjust_shard(key, old, new);
            }
        }
    }

    fn recompute_all_deltas(&mut self) {
        self.current.recompute_delta(&self.shards, None);
        if let Some(held) = &mut self.held {
            held.snapshot.recompute_delta(&self.shards, None);
        }
        for (ns_name, ns) in &mut self.namespaces {
            ns.current.recompute_delta(&self.shards, Some(ns_name));
            if let Some(held) = &mut ns.held {
                held.snapshot.recompute_delta(&self.shards, Some(ns_name));
            }
        }
    }

    fn upsert_local_shard(&mut self, sample: LocalShardSample) {
        let key = sample.key;
        let old = self.shards.get(&key).cloned();
        let pending_bytes = old.as_ref().map_or(0, |s| s.pending_bytes);
        let new = LocalShard {
            incarnation: sample
                .incarnation
                .or_else(|| old.as_ref().and_then(|s| s.incarnation)),
            counted_bytes: sample.counted_bytes.max(MIN_SHARD_STORAGE_BYTES),
            pending_bytes,
            leading: sample.leading,
            replicas: sample.replicas.max(1),
        };
        self.adjust_deltas(&key, old.as_ref(), Some(&new));
        self.shards.insert(key, new);
    }

    fn remove_local_shard(&mut self, key: &ShardQuotaKey) {
        if let Some(old) = self.shards.remove(key) {
            self.adjust_deltas(key, Some(&old), None);
        }
    }
}

/// Decision returned from under a tenant lock so `judge_full` and refusal
/// observers always run after the tenant mutex is released.
enum AdmitOutcome {
    Allowed {
        pending_added: bool,
        tenant_check: Option<(u64, u64)>,
        ns_check: Option<(u64, u64)>,
    },
    Refused {
        limit: StorageLimit,
        estimate: u64,
        ceiling: u64,
    },
}

impl StorageGuard {
    /// Whether any tenant or namespace currently has a storage limit enforced
    /// on this broker.
    pub fn has_any_quota(&self) -> bool {
        self.any_quota.load(Ordering::Relaxed)
    }

    /// Whether `tenant` currently has a tenant or namespace storage limit.
    pub fn tenant_has_limit(&self, tenant: &str) -> bool {
        if !self.any_quota.load(Ordering::Relaxed) {
            return false;
        }
        let map = self.quotas.read();
        map.get(tenant)
            .is_some_and(|lock| lock.lock().has_any_limit())
    }

    /// Current running storage estimate for `tenant` (or `None` if no quota
    /// state is tracked for it).
    pub fn tenant_estimate(&self, tenant: &str) -> Option<u64> {
        self.tenant_estimate_at(tenant, Instant::now())
    }

    /// Current running storage estimate for `tenant` evaluated at `now`.
    pub fn tenant_estimate_at(&self, tenant: &str, now: Instant) -> Option<u64> {
        let lock = self.quotas.read().get(tenant).cloned()?;
        let mut state = lock.lock();
        Some(state.tenant_estimate(now))
    }

    /// Current running storage estimate for `(tenant, namespace)` evaluated at
    /// `now`.
    pub fn namespace_estimate_at(
        &self,
        tenant: &str,
        namespace: &str,
        now: Instant,
    ) -> Option<u64> {
        let lock = self.quotas.read().get(tenant).cloned()?;
        let mut state = lock.lock();
        state
            .namespaces
            .get_mut(namespace)
            .map(|ns| ns.estimate(now))
    }

    /// Update or insert one local durable shard's observed size, leadership,
    /// and replica count. Returns `(previous_counted_bytes, replicas)` when
    /// the shard was already tracked.
    pub fn update_local_shard(&self, sample: LocalShardSample) -> Option<(u64, u32)> {
        if !self.any_quota.load(Ordering::Relaxed) {
            return None;
        }
        let lock = self.quotas.read().get(&sample.key.tenant).cloned()?;
        let mut state = lock.lock();
        let prev = state.shards.get(&sample.key).map(|s| {
            let replicas = s.replicas_for(state.current.figures.get(&sample.key));
            (s.counted_bytes, replicas)
        });
        state.upsert_local_shard(sample);
        prev
    }

    /// Notification fired whenever this broker starts leading a shard of a
    /// tenant that has an active storage limit.
    pub fn leader_report_wake(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.leader_report_wake)
    }

    /// Update a local shard's leadership flag and latest counted storage bytes
    /// (preserving `pending_bytes`). When `leading` is true and the tenant has
    /// an active storage limit, wakes [`Self::leader_report_wake`] so the
    /// storage-usage reporter reports at once.
    pub fn set_shard_leading(
        &self,
        key: &ShardQuotaKey,
        leading: bool,
        counted_bytes: Option<u64>,
        replicas: Option<u32>,
        incarnation: Option<u64>,
    ) {
        if !self.any_quota.load(Ordering::Relaxed) {
            return;
        }
        let Some(lock) = self.quotas.read().get(&key.tenant).cloned() else {
            return;
        };
        let wake = {
            let mut state = lock.lock();
            let old = state.shards.get(key).cloned();
            let new = match &old {
                Some(prev) => LocalShard {
                    incarnation: incarnation.or(prev.incarnation),
                    counted_bytes: counted_bytes
                        .unwrap_or(prev.counted_bytes)
                        .max(MIN_SHARD_STORAGE_BYTES),
                    pending_bytes: prev.pending_bytes,
                    leading,
                    replicas: replicas.unwrap_or(prev.replicas).max(1),
                },
                None => LocalShard {
                    incarnation,
                    counted_bytes: counted_bytes
                        .unwrap_or(MIN_SHARD_STORAGE_BYTES)
                        .max(MIN_SHARD_STORAGE_BYTES),
                    pending_bytes: 0,
                    leading,
                    replicas: replicas.unwrap_or(1).max(1),
                },
            };
            state.adjust_deltas(key, old.as_ref(), Some(&new));
            state.shards.insert(key.clone(), new);
            leading && state.has_any_limit()
        };
        if wake {
            self.leader_report_wake.notify_one();
        }
    }

    /// Update a local shard's counted bytes in the running estimate without
    /// modifying the group allowance (callers that measure exact purge delta
    /// credit [`Self::freed_bytes`] directly).
    pub fn set_shard_counted_bytes(&self, key: &ShardQuotaKey, counted_bytes: u64) {
        if !self.any_quota.load(Ordering::Relaxed) {
            return;
        }
        let Some(lock) = self.quotas.read().get(&key.tenant).cloned() else {
            return;
        };
        let mut state = lock.lock();
        if let Some(prev) = state.shards.get(key).cloned() {
            let mut new = prev.clone();
            new.counted_bytes = counted_bytes.max(MIN_SHARD_STORAGE_BYTES);
            state.adjust_deltas(key, Some(&prev), Some(&new));
            state.shards.insert(key.clone(), new);
        }
    }

    /// Refresh a local shard's counted bytes after a purge, snapshot, or
    /// replication append. If `leading` and bytes dropped, credits the freed
    /// bytes (times replicas) back to the group allowance.
    pub fn refresh_shard_bytes(&self, key: &ShardQuotaKey, counted_bytes: u64) {
        let counted = counted_bytes.max(MIN_SHARD_STORAGE_BYTES);
        let freed = if self.any_quota.load(Ordering::Relaxed) {
            if let Some(lock) = self.quotas.read().get(&key.tenant).cloned() {
                let mut state = lock.lock();
                let old = state.shards.get(key).cloned();
                if let Some(prev) = old {
                    let replicas = prev.replicas_for(state.current.figures.get(key));
                    let freed = if prev.leading && counted < prev.counted_bytes {
                        Some((prev.counted_bytes - counted).saturating_mul(u64::from(replicas)))
                    } else {
                        None
                    };
                    let mut new = prev.clone();
                    new.counted_bytes = counted;
                    state.adjust_deltas(key, Some(&prev), Some(&new));
                    state.shards.insert(key.clone(), new);
                    freed
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        if let Some(bytes) = freed {
            self.freed_bytes(&key.tenant, &key.namespace, bytes);
        }
    }

    /// Remove a closed or unplaced shard from local quota tracking.
    pub fn remove_local_shard(&self, key: &ShardQuotaKey) {
        if !self.any_quota.load(Ordering::Relaxed) {
            return;
        }
        if let Some(lock) = self.quotas.read().get(&key.tenant).cloned() {
            lock.lock().remove_local_shard(key);
        }
    }

    /// Apply a complete control-plane storage-usage answer together with the
    /// broker's current open durable shards (both led and followed), enforcing
    /// the control-plane leader-change hold-high rule and updating `full`
    /// states.
    pub fn apply_storage_answer(
        &self,
        answer: StorageAnswerInput,
        local_shards: Vec<LocalShardSample>,
        now: Instant,
    ) {
        // Group local shards by tenant for O(1) lookup.
        let mut local_by_tenant: HashMap<String, Vec<LocalShardSample>> = HashMap::new();
        for sample in local_shards {
            local_by_tenant
                .entry(sample.key.tenant.clone())
                .or_default()
                .push(sample);
        }

        // Group answer rows by tenant.
        let mut tenants_in_answer: HashMap<String, TenantAnswerInput> = HashMap::new();
        for row in answer.tenants {
            tenants_in_answer.insert(row.tenant_id.clone(), row);
        }
        let mut ns_by_tenant: HashMap<String, Vec<NamespaceAnswerInput>> = HashMap::new();
        for row in answer.namespaces {
            ns_by_tenant
                .entry(row.tenant_id.clone())
                .or_default()
                .push(row);
        }
        let mut shards_by_tenant: HashMap<String, Vec<ShardAnswerInput>> = HashMap::new();
        for row in answer.shards {
            shards_by_tenant
                .entry(row.key.tenant.clone())
                .or_default()
                .push(row);
        }

        let mut affected_tenants: HashSet<String> = HashSet::new();
        affected_tenants.extend(tenants_in_answer.keys().cloned());
        affected_tenants.extend(ns_by_tenant.keys().cloned());
        affected_tenants.extend(shards_by_tenant.keys().cloned());

        let mut clear_full: Vec<(String, Option<String>)> = Vec::new();
        let mut judge_calls: Vec<(String, Option<String>, u64, u64)> = Vec::new();

        {
            let mut quotas = self.quotas.write();
            if answer.full {
                let stale: Vec<String> = quotas
                    .keys()
                    .filter(|t| !affected_tenants.contains(*t))
                    .cloned()
                    .collect();
                for tenant in stale {
                    if let Some(lock) = quotas.remove(&tenant) {
                        let st = lock.lock();
                        clear_full.push((tenant.clone(), None));
                        for ns in st.namespaces.keys() {
                            clear_full.push((tenant.clone(), Some(ns.clone())));
                        }
                    }
                }
            }

            for tenant_id in affected_tenants {
                let lock = quotas
                    .entry(tenant_id.clone())
                    .or_insert_with(|| Arc::new(Mutex::new(TenantQuotaState::default())))
                    .clone();
                let mut state = lock.lock();

                // Synchronize local shards for this tenant while preserving in-flight pending bytes.
                let samples = local_by_tenant.remove(&tenant_id).unwrap_or_default();
                let mut seen_keys: HashSet<ShardQuotaKey> = HashSet::with_capacity(samples.len());
                for sample in samples {
                    seen_keys.insert(sample.key.clone());
                    let pending_bytes = state
                        .shards
                        .get(&sample.key)
                        .map_or(0, |existing| existing.pending_bytes);
                    let incarnation = sample.incarnation.or_else(|| {
                        state
                            .shards
                            .get(&sample.key)
                            .and_then(|existing| existing.incarnation)
                    });
                    state.shards.insert(
                        sample.key,
                        LocalShard {
                            incarnation,
                            counted_bytes: sample.counted_bytes.max(MIN_SHARD_STORAGE_BYTES),
                            pending_bytes,
                            leading: sample.leading,
                            replicas: sample.replicas.max(1),
                        },
                    );
                }
                if answer.full {
                    state
                        .shards
                        .retain(|key, shard| seen_keys.contains(key) || shard.pending_bytes > 0);
                }

                let term_changed = state.control_plane_term != 0
                    && answer.control_plane_term > state.control_plane_term;

                let mut next_figures = if answer.full {
                    HashMap::new()
                } else {
                    state.current.figures.clone()
                };
                if let Some(shard_rows) = shards_by_tenant.remove(&tenant_id) {
                    for row in shard_rows {
                        next_figures.insert(
                            row.key,
                            ShardFigure {
                                incarnation: row.incarnation,
                                bytes: row.bytes,
                                replicas: row.replicas.max(1),
                            },
                        );
                    }
                }

                if let Some(t_row) = tenants_in_answer.remove(&tenant_id) {
                    if term_changed && !t_row.settled {
                        let old_cur_est = state.current.estimate();
                        let existing_held = state.held.take().filter(|h| now < h.expires_at);
                        let chosen = match existing_held {
                            Some(h) if h.snapshot.estimate() > old_cur_est => h.snapshot,
                            _ => state.current.clone(),
                        };
                        state.held = Some(HeldSnapshot {
                            snapshot: chosen,
                            expires_at: now + HOLD_HIGH_DURATION,
                        });
                    } else if t_row.settled {
                        state.held = None;
                    }
                    state.limit = t_row.limit_bytes;
                    state.current.total = t_row.used_bytes;
                    state.current.settled = t_row.settled;
                    state.current.figures = next_figures.clone();
                } else {
                    state.current.figures = next_figures.clone();
                }

                if answer.control_plane_term > state.control_plane_term {
                    state.control_plane_term = answer.control_plane_term;
                }

                let tenant_settled = state.current.settled;
                let ns_rows = ns_by_tenant.remove(&tenant_id).unwrap_or_default();
                let mut seen_ns: HashSet<String> = HashSet::with_capacity(ns_rows.len());
                for ns_row in ns_rows {
                    seen_ns.insert(ns_row.namespace.clone());
                    let ns_figures: HashMap<ShardQuotaKey, ShardFigure> = next_figures
                        .iter()
                        .filter(|(k, _)| k.namespace == ns_row.namespace)
                        .map(|(k, v)| (k.clone(), *v))
                        .collect();
                    let ns_state = state
                        .namespaces
                        .entry(ns_row.namespace.clone())
                        .or_default();
                    if term_changed && !tenant_settled {
                        let old_cur_est = ns_state.current.estimate();
                        let existing_held = ns_state.held.take().filter(|h| now < h.expires_at);
                        let chosen = match existing_held {
                            Some(h) if h.snapshot.estimate() > old_cur_est => h.snapshot,
                            _ => ns_state.current.clone(),
                        };
                        ns_state.held = Some(HeldSnapshot {
                            snapshot: chosen,
                            expires_at: now + HOLD_HIGH_DURATION,
                        });
                    } else if tenant_settled {
                        ns_state.held = None;
                    }
                    ns_state.limit = ns_row.limit_bytes;
                    ns_state.current.total = ns_row.used_bytes;
                    ns_state.current.settled = tenant_settled;
                    ns_state.current.figures = ns_figures;
                }
                if answer.full {
                    let removed_ns: Vec<String> = state
                        .namespaces
                        .keys()
                        .filter(|ns| !seen_ns.contains(*ns))
                        .cloned()
                        .collect();
                    for ns in removed_ns {
                        state.namespaces.remove(&ns);
                        clear_full.push((tenant_id.clone(), Some(ns)));
                    }
                }

                state.recompute_all_deltas();

                if let Some(limit) = state.limit {
                    let est = state.tenant_estimate(now);
                    judge_calls.push((tenant_id.clone(), None, est, limit));
                } else {
                    clear_full.push((tenant_id.clone(), None));
                }

                let ns_names: Vec<String> = state.namespaces.keys().cloned().collect();
                for ns_name in ns_names {
                    if let Some(ns_state) = state.namespaces.get_mut(&ns_name) {
                        if let Some(limit) = ns_state.limit {
                            let est = ns_state.estimate(now);
                            judge_calls.push((tenant_id.clone(), Some(ns_name), est, limit));
                        } else {
                            clear_full.push((tenant_id.clone(), Some(ns_name)));
                        }
                    }
                }

                if !state.has_any_limit() && state.shards.values().all(|s| s.pending_bytes == 0) {
                    drop(state);
                    quotas.remove(&tenant_id);
                }
            }

            let any = quotas.values().any(|lock| lock.lock().has_any_limit());
            self.any_quota.store(any, Ordering::Relaxed);
        }

        // Apply full-state updates outside the quota locks.
        for (tenant, ns) in clear_full {
            self.not_full(&tenant, ns.as_deref());
        }
        for (tenant, ns, est, limit) in judge_calls {
            self.judge_full(&tenant, ns.as_deref(), est, limit, true);
        }
    }

    /// Admit a durable write of `entry_bytes` (single-copy encoded frame bytes)
    /// on `key`, checking disk room, peer low-disk majority, and tenant /
    /// namespace storage quotas atomically under the tenant's lock.
    ///
    /// When no storage limit and no disk guard is active, this performs only
    /// relaxed atomic loads and takes no lock.
    pub fn admit_write_with_cost(
        self: &Arc<Self>,
        key: &ShardQuotaKey,
        entry_bytes: u64,
    ) -> crate::error::Result<PendingWrite> {
        self.admit_write_with_cost_at(key, entry_bytes, false, Instant::now())
    }

    /// Advisory quota + disk check (used for unawaited publishes at ingress):
    /// checks whether `entry_bytes` fits without adding to `pending`.
    pub fn admit_advisory_with_cost(
        &self,
        key: &ShardQuotaKey,
        entry_bytes: u64,
    ) -> crate::error::Result<()> {
        self.admit_core(key, entry_bytes, true, Instant::now())
            .map(|_| ())
    }

    /// Internal testable entry point taking an explicit clock `now`.
    pub fn admit_write_with_cost_at(
        self: &Arc<Self>,
        key: &ShardQuotaKey,
        entry_bytes: u64,
        advisory: bool,
        now: Instant,
    ) -> crate::error::Result<PendingWrite> {
        let pending_added = self.admit_core(key, entry_bytes, advisory, now)?;
        if pending_added {
            Ok(PendingWrite::active(
                Arc::clone(self),
                key.clone(),
                entry_bytes,
            ))
        } else {
            Ok(PendingWrite::none())
        }
    }

    fn admit_core(
        &self,
        key: &ShardQuotaKey,
        entry_bytes: u64,
        advisory: bool,
        now: Instant,
    ) -> crate::error::Result<bool> {
        self.admit_write_for_shard(
            &key.tenant,
            &key.namespace,
            &key.stream,
            key.is_cache,
            key.shard,
        )?;
        if !self.any_quota.load(Ordering::Relaxed) {
            return Ok(false);
        }
        let Some(lock) = self.quotas.read().get(&key.tenant).cloned() else {
            return Ok(false);
        };
        let outcome = {
            let mut state = lock.lock();
            if !state.has_any_limit() {
                return Ok(false);
            }
            if let Some(t_limit) = state.limit {
                let current_est = state.tenant_estimate(now);
                let after_est = state.tenant_estimate_with_additional(key, entry_bytes, now);
                if after_est > t_limit {
                    AdmitOutcome::Refused {
                        limit: StorageLimit::Tenant,
                        estimate: current_est,
                        ceiling: t_limit,
                    }
                } else {
                    Self::check_namespace_and_admit(
                        &mut state,
                        key,
                        entry_bytes,
                        advisory,
                        now,
                        Some(t_limit),
                    )
                }
            } else {
                Self::check_namespace_and_admit(&mut state, key, entry_bytes, advisory, now, None)
            }
        };

        match outcome {
            AdmitOutcome::Allowed {
                pending_added,
                tenant_check,
                ns_check,
            } => {
                if let Some((est, limit)) = tenant_check {
                    self.judge_full(&key.tenant, None, est, limit, false);
                }
                if let Some((est, limit)) = ns_check {
                    self.judge_full(&key.tenant, Some(&key.namespace), est, limit, false);
                }
                Ok(pending_added)
            }
            AdmitOutcome::Refused {
                limit,
                estimate,
                ceiling,
            } => {
                match limit {
                    StorageLimit::Tenant => {
                        self.judge_full(&key.tenant, None, estimate, ceiling, false);
                    }
                    StorageLimit::Namespace => {
                        self.judge_full(
                            &key.tenant,
                            Some(&key.namespace),
                            estimate,
                            ceiling,
                            false,
                        );
                    }
                    StorageLimit::Disk => {}
                }
                Err(self.refuse(&key.tenant, limit))
            }
        }
    }

    fn check_namespace_and_admit(
        state: &mut TenantQuotaState,
        key: &ShardQuotaKey,
        entry_bytes: u64,
        advisory: bool,
        now: Instant,
        tenant_limit: Option<u64>,
    ) -> AdmitOutcome {
        let local_copy = state.shards.get(key).cloned();
        if let Some(ns_state) = state.namespaces.get_mut(&key.namespace)
            && let Some(ns_limit) = ns_state.limit
        {
            let current_ns = ns_state.estimate(now);
            let after_ns =
                ns_state.estimate_with_additional(key, local_copy.as_ref(), entry_bytes, now);
            if after_ns > ns_limit {
                return AdmitOutcome::Refused {
                    limit: StorageLimit::Namespace,
                    estimate: current_ns,
                    ceiling: ns_limit,
                };
            }
        }

        if advisory {
            return AdmitOutcome::Allowed {
                pending_added: false,
                tenant_check: None,
                ns_check: None,
            };
        }

        let old = state.shards.get(key).cloned();
        let new = match &old {
            Some(prev) => {
                let mut updated = prev.clone();
                updated.pending_bytes = updated.pending_bytes.saturating_add(entry_bytes);
                updated
            }
            None => LocalShard {
                incarnation: None,
                counted_bytes: MIN_SHARD_STORAGE_BYTES,
                pending_bytes: entry_bytes,
                leading: true,
                replicas: state
                    .current
                    .figures
                    .get(key)
                    .map_or(1, |f| f.replicas.max(1)),
            },
        };
        state.adjust_deltas(key, old.as_ref(), Some(&new));
        state.shards.insert(key.clone(), new);

        let tenant_check = tenant_limit.map(|lim| (state.tenant_estimate(now), lim));
        let ns_check = state
            .namespaces
            .get_mut(&key.namespace)
            .and_then(|ns| ns.limit.map(|lim| (ns.estimate(now), lim)));

        AdmitOutcome::Allowed {
            pending_added: true,
            tenant_check,
            ns_check,
        }
    }

    pub(super) fn release_pending(
        &self,
        key: &ShardQuotaKey,
        entry_bytes: u64,
        counted_bytes: Option<u64>,
    ) {
        let Some(lock) = self.quotas.read().get(&key.tenant).cloned() else {
            return;
        };
        let (tenant_check, ns_check) = {
            let mut state = lock.lock();
            if let Some(prev) = state.shards.get(key).cloned() {
                let mut new = prev.clone();
                new.pending_bytes = new.pending_bytes.saturating_sub(entry_bytes);
                if let Some(bytes) = counted_bytes {
                    new.counted_bytes = bytes.max(MIN_SHARD_STORAGE_BYTES);
                }
                state.adjust_deltas(key, Some(&prev), Some(&new));
                state.shards.insert(key.clone(), new);
            }
            let now = Instant::now();
            let tenant_check = state.limit.map(|lim| (state.tenant_estimate(now), lim));
            let ns_check = state
                .namespaces
                .get_mut(&key.namespace)
                .and_then(|ns| ns.limit.map(|lim| (ns.estimate(now), lim)));
            (tenant_check, ns_check)
        };
        if let Some((est, limit)) = tenant_check {
            self.judge_full(&key.tenant, None, est, limit, false);
        }
        if let Some((est, limit)) = ns_check {
            self.judge_full(&key.tenant, Some(&key.namespace), est, limit, false);
        }
    }
}
