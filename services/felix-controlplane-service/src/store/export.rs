//! The whole metadata state as one serializable value.
//!
//! This is the Raft state machine's snapshot format and the shape `ImportState` loads
//! into a group, so its serialized shape is a compatibility surface.
use crate::auth::felix_token::TenantSigningKeys;
use crate::auth::idp_registry::IdpIssuerConfig;
use crate::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use crate::model::{
    Cache, CacheChange, CacheKey, Namespace, NamespaceChange, NamespaceKey, Node, NodeChange,
    ShardAssignment, ShardAssignmentChange, ShardKey, Stream, StreamChange, StreamKey, Tenant,
    TenantChange,
};
use crate::store::MetadataStore;
use crate::store::{StoreError, StoreResult};

/// The exported snapshot format version. Bump on shape changes; an import
/// refuses a newer version rather than misreading it.
pub(super) const EXPORTED_STATE_VERSION: u16 = 1;

/// The whole store as one serializable value — the Raft state machine's
/// snapshot format.
///
/// Every map is exported as a **sorted** vector: two replicas that applied
/// the same command log must serialize byte-identical state, and HashMap
/// iteration order is the one thing in this store that would differ between
/// them. Change logs come with their sequence positions, so a restored
/// store keeps answering `changes(since)` exactly as the original —
/// including the resnapshot signals a stale `since` triggers.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ExportedState {
    pub(super) v: u16,
    pub(super) tenants: Vec<(String, Tenant)>,
    pub(super) namespaces: Vec<(NamespaceKey, Namespace)>,
    pub(super) streams: Vec<(StreamKey, Stream)>,
    pub(super) caches: Vec<(CacheKey, Cache)>,
    pub(super) nodes: Vec<(String, Node)>,
    pub(super) node_changes: ExportedLog<NodeChange>,
    pub(super) shards: Vec<(ShardKey, ShardAssignment)>,
    pub(super) shard_changes: ExportedLog<ShardAssignmentChange>,
    pub(super) tenant_changes: ExportedLog<TenantChange>,
    pub(super) namespace_changes: ExportedLog<NamespaceChange>,
    pub(super) stream_changes: ExportedLog<StreamChange>,
    pub(super) cache_changes: ExportedLog<CacheChange>,
    pub(super) idp_issuers: Vec<(String, Vec<IdpIssuerConfig>)>,
    pub(super) tenant_signing_keys: Vec<(String, TenantSigningKeys)>,
    pub(super) rbac_policies: Vec<(String, Vec<PolicyRule>)>,
    pub(super) rbac_groupings: Vec<(String, Vec<GroupingRule>)>,
    pub(super) auth_bootstrapped: Vec<(String, bool)>,
    /// Absent from a state exported before moves could be paused, and left
    /// out while they are not, so such a snapshot is byte for byte what it
    /// was.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) moves_paused: bool,
    /// The placement token and lease holder. In a Raft snapshot because a
    /// fenced write's outcome depends on them, and every replica has to
    /// decide it the same way. Absent from older snapshots, as for
    /// `moves_paused`.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(super) placement_token: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) placement_holder: Option<String>,
    /// Refresh tokens, by hash only. In a Raft snapshot because a follower
    /// that installs one must agree with the leader on which tokens exist and
    /// which are spent or revoked. Absent from older snapshots, and from a
    /// store-trait export, which has no store-wide way to list them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) refresh_tokens: Vec<crate::auth::refresh_token::RefreshToken>,
    /// Fleet features an operator finalized. Absent from older snapshots and
    /// left out while empty, as for `moves_paused`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub(super) fleet_enabled: std::collections::BTreeSet<String>,
    /// Data directories declared dead (level 42). Absent from older
    /// snapshots and left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) declared_dead: Vec<crate::model::DeclaredDead>,
    /// Committed audit records (level 49). Absent from older snapshots and
    /// left out while none was ever recorded. An import keeps the group's
    /// own log instead of this one.
    #[serde(default, skip_serializing_if = "crate::audit::AuditLog::is_empty")]
    pub(super) audit: crate::audit::AuditLog,
    /// Principal revocations, ordered by tenant and principal. Kept across a
    /// restore or migration, or a revoked token that has not expired would
    /// work again. Absent from older snapshots and left out while empty, as
    /// for `moves_paused`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) principal_revocations: Vec<crate::auth::revocation::PrincipalRevocation>,
    /// Upstream `jti` values accepted from single-use issuers, and the
    /// horizon behind which none is kept (level 58). In a Raft snapshot so a
    /// member that installs one refuses the same replays as the leader.
    /// Absent from older snapshots and left out while empty.
    #[serde(
        default,
        skip_serializing_if = "crate::auth::jti::UsedJtiState::is_empty"
    )]
    pub(super) used_jtis: crate::auth::jti::UsedJtiState,
    /// Each tenant's sealed encryption keys (level 65). Kept across a
    /// restore or migration, or every keyring wrapped to them would stop
    /// opening. Absent from older snapshots and left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) tenant_encryption_keys: Vec<(String, crate::model::TenantEncryptionKeys)>,
    /// Stream tombstones, ordered by name. Kept across a restore or
    /// migration, or a broker that missed a delete would keep the deleted
    /// stream's data. Absent from older snapshots and left out while empty,
    /// as for `moves_paused`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) stream_tombstones: Vec<crate::model::StreamTombstone>,
    /// Cache tombstones, ordered by name, kept for the same reason.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) cache_tombstones: Vec<crate::model::CacheTombstone>,
    /// Every stream name deleted, ordered, so one is not created again
    /// before `stream_incarnations` is finalized. Absent from older snapshots
    /// and left out while empty, as for `moves_paused`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) deleted_stream_names: Vec<crate::model::StreamKey>,
    /// As `deleted_stream_names`, for caches.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) deleted_cache_names: Vec<crate::model::CacheKey>,
    /// Stream deletes still waiting on their fence, ordered by name. Kept, or
    /// a name could be created again while the deleted groups still commit.
    /// Absent from older snapshots and left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) stream_fences: Vec<crate::model::StreamDeleteFence>,
    /// Every target stored per shard at its incarnation, which a delete's
    /// fence reads. Absent from older snapshots and left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) issued_targets: Vec<crate::model::IssuedTargets>,
    /// The group's identity, recorded once at formation. Absent from older
    /// snapshots and while none is recorded, as for `moves_paused`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) cluster_identity: Option<crate::store::identity::ClusterIdentity>,
    /// Every stream and cache an import restored, at its incarnation. Their
    /// shards never start a record of the brokers placed in the epoch: see
    /// [`Self::forget_placed`]. Absent from older snapshots and left out
    /// while empty, as for `moves_paused`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub(super) unplaced: std::collections::BTreeSet<crate::model::ShardOwner>,
    /// Each node's highest root sequence (`MetadataStore::root_sequence`).
    /// Absent from older snapshots and left out while empty, as for
    /// `moves_paused`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) root_sequences: Vec<(String, crate::model::RootSequence)>,
    /// `MetadataStore::placement_incarnation`. Absent from older
    /// snapshots and left out while 0, so a group that never restored
    /// exports what it did before.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(crate) placement_incarnation: u64,
    /// Each node's placement acknowledgement
    /// (`MetadataStore::placement_acks`). Left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) placement_acks: Vec<(String, crate::model::PlacementAck)>,
    /// The tenant key counter (level 67), 0 until it starts. Left out while
    /// 0.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(super) tenant_keys_seq: u64,
    /// The lowest `keys_seq` a census may carry: the counter's value at the
    /// last import (level 67). Left out while 0.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(super) tenant_keys_floor: u64,
    /// Each node's last accepted tenant key census, by node id (level 67).
    /// Left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) tenant_key_censuses: Vec<(String, crate::model::TenantKeyCensus)>,
    /// Key ids of tenants deleted at metadata level 70 or above, sorted by
    /// tenant id and key id (#3956). Left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) deleted_tenant_encryption_keys: Vec<(String, Vec<String>)>,
    /// Cluster-wide default storage limit in bytes (level 74). Left out while unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) default_storage_limit: Option<u64>,
    /// Per-tenant storage limit overrides, sorted by tenant id (level 74).
    /// Left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) tenant_storage_limits: Vec<(String, crate::model::TenantStorageLimit)>,
    /// Per-namespace storage limits, sorted by (tenant_id, namespace) (level 74).
    /// Left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) namespace_storage_limits: Vec<(NamespaceKey, u64)>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

impl ExportedState {
    /// Drops every shard's record of brokers placed in its epoch
    /// ([`ShardAssignment::placed`]), in the assignments and in the change
    /// log, and with `mark` marks every stream and cache restored so none of
    /// its shards starts one. An export is older than the epoch it is restored into: a
    /// broker placed and moved away since is missing from it, including on
    /// a shard the export has unassigned. A re-form trusting such a record
    /// would skip that disk; without one it blocks the group instead.
    pub(crate) fn forget_placed(&mut self, mark: bool) {
        for (_, assignment) in &mut self.shards {
            assignment.placed = None;
        }
        for change in &mut self.shard_changes.items {
            if let Some(assignment) = &mut change.assignment {
                assignment.placed = None;
            }
        }
        if !mark {
            return;
        }
        let streams = self.streams.iter().map(|(key, stream)| {
            ShardKey {
                tenant_id: key.tenant_id.clone(),
                namespace: key.namespace.clone(),
                stream: key.stream.clone(),
                shard: 0,
                kind: crate::model::ShardKind::Stream,
            }
            .owner(stream.incarnation)
        });
        let caches = self.caches.iter().map(|(key, cache)| {
            ShardKey {
                tenant_id: key.tenant_id.clone(),
                namespace: key.namespace.clone(),
                stream: key.cache.clone(),
                shard: 0,
                kind: crate::model::ShardKind::Cache,
            }
            .owner(cache.incarnation)
        });
        let owners: Vec<_> = streams.chain(caches).collect();
        self.unplaced.extend(owners);
    }

    /// Marks every shard's list of ordered Raft targets lost, in the
    /// assignments and in the change log. A restored list has the epoch it
    /// had at the backup, so targets ordered since are missing from it and a
    /// re-form must not count it as every voter set of the epoch.
    pub(crate) fn lose_ordered(&mut self) {
        for (_, assignment) in &mut self.shards {
            assignment.lose_raft_ordered();
        }
        for change in &mut self.shard_changes.items {
            if let Some(assignment) = &mut change.assignment {
                assignment.lose_raft_ordered();
            }
        }
    }

    /// Fence a restore for tenant key retirement, given the store it lands
    /// in: keep every node record and dead declaration the store holds that
    /// the backup lacks, clear every census, and set the key counter above
    /// both the store's and the backup's, refusing any census taken against
    /// keys from before. A node registered after the backup was taken would
    /// otherwise drop out of the retire check with its disk still around,
    /// and a declared-dead disk could register again.
    pub(crate) fn fence_tenant_keys(
        &mut self,
        store_nodes: Vec<(String, Node)>,
        store_dead: Vec<crate::model::DeclaredDead>,
        store_seq: u64,
    ) {
        for (node_id, node) in store_nodes {
            if !self.nodes.iter().any(|(held, _)| *held == node_id) {
                self.nodes.push((node_id, node));
            }
        }
        self.nodes.sort_by(|a, b| a.0.cmp(&b.0));
        let dead: std::collections::BTreeSet<_> =
            self.declared_dead.drain(..).chain(store_dead).collect();
        self.declared_dead = dead.into_iter().collect();
        self.tenant_key_censuses.clear();
        let seq = store_seq.max(self.tenant_keys_seq) + 1;
        self.tenant_keys_seq = seq;
        self.tenant_keys_floor = seq;
    }

    /// Add `census` as `node_id`'s, as a backup could carry one.
    #[cfg(test)]
    pub(crate) fn carry_census(&mut self, node_id: &str, census: crate::model::TenantKeyCensus) {
        self.tenant_key_censuses.push((node_id.to_string(), census));
    }

    /// What the operator is about to move, for the tool's own output —
    /// the cheap sanity check before and after a cutover.
    pub fn summary(&self) -> String {
        format!(
            "{} tenants, {} namespaces, {} streams, {} caches, {} nodes, {} shard assignments",
            self.tenants.len(),
            self.namespaces.len(),
            self.streams.len(),
            self.caches.len(),
            self.nodes.len(),
            self.shards.len(),
        )
    }
}

/// One change stream, exported: position and retained window, but not
/// capacity — that is configuration, and every instance applies its own.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ExportedLog<T> {
    pub(super) next_seq: u64,
    pub(super) items: Vec<T>,
}

/// Export any store through the traits it already
/// implements, into the Raft state machine's snapshot format.
///
/// It deliberately reuses the snapshot endpoints (`*_snapshot()` returns records **and** the feed
/// position as one value) so the exported change feeds carry the source's
/// sequence high-water marks with **empty retained windows**. A broker whose
/// checkpoint equals the head continues without noticing; one behind the
/// head gets the ordinary "your checkpoint predates the window, resnapshot"
/// signal — the at-most-one-resnapshot cost an import accepts instead
/// of carrying the change rows along.
///
/// Consistency is the caller's job: run this only against a store whose
/// writes are frozen, because the reads span many calls.
pub async fn export_state_from(store: &MetadataStore) -> StoreResult<ExportedState> {
    let tenant_snapshot = store.tenant_snapshot().await?;
    let namespace_snapshot = store.namespace_snapshot().await?;
    let stream_snapshot = store.stream_snapshot().await?;
    let cache_snapshot = store.cache_snapshot().await?;
    let node_snapshot = store.node_snapshot().await?;
    let shard_snapshot = store.shard_assignment_snapshot().await?;

    let mut tenants: Vec<(String, Tenant)> = tenant_snapshot
        .items
        .into_iter()
        .map(|tenant| (tenant.tenant_id.clone(), tenant))
        .collect();
    tenants.sort_by(|a, b| a.0.cmp(&b.0));

    let mut idp_issuers = Vec::new();
    let mut tenant_signing_keys = Vec::new();
    let mut tenant_encryption_keys = Vec::new();
    let mut rbac_policies = Vec::new();
    let mut rbac_groupings = Vec::new();
    let mut auth_bootstrapped = Vec::new();
    for (tenant_id, _) in &tenants {
        let issuers = store.list_idp_issuers(tenant_id).await?;
        if !issuers.is_empty() {
            idp_issuers.push((tenant_id.clone(), issuers));
        }
        match store.get_tenant_signing_keys(tenant_id).await {
            Ok(keys) => tenant_signing_keys.push((tenant_id.clone(), keys)),
            Err(StoreError::NotFound(_)) => {}
            Err(err) => return Err(err),
        }
        match store.get_tenant_encryption_keys(tenant_id).await {
            Ok(keys) => tenant_encryption_keys.push((tenant_id.clone(), keys)),
            Err(StoreError::NotFound(_)) => {}
            Err(err) => return Err(err),
        }
        let policies = store.list_rbac_policies(tenant_id).await?;
        if !policies.is_empty() {
            rbac_policies.push((tenant_id.clone(), policies));
        }
        let groupings = store.list_rbac_groupings(tenant_id).await?;
        if !groupings.is_empty() {
            rbac_groupings.push((tenant_id.clone(), groupings));
        }
        if store.tenant_auth_is_bootstrapped(tenant_id).await? {
            auth_bootstrapped.push((tenant_id.clone(), true));
        }
    }

    let mut namespaces: Vec<(NamespaceKey, Namespace)> = namespace_snapshot
        .items
        .into_iter()
        .map(|namespace| {
            (
                NamespaceKey {
                    tenant_id: namespace.tenant_id.clone(),
                    namespace: namespace.namespace.clone(),
                },
                namespace,
            )
        })
        .collect();
    namespaces
        .sort_by(|a, b| (&a.0.tenant_id, &a.0.namespace).cmp(&(&b.0.tenant_id, &b.0.namespace)));

    let mut streams: Vec<(StreamKey, Stream)> = stream_snapshot
        .items
        .into_iter()
        .map(|stream| {
            (
                StreamKey {
                    tenant_id: stream.tenant_id.clone(),
                    namespace: stream.namespace.clone(),
                    stream: stream.stream.clone(),
                },
                stream,
            )
        })
        .collect();
    streams.sort_by(|a, b| {
        (&a.0.tenant_id, &a.0.namespace, &a.0.stream).cmp(&(
            &b.0.tenant_id,
            &b.0.namespace,
            &b.0.stream,
        ))
    });

    let mut caches: Vec<(CacheKey, Cache)> = cache_snapshot
        .items
        .into_iter()
        .map(|cache| {
            (
                CacheKey {
                    tenant_id: cache.tenant_id.clone(),
                    namespace: cache.namespace.clone(),
                    cache: cache.cache.clone(),
                },
                cache,
            )
        })
        .collect();
    caches.sort_by(|a, b| {
        (&a.0.tenant_id, &a.0.namespace, &a.0.cache).cmp(&(
            &b.0.tenant_id,
            &b.0.namespace,
            &b.0.cache,
        ))
    });

    let mut nodes: Vec<(String, Node)> = node_snapshot
        .items
        .into_iter()
        .map(|node| (node.node_id.clone(), node))
        .collect();
    nodes.sort_by(|a, b| a.0.cmp(&b.0));

    let mut shards: Vec<(ShardKey, ShardAssignment)> = shard_snapshot
        .items
        .into_iter()
        .map(|assignment| (assignment.key.clone(), assignment))
        .collect();
    shards.sort_by(|a, b| {
        (
            &a.0.tenant_id,
            &a.0.namespace,
            a.0.kind,
            &a.0.stream,
            a.0.shard,
        )
            .cmp(&(
                &b.0.tenant_id,
                &b.0.namespace,
                b.0.kind,
                &b.0.stream,
                b.0.shard,
            ))
    });

    fn empty_log_at<T>(next_seq: u64) -> ExportedLog<T> {
        ExportedLog {
            next_seq,
            items: Vec::new(),
        }
    }

    let limits = store.storage_limits().await?;
    let tenant_storage_limits: Vec<(String, crate::model::TenantStorageLimit)> =
        limits.tenants.into_iter().collect();
    let namespace_storage_limits: Vec<(NamespaceKey, u64)> = limits
        .namespaces
        .into_iter()
        .map(|((tenant_id, namespace), bytes)| {
            (
                NamespaceKey {
                    tenant_id,
                    namespace,
                },
                bytes,
            )
        })
        .collect();

    Ok(ExportedState {
        v: EXPORTED_STATE_VERSION,
        tenants,
        namespaces,
        streams,
        caches,
        nodes,
        node_changes: empty_log_at(node_snapshot.next_seq),
        shards,
        shard_changes: empty_log_at(shard_snapshot.next_seq),
        tenant_changes: empty_log_at(tenant_snapshot.next_seq),
        namespace_changes: empty_log_at(namespace_snapshot.next_seq),
        stream_changes: empty_log_at(stream_snapshot.next_seq),
        cache_changes: empty_log_at(cache_snapshot.next_seq),
        idp_issuers,
        tenant_signing_keys,
        rbac_policies,
        rbac_groupings,
        auth_bootstrapped,
        moves_paused: store.moves_paused().await?,
        // Not the holder: whoever runs placement against the new store takes
        // the lease there, and advancing past this token fences every write
        // planned against the old one.
        placement_token: store.placement_token().await?,
        placement_holder: None,
        // The store traits cannot list them. Holders re-exchange after a
        // migration, as they would after any lost refresh chain.
        refresh_tokens: Vec::new(),
        fleet_enabled: store.enabled_fleet_features().await?,
        declared_dead: store.declared_dead().await?,
        audit: crate::audit::AuditLog::default(),
        principal_revocations: all_principal_revocations(store).await?,
        // Dropping them would let a token used against the source store
        // exchange again within its lifetime.
        used_jtis: store.used_jtis().await?,
        tenant_encryption_keys,
        stream_tombstones: store.stream_tombstones().await?,
        cache_tombstones: store.cache_tombstones().await?,
        deleted_stream_names: store.deleted_stream_names().await?,
        deleted_cache_names: store.deleted_cache_names().await?,
        stream_fences: store.stream_delete_fences().await?,
        // A migration keeps no history; the live targets are in `shards`.
        issued_targets: Vec::new(),
        cluster_identity: match store.group_identity().await? {
            crate::store::identity::GroupIdentity::Recorded(identity) => Some(identity),
            _ => None,
        },
        // An import marks every stream and cache it restores anyway.
        unplaced: Default::default(),
        root_sequences: store.root_sequences().await?,
        placement_incarnation: store.placement_incarnation().await?,
        placement_acks: store.placement_acks().await?,
        tenant_keys_seq: store.tenant_keys_seq().await?,
        // An import sets its own floor and clears every census.
        tenant_keys_floor: 0,
        tenant_key_censuses: Vec::new(),
        deleted_tenant_encryption_keys: store.deleted_tenant_encryption_keys().await?,
        default_storage_limit: limits.default_bytes,
        tenant_storage_limits,
        namespace_storage_limits,
    })
}

/// Every revocation, paged through the feed and ordered as the in-memory
/// store exports them.
async fn all_principal_revocations(
    store: &MetadataStore,
) -> StoreResult<Vec<crate::auth::revocation::PrincipalRevocation>> {
    let mut rows = Vec::new();
    let mut since = 0;
    loop {
        let page = store.principal_revocations(since).await?;
        if page.items.is_empty() {
            break;
        }
        since = page.next_seq;
        rows.extend(page.items);
    }
    rows.sort_by(|a, b| (&a.tenant_id, &a.principal_id).cmp(&(&b.tenant_id, &b.principal_id)));
    Ok(rows)
}
