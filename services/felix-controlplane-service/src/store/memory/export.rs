//! Exporting and importing the whole store, for Raft snapshots and `migrate`.
use felix_common::random::HashMap;
use std::sync::Arc;

use super::{InMemoryStore, NodeState, PlacementState, ShardState};
use crate::model::{
    Cache, CacheKey, Namespace, NamespaceKey, ShardAssignment, ShardKey, Stream, StreamKey,
};
use crate::store::export::{EXPORTED_STATE_VERSION, ExportedLog, ExportedState};
use crate::store::{StoreError, StoreResult};

impl InMemoryStore {
    /// Serialize the entire store, deterministically.
    pub async fn export_state(&self) -> ExportedState {
        let mut namespaces: Vec<(NamespaceKey, Namespace)> = self
            .namespaces
            .read()
            .await
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        namespaces.sort_by(|a, b| {
            (&a.0.tenant_id, &a.0.namespace).cmp(&(&b.0.tenant_id, &b.0.namespace))
        });

        let mut streams: Vec<(StreamKey, Stream)> = self
            .streams
            .read()
            .await
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        streams.sort_by(|a, b| {
            (&a.0.tenant_id, &a.0.namespace, &a.0.stream).cmp(&(
                &b.0.tenant_id,
                &b.0.namespace,
                &b.0.stream,
            ))
        });

        let mut caches: Vec<(CacheKey, Cache)> = self
            .caches
            .read()
            .await
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        caches.sort_by(|a, b| {
            (&a.0.tenant_id, &a.0.namespace, &a.0.cache).cmp(&(
                &b.0.tenant_id,
                &b.0.namespace,
                &b.0.cache,
            ))
        });

        let (nodes, node_changes, fleet_enabled, declared_dead, tenant_key_censuses) = {
            let state = self.nodes.read().await;
            (
                sorted_by_string_key(&state.records),
                ExportedLog::from_log(&state.changes),
                state.fleet_enabled.clone(),
                state.dead.iter().cloned().collect(),
                state
                    .censuses
                    .iter()
                    .map(|(node, census)| (node.clone(), census.clone()))
                    .collect(),
            )
        };
        let counter = *self.tenant_key_counter.read().await;

        let (shards, shard_changes, placement_token, placement_holder, unplaced) = {
            let state = self.shards.read().await;
            let mut records: Vec<(ShardKey, ShardAssignment)> = state
                .records
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            records.sort_by(|a, b| {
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
            (
                records,
                ExportedLog::from_log(&state.changes),
                state.placement.token,
                state.placement.holder.clone(),
                state.unplaced.clone(),
            )
        };

        let mut refresh_tokens: Vec<_> =
            self.refresh_tokens.read().await.values().cloned().collect();
        refresh_tokens
            .sort_by(|a, b| (&a.tenant_id, &a.token_id).cmp(&(&b.tenant_id, &b.token_id)));

        ExportedState {
            v: EXPORTED_STATE_VERSION,
            tenants: sorted_by_string_key(&*self.tenants.read().await),
            namespaces,
            streams,
            caches,
            nodes,
            node_changes,
            shards,
            shard_changes,
            tenant_changes: ExportedLog::from_log(&*self.tenant_changes.read().await),
            namespace_changes: ExportedLog::from_log(&*self.namespace_changes.read().await),
            stream_changes: ExportedLog::from_log(&*self.stream_changes.read().await),
            cache_changes: ExportedLog::from_log(&*self.cache_changes.read().await),
            idp_issuers: sorted_by_string_key(&*self.idp_issuers.read().await),
            tenant_signing_keys: sorted_by_string_key(&*self.tenant_signing_keys.read().await),
            rbac_policies: sorted_by_string_key(&*self.rbac_policies.read().await),
            rbac_groupings: sorted_by_string_key(&*self.rbac_groupings.read().await),
            auth_bootstrapped: sorted_by_string_key(&*self.auth_bootstrapped.read().await),
            moves_paused: *self.moves_paused.read().await,
            fleet_enabled,
            declared_dead,
            audit: self.audit.read().await.clone(),
            placement_token,
            placement_holder,
            refresh_tokens,
            principal_revocations: self.revocations.read().await.sorted_rows(),
            used_jtis: self.used_jtis.read().await.export(),
            tenant_encryption_keys: sorted_by_string_key(
                &*self.tenant_encryption_keys.read().await,
            ),
            stream_tombstones: super::streams::stream_tombstones(self).await,
            cache_tombstones: super::caches::cache_tombstones(self).await,
            deleted_stream_names: super::streams::deleted_stream_names(self).await,
            deleted_cache_names: super::caches::deleted_cache_names(self).await,
            stream_fences: super::delete_fences::all(self).await,
            issued_targets: {
                let mut issued: Vec<_> =
                    self.shards.read().await.issued.values().cloned().collect();
                issued.sort_by(|a, b| {
                    (
                        a.key.kind == crate::model::ShardKind::Cache,
                        &a.key.tenant_id,
                        &a.key.namespace,
                        &a.key.stream,
                        a.key.shard,
                    )
                        .cmp(&(
                            b.key.kind == crate::model::ShardKind::Cache,
                            &b.key.tenant_id,
                            &b.key.namespace,
                            &b.key.stream,
                            b.key.shard,
                        ))
                });
                issued
            },
            cluster_identity: self.identity.read().await.clone(),
            unplaced,
            root_sequences: self
                .root_sequences
                .read()
                .await
                .iter()
                .map(|(node, held)| (node.clone(), held.clone()))
                .collect(),
            placement_incarnation: self.placement.read().await.current,
            placement_acks: self
                .placement
                .read()
                .await
                .acks
                .iter()
                .map(|(node, ack)| (node.clone(), *ack))
                .collect(),
            tenant_keys_seq: counter.seq,
            tenant_keys_floor: counter.floor,
            tenant_key_censuses,
            deleted_tenant_encryption_keys: self
                .deleted_tenant_encryption_keys
                .read()
                .await
                .iter()
                .filter(|(_, kids)| !kids.is_empty())
                .map(|(tenant, kids)| (tenant.clone(), kids.iter().cloned().collect()))
                .collect(),
            default_storage_limit: self.storage_limits.read().await.default_bytes,
            tenant_storage_limits: self
                .storage_limits
                .read()
                .await
                .tenants
                .iter()
                .map(|(tenant, limit)| (tenant.clone(), *limit))
                .collect(),
            namespace_storage_limits: self
                .storage_limits
                .read()
                .await
                .namespaces
                .iter()
                .map(|((tenant_id, namespace), bytes)| {
                    (
                        NamespaceKey {
                            tenant_id: tenant_id.clone(),
                            namespace: namespace.clone(),
                        },
                        *bytes,
                    )
                })
                .collect(),
        }
    }

    /// Replace the entire store with a previously exported state.
    ///
    /// Sequence numbers and retained change windows come back exactly, so a
    /// consumer polling `changes(since)` across a restore sees the same
    /// answers — including the same "your checkpoint is too old, resnapshot"
    /// signals — as it would have from the original.
    pub async fn import_state(&self, state: ExportedState) -> StoreResult<()> {
        if state.v > EXPORTED_STATE_VERSION {
            return Err(StoreError::Unexpected(anyhow::anyhow!(
                "exported state version {} is newer than this build's {}",
                state.v,
                EXPORTED_STATE_VERSION
            )));
        }
        let capacity = self.config.change_window();

        // Before the streams, caches and shards: a feed that lists one names
        // its tenant as encrypting from the keys it reads next
        // (`encrypting_tenants`).
        // Keys, then the counter, under the keys' lock: a key answer reads
        // the counter first, so the keys it reads are at least that new.
        let mut keys = self.tenant_encryption_keys.write().await;
        *keys = state.tenant_encryption_keys.into_iter().collect();
        *self.deleted_tenant_encryption_keys.write().await = state
            .deleted_tenant_encryption_keys
            .into_iter()
            .map(|(tenant, kids)| (tenant, kids.into_iter().collect()))
            .collect();
        *self.tenant_key_counter.write().await = super::KeyCounter {
            seq: state.tenant_keys_seq,
            floor: state.tenant_keys_floor,
        };
        drop(keys);
        *self.audit.write().await = state.audit;
        *self.tenants.write().await = state.tenants.into_iter().collect();
        *self.namespaces.write().await = state.namespaces.into_iter().collect();
        *self.streams.write().await = state.streams.into_iter().collect();
        *self.stream_tombstones.write().await = state
            .stream_tombstones
            .into_iter()
            .map(|tombstone| {
                (
                    StreamKey {
                        tenant_id: tombstone.tenant_id,
                        namespace: tombstone.namespace,
                        stream: tombstone.stream,
                    },
                    tombstone.incarnation,
                )
            })
            .collect();
        *self.caches.write().await = state.caches.into_iter().collect();
        *self.deleted_stream_names.write().await = state.deleted_stream_names.into_iter().collect();
        *self.deleted_cache_names.write().await = state.deleted_cache_names.into_iter().collect();
        *self.stream_fences.write().await = state
            .stream_fences
            .into_iter()
            .map(|fence| ((fence.kind, fence.key()), fence))
            .collect();
        *self.cache_tombstones.write().await = state
            .cache_tombstones
            .into_iter()
            .map(|tombstone| {
                (
                    CacheKey {
                        tenant_id: tombstone.tenant_id,
                        namespace: tombstone.namespace,
                        cache: tombstone.cache,
                    },
                    tombstone.incarnation,
                )
            })
            .collect();
        *self.nodes.write().await = NodeState {
            records: state.nodes.into_iter().collect(),
            changes: state.node_changes.into_log(capacity),
            fleet_enabled: state.fleet_enabled,
            dead: state.declared_dead.into_iter().collect(),
            censuses: state.tenant_key_censuses.into_iter().collect(),
        };
        let mut shards = self.shards.write().await;
        *shards = ShardState {
            records: state.shards.into_iter().collect(),
            changes: state.shard_changes.into_log(capacity),
            unplaced: state.unplaced,
            placement: PlacementState {
                token: state.placement_token,
                holder: state.placement_holder,
                expires_at_millis: 0,
            },
            written: Arc::clone(&shards.written),
            records_targets: shards.records_targets,
            issued: state
                .issued_targets
                .into_iter()
                .map(|issued| (issued.key.clone(), issued))
                .collect(),
        };
        shards.wake();
        // Under the shard lock, so a reader that sees the restored records
        // also sees the raised incarnation: the feed stamps a target with
        // the incarnation it reads around them.
        #[cfg(test)]
        self.faults.pause_import().await;
        *self.placement.write().await = super::PlacementIncarnation {
            current: state.placement_incarnation,
            acks: state.placement_acks.into_iter().collect(),
        };
        drop(shards);
        *self.tenant_changes.write().await = state.tenant_changes.into_log(capacity);
        *self.namespace_changes.write().await = state.namespace_changes.into_log(capacity);
        *self.stream_changes.write().await = state.stream_changes.into_log(capacity);
        *self.cache_changes.write().await = state.cache_changes.into_log(capacity);
        *self.idp_issuers.write().await = state.idp_issuers.into_iter().collect();
        *self.tenant_signing_keys.write().await = state.tenant_signing_keys.into_iter().collect();
        *self.rbac_policies.write().await = state.rbac_policies.into_iter().collect();
        *self.rbac_groupings.write().await = state.rbac_groupings.into_iter().collect();
        *self.auth_bootstrapped.write().await = state.auth_bootstrapped.into_iter().collect();
        *self.moves_paused.write().await = state.moves_paused;
        *self.identity.write().await = state.cluster_identity;
        *self.root_sequences.write().await = state.root_sequences.into_iter().collect();
        *self.refresh_tokens.write().await = state
            .refresh_tokens
            .into_iter()
            .map(|token| ((token.tenant_id.clone(), token.token_id.clone()), token))
            .collect();
        *self.revocations.write().await =
            super::revocations::Revocations::from_rows(state.principal_revocations);
        *self.used_jtis.write().await = crate::auth::jti::UsedJtis::import(state.used_jtis);
        *self.storage_limits.write().await = crate::model::StorageLimits {
            default_bytes: state.default_storage_limit,
            tenants: state.tenant_storage_limits.into_iter().collect(),
            namespaces: state
                .namespace_storage_limits
                .into_iter()
                .map(|(key, bytes)| ((key.tenant_id, key.namespace), bytes))
                .collect(),
        };
        // The derived-key cache may hold keys the imported state replaced —
        // an --overwrite restore in a live process would otherwise keep
        // verifying tokens against a world that no longer exists.
        for tenant_id in self.tenant_signing_keys.read().await.keys() {
            crate::auth::felix_token::invalidate_tenant_cache(tenant_id);
        }
        Ok(())
    }

    /// What an import fenced for tenant keys keeps of this store: its node
    /// records, its dead declarations and its key counter.
    pub(crate) async fn tenant_key_fence(
        &self,
    ) -> (
        Vec<(String, crate::model::Node)>,
        Vec<crate::model::DeclaredDead>,
        u64,
    ) {
        let state = self.nodes.read().await;
        let nodes = sorted_by_string_key(&state.records);
        let dead = state.dead.iter().cloned().collect();
        drop(state);
        (nodes, dead, self.tenant_key_counter.read().await.seq)
    }

    /// Whether this store has never held anything — no records and no
    /// change-feed history. The guard an import checks before replacing
    /// everything: a store with any past has consumers whose checkpoints an
    /// accidental import would silently invalidate.
    pub async fn is_unused(&self) -> bool {
        self.tenants.read().await.is_empty()
            && self.namespaces.read().await.is_empty()
            && self.streams.read().await.is_empty()
            && self.caches.read().await.is_empty()
            && self.nodes.read().await.records.is_empty()
            && self.shards.read().await.records.is_empty()
            && self.tenant_changes.read().await.next_seq == 0
            && self.namespace_changes.read().await.next_seq == 0
            && self.stream_changes.read().await.next_seq == 0
            && self.cache_changes.read().await.next_seq == 0
            && self.nodes.read().await.changes.next_seq == 0
            && self.shards.read().await.changes.next_seq == 0
    }
}

fn sorted_by_string_key<V: Clone>(map: &HashMap<String, V>) -> Vec<(String, V)> {
    let mut entries: Vec<(String, V)> = map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    entries
}
