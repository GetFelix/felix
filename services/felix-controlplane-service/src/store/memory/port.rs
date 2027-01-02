//! The standalone adapter for the write seam: a store with no group applies
//! each command in place, as the newest build, and is its own leader.
use async_trait::async_trait;

use super::{InMemoryStore, shards};
use crate::model::Node;
use crate::store::apply::{Standalone, apply};
use crate::store::export::ExportedState;
use crate::store::identity::GroupIdentity;
use crate::store::propose::Propose;
use crate::store::raft::command::{
    MetaCommand, MetaResponse, decode_command_with_level, decode_result, encode_command,
    settle_for_level,
};
use crate::store::raft::soft_state::LeaderRequest;
use crate::store::{ImportOutcome, StoreError, StoreResult};

/// The level a store with no group writes at: the newest, since no member
/// can lag it.
const NEWEST_METADATA: u16 = u16::MAX;

#[async_trait]
impl Propose for InMemoryStore {
    async fn group_level(&self) -> StoreResult<u16> {
        Ok(NEWEST_METADATA)
    }

    async fn propose(&self, command: MetaCommand) -> StoreResult<MetaResponse> {
        self.propose_at(NEWEST_METADATA, command).await
    }

    async fn propose_at(&self, _level: u16, command: MetaCommand) -> StoreResult<MetaResponse> {
        #[cfg(test)]
        self.faults.refuse_creates(&command)?;
        // Settled as a leader settles an entry as it appends, so the flags
        // that depend on the level are what a group at this level sends.
        let settled = match settle_for_level(&encode_command(&command), NEWEST_METADATA) {
            Ok(Some(bytes)) => decode_command_with_level(&bytes)
                .map(|(command, _)| command)
                .map_err(StoreError::from)?,
            Ok(None) => command,
            Err(refused) => {
                return decode_result(&refused)
                    .map_err(StoreError::from)?
                    .map_err(StoreError::from);
            }
        };
        apply(self, &Standalone, settled)
            .await
            .map_err(StoreError::from)
    }

    async fn needs_identity(&self, _level: u16) -> StoreResult<bool> {
        Ok(false)
    }

    fn in_group(&self) -> bool {
        false
    }

    async fn cluster_version(&self) -> u16 {
        NEWEST_METADATA
    }

    async fn cluster_version_if_known(&self) -> Option<u16> {
        Some(NEWEST_METADATA)
    }

    async fn joint_fence(&self) -> StoreResult<bool> {
        Ok(self
            .enabled_fleet_features()
            .await?
            .contains(felix_common::fleet::JOINT_FENCE.name()))
    }

    async fn ask_leader(&self, request: LeaderRequest) -> StoreResult<Option<MetaResponse>> {
        Ok(match request {
            LeaderRequest::DeleteFences => Some(MetaResponse::DeleteFences {
                fences: self.stream_delete_fences().await?,
            }),
            LeaderRequest::ShardAssignmentHead => Some(MetaResponse::AssignmentHead {
                next_seq: self
                    .confirmed_shard_assignment_head()
                    .await?
                    .unwrap_or_default(),
            }),
            LeaderRequest::AcquirePlacementLease { holder, ttl_millis } => Some(
                match shards::acquire_placement_lease(
                    self,
                    &holder,
                    ttl_millis,
                    crate::clock::now_millis(),
                )
                .await
                {
                    Some(lease) => MetaResponse::PlacementLease {
                        token: lease.token,
                        taken: lease.taken,
                    },
                    None => MetaResponse::NoPlacementLease,
                },
            ),
            LeaderRequest::ReleasePlacementLease { holder } => {
                shards::release_placement_lease(self, &holder, crate::clock::now_millis()).await;
                Some(MetaResponse::Unit)
            }
            LeaderRequest::Reform { request } => Some(MetaResponse::Reform {
                reply: crate::store::reform::answer(&self.reform_plans, self, self, request)
                    .await?,
            }),
            LeaderRequest::StorageUsageReport { node_id, request } => {
                let node = self.get_node(&node_id).await?;
                let catalog = self.storage_catalog_view().await;
                let response = self
                    .storage_usage
                    .lock()
                    .expect("storage usage lock")
                    .apply_report(&node_id, &node, &catalog, &request)?;
                Some(MetaResponse::StorageUsageReport { response })
            }
            LeaderRequest::TenantStorageUsage { tenant_id } => {
                if !self.tenant_exists(&tenant_id).await? {
                    return Err(StoreError::NotFound("tenant".into()));
                }
                let catalog = self.storage_catalog_view().await;
                let usage = self
                    .storage_usage
                    .lock()
                    .expect("storage usage lock")
                    .tenant_usage(&tenant_id, &catalog);
                Some(MetaResponse::TenantStorageUsage { usage })
            }
            LeaderRequest::CheckpointStorageUsageNow => {
                let batches = self
                    .storage_usage
                    .lock()
                    .expect("storage usage lock")
                    .collect_checkpoint_batches(std::time::Instant::now(), true);
                let count = batches.len() as u64;
                {
                    let mut table = self.storage_usage.lock().expect("storage usage lock");
                    for batch in &batches {
                        table.mark_checkpointed(batch);
                    }
                }
                Some(MetaResponse::Count { count })
            }
            LeaderRequest::CheckStorageQuotaForCreate {
                tenant_id,
                namespace,
                added_min_bytes,
            } => {
                let catalog = self.storage_catalog_view().await;
                self.storage_usage
                    .lock()
                    .expect("storage usage lock")
                    .check_create_quota(&tenant_id, &namespace, added_min_bytes, &catalog)?;
                Some(MetaResponse::Unit)
            }
            // Nothing a leader knows that this copy does not.
            LeaderRequest::Heartbeat { .. }
            | LeaderRequest::ExpireStaleNodes { .. }
            | LeaderRequest::RevocationCutoffs { .. }
            | LeaderRequest::PeekRefreshToken { .. }
            | LeaderRequest::ProposalLevel => None,
        })
    }

    fn overlay(&self, node: Node) -> Node {
        node
    }

    async fn health(&self) -> StoreResult<()> {
        #[cfg(test)]
        self.faults.refuse_health()?;
        Ok(())
    }

    fn is_durable(&self) -> bool {
        false
    }

    fn backend_name(&self) -> &'static str {
        "memory"
    }

    async fn group_identity(&self) -> StoreResult<GroupIdentity> {
        Ok(GroupIdentity::NoGroup {
            shard_engine: self.shard_engine.clone(),
        })
    }

    async fn import_state(
        &self,
        state: ExportedState,
        overwrite: bool,
    ) -> StoreResult<ImportOutcome> {
        if !overwrite && !self.is_unused().await {
            return Err(StoreError::Conflict(
                "store already holds state; import requires overwrite".to_string(),
            ));
        }
        // An operator's import replaces the store, never its record of who
        // did what (the Raft apply keeps the group's the same way).
        let mut state = state;
        state.audit = self.audit_log().await;
        // Above both the store's and the backup's, as the Raft import raises
        // it: brokers may hold placements this backup does not name, and a
        // restored store must not read as a new cluster (#1774).
        state.placement_incarnation = felix_storage::raft_copy::restored_placement_incarnation(
            self.placement_incarnation().await?,
            state.placement_incarnation,
        )
        .ok_or_else(|| {
            StoreError::Conflict(
                "the placement incarnation is at its limit; this backup cannot be restored"
                    .to_string(),
            )
        })?;
        // Keeps what a tenant key retire relies on, as the Raft import does.
        let (nodes, dead, seq) = self.tenant_key_fence().await;
        state.fence_tenant_keys(nodes, dead, seq);
        InMemoryStore::import_state(self, state).await?;
        Ok(ImportOutcome::Imported)
    }

    async fn waive_lost(
        &self,
        _members: std::collections::BTreeSet<u64>,
        _reason: String,
    ) -> StoreResult<()> {
        Err(StoreError::Conflict(
            "this store has no raft floor to waive".to_string(),
        ))
    }

    fn jti_floor(&self) -> i64 {
        self.started_at
    }
}
