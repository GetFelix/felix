//! The metadata state machine: the in-memory store, driven by commands.
//!
//! This is the application half of the Raft seam
//! ([`crate::raft::AppStateMachine`]), exactly as the design promised: no
//! new state container, just [`InMemoryStore`] — already implementing every
//! store trait, already contract-tested — fed committed
//! [`MetaCommand`]s in log order. Its snapshot is the store's deterministic
//! export, so two replicas that applied the same log serialize
//! byte-identical state; the harness in `state_machine/tests.rs` holds it
//! to that.
//!
//! Nothing here consults a clock or generates a value: heartbeat and expiry
//! commands carry their timestamps, bootstrap carries its candidate keys.
//! If a command cannot be decoded — a newer envelope version, an unknown
//! operation — the answer is a [`MetaError::Unsupported`](super::command::MetaError::Unsupported) *response*,
//! identical on every replica running this build. A newer leader that did
//! apply it has moved on without this member, which is why the upgrade order
//! in `docs/metadata-raft-design.md` matters and why the event is counted.
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::raft::AppStateMachine;
use crate::store::memory::{Decide, FleetRule, InMemoryStore, ShardCleanup};
use crate::store::raft::command::{
    MetaCommand, MetaError, MetaResponse, MetaResult, decode_command_with_level, encode_result,
};
use crate::store::{AssignmentWrite, AuthStore, ControlPlaneStore};

/// How many applied request ids to remember.
///
/// Bounds what a retry can be answered from. It only has to outlive one
/// write's budget -- `RaftStore::write` gives up after `write_timeout`, so an
/// id older than the commands applied since then can never be re-proposed by
/// anyone still waiting. A few thousand is far past that on any real load and
/// costs a few hundred kilobytes.
///
/// Evicted in apply order rather than by age: every replica applies the same
/// log in the same order, so the same ids are forgotten at the same point.
/// A clock-based bound would not be deterministic, and a state machine whose
/// replicas disagree is worse than one that forgets early.
const APPLIED_IDS_KEPT: usize = 4096;

/// Responses to the writes already applied, by request id.
///
/// A retry re-proposes a command that may have committed; this is what lets it
/// be answered with what that command actually returned rather than with the
/// conflict its effect now produces (#529).
#[derive(Default, Clone, Serialize, Deserialize)]
pub(super) struct AppliedIds {
    /// Apply order, for deterministic eviction.
    pub(super) order: VecDeque<String>,
    /// Ordered, because this is serialized into the snapshot and two replicas
    /// must produce byte-identical ones -- a `HashMap` here would serialize in
    /// arbitrary order and show up as replicas disagreeing. The determinism
    /// harness in this module's tests is what catches that.
    pub(super) responses: BTreeMap<String, Vec<u8>>,
}

impl AppliedIds {
    fn get(&self, rid: &str) -> Option<&Vec<u8>> {
        self.responses.get(rid)
    }

    fn insert(&mut self, rid: String, response: Vec<u8>) {
        if self.responses.insert(rid.clone(), response).is_none() {
            self.order.push_back(rid);
        }
        while self.order.len() > APPLIED_IDS_KEPT {
            if let Some(evicted) = self.order.pop_front() {
                self.responses.remove(&evicted);
            }
        }
    }
}

/// What a snapshot carries: the store's state, and the ids applied into it.
///
/// A wrapper rather than a field on the store's exported state, because
/// deduplicating Raft proposals is this layer's concern and not the metadata
/// store's.
#[derive(Serialize, Deserialize)]
pub(super) struct Snapshot {
    pub(super) state: crate::store::export::ExportedState,
    #[serde(default)]
    pub(super) applied: AppliedIds,
    /// [`MetadataStateMachine::levels_used`]. Left out at 0, which is all a
    /// v0.6.0-preview.7 member can restore: it refuses a snapshot carrying
    /// a non-empty field it does not know.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(super) levels_used: u16,
}

fn is_zero(level: &u16) -> bool {
    *level == 0
}

/// The last released level (v0.6.0-preview.7). Entries at or below it never
/// raise [`MetadataStateMachine::levels_used`], so the mark stays 0, and out
/// of the snapshot, for as long as such a member can still apply the log.
const RELEASED_LEVEL: u16 = 8;

pub struct MetadataStateMachine {
    store: Arc<InMemoryStore>,
    applied: tokio::sync::RwLock<AppliedIds>,
    /// The highest level any applied entry needed, counting only levels
    /// above [`RELEASED_LEVEL`]. Derived from the entries alone, so every
    /// replica holds the same mark, and carried in the snapshot.
    levels_used: std::sync::atomic::AtomicU16,
    /// [`AppStateMachine::join_floor`], kept current on apply and restore so
    /// the replication path reads it without touching the store.
    floor: std::sync::atomic::AtomicU16,
    node_reset: std::sync::OnceLock<NodeReset>,
}

/// Called with a node id when that node's record is replaced or removed, and
/// with `None` when the whole state is.
pub(crate) type NodeReset = Box<dyn Fn(Option<&str>) + Send + Sync>;

impl MetadataStateMachine {
    pub fn new(store: Arc<InMemoryStore>) -> Self {
        // History starts at the first applied level-57 entry, the same index
        // on every member.
        store.without_target_history();
        Self {
            store,
            applied: tokio::sync::RwLock::new(AppliedIds::default()),
            levels_used: std::sync::atomic::AtomicU16::new(0),
            floor: std::sync::atomic::AtomicU16::new(0),
            node_reset: std::sync::OnceLock::new(),
        }
    }

    /// Have `reset` told about node records being replaced, so state kept
    /// beside the log (the leader's heartbeat view) never outlives the
    /// record it describes. Not replicated state: nothing it does may feed
    /// back into apply.
    pub(crate) fn on_node_reset(&self, reset: NodeReset) {
        let _ = self.node_reset.set(reset);
    }

    fn node_reset(&self, node_id: Option<&str>) {
        if let Some(reset) = self.node_reset.get() {
            reset(node_id);
        }
    }

    /// The applied state, for serving reads. Reads need no consensus hop —
    /// the watch contract is pull-based and eventually consistent — which is
    /// the whole reason the state machine is the serving store itself.
    pub fn store(&self) -> &Arc<InMemoryStore> {
        &self.store
    }

    /// The highest level above the last released one that any applied entry
    /// needed, or 0. A member below it refuses something already in the log.
    pub(crate) fn levels_used(&self) -> u16 {
        self.levels_used.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Work the join floor out again from the whole state, after it was
    /// replaced.
    async fn recompute_floor(&self) {
        let floor = self
            .store
            .enabled_fleet_features()
            .await
            .unwrap_or_default()
            .into_iter()
            .map(finalized_level)
            .fold(self.levels_used(), u16::max);
        self.floor.store(floor, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether an entry holds an unformed set and marks a group formed
    /// (#2794): when it says so, or once the join floor is at the level
    /// that knows the hold. The floor only rises and is the same on every
    /// member at each entry, so a proposer that counted a down member low
    /// cannot lift a hold the group has already relied on.
    fn holds_unformed(&self, carried: bool) -> bool {
        use crate::raft::AppStateMachine;
        carried || self.join_floor() >= super::FIRST_FORM_LEVEL
    }

    /// Whether a floor entry takes voters only from a vouched reporter
    /// (#2909): carried by the entry, or the join floor is at the level
    /// that knows it, so every member decides the same.
    fn vouches_voters(&self, carried: bool) -> bool {
        use crate::raft::AppStateMachine;
        carried || self.join_floor() >= super::VOUCHED_VOTERS_LEVEL
    }

    /// Whether a floor entry records its reporter as the group's elected
    /// broker: carried by the entry, or the join floor is at the level
    /// that knows it.
    fn notes_leader(&self, carried: bool) -> bool {
        use crate::raft::AppStateMachine;
        carried || self.join_floor() >= super::RAFT_LEADER_LEVEL
    }

    /// The set holds an entry applies: the unformed hold as
    /// [`Self::holds_unformed`] decides, and the formed group's hold (#2905)
    /// once the join floor is at the level that knows it. The target counter
    /// is kept when the entry says so or the floor knows it. Every member
    /// reads the same floor at each entry, so all apply the same hold.
    fn set_hold(&self, carried: bool, keep_counter: bool) -> crate::store::memory::SetHold {
        use crate::raft::AppStateMachine;
        crate::store::memory::SetHold {
            unformed: self.holds_unformed(carried),
            formed: self.join_floor() >= super::FORMED_SET_LEVEL,
            counter: keep_counter || self.join_floor() >= super::TARGET_COUNTER_LEVEL,
        }
    }

    /// Whether a copy id entry keeps its epoch's seed and checks the
    /// reported epoch: when it says so, or once the join floor is at the
    /// level that knows both, like [`Self::holds_unformed`].
    fn keeps_epochs(&self, carried: bool) -> bool {
        use crate::raft::AppStateMachine;
        carried || self.join_floor() >= super::REFORM_RECORD_LEVEL
    }

    fn raise_floor(&self, level: u16) {
        self.floor
            .fetch_max(level, std::sync::atomic::Ordering::SeqCst);
    }

    /// A create proposed at level 32 is refused until the identity is
    /// recorded, so it cannot make the record adopt brokers' data. Only such
    /// an entry carries `needs`, so a member below 32 never sees one.
    async fn require_identity(&self, needs: bool) -> Result<(), MetaError> {
        if needs && self.store.recorded_identity().await.is_none() {
            return Err(MetaError::IdentityPending(
                crate::store::identity::IdentityPending.to_string(),
            ));
        }
        Ok(())
    }

    /// Apply one already-decoded command. Public for the determinism
    /// harness; the Raft path arrives through [`AppStateMachine::apply`].
    pub async fn dispatch(&self, command: MetaCommand) -> MetaResult {
        let store = self.store.as_ref();
        match command {
            MetaCommand::CreateTenant { tenant } => store
                .create_tenant(tenant)
                .await
                .map(|tenant| MetaResponse::Tenant { tenant })
                .map_err(Into::into),
            MetaCommand::DeleteTenant {
                tenant_id,
                take_shards,
                incarnations,
                unassign,
                names,
                fence,
            } => store
                .apply_delete_tenant(
                    &tenant_id,
                    cleanup(take_shards, unassign),
                    decide(incarnations, names),
                    fence,
                )
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::CreateNamespace { namespace } => store
                .create_namespace(namespace)
                .await
                .map(|namespace| MetaResponse::Namespace { namespace })
                .map_err(Into::into),
            MetaCommand::DeleteNamespace {
                key,
                take_shards,
                incarnations,
                unassign,
                names,
                fence,
            } => store
                .apply_delete_namespace(
                    &key,
                    cleanup(take_shards, unassign),
                    decide(incarnations, names),
                    fence,
                )
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::CreateStream {
                stream,
                incarnations,
                names,
                needs_identity,
            } => {
                self.require_identity(needs_identity).await?;
                store
                    .apply_create_stream(stream, decide(incarnations, names))
                    .await
                    .map(|stream| MetaResponse::Stream { stream })
                    .map_err(Into::into)
            }
            MetaCommand::PatchStream { key, patch, fence } => store
                .apply_patch_stream(&key, patch, fence)
                .await
                .map(|stream| MetaResponse::Stream { stream })
                .map_err(Into::into),
            MetaCommand::DeleteStream {
                key,
                take_reports,
                incarnations,
                unassign,
                names,
                fence,
            } => store
                .apply_delete_stream(
                    &key,
                    cleanup(take_reports, unassign),
                    decide(incarnations, names),
                    fence,
                )
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::CreateCache {
                cache,
                incarnations,
                names,
                needs_identity,
            } => {
                self.require_identity(needs_identity).await?;
                store
                    .apply_create_cache(cache, decide(incarnations, names))
                    .await
                    .map(|cache| MetaResponse::Cache { cache })
                    .map_err(Into::into)
            }
            MetaCommand::PatchCache { key, patch } => store
                .patch_cache(&key, patch)
                .await
                .map(|cache| MetaResponse::Cache { cache })
                .map_err(Into::into),
            MetaCommand::DeleteCache {
                key,
                take_reports,
                incarnations,
                unassign,
                names,
                fence,
            } => store
                .apply_delete_cache(
                    &key,
                    cleanup(take_reports, unassign),
                    decide(incarnations, names),
                    fence,
                )
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::RegisterNode { node } => {
                let registered = store.apply_register_node(node, FleetRule::Ignore).await?;
                self.node_reset(Some(&registered.node_id));
                Ok(MetaResponse::Node { node: registered })
            }
            MetaCommand::RegisterNodeInFleet { node } => {
                let registered = store.apply_register_node(node, FleetRule::Enforce).await?;
                self.node_reset(Some(&registered.node_id));
                let fleet = store.enabled_fleet_features().await?;
                Ok(MetaResponse::RegisteredNode {
                    node: registered,
                    fleet,
                })
            }
            // Each shape only once something in it has an incarnation, which
            // needs every member at the level that decodes it; `Unit` before.
            MetaCommand::CreateResources {
                streams,
                caches,
                incarnations,
                names,
                needs_identity,
            } => {
                self.require_identity(needs_identity).await?;
                store
                    .apply_create_resources(streams, caches, decide(incarnations, names))
                    .await
                    .map(|(streams, caches)| {
                        if caches.iter().any(|cache| cache.incarnation != 0) {
                            MetaResponse::Resources { streams, caches }
                        } else if streams.iter().any(|stream| stream.incarnation != 0) {
                            MetaResponse::Streams { streams }
                        } else {
                            MetaResponse::Unit
                        }
                    })
                    .map_err(Into::into)
            }
            MetaCommand::FinalizeFleetFeature { feature, .. } => {
                let level = finalized_level(feature.clone());
                let enabled = store.finalize_fleet_feature(&feature).await?;
                self.raise_floor(level);
                Ok(MetaResponse::FleetFeatures { enabled })
            }
            MetaCommand::PatchNode { node_id, patch } => store
                .patch_node(&node_id, patch)
                .await
                .map(|node| MetaResponse::Node { node })
                .map_err(Into::into),
            // `forget_reports` dropped stamps from the replica reports, which
            // went with the hybrid.
            MetaCommand::DeleteNode {
                node_id,
                forget_reports: _,
            } => {
                store.delete_node(&node_id).await?;
                self.node_reset(Some(&node_id));
                Ok(MetaResponse::Unit)
            }
            MetaCommand::RecordNodeHeartbeat {
                node_id,
                incarnation,
                at_millis,
            } => store
                .apply_node_heartbeat(&node_id, incarnation, at_millis)
                .await
                .map(|node| MetaResponse::Node { node })
                .map_err(Into::into),
            MetaCommand::ExpireStaleNodes {
                expiry_before_millis,
            } => store
                .expire_stale_nodes(expiry_before_millis)
                .await
                .map(|nodes| MetaResponse::Nodes { nodes })
                .map_err(Into::into),
            MetaCommand::SetNodeLifecycle { node_id, lifecycle } => store
                .set_node_lifecycle(&node_id, lifecycle)
                .await
                .map(|node| MetaResponse::MaybeNode { node })
                .map_err(Into::into),
            MetaCommand::PutShardAssignment {
                assignment,
                seq_generation,
                start_placed,
                hold_unformed,
                keep_counter,
            } => store
                .apply_put_shard_assignment(
                    assignment,
                    seq_generation,
                    start_placed,
                    self.set_hold(hold_unformed, keep_counter),
                )
                .await
                .map(|assignment| MetaResponse::Assignment { assignment })
                .map_err(Into::into),
            MetaCommand::PutShardAssignmentIf {
                assignment,
                expected_generation,
                seq_generation,
            } => store
                .put_shard_assignment_unfenced_if(
                    assignment,
                    expected_generation,
                    seq_generation,
                    self.set_hold(false, false),
                )
                .await
                .map(assignment_written)
                .map_err(Into::into),
            MetaCommand::PutShardAssignmentFenced {
                assignment,
                expected_generation,
                fence,
                seq_generation,
                at_least,
                record_previous,
                start_placed,
                hold_unformed,
                keep_counter,
            } => store
                .apply_put_shard_assignment_if(
                    assignment,
                    expected_generation,
                    fence,
                    seq_generation,
                    at_least,
                    record_previous,
                    start_placed,
                    self.set_hold(hold_unformed, keep_counter),
                )
                .await
                .map(assignment_written)
                .map_err(Into::into),
            MetaCommand::SealShard {
                key,
                expected_generation,
            } => store
                .apply_seal_shard(&key, expected_generation)
                .await
                .map(assignment_written)
                .map_err(Into::into),
            MetaCommand::AcceptSealReport {
                key,
                report,
                sealer,
                keep_ordered,
            } => store
                .apply_accept_seal_report(&key, report, &sealer, keep_ordered)
                .await
                .map(assignment_written)
                .map_err(Into::into),
            MetaCommand::GiveUpSeal {
                key,
                generation,
                sealer,
            } => store
                .apply_give_up_seal(&key, generation, &sealer)
                .await
                .map(assignment_written)
                .map_err(Into::into),
            MetaCommand::TakePlacementLease { holder } => {
                let lease = store.take_placement_lease(&holder).await;
                Ok(MetaResponse::PlacementLease {
                    token: lease.token,
                    taken: lease.taken,
                })
            }
            MetaCommand::RecordClusterIdentity {
                group_id,
                shard_engine,
            } => {
                let identity = store
                    .apply_record_identity(crate::store::identity::ClusterIdentity {
                        group_id,
                        shard_engine,
                        adopts_existing: store.held_data_catalog().await,
                    })
                    .await;
                Ok(MetaResponse::ClusterIdentity { identity })
            }
            MetaCommand::RecordRootSequence { node_id, heard } => store
                .record_root_sequence(&node_id, heard)
                .await
                .map(|_| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::RecordAudit { entries } => {
                store.apply_record_audit(entries).await;
                Ok(MetaResponse::Unit)
            }
            MetaCommand::StartReformedEpoch { key, start } => store
                .apply_start_reformed_epoch(&key, &start)
                .await
                .map(|assignment| MetaResponse::Assignment { assignment })
                .map_err(Into::into),
            MetaCommand::StartAloneEpoch {
                key,
                node_id,
                start,
            } => store
                .apply_start_alone_epoch(&key, &node_id, &start)
                .await
                .map(|assignment| MetaResponse::Assignment { assignment })
                .map_err(Into::into),
            MetaCommand::RecordStreamStopped {
                node_id,
                kind,
                key,
                incarnation,
            } => Ok(MetaResponse::StreamStopped {
                fenced: store
                    .apply_record_stream_stopped(&node_id, kind, &key, incarnation)
                    .await,
            }),
            MetaCommand::AbandonRaftEpoch { key, start } => store
                .apply_abandon_raft_epoch(&key, &start)
                .await
                .map(|assignment| MetaResponse::Assignment { assignment })
                .map_err(Into::into),
            MetaCommand::DeclareNodeDead { node_id } => store
                .apply_declare_node_dead(&node_id)
                .await
                .map(|declared| MetaResponse::DeclaredDead { declared })
                .map_err(Into::into),
            MetaCommand::RecordRaftFloors {
                node_id,
                floors,
                mark_formed,
                vouched_voters,
                note_leader,
            } => Ok(MetaResponse::Count {
                count: u64::from(
                    store
                        .apply_record_raft_floors(
                            &node_id,
                            &floors,
                            crate::store::memory::FloorRules {
                                mark_formed: self.holds_unformed(mark_formed),
                                vouched_voters: self.vouches_voters(vouched_voters),
                                note_leader: self.notes_leader(note_leader),
                            },
                        )
                        .await,
                ),
            }),
            MetaCommand::RecordRaftCopyId {
                key,
                node_id,
                node_registered_at_millis,
                node_incarnation,
                copy_id,
                keep_ordered,
                shard_incarnation,
                hold_target: _,
                group_epoch,
                keep_seed,
            } => store
                .apply_record_raft_copy_id(
                    &key,
                    &node_id,
                    node_registered_at_millis,
                    node_incarnation,
                    copy_id,
                    keep_ordered,
                    shard_incarnation,
                    true,
                    self.set_hold(false, false).formed,
                    group_epoch,
                    self.keeps_epochs(keep_seed),
                )
                .await
                .map(|changed| MetaResponse::Count {
                    count: u64::from(changed),
                })
                .map_err(Into::into),
            MetaCommand::RecordPlacementAck { node_id, heard } => store
                .record_placement_ack(&node_id, heard)
                .await
                .map(|_| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::SetMovesPaused { paused } => store
                .set_moves_paused(paused)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::DeleteShardAssignment { key } => store
                .delete_shard_assignment(&key)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::InsertRefreshToken { token } => store
                .insert_refresh_token(token)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::TakeRefreshToken {
                tenant_id,
                token_id,
                now_secs,
            } => store
                .take_refresh_token(&tenant_id, &token_id, now_secs)
                .await
                .map(|take| MetaResponse::RefreshTokenTake { take })
                .map_err(Into::into),
            MetaCommand::RevokeRefreshFamily {
                tenant_id,
                family_id,
            } => store
                .revoke_refresh_family(&tenant_id, &family_id)
                .await
                .map(|count| MetaResponse::Count { count })
                .map_err(Into::into),
            MetaCommand::RevokeRefreshTokensForPrincipal {
                tenant_id,
                principal_id,
            } => store
                .revoke_refresh_tokens_for_principal(&tenant_id, &principal_id)
                .await
                .map(|count| MetaResponse::Count { count })
                .map_err(Into::into),
            MetaCommand::ChangeAuthAndRevoke {
                tenant_id,
                change,
                revocation,
            } => store
                .change_auth(&tenant_id, change, Some(revocation))
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::RotateRefreshToken {
                tenant_id,
                token_id,
                now_secs,
                next,
            } => store
                .rotate_refresh_token(&tenant_id, &token_id, now_secs, next)
                .await
                .map(|take| MetaResponse::RefreshTokenTake { take })
                .map_err(Into::into),
            MetaCommand::RevokePrincipals {
                tenant_id,
                principal_ids,
                revoked_at,
                assertions,
            } => if assertions {
                store
                    .revoke_principals_explicitly(&tenant_id, principal_ids, revoked_at)
                    .await
            } else {
                store
                    .revoke_principals(&tenant_id, principal_ids, revoked_at)
                    .await
            }
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
            MetaCommand::PurgeExpiredRefreshTokens { before_secs } => store
                .purge_expired_refresh_tokens(before_secs)
                .await
                .map(|count| MetaResponse::Count { count })
                .map_err(Into::into),
            MetaCommand::ClaimJti {
                issuer,
                jti,
                until,
                now_secs,
            } => Ok(MetaResponse::JtiClaim {
                claim: store.apply_claim_jti(&issuer, &jti, until, now_secs).await,
            }),
            MetaCommand::UpsertIdpIssuer { tenant_id, issuer } => store
                .upsert_idp_issuer(&tenant_id, issuer)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::DeleteIdpIssuer { tenant_id, issuer } => store
                .delete_idp_issuer(&tenant_id, &issuer)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::AddRbacPolicy { tenant_id, policy } => store
                .add_rbac_policy(&tenant_id, policy)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::AddRbacGrouping {
                tenant_id,
                grouping,
            } => store
                .add_rbac_grouping(&tenant_id, grouping)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::RemoveRbacPolicy { tenant_id, policy } => store
                .remove_rbac_policy(&tenant_id, policy)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::RemoveRbacGrouping {
                tenant_id,
                grouping,
            } => store
                .remove_rbac_grouping(&tenant_id, grouping)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::StageSigningKey { tenant_id, key } => store
                .stage_signing_key(&tenant_id, key)
                .await
                .map(|keys| MetaResponse::SigningKeys { keys })
                .map_err(Into::into),
            MetaCommand::ActivateSigningKey { tenant_id, kid } => store
                .activate_signing_key(&tenant_id, &kid)
                .await
                .map(|keys| MetaResponse::SigningKeys { keys })
                .map_err(Into::into),
            MetaCommand::RetireSigningKey { tenant_id, kid } => store
                .retire_signing_key(&tenant_id, &kid)
                .await
                .map(|keys| MetaResponse::SigningKeys { keys })
                .map_err(Into::into),
            MetaCommand::SetTenantSigningKeys { tenant_id, keys } => store
                .set_tenant_signing_keys(&tenant_id, keys)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::EnsureSigningKeys {
                tenant_id,
                candidate,
            } => match store.get_tenant_signing_keys(&tenant_id).await {
                Ok(existing) => Ok(MetaResponse::SigningKeys { keys: existing }),
                Err(crate::store::StoreError::NotFound(_)) => store
                    .set_tenant_signing_keys(&tenant_id, candidate.clone())
                    .await
                    .map(|()| MetaResponse::SigningKeys { keys: candidate })
                    .map_err(Into::into),
                Err(err) => Err(err.into()),
            },
            MetaCommand::SetTenantAuthBootstrapped {
                tenant_id,
                bootstrapped,
            } => store
                .set_tenant_auth_bootstrapped(&tenant_id, bootstrapped)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::SeedRbac {
                tenant_id,
                policies,
                groupings,
            } => store
                .seed_rbac_policies_and_groupings(&tenant_id, policies, groupings)
                .await
                .map(|()| MetaResponse::Unit)
                .map_err(Into::into),
            MetaCommand::BootstrapTenantAuth { tenant_id, seed } => store
                .bootstrap_tenant_auth(&tenant_id, seed)
                .await
                .map(|keys| MetaResponse::SigningKeys { keys })
                .map_err(Into::into),
            MetaCommand::ExpireNodes { nodes } => {
                let expired = store.expire_nodes(&nodes).await;
                Ok(MetaResponse::Nodes { nodes: expired })
            }
            MetaCommand::CheckpointHeartbeats { beats } => {
                for beat in beats {
                    // A node deleted or re-registered since the leader saw it
                    // answers an error here; that beat is simply moot.
                    let _ = store
                        .apply_node_heartbeat(&beat.node_id, beat.incarnation, beat.at_millis)
                        .await;
                }
                Ok(MetaResponse::Unit)
            }
            MetaCommand::ImportState {
                state,
                overwrite,
                mark_unplaced,
                raise_incarnation,
                lose_ordered,
            } => {
                // A store with any history has consumers whose checkpoints
                // this would silently invalidate; only an operator saying
                // `overwrite` — the restore ceremony — may replace it.
                if !overwrite && !store.is_unused().await {
                    return Err(crate::store::raft::command::MetaError::Conflict(
                        "store already holds state; import requires overwrite".to_string(),
                    ));
                }
                // A restore from an export is a restore of that group, so it
                // adopts the export's identity. An export with none (taken
                // before one was recorded, or from a memory store) keeps the
                // group's id, and adopts brokers' data if the import brought
                // streams or caches, as an in-place upgrade would.
                let kept = store.recorded_identity().await;
                let mut state = *state;
                state.forget_placed(mark_unplaced);
                if lose_ordered {
                    state.lose_ordered();
                }
                if raise_incarnation {
                    // From the store before the import, so every member raises
                    // to the same value. An acknowledgement above it, from
                    // brokers that saw a control plane this one did not keep,
                    // raises it again when heard (`record_placement_ack`).
                    // Refused before anything changes: at the limit there is
                    // no incarnation left that no target or delete has used.
                    state.placement_incarnation =
                        felix_storage::raft_copy::restored_placement_incarnation(
                            store.placement_incarnation().await?,
                            state.placement_incarnation,
                        )
                        .ok_or_else(|| {
                            crate::store::raft::command::MetaError::Conflict(
                                "the placement incarnation is at its limit; this backup cannot \
                                 be restored over this group"
                                    .to_string(),
                            )
                        })?;
                }
                // An import replaces what the group holds, never its record
                // of who did what, the import included.
                state.audit = store.audit_log().await;
                store.import_state(state).await?;
                if let Some(identity) = kept {
                    let adopts_existing = store.held_data_catalog().await;
                    store
                        .apply_record_identity(crate::store::identity::ClusterIdentity {
                            adopts_existing,
                            ..identity
                        })
                        .await;
                }
                self.recompute_floor().await;
                self.node_reset(None);
                Ok(MetaResponse::Unit)
            }
        }
    }
}

#[async_trait::async_trait]
impl AppStateMachine for MetadataStateMachine {
    async fn apply(&self, command: &[u8]) -> Vec<u8> {
        // A proposal this state machine has already applied is a retry of a
        // write that succeeded, not a second write. Answering it from the
        // response it produced the first time is what stops a caller being
        // told its own tenant already exists (#529).
        //
        // Read before dispatching, because dispatching is the thing that must
        // not happen twice.
        let rid = crate::store::raft::command::request_id_of(command);
        if let Some(rid) = rid.as_deref()
            && let Some(response) = self.applied.read().await.get(rid)
        {
            metrics::counter!("felix_meta_raft_deduplicated_proposals_total").increment(1);
            return response.clone();
        }

        let result: MetaResult = match decode_command_with_level(command) {
            Ok((command, level)) => {
                // Raised whether or not the command succeeds: a member that
                // cannot decode it diverges either way.
                if level > RELEASED_LEVEL {
                    let before = self
                        .levels_used
                        .fetch_max(level, std::sync::atomic::Ordering::SeqCst);
                    self.raise_floor(level);
                    if before < super::STREAM_FENCE_LEVEL && level >= super::STREAM_FENCE_LEVEL {
                        self.store.start_target_history().await;
                    }
                }
                self.dispatch(command).await
            }
            Err(err) => {
                // Deterministic among members running the same build, but a
                // newer leader applied this for real: in a mixed-version group
                // this member's state now differs from the leader's. The
                // counter is what the rolling-upgrade runbook watches
                // (docs/metadata-raft-design.md, "Upgrading").
                metrics::counter!("felix_meta_raft_unsupported_commands_total").increment(1);
                tracing::error!(
                    error = %err,
                    "committed raft command this build cannot apply; this member's metadata \
                     may now differ from the leader's until it is upgraded and rebuilt"
                );
                Err(err)
            }
        };
        let encoded = encode_result(&result);
        if let Some(rid) = rid {
            self.applied.write().await.insert(rid, encoded.clone());
        }
        encoded
    }

    async fn snapshot(&self) -> Vec<u8> {
        // One lock acquisition, not two: `order` and `responses` are updated
        // together on every insert, so reading them under separate guards
        // could interleave with a concurrent apply and snapshot a `responses`
        // entry with no matching `order` entry (or the reverse).
        let applied = self.applied.read().await.clone();
        serde_json::to_vec(&Snapshot {
            state: self.store.export_state().await,
            applied,
            levels_used: self.levels_used(),
        })
        .expect("exported state serializes by construction")
    }

    async fn restore(&self, snapshot: &[u8]) {
        // Two shapes: this build's, and one from before applied ids were
        // carried. A rolling upgrade installs the older one, and refusing it
        // would make the upgrade the outage.
        let (state, applied, levels_used) = match serde_json::from_slice::<Snapshot>(snapshot) {
            Ok(snapshot) => (snapshot.state, snapshot.applied, snapshot.levels_used),
            Err(_) => (
                serde_json::from_slice(snapshot).expect("snapshot produced by export_state"),
                AppliedIds::default(),
                0,
            ),
        };
        refuse_unknown_fields(snapshot, &state, &applied, levels_used);
        self.store
            .import_state(state)
            .await
            .expect("snapshot version produced by this cluster");
        *self.applied.write().await = applied;
        self.levels_used
            .store(levels_used, std::sync::atomic::Ordering::SeqCst);
        // A snapshot from before the level holds no history, and the members
        // that applied the log since recorded none either.
        self.store
            .record_targets(levels_used >= super::STREAM_FENCE_LEVEL)
            .await;
        self.recompute_floor().await;
        self.node_reset(None);
    }

    fn restamp(&self, command: &[u8], now_millis: u64) -> Option<Vec<u8>> {
        crate::store::raft::command::restamp(command, now_millis)
    }

    fn settle_for_level(&self, command: &[u8], level: u16) -> Result<Option<Vec<u8>>, Vec<u8>> {
        crate::store::raft::command::settle_for_level(command, level)
    }

    fn peer_may_propose(&self, command: &[u8], caller: Option<crate::raft::NodeId>) -> bool {
        crate::store::raft::command::peer_may_propose(command, caller)
    }

    fn depends_on_level(&self, command: &[u8]) -> bool {
        crate::store::raft::command::depends_on_level(command)
    }

    fn version(&self) -> u16 {
        crate::store::raft::command::METADATA_VERSION
    }

    /// The higher of the levels the finalized fleet features needed and
    /// [`MetadataStateMachine::levels_used`]: a member below either refuses
    /// entries already in the log or the snapshot.
    fn join_floor(&self) -> u16 {
        self.floor.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// What [`Self::apply`] raises the floor to for `command` when it
    /// succeeds. A command that fails at apply raises nothing, so this
    /// can read high; it never reads low.
    fn floor_of(&self, command: &[u8]) -> u16 {
        floor_of(command)
    }
}

/// The join floor applying `command` raises: its level above
/// [`RELEASED_LEVEL`], or the level a finalized feature needs, including
/// each feature an import brings. An entry this build cannot decode raises
/// nothing here, as in apply.
fn floor_of(command: &[u8]) -> u16 {
    let Ok((command, level)) = decode_command_with_level(command) else {
        return 0;
    };
    let used = if level > RELEASED_LEVEL { level } else { 0 };
    match command {
        MetaCommand::FinalizeFleetFeature { feature, .. } => used.max(finalized_level(feature)),
        MetaCommand::ImportState { state, .. } => state
            .fleet_enabled
            .iter()
            .cloned()
            .map(finalized_level)
            .fold(used, u16::max),
        _ => used,
    }
}

/// The floor a finalized `feature` sets, as apply and
/// [`MetadataStateMachine::recompute_floor`] work it out.
fn finalized_level(feature: String) -> u16 {
    MetaCommand::FinalizeFleetFeature {
        feature,
        hold_unformed: false,
        hold_formed: false,
        keep_counter: false,
    }
    .version()
}

/// Snapshot state fields retired with the hybrid. Accepted on load and
/// ignored: `replica_reports` held the hybrid leaders' reports, which nothing
/// reads now.
const RETIRED_STATE_FIELDS: &[&str] = &["replica_reports"];

/// Panics if the snapshot carries fields this build would drop.
///
/// A snapshot from a newer build (a member rolled back past a level already
/// in use) would otherwise restore without them, silently: a jump-hash
/// stream would come back as modulo. Refusing to start is the loud version.
fn refuse_unknown_fields(
    raw: &[u8],
    state: &crate::store::export::ExportedState,
    applied: &AppliedIds,
    levels_used: u16,
) {
    let mut original: serde_json::Value = serde_json::from_slice(raw).expect("snapshot is JSON");
    // A retired field is known, not new: an older snapshot may carry it, and
    // it is read as nothing.
    let state_object = match original.get_mut("state") {
        Some(state) => state.as_object_mut(),
        None => original.as_object_mut(),
    };
    if let Some(state_object) = state_object {
        for field in RETIRED_STATE_FIELDS {
            state_object.remove(*field);
        }
    }
    // Compared in whichever of the two shapes it arrived in.
    let decoded = if original.get("state").is_some() {
        let mut decoded = serde_json::json!({ "state": state, "applied": applied });
        if levels_used != 0 {
            decoded["levels_used"] = levels_used.into();
        }
        decoded
    } else {
        serde_json::to_value(state).expect("exported state serializes by construction")
    };
    let dropped = crate::store::raft::command::fields::dropped_fields(&original, &decoded);
    assert!(
        dropped.is_empty(),
        "snapshot carries fields this build does not know ({}); it was written by a newer \
         release. Run that release on this member instead of this one",
        dropped.join(", ")
    );
}

#[cfg(test)]
mod tests;

fn assignment_written(written: AssignmentWrite) -> MetaResponse {
    match written {
        AssignmentWrite::Written(assignment) => MetaResponse::Assignment { assignment },
        AssignmentWrite::Stale { current } => MetaResponse::StaleAssignment {
            current_generation: current,
        },
        AssignmentWrite::Fenced { token } => MetaResponse::FencedAssignment { token },
    }
}

/// What an entry's `incarnations` and `names` flags mean: decided from the
/// entry, or as a member before level 14 (or 18) decides.
fn decide(incarnations: bool, names: bool) -> Decide {
    match (incarnations, names) {
        (_, true) => Decide::Named,
        (true, false) => Decide::Entry,
        (false, false) => Decide::Legacy,
    }
}

/// What a delete entry's flags mean. Without them, the delete applies as a
/// member before metadata level 10 (or 17) applies it, which keeps such a
/// member identical.
fn cleanup(take: bool, unassign: bool) -> ShardCleanup {
    match (take, unassign) {
        (true, true) => ShardCleanup::Unassign,
        (true, false) => ShardCleanup::Full,
        (false, _) => ShardCleanup::Legacy,
    }
}
