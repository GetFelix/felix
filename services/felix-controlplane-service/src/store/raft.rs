//! The Raft adapter for the write seam: commands are proposed to the metadata
//! group, and reads come from the applied state.
//!
//! The applied state is the `InMemoryStore` the state machine applies into.
//! The broker contract (pull-based snapshots and change feeds, resnapshot
//! signals) is eventually consistent by design, so a follower's answer is at
//! worst one poll stale, which brokers already handle. Writes are encoded as
//! commands, committed on a majority, applied everywhere, and the response is
//! decoded back into the store vocabulary. A write sent to a follower forwards
//! to the leader inside the seam; callers cannot tell which instance they hit,
//! the same promise the HTTP API makes behind a load balancer.
//!
//! Heartbeats, expiry and the placement lease are the exception: they are
//! the leader's soft state (`soft_state`), asked of the leader rather than
//! proposed, and only their consequences reach the log.
//!
//! Nothing in this file interprets a command. It is a typed shim between
//! two vocabularies that must not drift: the store on one side, the
//! versioned command set on the other.
pub mod command;
mod identity;
mod key_counter;
pub(crate) mod soft_state;
pub mod state_machine;
mod target_history;

use std::sync::Arc;

use async_trait::async_trait;

use crate::model::Node;
use crate::raft::{AskLeaderError, RaftHandle};

/// The metadata level whose members store a stream's incarnation.
pub(crate) const INCARNATION_LEVEL: u16 = 10;

/// How long a leader waits to confirm its term before reading the level:
/// one write attempt. The caller retries.
const BARRIER_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// The metadata level whose members store a node's storage identity and the
/// identities a replica report names.
pub(crate) const STORAGE_IDENTITY_LEVEL: u16 = 12;

/// The metadata level whose members store a cache's incarnation.
pub(crate) const CACHE_INCARNATION_LEVEL: u16 = 14;

/// The metadata level whose members store the storage identities a
/// promotion's assignment hands the promoted leader's fence.
pub(crate) const FENCE_STORAGE_LEVEL: u16 = 16;

/// The metadata level whose members record an unassignment for each shard a
/// delete takes, and start a shard's first generation at the change seq at
/// any incarnation (#1435).
pub(crate) const SHARD_RENEWAL_LEVEL: u16 = 17;

/// The metadata level whose members record deleted stream and cache names
/// and refuse to create one again before its incarnations are finalized
/// (#1447).
pub(crate) const DELETED_NAMES_LEVEL: u16 = 18;

/// The metadata level whose members hold a deleted durable stream's name
/// until its Raft groups stopped (#3433).
pub(crate) const STREAM_FENCE_LEVEL: u16 = 57;

/// The metadata level whose members keep an explicit revocation's assertion
/// cutoff (`RevokePrincipals::assertions`).
pub(crate) const ASSERTION_CUTOFF_LEVEL: u16 = 53;

/// The metadata level whose members advance the placement token when a
/// stream's consistency or durability changes (#1253).
pub(crate) const PATCH_FENCE_LEVEL: u16 = 19;

/// The metadata level whose members store the storage identity each member of
/// a shard's set registered with, on the assignment (#1009 S8).
pub(crate) const MEMBER_STORAGE_LEVEL: u16 = 22;

/// The metadata level whose members store an assignment's learners and the
/// start holders a report names (#1737). Finalizing `joint_fence` needs
/// level 25.
pub(crate) const LEARNER_LEVEL: u16 = 23;

/// The metadata level whose members store a stream's MQTT mount (#1690).
pub(crate) const MOUNT_LEVEL: u16 = 24;

/// The metadata level whose members store the ballot a leader's refusal
/// carries and name it past that ballot (#1951).
pub(crate) const REFUSED_BALLOT_LEVEL: u16 = 28;

/// The metadata level whose members record the generation a write past the
/// next one replaced (#2024).
pub(crate) const PREVIOUS_GENERATION_LEVEL: u16 = 29;

/// The metadata level whose members keep the record of every broker placed
/// in a shard's epoch (`ShardAssignment::placed`).
pub(crate) const PLACED_LEVEL: u16 = 31;

/// The metadata level whose members record the group's identity, and refuse
/// stream and cache creates until it is recorded.
pub(crate) const IDENTITY_LEVEL: u16 = 32;

/// The metadata level whose members keep each broker's root sequence
/// (`MetadataStore::root_sequence`).
pub(crate) const ROOT_SEQUENCE_LEVEL: u16 = 33;

/// The metadata level whose members record a shard's switch to Raft
/// (`ShardAssignment::switch`): the seal order, the one report accepted for
/// it, and the give-up.
pub(crate) const SWITCH_LEVEL: u16 = 34;

/// The metadata level whose members keep the placement incarnation, raise it
/// on every import, and keep each broker's acknowledgement of it
/// (`MetadataStore::placement_incarnation`).
pub(crate) const PLACEMENT_INCARNATION_LEVEL: u16 = 35;

/// The metadata level whose members keep each broker's Raft copy id on a
/// switched shard and write the shard's target from them
/// (`ShardAssignment::raft_target`).
pub(crate) const RAFT_TARGET_LEVEL: u16 = 36;

/// The metadata level whose members drop a deleted node's incarnation from
/// every held replica report (`MetaCommand::DeleteNode`).
pub(crate) const FORGET_REPORTS_LEVEL: u16 = 37;

/// The metadata level whose members keep each Raft shard's offset floor
/// (`ShardAssignment::raft_floor`).
pub(crate) const RAFT_FLOOR_LEVEL: u16 = 38;

/// The metadata level whose members record data directories declared dead
/// and refuse their registrations (`MetaCommand::DeclareNodeDead`).
pub(crate) const DECLARE_DEAD_LEVEL: u16 = 42;

/// The metadata level whose members keep audit records
/// (`MetaCommand::RecordAudit`).
pub(crate) const AUDIT_LEVEL: u16 = 49;

/// The metadata level that starts a re-formed Raft epoch
/// (`MetaCommand::StartReformedEpoch`).
pub(crate) const REFORM_EPOCH_LEVEL: u16 = 51;

/// The metadata level that lets a group of one start its next epoch on its
/// broker's word (`MetaCommand::StartAloneEpoch`).
pub(crate) const REFORM_ALONE_LEVEL: u16 = 55;

/// The metadata level that lets an operator abandon a lost Raft group's log
/// (`MetaCommand::AbandonRaftEpoch`).
pub(crate) const ABANDON_EPOCH_LEVEL: u16 = 56;

/// The metadata level whose members keep each Raft shard's committed next
/// offset beside its offset floor (`RaftFloor::next_offset`), from the
/// offset a leader's floor report carries.
pub(crate) const RAFT_OFFSET_FLOOR_LEVEL: u16 = 60;

/// The metadata level whose members keep each re-form base's first offset
/// and lost range end (`RaftEpochBase::first_offset`, `lost_end`).
pub(crate) const RAFT_EPOCH_OFFSETS_LEVEL: u16 = 61;

/// The metadata level whose members keep the offset floor of a shard that
/// started on Raft, not only of one that switched
/// (`MetaCommand::RecordRaftFloors::native_floor`).
pub(crate) const RAFT_NATIVE_FLOOR_LEVEL: u16 = 62;

/// The metadata level whose members block a re-form plan that cannot use
/// offset bounds once `raft_batch_entries` is finalized, and so the level
/// that finalize needs.
pub(crate) const RAFT_BATCH_ENTRIES_LEVEL: u16 = 63;

/// The metadata level whose members write a re-formed epoch's first target
/// in the write that starts the epoch
/// (`MetaCommand::StartReformedEpoch::settle_target`).
pub(crate) const REFORM_TARGET_LEVEL: u16 = 64;

/// The metadata level whose members keep each tenant's sealed encryption
/// keys (`MetaCommand::AddTenantEncryptionKey`).
pub(crate) const TENANT_ENCRYPTION_KEYS_LEVEL: u16 = 65;

/// The metadata level whose members replace a tenant key's sealed form in a
/// root rotation (`MetaCommand::ResealTenantEncryptionKey`).
pub(crate) const TENANT_KEY_RESEAL_LEVEL: u16 = 66;

/// The metadata level whose members keep the tenant key counter and each
/// node's tenant key census, and fence registrations, deletes and imports
/// for tenant key retirement (`docs/tenant-key-retirement-design.md`).
pub(crate) const TENANT_KEY_REPORTS_LEVEL: u16 = 67;

/// The metadata level whose members retire a tenant key version and keep
/// its tombstone (`MetaCommand::RetireTenantEncryptionKey`).
pub(crate) const TENANT_KEY_RETIRE_LEVEL: u16 = 68;

/// The metadata level whose members also hold a deleted in-memory stream's
/// name until its owner closed the memory group (#4021).
pub(crate) const MEMORY_STREAM_FENCE_LEVEL: u16 = 69;

/// The metadata level whose members record a deleted tenant's encryption key
/// ids as tombstones so brokers can drop them without warning (#3956).
pub(crate) const DELETED_TENANT_KEYS_LEVEL: u16 = 70;

/// The metadata level whose members accept `if_unreported` on
/// `MetaCommand::RecordRaftCopyId` so a placement vouch never overwrites a
/// copy id the broker already reported (#3322).
pub(crate) const VOUCH_COPY_ID_LEVEL: u16 = 71;

/// The metadata level whose members keep every Raft target ordered in a
/// shard's epoch (`ShardAssignment::raft_ordered`).
pub(crate) const RAFT_ORDERED_LEVEL: u16 = 39;

/// The metadata level whose members mark every shard's ordered targets lost
/// on an import (`MetaCommand::ImportState::lose_ordered`).
pub(crate) const RESTORED_ORDERED_LEVEL: u16 = 40;

/// The metadata level whose members take copy ids for shards that started
/// on Raft (`MetaCommand::RecordRaftCopyId::shard_incarnation`).
pub(crate) const RAFT_NATIVE_LEVEL: u16 = 41;

/// The metadata level whose members hold a Raft shard's set until its group
/// has formed, and mark it formed from a leader's floor report (#2794).
pub(crate) const FIRST_FORM_LEVEL: u16 = 45;

/// The metadata level whose members keep a Raft group's reported voters
/// and refuse a formed group's set change those voters do not keep a
/// majority of (#2905).
pub(crate) const FORMED_SET_LEVEL: u16 = 46;

/// The metadata level whose members keep each Raft shard's epoch seed and
/// re-form bases (`ShardAssignment::raft_seed`, `raft_bases`) and refuse a
/// copy id reported from another group epoch (#2882).
pub(crate) const REFORM_RECORD_LEVEL: u16 = 47;

/// The metadata level whose members take a Raft group's voters only from a
/// reporter its stored target vouches for, or a kept voter still placed
/// while no target is stored (#2909).
pub(crate) const VOUCHED_VOTERS_LEVEL: u16 = 48;

/// The metadata level whose members record the broker each Raft group
/// elected from its leader's floor report (`ShardAssignment::raft_leader`).
pub(crate) const RAFT_LEADER_LEVEL: u16 = 52;

/// A Raft shard's set change keeps the dropped target's counter
/// (`ShardAssignment::raft_target_counter`).
pub(crate) const TARGET_COUNTER_LEVEL: u16 = 50;

/// The metadata level whose members allow a formed Raft group's set and target
/// changes to keep at least half of the reported voters (and at least one)
/// instead of half of the next set, letting a short set top up in one joint
/// change (#3296).
pub(crate) const JOINT_TOP_UP_LEVEL: u16 = 72;

/// The metadata level whose members accept `CheckpointStorageUsage` entries
/// and carry checkpointed shard storage usage in Raft snapshots (#2804).
pub(crate) const STORAGE_USAGE_CHECKPOINT_LEVEL: u16 = 73;

/// The metadata level whose members store cluster-default, tenant, and
/// namespace storage limits and gate `storage_quotas` finalization (#2804).
pub(crate) const STORAGE_LIMITS_LEVEL: u16 = 74;

use crate::store::memory::InMemoryStore;
use crate::store::propose::{Propose, unexpected_shape};
use crate::store::raft::command::{
    MetaCommand, MetaError, MetaResponse, decode_result, encode_command,
};
use crate::store::raft::soft_state::{LeaderRequest, SoftState};
use crate::store::raft::state_machine::MetadataStateMachine;
use crate::store::{ImportOutcome, StoreError, StoreResult};

/// The metadata group as a [`Propose`] port: this member's handle to it, and
/// the applied state it serves reads from.
pub struct RaftGroup {
    handle: RaftHandle,
    machine: Arc<MetadataStateMachine>,
    soft: Arc<SoftState>,
}

#[async_trait]
impl Propose for RaftGroup {
    async fn group_level(&self) -> StoreResult<u16> {
        RaftGroup::group_level(self).await
    }
    async fn propose(&self, command: MetaCommand) -> StoreResult<MetaResponse> {
        RaftGroup::propose(self, command).await
    }
    async fn propose_at(&self, level: u16, command: MetaCommand) -> StoreResult<MetaResponse> {
        RaftGroup::propose_at(self, level, command).await
    }
    async fn needs_identity(&self, level: u16) -> StoreResult<bool> {
        RaftGroup::needs_identity(self, level).await
    }
    fn in_group(&self) -> bool {
        true
    }
    async fn cluster_version(&self) -> u16 {
        self.handle.cluster_version().await
    }
    async fn cluster_version_if_known(&self) -> Option<u16> {
        self.handle.cluster_version_if_known().await
    }
    async fn joint_fence(&self) -> StoreResult<bool> {
        RaftGroup::joint_fence(self).await
    }
    async fn ask_leader(&self, request: LeaderRequest) -> StoreResult<Option<MetaResponse>> {
        RaftGroup::ask_leader(self, request).await
    }
    fn overlay(&self, node: Node) -> Node {
        self.soft.overlay(node)
    }
    /// Ready when this member can serve: a leader is known, this member is
    /// applying what its log holds, and a leader answers only while a quorum
    /// has recently acknowledged it. All from local metrics; a probe must
    /// never cost a consensus round trip.
    async fn health(&self) -> StoreResult<()> {
        self.handle
            .readiness()
            .map_err(|reason| StoreError::Unexpected(anyhow::anyhow!(reason)))
    }
    fn is_durable(&self) -> bool {
        true
    }
    fn backend_name(&self) -> &'static str {
        "raft"
    }
    async fn group_identity(&self) -> StoreResult<crate::store::identity::GroupIdentity> {
        self.identity().await
    }
    /// Written as leader of the term this member leads when asked, or not at
    /// all. Never forwarded: the peer `propose` route refuses an import, so
    /// no member relays one. A leader change mid-import answers 503: the next
    /// leader may still commit the entry, so read before retrying.
    async fn import_state(
        &self,
        state: crate::store::export::ExportedState,
        overwrite: bool,
    ) -> StoreResult<ImportOutcome> {
        let not_leader = || ImportOutcome::NotLeader {
            leader: self.handle.known_leader().0,
        };
        let term = self.handle.current_term();
        if !self.handle.is_leader() {
            return Ok(not_leader());
        }
        // The level fields are settled on the leader as it appends
        // (`settle_for_level`), whatever is sent here.
        let command = MetaCommand::ImportState {
            state: Box::new(state),
            overwrite,
            mark_unplaced: false,
            raise_incarnation: false,
            lose_ordered: false,
            fence_keys: false,
        };
        match self
            .handle
            .write_as_leader_of(term, encode_command(&command))
            .await
            .map_err(StoreError::Unexpected)?
        {
            None => Ok(not_leader()),
            Some(bytes) => {
                let result = decode_result(&bytes).map_err(StoreError::from)?;
                result.map_err(StoreError::from)?;
                Ok(ImportOutcome::Imported)
            }
        }
    }
    async fn waive_lost(
        &self,
        members: std::collections::BTreeSet<u64>,
        reason: String,
    ) -> StoreResult<()> {
        self.handle
            .waive_lost(members, reason)
            .map_err(StoreError::Conflict)
    }
    fn jti_floor(&self) -> i64 {
        i64::MIN
    }
}

impl RaftGroup {
    /// Also registers this member's leader service with `handle`, so build
    /// one store per handle.
    pub fn new(handle: RaftHandle, machine: Arc<MetadataStateMachine>) -> Self {
        let soft = SoftState::install(handle.clone(), Arc::clone(&machine));
        Self {
            handle,
            machine,
            soft,
        }
    }

    /// Whether this member has caught up after a restart
    /// ([`RaftHandle::caught_up`]): unavailable beats stale.
    pub(crate) fn caught_up(&self) -> StoreResult<()> {
        self.handle
            .caught_up()
            .map_err(|reason| StoreError::Unexpected(crate::raft::Replaying(reason).into()))
    }

    /// The applied state, once this member has caught up.
    fn local(&self) -> StoreResult<&InMemoryStore> {
        self.caught_up()?;
        Ok(self.machine.store())
    }

    /// The state machine this member applies into.
    pub(crate) fn machine(&self) -> Arc<MetadataStateMachine> {
        Arc::clone(&self.machine)
    }

    /// The metadata level the group can apply, for gating what is proposed.
    /// A member that has not answered a probe since this process started
    /// counts at the join floor: the level the applied log already depends
    /// on, through an entry that needed it or a finalized feature. A member
    /// below it could not apply what the log already holds, so this lets
    /// through no level above what it was already sent. A member that
    /// answered counts at what it said, so a rolled-back member or an old
    /// build that joined still holds newer commands back. Counted at 0, a
    /// restarted member with a peer down dropped what the group had been
    /// storing, such as a node's storage identity.
    ///
    /// On the leader the floor is read behind a fresh read-index. If that
    /// cannot be confirmed in time this errs rather than settle on a floor
    /// older than the committed log. A follower whose own floor would decide
    /// the level asks the leader for its confirmed one: the follower's floor
    /// can lag, and what it strips here the leader appends as sent.
    async fn group_level(&self) -> StoreResult<u16> {
        if !self.handle.is_leader() {
            if let Some(level) = self.handle.level_without_own_floor().await {
                return Ok(level);
            }
            match self.ask_leader(LeaderRequest::ProposalLevel).await? {
                Some(MetaResponse::Level { level }) => return Ok(level),
                Some(_) => return Err(unexpected_shape("level")),
                // A leader that predates the request settles on its own
                // floor as well; this member does the same.
                None => {}
            }
        }
        self.handle
            .proposal_level(BARRIER_WAIT)
            .await
            .map_err(|err| StoreError::Unexpected(anyhow::Error::new(err)))
    }

    /// Whether a create at `level` must carry the identity mark, so the
    /// apply refuses it if it reaches the log before the record. Refused
    /// here while the record is missing, unless every member has answered
    /// and one is below [`IDENTITY_LEVEL`]: a member that has not answered
    /// may be new, and `level` counts it at the join floor.
    async fn needs_identity(&self, level: u16) -> StoreResult<bool> {
        if self.local()?.recorded_identity().await.is_some() {
            return Ok(level >= IDENTITY_LEVEL);
        }
        let older = level < IDENTITY_LEVEL
            && self
                .handle
                .cluster_version_if_known()
                .await
                .is_some_and(|known| known < IDENTITY_LEVEL);
        if older {
            return Ok(false);
        }
        Err(StoreError::Unexpected(
            crate::store::identity::IdentityPending.into(),
        ))
    }

    /// Whether the fleet has finalized `joint_fence`.
    async fn joint_fence(&self) -> StoreResult<bool> {
        Ok(self
            .local()?
            .enabled_fleet_features()
            .await?
            .contains(felix_common::fleet::JOINT_FENCE.name()))
    }

    #[cfg(test)]
    async fn deletes_take_shards(&self) -> bool {
        self.group_level()
            .await
            .is_ok_and(crate::store::propose::takes_shards_at)
    }

    /// Propose one command and decode its outcome. A command newer than
    /// some member can apply is refused here, before it reaches the log.
    async fn propose(&self, command: MetaCommand) -> StoreResult<MetaResponse> {
        let bytes = encode_command(&command);
        // The append settles these again (`settle_for_level`). On the leader
        // it reuses the level confirmed here, so the write pays one
        // read-index, not two.
        if self.handle.is_leader() && command::depends_on_level(&bytes) {
            let (term, level) = self
                .handle
                .leader_level(BARRIER_WAIT)
                .await
                .map_err(|err| StoreError::Unexpected(anyhow::Error::new(err)))?;
            Self::require_level(level, &command)?;
            return Self::decode(self.handle.write_at_level(bytes, term, level).await);
        }
        self.propose_at(self.group_level().await?, command).await
    }

    /// [`Self::propose`] at a level the caller already read and built the
    /// command from, so a refresh in between cannot gate it on another.
    async fn propose_at(&self, level: u16, command: MetaCommand) -> StoreResult<MetaResponse> {
        Self::require_level(level, &command)?;
        Self::decode(self.handle.write(encode_command(&command)).await)
    }

    fn require_level(level: u16, command: &MetaCommand) -> StoreResult<()> {
        let needs = command.version();
        if needs > 0 && level < needs {
            return Err(StoreError::Conflict(format!(
                "this change needs every control-plane member at metadata version {needs}, \
                 but the group is at {level}; {}",
                crate::store::UPGRADE_HINT
            )));
        }
        Ok(())
    }

    fn decode(written: anyhow::Result<Vec<u8>>) -> StoreResult<MetaResponse> {
        let bytes = written.map_err(StoreError::Unexpected)?;
        let result = decode_result(&bytes).map_err(StoreError::from)?;
        result.map_err(StoreError::from)
    }

    /// Ask the leader, wherever it is. `None` when the leader predates
    /// leader-only requests, or declines them because some member predates
    /// the commands they propose; both only happen part-way through a rolling
    /// upgrade. Heartbeats and expiry then fall back to the log; the
    /// placement lease does not, since the log cannot judge its expiry.
    async fn ask_leader(&self, request: LeaderRequest) -> StoreResult<Option<MetaResponse>> {
        let bytes = serde_json::to_vec(&request)?;
        match self.handle.ask_leader(bytes).await {
            Ok(bytes) => match decode_result(&bytes).map_err(StoreError::from)? {
                Ok(response) => Ok(Some(response)),
                Err(MetaError::Unsupported(_)) => Ok(None),
                Err(err) => Err(err.into()),
            },
            Err(AskLeaderError::Unsupported) => Ok(None),
            Err(AskLeaderError::Failed(err)) => Err(StoreError::Unexpected(err)),
        }
    }
}

#[cfg(test)]
mod tests;
