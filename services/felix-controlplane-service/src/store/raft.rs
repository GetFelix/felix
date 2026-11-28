//! The Raft-backed store: the third backend behind the store traits.
//!
//! Reads are served straight from the local applied state — the same
//! `InMemoryStore` the state machine applies into — because the broker
//! contract (pull-based snapshots and change feeds, resnapshot signals) is
//! eventually consistent by design; a follower's answer is at worst one
//! poll stale, which is the normal case brokers already handle. Writes are
//! proposed through the Raft seam: encoded as commands, committed on a
//! majority, applied everywhere, with the response decoded back into the
//! store vocabulary. A write sent to a follower forwards to the leader
//! inside the seam; callers cannot tell which instance they hit — the same
//! promise the HTTP API makes behind a load balancer.
//!
//! Heartbeats, expiry and the placement lease are the exception: they are
//! the leader's soft state (`soft_state`), asked of the leader rather than
//! proposed, and only their consequences reach the log.
//!
//! Nothing in this file interprets a command. It is a typed shim between
//! two vocabularies that must not drift: the store traits on one side, the
//! versioned command set on the other.
pub mod command;
mod identity;
mod soft_state;
pub mod state_machine;

use std::sync::Arc;

use async_trait::async_trait;

use crate::auth::felix_token::{SigningKey, TenantSigningKeys};
use crate::auth::idp_registry::IdpIssuerConfig;
use crate::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use crate::auth::refresh_token::{RefreshToken, RefreshTokenTake};
use crate::model::{
    Cache, CacheChange, CacheKey, CachePatchRequest, Namespace, NamespaceChange, NamespaceKey,
    Node, NodeChange, NodeLifecycle, NodePatchRequest, ReplicaReport, ShardAssignment,
    ShardAssignmentChange, ShardKey, Stream, StreamChange, StreamKey, StreamPatchRequest, Tenant,
    TenantChange,
};
use crate::raft::{AskLeaderError, RaftHandle};

/// The metadata level whose members store a stream's incarnation.
const INCARNATION_LEVEL: u16 = 10;

/// How long a leader waits to confirm its term before reading the level:
/// one write attempt. The caller retries.
const BARRIER_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// The metadata level whose members store a node's storage identity and the
/// identities a replica report names.
const STORAGE_IDENTITY_LEVEL: u16 = 12;

/// The metadata level whose members store which node made a replica report
/// and the incarnations it was taken at.
const REPORT_STAMP_LEVEL: u16 = 13;

/// The metadata level whose members store a cache's incarnation.
const CACHE_INCARNATION_LEVEL: u16 = 14;

/// The metadata level whose members store that a replica report's leader
/// gave the shard up.
const GIVEN_UP_LEVEL: u16 = 15;

/// The metadata level whose members store the storage identities a
/// promotion's assignment hands the promoted leader's fence.
const FENCE_STORAGE_LEVEL: u16 = 16;

/// The metadata level whose members record an unassignment for each shard a
/// delete takes, and start a shard's first generation at the change seq at
/// any incarnation (#1435).
const SHARD_RENEWAL_LEVEL: u16 = 17;

/// The metadata level whose members record deleted stream and cache names
/// and refuse to create one again before its incarnations are finalized
/// (#1447).
const DELETED_NAMES_LEVEL: u16 = 18;

/// The metadata level whose members hold a deleted durable stream's name
/// until its Raft groups stopped (#3433).
const STREAM_FENCE_LEVEL: u16 = 57;

/// The metadata level whose members keep an explicit revocation's assertion
/// cutoff (`RevokePrincipals::assertions`).
const ASSERTION_CUTOFF_LEVEL: u16 = 53;

/// The metadata level whose members advance the placement token when a
/// stream's consistency or durability changes (#1253).
const PATCH_FENCE_LEVEL: u16 = 19;

/// The metadata level whose members store the identities a replica report
/// inherits from its leader's promotion (#1574).
const INHERITED_STORAGE_LEVEL: u16 = 20;

/// The metadata level whose members store a cut-over's pending set and the
/// joint start a report names (#1009). Finalizing `replica_election` needs
/// level 26.
const PENDING_SET_LEVEL: u16 = 21;

/// The metadata level whose members store the storage identity each member of
/// a shard's set registered with, on the assignment (#1009 S8).
const MEMBER_STORAGE_LEVEL: u16 = 22;

/// The metadata level whose members store an assignment's learners and the
/// start holders a report names (#1737). Finalizing `joint_fence` needs
/// level 25.
const LEARNER_LEVEL: u16 = 23;

/// The metadata level whose members store a stream's MQTT mount (#1690).
const MOUNT_LEVEL: u16 = 24;

/// The metadata level whose members store the refusal a leader reports when
/// its generation was promised to another node (#1730).
const REFUSED_LEVEL: u16 = 25;

/// The metadata level whose members name a leader elected on another set on
/// that set when they adopt it, instead of taking only its generation
/// (#1009).
const ELECTED_SET_LEVEL: u16 = 26;

/// The metadata level whose members also name the shard's own leader on the
/// other set it was elected on, instead of taking only its generation
/// (#1929).
const OWN_LEADER_SET_LEVEL: u16 = 27;

/// The metadata level whose members store the ballot a leader's refusal
/// carries and name it past that ballot (#1951).
const REFUSED_BALLOT_LEVEL: u16 = 28;

/// The metadata level whose members record the generation a write past the
/// next one replaced (#2024).
const PREVIOUS_GENERATION_LEVEL: u16 = 29;

/// The metadata level whose members record the replaced copies a leader's
/// report shows caught up on a set that names them
/// (`ShardAssignment::readmitted`).
const READMITTED_LEVEL: u16 = 30;

/// The metadata level whose members keep the record of every broker placed
/// in a shard's epoch (`ShardAssignment::placed`).
const PLACED_LEVEL: u16 = 31;

/// The metadata level whose members record the group's identity, and refuse
/// stream and cache creates until it is recorded.
const IDENTITY_LEVEL: u16 = 32;

/// The metadata level whose members keep each broker's root sequence
/// (`ControlPlaneStore::root_sequence`).
const ROOT_SEQUENCE_LEVEL: u16 = 33;

/// The metadata level whose members record a shard's switch to Raft
/// (`ShardAssignment::switch`): the seal order, the one report accepted for
/// it, and the give-up.
const SWITCH_LEVEL: u16 = 34;

/// The metadata level whose members keep the placement incarnation, raise it
/// on every import, and keep each broker's acknowledgement of it
/// (`ControlPlaneStore::placement_incarnation`).
const PLACEMENT_INCARNATION_LEVEL: u16 = 35;

/// The metadata level whose members keep each broker's Raft copy id on a
/// switched shard and write the shard's target from them
/// (`ShardAssignment::raft_target`).
const RAFT_TARGET_LEVEL: u16 = 36;

/// The metadata level whose members drop a deleted node's incarnation from
/// every held replica report (`MetaCommand::DeleteNode`).
const FORGET_REPORTS_LEVEL: u16 = 37;

/// The metadata level whose members keep each Raft shard's offset floor
/// (`ShardAssignment::raft_floor`).
const RAFT_FLOOR_LEVEL: u16 = 38;

/// The metadata level whose members record data directories declared dead
/// and refuse their registrations (`MetaCommand::DeclareNodeDead`).
const DECLARE_DEAD_LEVEL: u16 = 42;

/// The metadata level whose members keep audit records
/// (`MetaCommand::RecordAudit`).
const AUDIT_LEVEL: u16 = 49;

/// The metadata level that starts a re-formed Raft epoch
/// (`MetaCommand::StartReformedEpoch`).
const REFORM_EPOCH_LEVEL: u16 = 51;

/// The metadata level that lets a group of one start its next epoch on its
/// broker's word (`MetaCommand::StartAloneEpoch`).
const REFORM_ALONE_LEVEL: u16 = 55;

/// The metadata level that lets an operator abandon a lost Raft group's log
/// (`MetaCommand::AbandonRaftEpoch`).
const ABANDON_EPOCH_LEVEL: u16 = 56;

/// The metadata level whose members keep every Raft target ordered in a
/// shard's epoch (`ShardAssignment::raft_ordered`).
const RAFT_ORDERED_LEVEL: u16 = 39;

/// The metadata level whose members mark every shard's ordered targets lost
/// on an import (`MetaCommand::ImportState::lose_ordered`).
const RESTORED_ORDERED_LEVEL: u16 = 40;

/// The metadata level whose members take copy ids for shards that started
/// on Raft (`MetaCommand::RecordRaftCopyId::shard_incarnation`).
const RAFT_NATIVE_LEVEL: u16 = 41;

/// The metadata level whose members hold a Raft shard's set until its group
/// has formed, and mark it formed from a leader's floor report (#2794).
const FIRST_FORM_LEVEL: u16 = 45;

/// The metadata level whose members keep a Raft group's reported voters
/// and refuse a formed group's set change those voters do not keep a
/// majority of (#2905).
const FORMED_SET_LEVEL: u16 = 46;

/// The metadata level whose members keep each Raft shard's epoch seed and
/// re-form bases (`ShardAssignment::raft_seed`, `raft_bases`) and refuse a
/// copy id reported from another group epoch (#2882).
const REFORM_RECORD_LEVEL: u16 = 47;

/// The metadata level whose members take a Raft group's voters only from a
/// reporter its stored target vouches for, or a kept voter still placed
/// while no target is stored (#2909).
const VOUCHED_VOTERS_LEVEL: u16 = 48;

/// The metadata level whose members record the broker each Raft group
/// elected from its leader's floor report (`ShardAssignment::raft_leader`).
const RAFT_LEADER_LEVEL: u16 = 52;

/// A Raft shard's set change keeps the dropped target's counter
/// (`ShardAssignment::raft_target_counter`).
const TARGET_COUNTER_LEVEL: u16 = 50;

use crate::store::memory::InMemoryStore;
use crate::store::raft::command::{
    MetaCommand, MetaError, MetaResponse, decode_result, encode_command,
};
use crate::store::raft::soft_state::{LeaderRequest, SoftState};
use crate::store::raft::state_machine::MetadataStateMachine;
use crate::store::{
    AssignmentWrite, AuthStore, ChangeSet, ControlPlaneStore, Page, PageRequest, PlacementLease,
    ReportWrite, Snapshot, StoreError, StoreResult, TenantAuthSeed,
};

pub struct RaftStore {
    handle: RaftHandle,
    machine: Arc<MetadataStateMachine>,
    soft: Arc<SoftState>,
    /// Heartbeats carry a root sequence every time, so a group that keeps
    /// none is logged once per level.
    root_sequence_unkept: OncePerLevel,
}

/// Whether a condition seen on every request has already been logged at
/// this metadata level.
#[derive(Debug, Default)]
struct OncePerLevel(std::sync::atomic::AtomicU32);

impl OncePerLevel {
    /// True the first time it is called at `level`, and again after a call
    /// at another level.
    fn first_at(&self, level: u16) -> bool {
        let marked = u32::from(level) + 1;
        self.0.swap(marked, std::sync::atomic::Ordering::Relaxed) != marked
    }
}

impl RaftStore {
    /// Also registers this member's leader service with `handle`, so build
    /// one store per handle.
    pub fn new(handle: RaftHandle, machine: Arc<MetadataStateMachine>) -> Self {
        let soft = SoftState::install(handle.clone(), Arc::clone(&machine));
        Self {
            handle,
            machine,
            soft,
            root_sequence_unkept: OncePerLevel::default(),
        }
    }

    /// The applied state, once this member has caught up after a restart
    /// ([`RaftHandle::caught_up`]): unavailable beats stale.
    fn local(&self) -> StoreResult<&InMemoryStore> {
        self.handle
            .caught_up()
            .map_err(|reason| StoreError::Unexpected(crate::raft::Replaying(reason).into()))?;
        Ok(self.machine.store())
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

    /// A mount is refused below [`MOUNT_LEVEL`] rather than dropped: a member
    /// that does not know the field would store the stream unmounted, and its
    /// copy would differ from the rest. Checked before anything is proposed.
    fn require_mount_level(level: u16, mounting: bool) -> StoreResult<()> {
        if mounting && level < MOUNT_LEVEL {
            return Err(StoreError::Conflict(format!(
                "a mount needs every control-plane member at metadata version {MOUNT_LEVEL}, \
                 but the group is at {level}; {}",
                crate::store::UPGRADE_HINT
            )));
        }
        Ok(())
    }

    /// Without the level an older member would drop the map and diverge, so
    /// the promoted leader's fence falls back to counting every answer, as
    /// before identities. Cleared before proposing.
    fn drop_unstorable_fence_ids(level: u16, assignment: &mut ShardAssignment) {
        if !assignment.fence_storage_ids.is_empty() && level < FENCE_STORAGE_LEVEL {
            assignment.fence_storage_ids.clear();
        }
        // Dropped the same way: a copy that is not named reads the set as it
        // did before identities, so it never learns it is wiped.
        if !assignment.member_storage_ids.is_empty() && level < MEMBER_STORAGE_LEVEL {
            assignment.member_storage_ids.clear();
        }
        // Dropped the same way: placement then reads the shard as it did
        // before learners, and a wiped copy still refuses to lead itself.
        if !assignment.learners.is_empty() && level < LEARNER_LEVEL {
            assignment.learners.clear();
        }
        // Store-owned: the apply decides it, and a value copied from the
        // assignment being replaced would only raise the entry's level.
        assignment.previous_generation = None;
        assignment.readmitted.clear();
        assignment.placed = None;
        assignment.switch = None;
        assignment.raft_copy_ids.clear();
        assignment.raft_target = None;
        assignment.raft_target_counter = 0;
        assignment.raft_floor = None;
        assignment.raft_formed = None;
        assignment.raft_voters = None;
        assignment.raft_ordered = None;
        assignment.raft_leader = None;
    }

    /// Whether `report` shows caught up a learner the local assignment holds
    /// no [`crate::model::Readmitted`] entry for.
    async fn may_readmit(&self, report: &ReplicaReport) -> bool {
        let Ok(local) = self.local() else {
            return false;
        };
        let Ok(assignment) = local.get_shard_assignment(&report.key).await else {
            return false;
        };
        assignment
            .learners
            .iter()
            .filter(|node| report.caught_up.contains(*node))
            .any(|node| {
                !assignment.readmitted.iter().any(|held| {
                    held.node == *node
                        && assignment.member_storage_ids.get(node) == Some(&held.storage_id)
                })
            })
    }

    /// Whether the fleet has finalized `joint_fence`.
    async fn joint_fence(&self) -> StoreResult<bool> {
        Ok(self
            .local()?
            .enabled_fleet_features()
            .await?
            .contains(felix_common::fleet::JOINT_FENCE.name()))
    }

    /// Whether a delete takes the deleted resources' shard assignments and
    /// replica reports. Only once every member applies the delete that way;
    /// before then the entry leaves them, on every member, as older members
    /// do. A recreated name may then pick up the leftovers until the group
    /// reaches the level.
    #[cfg(test)]
    async fn deletes_take_shards(&self) -> bool {
        self.group_level().await.is_ok_and(Self::takes_shards_at)
    }

    /// [`Self::deletes_take_shards`] at a level already read.
    fn takes_shards_at(level: u16) -> bool {
        let needs = MetaCommand::DeleteTenant {
            tenant_id: String::new(),
            take_shards: true,
            incarnations: false,
            unassign: false,
            names: false,
            fence: false,
        }
        .version();
        level >= needs
    }

    /// Whether creates and deletes are proposed as level-14 entries, which
    /// decide incarnations and tombstones from their own fields. Not before
    /// every member applies them: a member at 13 would decide its own way
    /// from the finalizes, and its copy would drift. A create then always
    /// carries a proposal, so one proposing nothing still gets an incarnation
    /// after the finalize.
    fn decides_at(level: u16) -> bool {
        level >= CACHE_INCARNATION_LEVEL
    }

    /// [`Self::decides_at`] for an entry creating `caches`. A cache proposal
    /// is a level-14 field, so an entry carrying one always decides from it,
    /// and the level gate refuses it below 14 rather than sending it as an
    /// older entry that would store the cache at 0.
    fn caches_decide_at(level: u16, caches: &[Cache]) -> bool {
        Self::decides_at(level) || caches.iter().any(|cache| cache.incarnation != 0)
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

    /// Propose a switch command. Refused below [`SWITCH_LEVEL`], before it
    /// reaches the log: a member that could not apply it would keep a
    /// hybrid shard where the others hold a sealed or switched one.
    async fn propose_switch(&self, command: MetaCommand) -> StoreResult<AssignmentWrite> {
        debug_assert_eq!(command.version(), SWITCH_LEVEL);
        match self.propose(command).await? {
            MetaResponse::Assignment { assignment } => Ok(AssignmentWrite::Written(assignment)),
            MetaResponse::StaleAssignment { current_generation } => Ok(AssignmentWrite::Stale {
                current: current_generation,
            }),
            _ => Err(unexpected_shape("assignment")),
        }
    }

    async fn propose_for_keys(&self, command: MetaCommand) -> StoreResult<TenantSigningKeys> {
        match self.propose(command).await? {
            MetaResponse::SigningKeys { keys } => Ok(keys),
            _ => Err(unexpected_shape("signing keys")),
        }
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

#[async_trait]
impl ControlPlaneStore for RaftStore {
    async fn list_tenants(&self) -> StoreResult<Vec<Tenant>> {
        self.local()?.list_tenants().await
    }

    async fn list_tenants_page(&self, page: PageRequest<String>) -> StoreResult<Page<Tenant>> {
        self.local()?.list_tenants_page(page).await
    }

    async fn create_tenant(&self, tenant: Tenant) -> StoreResult<Tenant> {
        match self.propose(MetaCommand::CreateTenant { tenant }).await? {
            MetaResponse::Tenant { tenant } => Ok(tenant),
            _ => Err(unexpected_shape("tenant")),
        }
    }

    async fn delete_tenant(&self, tenant_id: &str) -> StoreResult<()> {
        let level = self.group_level().await?;
        self.propose_at(
            level,
            MetaCommand::DeleteTenant {
                tenant_id: tenant_id.to_string(),
                take_shards: Self::takes_shards_at(level),
                incarnations: Self::decides_at(level),
                unassign: level >= SHARD_RENEWAL_LEVEL,
                names: level >= DELETED_NAMES_LEVEL,
                fence: level >= STREAM_FENCE_LEVEL,
            },
        )
        .await
        .map(|_| ())
    }

    async fn tenant_snapshot(&self) -> StoreResult<Snapshot<Tenant>> {
        self.local()?.tenant_snapshot().await
    }

    async fn tenant_changes(&self, since: u64) -> StoreResult<ChangeSet<TenantChange>> {
        self.local()?.tenant_changes(since).await
    }

    async fn list_namespaces(&self, tenant_id: &str) -> StoreResult<Vec<Namespace>> {
        self.local()?.list_namespaces(tenant_id).await
    }

    async fn list_namespaces_page(
        &self,
        tenant_id: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Namespace>> {
        self.local()?.list_namespaces_page(tenant_id, page).await
    }

    async fn create_namespace(&self, namespace: Namespace) -> StoreResult<Namespace> {
        match self
            .propose(MetaCommand::CreateNamespace { namespace })
            .await?
        {
            MetaResponse::Namespace { namespace } => Ok(namespace),
            _ => Err(unexpected_shape("namespace")),
        }
    }

    async fn delete_namespace(&self, key: &NamespaceKey) -> StoreResult<()> {
        let level = self.group_level().await?;
        self.propose_at(
            level,
            MetaCommand::DeleteNamespace {
                key: key.clone(),
                take_shards: Self::takes_shards_at(level),
                incarnations: Self::decides_at(level),
                unassign: level >= SHARD_RENEWAL_LEVEL,
                names: level >= DELETED_NAMES_LEVEL,
                fence: level >= STREAM_FENCE_LEVEL,
            },
        )
        .await
        .map(|_| ())
    }

    async fn namespace_snapshot(&self) -> StoreResult<Snapshot<Namespace>> {
        self.local()?.namespace_snapshot().await
    }

    async fn namespace_changes(&self, since: u64) -> StoreResult<ChangeSet<NamespaceChange>> {
        self.local()?.namespace_changes(since).await
    }

    async fn list_streams(&self, tenant_id: &str, namespace: &str) -> StoreResult<Vec<Stream>> {
        self.local()?.list_streams(tenant_id, namespace).await
    }

    async fn list_streams_page(
        &self,
        tenant_id: &str,
        namespace: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Stream>> {
        self.local()?
            .list_streams_page(tenant_id, namespace, page)
            .await
    }

    async fn get_stream(&self, key: &StreamKey) -> StoreResult<Stream> {
        self.local()?.get_stream(key).await
    }

    async fn create_stream(&self, mut stream: Stream) -> StoreResult<Stream> {
        let level = self.group_level().await?;
        Self::require_mount_level(level, stream.mount.is_some())?;
        let needs_identity = self.needs_identity(level).await?;
        let incarnations = Self::decides_at(level);
        if incarnations && stream.incarnation == 0 {
            stream.incarnation = crate::model::proposed_incarnation();
        }
        match self
            .propose_at(
                level,
                MetaCommand::CreateStream {
                    stream,
                    incarnations,
                    names: level >= DELETED_NAMES_LEVEL,
                    needs_identity,
                },
            )
            .await?
        {
            MetaResponse::Stream { stream } => Ok(stream),
            _ => Err(unexpected_shape("stream")),
        }
    }

    async fn patch_stream(
        &self,
        key: &StreamKey,
        patch: StreamPatchRequest,
    ) -> StoreResult<Stream> {
        // Only where it can matter, so other patches stay at level 0.
        let level = self.group_level().await?;
        Self::require_mount_level(level, patch.mount.is_some())?;
        let fence =
            (patch.consistency.is_some() || patch.durable.is_some()) && level >= PATCH_FENCE_LEVEL;
        match self
            .propose_at(
                level,
                MetaCommand::PatchStream {
                    key: key.clone(),
                    patch,
                    fence,
                },
            )
            .await?
        {
            MetaResponse::Stream { stream } => Ok(stream),
            _ => Err(unexpected_shape("stream")),
        }
    }

    async fn delete_stream(&self, key: &StreamKey) -> StoreResult<()> {
        let level = self.group_level().await?;
        self.propose_at(
            level,
            MetaCommand::DeleteStream {
                key: key.clone(),
                take_reports: Self::takes_shards_at(level),
                incarnations: Self::decides_at(level),
                unassign: level >= SHARD_RENEWAL_LEVEL,
                names: level >= DELETED_NAMES_LEVEL,
                fence: level >= STREAM_FENCE_LEVEL,
            },
        )
        .await
        .map(|_| ())
    }

    async fn stream_snapshot(&self) -> StoreResult<Snapshot<Stream>> {
        self.local()?.stream_snapshot().await
    }

    async fn stream_delete_fences(&self) -> StoreResult<Vec<crate::model::StreamDeleteFence>> {
        self.local()?.stream_delete_fences().await
    }

    async fn record_stream_stopped(
        &self,
        node_id: &str,
        key: &StreamKey,
        incarnation: u64,
    ) -> StoreResult<bool> {
        let command = MetaCommand::RecordStreamStopped {
            node_id: node_id.to_string(),
            key: key.clone(),
            incarnation,
        };
        match self.propose(command).await? {
            MetaResponse::StreamStopped { fenced } => Ok(fenced),
            _ => Err(unexpected_shape("stream stopped")),
        }
    }

    async fn stream_tombstones(&self) -> StoreResult<Vec<crate::model::StreamTombstone>> {
        self.local()?.stream_tombstones().await
    }

    async fn stream_changes(&self, since: u64) -> StoreResult<ChangeSet<StreamChange>> {
        self.local()?.stream_changes(since).await
    }

    async fn list_caches(&self, tenant_id: &str, namespace: &str) -> StoreResult<Vec<Cache>> {
        self.local()?.list_caches(tenant_id, namespace).await
    }

    async fn list_caches_page(
        &self,
        tenant_id: &str,
        namespace: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Cache>> {
        self.local()?
            .list_caches_page(tenant_id, namespace, page)
            .await
    }

    async fn get_cache(&self, key: &CacheKey) -> StoreResult<Cache> {
        self.local()?.get_cache(key).await
    }

    async fn create_cache(&self, mut cache: Cache) -> StoreResult<Cache> {
        let level = self.group_level().await?;
        let needs_identity = self.needs_identity(level).await?;
        let incarnations = Self::caches_decide_at(level, std::slice::from_ref(&cache));
        if incarnations && cache.incarnation == 0 {
            cache.incarnation = crate::model::proposed_incarnation();
        }
        match self
            .propose_at(
                level,
                MetaCommand::CreateCache {
                    cache,
                    incarnations,
                    names: level >= DELETED_NAMES_LEVEL,
                    needs_identity,
                },
            )
            .await?
        {
            MetaResponse::Cache { cache } => Ok(cache),
            _ => Err(unexpected_shape("cache")),
        }
    }

    async fn patch_cache(&self, key: &CacheKey, patch: CachePatchRequest) -> StoreResult<Cache> {
        match self
            .propose(MetaCommand::PatchCache {
                key: key.clone(),
                patch,
            })
            .await?
        {
            MetaResponse::Cache { cache } => Ok(cache),
            _ => Err(unexpected_shape("cache")),
        }
    }

    async fn delete_cache(&self, key: &CacheKey) -> StoreResult<()> {
        let level = self.group_level().await?;
        self.propose_at(
            level,
            MetaCommand::DeleteCache {
                key: key.clone(),
                take_reports: Self::takes_shards_at(level),
                incarnations: Self::decides_at(level),
                unassign: level >= SHARD_RENEWAL_LEVEL,
                names: level >= DELETED_NAMES_LEVEL,
            },
        )
        .await
        .map(|_| ())
    }

    async fn cache_snapshot(&self) -> StoreResult<Snapshot<Cache>> {
        self.local()?.cache_snapshot().await
    }

    async fn cache_tombstones(&self) -> StoreResult<Vec<crate::model::CacheTombstone>> {
        self.local()?.cache_tombstones().await
    }

    async fn deleted_stream_names(&self) -> StoreResult<Vec<StreamKey>> {
        self.local()?.deleted_stream_names().await
    }

    async fn deleted_cache_names(&self) -> StoreResult<Vec<CacheKey>> {
        self.local()?.deleted_cache_names().await
    }

    async fn cache_changes(&self, since: u64) -> StoreResult<ChangeSet<CacheChange>> {
        self.local()?.cache_changes(since).await
    }

    async fn create_resources(
        &self,
        streams: Vec<Stream>,
        caches: Vec<Cache>,
    ) -> StoreResult<(Vec<Stream>, Vec<Cache>)> {
        let level = self.group_level().await?;
        Self::require_mount_level(level, streams.iter().any(|s| s.mount.is_some()))?;
        let needs_identity = self.needs_identity(level).await?;
        let incarnations = Self::caches_decide_at(level, &caches);
        let (mut streams, mut caches) = (streams, caches);
        if incarnations {
            for stream in streams.iter_mut().filter(|s| s.incarnation == 0) {
                stream.incarnation = crate::model::proposed_incarnation();
            }
            for cache in caches.iter_mut().filter(|c| c.incarnation == 0) {
                cache.incarnation = crate::model::proposed_incarnation();
            }
        }
        // Before a finalize, everything in the batch is stored at 0, and the
        // answer leaves out what has none.
        let at_zero = |caches: Vec<Cache>| {
            caches
                .into_iter()
                .map(|cache| Cache {
                    incarnation: 0,
                    ..cache
                })
                .collect::<Vec<_>>()
        };
        match self
            .propose_at(
                level,
                MetaCommand::CreateResources {
                    streams: streams.clone(),
                    caches: caches.clone(),
                    incarnations,
                    names: level >= DELETED_NAMES_LEVEL,
                    needs_identity,
                },
            )
            .await?
        {
            MetaResponse::Resources { streams, caches } => Ok((streams, caches)),
            MetaResponse::Streams { streams } => Ok((streams, at_zero(caches))),
            MetaResponse::Unit => Ok((
                streams
                    .into_iter()
                    .map(|stream| Stream {
                        incarnation: 0,
                        ..stream
                    })
                    .collect(),
                at_zero(caches),
            )),
            _ => Err(unexpected_shape("streams")),
        }
    }

    async fn takes_incarnation_proposals(&self) -> bool {
        self.handle.cluster_version().await >= INCARNATION_LEVEL
    }

    async fn takes_cache_incarnation_proposals(&self) -> bool {
        self.handle.cluster_version().await >= CACHE_INCARNATION_LEVEL
    }

    /// An unknown member counts at 0, so one that never answered holds this
    /// at no.
    async fn every_member_current(&self) -> bool {
        self.handle.cluster_version().await >= command::METADATA_VERSION
    }

    async fn create_resources_ready(&self) -> StoreResult<bool> {
        let needs = MetaCommand::CreateResources {
            streams: Vec::new(),
            caches: Vec::new(),
            incarnations: false,
            names: false,
            needs_identity: false,
        }
        .version();
        Ok(self.group_level().await? >= needs)
    }

    async fn register_node(&self, node: Node) -> StoreResult<Node> {
        self.register_node_in_fleet(node)
            .await
            .map(|(node, _)| node)
    }

    /// Answered from the entry's own apply, so the enabled set is current
    /// even when this member's copy lags.
    ///
    /// Until every member can apply `RegisterNodeInFleet` the node is
    /// registered without its features or zone, as an older member would
    /// store it.
    /// Nothing can be enabled before then either, since finalizing is the
    /// same level. It reports them again when it next registers.
    async fn register_node_in_fleet(
        &self,
        mut node: Node,
    ) -> StoreResult<(Node, std::collections::BTreeSet<String>)> {
        // Stored without it, the node reads as one that sent none, which
        // placement cannot check a report against. Dropped first: the level
        // below is measured with it gone.
        if node.status.storage_id.is_some() && self.group_level().await? < STORAGE_IDENTITY_LEVEL {
            node.status.storage_id = None;
        }
        let command = MetaCommand::RegisterNodeInFleet { node: node.clone() };
        if self.handle.cluster_version().await >= command.version() {
            return match self.propose(command).await? {
                MetaResponse::RegisteredNode { node, fleet } => Ok((node, fleet)),
                _ => Err(unexpected_shape("registered node")),
            };
        }
        if !node.status.features.is_empty() || node.spec.zone.is_some() {
            tracing::info!(
                node_id = %node.node_id,
                "registering without fleet features or zone until every control-plane member supports them",
            );
            node.status.features.clear();
            node.spec.zone = None;
        }
        match self.propose(MetaCommand::RegisterNode { node }).await? {
            MetaResponse::Node { node } => Ok((node, Default::default())),
            _ => Err(unexpected_shape("node")),
        }
    }

    async fn enabled_fleet_features(&self) -> StoreResult<std::collections::BTreeSet<String>> {
        self.local()?.enabled_fleet_features().await
    }

    async fn declare_node_dead(&self, node_id: &str) -> StoreResult<crate::model::DeclaredDead> {
        if self
            .handle
            .cluster_version_if_known()
            .await
            .is_none_or(|level| level < DECLARE_DEAD_LEVEL)
        {
            return Err(StoreError::Conflict(format!(
                "a control-plane member is below metadata version {DECLARE_DEAD_LEVEL}"
            )));
        }
        match self
            .propose(MetaCommand::DeclareNodeDead {
                node_id: node_id.to_string(),
            })
            .await?
        {
            MetaResponse::DeclaredDead { declared } => Ok(declared),
            _ => Err(unexpected_shape("declared dead")),
        }
    }

    async fn declared_dead(&self) -> StoreResult<Vec<crate::model::DeclaredDead>> {
        self.local()?.declared_dead().await
    }

    async fn start_reformed_epoch(
        &self,
        key: &ShardKey,
        start: crate::model::ReformEpochStart,
    ) -> StoreResult<ShardAssignment> {
        if self
            .handle
            .cluster_version_if_known()
            .await
            .is_none_or(|level| level < REFORM_EPOCH_LEVEL)
        {
            return Err(StoreError::Conflict(format!(
                "a control-plane member is below metadata version {REFORM_EPOCH_LEVEL}"
            )));
        }
        match self
            .propose(MetaCommand::StartReformedEpoch {
                key: key.clone(),
                start,
            })
            .await?
        {
            MetaResponse::Assignment { assignment } => Ok(assignment),
            _ => Err(unexpected_shape("assignment")),
        }
    }

    async fn start_alone_epoch(
        &self,
        key: &ShardKey,
        node_id: &str,
        start: crate::model::ReformEpochStart,
    ) -> StoreResult<ShardAssignment> {
        if self
            .handle
            .cluster_version_if_known()
            .await
            .is_none_or(|level| level < REFORM_ALONE_LEVEL)
        {
            return Err(StoreError::Conflict(format!(
                "a control-plane member is below metadata version {REFORM_ALONE_LEVEL}"
            )));
        }
        match self
            .propose(MetaCommand::StartAloneEpoch {
                key: key.clone(),
                node_id: node_id.to_string(),
                start,
            })
            .await?
        {
            MetaResponse::Assignment { assignment } => Ok(assignment),
            _ => Err(unexpected_shape("assignment")),
        }
    }

    async fn abandon_raft_epoch(
        &self,
        key: &ShardKey,
        start: crate::model::AbandonEpochStart,
    ) -> StoreResult<ShardAssignment> {
        if self
            .handle
            .cluster_version_if_known()
            .await
            .is_none_or(|level| level < ABANDON_EPOCH_LEVEL)
        {
            return Err(StoreError::Conflict(format!(
                "a control-plane member is below metadata version {ABANDON_EPOCH_LEVEL}"
            )));
        }
        match self
            .propose(MetaCommand::AbandonRaftEpoch {
                key: key.clone(),
                start,
            })
            .await?
        {
            MetaResponse::Assignment { assignment } => Ok(assignment),
            _ => Err(unexpected_shape("assignment")),
        }
    }

    async fn record_audit(&self, entries: Vec<crate::audit::AuditEntry>) -> StoreResult<bool> {
        if self
            .handle
            .cluster_version_if_known()
            .await
            .is_none_or(|level| level < AUDIT_LEVEL)
        {
            return Ok(false);
        }
        match self.propose(MetaCommand::RecordAudit { entries }).await? {
            MetaResponse::Unit => Ok(true),
            _ => Err(unexpected_shape("audit record")),
        }
    }

    async fn audit_records(
        &self,
        after: u64,
        limit: usize,
    ) -> StoreResult<crate::audit::AuditPage> {
        self.local()?.audit_records(after, limit).await
    }

    async fn reform(
        &self,
        request: crate::store::reform::ReformRequest,
    ) -> StoreResult<crate::store::reform::ReformReply> {
        // Plans live on the leader, so every member's brokers reach them.
        // A leader without this request has no plans to read: say so rather
        // than plan on a member the brokers may never poll.
        match self.ask_leader(LeaderRequest::Reform { request }).await? {
            Some(MetaResponse::Reform { reply }) => Ok(reply),
            Some(_) => Err(unexpected_shape("re-form reply")),
            None => Err(StoreError::Conflict(
                "the metadata Raft leader does not serve re-form plans yet".to_string(),
            )),
        }
    }

    async fn finalize_fleet_feature(
        &self,
        feature: &str,
    ) -> StoreResult<std::collections::BTreeSet<String>> {
        let command = MetaCommand::FinalizeFleetFeature {
            feature: feature.to_string(),
            // Set by `settle_for_level`, at the level the entry is gated on.
            hold_unformed: false,
            hold_formed: false,
            keep_counter: false,
        };
        if self.handle.cluster_version().await < command.version() {
            return Err(StoreError::Conflict(
                "cannot finalize a fleet feature until every control-plane member runs a release that supports it"
                    .to_string(),
            ));
        }
        match self.propose(command).await? {
            MetaResponse::FleetFeatures { enabled } => Ok(enabled),
            _ => Err(unexpected_shape("fleet features")),
        }
    }

    /// On the leader, with the latest heartbeat it has seen; elsewhere, as
    /// last checkpointed into the log.
    async fn get_node(&self, node_id: &str) -> StoreResult<Node> {
        self.local()?
            .get_node(node_id)
            .await
            .map(|node| self.soft.overlay(node))
    }

    async fn list_nodes(&self) -> StoreResult<Vec<Node>> {
        Ok(self
            .local()?
            .list_nodes()
            .await?
            .into_iter()
            .map(|node| self.soft.overlay(node))
            .collect())
    }

    /// With the leader's latest heartbeats, as [`Self::list_nodes`].
    async fn list_nodes_page(&self, page: PageRequest<String>) -> StoreResult<Page<Node>> {
        let page = self.local()?.list_nodes_page(page).await?;
        Ok(Page {
            items: page
                .items
                .into_iter()
                .map(|node| self.soft.overlay(node))
                .collect(),
            more: page.more,
        })
    }

    async fn patch_node(&self, node_id: &str, patch: NodePatchRequest) -> StoreResult<Node> {
        match self
            .propose(MetaCommand::PatchNode {
                node_id: node_id.to_string(),
                patch,
            })
            .await?
        {
            MetaResponse::Node { node } => Ok(node),
            _ => Err(unexpected_shape("node")),
        }
    }

    async fn delete_node(&self, node_id: &str) -> StoreResult<()> {
        // `settle_for_level` adds `forget_reports` once the group can apply it.
        self.propose(MetaCommand::DeleteNode {
            node_id: node_id.to_string(),
            forget_reports: false,
        })
        .await
        .map(|_| ())
    }

    /// Soft state on the leader, not a log entry; `at_millis` is ignored in
    /// favour of the leader's clock.
    async fn record_node_heartbeat(
        &self,
        node_id: &str,
        incarnation: u64,
        at_millis: u64,
    ) -> StoreResult<Node> {
        match self
            .ask_leader(LeaderRequest::Heartbeat {
                node_id: node_id.to_string(),
                incarnation,
            })
            .await?
        {
            Some(MetaResponse::Node { node }) => return Ok(node),
            Some(_) => return Err(unexpected_shape("node")),
            None => {}
        }
        match self
            .propose(MetaCommand::RecordNodeHeartbeat {
                node_id: node_id.to_string(),
                incarnation,
                at_millis,
            })
            .await?
        {
            MetaResponse::Node { node } => Ok(node),
            _ => Err(unexpected_shape("node")),
        }
    }

    /// Nothing to do: the leader ages heartbeats on its monotonic clock and
    /// does not trust a stamp that lies in the future (see `soft_state`), and
    /// rewriting the log's copies would cost an entry for a display value.
    async fn clamp_future_heartbeats(&self, _now_millis: u64) -> StoreResult<u64> {
        Ok(0)
    }

    /// Judged by the leader from what it has heard since it began leading;
    /// see `soft_state`.
    async fn expire_stale_nodes(&self, expiry_before_millis: u64) -> StoreResult<Vec<Node>> {
        match self
            .ask_leader(LeaderRequest::ExpireStaleNodes {
                expiry_before_millis,
            })
            .await?
        {
            Some(MetaResponse::Nodes { nodes }) => return Ok(nodes),
            Some(_) => return Err(unexpected_shape("nodes")),
            None => {}
        }
        match self
            .propose(MetaCommand::ExpireStaleNodes {
                expiry_before_millis,
            })
            .await?
        {
            MetaResponse::Nodes { nodes } => Ok(nodes),
            _ => Err(unexpected_shape("nodes")),
        }
    }

    async fn set_node_lifecycle(
        &self,
        node_id: &str,
        lifecycle: NodeLifecycle,
    ) -> StoreResult<Option<Node>> {
        match self
            .propose(MetaCommand::SetNodeLifecycle {
                node_id: node_id.to_string(),
                lifecycle,
            })
            .await?
        {
            MetaResponse::MaybeNode { node } => Ok(node),
            _ => Err(unexpected_shape("node")),
        }
    }

    async fn node_snapshot(&self) -> StoreResult<Snapshot<Node>> {
        self.local()?.node_snapshot().await
    }

    async fn node_changes(&self, since: u64) -> StoreResult<ChangeSet<NodeChange>> {
        self.local()?.node_changes(since).await
    }

    async fn put_shard_assignment(
        &self,
        mut assignment: ShardAssignment,
    ) -> StoreResult<ShardAssignment> {
        let level = self.group_level().await?;
        Self::drop_unstorable_fence_ids(level, &mut assignment);
        match self
            .propose_at(
                level,
                MetaCommand::PutShardAssignment {
                    assignment,
                    seq_generation: level >= SHARD_RENEWAL_LEVEL,
                    start_placed: level >= PLACED_LEVEL,
                    hold_unformed: level >= FIRST_FORM_LEVEL,
                    keep_counter: level >= TARGET_COUNTER_LEVEL,
                },
            )
            .await?
        {
            MetaResponse::Assignment { assignment } => Ok(assignment),
            _ => Err(unexpected_shape("assignment")),
        }
    }

    async fn put_shard_assignment_at_least(
        &self,
        mut assignment: ShardAssignment,
        expected_generation: Option<u64>,
        fence: u64,
        at_least: u64,
    ) -> StoreResult<AssignmentWrite> {
        // A pending set is never dropped, unlike the fence ids: without it a
        // cut-over takes the new set at once. Its level refuses the write
        // below 21 instead.
        let level = self.group_level().await?;
        Self::drop_unstorable_fence_ids(level, &mut assignment);
        let joint_fence = at_least > 0 && self.joint_fence().await?;
        let at_least = honoured_at_least(at_least, level, joint_fence);
        match self
            .propose_at(
                level,
                MetaCommand::PutShardAssignmentFenced {
                    assignment,
                    expected_generation,
                    fence,
                    seq_generation: level >= SHARD_RENEWAL_LEVEL,
                    at_least,
                    // Only a floor can skip generations; other writes keep
                    // the level they had.
                    record_previous: at_least > 0 && level >= PREVIOUS_GENERATION_LEVEL,
                    // Only a write that can be a first assignment starts the
                    // record; every later write grows it whatever its level,
                    // since only a member that applied the start holds one.
                    start_placed: expected_generation.is_none() && level >= PLACED_LEVEL,
                    hold_unformed: level >= FIRST_FORM_LEVEL,
                    keep_counter: level >= TARGET_COUNTER_LEVEL,
                },
            )
            .await?
        {
            MetaResponse::Assignment { assignment } => Ok(AssignmentWrite::Written(assignment)),
            MetaResponse::StaleAssignment { current_generation } => Ok(AssignmentWrite::Stale {
                current: current_generation,
            }),
            MetaResponse::FencedAssignment { token } => Ok(AssignmentWrite::Fenced { token }),
            _ => Err(unexpected_shape("assignment")),
        }
    }

    async fn adopt_elected_leader(
        &self,
        key: &ShardKey,
        expected_generation: u64,
        elected: crate::model::ElectedLeader,
    ) -> StoreResult<AssignmentWrite> {
        // Refused below level 21, before it reaches the log: the generation
        // stays the one every member holds, and the election is not adopted.
        // Below 26 every member applies the older form, which takes only the
        // generation of a leader elected on another set, and below 27 it
        // still does for the shard's own leader.
        let level = self.group_level().await?;
        match self
            .propose_at(
                level,
                MetaCommand::AdoptElectedLeader {
                    key: key.clone(),
                    expected_generation,
                    elected,
                    elected_set: level >= ELECTED_SET_LEVEL,
                    own_leader_set: level >= OWN_LEADER_SET_LEVEL,
                    hold_unformed: level >= FIRST_FORM_LEVEL,
                    keep_counter: level >= TARGET_COUNTER_LEVEL,
                },
            )
            .await?
        {
            MetaResponse::Assignment { assignment } => Ok(AssignmentWrite::Written(assignment)),
            MetaResponse::StaleAssignment { current_generation } => Ok(AssignmentWrite::Stale {
                current: current_generation,
            }),
            _ => Err(unexpected_shape("assignment")),
        }
    }

    async fn seal_shard(
        &self,
        key: &ShardKey,
        expected_generation: u64,
    ) -> StoreResult<AssignmentWrite> {
        self.propose_switch(MetaCommand::SealShard {
            key: key.clone(),
            expected_generation,
        })
        .await
    }

    async fn accept_seal_report(
        &self,
        key: &ShardKey,
        report: crate::model::SealReport,
        sealer: &str,
    ) -> StoreResult<AssignmentWrite> {
        self.propose_switch(MetaCommand::AcceptSealReport {
            key: key.clone(),
            report,
            sealer: sealer.to_string(),
            keep_ordered: false,
        })
        .await
    }

    /// `propose` already refuses the entry below the group's level. This
    /// also refuses it while some member's level is unknown, rather than
    /// counting it at the join floor. The apply decides the rest against
    /// the record it lands on.
    async fn record_raft_copy_id(
        &self,
        key: &ShardKey,
        node_id: &str,
        node_registered_at_millis: u64,
        node_incarnation: u64,
        copy_id: u64,
        shard_incarnation: Option<u64>,
        group_epoch: Option<u64>,
    ) -> StoreResult<bool> {
        // Epoch 0 is what an entry without one reports, so a broker that
        // sends it still records against a group below 47.
        let group_epoch = group_epoch.filter(|&epoch| epoch != 0);
        let needs = if group_epoch.is_some() {
            REFORM_RECORD_LEVEL
        } else if shard_incarnation.is_some() {
            RAFT_NATIVE_LEVEL
        } else {
            RAFT_TARGET_LEVEL
        };
        if self
            .handle
            .cluster_version_if_known()
            .await
            .is_none_or(|level| level < needs)
        {
            return Err(StoreError::Conflict(format!(
                "a control-plane member is below metadata version {needs}"
            )));
        }
        match self
            .propose(MetaCommand::RecordRaftCopyId {
                key: key.clone(),
                node_id: node_id.to_string(),
                node_registered_at_millis,
                node_incarnation,
                copy_id,
                keep_ordered: false,
                shard_incarnation,
                // Set by `settle_for_level`, at the level the entry is gated on.
                hold_target: false,
                group_epoch,
                keep_seed: false,
            })
            .await?
        {
            MetaResponse::Count { count } => Ok(count > 0),
            _ => Err(unexpected_shape("count")),
        }
    }

    /// Refused, like a copy id, while any member's level is unknown or
    /// below 38. The apply decides each entry against its record.
    async fn record_raft_floors(
        &self,
        node_id: &str,
        floors: Vec<crate::model::RaftFloorReport>,
    ) -> StoreResult<u32> {
        if floors.is_empty() {
            return Ok(0);
        }
        let level = self.handle.cluster_version_if_known().await;
        let Some(level) = level.filter(|level| *level >= RAFT_FLOOR_LEVEL) else {
            return Err(StoreError::Conflict(format!(
                "a control-plane member is below metadata version {RAFT_FLOOR_LEVEL}"
            )));
        };
        // A member below the level would refuse the whole entry.
        let mut floors = floors;
        if level < FORMED_SET_LEVEL {
            for floor in &mut floors {
                floor.voters = None;
            }
        }
        match self
            .propose(MetaCommand::RecordRaftFloors {
                node_id: node_id.to_string(),
                floors,
                mark_formed: level >= FIRST_FORM_LEVEL,
                vouched_voters: level >= VOUCHED_VOTERS_LEVEL,
                note_leader: level >= RAFT_LEADER_LEVEL,
            })
            .await?
        {
            MetaResponse::Count { count } => {
                Ok(u32::try_from(count).map_err(|_| unexpected_shape("count"))?)
            }
            _ => Err(unexpected_shape("count")),
        }
    }

    async fn give_up_seal(
        &self,
        key: &ShardKey,
        generation: u64,
        sealer: &str,
    ) -> StoreResult<AssignmentWrite> {
        self.propose_switch(MetaCommand::GiveUpSeal {
            key: key.clone(),
            generation,
            sealer: sealer.to_string(),
        })
        .await
    }

    async fn get_shard_assignment(&self, key: &ShardKey) -> StoreResult<ShardAssignment> {
        self.local()?.get_shard_assignment(key).await
    }

    /// Read on the leader after a read-index. Never from local state: the
    /// caller asked for a confirmed read because this member's may lag.
    async fn confirmed_shard_assignment(
        &self,
        key: &ShardKey,
    ) -> StoreResult<crate::store::ConfirmedAssignment> {
        let asked = self
            .ask_leader(LeaderRequest::ShardAssignment { key: key.clone() })
            .await;
        match asked {
            Ok(Some(MetaResponse::Assignment { assignment })) => {
                Ok(crate::store::ConfirmedAssignment::Assigned(assignment))
            }
            Ok(Some(_)) => Err(unexpected_shape("assignment")),
            Ok(None) => Ok(crate::store::ConfirmedAssignment::NotServed),
            Err(err) => crate::store::ConfirmedAssignment::from_read(Err(err)),
        }
    }

    async fn confirmed_shard_assignments(
        &self,
        keys: &[ShardKey],
    ) -> StoreResult<Vec<crate::store::ConfirmedAssignment>> {
        let asked = self
            .ask_leader(LeaderRequest::ShardAssignments {
                keys: keys.to_vec(),
            })
            .await?;
        match asked {
            Some(MetaResponse::Assignments { assignments }) if assignments.len() == keys.len() => {
                Ok(assignments
                    .into_iter()
                    .map(|assignment| match assignment {
                        Some(assignment) => crate::store::ConfirmedAssignment::Assigned(assignment),
                        None => crate::store::ConfirmedAssignment::Unassigned,
                    })
                    .collect())
            }
            Some(_) => Err(unexpected_shape("assignments")),
            // A leader that predates the batch: one read each.
            None => {
                let mut confirmed = Vec::with_capacity(keys.len());
                for key in keys {
                    confirmed.push(self.confirmed_shard_assignment(key).await?);
                }
                Ok(confirmed)
            }
        }
    }

    async fn confirmed_shard_assignment_head(&self) -> StoreResult<Option<u64>> {
        match self.ask_leader(LeaderRequest::ShardAssignmentHead).await? {
            Some(MetaResponse::AssignmentHead { next_seq }) => Ok(Some(next_seq)),
            Some(_) => Err(unexpected_shape("assignment head")),
            None => Ok(None),
        }
    }

    async fn list_shard_assignments(&self) -> StoreResult<Vec<ShardAssignment>> {
        self.local()?.list_shard_assignments().await
    }

    async fn list_shard_assignments_page(
        &self,
        leader: Option<&str>,
        page: PageRequest<ShardKey>,
    ) -> StoreResult<Page<ShardAssignment>> {
        self.local()?
            .list_shard_assignments_page(leader, page)
            .await
    }

    async fn list_shard_assignments_for_node(
        &self,
        node_id: &str,
    ) -> StoreResult<Vec<ShardAssignment>> {
        self.local()?.list_shard_assignments_for_node(node_id).await
    }

    async fn delete_shard_assignment(&self, key: &ShardKey) -> StoreResult<()> {
        self.propose(MetaCommand::DeleteShardAssignment { key: key.clone() })
            .await
            .map(|_| ())
    }

    async fn shard_assignment_snapshot(&self) -> StoreResult<Snapshot<ShardAssignment>> {
        self.local()?.shard_assignment_snapshot().await
    }

    async fn first_shard_assignments(&self) -> StoreResult<Vec<(ShardKey, u64, u64)>> {
        self.local()?.first_shard_assignments().await
    }

    async fn previous_shard_assignments(&self) -> StoreResult<Vec<ShardAssignment>> {
        self.local()?.previous_shard_assignments().await
    }

    async fn shard_assignment_changes(
        &self,
        since: u64,
    ) -> StoreResult<ChangeSet<ShardAssignmentChange>> {
        self.local()?.shard_assignment_changes(since).await
    }

    async fn watch_shard_assignment_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        // Not `local()`: a member still replaying wakes its waiters as it
        // catches up, and their reads then answer.
        self.machine.store().watch_shard_assignment_changes().await
    }

    async fn record_replica_report_with(
        &self,
        report: ReplicaReport,
        leader: &str,
        readmits: bool,
    ) -> StoreResult<ReportWrite> {
        let mut report = report;
        let level = self.group_level().await?;
        // Without it the leader is replaced only on its storage identity, and
        // never reclaimed. Dropped first.
        if report.given_up && level < GIVEN_UP_LEVEL {
            report.given_up = false;
        }
        // Without them the report is read as before: from any leader, and a
        // follower without an identity across its restarts. Dropped first.
        if (report.leader.is_some() || !report.node_incarnations.is_empty())
            && level < REPORT_STAMP_LEVEL
        {
            report.leader = None;
            report.node_incarnations.clear();
        }
        // Without them every follower is judged by the report's age alone,
        // as before identities existed. Dropped first, like `by_round`.
        if !report.follower_storage.is_empty() && level < STORAGE_IDENTITY_LEVEL {
            report.follower_storage.clear();
        }
        // Without them a member its leader had not reached is named by none,
        // which refuses its fence answer, as before. Dropped first.
        if !report.inherited_storage.is_empty() && level < INHERITED_STORAGE_LEVEL {
            report.inherited_storage.clear();
        }
        // Without it the pending set stays pending, which is the safe side.
        // Dropped first.
        if report.joint_start_acked.is_some() && level < PENDING_SET_LEVEL {
            report.joint_start_acked = None;
        }
        // Without it a replaced copy is never re-admitted, which is the safe
        // side. Dropped first.
        if !report.holds_start.is_empty() && level < LEARNER_LEVEL {
            report.holds_start.clear();
        }
        // Without it the shard waits on the leader's silence, as before.
        if report.refused.is_some() && level < REFUSED_LEVEL {
            report.refused = None;
        }
        // Without it the leader is named one up, as before.
        if let Some(refused) = report.refused.as_mut()
            && refused.ballot != 0
            && level < REFUSED_BALLOT_LEVEL
        {
            refused.ballot = 0;
        }
        // The API's own check still stands for a group that cannot apply
        // the field.
        if report.stream_incarnation.is_some()
            && self.handle.cluster_version().await < INCARNATION_LEVEL
        {
            report.stream_incarnation = None;
        }
        // Without `by_round` placement waits the leader's lease out, which is
        // safe, so a group that cannot apply it records the rest. Dropped
        // first: the levels below are measured with it gone.
        let by_round_level = MetaCommand::RecordReplicaReport {
            report: ReplicaReport {
                halted: Default::default(),
                counter_offsets: Default::default(),
                ..report.clone()
            },
            leader: None,
            readmit: false,
        }
        .version();
        if report.by_round && self.handle.cluster_version().await < by_round_level {
            report.by_round = false;
            report.leader_incarnation = None;
        }
        // Halts and counter positions are advisory: a group with a member that
        // would drop them records the rest of the report, which placement
        // needs.
        let counters_level = MetaCommand::RecordReplicaReport {
            report: ReplicaReport {
                halted: Default::default(),
                ..report.clone()
            },
            leader: None,
            readmit: false,
        }
        .version();
        if !report.counter_offsets.is_empty()
            && self.handle.cluster_version().await < counters_level
        {
            report.counter_offsets.clear();
        }
        let halts_level = MetaCommand::RecordReplicaReport {
            report: report.clone(),
            leader: None,
            readmit: false,
        }
        .version();
        if !report.halted.is_empty() && self.handle.cluster_version().await < halts_level {
            report.halted.clear();
        }
        let mut command = MetaCommand::RecordReplicaReport {
            report,
            leader: Some(leader.to_string()),
            readmit: false,
        };
        // A member that predates the leadership check would apply the report
        // unchecked while the others refuse it. Until every member has it,
        // every member applies it unchecked.
        if self.handle.cluster_version().await < command.version()
            && let MetaCommand::RecordReplicaReport { leader, .. } = &mut command
        {
            *leader = None;
        }
        // Set last, so the levels above are measured without it, and only
        // when the local copy says the report may record something: the flag
        // raises the entry's level, and so the group's join floor. A lagging
        // copy only delays the record to a later report. Below the level
        // nothing is recorded, and a fence trusts a replaced copy only on
        // what the copy itself says.
        if let MetaCommand::RecordReplicaReport {
            report,
            leader: Some(_),
            readmit,
        } = &mut command
            && readmits
            && self.may_readmit(report).await
            && level >= READMITTED_LEVEL
        {
            *readmit = true;
        }
        match self.propose_at(level, command).await? {
            MetaResponse::Unit => Ok(ReportWrite::Stored),
            MetaResponse::StaleReport => Ok(ReportWrite::Stale),
            MetaResponse::NotLeaderReport => Ok(ReportWrite::NotLeader),
            _ => Err(unexpected_shape("unit")),
        }
    }

    async fn list_replica_reports(&self) -> StoreResult<Vec<ReplicaReport>> {
        self.local()?.list_replica_reports().await
    }

    async fn get_replica_report(&self, key: &ShardKey) -> StoreResult<Option<ReplicaReport>> {
        self.local()?.get_replica_report(key).await
    }

    async fn record_suspicion(&self, suspicion: crate::model::NodeSuspicion) -> StoreResult<()> {
        // `None` is a leader without soft state, which keeps none.
        self.ask_leader(LeaderRequest::Suspicion {
            node_id: suspicion.node_id,
            incarnation: suspicion.incarnation,
            suspects: suspicion.suspects,
        })
        .await
        .map(|_| ())
    }

    async fn list_suspicions(&self) -> StoreResult<Vec<crate::model::NodeSuspicion>> {
        Ok(self.soft.suspicions())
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
    ) -> StoreResult<crate::store::ImportOutcome> {
        let not_leader = || crate::store::ImportOutcome::NotLeader {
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
                Ok(crate::store::ImportOutcome::Imported)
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

    async fn root_sequence(
        &self,
        node_id: &str,
    ) -> StoreResult<Option<crate::model::RootSequence>> {
        self.local()?.root_sequence(node_id).await
    }

    /// One entry per heartbeat in which the sequence moved: what the local
    /// copy already holds is not proposed again. Below level 33 nothing is
    /// kept, and the broker's gate then has no control-plane copy, which
    /// holds rather than passes a root nothing else vouches for.
    async fn record_root_sequence(
        &self,
        node_id: &str,
        heard: crate::model::RootSequence,
    ) -> StoreResult<bool> {
        let held = self.local()?.root_sequence(node_id).await?;
        if !crate::model::RootSequence::moved_by(held.as_ref(), &heard) {
            return Ok(false);
        }
        let level = self.group_level().await?;
        if level < ROOT_SEQUENCE_LEVEL {
            if self.root_sequence_unkept.first_at(level) {
                tracing::warn!(
                    level,
                    needed = ROOT_SEQUENCE_LEVEL,
                    "the metadata group is below the level that keeps brokers' root \
                     sequences, so none is kept; a broker restarted with a Raft data root \
                     and no run witness holds its Raft members until the group is upgraded",
                );
            }
            return Ok(false);
        }
        match self
            .propose(MetaCommand::RecordRootSequence {
                node_id: node_id.to_string(),
                heard,
            })
            .await?
        {
            MetaResponse::Unit => Ok(true),
            _ => Err(unexpected_shape("unit")),
        }
    }

    async fn root_sequences(&self) -> StoreResult<Vec<(String, crate::model::RootSequence)>> {
        self.local()?.root_sequences().await
    }

    async fn placement_incarnation(&self) -> StoreResult<u64> {
        self.local()?.placement_incarnation().await
    }

    /// As `record_root_sequence`: proposed only when the local copy would
    /// keep it, and kept from level 35 on. The apply decides again against
    /// the record it lands on.
    async fn record_placement_ack(
        &self,
        node_id: &str,
        heard: crate::model::PlacementAck,
    ) -> StoreResult<bool> {
        let local = self.local()?;
        let current_process = match local.get_node(node_id).await {
            Ok(node) => Some(node.status.incarnation),
            Err(StoreError::NotFound(_)) => None,
            Err(err) => return Err(err),
        };
        let current = local.placement_incarnation().await?;
        if !crate::store::memory::placement_ack_heard(node_id, current_process, current, &heard) {
            return Ok(false);
        }
        let held = local
            .placement_acks()
            .await?
            .into_iter()
            .find_map(|(node, ack)| (node == node_id).then_some(ack));
        if !crate::model::PlacementAck::moved_by(held.as_ref(), &heard) {
            return Ok(false);
        }
        if self.group_level().await? < PLACEMENT_INCARNATION_LEVEL {
            return Ok(false);
        }
        match self
            .propose(MetaCommand::RecordPlacementAck {
                node_id: node_id.to_string(),
                heard,
            })
            .await?
        {
            MetaResponse::Unit => Ok(true),
            _ => Err(unexpected_shape("unit")),
        }
    }

    async fn placement_acks(&self) -> StoreResult<Vec<(String, crate::model::PlacementAck)>> {
        self.local()?.placement_acks().await
    }

    /// Also false until every member is known to be at level 35: below it
    /// a restore does not raise the incarnation, so an acknowledgement says
    /// nothing about what a broker would take as current.
    async fn placement_acked_by(&self, brokers: &[String]) -> StoreResult<bool> {
        if self
            .handle
            .cluster_version_if_known()
            .await
            .is_none_or(|level| level < PLACEMENT_INCARNATION_LEVEL)
        {
            return Ok(false);
        }
        self.local()?.placement_acked_by(brokers).await
    }

    /// As [`Self::placement_acked_by`]: false until every member is known
    /// to be at level 35. That level is enough: the acks and incarnation
    /// read here are level-35 records every such member holds alike, and a
    /// level-36 write that acts on the answer carries its own level gate.
    async fn placement_acked_by_all(&self) -> StoreResult<bool> {
        if self
            .handle
            .cluster_version_if_known()
            .await
            .is_none_or(|level| level < PLACEMENT_INCARNATION_LEVEL)
        {
            return Ok(false);
        }
        self.local()?.placement_acked_by_all().await
    }

    async fn moves_paused(&self) -> StoreResult<bool> {
        self.local()?.moves_paused().await
    }

    async fn set_moves_paused(&self, paused: bool) -> StoreResult<()> {
        match self.propose(MetaCommand::SetMovesPaused { paused }).await? {
            MetaResponse::Unit => Ok(()),
            _ => Err(unexpected_shape("unit")),
        }
    }

    async fn placement_token(&self) -> StoreResult<u64> {
        self.local()?.placement_token().await
    }

    /// Expires like the other backends' lease, by the leader's clock, but a
    /// renewal is leader soft state: only a change of holder is proposed. A
    /// new leader counts a lease it has not seen renewed as renewed when it
    /// took over.
    async fn acquire_placement_lease(
        &self,
        holder: &str,
        ttl_millis: u64,
    ) -> StoreResult<Option<PlacementLease>> {
        match self
            .ask_leader(LeaderRequest::AcquirePlacementLease {
                holder: holder.to_string(),
                ttl_millis,
            })
            .await?
        {
            Some(MetaResponse::PlacementLease { token, taken }) => {
                Ok(Some(PlacementLease { token, taken }))
            }
            Some(MetaResponse::NoPlacementLease) => Ok(None),
            Some(_) => Err(unexpected_shape("placement lease")),
            // Only the leader can judge expiry: the log holds no renewals, so
            // a take proposed from here could make a second holder.
            None => Err(StoreError::Unexpected(anyhow::anyhow!(
                "the raft leader does not judge the placement lease"
            ))),
        }
    }

    async fn release_placement_lease(&self, holder: &str) -> StoreResult<()> {
        self.ask_leader(LeaderRequest::ReleasePlacementLease {
            holder: holder.to_string(),
        })
        .await
        .map(|_| ())
    }

    async fn tenant_exists(&self, tenant_id: &str) -> StoreResult<bool> {
        self.local()?.tenant_exists(tenant_id).await
    }

    async fn namespace_exists(&self, key: &NamespaceKey) -> StoreResult<bool> {
        self.local()?.namespace_exists(key).await
    }

    /// Ready when this member can serve — the question readiness asks,
    /// answered from consensus state: a leader is
    /// known, this member is applying what its log holds, and a leader
    /// answers only while a quorum has recently acknowledged it. All from
    /// local metrics; a probe must never cost a consensus round trip.
    async fn health_check(&self) -> StoreResult<()> {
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
}

#[async_trait]
impl AuthStore for RaftStore {
    async fn list_idp_issuers(&self, tenant_id: &str) -> StoreResult<Vec<IdpIssuerConfig>> {
        self.local()?.list_idp_issuers(tenant_id).await
    }

    async fn upsert_idp_issuer(&self, tenant_id: &str, issuer: IdpIssuerConfig) -> StoreResult<()> {
        self.propose(MetaCommand::UpsertIdpIssuer {
            tenant_id: tenant_id.to_string(),
            issuer,
        })
        .await
        .map(|_| ())
    }

    async fn delete_idp_issuer(&self, tenant_id: &str, issuer: &str) -> StoreResult<()> {
        self.propose(MetaCommand::DeleteIdpIssuer {
            tenant_id: tenant_id.to_string(),
            issuer: issuer.to_string(),
        })
        .await
        .map(|_| ())
    }

    async fn list_rbac_policies(&self, tenant_id: &str) -> StoreResult<Vec<PolicyRule>> {
        self.local()?.list_rbac_policies(tenant_id).await
    }

    async fn list_rbac_groupings(&self, tenant_id: &str) -> StoreResult<Vec<GroupingRule>> {
        self.local()?.list_rbac_groupings(tenant_id).await
    }

    async fn list_rbac_policies_page(
        &self,
        tenant_id: &str,
        page: PageRequest<PolicyRule>,
    ) -> StoreResult<Page<PolicyRule>> {
        self.local()?.list_rbac_policies_page(tenant_id, page).await
    }

    async fn list_rbac_groupings_page(
        &self,
        tenant_id: &str,
        page: PageRequest<GroupingRule>,
    ) -> StoreResult<Page<GroupingRule>> {
        self.local()?
            .list_rbac_groupings_page(tenant_id, page)
            .await
    }

    async fn add_rbac_policy(&self, tenant_id: &str, policy: PolicyRule) -> StoreResult<()> {
        self.propose(MetaCommand::AddRbacPolicy {
            tenant_id: tenant_id.to_string(),
            policy,
        })
        .await
        .map(|_| ())
    }

    async fn add_rbac_grouping(&self, tenant_id: &str, grouping: GroupingRule) -> StoreResult<()> {
        self.propose(MetaCommand::AddRbacGrouping {
            tenant_id: tenant_id.to_string(),
            grouping,
        })
        .await
        .map(|_| ())
    }

    async fn remove_rbac_policy(&self, tenant_id: &str, policy: PolicyRule) -> StoreResult<()> {
        self.propose(MetaCommand::RemoveRbacPolicy {
            tenant_id: tenant_id.to_string(),
            policy,
        })
        .await
        .map(|_| ())
    }

    async fn remove_rbac_grouping(
        &self,
        tenant_id: &str,
        grouping: GroupingRule,
    ) -> StoreResult<()> {
        self.propose(MetaCommand::RemoveRbacGrouping {
            tenant_id: tenant_id.to_string(),
            grouping,
        })
        .await
        .map(|_| ())
    }

    async fn change_auth(
        &self,
        tenant_id: &str,
        change: crate::store::AuthChange,
        revocation: Option<crate::store::Revocation>,
    ) -> StoreResult<()> {
        use crate::store::AuthChange;
        let Some(revocation) = revocation else {
            return match change {
                AuthChange::RemovePolicy(policy) => {
                    self.remove_rbac_policy(tenant_id, policy).await
                }
                AuthChange::RemoveGrouping(grouping) => {
                    self.remove_rbac_grouping(tenant_id, grouping).await
                }
                AuthChange::UpsertIssuer(issuer) => self.upsert_idp_issuer(tenant_id, issuer).await,
                AuthChange::DeleteIssuer(issuer) => {
                    self.delete_idp_issuer(tenant_id, &issuer).await
                }
            };
        };
        let command = MetaCommand::ChangeAuthAndRevoke {
            tenant_id: tenant_id.to_string(),
            change,
            revocation,
        };
        if self.handle.cluster_version().await < command.version() {
            // Some member predates the combined entry: the change, then the
            // revocation, as that member's build does.
            let MetaCommand::ChangeAuthAndRevoke {
                change, revocation, ..
            } = command
            else {
                unreachable!("built above")
            };
            self.change_auth(tenant_id, change, None).await?;
            return match self
                .revoke_principals(tenant_id, revocation.principal_ids, revocation.revoked_at)
                .await
            {
                // Below level 7 nothing can record a revocation; the change
                // stands, as it did before revocations existed.
                Err(StoreError::Conflict(what)) => {
                    tracing::warn!(
                        tenant_id,
                        reason = %what,
                        "made an auth change but cannot record its revocation until every \
                         member is upgraded; the sessions it reached keep their rights \
                         until their tokens expire",
                    );
                    Ok(())
                }
                other => other,
            };
        }
        self.propose(command).await.map(|_| ())
    }

    async fn get_tenant_signing_keys(&self, tenant_id: &str) -> StoreResult<TenantSigningKeys> {
        self.local()?.get_tenant_signing_keys(tenant_id).await
    }

    async fn stage_signing_key(
        &self,
        tenant_id: &str,
        key: SigningKey,
    ) -> StoreResult<TenantSigningKeys> {
        self.propose_for_keys(MetaCommand::StageSigningKey {
            tenant_id: tenant_id.to_string(),
            key,
        })
        .await
    }

    async fn activate_signing_key(
        &self,
        tenant_id: &str,
        kid: &str,
    ) -> StoreResult<TenantSigningKeys> {
        self.propose_for_keys(MetaCommand::ActivateSigningKey {
            tenant_id: tenant_id.to_string(),
            kid: kid.to_string(),
        })
        .await
    }

    async fn retire_signing_key(
        &self,
        tenant_id: &str,
        kid: &str,
    ) -> StoreResult<TenantSigningKeys> {
        self.propose_for_keys(MetaCommand::RetireSigningKey {
            tenant_id: tenant_id.to_string(),
            kid: kid.to_string(),
        })
        .await
    }

    async fn set_tenant_signing_keys(
        &self,
        tenant_id: &str,
        keys: TenantSigningKeys,
    ) -> StoreResult<()> {
        self.propose(MetaCommand::SetTenantSigningKeys {
            tenant_id: tenant_id.to_string(),
            keys,
        })
        .await
        .map(|_| ())
    }

    async fn tenant_auth_is_bootstrapped(&self, tenant_id: &str) -> StoreResult<bool> {
        self.local()?.tenant_auth_is_bootstrapped(tenant_id).await
    }

    async fn set_tenant_auth_bootstrapped(
        &self,
        tenant_id: &str,
        bootstrapped: bool,
    ) -> StoreResult<()> {
        self.propose(MetaCommand::SetTenantAuthBootstrapped {
            tenant_id: tenant_id.to_string(),
            bootstrapped,
        })
        .await
        .map(|_| ())
    }

    /// Generation happens here — the propose side — and the candidate rides
    /// an install-if-absent command, exactly like the bootstrap path: apply
    /// stays deterministic, and a candidate proposed off a stale local read
    /// cannot clobber keys that committed in between.
    async fn ensure_signing_key_current(&self, tenant_id: &str) -> StoreResult<TenantSigningKeys> {
        if let Ok(existing) = self.local()?.get_tenant_signing_keys(tenant_id).await {
            return Ok(existing);
        }
        let candidate = crate::auth::keys::generate_signing_keys()?;
        match self
            .propose(MetaCommand::EnsureSigningKeys {
                tenant_id: tenant_id.to_string(),
                candidate,
            })
            .await?
        {
            MetaResponse::SigningKeys { keys } => Ok(keys),
            _ => Err(unexpected_shape("signing keys")),
        }
    }

    async fn seed_rbac_policies_and_groupings(
        &self,
        tenant_id: &str,
        policies: Vec<PolicyRule>,
        groupings: Vec<GroupingRule>,
    ) -> StoreResult<()> {
        self.propose(MetaCommand::SeedRbac {
            tenant_id: tenant_id.to_string(),
            policies,
            groupings,
        })
        .await
        .map(|_| ())
    }

    async fn bootstrap_tenant_auth(
        &self,
        tenant_id: &str,
        seed: TenantAuthSeed,
    ) -> StoreResult<TenantSigningKeys> {
        match self
            .propose(MetaCommand::BootstrapTenantAuth {
                tenant_id: tenant_id.to_string(),
                seed,
            })
            .await?
        {
            MetaResponse::SigningKeys { keys } => Ok(keys),
            _ => Err(unexpected_shape("signing keys")),
        }
    }

    async fn insert_refresh_token(&self, token: RefreshToken) -> StoreResult<()> {
        self.propose(MetaCommand::InsertRefreshToken { token })
            .await
            .map(|_| ())
    }

    async fn take_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
        now_secs: i64,
    ) -> StoreResult<RefreshTokenTake> {
        // A write, not a read of the local replica: spending a single-use token
        // has to be agreed on. Answering from `local()` would let each replica
        // spend the same token once.
        match self
            .propose(MetaCommand::TakeRefreshToken {
                tenant_id: tenant_id.to_string(),
                token_id: token_id.to_string(),
                now_secs,
            })
            .await?
        {
            MetaResponse::RefreshTokenTake { take } => Ok(take),
            _ => Err(unexpected_shape("refresh token take")),
        }
    }

    async fn peek_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
    ) -> StoreResult<Option<RefreshToken>> {
        // On the leader: a token minted through another member a moment ago
        // may not be applied here yet.
        match self
            .ask_leader(LeaderRequest::PeekRefreshToken {
                tenant_id: tenant_id.to_string(),
                token_id: token_id.to_string(),
            })
            .await?
        {
            Some(MetaResponse::RefreshToken { token }) => Ok(token),
            Some(_) => Err(unexpected_shape("refresh token")),
            None => self.local()?.peek_refresh_token(tenant_id, token_id).await,
        }
    }

    async fn rotate_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
        now_secs: i64,
        next: RefreshToken,
    ) -> StoreResult<RefreshTokenTake> {
        let command = MetaCommand::RotateRefreshToken {
            tenant_id: tenant_id.to_string(),
            token_id: token_id.to_string(),
            now_secs,
            next,
        };
        if self.handle.cluster_version().await < command.version() {
            // Some member predates the combined entry: spend, then insert, as
            // that member's build does.
            let MetaCommand::RotateRefreshToken { next, .. } = command else {
                unreachable!("built above")
            };
            let take = self
                .take_refresh_token(tenant_id, token_id, now_secs)
                .await?;
            if matches!(take, RefreshTokenTake::Taken(_)) {
                self.insert_refresh_token(next).await?;
            }
            return Ok(take);
        }
        match self.propose(command).await? {
            MetaResponse::RefreshTokenTake { take } => Ok(take),
            _ => Err(unexpected_shape("refresh token take")),
        }
    }

    async fn revoke_refresh_family(&self, tenant_id: &str, family_id: &str) -> StoreResult<u64> {
        match self
            .propose(MetaCommand::RevokeRefreshFamily {
                tenant_id: tenant_id.to_string(),
                family_id: family_id.to_string(),
            })
            .await?
        {
            MetaResponse::Count { count } => Ok(count),
            _ => Err(unexpected_shape("count")),
        }
    }

    async fn revoke_refresh_tokens_for_principal(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<u64> {
        match self
            .propose(MetaCommand::RevokeRefreshTokensForPrincipal {
                tenant_id: tenant_id.to_string(),
                principal_id: principal_id.to_string(),
            })
            .await?
        {
            MetaResponse::Count { count } => Ok(count),
            _ => Err(unexpected_shape("count")),
        }
    }

    async fn purge_expired_refresh_tokens(&self, before_secs: i64) -> StoreResult<u64> {
        match self
            .propose(MetaCommand::PurgeExpiredRefreshTokens { before_secs })
            .await?
        {
            MetaResponse::Count { count } => Ok(count),
            _ => Err(unexpected_shape("count")),
        }
    }

    async fn revoke_principals(
        &self,
        tenant_id: &str,
        principal_ids: Vec<String>,
        revoked_at: i64,
    ) -> StoreResult<()> {
        self.propose(MetaCommand::RevokePrincipals {
            tenant_id: tenant_id.to_string(),
            principal_ids,
            revoked_at,
            assertions: false,
        })
        .await?;
        Ok(())
    }

    async fn revoke_principals_explicitly(
        &self,
        tenant_id: &str,
        principal_ids: Vec<String>,
        revoked_at: i64,
    ) -> StoreResult<()> {
        // Below the level a member would drop the assertion cutoff, so the
        // revocation is the one older builds write.
        let assertions = self.group_level().await? >= ASSERTION_CUTOFF_LEVEL;
        self.propose(MetaCommand::RevokePrincipals {
            tenant_id: tenant_id.to_string(),
            principal_ids,
            revoked_at,
            assertions,
        })
        .await?;
        Ok(())
    }

    /// Read on the leader like [`AuthStore::principals_revoked_at`]. A leader
    /// that predates assertion cutoffs leads a group below their level,
    /// where none is written, so its answer counts as none.
    async fn principal_cutoffs(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<crate::store::PrincipalCutoffs> {
        match self
            .ask_leader(LeaderRequest::RevocationCutoffs {
                tenant_id: tenant_id.to_string(),
                principal_ids: vec![principal_id.to_string()],
                assertions: true,
            })
            .await?
        {
            Some(MetaResponse::RevokedAt {
                cutoffs,
                assertion_cutoffs,
            }) if cutoffs.len() == 1 => Ok(crate::store::PrincipalCutoffs {
                tokens: cutoffs[0],
                assertions: assertion_cutoffs
                    .and_then(|cutoffs| cutoffs.first().copied().flatten()),
            }),
            Some(_) => Err(unexpected_shape("revocation cutoffs")),
            None => {
                self.local()?
                    .principal_cutoffs(tenant_id, principal_id)
                    .await
            }
        }
    }

    async fn principal_revocations(
        &self,
        since: u64,
    ) -> StoreResult<ChangeSet<crate::auth::revocation::PrincipalRevocation>> {
        self.local()?.principal_revocations(since).await
    }

    async fn principal_revoked_at(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<Option<i64>> {
        Ok(self
            .principals_revoked_at(tenant_id, &[principal_id.to_string()])
            .await?
            .pop()
            .flatten())
    }

    /// Read on the leader, so the answer includes every revocation already
    /// acknowledged, not only those this member has applied. Falls back to
    /// the local state while the leader predates the request.
    async fn principals_revoked_at(
        &self,
        tenant_id: &str,
        principal_ids: &[String],
    ) -> StoreResult<Vec<Option<i64>>> {
        match self
            .ask_leader(LeaderRequest::RevocationCutoffs {
                tenant_id: tenant_id.to_string(),
                principal_ids: principal_ids.to_vec(),
                assertions: false,
            })
            .await?
        {
            Some(MetaResponse::RevokedAt { cutoffs, .. })
                if cutoffs.len() == principal_ids.len() =>
            {
                Ok(cutoffs)
            }
            Some(_) => Err(unexpected_shape("revocation cutoffs")),
            None => {
                self.local()?
                    .principals_revoked_at(tenant_id, principal_ids)
                    .await
            }
        }
    }
}

/// The floor a rename past a refusal's ballot is written with at `level`; 0,
/// the next generation, below the level a skip needs. Under `joint_fence` a
/// broker that missed the generation a skip replaced has no set before the
/// new one, and its joint fence waits forever, so the skip waits for members
/// that record that generation. The constant is #2027's, which brings that
/// level.
fn honoured_at_least(at_least: u64, level: u16, joint_fence: bool) -> u64 {
    let needed = if joint_fence {
        PREVIOUS_GENERATION_LEVEL
    } else {
        REFUSED_BALLOT_LEVEL
    };
    if level >= needed { at_least } else { 0 }
}

/// The command answered with a payload its own definition rules out — a
/// version-skew bug between proposer and applier, worth a loud error over a
/// quiet wrong answer.
fn unexpected_shape(what: &'static str) -> StoreError {
    StoreError::Unexpected(anyhow::anyhow!(
        "raft response did not carry the expected {what}"
    ))
}

#[cfg(test)]
mod tests;
