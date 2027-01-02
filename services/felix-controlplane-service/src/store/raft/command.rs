//! The metadata command set: every mutation of the store, as data.
//!
//! One variant per mutating store-trait method, shaped like the API call
//! rather than the rows it touches — that is what makes multi-step
//! operations (a tenant bootstrap, a cascading delete) atomic under Raft for
//! free: the log totally orders whole operations, so there is no interleaved
//! half to protect against.
//!
//! Everything nondeterministic is **in** the command, decided before it is
//! proposed: heartbeat and expiry carry their timestamps, bootstrap carries
//! its candidate signing keys. Applying a command reads nothing but the
//! command and prior state, which is the property the determinism harness in
//! `state_machine/tests.rs` enforces.
//!
//! That leaves the question of *whose* clock a carried timestamp is. For the
//! ones that get compared against a reading taken elsewhere, the answer has
//! to be the leader's, and [`restamp`] is how it becomes so.
//!
//! The wire form is a versioned JSON envelope. A follower that does not
//! understand a command must not misparse it: it records an `Unsupported`
//! response instead, logs an error and counts
//! `felix_meta_raft_unsupported_commands_total`. That keeps members on the
//! same build identical, but a newer leader applied the command, so in a
//! mixed-version group the older member's state falls behind the leader's.
//! That is why each variant and each field has a level
//! ([`MetaCommand::version`], [`fields`]), and a command is proposed only
//! once every member reports at least that level
//! (`crate::raft::RaftHandle::cluster_version`); `docs/metadata-raft-design.md`
//! ("Upgrading") has the rest.
pub(crate) mod fields;

use serde::{Deserialize, Serialize};

use crate::auth::felix_token::{SigningKey, TenantSigningKeys};
use crate::auth::idp_registry::IdpIssuerConfig;
use crate::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use crate::auth::refresh_token::{RefreshToken, RefreshTokenTake};
use crate::model::{
    Cache, CacheKey, CachePatchRequest, Namespace, NamespaceKey, Node, NodeLifecycle,
    NodePatchRequest, ShardAssignment, ShardKey, Stream, StreamKey, StreamPatchRequest, Tenant,
};
use crate::store::{StoreError, TenantAuthSeed};

/// The newest envelope version this build can apply.
///
/// Bump only when an existing variant's meaning changes; *adding* a variant
/// is not a version bump, because an old follower already rejects the
/// unknown `op` on deserialization (see the module docs for what that
/// costs in a mixed-version group).
pub const COMMAND_VERSION: u16 = 1;

/// The highest [`MetaCommand::version`] this build can apply.
///
/// A release that adds a variant, or a field to any replicated type, gives
/// it the next level and raises this, so nothing proposes it until every
/// member runs that release. New fields get their level in `fields.txt`.
/// Never lower it: members report it, and the group's level is the minimum.
pub const METADATA_VERSION: u16 = 74;

/// The metadata level whose members keep a refresh chain's fixed end
/// (`RefreshToken::chain_expires_at_secs`) and an issuer's
/// `refresh_ttl_seconds`.
pub(crate) const CHAIN_END_LEVEL: u16 = 59;

/// The metadata level whose members' placement acts on the internal node
/// role ([`MetaCommand::label_level`]).
pub(crate) const INTERNAL_ROLE_LEVEL: u16 = 44;

/// The metadata level whose members' placement keeps durable shards off a
/// node registered without durable storage ([`MetaCommand::label_level`]).
pub(crate) const NO_STORAGE_LEVEL: u16 = 54;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum MetaCommand {
    CreateTenant {
        tenant: Tenant,
    },
    /// `take_shards`: also take the tenant's streams' and caches' shard
    /// assignments and replica reports, Level 10,
    /// and set only once every member is there: a member that ignored it
    /// would keep what the others dropped, so the field decides the delete on
    /// every member, and an older member refuses an entry carrying it.
    DeleteTenant {
        tenant_id: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        take_shards: bool,
        /// As for [`MetaCommand::CreateStream`].
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        incarnations: bool,
        /// Level 17: record an unassignment for each shard the delete takes
        /// (`store::memory::ShardCleanup::Unassign`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        unassign: bool,
        /// Level 18: record the deleted names, and refuse to create one
        /// again before the finalize (`store::memory::Decide::Named`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        names: bool,
        /// Level 57: hold each deleted durable stream's name until its Raft
        /// groups stopped ([`crate::model::StreamDeleteFence`]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fence: bool,
        /// Level 69: also hold each deleted in-memory stream's name until its
        /// owner closed its memory group (#4021).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fence_memory: bool,
        /// Level 70: record the deleted tenant's encryption key ids as
        /// tombstones so brokers can drop them without warning (#3956).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        retire_keys: bool,
    },
    CreateNamespace {
        namespace: Namespace,
    },
    /// `take_shards` as for [`MetaCommand::DeleteTenant`].
    DeleteNamespace {
        key: NamespaceKey,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        take_shards: bool,
        /// As for [`MetaCommand::CreateStream`].
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        incarnations: bool,
        /// Level 17: record an unassignment for each shard the delete takes
        /// (`store::memory::ShardCleanup::Unassign`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        unassign: bool,
        /// Level 18: record the deleted names, and refuse to create one
        /// again before the finalize (`store::memory::Decide::Named`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        names: bool,
        /// Level 57: hold each deleted durable stream's name until its Raft
        /// groups stopped ([`crate::model::StreamDeleteFence`]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fence: bool,
        /// Level 69: also hold each deleted in-memory stream's name until its
        /// owner closed its memory group (#4021).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fence_memory: bool,
    },
    CreateStream {
        stream: Stream,
        /// Proposed at metadata level 14: incarnations and tombstones are
        /// decided from this entry's own fields (`store::memory::Decide`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        incarnations: bool,
        /// Level 18: record the deleted names, and refuse to create one
        /// again before the finalize (`store::memory::Decide::Named`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        names: bool,
        /// Level 32: refused unless the group has recorded its identity
        /// ([`MetaError::IdentityPending`]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        needs_identity: bool,
    },
    PatchStream {
        key: StreamKey,
        patch: StreamPatchRequest,
        /// Level 19: a change of consistency or durability advances the
        /// placement token (`store::memory::InMemoryStore::apply_patch_stream`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fence: bool,
    },
    /// The shards' assignments always go. `take_reports` also takes their
    /// replica reports; level 10, for the reason given on
    /// [`MetaCommand::DeleteTenant`].
    DeleteStream {
        key: StreamKey,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        take_reports: bool,
        /// As for [`MetaCommand::CreateStream`].
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        incarnations: bool,
        /// Level 17: record an unassignment for each shard the delete takes
        /// (`store::memory::ShardCleanup::Unassign`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        unassign: bool,
        /// Level 18: record the deleted names, and refuse to create one
        /// again before the finalize (`store::memory::Decide::Named`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        names: bool,
        /// Level 57: hold each deleted durable stream's name until its Raft
        /// groups stopped ([`crate::model::StreamDeleteFence`]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fence: bool,
        /// Level 69: also hold each deleted in-memory stream's name until its
        /// owner closed its memory group (#4021).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fence_memory: bool,
    },
    CreateCache {
        cache: Cache,
        /// As for [`MetaCommand::CreateStream`].
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        incarnations: bool,
        /// Level 18: record the deleted names, and refuse to create one
        /// again before the finalize (`store::memory::Decide::Named`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        names: bool,
        /// Level 32: refused unless the group has recorded its identity
        /// ([`MetaError::IdentityPending`]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        needs_identity: bool,
    },
    PatchCache {
        key: CacheKey,
        patch: CachePatchRequest,
    },
    /// `take_reports` as for [`MetaCommand::DeleteStream`].
    DeleteCache {
        key: CacheKey,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        take_reports: bool,
        /// As for [`MetaCommand::CreateStream`].
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        incarnations: bool,
        /// Level 17: record an unassignment for each shard the delete takes
        /// (`store::memory::ShardCleanup::Unassign`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        unassign: bool,
        /// Level 18: record the deleted names, and refuse to create one
        /// again before the finalize (`store::memory::Decide::Named`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        names: bool,
        /// Level 57: hold the deleted cache's name until its Raft groups
        /// stopped ([`crate::model::StreamDeleteFence`]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fence: bool,
    },
    /// Registers without fleet features: the entry predates them, and an
    /// older member applies it that way, so this build does too.
    RegisterNode {
        node: Node,
    },
    PatchNode {
        node_id: String,
        patch: NodePatchRequest,
    },
    DeleteNode {
        node_id: String,
        /// Level 37: drop the node's incarnation from every held replica
        /// report, so a stamp from before the delete never vouches for the
        /// node registered again at incarnation 0. Set by
        /// `settle_for_level`, as `raise_incarnation` is.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        forget_reports: bool,
        /// Level 67: refuse unless the node's registration is declared dead,
        /// since a record's census is all that holds a tenant key retire
        /// back for its disk. Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        needs_dead: bool,
    },
    /// `at_millis` is the leader's clock, whichever instance the broker's
    /// heartbeat happened to land on: the proposer fills in its own reading
    /// and the leader overwrites it at acceptance (see [`restamp`]). Never
    /// the broker's own, which would let it postpone its own timeout.
    ///
    /// It has to be the leader's specifically, because expiry compares it
    /// against a cutoff the leader-gated sweep computes. Two instances'
    /// readings would make liveness depend on their wall clocks agreeing to
    /// within the timeout, rather than on the much weaker bound on drift
    /// *rate* the design assumes.
    RecordNodeHeartbeat {
        node_id: String,
        incarnation: u64,
        at_millis: u64,
    },
    /// The cutoff is computed by the proposer; every replica expires exactly
    /// the same set, in sorted order, whatever its own clock says.
    ExpireStaleNodes {
        expiry_before_millis: u64,
    },
    SetNodeLifecycle {
        node_id: String,
        lifecycle: NodeLifecycle,
    },
    PutShardAssignment {
        assignment: ShardAssignment,
        /// Level 17: a first assignment takes the change seq as its
        /// generation at any incarnation (`model::first_generation`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        seq_generation: bool,
        /// Level 31: a first assignment starts the record of brokers placed
        /// in the epoch (`ShardAssignment::placed`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        start_placed: bool,
        /// Level 45: a set change is refused while the shard's Raft group
        /// has not formed (`ShardAssignment::holds_unformed_set`, #2794).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        hold_unformed: bool,
        /// Level 50: a set change keeps the dropped Raft target's counter
        /// (`ShardAssignment::carry_raft_target`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        keep_counter: bool,
        /// Level 72: formed-set changes keep at least half of the reported
        /// voters (and at least one) instead of half of the next set (#3296).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        joint_top_up: bool,
    },
    /// Write only if the shard is at `expected_generation` (`None`: has no
    /// assignment), checked as the command applies.
    ///
    /// Its own variant rather than an optional field on `PutShardAssignment`:
    /// a follower that predates it must refuse it, not apply it
    /// unconditionally and diverge from the replicas that skipped it as stale.
    PutShardAssignmentIf {
        assignment: ShardAssignment,
        expected_generation: Option<u64>,
        /// Level 17: a first assignment takes the change seq as its
        /// generation at any incarnation (`model::first_generation`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        seq_generation: bool,
    },
    /// `PutShardAssignmentIf`, also only at placement token `fence`
    /// (`MetadataStore::put_shard_assignment_if`). Its own variant for the
    /// same reason: a follower that predates the token must refuse it rather
    /// than apply it unfenced. The older variant stays so a log written
    /// before it replays as it applied.
    PutShardAssignmentFenced {
        assignment: ShardAssignment,
        expected_generation: Option<u64>,
        fence: u64,
        /// Level 17: a first assignment takes the change seq as its
        /// generation at any incarnation (`model::first_generation`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        seq_generation: bool,
        /// Level 28: written at this generation when it is above the next
        /// (`MetadataStore::put_shard_assignment_at_least`). 0, and
        /// omitted, for the next.
        #[serde(default, skip_serializing_if = "is_zero")]
        at_least: u64,
        /// Level 29: a write past the next generation records the one it
        /// replaced (`ShardAssignment::previous_generation`, #2024).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        record_previous: bool,
        /// Level 31: as for `PutShardAssignment`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        start_placed: bool,
        /// Level 45: as for `PutShardAssignment`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        hold_unformed: bool,
        /// Level 50: as for `PutShardAssignment`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        keep_counter: bool,
        /// Level 72: as for `PutShardAssignment`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        joint_top_up: bool,
    },
    /// The placement lease goes to `holder`, advancing the token if it
    /// changes hands. Proposed only by a confirmed leader, so no expiry.
    TakePlacementLease {
        holder: String,
    },
    DeleteShardAssignment {
        key: ShardKey,
    },
    SetMovesPaused {
        paused: bool,
    },
    UpsertIdpIssuer {
        tenant_id: String,
        issuer: IdpIssuerConfig,
    },
    DeleteIdpIssuer {
        tenant_id: String,
        issuer: String,
    },
    AddRbacPolicy {
        tenant_id: String,
        policy: PolicyRule,
    },
    AddRbacGrouping {
        tenant_id: String,
        grouping: GroupingRule,
    },
    SetTenantSigningKeys {
        tenant_id: String,
        keys: TenantSigningKeys,
    },
    /// Rule removal and the signing-key lifecycle below are newer than the
    /// rest of this set: level 1, like the liveness commands at the end.
    RemoveRbacPolicy {
        tenant_id: String,
        policy: PolicyRule,
    },
    RemoveRbacGrouping {
        tenant_id: String,
        grouping: GroupingRule,
    },
    /// The key is generated by the proposer, like bootstrap's.
    StageSigningKey {
        tenant_id: String,
        key: SigningKey,
    },
    ActivateSigningKey {
        tenant_id: String,
        kid: String,
    },
    RetireSigningKey {
        tenant_id: String,
        kid: String,
    },
    /// Install `candidate` only if the tenant has no keys; existing keys win.
    ///
    /// Distinct from `SetTenantSigningKeys` (an unconditional rotation)
    /// because the proposer decides from a possibly-stale local read: an
    /// overwrite proposed off stale emptiness would clobber a rotation that
    /// committed in between. Install-if-absent makes the race harmless.
    EnsureSigningKeys {
        tenant_id: String,
        candidate: TenantSigningKeys,
    },
    SetTenantAuthBootstrapped {
        tenant_id: String,
        bootstrapped: bool,
    },
    SeedRbac {
        tenant_id: String,
        policies: Vec<PolicyRule>,
        groupings: Vec<GroupingRule>,
    },
    /// The whole day-0 seed as one command; the seed carries the candidate
    /// signing keys, so exactly-once needs nothing beyond log order.
    BootstrapTenantAuth {
        tenant_id: String,
        seed: TenantAuthSeed,
    },
    /// Replace the entire store with an exported state — the beyond-quorum-loss
    /// restore.
    ///
    /// One command, so the whole import is one log entry applied atomically
    /// on every member; sequence high-water marks inside the state are what
    /// let broker watches resume with at most one resnapshot. Refused unless
    /// the store has never held anything, or `overwrite` says the operator
    /// really means to discard what is there.
    ImportState {
        // Boxed: this one variant is as big as the whole store, and every
        // command would otherwise pay its size.
        state: Box<crate::store::export::ExportedState>,
        overwrite: bool,
        /// Level 31: mark every stream and cache restored so their shards
        /// never start a record of the brokers placed in the epoch
        /// (`ExportedState::forget_placed`). A field rather than the
        /// applying member's own choice, so every member marks the same.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        mark_unplaced: bool,
        /// Level 35: raise the placement incarnation above the store's and
        /// the backup's (`restored_placement_incarnation`), computed from the
        /// store as it was before the import so every member raises to the
        /// same value. Set by `settle_for_level`, as `mark_unplaced` is.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        raise_incarnation: bool,
        /// Level 40: mark every shard's list of ordered targets lost
        /// (`ExportedState::lose_ordered`), so a list as old as the backup
        /// is never read as complete. Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        lose_ordered: bool,
        /// Level 67: keep the node records and dead declarations the backup
        /// lacks, clear every tenant key census, and raise the key counter
        /// above the store's and the backup's, refusing reports below it
        /// (`ExportedState::fence_tenant_keys`). Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fence_keys: bool,
    },
    /// Refresh-token writes.
    ///
    /// Through the log like every other write, because the replicas must agree
    /// on which tokens exist and which are spent. `TakeRefreshToken` in
    /// particular: a single-use token whose spend was applied on one replica
    /// and not another would be usable twice, once per replica.
    InsertRefreshToken {
        token: RefreshToken,
    },
    TakeRefreshToken {
        tenant_id: String,
        token_id: String,
        /// The clock, decided by the proposer.
        ///
        /// Every replica applies this command, so anything read from the
        /// environment would differ between them — a token could expire on one
        /// replica and not another, and the state machines would diverge.
        now_secs: i64,
    },
    RevokeRefreshFamily {
        tenant_id: String,
        family_id: String,
    },
    RevokeRefreshTokensForPrincipal {
        tenant_id: String,
        principal_id: String,
    },
    PurgeExpiredRefreshTokens {
        before_secs: i64,
    },
    /// Mark these nodes down, each only while it is still serving at the
    /// incarnation named. Heartbeats are the leader's soft state rather than
    /// log entries, so the leader decides who is stale and the log carries
    /// the decision, not a cutoff for replicas to judge against.
    ExpireNodes {
        nodes: Vec<NodeIncarnation>,
    },
    /// The last heartbeat the leader saw from each node, recorded now and
    /// then so that node listings on followers do not freeze at registration.
    /// Never moves a stored time backwards, and never changes a lifecycle.
    CheckpointHeartbeats {
        beats: Vec<HeartbeatSeen>,
    },
    /// Checkpointed shard storage usage rows written periodically by the
    /// control-plane leader (level 73, at most 1024 rows per entry) so a new
    /// leader starts from the last known sizes even for shards whose brokers
    /// are down (#2804).
    CheckpointStorageUsage {
        rows: Vec<crate::store::storage_usage::StorageUsageCheckpoint>,
    },
    /// `RegisterNode` that keeps the node's fleet features and refuses one
    /// lacking an enabled feature ([`crate::cluster::fleet::admit`]).
    /// Level 2: an older member would apply it as a plain registration and
    /// accept a node this one refused.
    RegisterNodeInFleet {
        node: Node,
        /// The storage id the broker rotated from before this registration,
        /// when its data directory turned out to be an older copy of itself.
        /// Level 67; the store leaves it out below.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replaced_storage_id: Option<String>,
        /// Level 67: refuse a storage id declared dead under any node id,
        /// and `replaced_storage_id` if it was. Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        dead_by_storage: bool,
    },
    /// Enable a fleet feature, refused unless every serving node reported it
    /// ([`crate::cluster::fleet::check_finalize`]). Level 2.
    FinalizeFleetFeature {
        feature: String,
        /// Level 45: the apply reads nothing from it. Carrying it lifts the
        /// join floor to 45, so a new cluster, whose first finalize waits for
        /// every member to be current, holds unformed Raft sets (#2794) from
        /// before its first stream. Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        hold_unformed: bool,
        /// Level 46, read by nothing, like `hold_unformed`: a new cluster
        /// holds a formed group's set change (#2905) from before its first
        /// stream. Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        hold_formed: bool,
        /// Level 50, read by nothing, like `hold_unformed`: a new cluster
        /// keeps a Raft target's counter through a set change from before
        /// its first stream. Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        keep_counter: bool,
    },
    /// Streams and caches created together: one entry, so every member
    /// applies all of them or, on a conflict or a missing namespace, none.
    /// Level 5.
    CreateResources {
        streams: Vec<Stream>,
        caches: Vec<Cache>,
        /// As for [`MetaCommand::CreateStream`].
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        incarnations: bool,
        /// Level 18: record the deleted names, and refuse to create one
        /// again before the finalize (`store::memory::Decide::Named`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        names: bool,
        /// Level 32: refused unless the group has recorded its identity
        /// ([`MetaError::IdentityPending`]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        needs_identity: bool,
    },
    /// Revoke principals' broker tokens issued at or before `revoked_at`,
    /// which the proposer decided. Level 7.
    RevokePrincipals {
        tenant_id: String,
        principal_ids: Vec<String>,
        revoked_at: i64,
        /// Level 53: an explicit revocation, which also refuses the
        /// principals' IdP tokens issued at or before `revoked_at`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        assertions: bool,
    },
    /// An auth change and the revocation it calls for, in one entry, so no
    /// member applies one without the other. Level 9.
    ChangeAuthAndRevoke {
        tenant_id: String,
        change: crate::store::AuthChange,
        revocation: crate::store::Revocation,
    },
    /// Record the group's identity, once. The first one applied stays and
    /// every later one is answered with it, so racing proposers are settled
    /// by log order. Level 32.
    RecordClusterIdentity {
        group_id: String,
        shard_engine: String,
    },
    /// Keep a broker's root sequence if it moves what is held
    /// (`RootSequence::moved_by`), so a late or repeated entry never lowers
    /// it. Level 33.
    RecordRootSequence {
        node_id: String,
        heard: crate::model::RootSequence,
    },
    /// Keep a broker's placement acknowledgement if it moves what is held
    /// (`PlacementAck::moved_by`). Level 35.
    RecordPlacementAck {
        node_id: String,
        heard: crate::model::PlacementAck,
    },
    /// Keep a broker's Raft copy id for a shard on Raft, and write the
    /// shard's next target if that moves it
    /// ([`crate::store::MetadataStore::record_raft_copy_id`]). Level 36.
    RecordRaftCopyId {
        key: ShardKey,
        node_id: String,
        node_registered_at_millis: u64,
        node_incarnation: u64,
        copy_id: u64,
        /// Level 39: add a new target to the epoch's ordered list
        /// (`ShardAssignment::raft_ordered`); without it the list is marked
        /// lost. Set by `settle_for_level`, so every member does the same.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        keep_ordered: bool,
        /// Level 41: the stream or cache incarnation of the copy's group.
        /// Checked against the shard's, and with it a shard that started on
        /// Raft takes ids too. An entry without it applies as it did below 41.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        shard_incarnation: Option<u64>,
        /// Level 45: the target this entry may store is held until its group
        /// forms (#2794). The apply reads nothing from it: carrying it lifts
        /// the join floor to 45 before any target is stored, and from there
        /// every member holds unformed sets whatever a later proposer saw.
        /// Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        hold_target: bool,
        /// Level 47: the group epoch the copy runs, checked against the
        /// shard's (#2882). An entry without it reports epoch 0, so epoch 0
        /// is left out and the entry is the same bytes as below 47.
        #[serde(default, skip_serializing_if = "is_epoch_zero")]
        group_epoch: Option<u64>,
        /// Level 47: keep the epoch's first target as its seed and check the
        /// epoch. Carrying it lifts the join floor to 47, and from there
        /// every member does both. Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        keep_seed: bool,
        /// Level 71: refuse the write when `node_id` already has a recorded
        /// copy id on the shard, so a placement vouch for a down voter never
        /// overwrites a newer copy id the broker just reported (#3322).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        if_unreported: bool,
        /// Level 72: a target settled by this report keeps at least half of
        /// the reported voters (and at least one) instead of half of the next
        /// set (#3296). Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        joint_top_up: bool,
    },
    /// Raise the offset floor of each shard a leader reports, where the
    /// report is above it; the others are skipped one by one
    /// ([`crate::store::MetadataStore::record_raft_floors`]). Level 38.
    RecordRaftFloors {
        node_id: String,
        floors: Vec<crate::model::RaftFloorReport>,
        /// Level 45: each report also marks its shard's group formed at the
        /// reported incarnation (`ShardAssignment::raft_formed`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        mark_formed: bool,
        /// Level 48: voters count only from a reporter the stored target
        /// vouches for, or a kept voter still placed while no target is
        /// stored, whatever the floor did with the report (#2909).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        vouched_voters: bool,
        /// Level 52: each report also records its reporter as the broker
        /// the group elected (`ShardAssignment::raft_leader`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        note_leader: bool,
        /// Level 62: a shard that started on Raft keeps its floor too, not
        /// only one that switched from the old engine.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        native_floor: bool,
    },
    /// Declare a node's data directory dead under the storage id its record
    /// holds as this applies
    /// ([`crate::store::MetadataStore::declare_node_dead`]). Level 42.
    DeclareNodeDead {
        node_id: String,
        /// Level 67: declare a node that reported no storage id dead by its
        /// node id alone, instead of refusing it. Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        unstored: bool,
    },
    /// Append audit entries to the log every member keeps (`crate::audit`).
    /// Level 49.
    RecordAudit {
        entries: Vec<crate::audit::AuditEntry>,
    },
    /// Start the next epoch of a Raft shard's group from a re-form plan,
    /// by compare and swap on its epoch
    /// ([`crate::store::MetadataStore::start_reformed_epoch`]). Level 51.
    StartReformedEpoch {
        key: ShardKey,
        start: crate::model::ReformEpochStart,
        /// Level 64: the start also writes the epoch's first target from
        /// the copy ids held now (`ShardAssignment::settle_epoch_target`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        settle_target: bool,
    },
    /// Start the next epoch of a group of one on its broker's word, after
    /// the apply checks the group is alone on `node_id`
    /// ([`crate::store::MetadataStore::start_alone_epoch`]). Level 55.
    StartAloneEpoch {
        key: ShardKey,
        node_id: String,
        start: crate::model::ReformEpochStart,
        /// Level 64: as [`Self::StartReformedEpoch`]'s.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        settle_target: bool,
    },
    /// A broker's word that it holds no member of `incarnation` of `key`, a
    /// stream or cache, and
    /// opens none again
    /// ([`crate::store::MetadataStore::record_stream_stopped`]). Level 57.
    RecordStreamStopped {
        node_id: String,
        /// `Stream` or `Cache`; a cache's name is `key.stream`.
        kind: crate::model::ShardKind,
        key: StreamKey,
        incarnation: u64,
    },
    /// Give up a lost Raft group's log and start its next epoch empty
    /// ([`crate::store::MetadataStore::abandon_raft_epoch`]). Level 56.
    AbandonRaftEpoch {
        key: ShardKey,
        start: crate::model::AbandonEpochStart,
    },
    /// Order the seal that starts a shard's switch to Raft
    /// ([`crate::store::MetadataStore::seal_shard`]). Level 34.
    SealShard {
        key: ShardKey,
        expected_generation: u64,
    },
    /// Record a seal report as the shard's switch, if its seal still stands
    /// ([`crate::store::MetadataStore::accept_seal_report`]). Level 34.
    AcceptSealReport {
        key: ShardKey,
        report: crate::model::SealReport,
        /// The node reporting, checked against the order as it applies.
        sealer: String,
        /// Level 39: start the ordered list of epoch 0. Set by
        /// `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        keep_ordered: bool,
    },
    /// Give up the seal standing at `generation`
    /// ([`crate::store::MetadataStore::give_up_seal`]). Level 34.
    GiveUpSeal {
        key: ShardKey,
        generation: u64,
        /// The node giving up, checked against the order as it applies.
        sealer: String,
    },
    /// `TakeRefreshToken` and, when it spends, `InsertRefreshToken` of
    /// `next`, in one entry. Level 9.
    RotateRefreshToken {
        tenant_id: String,
        token_id: String,
        /// The proposer's clock, as for `TakeRefreshToken`.
        now_secs: i64,
        next: RefreshToken,
    },
    /// Record a single-use upstream token's `jti`
    /// ([`crate::store::MetadataStore::claim_jti`]). Level 58. The first claim
    /// of a `jti` to apply wins; every later one is refused on every member.
    ClaimJti {
        issuer: String,
        jti: String,
        /// The token's `exp` plus the allowed clock skew.
        until: i64,
        /// The proposer's clock. It only moves the record's horizon forward,
        /// and a claim behind the horizon is refused, so a proposer whose
        /// clock is off can refuse a valid token but never let a replay in.
        now_secs: i64,
    },
    /// Add a version of a tenant's encryption key and make it current.
    /// Level 65. The key is generated and sealed by the proposer, like a
    /// signing key, so every member stores the same sealed bytes.
    AddTenantEncryptionKey {
        tenant_id: String,
        key: crate::model::TenantEncryptionKey,
        /// Level 67: raise the key counter and record it on the version this
        /// one replaces as current. Set by `settle_for_level`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        count: bool,
    },
    /// Replace the sealed form of the tenant key version `kid` with `sealed`,
    /// the same key pair sealed under another root key: one step of a root
    /// rotation. Level 66. The proposer checks the new form names the same
    /// key and the current root; apply keeps the version's place and age.
    ResealTenantEncryptionKey {
        tenant_id: String,
        kid: String,
        sealed: String,
    },
    /// Start the tenant key counter at 1 if it has not started. Level 67:
    /// proposed once every member counts, so no add after it leaves the
    /// counter where it was.
    StartTenantKeyCounter {},
    /// Keep a broker's census of its keyrings by tenant key version, if it
    /// is from the node's current registration and taken against keys the
    /// store answered since the last import. Level 67.
    RecordTenantKeyCensus {
        node_id: String,
        census: crate::model::TenantKeyCensus,
    },
    /// Retire version `kid` of the tenant's key, if every rule of the
    /// retirement check passes against the state at apply; otherwise
    /// nothing changes and the answer names what blocks it. `at_secs` is
    /// the proposer's clock, kept on the tombstone. Level 68.
    RetireTenantEncryptionKey {
        tenant_id: String,
        kid: String,
        at_secs: i64,
    },
    /// Set or clear the cluster-wide default tenant storage limit. Level 74.
    SetDefaultStorageLimit {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bytes: Option<u64>,
    },
    /// Set, override to unlimited, or clear a tenant's storage limit. Level 74.
    SetTenantStorageLimit {
        tenant_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<crate::model::TenantStorageLimit>,
    },
    /// Set or clear a namespace's storage limit. Level 74.
    SetNamespaceStorageLimit {
        tenant_id: String,
        namespace: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bytes: Option<u64>,
    },
}

impl MetaCommand {
    /// The level a member must be at to apply this command: its variant's,
    /// or that of the newest field it carries if higher. 0 is everything a
    /// member that reports no level already knows.
    pub fn version(&self) -> u16 {
        let value = serde_json::to_value(self).expect("commands serialize by construction");
        self.variant_level()
            .max(fields::level_of(&value))
            .max(self.label_level())
    }

    /// The internal role and the no-storage label ride in a node's labels,
    /// which every member already applies, so no field marks them. A leader
    /// below their level would place tenant shards on an internal node, or
    /// durable ones on a node without storage, so any command that writes
    /// such a node is held to it: a registration, or an import (restore) of
    /// nodes. An import does not keep the registration's rule against
    /// dropping the role: a restore replaces the records on purpose.
    fn label_level(&self) -> u16 {
        let level = |node: &Node| {
            let internal = if node.spec.is_internal() {
                INTERNAL_ROLE_LEVEL
            } else {
                0
            };
            let diskless = if node.spec.has_durable_storage() {
                0
            } else {
                NO_STORAGE_LEVEL
            };
            internal.max(diskless)
        };
        match self {
            Self::RegisterNode { node } | Self::RegisterNodeInFleet { node, .. } => level(node),
            Self::ImportState { state, .. } => state
                .nodes
                .iter()
                .map(|(_, node)| level(node))
                .max()
                .unwrap_or(0),
            _ => 0,
        }
    }

    fn variant_level(&self) -> u16 {
        match self {
            Self::RemoveRbacPolicy { .. }
            | Self::RemoveRbacGrouping { .. }
            | Self::StageSigningKey { .. }
            | Self::ActivateSigningKey { .. }
            | Self::RetireSigningKey { .. }
            | Self::ExpireNodes { .. }
            | Self::CheckpointHeartbeats { .. } => 1,
            // Finalizing jump-hash routing makes new streams jump-hash, which
            // members before level 3 would store as modulo.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::JUMP_HASH_ROUTING.name() =>
            {
                3
            }
            // Finalizing incarnations gives new streams one, which members
            // before level 10 would drop.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::STREAM_INCARNATIONS.name() =>
            {
                10
            }
            // The same for caches, which members before level 14 would drop.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::CACHE_INCARNATIONS.name() =>
            {
                14
            }
            // Finalizing replica election lets placement write pending sets,
            // which members before level 21 would refuse, and adoptions
            // name a leader on the set it was elected on, which members
            // before level 26 cannot.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::REPLICA_ELECTION.name() =>
            {
                26
            }
            // Finalizing joint fences lets placement write learners and read
            // start holders, which members before level 23 would drop, and
            // relies on a leader's refusal to rename a shard whose fence
            // cannot learn the set it leaves, which is dropped before 25.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::JOINT_FENCE.name() =>
            {
                25
            }
            // Finalizing the Raft engine lets seals be ordered and their
            // reports recorded, which members before level 34 would refuse.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::SHARD_RAFT.name() =>
            {
                34
            }
            // Finalizing the self re-form lets a broker ask for the command
            // that members before level 55 would refuse.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::RAFT_ALONE_REFORM.name() =>
            {
                55
            }
            // Finalizing re-form offsets lets a plan start an epoch's offsets
            // below its first index, which members before level 61 would
            // drop from the base and so start at the first index.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::RAFT_REFORM_OFFSETS.name() =>
            {
                61
            }
            // Finalizing batch entries lets an offset sit far above its
            // index; a member before level 63 would plan a re-form by index
            // and give offsets out again.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::RAFT_BATCH_ENTRIES.name() =>
            {
                super::RAFT_BATCH_ENTRIES_LEVEL
            }
            // Finalizing storage_quotas lets limits be set, which members before
            // level 74 cannot decode.
            Self::FinalizeFleetFeature { feature, .. }
                if feature == felix_common::fleet::STORAGE_QUOTAS.name() =>
            {
                super::STORAGE_LIMITS_LEVEL
            }
            Self::RegisterNodeInFleet { .. } | Self::FinalizeFleetFeature { .. } => 2,
            Self::CreateResources { .. } => 5,
            Self::RevokePrincipals { .. } => 7,
            Self::ChangeAuthAndRevoke { .. } | Self::RotateRefreshToken { .. } => 9,
            // A member before level 32 would refuse the command and keep no
            // identity.
            Self::RecordClusterIdentity { .. } => 32,
            // A member before level 33 would refuse the command.
            Self::RecordRootSequence { .. } => 33,
            // A member before level 34 would refuse these and keep a
            // hybrid shard where the others hold a sealed or switched one.
            Self::SealShard { .. } | Self::AcceptSealReport { .. } | Self::GiveUpSeal { .. } => 34,
            // A member before level 35 would refuse the command.
            Self::RecordPlacementAck { .. } => 35,
            // A member before level 36 would refuse the command and keep no
            // target where the others hold one.
            Self::RecordRaftCopyId { .. } => 36,
            // A member before level 38 would refuse the command and keep no
            // floor where the others hold one.
            Self::RecordRaftFloors { .. } => 38,
            // A member before level 42 would refuse the command, then take
            // a registration the others refuse.
            Self::DeclareNodeDead { .. } => 42,
            // A member before level 49 would refuse the entry as unknown.
            Self::RecordAudit { .. } => 49,
            // A member before level 51 would refuse the entry and keep the
            // old epoch where the others start the next one.
            Self::StartReformedEpoch { .. } => 51,
            // A member before level 55 would refuse the entry and keep the
            // old epoch where the others start the next one.
            Self::StartAloneEpoch { .. } => 55,
            // A member before level 56 would refuse the entry and keep the
            // lost epoch where the others start the next one.
            // One that records the base's offsets needs level 61, where a
            // member keeps them.
            Self::AbandonRaftEpoch { start, .. } if start.offsets => 61,
            Self::AbandonRaftEpoch { .. } => 56,
            // A member before level 57 would refuse the entry and keep a
            // fence the others ended.
            Self::RecordStreamStopped { .. } => 57,
            // A member before level 58 would refuse the entry and keep no
            // record of the `jti`, so a replay sent to it would be accepted.
            Self::ClaimJti { .. } => 58,
            // A member before level 65 would refuse the entry and keep no
            // key where the others hold one.
            Self::AddTenantEncryptionKey { .. } => super::TENANT_ENCRYPTION_KEYS_LEVEL,
            // A member before level 66 would refuse the entry and keep the
            // old sealed form, which a broker holding only the new root
            // cannot open.
            Self::ResealTenantEncryptionKey { .. } => super::TENANT_KEY_RESEAL_LEVEL,
            // A member before level 67 would refuse these and keep no
            // census, or no counter, where the others hold one.
            Self::StartTenantKeyCounter {} | Self::RecordTenantKeyCensus { .. } => {
                super::TENANT_KEY_REPORTS_LEVEL
            }
            // A member before level 68 cannot decode it, and would keep a
            // sealed version the others removed.
            Self::RetireTenantEncryptionKey { .. } => super::TENANT_KEY_RETIRE_LEVEL,
            // A member before level 73 cannot decode storage usage checkpoints.
            Self::CheckpointStorageUsage { .. } => super::STORAGE_USAGE_CHECKPOINT_LEVEL,
            // A member before level 74 cannot decode storage limits.
            Self::SetDefaultStorageLimit { .. }
            | Self::SetTenantStorageLimit { .. }
            | Self::SetNamespaceStorageLimit { .. } => super::STORAGE_LIMITS_LEVEL,
            // Listed, not a wildcard: a new variant must pick its level.
            Self::CreateTenant { .. }
            | Self::DeleteTenant { .. }
            | Self::CreateNamespace { .. }
            | Self::DeleteNamespace { .. }
            | Self::CreateStream { .. }
            | Self::PatchStream { .. }
            | Self::DeleteStream { .. }
            | Self::CreateCache { .. }
            | Self::PatchCache { .. }
            | Self::DeleteCache { .. }
            | Self::RegisterNode { .. }
            | Self::PatchNode { .. }
            | Self::DeleteNode { .. }
            | Self::RecordNodeHeartbeat { .. }
            | Self::ExpireStaleNodes { .. }
            | Self::SetNodeLifecycle { .. }
            | Self::PutShardAssignment { .. }
            | Self::PutShardAssignmentIf { .. }
            | Self::PutShardAssignmentFenced { .. }
            | Self::TakePlacementLease { .. }
            | Self::DeleteShardAssignment { .. }
            | Self::SetMovesPaused { .. }
            | Self::UpsertIdpIssuer { .. }
            | Self::DeleteIdpIssuer { .. }
            | Self::AddRbacPolicy { .. }
            | Self::AddRbacGrouping { .. }
            | Self::SetTenantSigningKeys { .. }
            | Self::EnsureSigningKeys { .. }
            | Self::SetTenantAuthBootstrapped { .. }
            | Self::SeedRbac { .. }
            | Self::BootstrapTenantAuth { .. }
            | Self::ImportState { .. }
            | Self::InsertRefreshToken { .. }
            | Self::TakeRefreshToken { .. }
            | Self::RevokeRefreshFamily { .. }
            | Self::RevokeRefreshTokensForPrincipal { .. }
            | Self::PurgeExpiredRefreshTokens { .. } => 0,
        }
    }
}

/// A node, at the incarnation a decision about it was made against.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIncarnation {
    pub node_id: String,
    pub incarnation: u64,
}

/// One node's last heartbeat as the leader saw it, by the leader's clock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeartbeatSeen {
    pub node_id: String,
    pub incarnation: u64,
    pub at_millis: u64,
}

/// What a command returns, mirroring the store method it stands for.
// One per applied command, so the size of the assignment variants costs
// nothing worth a box at every match.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MetaResponse {
    Unit,
    Tenant {
        tenant: Tenant,
    },
    Namespace {
        namespace: Namespace,
    },
    Stream {
        stream: Stream,
    },
    /// `CreateResources`' streams as stored, once they carry incarnations.
    Streams {
        streams: Vec<Stream>,
    },
    /// `CreateResources`' streams and caches as stored, once a cache carries
    /// an incarnation.
    Resources {
        streams: Vec<Stream>,
        caches: Vec<Cache>,
    },
    Cache {
        cache: Cache,
    },
    Node {
        node: Node,
    },
    /// `RegisterNodeInFleet`'s answer: the node, and the enabled fleet
    /// features as of its apply.
    RegisteredNode {
        node: Node,
        fleet: std::collections::BTreeSet<String>,
    },
    /// `DeclareNodeDead`'s answer: what was recorded.
    DeclaredDead {
        declared: crate::model::DeclaredDead,
    },
    /// `FinalizeFleetFeature`'s answer: the enabled set after it.
    FleetFeatures {
        enabled: std::collections::BTreeSet<String>,
    },
    Nodes {
        nodes: Vec<Node>,
    },
    /// `set_node_lifecycle`'s "already there" answer must survive the trip.
    MaybeNode {
        node: Option<Node>,
    },
    Assignment {
        assignment: ShardAssignment,
    },
    /// The leader's shard-assignment feed `next_seq`, for
    /// `LeaderRequest::ShardAssignmentHead`. Never the answer to a command.
    AssignmentHead {
        next_seq: u64,
    },
    /// The leader's confirmed proposal level, for
    /// `LeaderRequest::ProposalLevel`. Never the answer to a command.
    Level {
        level: u16,
    },
    /// `PutShardAssignmentIf` found another generation and wrote nothing.
    StaleAssignment {
        current_generation: Option<u64>,
    },
    /// `PutShardAssignmentFenced` found another placement token.
    FencedAssignment {
        token: u64,
    },
    PlacementLease {
        token: u64,
        taken: bool,
    },
    SigningKeys {
        keys: TenantSigningKeys,
    },
    /// What `TakeRefreshToken` found, carried back from the apply.
    RefreshTokenTake {
        take: RefreshTokenTake,
    },
    /// What `ClaimJti` decided, carried back from the apply.
    JtiClaim {
        claim: crate::auth::jti::JtiClaim,
    },
    EncryptionKeys {
        keys: crate::model::TenantEncryptionKeys,
    },
    /// What `RetireTenantEncryptionKey` did.
    KeyRetire {
        outcome: crate::model::RetireOutcome,
    },
    /// The leader's delete fences, for `LeaderRequest::DeleteFences`. Never
    /// the answer to a command.
    DeleteFences {
        fences: Vec<crate::model::StreamDeleteFence>,
    },
    /// `RecordStreamStopped`'s answer: whether no fence is left.
    StreamStopped {
        fenced: bool,
    },
    /// How many rows a revoke or purge affected.
    Count {
        count: u64,
    },
    /// The placement lease is held by someone else and has not expired.
    NoPlacementLease,
    /// A principal's revocation cutoff, as the leader holds it. Only ever an
    /// answer to a leader request, never written to the log.
    RevokedAt {
        cutoffs: Vec<Option<i64>>,
        /// The assertion cutoffs, when asked for. A leader that predates
        /// them leaves this out.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        assertion_cutoffs: Option<Vec<Option<i64>>>,
    },
    /// A refresh token as the leader holds it, unspent. Leader requests only.
    RefreshToken {
        token: Option<RefreshToken>,
    },
    /// `RecordClusterIdentity`'s answer: the identity the group holds after it.
    ClusterIdentity {
        identity: crate::store::identity::ClusterIdentity,
    },
    /// A re-form plan request's answer. Leader requests only.
    Reform {
        reply: crate::store::reform::ReformReply,
    },
    /// A broker storage-usage report's answer. Leader requests only.
    StorageUsageReport {
        response: crate::store::storage_usage::StorageUsageReportResponse,
    },
    /// One tenant's storage usage breakdown. Leader requests only.
    TenantStorageUsage {
        usage: crate::store::storage_usage::TenantStorageUsageResponse,
    },
}

/// `StoreError`, flattened into something that serializes and compares.
///
/// `Unexpected` loses its structure deliberately: an anyhow chain is for
/// humans, and by the time an error crosses the log it is a string either way.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(tag = "error", content = "detail", rename_all = "snake_case")]
pub enum MetaError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("{0}")]
    Internal(String),
    /// The command could not be decoded — a version or variant this build
    /// does not know. Fatal to serve from, never silently skipped.
    #[error("unsupported command: {0}")]
    Unsupported(String),
    /// A create refused because the group has not recorded its identity.
    #[error("{0}")]
    IdentityPending(String),
}

impl From<StoreError> for MetaError {
    fn from(err: StoreError) -> Self {
        match err {
            StoreError::NotFound(what) => MetaError::NotFound(what),
            StoreError::Conflict(what) => MetaError::Conflict(what),
            StoreError::Unexpected(err) => MetaError::Internal(format!("{err:#}")),
        }
    }
}

impl From<MetaError> for StoreError {
    fn from(err: MetaError) -> Self {
        match err {
            MetaError::NotFound(what) => StoreError::NotFound(what),
            MetaError::Conflict(what) => StoreError::Conflict(what),
            MetaError::Internal(msg) | MetaError::Unsupported(msg) => {
                StoreError::Unexpected(anyhow::anyhow!(msg))
            }
            MetaError::IdentityPending(_) => {
                StoreError::Unexpected(crate::store::identity::IdentityPending.into())
            }
        }
    }
}

pub type MetaResult = Result<MetaResponse, MetaError>;

#[derive(Serialize, Deserialize)]
struct Envelope {
    v: u16,
    /// Identifies one *logical* write across the attempts that carry it.
    ///
    /// `RaftStore::write` caps each attempt and retries within a larger
    /// budget, and a timed-out attempt does not mean the proposal failed -- it
    /// means no answer arrived in time. If the command committed as the cap
    /// expired, the retry proposes it again and the state machine answers from
    /// its post-commit state: `409 tenant already exists`, for a tenant the
    /// caller successfully created (#529).
    ///
    /// With an id the retry is recognised and answered with the original
    /// response, which makes it genuinely idempotent rather than merely
    /// repeated. Absent for a proposal from a peer that predates this, which
    /// is deduplicated by nothing and behaves exactly as it did before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rid: Option<String>,
    #[serde(flatten)]
    command: MetaCommand,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

fn is_epoch_zero(epoch: &Option<u64>) -> bool {
    epoch.is_none_or(|epoch| epoch == 0)
}

/// Serialize a command for proposal.
pub fn encode_command(command: &MetaCommand) -> Vec<u8> {
    serde_json::to_vec(&Envelope {
        v: COMMAND_VERSION,
        rid: None,
        command: command.clone(),
    })
    .expect("commands serialize by construction")
}

/// The shared skeleton behind every in-place command edit ([`restamp`],
/// [`stamp_request_id`]): decode to `Value` rather than round-tripping through
/// [`MetaCommand`], because a command from a newer build may carry fields this
/// one does not know, and the typed form would drop them on the way back out.
///
/// `edit` returns whether it changed anything; `false` means "nothing to do
/// here" (the wrong command, or a field already set), and this returns `None`
/// so the caller proposes the original bytes.
fn edit_command_json(
    command: &[u8],
    edit: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>) -> bool,
) -> Option<Vec<u8>> {
    let mut value: serde_json::Value = serde_json::from_slice(command).ok()?;
    let object = value.as_object_mut()?;
    if !edit(object) {
        return None;
    }
    serde_json::to_vec(&value).ok()
}

/// Stamp `command` with a request id, once, before it is first proposed.
///
/// Stamping must happen **once per logical write, not per attempt** -- a fresh
/// id on every retry is indistinguishable from a fresh command, which is the
/// situation this exists to fix.
pub fn stamp_request_id(command: &[u8], rid: &str) -> Option<Vec<u8>> {
    edit_command_json(command, |object| {
        // Never overwrite one. A forwarded proposal arrives already stamped by
        // the instance the client reached, and that is the id the leader must
        // deduplicate on -- restamping here would give the same logical write
        // two identities, one per hop.
        if object.contains_key("rid") {
            return false;
        }
        object.insert("rid".to_string(), rid.into());
        true
    })
}

/// Just the request id, ignoring every other field.
///
/// A dedicated struct rather than a `Value` parse of the whole payload:
/// serde skips fields it does not recognise instead of materialising them, so
/// this stays cheap even when the command is large -- a retried `ImportState`
/// carries the whole exported state, and `apply` calls this on every proposal
/// before deciding whether to decode the rest.
#[derive(Deserialize)]
struct RidPeek {
    #[serde(default)]
    rid: Option<String>,
}

/// The request id on a proposal, if it carries one.
pub fn request_id_of(command: &[u8]) -> Option<String> {
    serde_json::from_slice::<RidPeek>(command).ok()?.rid
}

/// The `op` of the one command whose clock the leader replaces.
///
/// A literal because [`restamp`] works on the JSON rather than on
/// [`MetaCommand`]; `a_heartbeat_is_restamped` is what keeps it honest if the
/// variant is ever renamed.
const HEARTBEAT_OP: &str = "record_node_heartbeat";

/// The import command, whose restore mark depends on the group's level.
const IMPORT_STATE_OP: &str = "import_state";

/// Settle an import for the group's `level`: marked from level 31,
/// whatever the proposer sent, and refused below it with the error an
/// applied command would answer. An operator import arrives as raw JSON, so
/// one that left the field out would otherwise mark nothing. Below the level
/// an old member cannot read the mark, and an import without it would let a
/// later first assignment start a record that looks complete. An import
/// whose state needs a higher level, such as an export carrying an identity
/// (level 32), is refused below that level too: an older member would refuse
/// it at apply while newer ones took it. From level 35 an import also raises
/// the placement incarnation.
///
/// A switch command (`seal_shard`, `accept_seal_report`, `give_up_seal`) is
/// refused below its level and otherwise left as it is: a member that
/// could not apply it would keep a hybrid shard where the others hold a
/// sealed or switched one. A Raft copy id report (`record_raft_copy_id`,
/// level 36) is refused the same way: a member that could not apply it would
/// later, once elected, count targets for a different member set.
///
/// A floor report (`record_raft_floors`, level 38) is refused the same way,
/// and so is a dead declaration (`declare_node_dead`, level 42): a member
/// that could not apply it would take a registration the others refuse.
///
/// From level 39 a copy id report and a seal report carry `keep_ordered`, so
/// the shard keeps every target ordered in the epoch; below it they never do.
///
/// From level 37 a node delete also forgets the node's report stamps, and
/// below it never does.
///
/// A tenant key retire (`retire_tenant_encryption_key`, level 68) is refused
/// below its level like a switch command: a member that could not decode it
/// would keep the sealed version the others removed.
///
/// From level 67 a node delete carries `needs_dead`, a dead declaration
/// `unstored`, a registration `dead_by_storage`, a tenant key add `count`
/// and an import `fence_keys`; below it none does, and a registration loses
/// its `replaced_storage_id`.
///
/// From level 45 a fleet feature finalize carries `hold_unformed`, and from
/// level 46 `hold_formed` and from level 50 `keep_counter`; below each it
/// never does. From level 47 a copy id
/// report carries `keep_seed`.
pub fn settle_for_level(command: &[u8], level: u16) -> Result<Option<Vec<u8>>, Vec<u8>> {
    let op = op_of(command);
    if let Some(gated) = op.as_deref().filter(|op| is_gated(op)) {
        let what = if gated == COPY_ID_OP {
            "a Raft copy id report"
        } else if gated == FLOORS_OP {
            "a Raft offset floor report"
        } else if gated == DECLARE_DEAD_OP {
            "declaring a node dead"
        } else if gated == RECORD_AUDIT_OP {
            "an audit record"
        } else if gated == REFORM_EPOCH_OP {
            "a Raft group's re-form"
        } else if gated == REFORM_ALONE_OP {
            "a group of one's self re-form"
        } else if gated == ABANDON_EPOCH_OP {
            "a Raft group's abandon"
        } else if gated == KEY_CENSUS_OP {
            "a tenant key census"
        } else if gated == START_KEY_COUNTER_OP {
            "the tenant key counter"
        } else if gated == RETIRE_KEY_OP {
            "retiring a tenant key version"
        } else {
            "a shard's switch to Raft"
        };
        // One this build cannot decode is left for the apply to answer.
        return match decode_command_with_level(command) {
            Ok((_, needs)) if needs > level => {
                Err(encode_result(&Err(MetaError::Conflict(format!(
                    "{what} needs every control-plane member at metadata \
                     version {needs}, but the group is at {level}; {}",
                    crate::store::UPGRADE_HINT
                )))))
            }
            _ if gated == DECLARE_DEAD_OP => Ok(set_flag(
                command,
                "unstored",
                level >= super::TENANT_KEY_REPORTS_LEVEL,
            )),
            _ if gated == COPY_ID_OP || gated == ACCEPT_SEAL_OP => {
                let keep = level >= super::RAFT_ORDERED_LEVEL;
                let hold = gated == COPY_ID_OP && level >= super::FIRST_FORM_LEVEL;
                let seed = gated == COPY_ID_OP && level >= super::REFORM_RECORD_LEVEL;
                let top_up = gated == COPY_ID_OP && level >= super::JOINT_TOP_UP_LEVEL;
                Ok(edit_command_json(command, |object| {
                    let mut edited = if keep {
                        object.insert("keep_ordered".to_string(), true.into()) != Some(true.into())
                    } else {
                        object.remove("keep_ordered").is_some()
                    };
                    edited |= if hold {
                        object.insert("hold_target".to_string(), true.into()) != Some(true.into())
                    } else {
                        object.remove("hold_target").is_some()
                    };
                    edited |= if seed {
                        object.insert("keep_seed".to_string(), true.into()) != Some(true.into())
                    } else {
                        object.remove("keep_seed").is_some()
                    };
                    edited |= flag_edit(object, "joint_top_up", top_up);
                    edited
                }))
            }
            _ => Ok(None),
        };
    }
    if op.as_deref() == Some(FINALIZE_OP) {
        let flags = [
            ("hold_unformed", level >= super::FIRST_FORM_LEVEL),
            ("hold_formed", level >= super::FORMED_SET_LEVEL),
            ("keep_counter", level >= super::TARGET_COUNTER_LEVEL),
        ];
        return Ok(edit_command_json(command, |object| {
            let mut edited = false;
            for (flag, on) in flags {
                edited |= if on {
                    object.insert(flag.to_string(), true.into()) != Some(true.into())
                } else {
                    object.remove(flag).is_some()
                };
            }
            edited
        }));
    }
    if op.as_deref() == Some(DELETE_NODE_OP) {
        // Settled either way: one sent with the flag below the level would
        // be refused by the members that cannot apply it.
        let flags = [
            ("forget_reports", level >= super::FORGET_REPORTS_LEVEL),
            ("needs_dead", level >= super::TENANT_KEY_REPORTS_LEVEL),
        ];
        return Ok(edit_command_json(command, |object| {
            let mut edited = false;
            for (flag, on) in flags {
                edited |= flag_edit(object, flag, on);
            }
            edited
        }));
    }
    if op.as_deref() == Some(ADD_KEY_OP) {
        return Ok(set_flag(
            command,
            "count",
            level >= super::TENANT_KEY_REPORTS_LEVEL,
        ));
    }
    if op.as_deref() == Some(REGISTER_OP) {
        // Below the level the rotated-from id goes too: a member that does
        // not know it would refuse the entry.
        let on = level >= super::TENANT_KEY_REPORTS_LEVEL;
        return Ok(edit_command_json(command, |object| {
            let mut edited = flag_edit(object, "dead_by_storage", on);
            if !on {
                edited |= object.remove("replaced_storage_id").is_some();
            }
            edited
        }));
    }
    if op.as_deref() != Some(IMPORT_STATE_OP) {
        return Ok(None);
    }
    let refuse = |needs: u16| {
        encode_result(&Err(MetaError::Conflict(format!(
            "an import needs every control-plane member at metadata version {needs}, \
             but the group is at {level}; {}",
            crate::store::UPGRADE_HINT
        ))))
    };
    if level < super::PLACED_LEVEL {
        return Err(refuse(super::PLACED_LEVEL));
    }
    let settled = edit_command_json(command, |object| {
        object.insert("mark_unplaced".to_string(), true.into());
        if level >= super::PLACEMENT_INCARNATION_LEVEL {
            object.insert("raise_incarnation".to_string(), true.into());
        }
        if level >= super::RESTORED_ORDERED_LEVEL {
            object.insert("lose_ordered".to_string(), true.into());
        }
        flag_edit(
            object,
            "fence_keys",
            level >= super::TENANT_KEY_REPORTS_LEVEL,
        );
        true
    });
    // One this build cannot decode is left for the apply to answer.
    if let Ok((_, needs)) = decode_command_with_level(settled.as_deref().unwrap_or(command))
        && needs > level
    {
        return Err(refuse(needs));
    }
    Ok(settled)
}

/// Set boolean `flag` in `command` when `on`, remove it otherwise.
/// `None` when it already reads that way.
fn set_flag(command: &[u8], flag: &str, on: bool) -> Option<Vec<u8>> {
    edit_command_json(command, |object| flag_edit(object, flag, on))
}

/// [`set_flag`] on a decoded command; whether it changed anything.
fn flag_edit(
    object: &mut serde_json::Map<String, serde_json::Value>,
    flag: &str,
    on: bool,
) -> bool {
    if on {
        object.insert(flag.to_string(), true.into()) != Some(true.into())
    } else {
        object.remove(flag).is_some()
    }
}

/// Whether `command` is an import, a node delete, a finalize, a switch
/// command, a copy id report, a floor report, a dead declaration, a
/// registration, a tenant key add or a tenant key report, read without
/// decoding what it carries.
pub fn depends_on_level(command: &[u8]) -> bool {
    op_of(command).is_some_and(|op| {
        op == IMPORT_STATE_OP
            || op == DELETE_NODE_OP
            || op == FINALIZE_OP
            || op == REGISTER_OP
            || op == ADD_KEY_OP
            || is_gated(&op)
    })
}

/// Whether a member may forward `command` over the peer `propose` route. An
/// import replaces the whole store, so only the operator's route proposes
/// one, on the leader itself. A command whose op cannot be read is refused
/// too, so nothing reaches apply that this check read differently.
///
/// Audit entries name the member that served each request. When the peer's
/// certificate names it (`caller`), every entry must name that member, so a
/// member cannot pass its records off as another's. Without peer mTLS the
/// name is the sender's word.
pub fn peer_may_propose(command: &[u8], caller: Option<u64>) -> bool {
    let Some(op) = op_of(command) else {
        return false;
    };
    if op == IMPORT_STATE_OP {
        return false;
    }
    match caller {
        Some(caller) if op == RECORD_AUDIT_OP => match decode_command_with_level(command) {
            Ok((MetaCommand::RecordAudit { entries }, _)) => {
                let caller = caller.to_string();
                entries.iter().all(|entry| entry.member == caller)
            }
            _ => false,
        },
        _ => true,
    }
}

/// A fleet feature finalize, which carries `hold_unformed` from level 45.
const FINALIZE_OP: &str = "finalize_fleet_feature";

/// A node delete, whose report stamps go from level 37.
const DELETE_NODE_OP: &str = "delete_node";

/// The commands of a shard's switch to Raft, by op.
const SWITCH_OPS: [&str; 3] = ["seal_shard", "accept_seal_report", "give_up_seal"];

/// A seal report, which starts the ordered list of epoch 0 from level 39.
const ACCEPT_SEAL_OP: &str = "accept_seal_report";

/// A broker's Raft copy id report, by op.
const COPY_ID_OP: &str = "record_raft_copy_id";

/// A broker's Raft offset floor report, by op.
const FLOORS_OP: &str = "record_raft_floors";

/// An operator's dead declaration, by op.
const DECLARE_DEAD_OP: &str = "declare_node_dead";

/// Audit entries, by op.
const RECORD_AUDIT_OP: &str = "record_audit";

/// A re-form's epoch compare and swap, by op.
const REFORM_EPOCH_OP: &str = "start_reformed_epoch";

/// A group of one's self re-form, by op.
const REFORM_ALONE_OP: &str = "start_alone_epoch";

/// An abandon's epoch compare and swap, by op.
const ABANDON_EPOCH_OP: &str = "abandon_raft_epoch";

/// A broker's registration, which refuses dead storage ids by storage id
/// alone from level 67.
const REGISTER_OP: &str = "register_node_in_fleet";

/// A tenant key add, which raises the key counter from level 67.
const ADD_KEY_OP: &str = "add_tenant_encryption_key";

/// The tenant key counter's start, by op.
const START_KEY_COUNTER_OP: &str = "start_tenant_key_counter";

/// A broker's tenant key census, by op.
const KEY_CENSUS_OP: &str = "record_tenant_key_census";

/// A tenant key version's retire, by op.
const RETIRE_KEY_OP: &str = "retire_tenant_encryption_key";

/// Ops of commands retired with the hybrid. A new command never takes one: an
/// older build's log may hold it, and members built from different commits
/// would apply that entry differently.
pub(crate) const RESERVED_OPS: &[&str] = &["adopt_elected_leader", "record_replica_report"];

/// Whether `op` is refused below its level and otherwise appended as sent.
fn is_gated(op: &str) -> bool {
    SWITCH_OPS.contains(&op)
        || op == COPY_ID_OP
        || op == FLOORS_OP
        || op == DECLARE_DEAD_OP
        || op == RECORD_AUDIT_OP
        || op == REFORM_EPOCH_OP
        || op == REFORM_ALONE_OP
        || op == ABANDON_EPOCH_OP
        || op == START_KEY_COUNTER_OP
        || op == KEY_CENSUS_OP
        || op == RETIRE_KEY_OP
}

/// A command's op. Decoded owned, so an escaped spelling still counts.
fn op_of(command: &[u8]) -> Option<String> {
    #[derive(Deserialize)]
    struct OpPeek {
        op: Option<String>,
    }
    serde_json::from_slice::<OpPeek>(command).ok()?.op
}

/// Replace the proposer's clock reading in `command` with `now_millis`.
///
/// `None` for every other command, so the caller proposes the original bytes.
///
/// Only a raw "what time is it" is rewritten, and right now that is only a
/// heartbeat's `at_millis`. Cutoffs are not: `ExpireStaleNodes` carries
/// `now - timeout`, and substituting `now` for it would expire the cluster.
/// The other proposer clock, `TakeRefreshToken`'s `now_secs`, is left alone
/// because the `expires_at` it is compared against was stamped by a proposer
/// too — fixing one half would not make that comparison single-clock.
pub fn restamp(command: &[u8], now_millis: u64) -> Option<Vec<u8>> {
    edit_command_json(command, |object| {
        match object.get("op").and_then(serde_json::Value::as_str) {
            Some(HEARTBEAT_OP) => {
                object.insert("at_millis".to_string(), now_millis.into());
                true
            }
            _ => false,
        }
    })
}

/// Decode a committed command. An unreadable command is an error *response*,
/// not a skip: every replica answers it identically, and the caller sees
/// exactly what the log holds that this build cannot honour.
///
/// A command carrying a field this build does not know is refused the same
/// way. Applying the rest would store something other than what the leader
/// stored, with nothing to show for it.
pub fn decode_command(bytes: &[u8]) -> Result<MetaCommand, MetaError> {
    decode_command_with_level(bytes).map(|(command, _)| command)
}

/// [`decode_command`], with the command's [`MetaCommand::version`] worked
/// out from the same decoding rather than serializing it again.
pub(crate) fn decode_command_with_level(bytes: &[u8]) -> Result<(MetaCommand, u16), MetaError> {
    if let Some(op) = op_of(bytes).filter(|op| RESERVED_OPS.contains(&op.as_str())) {
        return Err(MetaError::Unsupported(format!(
            "command {op} was retired with the hybrid"
        )));
    }
    let envelope: Envelope = serde_json::from_slice(bytes)
        .map_err(|err| MetaError::Unsupported(format!("undecodable command: {err}")))?;
    if envelope.v > COMMAND_VERSION {
        return Err(MetaError::Unsupported(format!(
            "command version {} is newer than this build's {}",
            envelope.v, COMMAND_VERSION
        )));
    }
    let original: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|err| MetaError::Unsupported(format!("undecodable command: {err}")))?;
    let decoded = serde_json::to_value(&envelope).expect("commands serialize by construction");
    let dropped = fields::dropped_fields(&original, &decoded);
    if !dropped.is_empty() {
        return Err(MetaError::Unsupported(format!(
            "command carries fields this build does not know: {}",
            dropped.join(", ")
        )));
    }
    // The envelope's own keys (`v`, `rid`) are in no command's table, so
    // they count as 0.
    let level = envelope
        .command
        .variant_level()
        .max(fields::level_of(&decoded));
    Ok((envelope.command, level))
}

/// Serialize a command's outcome for the Raft response channel.
pub fn encode_result(result: &MetaResult) -> Vec<u8> {
    serde_json::to_vec(result).expect("results serialize by construction")
}

pub fn decode_result(bytes: &[u8]) -> Result<MetaResult, MetaError> {
    serde_json::from_slice(bytes)
        .map_err(|err| MetaError::Internal(format!("undecodable result: {err}")))
}

#[cfg(test)]
mod tests;
