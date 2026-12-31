//! The write seam: every mutation is a [`MetaCommand`] handed to a
//! [`Propose`] port. A group proposes it to the Raft log, a standalone store
//! applies it in place, and both run the one apply function in
//! `store::apply`, so they cannot answer differently.
use async_trait::async_trait;

use crate::model::{Node, RaftGroupRecord, ShardAssignment};
use crate::store::export::ExportedState;
use crate::store::identity::GroupIdentity;
use crate::store::raft::command::{MetaCommand, MetaResponse};
use crate::store::raft::soft_state::LeaderRequest;
use crate::store::raft::{
    CACHE_INCARNATION_LEVEL, DELETED_NAMES_LEVEL, FENCE_STORAGE_LEVEL, LEARNER_LEVEL,
    MEMBER_STORAGE_LEVEL, MOUNT_LEVEL, PREVIOUS_GENERATION_LEVEL, REFUSED_BALLOT_LEVEL,
    SHARD_RENEWAL_LEVEL, STREAM_FENCE_LEVEL,
};
use crate::store::{ImportOutcome, StoreError, StoreResult};

#[async_trait]
pub(crate) trait Propose: Send + Sync {
    /// The metadata level the group can apply, for gating what is built.
    async fn group_level(&self) -> StoreResult<u16>;
    /// `command` at the current level, refused if some member cannot apply it.
    async fn propose(&self, command: MetaCommand) -> StoreResult<MetaResponse>;
    /// `command` at a level the caller already read and built it from, so a
    /// refresh in between cannot gate it on another.
    async fn propose_at(&self, level: u16, command: MetaCommand) -> StoreResult<MetaResponse>;
    /// Whether a create at `level` must carry the identity mark, so the
    /// apply refuses it if it reaches the log before the group's record.
    async fn needs_identity(&self, level: u16) -> StoreResult<bool>;
    /// The level every member reports, 0 for one that has not answered.
    async fn cluster_version(&self) -> u16;
    /// As [`Self::cluster_version`], or `None` while some member's level is
    /// unknown.
    async fn cluster_version_if_known(&self) -> Option<u16>;
    /// Whether the fleet has finalized `joint_fence`.
    async fn joint_fence(&self) -> StoreResult<bool>;
    /// Whether a replicated group sits behind this port. A store with no
    /// log settles incarnations at apply and has no leader's clock to defer
    /// to.
    fn in_group(&self) -> bool;
    /// A request only the metadata leader can answer, `None` when there is
    /// nothing to ask: a heartbeat, an expiry sweep and the reads that must
    /// not trail an acknowledged write fall back to this member's own copy.
    /// A leader that predates the request also answers `None`. A store with
    /// no group is its own leader.
    async fn ask_leader(&self, request: LeaderRequest) -> StoreResult<Option<MetaResponse>>;
    /// `node` with the last heartbeat this member saw as leader, if newer
    /// than the log holds. Unchanged without a group.
    fn overlay(&self, node: Node) -> Node;
    /// Whether this member can serve: the question readiness asks. Never
    /// costs a consensus round trip.
    async fn health(&self) -> StoreResult<()>;
    /// Whether state survives a restart.
    fn is_durable(&self) -> bool;
    /// A name for logs and metrics.
    fn backend_name(&self) -> &'static str;
    /// The identity the metadata group recorded at formation.
    async fn group_identity(&self) -> StoreResult<GroupIdentity>;
    /// Replace the whole store with `state`. A group writes it on its leader
    /// alone and never forwards it, so no member relays a whole-store
    /// replacement for another.
    async fn import_state(
        &self,
        state: ExportedState,
        overwrite: bool,
    ) -> StoreResult<ImportOutcome>;
    /// Accept `members` as lost for this member's Raft floor block.
    async fn waive_lost(
        &self,
        members: std::collections::BTreeSet<u64>,
        reason: String,
    ) -> StoreResult<()>;
    /// A single-use token issued before this instant counts as already used.
    /// A store with no group loses its record of used tokens at restart, so
    /// it answers its start; a group keeps the record in its log.
    fn jti_floor(&self) -> i64;
}

/// What a delete entry says about how it applies, by the level it is built
/// at: an entry that leaves a flag false applies as a member before that
/// level would, which keeps such a member identical.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DeleteFlags {
    pub(crate) take_shards: bool,
    pub(crate) incarnations: bool,
    pub(crate) unassign: bool,
    pub(crate) names: bool,
    pub(crate) fence: bool,
    pub(crate) fence_memory: bool,
    pub(crate) retire_keys: bool,
}

impl DeleteFlags {
    pub(crate) fn at(level: u16) -> Self {
        Self {
            take_shards: takes_shards_at(level),
            incarnations: decides_at(level),
            unassign: level >= SHARD_RENEWAL_LEVEL,
            names: level >= DELETED_NAMES_LEVEL,
            fence: level >= STREAM_FENCE_LEVEL,
            fence_memory: level >= super::raft::MEMORY_STREAM_FENCE_LEVEL,
            retire_keys: level >= super::raft::DELETED_TENANT_KEYS_LEVEL,
        }
    }
}

/// Whether a delete takes the deleted resources' shard assignments and
/// replica reports. Only once every member applies the delete that way;
/// before then the entry leaves them, on every member, as older members
/// do. A recreated name may then pick up the leftovers until the group
/// reaches the level.
pub(crate) fn takes_shards_at(level: u16) -> bool {
    let needs = MetaCommand::DeleteTenant {
        tenant_id: String::new(),
        take_shards: true,
        incarnations: false,
        unassign: false,
        names: false,
        fence: false,
        fence_memory: false,
        retire_keys: false,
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
pub(crate) fn decides_at(level: u16) -> bool {
    level >= CACHE_INCARNATION_LEVEL
}

/// The command answered with a payload its own definition rules out: a
/// version-skew bug between proposer and applier, worth a loud error over a
/// quiet wrong answer.
pub(crate) fn unexpected_shape(what: &'static str) -> StoreError {
    StoreError::Unexpected(anyhow::anyhow!(
        "raft response did not carry the expected {what}"
    ))
}

/// [`decides_at`] for an entry creating `caches`. A cache proposal
/// is a level-14 field, so an entry carrying one always decides from it,
/// and the level gate refuses it below 14 rather than sending it as an
/// older entry that would store the cache at 0.
pub(crate) fn caches_decide_at(level: u16, caches: &[crate::model::Cache]) -> bool {
    decides_at(level) || caches.iter().any(|cache| cache.incarnation != 0)
}

/// A mount is refused below [`MOUNT_LEVEL`] rather than dropped: a member
/// that does not know the field would store the stream unmounted, and its
/// copy would differ from the rest. Checked before anything is proposed.
pub(crate) fn require_mount_level(level: u16, mounting: bool) -> StoreResult<()> {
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
pub(crate) fn drop_unstorable_fence_ids(level: u16, assignment: &mut ShardAssignment) {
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
    // The Raft group record is built only by the apply; placement has none.
    assignment.raft = RaftGroupRecord::default();
}

/// The floor a rename past a refusal's ballot is written with at `level`; 0,
/// the next generation, below the level a skip needs. Under `joint_fence` a
/// broker that missed the generation a skip replaced has no set before the
/// new one, and its joint fence waits forever, so the skip waits for members
/// that record that generation. The constant is #2027's, which brings that
/// level.
pub(crate) fn honoured_at_least(at_least: u64, level: u16, joint_fence: bool) -> u64 {
    let needed = if joint_fence {
        PREVIOUS_GENERATION_LEVEL
    } else {
        REFUSED_BALLOT_LEVEL
    };
    if level >= needed { at_least } else { 0 }
}
