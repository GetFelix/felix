//! The write seam: every mutation is a [`MetaCommand`] handed to a
//! [`Propose`] port. A group proposes it to the Raft log, a standalone store
//! applies it in place, and both run the one apply function in
//! `store::apply`, so they cannot answer differently.
use async_trait::async_trait;

use crate::model::ShardAssignment;
use crate::store::apply::{Standalone, apply};
use crate::store::memory::InMemoryStore;
use crate::store::raft::command::{
    MetaCommand, MetaResponse, decode_command_with_level, encode_command, settle_for_level,
};
use crate::store::raft::{
    CACHE_INCARNATION_LEVEL, DELETED_NAMES_LEVEL, FENCE_STORAGE_LEVEL, LEARNER_LEVEL,
    MEMBER_STORAGE_LEVEL, MOUNT_LEVEL, PREVIOUS_GENERATION_LEVEL, REFUSED_BALLOT_LEVEL,
    SHARD_RENEWAL_LEVEL, STREAM_FENCE_LEVEL,
};
use crate::store::{StoreError, StoreResult};

/// The level a store with no group writes at: the newest, since no member
/// can lag it.
pub(crate) const NEWEST_METADATA: u16 = u16::MAX;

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
    /// Whether creates carry the incarnation they propose. A store with no
    /// log settles it at apply.
    fn stamps_incarnations(&self) -> bool;
}

#[async_trait]
impl Propose for InMemoryStore {
    async fn group_level(&self) -> StoreResult<u16> {
        Ok(NEWEST_METADATA)
    }

    async fn propose(&self, command: MetaCommand) -> StoreResult<MetaResponse> {
        self.propose_at(NEWEST_METADATA, command).await
    }

    async fn propose_at(&self, _level: u16, command: MetaCommand) -> StoreResult<MetaResponse> {
        // Settled as a leader settles an entry as it appends, so the flags
        // that depend on the level are what a group at this level sends.
        let settled = match settle_for_level(&encode_command(&command), NEWEST_METADATA) {
            Ok(Some(bytes)) => decode_command_with_level(&bytes)
                .map(|(command, _)| command)
                .map_err(StoreError::from)?,
            Ok(None) => command,
            Err(refused) => {
                return crate::store::raft::command::decode_result(&refused)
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

    fn stamps_incarnations(&self) -> bool {
        false
    }

    async fn cluster_version(&self) -> u16 {
        NEWEST_METADATA
    }

    async fn cluster_version_if_known(&self) -> Option<u16> {
        Some(NEWEST_METADATA)
    }

    async fn joint_fence(&self) -> StoreResult<bool> {
        Ok(
            crate::store::ControlPlaneStore::enabled_fleet_features(self)
                .await?
                .contains(felix_common::fleet::JOINT_FENCE.name()),
        )
    }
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
}

impl DeleteFlags {
    pub(crate) fn at(level: u16) -> Self {
        Self {
            take_shards: takes_shards_at(level),
            incarnations: decides_at(level),
            unassign: level >= SHARD_RENEWAL_LEVEL,
            names: level >= DELETED_NAMES_LEVEL,
            fence: level >= STREAM_FENCE_LEVEL,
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
    assignment.raft_copy_ids.clear();
    assignment.raft_target = None;
    assignment.raft_target_counter = 0;
    assignment.raft_floor = None;
    assignment.raft_formed = None;
    assignment.raft_voters = None;
    assignment.raft_ordered = None;
    assignment.raft_leader = None;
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
