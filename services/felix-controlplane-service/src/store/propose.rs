//! The write seam: every mutation is a [`MetaCommand`] handed to a
//! [`Propose`] port. A group proposes it to the Raft log, a standalone store
//! applies it in place, and both run the one apply function in
//! `store::apply`, so they cannot answer differently.
use async_trait::async_trait;

use crate::store::apply::{Standalone, apply};
use crate::store::memory::InMemoryStore;
use crate::store::raft::command::{MetaCommand, MetaResponse};
use crate::store::raft::{
    CACHE_INCARNATION_LEVEL, DELETED_NAMES_LEVEL, SHARD_RENEWAL_LEVEL, STREAM_FENCE_LEVEL,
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
        apply(self, &Standalone, command)
            .await
            .map_err(StoreError::from)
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
