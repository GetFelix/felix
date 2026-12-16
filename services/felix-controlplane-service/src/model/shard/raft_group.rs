//! The Raft group's part of a shard assignment.
//!
//! Everything here is decided by the store's apply from the reports brokers
//! send, never by placement. The fields are private to the shard model, so
//! code outside it can read a record but cannot fill one in: an assignment
//! built by placement carries an empty record, and the apply keeps or
//! replaces what was stored. The JSON is the same flat `raft_*` fields an
//! assignment always had.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{
    RaftBases, RaftFloor, RaftFormed, RaftLeader, RaftOrdered, RaftSeed, RaftTarget, RaftVoters,
};

fn is_zero_counter(value: &u64) -> bool {
    *value == 0
}

/// What a shard's Raft group has reported and been told, empty until the
/// shard has one.
#[derive(Debug, Default, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct RaftGroupRecord {
    /// The Raft copy id each broker in the set last reported for this shard,
    /// by node id. Only on a shard that switched to Raft; a broker that
    /// leaves the set loses its entry. Store-owned like `generation`: only a
    /// copy-id report writes it, and whatever a caller passes is replaced.
    /// Under Raft it needs metadata level 36.
    #[serde(
        rename = "raft_copy_ids",
        default,
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub(in crate::model::shard) copy_ids: BTreeMap<String, u64>,
    /// The voters the shard's Raft group should have: see [`RaftTarget`].
    /// Today only a copy-id report moves it; a set change will too once Raft
    /// shards are placed. Its counter counts within this record, at the
    /// stream's `incarnation`: a stream created again starts a new group and
    /// a new count. Store-owned like `generation`. Under Raft it needs
    /// metadata level 36.
    #[serde(
        rename = "raft_target",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(in crate::model::shard) target: Option<RaftTarget>,
    /// The highest target counter stored at the stream's `incarnation`,
    /// kept when a set change drops the target, so the next target's version
    /// is newer than any membership the group already made. Store-owned like
    /// `generation`. 0 when no set change has dropped a target. Under Raft it
    /// needs metadata level 50.
    #[serde(
        rename = "raft_target_counter",
        default,
        skip_serializing_if = "is_zero_counter"
    )]
    pub(in crate::model::shard) target_counter: u64,
    /// The highest committed log id the shard's Raft leaders reported at
    /// the stream's `incarnation`: see [`RaftFloor`]. Store-owned like
    /// `generation`: only a floor report raises it, a write at the same
    /// incarnation keeps it, and whatever a caller passes is replaced.
    /// Under Raft it needs metadata level 38.
    #[serde(
        rename = "raft_floor",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(in crate::model::shard) floor: Option<RaftFloor>,
    /// The stream incarnation and reform epoch whose Raft group a leader of
    /// the shard has reported from, so that group formed: see
    /// [`RaftFormed`]. Store-owned like `generation`: only a floor report
    /// sets it, a write at the same incarnation keeps it, and whatever a
    /// caller passes is replaced. Under Raft it needs metadata level 45.
    #[serde(
        rename = "raft_formed",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(in crate::model::shard) formed: Option<RaftFormed>,
    /// The voters a leader of the shard's Raft group last reported as
    /// committed: see [`RaftVoters`]. Store-owned like `raft_formed`: only a
    /// floor report sets it, a write at the same incarnation keeps it, and
    /// whatever a caller passes is replaced. Under Raft it needs metadata
    /// level 46.
    #[serde(
        rename = "raft_voters",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(in crate::model::shard) voters: Option<RaftVoters>,
    /// Every target ordered in the group's current epoch: see
    /// [`RaftOrdered`]. Store-owned like `generation`: started when the
    /// switch to Raft is recorded, appended with each new target, kept by a
    /// write at the same incarnation; whatever a caller passes is replaced.
    /// Under Raft it needs metadata level 39.
    #[serde(
        rename = "raft_ordered",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(in crate::model::shard) ordered: Option<RaftOrdered>,
    /// The voters the group's current epoch started with: see
    /// [`RaftSeed`]. Store-owned like `raft_ordered`: written with the
    /// epoch's first target, or by the re-form that starts the epoch, and
    /// kept by a write at the same incarnation. Under Raft it needs metadata
    /// level 47.
    #[serde(rename = "raft_seed", default, skip_serializing_if = "Option::is_none")]
    pub(in crate::model::shard) seed: Option<RaftSeed>,
    /// How each re-form of the group started its epoch: see [`RaftBases`].
    /// Store-owned: only a re-form appends to it. Under Raft it needs
    /// metadata level 47.
    #[serde(
        rename = "raft_bases",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(in crate::model::shard) bases: Option<RaftBases>,
    /// The broker the shard's Raft group last reported electing: see
    /// [`RaftLeader`]. Store-owned like `raft_voters`: only a floor report
    /// sets it, a write at the same incarnation keeps it, and whatever a
    /// caller passes is replaced. Left out of the view brokers read
    /// (`api::shard_assignments::routed`); a seal response carries the
    /// whole record, as it does the floor. Under Raft it needs metadata
    /// level 52.
    #[serde(
        rename = "raft_leader",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(in crate::model::shard) leader: Option<RaftLeader>,
}

impl RaftGroupRecord {
    /// Whether the shard has no Raft group state at all.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    pub fn copy_ids(&self) -> &BTreeMap<String, u64> {
        &self.copy_ids
    }

    pub fn target(&self) -> Option<&RaftTarget> {
        self.target.as_ref()
    }

    pub fn target_counter(&self) -> u64 {
        self.target_counter
    }

    pub fn floor(&self) -> Option<&RaftFloor> {
        self.floor.as_ref()
    }

    pub fn formed(&self) -> Option<&RaftFormed> {
        self.formed.as_ref()
    }

    pub fn voters(&self) -> Option<&RaftVoters> {
        self.voters.as_ref()
    }

    pub fn ordered(&self) -> Option<&RaftOrdered> {
        self.ordered.as_ref()
    }

    pub fn seed(&self) -> Option<&RaftSeed> {
        self.seed.as_ref()
    }

    pub fn bases(&self) -> Option<&RaftBases> {
        self.bases.as_ref()
    }

    pub fn leader(&self) -> Option<&RaftLeader> {
        self.leader.as_ref()
    }

    /// The record as brokers read it: without the per-node copy ids (they
    /// read those from the target, and the record's own would go out before
    /// the target's gate opens), the ordered targets and the reported
    /// leader, which no broker reads yet. Returns the target, which the
    /// caller sends as a versioned view instead.
    pub(crate) fn for_brokers(&mut self) -> Option<RaftTarget> {
        self.copy_ids.clear();
        self.ordered = None;
        self.leader = None;
        self.target.take()
    }
}

#[cfg(test)]
impl RaftGroupRecord {
    // Tests outside the shard model stand in for the apply.
    pub(crate) fn with_copy_ids(mut self, value: BTreeMap<String, u64>) -> Self {
        self.copy_ids = value;
        self
    }

    pub(crate) fn with_target(mut self, value: Option<RaftTarget>) -> Self {
        self.target = value;
        self
    }

    pub(crate) fn with_target_counter(mut self, value: u64) -> Self {
        self.target_counter = value;
        self
    }

    pub(crate) fn with_floor(mut self, value: Option<RaftFloor>) -> Self {
        self.floor = value;
        self
    }

    pub(crate) fn with_formed(mut self, value: Option<RaftFormed>) -> Self {
        self.formed = value;
        self
    }

    pub(crate) fn with_voters(mut self, value: Option<RaftVoters>) -> Self {
        self.voters = value;
        self
    }

    pub(crate) fn with_ordered(mut self, value: Option<RaftOrdered>) -> Self {
        self.ordered = value;
        self
    }

    pub(crate) fn with_seed(mut self, value: Option<RaftSeed>) -> Self {
        self.seed = value;
        self
    }

    pub(crate) fn with_bases(mut self, value: Option<RaftBases>) -> Self {
        self.bases = value;
        self
    }

    pub(crate) fn with_leader(mut self, value: Option<RaftLeader>) -> Self {
        self.leader = value;
        self
    }

    pub(crate) fn set_copy_ids(&mut self, value: BTreeMap<String, u64>) {
        self.copy_ids = value;
    }

    pub(crate) fn copy_ids_mut(&mut self) -> &mut BTreeMap<String, u64> {
        &mut self.copy_ids
    }

    pub(crate) fn set_target(&mut self, value: Option<RaftTarget>) {
        self.target = value;
    }

    pub(crate) fn target_mut(&mut self) -> &mut Option<RaftTarget> {
        &mut self.target
    }

    pub(crate) fn set_target_counter(&mut self, value: u64) {
        self.target_counter = value;
    }

    pub(crate) fn set_floor(&mut self, value: Option<RaftFloor>) {
        self.floor = value;
    }

    pub(crate) fn set_formed(&mut self, value: Option<RaftFormed>) {
        self.formed = value;
    }

    pub(crate) fn set_voters(&mut self, value: Option<RaftVoters>) {
        self.voters = value;
    }

    pub(crate) fn voters_mut(&mut self) -> &mut Option<RaftVoters> {
        &mut self.voters
    }

    pub(crate) fn set_ordered(&mut self, value: Option<RaftOrdered>) {
        self.ordered = value;
    }

    pub(crate) fn ordered_mut(&mut self) -> &mut Option<RaftOrdered> {
        &mut self.ordered
    }

    pub(crate) fn set_seed(&mut self, value: Option<RaftSeed>) {
        self.seed = value;
    }

    pub(crate) fn seed_mut(&mut self) -> &mut Option<RaftSeed> {
        &mut self.seed
    }

    pub(crate) fn set_bases(&mut self, value: Option<RaftBases>) {
        self.bases = value;
    }

    pub(crate) fn set_leader(&mut self, value: Option<RaftLeader>) {
        self.leader = value;
    }
}

#[cfg(test)]
mod tests;
