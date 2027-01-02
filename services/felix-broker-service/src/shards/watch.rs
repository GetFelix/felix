//! Broker-side view of which shards this node owns.
//!
//! Snapshot once, then follow changes from where the snapshot left off. The
//! control plane guarantees those two together describe every committed change
//! exactly once, so the interesting work here is what to do when that guarantee
//! stops holding: the broker fell behind the retention window, or the sequence
//! it was following reset under it.
//!
//! Both are recoverable, and both recover the same way — take a fresh snapshot.
//! What must never happen is carrying on from a checkpoint the control plane can
//! no longer honour, because that silently drops ownership changes and leaves
//! this broker serving shards it no longer owns.
//!
//! Changes are long-polled: the control plane holds the request until one
//! lands, so a fence or a cut-over reaches this broker as it is written rather
//! than at its next poll.
pub mod metrics;

use felix_common::random::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use felix_replication::controlplane_link::ControlPlaneLink;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, RwLock};
use tokio_util::sync::CancellationToken;

use crate::cluster::feed_cursor::{BehindCursor, Verdict};
use crate::shards::ShardKey;
use crate::shards::watch::metrics as mm;

/// Ceiling on poll backoff after a failure.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// How long the control plane may hold a changes request open. Under its own
/// 25 s cap, which sits under the idle timeout of common proxies.
pub(super) const LONG_POLL_WAIT: Duration = Duration::from_secs(20);

/// Slack on top of [`LONG_POLL_WAIT`] before a held request counts as failed.
/// Without a bound, a connection that died silently would stop the watch.
pub(super) const LONG_POLL_SLACK: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ShardAssignment {
    #[serde(flatten)]
    pub key: ShardKey,
    pub leader: String,
    #[serde(default)]
    pub replicas: Vec<String>,
    pub generation: u64,
    pub state: String,
    /// Where a move in progress is taking the shard, if it has a destination.
    #[serde(default)]
    pub successor: Option<String>,
    /// How the stream maps keys to shards, stamped by the control plane from
    /// the stream. Absent is modulo, which is all an older control plane knows.
    #[serde(default)]
    pub routing: felix_wire::routing::ShardRouting,
    /// Which incarnation of the stream or cache the assignment is for, stamped
    /// by the control plane from it. Absent is 0: one from before
    /// incarnations, or a control plane that predates them.
    #[serde(default)]
    pub incarnation: u64,
    /// The storage identity the replica report a failover was decided on
    /// named for each replica. Absent from every other assignment, and from a
    /// control plane that predates it. See
    /// [`felix_router::Route::fence_storage_ids`].
    #[serde(default)]
    pub fence_storage_ids: std::collections::BTreeMap<String, String>,
    /// The storage identity each member registered with, written on every
    /// placement write. Absent from a control plane that predates it. See
    /// [`felix_router::Route::member_storage_ids`].
    #[serde(default)]
    pub member_storage_ids: std::collections::BTreeMap<String, String>,
    /// A set change the control plane holds as pending: `leader` and
    /// `replicas` stay its own set until the leader reports its generation's
    /// start record acknowledged on a majority of both. Absent from every
    /// other assignment, and from a control plane that predates it.
    #[serde(default)]
    pub pending_set: Option<PendingSet>,
    /// The generation of the assignment this one replaced, when the control
    /// plane wrote it more than one generation up without an election: the
    /// set right before this generation is that assignment's. Absent from
    /// every other assignment, and from a control plane that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_generation: Option<u64>,
    /// Copies the control plane recorded as readmitted. Absent from every
    /// other assignment, and from a control plane that predates it. See
    /// [`felix_router::Route::readmitted`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub readmitted: Vec<Readmitted>,
    /// The voters a Raft shard's group should have. Absent for a hybrid
    /// shard, before every broker acknowledged the placement incarnation,
    /// and from a control plane that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<RaftTarget>,
    /// The control plane left the target out on purpose, so an absent
    /// `target` here says nothing about the shard. Absent from a control
    /// plane that predates it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub targets_withheld: bool,
    /// The control plane's record of the shard's group epoch. Absent reads
    /// as epoch 0, as the control plane's own floor check reads it. A shard
    /// restored from an export has none whatever its epoch (#2882).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed: Option<PlacedEpoch>,
    /// The Raft group the control plane has marked formed. Absent until a
    /// leader's floor report marks it, and from a control plane that
    /// predates it; the broker then keeps re-sending the group's floor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raft_formed: Option<RaftFormed>,
    /// The voters the control plane last took from a leader's floor report.
    /// Absent below the metadata level that stores them; a leader then
    /// keeps re-sending a formed group's floor until they show.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raft_voters: Option<RaftVoters>,
    /// How each re-form of the group started its epoch, as the control
    /// plane recorded them. A fresh copy placed past epoch 0 writes them
    /// into its `raft-epoch`. Absent at epoch 0 and from a control plane
    /// that predates them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raft_bases: Option<RaftBases>,
    /// The voters a re-form started the group's epoch with. A copy the
    /// re-form starts as a voter names them in its snapshot at the gap's
    /// end. Absent from a control plane that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raft_seed: Option<RaftVoters>,
    /// The floor a leader last reported. A group of one's re-form reads it
    /// for the plan's floor bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raft_floor: Option<RaftFloor>,
    /// Why the control plane named this leader, when a move it tracks did:
    /// `operator` for an operator's move. Absent otherwise, and from a
    /// control plane that predates it, which reads as placement's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_reason: Option<String>,
}

/// The control plane's record of the brokers placed in a shard's group
/// epoch. Only a group of one reads the brokers, to see it is alone.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct PlacedEpoch {
    pub epoch: u64,
    /// Empty from a control plane that does not send them, which no group
    /// of one reads as alone.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub brokers: std::collections::BTreeSet<String>,
}

/// The floor a leader last reported for a group, as the control plane's
/// re-form checks it.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub struct RaftFloor {
    pub incarnation: u64,
    /// The highest committed index of any epoch.
    pub offset_floor: u64,
    pub epoch: u64,
    pub index: u64,
    /// The highest committed next offset of any epoch. `None` from a
    /// control plane that keeps none yet, which reads as `offset_floor + 1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<u64>,
}

/// The stream incarnation and group epoch of a Raft group the control
/// plane has marked formed.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub struct RaftFormed {
    pub incarnation: u64,
    pub epoch: u64,
}

/// [`ShardAssignment::raft_bases`]: the group is at epoch `bases.len()`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct RaftBases {
    pub incarnation: u64,
    pub bases: Vec<RaftEpochBase>,
}

/// One re-form's base: its last log id, none for an empty base, the
/// epoch's first index and, when recorded, its first offset and the end of
/// the offsets it lost.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub struct RaftEpochBase {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_last: Option<RaftLogId>,
    pub first_index: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_offset: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lost_end: Option<u64>,
}

/// A log id with its group epoch.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub struct RaftLogId {
    pub index: u64,
    pub epoch: u64,
    pub term: u64,
}

/// The voters of a Raft group as the control plane last took them.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct RaftVoters {
    pub incarnation: u64,
    pub epoch: u64,
    #[serde(default)]
    pub index: u64,
    /// Copy id by node id.
    pub members: std::collections::BTreeMap<String, u64>,
    /// On a re-formed epoch's seed, each placed broker's part of the plan by
    /// node id, as the epoch write committed it.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub starts: std::collections::BTreeMap<String, felix_storage::raft_copy::WireStart>,
}

/// A Raft shard's target as the control plane sends it.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct RaftTarget {
    pub version: RaftTargetVersion,
    /// Copy id by node id.
    pub members: std::collections::BTreeMap<String, u64>,
}

/// Compared by `incarnation`, then `counter`.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct RaftTargetVersion {
    pub incarnation: u64,
    pub counter: u64,
}

/// One entry of [`ShardAssignment::readmitted`].
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct Readmitted {
    pub node: String,
    pub storage_id: String,
    pub generation: u64,
    pub offset: u64,
}

/// The set a cut-over is moving a shard to, and the generation that wrote it.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct PendingSet {
    pub replicas: Vec<String>,
    pub generation: u64,
}

impl ShardAssignment {
    /// An operator move named `leader`: its group's leader hands over even
    /// with a voter not answering, while a majority is caught up.
    pub(crate) fn leader_by_operator(&self) -> bool {
        self.move_reason.as_deref() == Some("operator")
    }

    /// The group epoch the control plane's record is at. Without a record,
    /// as for a shard restored from an export, it is the number of bases
    /// recorded at this incarnation: only a re-form adds one, so 0 means
    /// the group never re-formed as far as the record knows (#2882).
    pub fn group_epoch(&self) -> u64 {
        match &self.placed {
            Some(placed) => placed.epoch,
            None => self
                .incarnation_bases()
                .map_or(0, |bases| bases.len() as u64),
        }
    }

    /// The voters the control plane last took from the group's leader, when
    /// they are for the incarnation and epoch the shard is at.
    pub(crate) fn reported_voters(&self) -> Option<&RaftVoters> {
        self.raft_voters.as_ref().filter(|voters| {
            voters.incarnation == self.incarnation && voters.epoch == self.group_epoch()
        })
    }

    /// Whether the newest view withheld the Raft target while none is held
    /// here, so the group cannot form yet. The control plane decides
    /// withholding at read time and writes no change when it stops, so only a
    /// fresh read shows the target.
    fn withheld_untargeted(&self) -> bool {
        self.targets_withheld
            && self.target.is_none()
            // Both kinds form a group only on the stored target.
            && matches!(
                self.key.kind,
                crate::shards::ShardKind::Stream | crate::shards::ShardKind::Cache
            )
    }

    /// Whether the voters held here leave out the leader placement names: a
    /// move is bringing it in, or has. The control plane stores the voters a
    /// leader reports without writing a change, so only a fresh read shows
    /// that the move finished. Until one does, requests here go to a voter of
    /// the old set (#3992).
    fn leader_not_reported_voting(&self) -> bool {
        self.reported_voters()
            .is_some_and(|voters| !voters.members.contains_key(&self.leader))
    }

    /// The bases of every re-form up to [`Self::group_epoch`], when the
    /// record is past epoch 0 and holds one per epoch at this incarnation.
    pub fn epoch_bases(&self) -> Option<Vec<felix_storage::raft_copy::EpochBase>> {
        let epoch = self.group_epoch();
        let bases = self
            .incarnation_bases()
            .filter(|bases| epoch > 0 && bases.len() as u64 == epoch)?;
        Some(
            bases
                .iter()
                .map(|base| felix_storage::raft_copy::EpochBase {
                    base_last: base
                        .base_last
                        .map(|last| felix_storage::raft_copy::EpochLogId {
                            index: last.index,
                            epoch: last.epoch,
                            term: last.term,
                        }),
                    first_index: base.first_index,
                    first_offset: base.first_offset,
                    lost_end: base.lost_end,
                })
                .collect(),
        )
    }

    fn incarnation_bases(&self) -> Option<&[RaftEpochBase]> {
        self.raft_bases
            .as_ref()
            .filter(|held| held.incarnation == self.incarnation)
            .map(|held| held.bases.as_slice())
    }

    /// The control plane has told the leader to stop serving at this
    /// generation so the shard can move.
    pub fn is_draining(&self) -> bool {
        self.state == "draining"
    }
}

#[derive(Debug, Clone, Deserialize)]
struct ShardAssignmentChange {
    seq: u64,
    #[serde(default)]
    op: ChangeOp,
    key: ShardKey,
    assignment: Option<ShardAssignment>,
}

/// What kind of write a change records.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum ChangeOp {
    /// The first assignment of a shard the control plane had none for.
    Assigned,
    #[default]
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
struct SnapshotResponse {
    items: Vec<SnapshotItem>,
    next_seq: u64,
    /// The tenants `items` name that have an encryption key. Absent from a
    /// control plane that predates it: no claim.
    #[serde(default)]
    encrypting_tenants: Vec<String>,
    /// The tenant key counter as of `encrypting_tenants`. Absent from a
    /// control plane that predates it.
    #[serde(default)]
    encrypting_tenants_seq: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct SnapshotItem {
    #[serde(flatten)]
    assignment: ShardAssignment,
    /// The control plane wrote this as the shard's first assignment. Absent
    /// from a control plane that predates it, which leaves a joint fence
    /// with no set before waiting instead of fencing the new set alone.
    #[serde(default)]
    first_assignment: bool,
    /// The set of the assignment right before this one, from the control
    /// plane's change log (#2024). Absent from a control plane that predates
    /// it, or when the log no longer holds it.
    #[serde(default)]
    previous: Option<PreviousSet>,
}

/// The set of the assignment a snapshot item replaced.
#[derive(Debug, Clone, Deserialize)]
struct PreviousSet {
    generation: u64,
    leader: String,
    #[serde(default)]
    replicas: Vec<String>,
    #[serde(default)]
    successor: Option<String>,
    #[serde(default)]
    fence_storage_ids: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    member_storage_ids: std::collections::BTreeMap<String, String>,
}

impl PreviousSet {
    /// As the assignment it was, for [`prior_of`] to check against `item`.
    fn before(self, item: &ShardAssignment) -> ShardAssignment {
        ShardAssignment {
            key: item.key.clone(),
            leader: self.leader,
            replicas: self.replicas,
            generation: self.generation,
            state: String::new(),
            successor: self.successor,
            routing: Default::default(),
            incarnation: item.incarnation,
            fence_storage_ids: self.fence_storage_ids,
            member_storage_ids: self.member_storage_ids,
            pending_set: None,
            previous_generation: None,
            readmitted: Default::default(),
            target: None,
            targets_withheld: false,
            raft_formed: None,
            raft_voters: None,
            raft_bases: None,
            raft_seed: None,
            raft_floor: None,
            move_reason: None,
            placed: None,
        }
    }
}

#[derive(Debug, Deserialize)]
struct ChangesResponse {
    items: Vec<ShardAssignmentChange>,
    next_seq: u64,
    /// As in [`SnapshotResponse`].
    #[serde(default)]
    encrypting_tenants: Vec<String>,
    /// The tenant key counter as of `encrypting_tenants`. Absent from a
    /// control plane that predates it.
    #[serde(default)]
    encrypting_tenants_seq: Option<u64>,
}

/// Callback invoked whenever a watch poll reaches the control plane, so Raft
/// blank-copy admissions stay live during slow `take` passes and `Behind` polls
/// (#2927).
struct AdmitRefresh(Arc<dyn Fn(tokio::time::Instant) + Send + Sync>);

impl std::fmt::Debug for AdmitRefresh {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AdmitRefresh(..)")
    }
}

/// What this broker currently believes about shard ownership.
///
/// Shared, so the ingress path can ask "do I own this shard?" without touching
/// the control plane.
#[derive(Debug, Default)]
pub struct ShardOwnership {
    assignments: HashMap<ShardKey, ShardAssignment>,
    /// The set each shard had right before its current assignment, where this
    /// broker saw that step. A joint fence takes the set it leaves from here.
    priors: HashMap<ShardKey, felix_router::PriorSet>,
    /// A whole snapshot from the control plane has been taken in this
    /// process, so `assignments` is every shard it holds and not just the
    /// changes seen so far, or routes seeded from the control-plane view.
    seeded: bool,
    /// When the request behind the newest answer applied here started.
    as_of: Option<tokio::time::Instant>,
    /// When the newest poll that reached the control plane started (including
    /// `Progress::Behind`), used to keep Raft admissions live (#2927).
    admitted_as_of: Option<tokio::time::Instant>,
    /// Optional live refresher wired to the Raft runtime so admissions do not
    /// lapse while a long `take` pass is still running (#2927).
    admit_refresh: Option<AdmitRefresh>,
    /// The feed seq the newest answer applied here brought this view to.
    checkpoint: Option<u64>,
    /// Bumped after every change to `assignments` or `seeded`, so a reader
    /// can tell nothing moved without taking the lock.
    changes: Arc<AtomicU64>,
    /// Off-placement Raft shards with members still open here (#3195), so
    /// the watch rereads snapshots to pick up in-place `raft_voters` updates.
    unplaced: Option<Arc<parking_lot::Mutex<HashSet<ShardKey>>>>,
}

impl ShardOwnership {
    /// A count that moves after every change to the assignments or to
    /// [`Self::is_seeded`]. Read before reading the assignments: a change
    /// made after the read then shows on the next one.
    pub(crate) fn changes(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.changes)
    }

    fn changed(&self) {
        self.changes.fetch_add(1, Ordering::Release);
    }

    /// When the request behind the newest answer applied here started: every
    /// change the control plane committed before then is in this view.
    pub(crate) fn as_of(&self) -> Option<tokio::time::Instant> {
        self.as_of
    }

    /// When the newest poll that reached the control plane started, for Raft
    /// admission liveness (#2927).
    pub(crate) fn admitted_as_of(&self) -> Option<tokio::time::Instant> {
        self.admitted_as_of.or(self.as_of)
    }

    /// Register a callback invoked whenever a poll reaches the control plane
    /// so Raft admissions are extended even while a `take` pass is running.
    pub(crate) fn set_admit_refresh(
        &mut self,
        refresh: Arc<dyn Fn(tokio::time::Instant) + Send + Sync>,
    ) {
        if let Some(started) = self.admitted_as_of() {
            refresh(started);
        }
        self.admit_refresh = Some(AdmitRefresh(refresh));
    }

    /// The feed seq this view is caught up to, as of the same answer.
    pub(crate) fn checkpoint(&self) -> Option<u64> {
        self.checkpoint
    }

    /// Record that a poll started at `started` reached the control plane (e.g.
    /// `Progress::Behind`) without advancing `as_of` or `checkpoint` (#2927).
    pub(crate) fn reached(&mut self, started: tokio::time::Instant) {
        self.admitted_as_of = Some(self.admitted_as_of.map_or(started, |was| was.max(started)));
        if let Some(refresh) = &self.admit_refresh {
            (refresh.0)(started);
        }
    }

    pub(crate) fn answered(&mut self, started: tokio::time::Instant, seq: u64) {
        self.as_of = Some(self.as_of.map_or(started, |was| was.max(started)));
        self.checkpoint = Some(seq);
        self.reached(started);
    }

    /// Apply a change, ignoring one that would move a shard backwards.
    ///
    /// Returns whether anything changed. A duplicate delivery is therefore
    /// harmless, and a stale generation — from a retry, a reordered poll, or a
    /// control plane that was behind — cannot roll ownership back. A change at
    /// the held generation and set updates only the Raft target view
    /// ([`target_view`]): the control plane stores targets in place.
    ///
    /// Assignments are ordered by incarnation first, as the lifecycle orders
    /// them: a recreated stream's or cache's shard is a new one, and its first
    /// generation can be below the deleted one's after a control-plane
    /// restore rewound the change seq it starts at.
    pub fn apply(&mut self, key: &ShardKey, assignment: Option<ShardAssignment>) -> bool {
        match assignment {
            Some(next) => {
                if let Some(current) = self.assignments.get_mut(key)
                    && (next.incarnation, next.generation)
                        <= (current.incarnation, current.generation)
                {
                    let target = target_view(current, &next);
                    let retargeted = target.is_some();
                    if let Some((target, withheld)) = target {
                        current.target = target;
                        current.targets_withheld = withheld;
                    }
                    let reformed = take_reformed_epoch(current, &next);
                    let seeded = take_epoch_seed(current, &next);
                    let raised = take_raised_floor(current, &next);
                    let voters = take_reported_voters(current, &next);
                    if retargeted || reformed || seeded || raised || voters {
                        self.changed();
                        return true;
                    }
                    mm::record_stale_change();
                    return false;
                }
                let prior = prior_of(self.assignments.get(key), &next);
                self.set_prior(key, prior);
                self.assignments.insert(key.clone(), next);
                self.changed();
                true
            }
            None => {
                self.priors.remove(key);
                let removed = self.assignments.remove(key).is_some();
                if removed {
                    self.changed();
                }
                removed
            }
        }
    }

    /// Apply a shard's first assignment after the control plane had none,
    /// which replaces whatever this broker still holds for it.
    ///
    /// Deleting a stream drops its assignments without a change for each, so
    /// the deleted stream's assignment is still here when the recreated one's
    /// arrives. Without incarnations both are at incarnation 0, and the new
    /// one starts at generation 0, below what a moved shard had reached: by
    /// [`Self::apply`]'s order it would be stale, and this broker would keep
    /// leading a shard of a stream that no longer exists (#1435).
    pub(crate) fn assign_afresh(&mut self, key: &ShardKey, next: ShardAssignment) -> bool {
        if let Some(current) = self.assignments.get(key)
            && next.incarnation < current.incarnation
        {
            mm::record_stale_change();
            return false;
        }
        // The control plane had no assignment: nothing came before this one,
        // unless the same incarnation's logs carry on from a deleted stream.
        // Incarnation 0 can always be such a recreate (a restart or snapshot
        // may have dropped the deleted one), so it is never first.
        let first = next.incarnation > 0
            && self
                .assignments
                .get(key)
                .is_none_or(|current| next.incarnation > current.incarnation);
        let prior = first.then_some(felix_router::PriorSet {
            generation: next.generation,
            before: None,
        });
        self.set_prior(key, prior);
        self.assignments.insert(key.clone(), next);
        self.changed();
        true
    }

    fn set_prior(&mut self, key: &ShardKey, prior: Option<felix_router::PriorSet>) {
        match prior {
            Some(prior) => self.priors.insert(key.clone(), prior),
            None => self.priors.remove(key),
        };
    }

    /// Apply a page of changes in order. Returns whether anything changed.
    fn apply_changes(&mut self, changes: &[ShardAssignmentChange]) -> bool {
        let mut changed = false;
        for change in changes {
            changed |= match (&change.assignment, change.op) {
                (Some(next), ChangeOp::Assigned) => self.assign_afresh(&change.key, next.clone()),
                (assignment, _) => self.apply(&change.key, assignment.clone()),
            };
        }
        changed
    }

    /// Replace everything with a snapshot.
    ///
    /// Counts no renewal. A shard the snapshot has at a lower generation may
    /// be a recreate, but it may as well be a restored or lagging control
    /// plane, and reopening on that would serve a generation a newer leader
    /// has written past.
    pub fn reset(&mut self, items: Vec<ShardAssignment>) {
        self.reset_marked(items, &HashSet::default());
    }

    /// [`Self::reset`], with the shards whose snapshot item the control plane
    /// marked as their first assignment. Such a shard records nothing before
    /// it, as [`Self::assign_afresh`] does for an `assigned` change, on the
    /// same terms: never at incarnation 0, and not at an incarnation this
    /// broker already held it at.
    pub(crate) fn reset_marked(&mut self, items: Vec<ShardAssignment>, first: &HashSet<ShardKey>) {
        self.reset_seeded(items, first, &HashMap::default());
    }

    /// [`Self::reset_marked`], with the assignment the control plane's change
    /// log holds right before each item (#2024). A shard this broker did not
    /// hold right before takes its set before from there, as it would from
    /// the change it watched.
    pub(crate) fn reset_seeded(
        &mut self,
        items: Vec<ShardAssignment>,
        first: &HashSet<ShardKey>,
        previous: &HashMap<ShardKey, ShardAssignment>,
    ) {
        let mut items = items;
        // A withheld item says nothing of the target, so the one held for
        // the same set stays, marked withheld, as a withheld change leaves it.
        for next in items.iter_mut().filter(|next| next.targets_withheld) {
            if let Some(current) = self.assignments.get(&next.key)
                && same_set(current, next)
            {
                next.target.clone_from(&current.target);
            }
        }
        let mut priors = HashMap::default();
        for next in &items {
            let current = self.assignments.get(&next.key);
            let marked_first = first.contains(&next.key)
                && next.incarnation > 0
                && current.is_none_or(|current| next.incarnation > current.incarnation);
            let prior = match current {
                // The same assignment again: what came before it still did.
                Some(current) if current == next => self.priors.get(&next.key).cloned(),
                _ if marked_first => Some(felix_router::PriorSet {
                    generation: next.generation,
                    before: None,
                }),
                _ => prior_of(current, next).or_else(|| prior_of(previous.get(&next.key), next)),
            };
            if let Some(prior) = prior {
                priors.insert(next.key.clone(), prior);
            }
        }
        self.priors = priors;
        self.assignments = items
            .into_iter()
            .map(|assignment| (assignment.key.clone(), assignment))
            .collect();
        self.changed();
    }

    /// The set each shard had right before its current assignment, where this
    /// broker saw it, keyed for the routing table.
    pub(crate) fn priors(&self) -> HashMap<felix_router::ShardKey, felix_router::PriorSet> {
        self.priors
            .iter()
            .map(|(key, prior)| (crate::shards::routing::to_router_key(key), prior.clone()))
            .collect()
    }

    /// [`Self::reset_marked`] with a snapshot the control plane answered in
    /// this process. Only this counts as seeded: routes a start took from the
    /// control-plane view are not an answer the control plane gave since.
    pub(crate) fn reset_from_control_plane(
        &mut self,
        items: Vec<ShardAssignment>,
        first: &HashSet<ShardKey>,
        previous: &HashMap<ShardKey, ShardAssignment>,
    ) {
        self.seeded = true;
        self.reset_seeded(items, first, previous);
    }

    /// Whether the control plane's snapshot has been taken. See
    /// [`Self::reset_from_control_plane`].
    pub(crate) fn is_seeded(&self) -> bool {
        self.seeded
    }

    /// Everything this broker currently believes about ownership.
    pub fn assignments(&self) -> &HashMap<ShardKey, ShardAssignment> {
        &self.assignments
    }

    pub fn get(&self, key: &ShardKey) -> Option<&ShardAssignment> {
        self.assignments.get(key)
    }

    /// Whether `node_id` leads this shard.
    pub fn is_leader(&self, key: &ShardKey, node_id: &str) -> bool {
        self.assignments
            .get(key)
            .is_some_and(|assignment| assignment.leader == node_id)
    }

    pub fn len(&self) -> usize {
        self.assignments.len()
    }

    pub fn is_empty(&self) -> bool {
        self.assignments.is_empty()
    }

    /// Register the engine's set of off-placement open Raft shards so the
    /// watch rereads snapshots until they learn of removal (#3195).
    pub(crate) fn set_unplaced(&mut self, unplaced: Arc<parking_lot::Mutex<HashSet<ShardKey>>>) {
        self.unplaced = Some(unplaced);
    }

    /// The shards a snapshot can show something about that the change feed
    /// will not send.
    fn awaiting_reread(&self) -> impl Iterator<Item = &ShardKey> {
        let unplaced = self.unplaced.as_ref().map(|set| set.lock());
        self.assignments
            .iter()
            .filter(move |(key, held)| {
                held.withheld_untargeted()
                    || held.leader_not_reported_voting()
                    || unplaced.as_ref().is_some_and(|set| set.contains(*key))
            })
            .map(|(key, _)| key)
    }
}

/// Whether `next` is at `current`'s incarnation, generation and set.
fn same_set(current: &ShardAssignment, next: &ShardAssignment) -> bool {
    (
        next.incarnation,
        next.generation,
        &next.leader,
        &next.replicas,
    ) == (
        current.incarnation,
        current.generation,
        &current.leader,
        &current.replicas,
    )
}

/// Take the Raft record of `next`, a change at or below `current`'s
/// incarnation and generation, when it is at a later group epoch. A
/// re-form's epoch write lands in place, at the generation the shard
/// already has; dropped, the broker never learns the epoch and its stopped
/// copies never start. The epoch only grows within an incarnation, so a
/// later one is never a late copy. The set is not taken from it.
fn take_reformed_epoch(current: &mut ShardAssignment, next: &ShardAssignment) -> bool {
    if next.incarnation != current.incarnation || next.group_epoch() <= current.group_epoch() {
        return false;
    }
    current.placed.clone_from(&next.placed);
    current.raft_bases.clone_from(&next.raft_bases);
    current.raft_seed.clone_from(&next.raft_seed);
    current.raft_formed = next.raft_formed;
    current.raft_voters.clone_from(&next.raft_voters);
    true
}

/// Take `next`'s seed for the held epoch when none is held for it. An
/// abandon starts its epoch with no seed, and the first copy id report
/// writes one in place at the same generation and epoch; dropped, no blank
/// copy ever starts. The control plane seeds an epoch once, so a held seed
/// is never replaced.
fn take_epoch_seed(current: &mut ShardAssignment, next: &ShardAssignment) -> bool {
    let epoch = current.group_epoch();
    if next.incarnation != current.incarnation || next.group_epoch() != epoch {
        return false;
    }
    let Some(seed) = next
        .raft_seed
        .as_ref()
        .filter(|seed| seed.incarnation == current.incarnation && seed.epoch == epoch)
    else {
        return false;
    };
    let held = current
        .raft_seed
        .as_ref()
        .is_some_and(|held| held.incarnation == current.incarnation && held.epoch == epoch);
    if held {
        return false;
    }
    current.raft_seed = Some(seed.clone());
    true
}

/// Take `next`'s Raft floor when it is past the held one at the same
/// incarnation. A leader's floor report is stored in place, within an
/// epoch as well as across one, so this is apart from the epoch check: a
/// floor held stale makes a re-form plan from it refused as `FloorRaised`.
/// The control plane only raises a floor, by epoch then index, so a lower
/// one is a late copy.
fn take_raised_floor(current: &mut ShardAssignment, next: &ShardAssignment) -> bool {
    let Some(floor) = next
        .raft_floor
        .filter(|floor| floor.incarnation == current.incarnation)
    else {
        return false;
    };
    let raised = current
        .raft_floor
        .filter(|held| held.incarnation == current.incarnation)
        .is_none_or(|held| (floor.epoch, floor.index) > (held.epoch, held.index));
    if raised {
        current.raft_floor = Some(floor);
    }
    raised
}

/// Take `next`'s reported Raft voters when they are for the held incarnation
/// and epoch and at least as new by log index (#3195).
fn take_reported_voters(current: &mut ShardAssignment, next: &ShardAssignment) -> bool {
    let epoch = current.group_epoch();
    if next.incarnation != current.incarnation || next.group_epoch() != epoch {
        return false;
    }
    let Some(voters) = next
        .raft_voters
        .as_ref()
        .filter(|voters| voters.incarnation == current.incarnation && voters.epoch == epoch)
    else {
        return false;
    };
    let newer = match &current.raft_voters {
        None => true,
        Some(held) if held.incarnation != current.incarnation || held.epoch != epoch => true,
        Some(held) => held.index < voters.index || (held.index == voters.index && held != voters),
    };
    if newer {
        current.raft_voters = Some(voters.clone());
    }
    newer
}

/// The target fields to hold after `next`, a change at `current`'s
/// incarnation and generation, or `None` to drop it. The control plane
/// stores a Raft target in place, at the generation placement wrote, so
/// such a change is how a target reaches the broker. Only the same set's
/// target counts. A withheld view marks the held one unknown; an open view
/// takes a newer target or confirms the one held; an older one is a late
/// copy.
fn target_view(
    current: &ShardAssignment,
    next: &ShardAssignment,
) -> Option<(Option<RaftTarget>, bool)> {
    if !same_set(current, next) {
        return None;
    }
    if next.targets_withheld {
        return (!current.targets_withheld).then(|| (current.target.clone(), true));
    }
    let held = current.target.as_ref().map(|held| held.version);
    match &next.target {
        Some(target) if held.is_none_or(|held| target.version > held) => {
            Some((Some(target.clone()), false))
        }
        Some(target) if held == Some(target.version) && current.targets_withheld => {
            Some((current.target.clone(), false))
        }
        None if held.is_none() && current.targets_withheld => Some((None, false)),
        _ => None,
    }
}

/// What came before `next`, when `current` is the assignment right before it:
/// the same incarnation one generation down. A write raises the generation by
/// one, except an adoption, which lands at the elected generation: the set
/// before that one is left unknown here. A rename past a ballot also skips
/// generations, and the control plane says so by naming the one it replaced
/// (`previous_generation`, #2024): nothing was recorded in between.
fn prior_of(
    current: Option<&ShardAssignment>,
    next: &ShardAssignment,
) -> Option<felix_router::PriorSet> {
    let current = current?;
    let follows = current.generation.checked_add(1) == Some(next.generation)
        || (next.previous_generation == Some(current.generation)
            && current.generation < next.generation);
    (current.incarnation == next.incarnation && follows).then(|| felix_router::PriorSet {
        generation: next.generation,
        before: Some(std::sync::Arc::new(felix_router::PlacedSet {
            leader: current.leader.clone(),
            replicas: current.replicas.clone(),
            successor: current.successor.clone(),
            storage_ids: current.fence_storage_ids.clone(),
            member_storage_ids: current.member_storage_ids.clone(),
        })),
    })
}

/// Why the broker must take a fresh snapshot rather than keep polling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resync {
    /// Changes before the first returned one were evicted from the window.
    GapInHistory,
    /// The control plane's sequence is behind our checkpoint: it restarted
    /// onto a store that does not persist the sequence, or the answer came
    /// from a lagging Raft member. The watch only resyncs once it has stayed
    /// behind for `feed_cursor::RESET_AFTER`.
    SequenceReset,
}

/// Decide whether a changes response can be applied as-is.
///
/// Split out from the polling loop because this is the part that is easy to get
/// wrong and easy to test: every branch is a way to silently lose an ownership
/// change.
pub fn check_continuity(since: u64, first_seq: Option<u64>, next_seq: u64) -> Option<Resync> {
    if next_seq < since {
        return Some(Resync::SequenceReset);
    }
    match first_seq {
        // A first change above where we asked means the ones between were
        // evicted while we were away.
        Some(seq) if seq > since => Some(Resync::GapInHistory),
        // Nothing returned, but the log has moved past us: the whole span was
        // evicted rather than being empty.
        None if next_seq > since => Some(Resync::GapInHistory),
        _ => None,
    }
}

/// Called with each tenant an assignment answer names as encrypting, and the
/// control plane's tenant key counter as of that when it sent one, before
/// the answer's assignments are taken.
pub type TenantEncrypts = Arc<dyn Fn(&str, Option<u64>) + Send + Sync>;

fn note_encrypting(encrypts: &Option<TenantEncrypts>, tenants: &[String], seq: Option<u64>) {
    if let Some(encrypts) = encrypts {
        for tenant in tenants {
            encrypts(tenant, seq);
        }
    }
}

/// Follow shard ownership until `shutdown` fires.
///
/// Never returns an error: the control plane being unreachable is not a reason
/// for a broker to stop serving what it already owns. Failures back off, and are
/// visible through `felix_broker_shard_watch_failures_total`.
///
/// `changed` is notified after every snapshot and every batch of changes that
/// moved something, so the routing feed acts on it now rather than at its
/// next tick.
///
/// With `reread_unsent`, set on a broker that runs Raft shards, a view that
/// waits on something the control plane stores without a change is read again
/// by a snapshot, an `interval` later and then backing off per shard to
/// [`MAX_REREAD`], until nothing waits: a withheld target this broker holds none for, or the
/// voters of a move to a leader outside the set. Polls go on between them.
///
/// `encrypts` hears of each tenant the feed names as encrypting before a
/// shard of it can open here.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    link: impl ControlPlaneLink,
    // Held rather than copied: this task outlives many token lifetimes, and a
    // copy taken at startup is the exact bug that drops a broker out of the
    // cluster when its first token expires.
    bearer: Option<crate::cluster::credential::NodeCredential>,
    ownership: Arc<RwLock<ShardOwnership>>,
    changed: Arc<Notify>,
    interval: Duration,
    lease: Option<Arc<crate::cluster::lease::LeaseState>>,
    reread_unsent: bool,
    encrypts: Option<TenantEncrypts>,
    shutdown: CancellationToken,
) {
    if let Some(lease) = &lease {
        lease.follow_routes();
    }
    // `None` means "no valid checkpoint": take a snapshot before polling.
    let mut checkpoint: Option<u64> = None;
    // The furthest this broker has applied. A snapshot older than that came
    // from a lagging member and is not applied, until the feed has stayed
    // behind long enough to be a reset (see `feed_cursor`).
    let mut floor: u64 = 0;
    let mut behind = BehindCursor::default();
    let mut failures: u32 = 0;
    // The first snapshot is taken at once: nothing is gained by starting a
    // broker's ownership view an interval late.
    let mut delay = Duration::ZERO;
    let mut reread = Reread::new(interval);
    // The views asked for that an answer has served (`LeaseState::want_view`).
    let mut views_served: u64 = 0;

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(delay) => {}
            _ = wanted(&lease) => {}
            // Not through a backoff: the request after it starts later anyway.
            _ = view_wanted(&lease), if failures == 0 => {}
        }
        // Read before `started`, so an answer to this request serves them.
        let views = lease.as_ref().map_or(0, |lease| lease.views_wanted());
        // A renewal or a new term waits on this answer, so it is asked for
        // without the long-poll's hold.
        let urgent =
            views > views_served || lease.as_ref().is_some_and(|lease| lease.wants_routes());
        let wait = if urgent {
            Duration::ZERO
        } else {
            reread.cap(LONG_POLL_WAIT)
        };
        // A renewal or a new term is not made to wait for a whole snapshot. The
        // re-read stays due and goes out next.
        let rereading = checkpoint.is_some() && !urgent && reread.due();

        // Read per poll, not once: a refreshed token has to reach this loop
        // without it knowing refresh exists.
        let token = bearer.as_ref().map(|credential| credential.bearer());
        let token = token.as_deref().map(String::as_str);
        let started = tokio::time::Instant::now();
        // Raced against shutdown: a long-poll can be held for tens of seconds,
        // and shutdown must not wait for it.
        let result = tokio::select! {
            _ = shutdown.cancelled() => return,
            // A held poll, or one lost in a partition, would keep the renewal
            // waiting until it times out. Asked again at once instead.
            _ = wanted(&lease), if !urgent => {
                delay = Duration::ZERO;
                continue;
            }
            _ = view_wanted(&lease), if !urgent => {
                delay = Duration::ZERO;
                continue;
            }
            result = async {
                match checkpoint {
                    Some(since) if !rereading => {
                        poll(&link, token, &ownership, &encrypts, since, wait).await
                    }
                    _ => snapshot(&link, token, &ownership, &encrypts, floor).await,
                }
            } => result,
        };
        // Whatever it answered: after a failure the next one is due on the
        // same schedule, and polls go on until then.
        if rereading {
            mm::record_reread();
            reread.taken();
        }

        delay = match result {
            Ok(Progress::At {
                seq,
                changed: moved,
            }) => {
                failures = 0;
                behind.judge(false, tokio::time::Instant::now());
                // Changes that moved nothing here still cut the long poll
                // short. Waiting out the interval after them leaves no
                // request held, so a write landing next, such as a Raft
                // target right after another broker's copy id, waits for the
                // timer (#3339).
                let advanced = checkpoint.is_none_or(|since| seq > since);
                checkpoint = Some(seq);
                floor = floor.max(seq);
                mm::record_checkpoint(seq);
                ownership.write().await.answered(started, seq);
                views_served = views;
                // Unmoved too when a renewal waits: the feed's publish is
                // what confirms it.
                if moved || urgent {
                    changed.notify_one();
                }
                if reread_unsent {
                    reread.observe(ownership.read().await.awaiting_reread());
                }
                reread.cap(next_delay(interval, moved || advanced, started.elapsed()))
            }
            Ok(Progress::Behind) => {
                failures = 0;
                // Reached the control plane even though the answer was behind:
                // keep Raft blank-copy admissions live without advancing
                // `as_of` or `checkpoint` (#2927).
                ownership.write().await.reached(started);
                match behind.judge(true, tokio::time::Instant::now()) {
                    Verdict::Stale => {
                        tracing::debug!(
                            floor,
                            "shard assignments answered from behind what this broker applied; ignored",
                        );
                    }
                    _ => {
                        tracing::warn!(
                            floor,
                            "shard assignments stayed behind what this broker applied; taking it as a reset",
                        );
                        mm::record_resync(Resync::SequenceReset);
                        checkpoint = None;
                        floor = 0;
                    }
                }
                interval
            }
            Ok(Progress::MustResync(reason)) => {
                failures = 0;
                // Deliberately not an error: falling behind the window is an
                // expected consequence of a broker being away long enough.
                tracing::warn!(?reason, "shard watch must resnapshot");
                mm::record_resync(reason);
                checkpoint = None;
                if urgent { Duration::ZERO } else { interval }
            }
            Err(err) => {
                failures = failures.saturating_add(1);
                mm::record_failure();
                tracing::warn!(
                    consecutive_failures = failures,
                    error = %err,
                    "shard watch poll failed; retrying with backoff",
                );
                backoff(interval, failures)
            }
        };
    }
}

/// The longest a view waits between re-reads. Kept well under a minute: a
/// group cannot form until its target is seen.
const MAX_REREAD: Duration = Duration::from_secs(30);

/// When to take the next snapshot for [`ShardOwnership::awaiting_reread`].
/// Each one reads every assignment and wakes the routing feed, and a wait can
/// be long: a broker that stays down keeps targets withheld for as long as it
/// is registered, and a move has no time limit. So the reads back off from the
/// sync interval, and stop once nothing waits.
///
/// The backoff is kept per shard, so a shard stuck for hours does not slow
/// the reads for a move that starts now. One snapshot serves every shard that
/// waits and counts against each.
struct Reread {
    first: Duration,
    shards: HashMap<ShardKey, Backoff>,
}

struct Backoff {
    next: Duration,
    /// When this shard's next re-read is due; `None` while it does not wait.
    at: Option<tokio::time::Instant>,
    waits: bool,
    /// When it was last seen waiting.
    seen: tokio::time::Instant,
}

impl Reread {
    fn new(interval: Duration) -> Self {
        Self {
            first: interval.min(MAX_REREAD),
            shards: HashMap::default(),
        }
    }

    fn next_at(&self) -> Option<tokio::time::Instant> {
        self.shards.values().filter_map(|shard| shard.at).min()
    }

    fn due(&self) -> bool {
        self.next_at()
            .is_some_and(|at| at <= tokio::time::Instant::now())
    }

    /// `wait`, cut short so the next request goes out when a re-read is due.
    fn cap(&self, wait: Duration) -> Duration {
        match self.next_at() {
            Some(at) => wait.min(at.saturating_duration_since(tokio::time::Instant::now())),
            None => wait,
        }
    }

    /// After a re-read, answered or failed.
    fn taken(&mut self) {
        let now = tokio::time::Instant::now();
        for shard in self.shards.values_mut().filter(|s| s.at.is_some()) {
            shard.next = shard.next.saturating_mul(2).min(MAX_REREAD);
            shard.at = Some(now + shard.next);
        }
    }

    /// After an answer: the shards that still wait on a re-read. One that
    /// stopped keeps its backoff for [`MAX_REREAD`], so a shard that starts
    /// and stops waiting cannot keep the reads at the shortest interval.
    fn observe<'a>(&mut self, waiting: impl Iterator<Item = &'a ShardKey>) {
        let now = tokio::time::Instant::now();
        for shard in self.shards.values_mut() {
            shard.waits = false;
        }
        for key in waiting {
            let shard = match self.shards.get_mut(key) {
                Some(shard) => shard,
                None => self.shards.entry(key.clone()).or_insert(Backoff {
                    next: self.first,
                    at: None,
                    waits: true,
                    seen: now,
                }),
            };
            shard.at.get_or_insert(now + shard.next);
            shard.waits = true;
            shard.seen = now;
        }
        self.shards.retain(|_, shard| {
            if !shard.waits {
                shard.at = None;
            }
            shard.waits || now.duration_since(shard.seen) < MAX_REREAD
        });
    }
}

/// Resolves when `lease` waits on the routes; never without one.
async fn wanted(lease: &Option<Arc<crate::cluster::lease::LeaseState>>) {
    match lease {
        Some(lease) => lease.routes_wanted().await,
        None => std::future::pending().await,
    }
}

/// Resolves when a led shard asks for a fresh view; never without a lease.
async fn view_wanted(lease: &Option<Arc<crate::cluster::lease::LeaseState>>) {
    match lease {
        Some(lease) => lease.view_wanted().await,
        None => std::future::pending().await,
    }
}

/// How long to wait before the next request.
///
/// None after an answer that advanced the feed, whether or not it moved
/// anything here, since the next request long-polls anyway. After an empty
/// answer, whatever is left of `interval`: a long-poll that waited is already
/// past it, and a control plane that ignores `wait_ms` answers at once and is
/// polled on the interval as before rather than in a tight loop.
fn next_delay(interval: Duration, advanced: bool, took: Duration) -> Duration {
    if advanced {
        Duration::ZERO
    } else {
        interval.saturating_sub(took)
    }
}

enum Progress {
    /// Caught up to `seq`; `changed` if anything was applied on the way.
    At {
        seq: u64,
        changed: bool,
    },
    MustResync(Resync),
    /// The answer is older than what this broker has applied: a lagging
    /// control-plane member, or a reset. Nothing was applied.
    Behind,
}

/// A snapshot's items, the shards it marks first, and the assignment right
/// before each item that names one.
type Seed = (
    Vec<ShardAssignment>,
    HashSet<ShardKey>,
    HashMap<ShardKey, ShardAssignment>,
);

fn seed_of(items: Vec<SnapshotItem>) -> Seed {
    let mut first = HashSet::default();
    let mut previous = HashMap::default();
    let items = items
        .into_iter()
        .map(|item| {
            if item.first_assignment {
                first.insert(item.assignment.key.clone());
            }
            if let Some(before) = item.previous {
                previous.insert(item.assignment.key.clone(), before.before(&item.assignment));
            }
            item.assignment
        })
        .collect();
    (items, first, previous)
}

async fn snapshot(
    link: &impl ControlPlaneLink,
    bearer: Option<&str>,
    ownership: &Arc<RwLock<ShardOwnership>>,
    encrypts: &Option<TenantEncrypts>,
    floor: u64,
) -> Result<Progress> {
    let response: SnapshotResponse = decode(
        link.assignment_snapshot(bearer, LONG_POLL_WAIT + LONG_POLL_SLACK)
            .await,
    )
    .context("shard assignment snapshot")?;
    if response.next_seq < floor {
        return Ok(Progress::Behind);
    }

    note_encrypting(
        encrypts,
        &response.encrypting_tenants,
        response.encrypting_tenants_seq,
    );
    let count = response.items.len();
    let (items, first, previous) = seed_of(response.items);
    ownership
        .write()
        .await
        .reset_from_control_plane(items, &first, &previous);
    mm::record_snapshot(count);
    tracing::info!(
        assignments = count,
        next_seq = response.next_seq,
        "shard ownership seeded from snapshot",
    );
    Ok(Progress::At {
        seq: response.next_seq,
        changed: true,
    })
}

async fn poll(
    link: &impl ControlPlaneLink,
    bearer: Option<&str>,
    ownership: &Arc<RwLock<ShardOwnership>>,
    encrypts: &Option<TenantEncrypts>,
    since: u64,
    wait: Duration,
) -> Result<Progress> {
    let response: ChangesResponse = decode(
        link.assignment_changes(bearer, since, wait, LONG_POLL_WAIT + LONG_POLL_SLACK)
            .await,
    )
    .context("shard assignment changes")?;

    let first_seq = response.items.first().map(|change| change.seq);
    match check_continuity(since, first_seq, response.next_seq) {
        // Behind the checkpoint: a lagging member as often as a reset, and
        // only time tells them apart.
        Some(Resync::SequenceReset) => return Ok(Progress::Behind),
        Some(reason) => return Ok(Progress::MustResync(reason)),
        None => {}
    }

    let mut changed = false;
    if !response.items.is_empty() {
        note_encrypting(
            encrypts,
            &response.encrypting_tenants,
            response.encrypting_tenants_seq,
        );
        changed = ownership.write().await.apply_changes(&response.items);
        mm::record_applied(response.items.len());
    }
    Ok(Progress::At {
        seq: response.next_seq,
        changed,
    })
}

fn decode<T: serde::de::DeserializeOwned>(
    response: Result<felix_replication::controlplane_link::LinkResponse>,
) -> Result<T> {
    let response = response.context("send request")?;
    if !response.status.is_success() {
        return Err(anyhow!("{}: {}", response.status, response.text()));
    }
    response.json()
}

/// Exponential backoff, capped, so a long control-plane outage does not turn
/// into an hours-long gap before the broker notices it came back.
fn backoff(interval: Duration, failures: u32) -> Duration {
    let shift = failures.saturating_sub(1).min(16);
    interval
        .saturating_mul(2u32.saturating_pow(shift))
        .min(MAX_BACKOFF)
}

#[cfg(test)]
mod tests;
