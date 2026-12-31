//! Which copy of a shard a Raft member is, and when a copy has to become a
//! new one.
//!
//! A member id is a broker and a copy id. The copy id is minted in the shard
//! directory (`raft-copy`) together with the storage id it was minted
//! under. The data root keeps a mark log ([`MarkLog`]): for each shard, the
//! copy id the marks belong to, the highest vote it saved and its last log
//! id. A member opens its directory through [`CopyRoot::open_copy`], which
//! rotates the copy (new copy id, never voted, empty log) when the directory
//! is empty, was minted under another storage id, names another copy than
//! its marks, holds a vote or a log below them, or was poisoned in its last
//! run. A copy a re-form stopped opens only through [`CopyRoot::rejoin`].
//!
//! A root opens only through the gate ([`check`]): its sequence, which rises with
//! every synced mark write, is compared with the run witness's and the
//! control plane's copies, and a root that is behind either, or behind the
//! node's incarnation, gets a new storage id before any member opens. A root
//! holding marks with no copy to compare against opens nothing until one
//! arrives.
//!
//! The design is in `docs/per-shard-raft.md`, "Group and member identity",
//! and the rules are the ones `docs/formal/FelixRaftIdentity.tla` checks.

mod alone;
mod base_discard;
mod base_pull;
mod commit_id;
pub(crate) mod copy_file;
pub(crate) mod epoch_file;
mod fresh_epoch;
mod gate;
mod judge;
mod marks;
mod placement_ack;
mod reclaim;
mod reform;
mod report;
mod restore;
mod rotated_by;
mod staging;
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "the re-form command, not built yet, calls it")
)]
mod start;
mod stop_file;
#[cfg(test)]
pub(crate) mod tests;
mod vouch;
mod wire;

pub use alone::{Alone, AlonePlan, Aloned, EpochRecord, LocalRecord, ReadCopy};
pub use base_discard::{BaseDiscard, MAX_BASE_DISCARDS, discard_wait, request_discard};
pub use base_pull::{BaseCheck, Mismatch};
pub use copy_file::CopyFile;
#[allow(
    unused_imports,
    reason = "the re-form command, not built yet, uses them"
)]
pub(crate) use epoch_file::{EpochAt, EpochFile};
pub use epoch_file::{EpochBase, EpochLogId};
pub use fresh_epoch::{FreshEpoch, abandon_start_due, write_fresh_epoch};
pub use gate::{Behind, ControlPlaneCopy, Evidence, Gate, GatePassed, Unchecked, check};
pub(crate) use judge::check_files;
pub use judge::{
    CopyRoot, KeptCopy, OpenedCopy, RotateReason, Rotation, all_hybrid_data_under,
    highest_reserved, holds_log_without_copy, hybrid_data_under, kept_copies, reached_before,
};
pub(crate) use marks::sequence_before;
pub use marks::{CopyMarks, MarkLog};
pub use placement_ack::{
    MAX_PLACEMENT_ACK_AHEAD, ack_placement_incarnation, acked_placement_incarnation,
    all_acked_placement_incarnation, copy_delete_is_void, placement_ack_in_bound,
    restored_placement_incarnation,
};
pub use reclaim::{
    CurrentCopy, HeldCopy, HeldReason, HeldReservations, KeptReport, ReservationRead, reclaim_kept,
};
#[allow(
    unused_imports,
    reason = "the re-form command, not built yet, uses them"
)]
pub(crate) use reform::{
    BrokerCopies, CopyRead, KeptLog, kept_logs, read_copies_with_keys, read_copy_with_keys,
    read_kept,
};
#[cfg(test)]
pub(crate) use reform::{read_copies, read_copy};
pub use report::{MembershipReader, VoterSets, build_report, build_report_with_keys};
pub use restore::{check_copy, has_sealed_files, restore_copy};
#[allow(
    unused_imports,
    reason = "the re-form command, not built yet, uses them"
)]
pub(crate) use rotated_by::RotatedBy;
pub use staging::{Staging, StagingStore, discard as discard_staged};
pub use start::{ADOPTING, GapFold, adopt_staged, start_due, started_in};
#[allow(
    unused_imports,
    reason = "the re-form command, not built yet, uses them"
)]
pub(crate) use start::{AcceptLoss, CopyStart, LossNotAccepted, Role, Start, building, start_copy};
pub use stop_file::{StoppedCopy, stop, stopped};
#[cfg(test)]
pub(crate) use vouch::plan_reform;
pub use vouch::{
    BrokerReport, DEFAULT_OFFSET_GAP, GroupRecord, MAX_OFFSET_GAP, MIN_OFFSET_GAP,
    RESTORE_OFFSETS_PER_MILLI, RestoreAt, VoterId,
};
#[allow(
    unused_imports,
    reason = "the re-form command, not built yet, uses them"
)]
pub(crate) use vouch::{Key, Marked, ReformPlan, Refused, Source, Voter, VoterSource, probes};
pub use wire::{
    PlanView, REPORT_VERSION, SurveyStep, VersionMismatch, WireBase, WireCopy, WireFloor,
    WireReport, WireRotated, WireStart, first_probes, plan_starts, survey_step,
};

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::raft_log::LogPoint;

/// The group epoch `dir`'s `raft-epoch` names: how many re-forms the
/// copy's log went through. `None` when the copy has no `raft-epoch`, which
/// is epoch 0 only while the group never re-formed: a learner placed fresh
/// in a later epoch and a restore older than the epoch have none either.
/// See `docs/per-shard-raft.md`, "A copy's group epoch".
pub fn group_epoch(dir: &Path) -> std::io::Result<Option<u64>> {
    Ok(epoch_file::load(dir)?.map(|file| file.epoch()))
}

/// The base the copy in `dir` started its latest epoch from, `None` at
/// epoch 0. A voter serves a learner's pull of the base from it.
pub fn latest_base(dir: &Path) -> std::io::Result<Option<EpochBase>> {
    Ok(epoch_file::load(dir)?.and_then(|file| file.bases.last().copied()))
}

/// A saved vote as the marks keep it: the generation (term plus one), the
/// leader it names and whether it is committed. Generation 0 with no leader
/// is no vote.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VoteMark {
    pub generation: u64,
    pub leader: Option<Arc<str>>,
    pub committed: bool,
}

impl VoteMark {
    /// Whether this vote is at or above `mark` in openraft's order: a higher
    /// generation, or at the same one the same vote, a committed vote over
    /// an uncommitted one, or two uncommitted votes where the mark names no
    /// leader or this vote's leader.
    pub fn at_or_above(&self, mark: &VoteMark) -> bool {
        if self.generation != mark.generation {
            return self.generation > mark.generation;
        }
        self == mark
            || (self.committed && !mark.committed)
            || (!self.committed
                && !mark.committed
                && (mark.leader.is_none() || mark.leader == self.leader))
    }
}

/// What the root holds for one shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardMarks {
    /// The copy id these marks belong to.
    pub copy: u64,
    pub vote: VoteMark,
    /// The last log id the directory had fsynced. `None` is no entry.
    pub log: Option<LogPoint>,
}

impl ShardMarks {
    /// Marks for a copy that never voted and holds no entry.
    pub fn fresh(copy: u64) -> Self {
        Self {
            copy,
            vote: VoteMark::default(),
            log: None,
        }
    }
}

/// Whether log id `found` is below `mark`: an older term, or the same term
/// and a lower index. No entry is below every entry.
pub(crate) fn log_below(found: Option<LogPoint>, mark: Option<LogPoint>) -> bool {
    let key = |point: Option<LogPoint>| point.map(|at| (at.term, at.index));
    key(found) < key(mark)
}

/// How a shard's last log id reaches its mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogMarkMode {
    /// Synced after each flush and before Raft hears the entries are on
    /// disk. Concurrent flushes share one mark write.
    Exact,
    /// One synced write per interval covering every shard whose flushed
    /// position moved. The mark trails the log by up to the interval.
    Batched(Duration),
}

/// A random copy id, never 0. Copy ids only need to differ from the ids a
/// shard had before. Under a simulator the keys come from the seed, so a run
/// repeats.
pub fn random_copy_id() -> u64 {
    loop {
        let id = felix_common::random::id_state().hash_one(0u64);
        if id != 0 {
            return id;
        }
    }
}
