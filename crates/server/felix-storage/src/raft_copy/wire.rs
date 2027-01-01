//! The re-form survey's wire forms: a broker's report as it travels to the
//! control plane, and the plan the control plane shows an operator.
//!
//! These are separate from the planner's own types so either side can
//! change without changing the bytes. `docs/per-shard-raft.md`,
//! "Re-forming a group".
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::epoch_file::{EpochBase, EpochFile, EpochLogId};
use super::reform::{BrokerCopies, CopyRead};
use super::rotated_by::RotatedBy;
use super::vouch::{
    BrokerReport, GroupRecord, Marked, ReformPlan, Refused, Source, VoterSource, plan_reform_as,
    probes,
};
use crate::disk_log::CarriedFloor;
use crate::log::Index;
use crate::raft_log::LogPoint;

/// The report layout this build writes and reads. A report of any other
/// version is refused rather than read as this one.
pub const REPORT_VERSION: u32 = 1;

/// One broker's report for one shard, on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireReport {
    pub version: u32,
    pub leads: bool,
    pub names: BTreeSet<String>,
    #[serde(default)]
    pub memberships: Option<Vec<BTreeSet<(String, u64)>>>,
    pub current: WireCopy,
    #[serde(default)]
    pub kept: Vec<WireCopy>,
    /// Set when the broker could not read or stop the copy it was asked about.
    /// Encoded with `version: 0` so an older control plane ignores the report
    /// as a version mismatch instead of reading an empty copy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unreadable: Option<String>,
}

impl WireReport {
    /// A report saying the broker could not read or stop its copy. Uses
    /// `version: 0` so an older control plane ignores it safely instead of
    /// reading the empty `current` copy as real data.
    pub fn unreadable(reason: impl Into<String>) -> Self {
        Self {
            version: 0,
            leads: false,
            names: BTreeSet::new(),
            memberships: None,
            current: WireCopy::empty(),
            kept: Vec::new(),
            unreadable: Some(reason.into()),
        }
    }
}

/// One copy as a broker read it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireCopy {
    pub path: String,
    pub copy: Option<u64>,
    /// The copy's `raft-epoch`: its incarnation and the base of each
    /// re-form it went through.
    pub epoch: Option<(u64, Vec<WireBase>)>,
    /// The last entry, as `(term, index)`.
    pub last: Option<(u64, u64)>,
    /// The offset after the last entry. Left out when `None`, so a report
    /// without it is the same bytes as before it existed; a planner reads
    /// its absence as the last index plus one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<u64>,
    pub purged: Option<u64>,
    pub committed: Option<u64>,
    pub vote: Option<u64>,
    pub reserved: Option<u64>,
    /// The next offset `raft-reserved` reserves below. Left out when
    /// `None`, so a report without it is the same bytes as before it
    /// existed; a planner reads its absence as `reserved + 1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserved_offset: Option<u64>,
    pub floor: Option<WireFloor>,
    /// `"restore"`, or the copy id a power cut rotated into.
    pub rotated_by: Option<WireRotated>,
    /// The term at each probed index, `None` where the copy has no entry.
    #[serde(default, deserialize_with = "by_index")]
    pub terms: BTreeMap<u64, Option<u64>>,
    /// The offset after the entry at each probed index the copy holds.
    /// Left out when empty, the same way as `next_offset`.
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "by_index"
    )]
    pub ends: BTreeMap<u64, u64>,
}

impl WireCopy {
    fn empty() -> Self {
        Self {
            path: String::new(),
            copy: None,
            epoch: None,
            last: None,
            next_offset: None,
            purged: None,
            committed: None,
            vote: None,
            reserved: None,
            reserved_offset: None,
            floor: None,
            rotated_by: None,
            terms: BTreeMap::new(),
            ends: BTreeMap::new(),
        }
    }
}

/// A map keyed by index, whose keys JSON writes as strings. A report
/// inside an internally tagged enum, as the metadata leader's requests
/// are, is decoded from a buffer that hands the keys back as strings,
/// which `u64` does not take. This takes both.
fn by_index<'de, D, V>(deserializer: D) -> Result<BTreeMap<u64, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    V: Deserialize<'de>,
{
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    struct Key(u64);

    impl<'de> Deserialize<'de> for Key {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct Visitor;
            impl serde::de::Visitor<'_> for Visitor {
                type Value = Key;

                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("an index")
                }

                fn visit_u64<E: serde::de::Error>(self, index: u64) -> Result<Key, E> {
                    Ok(Key(index))
                }

                fn visit_str<E: serde::de::Error>(self, index: &str) -> Result<Key, E> {
                    // `u64::from_str` also takes a leading `+`.
                    let digits = index.bytes().all(|byte| byte.is_ascii_digit());
                    let parsed = index.parse().ok().filter(|_| digits);
                    parsed
                        .map(Key)
                        .ok_or_else(|| E::invalid_value(serde::de::Unexpected::Str(index), &self))
                }
            }
            deserializer.deserialize_any(Visitor)
        }
    }

    // Only a self-describing format can say which form a key is in.
    if !deserializer.is_human_readable() {
        return BTreeMap::deserialize(deserializer);
    }
    let keyed = BTreeMap::<Key, V>::deserialize(deserializer)?;
    Ok(keyed
        .into_iter()
        .map(|(key, value)| (key.0, value))
        .collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireBase {
    /// `(index, epoch, term)`; `None` for an empty base.
    pub base_last: Option<(u64, u64, u64)>,
    pub first_index: u64,
    /// [`EpochBase::first_offset`]. Left out when `None`, so a base
    /// without it is the same bytes as before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_offset: Option<u64>,
    /// [`EpochBase::lost_end`], left out the same way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lost_end: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireFloor {
    pub offset: u64,
    pub floor: u64,
    pub headers: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireRotated {
    PowerCut { to: u64 },
    Restore,
}

/// Why a report was not taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionMismatch(pub u32);

impl std::fmt::Display for VersionMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "report version {} is not {REPORT_VERSION}", self.0)
    }
}

impl std::error::Error for VersionMismatch {}

impl<B> BrokerReport<B> {
    /// Whether this broker reported that it leads the surveyed epoch.
    pub fn leads(&self) -> bool {
        self.leads
    }

    /// Whether any copy it read holds an offset past its index: only a
    /// batch entry puts one there, so a plan that starts an epoch at the
    /// first index could hand out offsets the base already did.
    pub fn holds_batch_entries(&self) -> bool {
        let copies = std::iter::once(&self.copies.current).chain(&self.copies.kept);
        copies.into_iter().any(|copy| {
            let past_last = match (copy.last, copy.next_offset) {
                (Some(last), Some(next)) => next > last.index.get().saturating_add(1),
                _ => false,
            };
            past_last
                || copy
                    .ends
                    .iter()
                    .any(|(&index, &end)| end > index.saturating_add(1))
        })
    }
}

impl From<&BrokerReport<std::sync::Arc<str>>> for WireReport {
    fn from(report: &BrokerReport<std::sync::Arc<str>>) -> Self {
        Self {
            version: REPORT_VERSION,
            leads: report.leads,
            names: report.names.iter().map(|b| b.to_string()).collect(),
            memberships: report.memberships.as_ref().map(|sets| {
                sets.iter()
                    .map(|set| set.iter().map(|(b, c)| (b.to_string(), *c)).collect())
                    .collect()
            }),
            current: WireCopy::from(&report.copies.current),
            kept: report.copies.kept.iter().map(WireCopy::from).collect(),
            unreadable: None,
        }
    }
}

impl TryFrom<WireReport> for BrokerReport<String> {
    type Error = VersionMismatch;

    fn try_from(wire: WireReport) -> Result<Self, VersionMismatch> {
        if wire.version != REPORT_VERSION {
            return Err(VersionMismatch(wire.version));
        }
        Ok(Self {
            leads: wire.leads,
            names: wire.names,
            memberships: wire.memberships,
            copies: BrokerCopies {
                current: wire.current.into(),
                kept: wire.kept.into_iter().map(CopyRead::from).collect(),
            },
        })
    }
}

impl From<&CopyRead> for WireCopy {
    fn from(read: &CopyRead) -> Self {
        Self {
            path: read.path.display().to_string(),
            copy: read.copy,
            epoch: read.epoch.as_ref().map(|file| {
                (
                    file.incarnation,
                    file.bases.iter().copied().map(WireBase::from).collect(),
                )
            }),
            last: read.last.map(|last| (last.term, last.index.get())),
            next_offset: read.next_offset,
            purged: read.purged,
            committed: read.committed,
            vote: read.vote,
            reserved: read.reserved,
            reserved_offset: read.reserved_offset,
            floor: read.floor.as_ref().map(WireFloor::from),
            rotated_by: read.rotated_by.map(|by| match by {
                RotatedBy::PowerCut { to } => WireRotated::PowerCut { to },
                RotatedBy::Restore => WireRotated::Restore,
            }),
            terms: read.terms.clone(),
            ends: read.ends.clone(),
        }
    }
}

impl From<WireCopy> for CopyRead {
    fn from(wire: WireCopy) -> Self {
        Self {
            path: PathBuf::from(wire.path),
            copy: wire.copy,
            epoch: wire.epoch.map(|(incarnation, bases)| EpochFile {
                incarnation,
                bases: bases.into_iter().map(EpochBase::from).collect(),
            }),
            last: wire.last.map(|(term, index)| LogPoint {
                term,
                index: Index::new(index),
            }),
            next_offset: wire.next_offset,
            purged: wire.purged,
            committed: wire.committed,
            vote: wire.vote,
            reserved: wire.reserved,
            reserved_offset: wire.reserved_offset,
            floor: wire.floor.as_ref().map(CarriedFloor::from),
            rotated_by: wire.rotated_by.map(|by| match by {
                WireRotated::PowerCut { to } => RotatedBy::PowerCut { to },
                WireRotated::Restore => RotatedBy::Restore,
            }),
            terms: wire.terms,
            ends: wire.ends,
        }
    }
}

impl From<EpochBase> for WireBase {
    fn from(base: EpochBase) -> Self {
        Self {
            base_last: base.base_last.map(|l| (l.index, l.epoch, l.term)),
            first_index: base.first_index,
            first_offset: base.first_offset,
            lost_end: base.lost_end,
        }
    }
}

impl From<WireBase> for EpochBase {
    fn from(wire: WireBase) -> Self {
        Self {
            base_last: wire
                .base_last
                .map(|(index, epoch, term)| EpochLogId { index, epoch, term }),
            first_index: wire.first_index,
            first_offset: wire.first_offset,
            lost_end: wire.lost_end,
        }
    }
}

/// What one survey round says about a group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SurveyStep {
    /// Some copy has to be read at more indexes: ask every broker again
    /// with these probes.
    Ask(BTreeSet<u64>),
    /// The next epoch. Boxed: a plan is far larger than the other answers.
    Planned(Box<PlanView>),
    /// No plan can be made.
    Blocked(String),
    /// A broker leads the current epoch, so the group needs no re-form.
    Leads(String),
}

/// The probes the first round asks, before any broker answered.
pub fn first_probes(record: &GroupRecord<String>) -> BTreeSet<u64> {
    probes(record, &BTreeMap::new())
}

/// Plan from one round's reports, all read at `asked`. A refusal for an
/// index nobody was asked about yet is a new round, never a block: the
/// rounds only grow the probes, so they stop once a round adds none.
pub fn survey_step(
    record: &GroupRecord<String>,
    reports: &BTreeMap<String, BrokerReport<String>>,
    asked: &BTreeSet<u64>,
) -> SurveyStep {
    survey_step_as(record, reports, asked, false)
}

/// [`survey_step`] for a group of one that re-forms itself: every copy
/// vouches for its whole log (`plan_reform_as`).
pub(crate) fn survey_step_alone(
    record: &GroupRecord<String>,
    reports: &BTreeMap<String, BrokerReport<String>>,
    asked: &BTreeSet<u64>,
) -> SurveyStep {
    survey_step_as(record, reports, asked, true)
}

fn survey_step_as(
    record: &GroupRecord<String>,
    reports: &BTreeMap<String, BrokerReport<String>>,
    asked: &BTreeSet<u64>,
    alone: bool,
) -> SurveyStep {
    match plan_reform_as(record, reports, alone) {
        Ok(plan) => SurveyStep::Planned(Box::new(PlanView::of(&plan, reports))),
        Err(Refused::Leads(broker)) => SurveyStep::Leads(broker),
        Err(Refused::NotProbed { broker, index }) => {
            let next: BTreeSet<u64> = probes(record, reports).union(asked).copied().collect();
            if next.len() > asked.len() {
                SurveyStep::Ask(next)
            } else {
                SurveyStep::Blocked(format!(
                    "{broker} was not read at index {index}, which no probe covers"
                ))
            }
        }
        Err(refused) => SurveyStep::Blocked(refused_reason(&refused)),
    }
}

fn refused_reason(refused: &Refused<String>) -> String {
    match refused {
        Refused::NoPlacedRecord => {
            "the shard has no record of the brokers placed in its epoch".into()
        }
        Refused::Unaccounted(b) => format!("broker {b} did not answer and is not declared dead"),
        Refused::Leads(b) => format!("broker {b} leads the current epoch"),
        Refused::OffRecord { broker, names } => {
            format!("{broker}'s membership names {names}, which is neither placed nor dead")
        }
        Refused::EpochAhead { broker, epoch } => {
            format!("{broker} holds a copy at epoch {epoch}, past the record")
        }
        Refused::BasesDiffer(b) => format!("{b}'s recorded bases differ from the control plane's"),
        Refused::RecordInGap { broker, index } => {
            format!("{broker} holds a record at index {index}, inside a re-form's gap")
        }
        Refused::NotProbed { broker, index } => format!("{broker} was not read at index {index}"),
        Refused::Purged { broker, index } => {
            format!("the base ends at index {index}, which {broker} purged")
        }
        Refused::NotAtPoint { base_end, point } => format!(
            "the base ends at offset {base_end}, not at the backup point's {point}; run \
             `felix-broker restore-point` with this point on the copied leader's directory"
        ),
        Refused::NoEndOffset { broker, index } => format!(
            "{broker}'s report does not say at which offset the entry at index {index} ends, so \
             the base cannot be held to the backup point; upgrade that broker and plan again"
        ),
        Refused::NoIndexLeft => "every index is reserved".into(),
        Refused::RestoreTooLate { planned_at_millis } => format!(
            "the restore's first index at plan time {planned_at_millis} ms is past the last index"
        ),
        Refused::LineBehind { line, given, gap } => format!(
            "the restore is too soon: {}; plan again then",
            super::vouch::line_behind_reason(*line, *gap, *given)
        ),
        Refused::NothingRead => "no copy was read".into(),
        Refused::NoVoters => "no broker with a copy id holds the base".into(),
        Refused::NotAlone => "another broker is or was in the group".into(),
    }
}

/// A plan as the operator sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanView {
    pub epoch: u64,
    pub source_broker: String,
    /// `None` for the broker's current copy, else the kept copy's directory.
    pub source_kept: Option<String>,
    /// `(index, epoch, term)` of the base's last entry; `None` when empty.
    pub base_last: Option<(u64, u64, u64)>,
    pub first_index: u64,
    /// The epoch's first offset. Absent from a plan made before it was
    /// recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_offset: Option<u64>,
    /// Where the offsets the plan loses end ([`EpochBase::lost_end`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lost_end: Option<u64>,
    /// For a restore, the offsets past the point the new epoch leaves
    /// unused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset_gap: Option<u64>,
    /// `(broker, copy id)`.
    pub voters: Vec<(String, u64)>,
    pub learners: Vec<String>,
    /// Why the plan cannot vouch past saved commits, when it cannot.
    pub marked: Option<String>,
    pub cut_by_vote: bool,
    /// Whether applying it needs the operator to accept the loss.
    pub needs_accept_loss: bool,
    /// Records some copy holds past the base, which the next epoch drops,
    /// as `(broker, first index, last index)`.
    pub dropped: Vec<(String, u64, u64)>,
}

impl PlanView {
    fn of(plan: &ReformPlan<String>, reports: &BTreeMap<String, BrokerReport<String>>) -> Self {
        let base_end = plan.base_end();
        let dropped = reports
            .iter()
            .filter_map(|(broker, report)| {
                let last = std::iter::once(&report.copies.current)
                    .chain(&report.copies.kept)
                    .filter_map(|read| read.last.map(|l| l.index.get()))
                    .max()?;
                (last >= base_end).then(|| (broker.clone(), base_end, last))
            })
            .collect();
        Self {
            epoch: plan.epoch,
            source_broker: plan.source.0.clone(),
            source_kept: match &plan.source.1 {
                Source::Current => None,
                Source::Kept(path) => Some(path.display().to_string()),
            },
            base_last: plan.base_last.map(|l| (l.index, l.epoch, l.term)),
            first_index: plan.first_index,
            first_offset: Some(plan.first_offset),
            lost_end: plan.lost_end,
            offset_gap: plan.offset_gap,
            voters: plan
                .voters
                .iter()
                .map(|v| (v.broker.clone(), v.copy))
                .collect(),
            learners: plan.learners.clone(),
            marked: plan.marked.as_ref().map(marked_reason),
            cut_by_vote: plan.cut_by_vote,
            needs_accept_loss: plan.needs_accept_loss(),
            dropped,
        }
    }
}

fn marked_reason(marked: &Marked<String>) -> String {
    let from = |source: &VoterSource<String>| match source {
        VoterSource::Seed => "the epoch's first voters".to_string(),
        VoterSource::Ordered => "the targets ordered in the epoch".to_string(),
        VoterSource::Membership(b) => format!("a membership on {b}"),
    };
    let names = |set: &BTreeSet<(String, u64)>| {
        set.iter()
            .map(|(b, _)| b.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    match marked {
        Marked::Unknown(source) => format!("{} are not recorded", from(source)),
        Marked::Majority {
            from: source,
            set,
            unknown,
        } => format!(
            "the votes of {} are not known, a majority of {} ({})",
            names(unknown),
            from(source),
            names(set)
        ),
    }
}

/// One broker's part of an applied plan, sent with its `start` survey:
/// what its copy is in the new epoch. See `docs/per-shard-raft.md`, "What a
/// start needs".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireStart {
    /// The copy id the plan made a voter; `None` for a learner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voter: Option<u64>,
    /// The kept directory a voter's base is read from, as its broker
    /// reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<String>,
    /// The plan's highest floor, raised into every copy's `raft-floor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub floor: Option<WireFloor>,
    #[serde(default)]
    pub needs_accept_loss: bool,
    /// Whether the operator named the shard with `--accept-loss`.
    #[serde(default)]
    pub accepted: bool,
}

/// Each placed broker's [`WireStart`] under the plan `reports` make, or
/// `None` when they make none. `accepted` is the operator's `--accept-loss`.
pub fn plan_starts(
    record: &GroupRecord<String>,
    reports: &BTreeMap<String, BrokerReport<String>>,
    accepted: bool,
) -> Option<BTreeMap<String, WireStart>> {
    plan_starts_as(record, reports, accepted, false)
}

/// [`plan_starts`] under [`survey_step_alone`]'s plan.
pub(crate) fn plan_starts_alone(
    record: &GroupRecord<String>,
    reports: &BTreeMap<String, BrokerReport<String>>,
) -> Option<BTreeMap<String, WireStart>> {
    plan_starts_as(record, reports, true, true)
}

fn plan_starts_as(
    record: &GroupRecord<String>,
    reports: &BTreeMap<String, BrokerReport<String>>,
    accepted: bool,
    alone: bool,
) -> Option<BTreeMap<String, WireStart>> {
    let plan = plan_reform_as(record, reports, alone).ok()?;
    let floor = plan.floor.as_ref().map(WireFloor::from);
    let needs_accept_loss = plan.needs_accept_loss();
    let start = |voter: Option<u64>, kept: Option<String>| WireStart {
        voter,
        kept,
        floor: floor.clone(),
        needs_accept_loss,
        accepted,
    };
    let mut starts: BTreeMap<String, WireStart> = plan
        .voters
        .iter()
        .map(|voter| {
            let kept = match &voter.source {
                Source::Current => None,
                Source::Kept(path) => Some(path.display().to_string()),
            };
            (voter.broker.clone(), start(Some(voter.copy), kept))
        })
        .collect();
    for learner in &plan.learners {
        starts
            .entry(learner.clone())
            .or_insert_with(|| start(None, None));
    }
    Some(starts)
}

impl From<&CarriedFloor> for WireFloor {
    fn from(floor: &CarriedFloor) -> Self {
        Self {
            offset: floor.offset,
            floor: floor.floor,
            headers: floor.headers.to_vec(),
        }
    }
}

impl From<&WireFloor> for CarriedFloor {
    fn from(wire: &WireFloor) -> Self {
        Self {
            offset: wire.offset,
            floor: wire.floor,
            headers: Bytes::from(wire.headers.clone()),
        }
    }
}
