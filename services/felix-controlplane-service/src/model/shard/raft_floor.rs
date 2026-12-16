//! What a shard's Raft leaders reported committing, kept per stream
//! incarnation: the highest committed index and next offset across reform
//! epochs, and the exact last committed log id of the current epoch.
//!
//! `docs/per-shard-raft.md`, "Offset floor".
use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;

use super::{ShardAssignment, ShardKey};

/// A Raft shard's floor at one stream incarnation. Three things, never
/// mixed: `offset_floor`, the highest committed index any reform epoch of
/// the group reported, `next_offset`, the highest committed next offset any
/// reported, and `(epoch, index, term)`, the exact last committed log id a
/// leader of the current epoch reported. A re-form start reads
/// `offset_floor` as the bound below which no index is given out again,
/// which also covers offsets while an offset is never above its index. No
/// re-form reads `next_offset` yet. A rule that matches a copy's log
/// against a log id reads the exact id.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct RaftFloor {
    /// The stream incarnation the group runs.
    pub incarnation: u64,
    /// The highest committed index reported in any reform epoch of this
    /// incarnation. It only rises.
    pub offset_floor: u64,
    /// The reform epoch of the exact log id below. 0 until a re-form.
    pub epoch: u64,
    /// The last committed index reported in `epoch`.
    pub index: u64,
    /// The term of the entry at `index`, in `epoch`.
    pub term: u64,
    /// The highest committed next offset reported in any reform epoch of
    /// this incarnation. It only rises. `None` until a report carries one,
    /// which needs metadata level 60 under Raft;
    /// [`Self::offsets_end`] reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<u64>,
}

impl RaftFloor {
    /// One past the highest offset a leader reported committed: no epoch
    /// of this incarnation gives out an offset below it again. Without a
    /// reported next offset it is `offset_floor + 1`, which is never below
    /// it while every entry holds at most one record.
    pub fn offsets_end(&self) -> u64 {
        self.next_offset
            .unwrap_or_else(|| self.offset_floor.saturating_add(1))
    }
}

/// One leader's committed log id for one Raft group, as a broker reports it.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct RaftFloorReport {
    pub key: ShardKey,
    /// The stream incarnation the group runs.
    pub incarnation: u64,
    /// The reform epoch the group runs. 0 until a re-form.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub epoch: u64,
    /// The leader's committed log index.
    pub index: u64,
    /// The term of the entry at `index`.
    pub term: u64,
    /// The offset after the entry at `index`. Absent from a broker that
    /// predates it or whose log cannot say, which counts as `index + 1`.
    /// Needs metadata level 60 under Raft.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<u64>,
    /// The group's voters, copy id by node id, when its membership is
    /// committed at `index` and not joint. Absent from a broker that
    /// predates it. Needs metadata level 46 under Raft.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voters: Option<std::collections::BTreeMap<String, u64>>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// Why a floor report was not kept.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum RaftFloorError {
    /// The shard is not on Raft, or started on Raft and the entry was
    /// proposed below the level that keeps such a shard's floor.
    #[error("the shard is not on Raft")]
    NotSwitched,
    #[error("the report is for stream incarnation {reported}, the shard is at {current}")]
    OtherIncarnation { reported: u64, current: u64 },
    #[error("the report is for reform epoch {reported}, the shard is at {current}")]
    OtherEpoch { reported: u64, current: u64 },
    #[error(
        "index {index} at term {term} is above the floor's index {held_index} \
         but below its term {held_term}"
    )]
    LowerTerm {
        index: u64,
        term: u64,
        held_index: u64,
        held_term: u64,
    },
}

/// The next offset a raised floor keeps: the higher of the held one and the
/// report's, across epochs. Kept only once a report has carried one, so a
/// floor written below the level that stores it stays as it was. A report
/// without one counts as `index + 1`, and a held floor without one as
/// `offset_floor + 1`: both are at or above the true next offset.
fn raised_next_offset(held: Option<&RaftFloor>, report: &RaftFloorReport) -> Option<u64> {
    let reported = report.next_offset;
    let held_next = held.and_then(|held| held.next_offset);
    if reported.is_none() && held_next.is_none() {
        return None;
    }
    let reported = reported.unwrap_or_else(|| report.index.saturating_add(1));
    Some(held.map_or(reported, |held| held.offsets_end().max(reported)))
}

impl ShardAssignment {
    /// Raise the shard's floor to `report` if it is higher. Returns whether
    /// it moved; an equal or lower index in the same epoch is a no-op. The
    /// first report of a later epoch replaces the exact log id and keeps the
    /// higher `offset_floor` and `next_offset`.
    ///
    /// `native`: a stream shard that started on Raft keeps one too, not only one
    /// that switched from the old engine. False for an entry proposed below
    /// metadata level 62, where such a shard keeps none.
    ///
    /// Refused for a shard not on Raft, or a report for another incarnation
    /// or reform epoch: a late report from an old group must not set the new
    /// group's floor, and one from an epoch this record has not reached is
    /// unknown. A higher index at a lower term contradicts the held floor,
    /// since committed log ids only grow in both.
    pub(crate) fn raise_raft_floor(
        &mut self,
        report: &RaftFloorReport,
        native: bool,
    ) -> Result<bool, RaftFloorError> {
        if !self.switched() && !(native && self.started_on_raft()) {
            return Err(RaftFloorError::NotSwitched);
        }
        if report.incarnation != self.incarnation {
            return Err(RaftFloorError::OtherIncarnation {
                reported: report.incarnation,
                current: self.incarnation,
            });
        }
        let epoch = self.placed.as_ref().map_or(0, |placed| placed.epoch);
        if report.epoch != epoch {
            return Err(RaftFloorError::OtherEpoch {
                reported: report.epoch,
                current: epoch,
            });
        }
        let held = self
            .raft
            .floor
            .as_ref()
            .filter(|held| held.incarnation == report.incarnation);
        let offset_floor = match held {
            Some(held) if held.epoch == report.epoch => {
                if report.index <= held.index {
                    return Ok(false);
                }
                if report.term < held.term {
                    return Err(RaftFloorError::LowerTerm {
                        index: report.index,
                        term: report.term,
                        held_index: held.index,
                        held_term: held.term,
                    });
                }
                held.offset_floor.max(report.index)
            }
            // An earlier epoch of this group: its exact id says nothing
            // about the new epoch's log and is replaced, but the offsets it
            // gave out stay given out, so `offset_floor` never drops.
            Some(held) => held.offset_floor.max(report.index),
            // None yet, or one from an earlier incarnation, a different group.
            None => report.index,
        };
        self.raft.floor = Some(RaftFloor {
            incarnation: report.incarnation,
            offset_floor,
            epoch: report.epoch,
            index: report.index,
            term: report.term,
            next_offset: raised_next_offset(held, report),
        });
        Ok(true)
    }

    /// Whether this is a stream shard holding a trace only a Raft group
    /// leaves. A copy id is stored only for a shard on Raft, and a set change
    /// that drops the copy ids leaves the formed mark or the ordered list.
    /// Cache groups keep no floor.
    fn started_on_raft(&self) -> bool {
        if self.key.kind != super::ShardKind::Stream {
            return false;
        }
        !self.raft.copy_ids.is_empty()
            || self.raft.target.is_some()
            || self.raft.formed.is_some()
            || self.raft.ordered.is_some()
            || self.raft.floor.is_some()
    }

    /// Keep `previous`'s floor when this write is at the same stream
    /// incarnation: a placement write must never drop it. A new incarnation
    /// is a new group, which starts without one.
    pub(crate) fn carry_raft_floor(&mut self, previous: Option<&ShardAssignment>) {
        self.raft.floor = previous
            .and_then(|previous| previous.raft.floor.clone())
            .filter(|floor| floor.incarnation == self.incarnation);
    }
}

#[cfg(test)]
mod tests;
