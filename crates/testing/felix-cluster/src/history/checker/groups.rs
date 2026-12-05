//! Rules 23 and 24: what a consumer group handed its consumers.
//!
//! G1 (no loss): once the run drained a group, every acknowledged append of
//! its list was delivered to it or dead-lettered, unless retention removed it.
//! G2 (no regress): a record is not delivered again after its ack and every
//! lower record's ack were answered, unless a seek or a redrive came between.
//!
//! Both read offsets, which a list's final read ties to the appended values.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::super::group::{GroupAction, GroupName, GroupOutcome, Settle};
use super::super::model::{Action, AppendOutcome, Consistency, History, millis};
use super::{Rule, Violation, malformed};

pub(super) fn check(history: &History, out: &mut Vec<Violation>) {
    let groups = &history.groups;
    for op in &groups.ops {
        if !history.lists.contains_key(&op.group.list) {
            out.push(malformed(
                &op.group.list,
                &format!(
                    "client {} used group {} on a list the history does not declare",
                    op.process, op.group.group
                ),
            ));
        }
    }
    let acknowledged: HashMap<u64, ()> = history
        .ops
        .iter()
        .filter_map(|op| match &op.action {
            Action::Append {
                value,
                outcome: AppendOutcome::Ok { .. },
                ..
            } => Some((*value, ())),
            _ => None,
        })
        .collect();
    for name in checked_groups(history) {
        let Some(data) = list_data(history, name) else {
            continue;
        };
        no_loss(history, name, &data, &acknowledged, out);
        no_regress(history, name, &data, out);
    }
}

/// Every group the history names, in order.
fn checked_groups(history: &History) -> BTreeSet<&GroupName> {
    history
        .groups
        .ops
        .iter()
        .map(|op| &op.group)
        .chain(history.groups.drained.keys())
        .collect()
}

/// Offsets this group's polls handed out at any time.
fn delivered(history: &History, name: &GroupName) -> BTreeSet<u64> {
    history
        .groups
        .ops
        .iter()
        .filter(|op| &op.group == name)
        .flat_map(|op| op.delivered().iter().map(|d| d.offset))
        .collect()
}

fn no_loss(
    history: &History,
    name: &GroupName,
    data: &[(u64, u64)],
    acknowledged: &HashMap<u64, ()>,
    out: &mut Vec<Violation>,
) {
    let Some(drained) = history.groups.drained.get(name) else {
        return;
    };
    let seen = delivered(history, name);
    for &(offset, value) in data {
        if offset < drained.trimmed_below
            || !acknowledged.contains_key(&value)
            || seen.contains(&offset)
            || drained.dead_letters.contains(&offset)
        {
            continue;
        }
        out.push(Violation {
            rule: Rule::GroupNoLoss,
            list: name.list.clone(),
            ops: vec![],
            explanation: format!(
                "group {} drained with the acknowledged append {value} at offset {offset} neither \
                 delivered nor dead-lettered",
                name.group
            ),
        });
    }
}

/// How far the answered-ack chain G2 reasons from reaches in a group's
/// history.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RegressCoverage {
    /// Records of the final read at or above the list's base.
    pub records: usize,
    /// Records, from the lowest, the chain reaches: each was acked, or had an
    /// ack of unknown outcome. A record past the chain's end is never judged.
    pub chained: usize,
    /// Records of the chain whose own ack was answered, so a later delivery
    /// of one is judged.
    pub judged: usize,
}

/// What G2 covered in `history`, summed over its groups.
pub fn regress_coverage(history: &History) -> RegressCoverage {
    let mut total = RegressCoverage::default();
    for name in checked_groups(history) {
        let Some(data) = list_data(history, name) else {
            continue;
        };
        let chain = answered_chain(history, name, &data);
        total.records += data.len();
        total.chained += chain.chained;
        total.judged += chain.finished.len();
    }
    total
}

/// The offsets and values of `name`'s list, when it is one the group rules
/// judge.
fn list_data(history: &History, name: &GroupName) -> Option<Vec<(u64, u64)>> {
    let (spec, final_read) = (
        history.lists.get(&name.list)?,
        history.final_reads.get(&name.list)?,
    );
    (spec.consistency == Consistency::Quorum).then(|| {
        final_read
            .iter()
            .filter(|e| e.offset >= spec.base)
            .map(|e| (e.offset, e.value))
            .collect()
    })
}

struct Chain {
    /// Per record whose own ack was answered: the time by which it and every
    /// lower record had been acked, or maybe acked.
    finished: BTreeMap<u64, u64>,
    chained: usize,
}

/// Walk `data` from the lowest offset while each record was acked. An ack
/// that timed out counts for the records above it, since it may have
/// committed, but never for its own record: the broker may not have heard it.
/// A record the drained group dead-lettered counts the same way, from the
/// end of its last hand-out: it is settled, and no ack will come.
fn answered_chain(history: &History, name: &GroupName, data: &[(u64, u64)]) -> Chain {
    // When each offset's first ack was answered, and when one of unknown
    // outcome gave up.
    let mut acked: BTreeMap<u64, u64> = BTreeMap::new();
    let mut maybe: BTreeMap<u64, u64> = BTreeMap::new();
    for op in history.groups.ops.iter().filter(|op| &op.group == name) {
        let GroupAction::Settle {
            offset,
            settle: Settle::Ack,
            outcome,
        } = &op.action
        else {
            continue;
        };
        let seen = match outcome {
            GroupOutcome::Ok => &mut acked,
            GroupOutcome::Info => &mut maybe,
            GroupOutcome::Fail => continue,
        };
        seen.entry(*offset)
            .and_modify(|at| *at = (*at).min(op.complete))
            .or_insert(op.complete);
    }
    if let Some(drained) = history.groups.drained.get(name) {
        for &offset in &drained.dead_letters {
            let last = history
                .groups
                .ops
                .iter()
                .filter(|op| &op.group == name)
                .filter(|op| op.delivered().iter().any(|d| d.offset == offset))
                .map(|op| op.complete)
                .max()
                .unwrap_or(0);
            maybe.entry(offset).or_insert(last);
        }
    }
    let mut chain = Chain {
        finished: BTreeMap::new(),
        chained: 0,
    };
    let mut so_far = 0;
    for &(offset, _) in data {
        let (at, answered) = match (acked.get(&offset), maybe.get(&offset)) {
            (Some(&at), _) => (at, true),
            (None, Some(&at)) => (at, false),
            (None, None) => break,
        };
        so_far = so_far.max(at);
        chain.chained += 1;
        if answered {
            chain.finished.insert(offset, so_far);
        }
    }
    chain
}

fn no_regress(history: &History, name: &GroupName, data: &[(u64, u64)], out: &mut Vec<Violation>) {
    let ops = history.groups.ops.iter().filter(|op| &op.group == name);
    let resets: Vec<(u64, u64)> = ops
        .clone()
        .filter_map(|op| match &op.action {
            GroupAction::Reset { outcome } if *outcome != GroupOutcome::Fail => {
                Some((op.invoke, op.complete))
            }
            _ => None,
        })
        .collect();
    let finished = answered_chain(history, name, data).finished;
    let mut reported = BTreeSet::new();
    for op in ops {
        for delivery in op.delivered() {
            let Some(&since) = finished.get(&delivery.offset) else {
                continue;
            };
            if op.invoke <= since
                || resets
                    .iter()
                    .any(|&(from, to)| to > since && from < op.complete)
                || !reported.insert(delivery.offset)
            {
                continue;
            }
            out.push(Violation {
                rule: Rule::GroupNoRegress,
                list: name.list.clone(),
                ops: vec![],
                explanation: format!(
                    "group {} delivered offset {} to client {} at {} (attempt {}), after the ack \
                     of it and of every record below it was answered at {}, with no seek or \
                     redrive between",
                    name.group,
                    delivery.offset,
                    op.process,
                    millis(op.invoke),
                    delivery.attempts,
                    millis(since)
                ),
            });
        }
    }
}

#[cfg(test)]
mod tests;
