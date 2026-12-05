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
    let names: BTreeSet<&GroupName> = groups
        .ops
        .iter()
        .map(|op| &op.group)
        .chain(groups.drained.keys())
        .collect();
    for name in names {
        let (Some(spec), Some(final_read)) = (
            history.lists.get(&name.list),
            history.final_reads.get(&name.list),
        ) else {
            continue;
        };
        if spec.consistency != Consistency::Quorum {
            continue;
        }
        let data: Vec<(u64, u64)> = final_read
            .iter()
            .filter(|e| e.offset >= spec.base)
            .map(|e| (e.offset, e.value))
            .collect();
        no_loss(history, name, &data, &acknowledged, out);
        no_regress(history, name, &data, out);
    }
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

fn no_regress(history: &History, name: &GroupName, data: &[(u64, u64)], out: &mut Vec<Violation>) {
    let ops = history.groups.ops.iter().filter(|op| &op.group == name);
    // When each offset's first ack was answered.
    let mut acked: BTreeMap<u64, u64> = BTreeMap::new();
    let mut resets: Vec<(u64, u64)> = Vec::new();
    for op in ops.clone() {
        match &op.action {
            GroupAction::Settle {
                offset,
                settle: Settle::Ack,
                outcome: GroupOutcome::Ok,
            } => {
                acked
                    .entry(*offset)
                    .and_modify(|at| *at = (*at).min(op.complete))
                    .or_insert(op.complete);
            }
            GroupAction::Reset { outcome } if *outcome != GroupOutcome::Fail => {
                resets.push((op.invoke, op.complete));
            }
            _ => {}
        }
    }
    // The time by which an offset and every record below it were acked.
    let mut finished: BTreeMap<u64, u64> = BTreeMap::new();
    let mut so_far = 0;
    for &(offset, _) in data {
        let Some(&at) = acked.get(&offset) else {
            break;
        };
        so_far = so_far.max(at);
        finished.insert(offset, so_far);
    }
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
