//! Hand-built group histories: each rule's violation, and the valid
//! histories next to it that must still pass.

use std::collections::BTreeMap;

use super::super::{Rule, check};
use crate::history::group::{
    Delivered, Drained, GroupAction, GroupName, GroupOp, GroupOutcome, Settle,
};
use crate::history::model::{Action, AppendOutcome, Consistency, Element, History, ListSpec, Op};

fn name() -> GroupName {
    GroupName {
        list: "a".into(),
        group: "g".into(),
    }
}

/// List `a` with three acknowledged appends at offsets 0, 1 and 2, values 10
/// to 12, all in the final read.
fn history(groups: Vec<GroupOp>, drained: Option<Drained>) -> History {
    let mut lists = BTreeMap::new();
    lists.insert(
        "a".to_string(),
        ListSpec {
            consistency: Consistency::Quorum,
            base: 0,
        },
    );
    let ops = (0..3)
        .map(|i| Op {
            process: 0,
            invoke: i,
            complete: i + 1,
            action: Action::Append {
                list: "a".into(),
                value: 10 + i,
                outcome: AppendOutcome::Ok { offset: Some(i) },
            },
        })
        .collect();
    let final_read = (0..3)
        .map(|i| Element {
            offset: i,
            value: 10 + i,
            skipped_before: 0,
        })
        .collect();
    let mut final_reads = BTreeMap::new();
    final_reads.insert("a".to_string(), final_read);
    let mut history = History {
        lists,
        ops,
        final_reads,
        exact_tails: true,
        ..History::default()
    };
    history.groups.ops = groups;
    if let Some(drained) = drained {
        history.groups.drained.insert(name(), drained);
    }
    history
}

fn op(invoke: u64, complete: u64, action: GroupAction) -> GroupOp {
    GroupOp {
        process: 1,
        invoke,
        complete,
        group: name(),
        action,
    }
}

fn poll(invoke: u64, complete: u64, offsets: &[u64]) -> GroupOp {
    let delivered = offsets
        .iter()
        .map(|&offset| Delivered {
            offset,
            attempts: 1,
        })
        .collect();
    op(invoke, complete, GroupAction::Poll { delivered })
}

fn ack(invoke: u64, complete: u64, offset: u64, outcome: GroupOutcome) -> GroupOp {
    op(
        invoke,
        complete,
        GroupAction::Settle {
            offset,
            settle: Settle::Ack,
            outcome,
        },
    )
}

fn seek(invoke: u64, complete: u64) -> GroupOp {
    op(
        invoke,
        complete,
        GroupAction::Reset {
            outcome: GroupOutcome::Ok,
        },
    )
}

fn drained() -> Option<Drained> {
    Some(Drained::default())
}

fn rules(history: &History) -> Vec<Rule> {
    let mut found: Vec<Rule> = check(history).violations.iter().map(|v| v.rule).collect();
    found.dedup();
    found
}

fn delivered_in_order() -> Vec<GroupOp> {
    vec![
        poll(10, 11, &[0, 1, 2]),
        ack(12, 13, 0, GroupOutcome::Ok),
        ack(12, 14, 1, GroupOutcome::Ok),
        ack(12, 15, 2, GroupOutcome::Ok),
    ]
}

#[test]
fn a_drained_group_that_delivered_everything_is_valid() {
    assert_eq!(rules(&history(delivered_in_order(), drained())), vec![]);
}

#[test]
fn an_acknowledged_append_never_delivered_is_lost() {
    let mut ops = delivered_in_order();
    ops[0] = poll(10, 11, &[0, 2]);
    let found = check(&history(ops, drained()));
    assert!(found.has(Rule::GroupNoLoss), "{found}");
    assert!(!found.has(Rule::GroupNoRegress), "{found}");
}

#[test]
fn a_dead_letter_or_trimmed_record_is_not_lost() {
    let mut ops = delivered_in_order();
    ops[0] = poll(10, 11, &[1, 2]);
    let dead = Drained {
        dead_letters: [0].into(),
        trimmed_below: 0,
    };
    assert_eq!(rules(&history(ops.clone(), Some(dead))), vec![]);
    let trimmed = Drained {
        dead_letters: Default::default(),
        trimmed_below: 1,
    };
    assert_eq!(rules(&history(ops, Some(trimmed))), vec![]);
}

#[test]
fn a_group_that_was_not_drained_may_hold_records() {
    let ops = vec![poll(10, 11, &[0])];
    assert_eq!(rules(&history(ops, None)), vec![]);
}

#[test]
fn a_record_delivered_after_its_ack_and_every_lower_ack_regresses() {
    let mut ops = delivered_in_order();
    // Offset 1 comes back after 0, 1 and 2 were all acked at 15.
    ops.push(poll(20, 21, &[1]));
    let found = check(&history(ops, drained()));
    assert!(found.has(Rule::GroupNoRegress), "{found}");
    assert!(!found.has(Rule::GroupNoLoss), "{found}");
}

#[test]
fn a_redelivery_while_a_lower_record_is_unacked_is_legal() {
    // Offset 1 is acked, but 0 is not: the cursor has not passed it, so the
    // group may hand it out again.
    let ops = vec![
        poll(10, 11, &[0, 1]),
        ack(12, 13, 1, GroupOutcome::Ok),
        poll(20, 21, &[0, 1]),
        ack(22, 23, 0, GroupOutcome::Ok),
        poll(24, 25, &[2]),
        ack(26, 27, 2, GroupOutcome::Ok),
    ];
    assert_eq!(rules(&history(ops, drained())), vec![]);
}

#[test]
fn an_ack_that_was_not_answered_does_not_count() {
    let mut ops = delivered_in_order();
    ops[1] = ack(12, 13, 0, GroupOutcome::Info);
    ops[2] = ack(12, 14, 1, GroupOutcome::Fail);
    ops.push(poll(20, 21, &[1]));
    assert_eq!(rules(&history(ops, drained())), vec![]);
}

#[test]
fn a_poll_that_began_before_the_acks_were_answered_is_legal() {
    let mut ops = delivered_in_order();
    ops.push(poll(14, 21, &[1]));
    assert_eq!(rules(&history(ops, drained())), vec![]);
}

#[test]
fn a_seek_between_the_ack_and_the_redelivery_allows_it() {
    let mut ops = delivered_in_order();
    ops.push(seek(16, 17));
    ops.push(poll(20, 21, &[0, 1, 2]));
    assert_eq!(rules(&history(ops, drained())), vec![]);
}

#[test]
fn a_seek_before_the_acks_does_not_excuse_a_regress() {
    let mut ops = vec![seek(1, 2)];
    ops.extend(delivered_in_order());
    ops.push(poll(20, 21, &[1]));
    let found = check(&history(ops, drained()));
    assert!(found.has(Rule::GroupNoRegress), "{found}");
}

#[test]
fn a_group_on_an_undeclared_list_is_malformed() {
    let mut history = history(delivered_in_order(), drained());
    history.groups.ops[0].group.list = "b".into();
    assert!(check(&history).has(Rule::MalformedHistory));
}

#[test]
fn a_lower_ack_that_timed_out_still_lets_a_regress_of_the_record_above_it_be_judged() {
    // The ack of 0 timed out, but it may have committed: 1 and 2 were acked,
    // so a delivery of 2 after that is a regress.
    let mut ops = delivered_in_order();
    ops[1] = ack(12, 13, 0, GroupOutcome::Info);
    ops.push(poll(20, 21, &[2]));
    let found = check(&history(ops, drained()));
    assert!(found.has(Rule::GroupNoRegress), "{found}");
}

#[test]
fn a_record_whose_own_ack_timed_out_is_never_judged() {
    // 1's ack timed out: it may not have committed, so its redelivery is legal.
    let mut ops = delivered_in_order();
    ops[2] = ack(12, 14, 1, GroupOutcome::Info);
    ops.push(poll(20, 21, &[1]));
    assert_eq!(rules(&history(ops, drained())), vec![]);
}

#[test]
fn the_coverage_counts_the_chain_and_the_records_it_judges() {
    use super::super::regress_coverage;
    let covered = regress_coverage(&history(delivered_in_order(), drained()));
    assert_eq!(covered.records, 3);
    assert_eq!(covered.chained, 3);
    assert_eq!(covered.judged, 3);
    // 0's ack timed out and 1's was refused: the chain stops at 1.
    let mut ops = delivered_in_order();
    ops[1] = ack(12, 13, 0, GroupOutcome::Info);
    ops[2] = ack(12, 14, 1, GroupOutcome::Fail);
    let covered = regress_coverage(&history(ops, drained()));
    assert_eq!((covered.chained, covered.judged), (1, 0));
}

#[test]
fn a_dead_letter_below_still_lets_a_regress_above_it_be_judged() {
    // 0 was dead-lettered and never acked. 1 and 2 were acked, so a delivery
    // of 2 afterwards is a regress; 0's own redelivery is never judged.
    let mut ops = delivered_in_order();
    ops.remove(1);
    ops.push(poll(20, 21, &[2]));
    let dead = Drained {
        dead_letters: [0].into(),
        trimmed_below: 0,
    };
    let found = check(&history(ops.clone(), Some(dead.clone())));
    assert!(found.has(Rule::GroupNoRegress), "{found}");
    assert!(!found.has(Rule::GroupNoLoss), "{found}");
    let mut again = ops;
    again.pop();
    again.push(poll(20, 21, &[0]));
    assert_eq!(rules(&history(again, Some(dead))), vec![]);
}
