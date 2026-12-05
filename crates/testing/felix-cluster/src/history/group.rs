//! What the clients of a consumer group saw: every poll and the records it
//! handed out, every settle, and what the group held once the run drained it.
//!
//! A group reads one list. Its records are told apart by offset, so the group
//! rules need no values: the final read of the list says which offset holds
//! which appended value.

use std::collections::{BTreeMap, BTreeSet};

/// A consumer group's operations, and what each group held at the end.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupHistory {
    /// In the order they were recorded, which is completion order.
    pub ops: Vec<GroupOp>,
    /// Per group, what the run's drain left. A group with no entry was not
    /// drained, so the no-loss rule skips it.
    pub drained: BTreeMap<GroupName, Drained>,
    /// Per group, how its claims were held. A group with no entry has its
    /// claim windows left unjudged.
    pub claims: BTreeMap<GroupName, ClaimTerms>,
}

/// How a group's claims were held, which is what bounds a delivery's claim
/// window for the one-holder rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimTerms {
    /// Claims written to the log, so no leader change hands a record out
    /// while a claim on it stands. Otherwise they are leader memory.
    pub durable: bool,
    /// How long a claim stands, in the history's clock units.
    pub visibility: u64,
    /// How far a leader's clock may run behind the history's clock over one
    /// claim, in the same units. Only the `durable` rule allows for it.
    pub slack: u64,
}

/// A group of a list.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupName {
    pub list: String,
    pub group: String,
}

/// What a drained group held once the faults were healed and a consumer had
/// polled it until it answered nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Drained {
    /// Offsets the group gave up on and kept as dead letters.
    pub dead_letters: BTreeSet<u64>,
    /// Records below this offset were removed by retention, so a group that
    /// never saw them lost nothing. Zero when none were.
    pub trimmed_below: u64,
}

/// One client operation on a group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupOp {
    /// The client that ran it. A client runs one operation at a time.
    pub process: usize,
    /// When the client started it.
    pub invoke: u64,
    /// When the client learned the outcome, or gave up on learning it.
    pub complete: u64,
    pub group: GroupName,
    pub action: GroupAction,
}

/// What a group operation did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupAction {
    /// A poll that was answered. A poll that failed or timed out handed the
    /// client nothing it knows of and is not recorded.
    Poll { delivered: Vec<Delivered> },
    /// An ack, a nack or an extension of one record.
    Settle {
        offset: u64,
        settle: Settle,
        outcome: GroupOutcome,
    },
    /// A seek or a redrive: later deliveries of lower offsets are legal.
    Reset { outcome: GroupOutcome },
}

/// One record a poll handed out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delivered {
    pub offset: u64,
    /// How many times the broker said it had handed this record out.
    pub attempts: u32,
    /// The term the broker served the poll in, when it said.
    pub term: Option<u64>,
}

/// What a client did with a record it held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settle {
    Ack,
    Nack,
    Extend,
}

/// How a group write ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupOutcome {
    /// Answered as done.
    Ok,
    /// Refused: the broker said it wrote nothing.
    Fail,
    /// A timeout or an unsettled answer: it may have been written.
    Info,
}

impl GroupOp {
    /// The delivered records, when this is a poll.
    pub fn delivered(&self) -> &[Delivered] {
        match &self.action {
            GroupAction::Poll { delivered } => delivered,
            _ => &[],
        }
    }
}
