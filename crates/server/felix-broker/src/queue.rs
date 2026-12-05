//! Consumer groups: a stream read as a queue.
//!
//! A consumer claims a record, acknowledges it, and the group's cursor moves
//! past it once every record before it is settled too. A claim not
//! acknowledged within the visibility timeout is handed out again, and a
//! record that has failed too many times is dead-lettered so the group can
//! move on.
//!
//! Start at [`GroupReader`], which joins the other three: [`ConsumerGroups`]
//! keeps each group's durable cursor, the in-memory tracker holds what is
//! currently handed out, and [`DeadLetters`] records the offsets a group gave
//! up on.
//!
//! On a Raft stream shard a group's writes are entries in the shard's own
//! log instead ([`GroupEntry`]).

/// The current instant, read from tokio's clock so a simulation's paused
/// virtual time governs claim expiry. Outside one it is the system clock.
pub(crate) fn now() -> std::time::Instant {
    tokio::time::Instant::now().into_std()
}

mod cursors;
mod dead_letters;
mod entry;
mod raft;
mod reader;
mod table;
mod tracker;

pub use cursors::ConsumerGroups;
pub use dead_letters::DeadLetters;
pub use entry::{
    ClaimHolder, Claims, ClaimsSetting, CreatedBy, CreationToken, GroupEntry, GroupOp,
};
pub use raft::{Fenced, FreshGroups, GroupConsensus, Proposed, RaftGroups};
pub use reader::{Claimed, GroupKey, GroupReader, GroupSnapshot, Seek};
pub use table::{ClaimState, Folded, GroupState, GroupTable, ShardGroups, TableRefused};
pub use tracker::GroupConsumer;
