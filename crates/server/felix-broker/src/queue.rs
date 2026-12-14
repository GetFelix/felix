//! Consumer groups: a stream read as a queue.
//!
//! A consumer claims a record, acknowledges it, and the group's cursor moves
//! past it once every record before it is settled too. A claim not
//! acknowledged within the visibility timeout is handed out again, and a
//! record that has failed too many times is dead-lettered so the group can
//! move on.
//!
//! Start at [`RaftGroups`], which serves every group on this broker. A
//! group's writes are entries in its stream shard's own log ([`GroupEntry`]),
//! and its state is the [`ShardGroups`] table folded from them. A durable
//! stream's shard is a Raft group; an in-memory stream's is a memory group,
//! whose groups are lost with it, as its records are.

/// The current instant, read from tokio's clock so a simulation's paused
/// virtual time governs claim expiry. Outside one it is the system clock.
pub(crate) fn now() -> std::time::Instant {
    tokio::time::Instant::now().into_std()
}

mod entry;
mod group;
mod raft;
mod table;
mod tracker;

pub use entry::{
    ClaimHolder, Claims, ClaimsSetting, CreatedBy, CreationToken, GroupEntry, GroupOp,
};
pub use group::{Claimed, GroupKey, GroupSettings, GroupSnapshot, Seek};
pub use raft::{Fenced, FreshGroups, GroupConsensus, Proposed, RaftGroups};
pub use table::{ClaimState, Folded, GroupState, GroupTable, ShardGroups, TableRefused};
pub use tracker::GroupConsumer;
