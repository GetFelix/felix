//! The per-shard Raft runtime: many openraft groups on one broker, each on
//! a shard's log through `felix_storage::raft_log`, all driven by one
//! ticker.
//!
//! A [`GroupRuntime`] holds this broker's member of every group it was told
//! to open. It owns no timer per group: every group is built with openraft's
//! own tick off, and the runtime's one ticker task runs each group's timer
//! check every [`RuntimeConfig::tick`]. Messages between brokers go through a
//! [`RaftTransport`]. [`PeerTransport`] carries them over the broker's peer
//! connections, and a runtime given to `PeerServer::with_raft` answers the
//! ones that arrive there. Each passes one admission check, which refuses a
//! sender outside the group, before a member sees it (`runtime/admission.rs`).
//!
//! A shard is written and read through the [`RaftShard`] that
//! [`RaftEngine::shard`] looks up once. A publish goes in through
//! [`RaftShard::propose`] and waits for its commit on
//! [`RaftShard::await_commit`]. Readers are bounded by
//! [`RaftShard::read_bound`]. [`RaftShard::publish`] does both for a broker
//! stream and hands the committed batch to its subscribers.
//!
//! This is the default shard engine. The broker service builds the runtime
//! in `node/cluster.rs`, and the `raft` feature is on by default there. The
//! design is in `docs/per-shard-raft.md`, "Group runtime".
//!
//! openraft types stay inside this module and `felix_storage::raft_log`.

mod backup_hold;
mod base_pull;
mod beats;
mod cache;
mod codec;
mod commit;
mod deliver;
mod draws;
mod engine;
mod executor;
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;
mod group;
mod install;
mod lead;
mod lease;
mod machine;
mod membership;
mod memory_group;
mod network;
mod offset_bucket;
mod offsets;
mod peer;
mod propose;
mod reach;
mod read_rounds;
mod reform;
mod root;
mod runtime;
mod sleep;
mod stream_snapshot;
#[cfg(any(test, feature = "testing"))]
mod testing;
#[cfg(test)]
mod tests;
mod ticker;
mod types;
mod wire;
// Test-only, like the peer partition: a release broker without the feature
// has no way to be told to withhold a voter change.
#[cfg(any(debug_assertions, test, feature = "fault-injection"))]
mod withhold;
#[cfg(feature = "testing")]
mod write_hold;
mod written;

pub use cache::cache_snapshot_end;
pub use deliver::{IdempotentPublish, RaftReads};
#[cfg(any(test, feature = "testing"))]
pub use draws::{TimerSeed, seed_timers};
pub use engine::{
    CacheCondition, CacheOp, CacheReplay, CacheReplayed, CacheReply, CacheWatchPoint,
    GroupWriteError, ProducerRequest, RaftEngine, RaftShard,
};
pub use group::ReadRefused;
pub use group::driver::MembershipProgress;
pub use group::placed::Placement;
pub use membership::{Target, TargetVersion};
pub use memory_group::{BrokerLease, MemoryRefusal, MemoryWrite};
pub use network::{Addressee, AgreeingPeers, RaftReply, RaftRequest, RaftTransport, Refused};
pub use peer::{PeerAddresses, PeerTransport};
pub use propose::{AckAt, AnswerAt, Batch, MAX_BATCH_RECORDS, Record, Sequenced, fits_one_entry};
pub use reform::{GapSnapshot, reform_report, reform_report_with_keys};
pub use root::{RootOpened, RootReport, open_root};
pub use runtime::{
    ElectionLoad, FollowerProgress, GroupRuntime, GroupStatus, InitializeError, InvalidTimers,
    LedReport, NotBlank, OpenError, OpenedMember, Role, RuntimeConfig,
};
pub use stream_snapshot::stream_snapshot_end;
#[cfg(any(test, feature = "testing"))]
pub use testing::UncheckedRecord;
pub use wire::MAX_HEADERED_BYTES;
pub(crate) use wire::{for_control_listener, order_key};
#[cfg(feature = "testing")]
pub use write_hold::{WriteHold, hold_writes};

/// The name `shard`'s marks go by at its data root.
pub fn mark_name(shard: &crate::ShardKey) -> String {
    runtime::mark_name(shard)
}
pub use types::{GroupId, MemberId};

pub use felix_storage::raft_copy::LogMarkMode;
pub use felix_storage::raft_log::{LogPoint, LogPositions};
