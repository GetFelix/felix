//! The policy placement moves shards under, and what one pass has handed
//! out of it.
use std::collections::BTreeSet;
use std::sync::Arc;

use felix_router::RegionRouter;

/// How long a follower's broker may be gone before placement copies the
/// shard somewhere else: longer than a broker restart takes, so a rolling
/// restart does not copy every shard once per broker.
pub const DEFAULT_RESTORE_AFTER_MILLIS: u64 = 5 * 60 * 1_000;

/// How long after a cluster's first broker registered a new shard waits for
/// enough brokers to hold all its copies before it is placed on fewer.
/// Brokers started together register within a second or two of each other.
pub const DEFAULT_PLACEMENT_SETTLE_MILLIS: u64 = 10_000;

/// How moves are paced, and which regions a shard may be placed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MovePolicy {
    /// How long a follower's broker must have been down or gone, or its copy
    /// reported halted, before placement replaces the copy it held, restoring
    /// the replication factor.
    /// `None` never replaces one; a replica set short of the factor is still
    /// topped up.
    pub restore_after_millis: Option<u64>,
    /// How long after the cluster's first broker registered a new shard
    /// waits for as many live brokers as its replication factor before it
    /// is placed on fewer. Only a young cluster waits: one whose oldest
    /// broker registered longer ago places on whatever is live. `None` never
    /// waits.
    pub settle_millis: Option<u64>,
    /// Placement starts no moves or replacements of its own; those in flight
    /// go on, and an operator may still start one. Not configuration: each
    /// pass reads it from the store (`POST /v1/placement/pause`).
    pub paused: bool,
    /// Brokers that deregistered while their last lease may still run.
    /// Placement sees them as draining so what they lead stays put, but none
    /// is handed leadership: a broker deregisters as it stops. Not
    /// configuration: each pass reads it from the store.
    pub departed: BTreeSet<String>,
    /// Where a stream with a home region may have copies: that region, and
    /// any region the allowlist bridges it to (`FELIX_REGION_BRIDGES`). A
    /// stream without one is placed anywhere.
    pub regions: Arc<RegionRouter<String>>,
    /// Tenants with an encryption key. A copy of their durable shards goes
    /// only to a node that reports an encryption root key. Not configuration:
    /// each pass reads it from the store.
    pub encrypting: Arc<BTreeSet<String>>,
    /// Whether the metadata group is at or above level 72 (`JOINT_TOP_UP_LEVEL`),
    /// letting a short formed Raft set top up in one joint change (#3296).
    /// Not configuration: each pass reads it from the store.
    pub joint_top_up: bool,
}

impl Default for MovePolicy {
    fn default() -> Self {
        Self {
            restore_after_millis: Some(DEFAULT_RESTORE_AFTER_MILLIS),
            settle_millis: Some(DEFAULT_PLACEMENT_SETTLE_MILLIS),
            paused: false,
            departed: BTreeSet::new(),
            regions: Arc::new(RegionRouter::new(String::new())),
            encrypting: Arc::default(),
            joint_top_up: true,
        }
    }
}

/// What one pass has started so far, against the policy it runs under.
pub(super) struct Moves {
    policy: MovePolicy,
    /// Whether a move may start for the cluster's leader totals.
    pub(super) cluster_moves: bool,
    /// A broker is down, or a copy is being restored: nothing starts for
    /// balance, so no shard changes leader behind brokers busy failing over
    /// (#1805). Drains, replacements and an operator's moves go on.
    pub(super) recovering: bool,
    /// Whether some shard wanted a move for its stream's spread.
    pub(super) stream_wanted: bool,
    /// Raft shards this pass named a new leader for.
    pub(super) raft_leaders: usize,
    /// Raft shards this pass replaced an internal member of.
    pub(super) raft_replacements: usize,
}

impl Moves {
    pub(super) fn new(policy: MovePolicy) -> Self {
        Self {
            policy,
            cluster_moves: true,
            recovering: false,
            stream_wanted: false,
            raft_leaders: 0,
            raft_replacements: 0,
        }
    }

    /// Whether placement is paused.
    pub(super) fn paused(&self) -> bool {
        self.policy.paused
    }

    /// Whether formed-set changes keep half of reported voters (level 72, #3296).
    pub(super) fn joint_top_up(&self) -> bool {
        self.policy.joint_top_up
    }
}
