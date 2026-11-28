//! The policy placement moves shards under, and what one pass has handed
//! out of it.
use std::collections::BTreeSet;
use std::sync::Arc;

use felix_router::RegionRouter;

/// One at a time, like the broker's rebuild limit: a move is a full copy of
/// a shard's log.
pub const DEFAULT_MAX_CONCURRENT_MOVES: usize = 1;

/// How long a move may copy before it is given up: long enough for a large
/// shard under a bandwidth limit, short enough that a copy that is stuck
/// gives its slot back the same hour.
pub const DEFAULT_MOVE_TIMEOUT_MILLIS: u64 = 30 * 60 * 1_000;

/// How long a follower's broker may be gone before placement copies the
/// shard somewhere else: longer than a broker restart takes, so a rolling
/// restart does not copy every shard once per broker.
pub const DEFAULT_RESTORE_AFTER_MILLIS: u64 = 5 * 60 * 1_000;

/// How long a restore's new copy may go without its reported position moving
/// before the restore is given up. A copy being shipped to moves every pass;
/// one that has not in two minutes is not going to, and it holds the move slot
/// every other short shard is waiting for.
pub const DEFAULT_RESTORE_STALL_MILLIS: u64 = 2 * 60 * 1_000;

/// How long after a cluster's first broker registered a new shard waits for
/// enough brokers to hold all its copies before it is placed on fewer.
/// Brokers started together register within a second or two of each other.
pub const DEFAULT_PLACEMENT_SETTLE_MILLIS: u64 = 10_000;

/// How moves are paced, and which regions a shard may be placed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MovePolicy {
    /// Copies in flight at once, cluster-wide: moves from staging to
    /// cut-over, and follower replacements until the new follower has caught
    /// up. `0` starts nothing: a drain waits and an imbalance stays, both
    /// visibly.
    pub max_concurrent: usize,
    /// Copies in flight into or out of any one node. `None` is no limit
    /// beyond `max_concurrent`.
    pub max_per_node: Option<usize>,
    /// How long a move may copy before the fence, or a replacement before it
    /// has caught up, before it is abandoned. `None` never gives up.
    pub timeout_millis: Option<u64>,
    /// How long a follower's broker must have been down or gone, or its copy
    /// reported halted, before placement replaces the copy it held, restoring
    /// the replication factor.
    /// `None` never replaces one; a replica set short of the factor is still
    /// topped up.
    pub restore_after_millis: Option<u64>,
    /// How long a restore's new copy may go without its reported position
    /// moving, as this instance watched it, before the restore is given up and
    /// its slot goes to the next shard. `None` waits for `timeout_millis`.
    pub restore_stall_millis: Option<u64>,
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
}

impl Default for MovePolicy {
    fn default() -> Self {
        Self {
            max_concurrent: DEFAULT_MAX_CONCURRENT_MOVES,
            max_per_node: None,
            timeout_millis: Some(DEFAULT_MOVE_TIMEOUT_MILLIS),
            restore_after_millis: Some(DEFAULT_RESTORE_AFTER_MILLIS),
            restore_stall_millis: Some(DEFAULT_RESTORE_STALL_MILLIS),
            settle_millis: Some(DEFAULT_PLACEMENT_SETTLE_MILLIS),
            paused: false,
            departed: BTreeSet::new(),
            regions: Arc::new(RegionRouter::new(String::new())),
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
}
