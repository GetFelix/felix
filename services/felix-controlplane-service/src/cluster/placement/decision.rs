//! What placement decided for a shard, and why it could not do more.
use crate::model::ShardAssignment;

/// What placement decided for one shard.
// One per shard per pass, so the size of the move variant costs nothing worth
// a box at every match.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// The existing assignment is still valid. Nothing to write.
    Kept,
    /// This shard needs an assignment written: a leader, and the followers that
    /// will hold a copy of it.
    Place(String, Vec<String>),
    /// One step of a planned move, as the assignment to write for it.
    Move(MoveStep, ShardAssignment),
    /// A move is in progress and this pass can do nothing for it yet.
    Waiting(Blocked),
    /// A new shard waits for more brokers to register before it is placed:
    /// `live` are, fewer than its replication factor, and the cluster is
    /// within `MovePolicy::settle_millis` of its first broker registering.
    /// Placed on what is live at `until_millis`, on the store's clock, if no
    /// more have come.
    Settling {
        live: u32,
        until_millis: u64,
    },
    Unplaceable(Unplaceable),
}

/// The steps of a planned move. Each is one assignment write at a new
/// generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoveStep {
    /// An operator gave up the log of a shard whose only copies are out of
    /// reach: `to` leads it afresh, and whatever `from` held is lost.
    Discard { from: String, to: String },
    /// A Raft shard's placement leader moves to another member of its set.
    /// Only `leader` changes: the group keeps its members, and once brokers
    /// follow placement its leader hands over to the one placement names.
    RaftLeader { from: String, to: String },
    /// The group reported `to`, the leader an operator moved a Raft shard
    /// to within its set, leading: the move ends.
    RaftLeaderLanded { to: String },
    /// An operator's move of a Raft shard's leader within its set did not
    /// land within `RAFT_OPERATOR_LEADER_MILLIS`: `to` is named, the member
    /// the group runs while a member is down, else `from` again, and the
    /// move ends.
    RaftLeaderTimedOut { from: String, to: String },
    /// A member of a Raft shard's group is swapped for `to`, a broker outside
    /// the set, in one write: a follower on an internal, draining or lost
    /// broker, or the leader's seat on an operator move outside the set, when
    /// `to` is also named leader. The group's leader adds `to` as a learner
    /// and then swaps the voters through its membership change, so the group
    /// is never below its replication factor.
    RaftReplace { from: String, to: String },
    /// A Raft shard's set, short of its replication factor, grows by `to`,
    /// live brokers outside it. The group's leader adds them as learners and
    /// promotes them together once they catch up (or one at a time below
    /// metadata level 72, #3296).
    RaftTopUp { to: Vec<String> },
    /// A Raft shard placed on fewer brokers than its replication factor,
    /// whose group never formed, is placed in full: `to` joins the set in
    /// one write, and the brokers form the group on it.
    RaftFill { to: Vec<String> },
    /// A hybrid move left on a Raft shard is dropped. Its group never
    /// reports what the move waits for.
    RaftMoveDropped,
    /// An RF 1 shard's move is undone: `node`, the destination, leaves the
    /// set and the old broker keeps the shard, because `node` is down,
    /// draining or gone before it votes, or draining while it votes, or an
    /// operator moved the shard back.
    RaftMoveUndone { node: String },
    /// An in-memory shard is released from `from`, which is up, to `to`:
    /// `from` is named again `Draining` with `to` as successor. `to` is named
    /// owner once `from` reports the shard closed (`in_memory::place_released`,
    /// counted as `owner_replaced`), or once `from` is down. Nothing is
    /// copied, so `to` starts empty.
    OwnerReleased { from: String, to: String },
}

impl MoveStep {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Discard { .. } => "discard",
            Self::RaftLeader { .. } => "raft_leader",
            Self::RaftLeaderLanded { .. } => "raft_leader_landed",
            Self::RaftLeaderTimedOut { .. } => "raft_leader_timed_out",
            Self::RaftReplace { .. } => "raft_replace",
            Self::RaftTopUp { .. } => "raft_top_up",
            Self::RaftFill { .. } => "raft_fill",
            Self::RaftMoveDropped => "raft_move_dropped",
            Self::RaftMoveUndone { .. } => "raft_move_undone",
            Self::OwnerReleased { .. } => "owner_released",
        }
    }
}

/// Why a Raft shard's member must leave its set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Leaving {
    /// Its broker is marked internal and holds no tenant shards.
    Internal,
    /// Its broker is draining, or outside the stream's allowed regions.
    Draining,
    /// Its broker has been down or gone for `restore_after_millis`.
    Lost,
    /// Its broker has no encryption root key and the tenant encrypts, so the
    /// broker does not open the copy. Only for a set whose group never formed.
    NoRootKey,
}

impl std::fmt::Display for Leaving {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Internal => "an internal node",
            Self::Draining => "draining",
            Self::Lost => "lost",
            Self::NoRootKey => "without an encryption root key",
        })
    }
}

/// Why a move could not advance this pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Blocked {
    /// The successor, or a follower being copied in, is not yet within
    /// `MovePolicy::fence_max_lag_records` of the leader.
    DestinationCatchingUp { successor: String },
    /// The assignment is `Draining` and the leader has not reported drained:
    /// writes are still in flight there, or its group state or counters are
    /// not yet on every replica that could take over.
    LeaderStopping,
    /// The leader has deregistered, and the next step would name it again at
    /// a new generation (a fenced move giving up, or a refused generation).
    /// The shard waits for another copy to take it, or fails over once the
    /// leader's lease has run out.
    LeaderDeparted,
    /// A move is wanted, and this pass already started as many Raft leader
    /// changes or replacements as one pass may.
    MoveLimit,
    /// The leader is draining and no live node can take the shard.
    NoDestination,
    /// The leader is draining, and the only live nodes that could take the
    /// shard hold a copy of it replication has stopped for. `node` is one.
    DestinationHalted { node: String, reason: String },
    /// A move is wanted, and placement is paused.
    Paused,
    /// A move for balance is wanted, and a broker is down or a copy is being
    /// restored. It starts once that is over.
    Recovering,
    /// The set is above the replication factor, and no follower can go yet:
    /// a report at this generation does not show the rest caught up without
    /// one of them.
    OverFactor,
    /// A move is wanted, and this shard's last `given_up` moves in a row
    /// were given up at the fence: the next starts at `until_millis`, on the
    /// store's clock.
    BackingOff { given_up: u32, until_millis: u64 },
    /// A cut-over's set change is pending: nothing else changes the set
    /// until the leader reports the joint start, or the change is dropped
    /// (a timeout, a cancel, a failover).
    SetChangePending,
    /// A Raft shard has a member that must leave (`why`), and no live node
    /// outside the set can take its place. The set stays as it is, below no
    /// quorum, until one registers.
    NoReplacement { node: String, why: Leaving },
    /// A Raft shard has a member that must leave (`why`), and another member,
    /// `node`, is not serving. The leaving member stays until it is, so the
    /// group can finish the change.
    MemberDown { node: String, why: Leaving },
    /// A Raft shard's member is replaced once the control plane has stored
    /// the group's target for its current set: one set change at a time.
    TargetUnsettled,
    /// A Raft shard's set stays until a leader of its group has reported:
    /// a second set with its own target could form beside the first (#2794).
    Unformed,
    /// A formed Raft group has not reported voters that keep a majority of
    /// the next set (#2905).
    Unapplied,
    /// An RF 1 shard's move reached two voters, and the destination `node`
    /// is not serving. Either set of one needs its vote, so the shard stays
    /// until it is back or an operator re-forms the group.
    MoveStranded { node: String },
    /// A Raft shard has never formed, because it is placed on fewer brokers
    /// than its replication factor or on one that cannot open it, and the
    /// write that places it in full waits for `held`.
    Unfilled { held: Box<Blocked> },
    /// Fewer brokers may take a copy (`eligible`: live, not draining, allowed
    /// by the stream's region and storage, and with an encryption root key if
    /// the tenant encrypts) than the replication factor needs.
    TooFewBrokers { eligible: u32, needed: u32 },
}

impl std::fmt::Display for Blocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DestinationCatchingUp { successor } => {
                write!(f, "waiting for {successor} to catch up")
            }
            Self::LeaderStopping => write!(
                f,
                "waiting for the leader to stop serving and hand over its logs"
            ),
            Self::LeaderDeparted => write!(
                f,
                "the leader has deregistered; waiting for a caught-up copy to take over, or for its lease to run out"
            ),
            Self::MoveLimit => write!(f, "waiting for a move slot"),
            Self::NoDestination => write!(f, "no live node can take this shard"),
            Self::DestinationHalted { node, reason } => write!(
                f,
                "no live node can take this shard: the copy on {node} is halted ({reason})"
            ),
            Self::Paused => write!(f, "placement is paused"),
            Self::Recovering => write!(
                f,
                "a broker is down or a copy is being restored; moves for balance wait until that is over"
            ),
            Self::OverFactor => write!(
                f,
                "waiting for the replicas to catch up before dropping one above the replication factor"
            ),
            Self::BackingOff {
                given_up,
                until_millis,
            } => write!(
                f,
                "the last {given_up} moves of this shard were given up at the fence; \
                 the next starts at {until_millis}"
            ),
            Self::SetChangePending => write!(
                f,
                "waiting for the leader to report its start acknowledged on both the old and the new replica set"
            ),
            Self::NoReplacement { node, why } => write!(
                f,
                "the copy on {node}, {why}, has no live node to move to; it stays until one can take it"
            ),
            Self::MemberDown { node, why } => write!(
                f,
                "a copy must move off a broker that is {why}; waiting for {node} to serve before replacing it"
            ),
            Self::TargetUnsettled => write!(
                f,
                "waiting for the group's membership target for its current set before changing it"
            ),
            Self::Unformed => write!(f, "waiting for the group to form before changing its set"),
            Self::Unapplied => write!(
                f,
                "waiting for the group to report voters that keep a majority of the next set"
            ),
            Self::MoveStranded { node } => write!(
                f,
                "{node} votes in this group of two and is not serving; the move finishes once it is back, or re-form the group without it"
            ),
            Self::Unfilled { held } => write!(
                f,
                "the group has not formed: fewer brokers than its replication factor can hold it, \
                 and the write that places it in full waits ({held})"
            ),
            Self::TooFewBrokers { eligible, needed } => write!(
                f,
                "{eligible} brokers may take a copy (live, not draining, allowed by the \
                 stream's region and storage, and with an encryption root key if the tenant \
                 encrypts) and the replication factor needs {needed}"
            ),
        }
    }
}

/// Why a shard could not be placed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unplaceable {
    /// No node is live.
    NoEligibleNode,
    /// Every live node is at its `max_shards` cap.
    AllNodesAtCapacity,
    /// The shard was replicated, its leader is gone, and no replica that holds
    /// the log can take over.
    ///
    /// Deliberately unavailable rather than placed elsewhere. A node that has
    /// never seen the shard would serve an empty log at a new generation while
    /// the records sat on replicas that were not chosen — the failover would
    /// *be* the data loss, and nothing downstream would report it as one. This
    /// is visible, and it resolves on its own when a replica catches up or the
    /// old leader returns, or when an operator abandons the log.
    NoCaughtUpReplica,
    /// The shard has no replicas and its leader, which holds the only copy of
    /// the log, is not serving.
    ///
    /// Unavailable for the same reason as `NoCaughtUpReplica`. It resolves
    /// when `leader` returns, or when an operator abandons the log and has
    /// the shard placed afresh.
    OwnerUnavailable { leader: String },
    /// The stream belongs to `region`, and no live node is in it or in a
    /// region it has a bridge to. Not placed elsewhere: that is exactly the
    /// copy the region policy exists to refuse.
    NoNodeInRegion { region: String },
    /// The shard is a durable stream's or a cache's, and every live node it
    /// may use has no durable storage.
    NoDurableStorage,
    /// The shard is a durable stream's or a cache's of a tenant with an
    /// encryption key, and no live node it may use has an encryption root
    /// key: none of them would open it.
    NoRootKey,
}

impl std::fmt::Display for Unplaceable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoEligibleNode => write!(f, "no live node is available to lead this shard"),
            Self::AllNodesAtCapacity => {
                write!(f, "every live node is at its max_shards capacity")
            }
            Self::NoCaughtUpReplica => write!(
                f,
                "the leader is gone and no replica holding this shard's log can take over"
            ),
            Self::OwnerUnavailable { leader } => write!(
                f,
                "the only copy of this shard's log is on {leader}, which is not serving; \
                 waiting for it to return"
            ),
            Self::NoNodeInRegion { region } => write!(
                f,
                "no live node is in region {region} or in a region bridged from it"
            ),
            Self::NoDurableStorage => write!(
                f,
                "every live node this shard may use has no durable storage and holds only \
                 in-memory stream shards"
            ),
            Self::NoRootKey => write!(
                f,
                "the tenant has an encryption key and no live node this shard may use has an \
                 encryption root key; set it on enough brokers and restart them"
            ),
        }
    }
}

#[cfg(test)]
mod tests;
