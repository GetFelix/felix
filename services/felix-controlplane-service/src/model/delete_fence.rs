//! The fence a stream or cache delete waits on: proof that the deleted
//! incarnation's Raft groups can no longer commit.
//!
//! A broker closes its member of a deleted stream or cache only once it applies the
//! delete, and until a majority of a group has, the group keeps leading and
//! acknowledging writes that go with it. So the delete records, per shard,
//! the voter sets the group could be running, and holds the name until a
//! majority of each set says its member stopped (`docs/durable-storage.md`,
//! "Deleting a stream").
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{ShardAssignment, ShardKind, StreamKey};

/// A deleted stream or cache incarnation whose groups may still commit.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct StreamDeleteFence {
    /// `Stream` or `Cache`.
    pub kind: ShardKind,
    pub tenant_id: String,
    pub namespace: String,
    /// The stream's or the cache's name.
    pub stream: String,
    /// The incarnation deleted.
    pub incarnation: u64,
    /// Per shard, every voter set its group could be running at the delete.
    pub shards: Vec<FencedShard>,
    /// Brokers that reported every member of the incarnation stopped.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub stopped: BTreeSet<String>,
}

/// Every distinct target the control plane stored for a shard's group at
/// one incarnation, kept so a delete's fence covers a target the group may
/// have committed after the control plane replaced it.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct IssuedTargets {
    pub key: super::ShardKey,
    pub incarnation: u64,
    pub sets: Vec<BTreeSet<String>>,
}

/// One shard of a [`StreamDeleteFence`].
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct FencedShard {
    pub shard: u32,
    pub voter_sets: Vec<BTreeSet<String>>,
}

impl StreamDeleteFence {
    /// The fence for deleting `incarnation` of `key`, a stream or cache of
    /// `kind`, from its shards' assignments and `issued`, every target the
    /// control plane stored for a shard at that incarnation. When `in_memory`
    /// is true, a placed leader runs a memory group with no Raft target, so it
    /// is fenced instead of skipped by `never_formed`. `None` when no shard
    /// has a group to stop.
    pub(crate) fn of<'a>(
        kind: ShardKind,
        key: &StreamKey,
        incarnation: u64,
        in_memory: bool,
        assignments: impl IntoIterator<Item = &'a ShardAssignment>,
        issued: impl Fn(&ShardAssignment) -> Vec<BTreeSet<String>>,
    ) -> Option<Self> {
        let mut shards: Vec<FencedShard> = assignments
            .into_iter()
            .filter(|assignment| assignment.incarnation == incarnation)
            .filter_map(|assignment| {
                let issued = issued(assignment);
                if !in_memory && never_formed(assignment, &issued) {
                    return None;
                }
                let voter_sets = voter_sets(assignment, issued);
                (!voter_sets.is_empty()).then_some(FencedShard {
                    shard: assignment.key.shard,
                    voter_sets,
                })
            })
            .collect();
        // Every Raft member applies the same fence.
        shards.sort_by_key(|fenced| fenced.shard);
        (!shards.is_empty()).then(|| Self {
            kind,
            tenant_id: key.tenant_id.clone(),
            namespace: key.namespace.clone(),
            stream: key.stream.clone(),
            incarnation,
            shards,
            stopped: BTreeSet::new(),
        })
    }

    /// The stream's or cache's key, with the cache's name as `stream`.
    pub fn key(&self) -> StreamKey {
        StreamKey {
            tenant_id: self.tenant_id.clone(),
            namespace: self.namespace.clone(),
            stream: self.stream.clone(),
        }
    }

    /// Whether every group is fenced: a majority of each voter set stopped.
    /// Raft commits only with a majority of its configuration, and a joint
    /// one needs a majority of both, so no group can commit again.
    ///
    /// A broker in `dead` counts as stopped: an operator declared its data
    /// directory dead, the same word an abandon of a lost group rests on,
    /// and a registration under that directory is refused. Deleting a node
    /// record does not count: it stops nothing on the broker, whose process
    /// may still run its member with its peers.
    pub(crate) fn complete(&self, dead: &BTreeSet<String>) -> bool {
        self.shards
            .iter()
            .flat_map(|fenced| &fenced.voter_sets)
            .all(|set| {
                let stopped = set
                    .iter()
                    .filter(|node| self.stopped.contains(*node) || dead.contains(*node))
                    .count();
                stopped * 2 > set.len()
            })
    }

    /// Whether `node` is in any voter set, so its stop counts.
    pub(crate) fn names(&self, node: &str) -> bool {
        self.shards
            .iter()
            .flat_map(|fenced| &fenced.voter_sets)
            .any(|set| set.contains(node))
    }
}

/// Whether no group of the shard can have formed at its incarnation, so
/// there is nothing to stop. A broker forms a group only on a target the
/// control plane stored (`RaftShards::form`), and a re-formed epoch starts
/// from one too. With no target stored now or in the history, no voters or
/// formed mark reported, and no epoch base or seed, none ever was.
fn never_formed(assignment: &ShardAssignment, issued: &[BTreeSet<String>]) -> bool {
    issued.is_empty()
        && assignment.raft.target().is_none()
        && assignment.raft.voters().is_none()
        && assignment.raft.formed().is_none()
        && assignment.raft.bases().is_none()
        && assignment.raft.seed().is_none()
}

/// Every set of voters a shard's group could be running: the placed set, the
/// voters a leader last reported committed, and every target the control
/// plane stored at the incarnation (`issued`, which includes the current
/// one).
///
/// Why that covers every configuration the group can commit under. A group
/// forms on exactly its stored target, and a leader changes voters only to a
/// target it read from the feed (`change_voters`), only once the membership
/// in its log is committed (`settled`), and never to a version older than
/// the log's (`not_older`). openraft goes through a joint configuration of
/// the committed set and the new one. So every configuration in any log is a
/// stored target, or joint over two of them, and a joint one needs a
/// majority of both. A change committed after the leader's last report, or
/// to a target the control plane replaced before the group reached it, is
/// still a target stored at the incarnation, so it is in `issued`. After the
/// delete the assignment is gone, so no new target is stored for the
/// incarnation. With a majority of every one of these stopped, no further
/// entry, membership changes included, can commit.
fn voter_sets(
    assignment: &ShardAssignment,
    issued: Vec<BTreeSet<String>>,
) -> Vec<BTreeSet<String>> {
    let placed: BTreeSet<String> = assignment
        .raft_set()
        .into_iter()
        .filter(|node| !node.is_empty())
        .collect();
    let target = assignment
        .raft
        .target()
        .map(|target| target.members.keys().cloned().collect());
    let committed = assignment
        .raft
        .voters()
        .map(|voters| voters.members.keys().cloned().collect());
    let mut sets: Vec<BTreeSet<String>> = Vec::new();
    for set in std::iter::once(placed)
        .chain(target)
        .chain(committed)
        .chain(issued)
    {
        if !set.is_empty() && !sets.contains(&set) {
            sets.push(set);
        }
    }
    sets
}

#[cfg(test)]
mod tests;
