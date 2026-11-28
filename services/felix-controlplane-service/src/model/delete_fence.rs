//! The fence a stream delete waits on: proof that the deleted incarnation's
//! Raft groups can no longer commit.
//!
//! A broker closes its member of a deleted stream only once it applies the
//! delete, and until a majority of a group has, the group keeps leading and
//! acknowledging writes that go with it. So the delete records, per shard,
//! the voter sets the group could be running, and holds the name until a
//! majority of each set says its member stopped (`docs/durable-storage.md`,
//! "Deleting a stream").
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{ShardAssignment, StreamKey};

/// A deleted stream incarnation whose groups may still commit.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct StreamDeleteFence {
    pub tenant_id: String,
    pub namespace: String,
    pub stream: String,
    /// The incarnation deleted.
    pub incarnation: u64,
    /// Per shard, every voter set its group could be running at the delete.
    pub shards: Vec<FencedShard>,
    /// Brokers that reported every member of the incarnation stopped.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub stopped: BTreeSet<String>,
}

/// One shard of a [`StreamDeleteFence`].
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
pub struct FencedShard {
    pub shard: u32,
    pub voter_sets: Vec<BTreeSet<String>>,
}

impl StreamDeleteFence {
    /// The fence for deleting `incarnation` of `key` from its shards'
    /// assignments. `None` when no shard has a group to stop.
    pub(crate) fn of<'a>(
        key: &StreamKey,
        incarnation: u64,
        assignments: impl IntoIterator<Item = &'a ShardAssignment>,
    ) -> Option<Self> {
        let mut shards: Vec<FencedShard> = assignments
            .into_iter()
            .filter(|assignment| assignment.incarnation == incarnation)
            .filter_map(|assignment| {
                let voter_sets = voter_sets(assignment);
                (!voter_sets.is_empty()).then_some(FencedShard {
                    shard: assignment.key.shard,
                    voter_sets,
                })
            })
            .collect();
        // Every Raft member applies the same fence.
        shards.sort_by_key(|fenced| fenced.shard);
        (!shards.is_empty()).then(|| Self {
            tenant_id: key.tenant_id.clone(),
            namespace: key.namespace.clone(),
            stream: key.stream.clone(),
            incarnation,
            shards,
            stopped: BTreeSet::new(),
        })
    }

    pub(crate) fn key(&self) -> StreamKey {
        StreamKey {
            tenant_id: self.tenant_id.clone(),
            namespace: self.namespace.clone(),
            stream: self.stream.clone(),
        }
    }

    /// Whether every group is fenced: a majority of each voter set stopped.
    /// Raft commits only with a majority of its configuration, and a joint
    /// one needs a majority of both, so no group can commit again.
    pub(crate) fn complete(&self) -> bool {
        self.shards
            .iter()
            .flat_map(|fenced| &fenced.voter_sets)
            .all(|set| {
                let stopped = set
                    .iter()
                    .filter(|node| self.stopped.contains(*node))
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

/// Every set of voters a shard's group could be running: the placed set, the
/// target the control plane stored, and the voters a leader last reported
/// committed. A group mid-change runs between these, so a majority of each
/// covers it.
fn voter_sets(assignment: &ShardAssignment) -> Vec<BTreeSet<String>> {
    let placed: BTreeSet<String> = assignment
        .raft_set()
        .into_iter()
        .filter(|node| !node.is_empty())
        .collect();
    let target = assignment
        .raft_target
        .as_ref()
        .map(|target| target.members.keys().cloned().collect());
    let committed = assignment
        .raft_voters
        .as_ref()
        .map(|voters| voters.members.keys().cloned().collect());
    let mut sets: Vec<BTreeSet<String>> = Vec::new();
    for set in std::iter::once(placed).chain(target).chain(committed) {
        if !set.is_empty() && !sets.contains(&set) {
            sets.push(set);
        }
    }
    sets
}

#[cfg(test)]
mod tests;
