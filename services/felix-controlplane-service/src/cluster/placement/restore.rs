//! How many copies each shard has against its replication factor.
use super::plan::{owner_of, replication_factors};
use crate::model::{Cache, Node, ShardAssignment, ShardKey, Stream};

/// How many copies a shard has against its replication factor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replication {
    pub key: ShardKey,
    pub leader: String,
    /// The replication factor.
    pub desired: u32,
    /// Copies on a serving broker that its group reports voting, the
    /// leader's included.
    pub current: u32,
    /// Copies whose broker is not serving.
    pub unavailable: Vec<String>,
}

impl Replication {
    pub fn under_replicated(&self) -> bool {
        self.current < self.desired
    }
}

/// Every assigned shard's copies against its replication factor, in key
/// order. A Raft learner is not counted: it is in no quorum.
pub fn replication(
    streams: &[Stream],
    caches: &[Cache],
    nodes: &[Node],
    existing: &[ShardAssignment],
) -> Vec<Replication> {
    let factors = replication_factors(streams, caches);
    let serving = |id: &str| {
        nodes
            .iter()
            .any(|node| node.node_id == id && node.status.lifecycle.is_serving())
    };
    let mut shards: Vec<Replication> = existing
        .iter()
        .filter_map(|assignment| {
            let desired = *factors.get(&owner_of(&assignment.key))?;
            let (up, down): (Vec<&String>, Vec<&String>) =
                assignment.nodes().partition(|node| serving(node));
            Some(Replication {
                key: assignment.key.clone(),
                leader: assignment.leader.clone(),
                desired,
                current: up
                    .iter()
                    .filter(|node| assignment.may_be_voting(node))
                    .count() as u32,
                unavailable: down.into_iter().cloned().collect(),
            })
        })
        .collect();
    shards.sort_by(|a, b| super::plan::order(&a.key).cmp(&super::plan::order(&b.key)));
    shards
}
