//! Deleted stream and cache incarnations whose Raft groups may still commit
//! ([`StreamDeleteFence`]).
use std::collections::BTreeSet;

use super::InMemoryStore;
use crate::model::{ShardKind, StreamDeleteFence, StreamKey};

/// Hold `key`, a stream or cache of `kind`, until the groups of its deleted
/// `incarnation` can no longer commit. Called before the shard assignments
/// go, which are the last record of the voters.
pub(super) async fn record(
    store: &InMemoryStore,
    kind: ShardKind,
    key: &StreamKey,
    incarnation: u64,
    in_memory: bool,
) {
    let shards = store.shards.read().await;
    let assignments = shards.records.iter().filter_map(|(shard, assignment)| {
        (shard.kind == kind
            && shard.tenant_id == key.tenant_id
            && shard.namespace == key.namespace
            && shard.stream == key.stream)
            .then_some(assignment)
    });
    let issued = |assignment: &crate::model::ShardAssignment| shards.issued_targets(assignment);
    if let Some(pending) =
        StreamDeleteFence::of(kind, key, incarnation, in_memory, assignments, issued)
    {
        store
            .stream_fences
            .write()
            .await
            .insert((kind, key.clone()), pending);
    }
}

/// A cache's key in the shape a fence keeps, its name as `stream`.
pub(super) fn cache_key(key: &crate::model::CacheKey) -> StreamKey {
    StreamKey {
        tenant_id: key.tenant_id.clone(),
        namespace: key.namespace.clone(),
        stream: key.cache.clone(),
    }
}

/// Whether a create of `key` must wait: its deleted incarnation's groups
/// could still acknowledge writes beside the new one.
pub(super) async fn holds(store: &InMemoryStore, kind: ShardKind, key: &StreamKey) -> bool {
    store
        .stream_fences
        .read()
        .await
        .contains_key(&(kind, key.clone()))
}

/// Every delete still waiting on its fence, streams then caches, by name.
pub(super) async fn all(store: &InMemoryStore) -> Vec<StreamDeleteFence> {
    let mut fences: Vec<_> = store.stream_fences.read().await.values().cloned().collect();
    fences.sort_by(|a, b| {
        (
            a.kind == ShardKind::Cache,
            &a.tenant_id,
            &a.namespace,
            &a.stream,
        )
            .cmp(&(
                b.kind == ShardKind::Cache,
                &b.tenant_id,
                &b.namespace,
                &b.stream,
            ))
    });
    fences
}

/// Count `node_id`'s word that every member it held of `incarnation` of
/// `key` stopped, and end the fence once it is complete. Returns whether no
/// fence is left for that incarnation. A report for any other incarnation,
/// or from a broker no voter set names, changes nothing.
pub(super) async fn stopped(
    store: &InMemoryStore,
    node_id: &str,
    kind: ShardKind,
    key: &StreamKey,
    incarnation: u64,
) -> bool {
    let dead = dead_nodes(store).await;
    let mut fences = store.stream_fences.write().await;
    let entry = (kind, key.clone());
    let Some(fence) = fences
        .get_mut(&entry)
        .filter(|fence| fence.incarnation == incarnation)
    else {
        return true;
    };
    if fence.names(node_id) {
        fence.stopped.insert(node_id.to_string());
    }
    if !fence.complete(&dead) {
        return false;
    }
    fences.remove(&entry);
    metrics::counter!("felix_stream_delete_fences_completed_total").increment(1);
    true
}

/// End every fence that `dead`, the nodes declared dead, completes. Called
/// with the node state held, after a declaration.
pub(super) async fn end_completed(store: &InMemoryStore, dead: &BTreeSet<String>) {
    let mut fences = store.stream_fences.write().await;
    let before = fences.len();
    fences.retain(|_, fence| !fence.complete(dead));
    let ended = before - fences.len();
    if ended > 0 {
        metrics::counter!("felix_stream_delete_fences_completed_total").increment(ended as u64);
    }
}

/// Whether a fence still waiting names `node_id` and has not had its stop.
pub(super) async fn names(store: &InMemoryStore, node_id: &str) -> bool {
    store
        .stream_fences
        .read()
        .await
        .values()
        .any(|fence| fence.names(node_id) && !fence.stopped.contains(node_id))
}

async fn dead_nodes(store: &InMemoryStore) -> BTreeSet<String> {
    store
        .nodes
        .read()
        .await
        .dead
        .iter()
        .map(|declared| declared.node_id.clone())
        .collect()
}
