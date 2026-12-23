//! The node catalog: registration, heartbeats, expiry and lifecycle moves.
use super::InMemoryStore;
use crate::model::{DeclaredDead, Node, NodeChange, NodeChangeOp, NodeLifecycle, NodePatchRequest};
use crate::store::{ChangeSet, Snapshot, StoreError, StoreResult};

/// Whether a registration is held to the enabled fleet features.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FleetRule {
    /// Refuse a node lacking an enabled fleet feature.
    Enforce,
    /// Neither check nor store features: the Raft entry from before they
    /// existed, which an older member applies exactly this way.
    Ignore,
}

/// How a registration is held to the declared-dead data directories.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct DeadRule<'a> {
    /// Refuse a storage id declared dead under any node id, and
    /// `replaced` if it was (level 67). Unset, only the node's own
    /// declarations count, as before.
    pub(crate) by_storage: bool,
    /// The storage id the broker rotated from before registering.
    pub(crate) replaced: Option<&'a str>,
}

pub(super) async fn register_node(
    store: &InMemoryStore,
    mut node: Node,
    rule: FleetRule,
    dead: DeadRule<'_>,
) -> StoreResult<Node> {
    node.validate().map_err(invalid_node)?;
    let mut state = store.nodes.write().await;

    match rule {
        // Under the write lock, so a finalize cannot land between the check
        // and the insert.
        FleetRule::Enforce => crate::cluster::fleet::admit(&state.fleet_enabled, &node)?,
        FleetRule::Ignore => node.status.features.clear(),
    }

    if let Some(refused) = dead_registration(&state.dead, &node, dead) {
        return Err(refused);
    }

    if let Some((holder, _)) = state.records.iter().find(|(id, existing)| {
        existing.spec.advertise_addr == node.spec.advertise_addr && *id != &node.node_id
    }) {
        return Err(StoreError::Conflict(format!(
            "advertise_addr {} is already registered to node {holder}",
            node.spec.advertise_addr
        )));
    }

    let stored = match state.records.get(&node.node_id) {
        Some(existing) => {
            // Re-registering without the role would quietly put a core
            // machine back in placement; clearing it is an operator's act.
            if existing.spec.is_internal() && !node.spec.is_internal() {
                return Err(invalid_node(
                    crate::model::NodeValidationError::RoleDropped(node.node_id.clone()),
                ));
            }
            if !existing
                .status
                .lifecycle
                .can_transition_to(node.status.lifecycle)
            {
                return Err(invalid_transition(
                    existing.status.lifecycle,
                    node.status.lifecycle,
                ));
            }
            Node {
                status: crate::model::NodeStatus {
                    // The identity outlives the process, so its first
                    // registration is what dates it.
                    registered_at_millis: existing.status.registered_at_millis,
                    incarnation: existing.status.incarnation + 1,
                    ..node.status
                },
                ..node
            }
        }
        None => Node {
            status: crate::model::NodeStatus {
                incarnation: 0,
                ..node.status
            },
            ..node
        },
    };

    state.records.insert(stored.node_id.clone(), stored.clone());
    // A new process may run on a data directory restored from a backup, so
    // what the last one counted says nothing about it.
    state.censuses.remove(&stored.node_id);
    state.record(
        NodeChangeOp::Registered,
        &stored.node_id,
        Some(stored.clone()),
    );
    metrics::counter!("felix_node_changes_total", "op" => "registered").increment(1);
    Ok(stored)
}

pub(super) async fn finalize_fleet_feature(
    store: &InMemoryStore,
    feature: &str,
) -> StoreResult<std::collections::BTreeSet<String>> {
    let mut state = store.nodes.write().await;
    if !state.fleet_enabled.contains(feature) {
        crate::cluster::fleet::check_finalize(state.records.values(), feature)?;
        state.fleet_enabled.insert(feature.to_string());
    }
    Ok(state.fleet_enabled.clone())
}

pub(super) async fn get_node(store: &InMemoryStore, node_id: &str) -> StoreResult<Node> {
    store
        .nodes
        .read()
        .await
        .records
        .get(node_id)
        .cloned()
        .ok_or_else(|| StoreError::NotFound("node".into()))
}

pub(super) async fn list_nodes(store: &InMemoryStore) -> StoreResult<Vec<Node>> {
    let mut items: Vec<Node> = store.nodes.read().await.records.values().cloned().collect();
    items.sort_by(|a, b| a.node_id.cmp(&b.node_id));
    Ok(items)
}

pub(super) async fn patch_node(
    store: &InMemoryStore,
    node_id: &str,
    patch: NodePatchRequest,
) -> StoreResult<Node> {
    let mut state = store.nodes.write().await;
    let existing = state
        .records
        .get(node_id)
        .ok_or_else(|| StoreError::NotFound("node".into()))?;
    let patched = patch.apply(existing).map_err(invalid_node)?;

    if let Some((holder, _)) = state.records.iter().find(|(id, other)| {
        other.spec.advertise_addr == patched.spec.advertise_addr && *id != node_id
    }) {
        return Err(StoreError::Conflict(format!(
            "advertise_addr {} is already registered to node {holder}",
            patched.spec.advertise_addr
        )));
    }

    state.records.insert(node_id.to_string(), patched.clone());
    state.record(NodeChangeOp::Updated, node_id, Some(patched.clone()));
    metrics::counter!("felix_node_changes_total", "op" => "updated").increment(1);
    Ok(patched)
}

/// Refuses a registration under a storage id declared dead, or under no
/// storage id once any of the node's directories was: the second cannot be
/// told apart from the dead copy coming back.
///
/// With `rule.by_storage` a storage id declared dead is refused under any
/// node id, and so is a registration that rotated from one, so a dead disk
/// cannot come back under another `FELIX_NODE_ID` or a fresh storage id. A
/// declaration of a node with no storage id names none, and matches only
/// its own node id.
fn dead_registration(
    dead: &std::collections::BTreeSet<DeclaredDead>,
    node: &Node,
    rule: DeadRule<'_>,
) -> Option<StoreError> {
    if rule.by_storage {
        let dead_storage = |storage_id: &str| {
            dead.iter()
                .find(|dead| !dead.storage_id.is_empty() && dead.storage_id == storage_id)
        };
        if let Some(declared) = node.status.storage_id.as_deref().and_then(dead_storage) {
            return Some(StoreError::Conflict(format!(
                "storage id {} was declared dead as node {}; it registers again only with a \
                 new data directory",
                declared.storage_id, declared.node_id
            )));
        }
        if let Some(declared) = rule.replaced.and_then(dead_storage) {
            return Some(StoreError::Conflict(format!(
                "node {} rotated its storage id from {}, which was declared dead as node {}; \
                 it registers again only with a new data directory",
                node.node_id, declared.storage_id, declared.node_id
            )));
        }
    }
    let mut declared = dead.iter().filter(|dead| dead.node_id == node.node_id);
    let refused = match &node.status.storage_id {
        Some(storage_id) => declared.any(|dead| &dead.storage_id == storage_id),
        None => declared.next().is_some(),
    };
    refused.then(|| {
        StoreError::Conflict(format!(
            "node {} was declared dead under storage id {}; it registers again only \
             with a new data directory",
            node.node_id,
            node.status
                .storage_id
                .as_deref()
                .unwrap_or("(none reported)")
        ))
    })
}

/// Declare `node_id`'s data directory dead, under the storage id it is
/// registered with. Idempotent.
///
/// Only a node that is not serving (down or left) can be declared dead:
/// a live one could still vote and commit beside a group the re-form
/// starts without it. A node that reported no storage id is refused, or
/// with `unstored` (level 67) declared by its node id alone, so it stops
/// holding a tenant key retire back and can be deleted.
pub(super) async fn declare_node_dead(
    store: &InMemoryStore,
    node_id: &str,
    unstored: bool,
) -> StoreResult<DeclaredDead> {
    let mut state = store.nodes.write().await;
    let node = state
        .records
        .get(node_id)
        .ok_or_else(|| StoreError::NotFound("node".into()))?;
    if matches!(
        node.status.lifecycle,
        NodeLifecycle::Live | NodeLifecycle::Draining
    ) {
        return Err(StoreError::Conflict(format!(
            "node {node_id} is {:?}; only a node that is down or left can be declared dead",
            node.status.lifecycle
        )));
    }
    let storage_id = match node.status.storage_id.clone() {
        Some(storage_id) => storage_id,
        // A registration under this node id with no storage id is refused
        // once any declaration names it, so none is needed.
        None if unstored => String::new(),
        None => {
            return Err(StoreError::Conflict(format!(
                "node {node_id} reported no storage id, so its data directory cannot be named"
            )));
        }
    };
    let declared = DeclaredDead {
        node_id: node_id.to_owned(),
        storage_id,
    };
    state.dead.insert(declared.clone());
    // Its stops count from now on, so a fence it completes ends here.
    let dead = state.dead.iter().map(|dead| dead.node_id.clone()).collect();
    super::delete_fences::end_completed(store, &dead).await;
    Ok(declared)
}

pub(super) async fn delete_node(
    store: &InMemoryStore,
    node_id: &str,
    needs_dead: bool,
) -> StoreResult<()> {
    // Nodes before shards, the order an assignment write takes them in, and
    // held across the check: released in between, a write could validate
    // this node and land an assignment to it after the count.
    let mut state = store.nodes.write().await;
    let Some(node) = state.records.get(node_id) else {
        return Err(StoreError::NotFound("node".into()));
    };
    // The record is what holds a tenant key retire back for its disk, and
    // a census only says what was there when it was taken. A declaration
    // refuses the disk for good, so only then may the record go.
    if needs_dead && !state.is_declared_dead(node) {
        return Err(StoreError::Conflict(format!(
            "node {node_id} is not declared dead; its disk could come back holding keyrings \
             a tenant key retire would need. Declare it dead first \
             (POST /v1/nodes/{node_id}/declare-dead)"
        )));
    }

    // Refused rather than cascaded: deleting the assignment would erase the
    // only record of where that shard's data lives.
    let held = store
        .shards
        .read()
        .await
        .records
        .values()
        // A pending set's members too, or taking the set would name a node
        // that is gone. Only level 21 entries write one, so a member that
        // predates it never holds one to decide differently on.
        .filter(|assignment| assignment.named_nodes().any(|node| node == node_id))
        .count();
    if held > 0 {
        return Err(StoreError::Conflict(format!(
            "node {node_id} still holds {held} shard(s); reassign them first"
        )));
    }
    // A delete fence still counts on this node's word. Without its record
    // it could neither report nor be declared dead, and the fence would
    // never end. Declared dead, its record may go: the declaration stays
    // and counts for it.
    let declared = state.dead.iter().any(|dead| dead.node_id == node_id);
    if !declared && super::delete_fences::names(store, node_id).await {
        return Err(StoreError::Conflict(format!(
            "node {node_id} is a voter a stream or cache delete is waiting on; \
             declare it dead first (POST /v1/nodes/{node_id}/declare-dead)"
        )));
    }

    if state.records.remove(node_id).is_none() {
        return Err(StoreError::NotFound("node".into()));
    }
    state.censuses.remove(node_id);
    // A re-registration starts at incarnation 0 again, so a kept
    // acknowledgement would match the new process and count a wiped broker
    // at its predecessor's value. Under the node lock, as a record is.
    store.placement.write().await.acks.remove(node_id);
    state.record(NodeChangeOp::Deregistered, node_id, None);
    metrics::counter!("felix_node_changes_total", "op" => "deregistered").increment(1);
    Ok(())
}

pub(super) async fn record_node_heartbeat(
    store: &InMemoryStore,
    node_id: &str,
    incarnation: u64,
    at_millis: u64,
    stamp_left: bool,
) -> StoreResult<Node> {
    let mut state = store.nodes.write().await;
    let node = state
        .records
        .get_mut(node_id)
        .ok_or_else(|| StoreError::NotFound("node".into()))?;
    if incarnation < node.status.incarnation {
        return Err(StoreError::Conflict(format!(
            "heartbeat for incarnation {incarnation} of {node_id}, which is now at {}",
            node.status.incarnation
        )));
    }
    // The answer to a node that has left grants no lease, and its stamp is
    // what placement waits out before handing its shards on; a broker still
    // heartbeating after it was deregistered must not keep pushing that back.
    if node.status.lifecycle == NodeLifecycle::Left && !stamp_left {
        return Ok(node.clone());
    }
    // Never moves backwards: heartbeats from two connections can arrive out
    // of order, and the newest observation is the one that matters.
    node.status.last_heartbeat_at_millis = node.status.last_heartbeat_at_millis.max(at_millis);
    Ok(node.clone())
}

pub(super) async fn clamp_future_heartbeats(
    store: &InMemoryStore,
    now_millis: u64,
) -> StoreResult<u64> {
    let mut state = store.nodes.write().await;
    let mut clamped = 0;
    for node in state.records.values_mut() {
        if node.status.last_heartbeat_at_millis > now_millis {
            node.status.last_heartbeat_at_millis = now_millis;
            clamped += 1;
        }
    }
    Ok(clamped)
}

pub(super) async fn expire_stale_nodes(
    store: &InMemoryStore,
    expiry_before_millis: u64,
) -> StoreResult<Vec<Node>> {
    let mut state = store.nodes.write().await;
    let mut stale: Vec<String> = state
        .records
        .values()
        .filter(|node| {
            matches!(
                node.status.lifecycle,
                NodeLifecycle::Live | NodeLifecycle::Draining
            ) && node.status.last_heartbeat_at_millis < expiry_before_millis
        })
        .map(|node| node.node_id.clone())
        .collect();
    // Sorted before publishing, not after returning: each expiry takes a
    // change-log seq here, and a Raft replica applying this command must
    // hand the same node the same seq — HashMap order would not.
    stale.sort();
    Ok(mark_down(&mut state, stale))
}

impl InMemoryStore {
    /// A heartbeat as the Raft log carries it, stamped whatever the node's
    /// lifecycle now. Every replica, older builds included, has to apply an
    /// entry the same way, and a checkpointed beat was granted before the
    /// node left even when the checkpoint lands after.
    pub(crate) async fn apply_node_heartbeat(
        &self,
        node_id: &str,
        incarnation: u64,
        at_millis: u64,
        stamp_left: bool,
    ) -> StoreResult<Node> {
        record_node_heartbeat(self, node_id, incarnation, at_millis, stamp_left).await
    }

    /// Mark exactly `nodes` down, each only while it still serves at the
    /// incarnation given; the Raft leader's expiry decision, applied.
    ///
    /// The incarnation check is what keeps a registration that commits
    /// between the leader's judgement and this apply from being expired for
    /// the silence of the process it replaced.
    pub(crate) async fn expire_nodes(
        &self,
        nodes: &[crate::store::raft::command::NodeIncarnation],
    ) -> Vec<Node> {
        let mut state = self.nodes.write().await;
        let mut stale: Vec<String> = nodes
            .iter()
            .filter(|wanted| {
                state.records.get(&wanted.node_id).is_some_and(|node| {
                    node.status.incarnation == wanted.incarnation
                        && matches!(
                            node.status.lifecycle,
                            NodeLifecycle::Live | NodeLifecycle::Draining
                        )
                })
            })
            .map(|wanted| wanted.node_id.clone())
            .collect();
        stale.sort();
        stale.dedup();
        mark_down(&mut state, stale)
    }
}

/// Move `stale` (sorted, every id present) down, publishing one change each.
fn mark_down(state: &mut super::NodeState, stale: Vec<String>) -> Vec<Node> {
    let mut expired = Vec::with_capacity(stale.len());
    for node_id in stale {
        let node = state.records.get_mut(&node_id).expect("just listed");
        crate::cluster::membership::metrics::record_transition(
            node.status.lifecycle,
            NodeLifecycle::Down,
        );
        node.status.lifecycle = NodeLifecycle::Down;
        let moved = node.clone();
        state.record(NodeChangeOp::Updated, &node_id, Some(moved.clone()));
        metrics::counter!("felix_node_changes_total", "op" => "updated").increment(1);
        expired.push(moved);
    }
    expired
}

pub(super) async fn set_node_lifecycle(
    store: &InMemoryStore,
    node_id: &str,
    lifecycle: NodeLifecycle,
) -> StoreResult<Option<Node>> {
    let mut state = store.nodes.write().await;
    let node = state
        .records
        .get_mut(node_id)
        .ok_or_else(|| StoreError::NotFound("node".into()))?;
    if node.status.lifecycle == lifecycle {
        return Ok(None);
    }
    if !node.status.lifecycle.can_transition_to(lifecycle) {
        return Err(invalid_transition(node.status.lifecycle, lifecycle));
    }
    let previous = node.status.lifecycle;
    node.status.lifecycle = lifecycle;
    let updated = node.clone();
    crate::cluster::membership::metrics::record_transition(previous, lifecycle);
    state.record(NodeChangeOp::Updated, node_id, Some(updated.clone()));
    metrics::counter!("felix_node_changes_total", "op" => "updated").increment(1);
    Ok(Some(updated))
}

pub(super) async fn node_snapshot(store: &InMemoryStore) -> StoreResult<Snapshot<Node>> {
    // One guard, so `items` and `next_seq` describe the same instant.
    let state = store.nodes.read().await;
    let mut items: Vec<Node> = state.records.values().cloned().collect();
    items.sort_by(|a, b| a.node_id.cmp(&b.node_id));
    Ok(Snapshot {
        items,
        next_seq: state.changes.next_seq,
    })
}

pub(super) async fn node_changes(
    store: &InMemoryStore,
    since: u64,
) -> StoreResult<ChangeSet<NodeChange>> {
    let state = store.nodes.read().await;
    Ok(state
        .changes
        .page(since, store.limit(), |change| change.seq))
}

/// A model rejection is the caller's fault, so it surfaces as a conflict
/// rather than an internal error.
fn invalid_node(err: crate::model::NodeValidationError) -> StoreError {
    StoreError::Conflict(err.to_string())
}

fn invalid_transition(from: NodeLifecycle, to: NodeLifecycle) -> StoreError {
    invalid_node(crate::model::NodeValidationError::UnsupportedTransition { from, to })
}
