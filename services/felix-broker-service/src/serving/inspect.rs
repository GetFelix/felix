//! `shard_inspect`: this broker's own view of one shard, for an operator.
//!
//! Read-only and bounded: the answer is one shard and its replica set, read
//! from snapshots the lifecycle and the shard's Raft group publish. Nothing
//! here takes the lifecycle's lock or opens a log that is not open already.

use std::time::Duration;

use felix_broker::Broker;
use felix_wire::{
    InspectedAssignment, InspectedLease, InspectedRaft, InspectedReplica, ShardInspection,
};

use crate::serving::quic::handlers::publish::PublishContext;
use crate::shards::{ShardKey, ShardKind};

/// Everything the answer is built from, gathered first so the decision is a
/// pure function a test can drive phase by phase.
#[derive(Debug, Clone, Default)]
pub(crate) struct Observed {
    /// `None` on a broker that is not in a cluster: it leads everything it
    /// knows of.
    pub(crate) node_id: Option<String>,
    pub(crate) shards: u32,
    pub(crate) route: Option<felix_router::Route>,
    /// Placement metadata retained by an engine (Raft) that took the shard out
    /// of the routing table.
    pub(crate) engine_assignment: Option<InspectedAssignment>,
    pub(crate) lease: Option<Lease>,
    pub(crate) tail: Option<u64>,
    pub(crate) committed: Option<u64>,
    pub(crate) accepted_generation: Option<u64>,
    pub(crate) raft: Option<InspectedRaft>,
    /// Why this broker's copy could not be opened.
    pub(crate) open_failure: Option<String>,
    /// A Raft leader's account of the other members, from its group.
    pub(crate) raft_replicas: Option<Vec<InspectedReplica>>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Lease {
    pub(crate) valid: bool,
    pub(crate) remaining: Duration,
}

/// Gather what this broker knows of `key` and build the answer.
pub(crate) async fn inspect(
    broker: &Broker,
    publish_ctx: &PublishContext,
    key: &ShardKey,
) -> ShardInspection {
    let mut observed = Observed::default();
    match publish_ctx.ingress.as_deref() {
        Some(ingress) => {
            observed.node_id = Some(ingress.local_node_id().to_string());
            observed.shards = ingress
                .placed_shards_for(key.kind, &key.tenant_id, &key.namespace, &key.stream)
                .unwrap_or(0);
            observed.route = ingress.route(key);
            observed.engine_assignment =
                ingress
                    .engine_placement(key)
                    .map(|placed| InspectedAssignment {
                        generation: placed.generation,
                        replicas: placed
                            .replicas
                            .into_iter()
                            .filter(|replica| replica != &placed.leader)
                            .collect(),
                        leader: placed.leader,
                        draining: placed.draining,
                        successor: placed.successor,
                    });
        }
        None => {
            let exists = match key.kind {
                ShardKind::Stream => broker
                    .listed_stream(&key.tenant_id, &key.namespace, &key.stream)
                    .await
                    .is_some(),
                ShardKind::Cache => {
                    broker
                        .cache_exists(&key.tenant_id, &key.namespace, &key.stream)
                        .await
                }
            };
            observed.shards = u32::from(exists);
        }
    }
    observed.lease = publish_ctx.lease.as_ref().map(|lease| Lease {
        valid: lease.is_valid_now(),
        remaining: lease.remaining(),
    });
    observed.raft = publish_ctx.engine.raft_view(key);
    observed.open_failure = publish_ctx.engine.open_failure(key);
    observed.raft_replicas = publish_ctx.engine.raft_replicas(key);
    // Only a log this broker has open: opening one would create it. A Raft
    // shard's log is opened at its incarnation, so it is found through the
    // shard this broker serves rather than by the unversioned path.
    let opened = match key.kind {
        ShardKind::Stream => match broker.durable_storage().and_then(|storage| {
            storage.opened_stream(&key.tenant_id, &key.namespace, &key.stream, key.shard)
        }) {
            Some(log) => Some(log),
            None => {
                broker
                    .served_stream_log(&key.tenant_id, &key.namespace, &key.stream, key.shard)
                    .await
            }
        },
        ShardKind::Cache => None,
    };
    if let Some(log) = opened {
        observed.tail = log.tail_offset().await.ok();
        observed.accepted_generation = Some(log.accepted_generation());
    }
    if observed.committed.is_none()
        && let felix_broker::ReadBound::Committed(committed) =
            publish_ctx.engine.committed_bound(key)
    {
        observed.committed = Some(committed);
    }
    build(observed)
}

/// The answer, from what was observed.
pub(crate) fn build(observed: Observed) -> ShardInspection {
    let Observed {
        node_id,
        shards,
        route,
        engine_assignment,
        lease,
        tail,
        committed,
        accepted_generation,
        raft,
        open_failure,
        raft_replicas,
    } = observed;
    let lease_view = lease.map(|lease| InspectedLease {
        held: lease.valid,
        remaining_ms: u64::try_from(lease.remaining.as_millis()).unwrap_or(u64::MAX),
    });
    let Some(node_id) = node_id else {
        // Not in a cluster: no generations, no replicas, no fence.
        let known = shards > 0;
        return ShardInspection {
            node_id: String::new(),
            shards,
            role: if known { "leader" } else { "none" }.to_string(),
            phase: if known { "active" } else { "unassigned" }.to_string(),
            serving: known,
            reason: (!known).then(|| "not_assigned_here".to_string()),
            detail: (!known).then(|| "this broker knows no such stream or cache".to_string()),
            generation: None,
            assignment: None,
            fence: None,
            lease: lease_view,
            tail,
            committed,
            accepted_generation,
            replicas: Vec::new(),
            raft,
        };
    };

    // A Raft shard's leader is whoever its group elected, which placement
    // only asks for, so the group's own view has the say.
    let role = match &raft {
        Some(raft) => match raft.role.as_str() {
            "leader" => "leader",
            "stopped" => "none",
            _ => "follower",
        },
        None => match &route {
            Some(route) if route.leader.node_id == node_id => "leader",
            Some(route) if route.replicas.iter().any(|r| r.node_id == node_id) => "follower",
            _ => "none",
        },
    };
    let assignment = route
        .as_ref()
        .map(|route| InspectedAssignment {
            generation: route.generation,
            leader: route.leader.node_id.clone(),
            replicas: route
                .replicas
                .iter()
                .filter(|replica| replica.node_id != route.leader.node_id)
                .map(|replica| replica.node_id.clone())
                .collect(),
            draining: route.draining,
            successor: route.successor.clone(),
        })
        .or(engine_assignment);
    let failed = open_failure.is_some();
    let (reason, detail) = if let Some(error) = open_failure {
        (Some("failed"), Some(error))
    } else if role != "leader" {
        let detail = match (&raft, &route) {
            (Some(raft), _) => match (&raft.stopped, &raft.leader) {
                (Some(stopped), _) => format!(
                    "a storage error stopped this broker's copy at term {}: {}",
                    stopped.term, stopped.error
                ),
                (None, Some(leader)) => format!("{leader} leads it at term {}", raft.term),
                (None, None) => format!("no leader is known at term {}", raft.term),
            },
            (None, Some(route)) => format!(
                "{} leads it at generation {}",
                route.leader.node_id, route.generation
            ),
            (None, None) => "no assignment for this shard has reached this broker".to_string(),
        };
        (Some("not_assigned_here"), Some(detail))
    } else if raft.is_some() {
        // The group has no fence or lease of this module's kind to wait out.
        (None, None)
    } else {
        // A shard this broker leads by its routes and no group runs is not
        // open here.
        (
            Some("opening"),
            Some("assigned here, and this broker has not started opening it".to_string()),
        )
    };

    let replicas = if role != "leader" {
        Vec::new()
    } else {
        // A Raft group's leader has its account of the other members.
        raft_replicas.unwrap_or_default()
    };

    ShardInspection {
        node_id,
        shards,
        role: role.to_string(),
        phase: match (&raft, role) {
            _ if failed => "failed",
            (Some(_), "leader") => "active",
            _ => "unassigned",
        }
        .to_string(),
        serving: reason.is_none(),
        reason: reason.map(str::to_string),
        detail,
        generation: None,
        assignment,
        fence: None,
        lease: lease_view,
        tail,
        committed: committed.filter(|_| role == "leader"),
        accepted_generation,
        replicas,
        raft,
    }
}

#[cfg(test)]
mod tests;
