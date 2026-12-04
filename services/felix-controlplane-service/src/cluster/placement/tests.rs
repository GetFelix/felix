//! Placement tests, by theme. The helpers here build the catalogs and
//! clusters every theme plans over.
mod abandon;
mod balance;
mod balance_sweep;
mod caches;
mod diskless;
mod in_memory;
mod internal;
mod moves;
mod operator;
mod raft_dead_seat;
mod raft_dead_voter;
mod raft_drain;
mod raft_elected;
mod raft_leaders;
mod raft_seat_rules;
mod raft_short_placement;
mod raft_top_up;
mod raft_vouched_write;
mod reconciler;
mod regions;
mod rendezvous;
mod replicas;
mod startup;
mod wakes;
mod zones;

use std::collections::{BTreeMap, BTreeSet};

use super::rendezvous::score;
use super::*;
use crate::model::{
    Cache, ConsistencyLevel, DeliveryGuarantee, Node, NodeCapacity, NodeLifecycle, NodeSpec,
    NodeStatus, RetentionPolicy, ShardAssignment, ShardKey, ShardKind, ShardState, Stream,
    StreamKind,
};

/// The store's clock in tests that need one.
const NOW: u64 = 10_000_000_000;
const MINUTE: u64 = 60_000;

/// `id`, not serving, last heard from `silent_for` before `NOW`.
fn gone(id: &str, silent_for: u64) -> Node {
    let mut node = node(id, NodeLifecycle::Down, None);
    node.status.last_heartbeat_at_millis = NOW - silent_for;
    node
}

fn stream(name: &str, shards: u32) -> Stream {
    replicated_stream(name, shards, 1)
}

/// A stream held only in memory: there is no log to lose, so a shard whose
/// broker is lost is simply placed again.
fn ephemeral_stream(name: &str, shards: u32) -> Stream {
    Stream {
        durable: false,
        ..stream(name, shards)
    }
}

/// A stream that keeps `replication_factor` copies of each shard.
fn replicated_stream(name: &str, shards: u32, replication_factor: u32) -> Stream {
    Stream {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: name.to_string(),
        kind: StreamKind::Stream,
        shards,
        replication_factor,
        retention: RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: ConsistencyLevel::Leader,
        delivery: DeliveryGuarantee::AtMostOnce,
        durable: true,
        region: None,
        routing: Default::default(),
        incarnation: 0,
        mount: None,
    }
}

fn node(id: &str, lifecycle: NodeLifecycle, max_shards: Option<u32>) -> Node {
    Node {
        node_id: id.to_string(),
        spec: NodeSpec {
            advertise_addr: format!("10.0.0.4:{}", 7000 + id.len() as u16),
            client_addr: None,
            kafka_addr: None,
            region: "us-west-2".to_string(),
            zone: None,
            labels: Default::default(),
            capacity: NodeCapacity {
                max_shards,
                weight: 1,
            },
        },
        status: NodeStatus {
            lifecycle,
            last_heartbeat_at_millis: 1,
            registered_at_millis: 1,
            incarnation: 0,
            features: Default::default(),
            storage_id: None,
        },
    }
}

fn live(ids: &[&str]) -> Vec<Node> {
    ids.iter()
        .map(|id| node(id, NodeLifecycle::Live, None))
        .collect()
}

fn placements(plan: &Plan) -> BTreeMap<(String, u32), String> {
    plan.shards
        .iter()
        .filter_map(|p| match &p.decision {
            Decision::Place(leader, _) => {
                Some(((p.key.stream.clone(), p.key.shard), leader.clone()))
            }
            _ => None,
        })
        .collect()
}

fn pinned(stream: &str, shard: u32, leader: &str) -> ShardAssignment {
    ShardAssignment {
        key: ShardKey {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: stream.to_string(),
            shard,
            kind: ShardKind::Stream,
        },
        leader: leader.to_string(),
        replicas: Vec::new(),
        generation: 3,
        state: ShardState::Active,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft_copy_ids: Default::default(),
        raft_target_counter: 0,
        raft_target: None,
        raft_floor: None,
        raft_formed: None,
        raft_voters: None,
        raft_seed: None,
        raft_bases: None,
        raft_leader: None,
        raft_ordered: None,
    }
}

fn assigned(stream: &str, leader: &str, replicas: &[&str]) -> ShardAssignment {
    ShardAssignment {
        key: ShardKey {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: stream.to_string(),
            shard: 0,
            kind: ShardKind::Stream,
        },
        leader: leader.to_string(),
        replicas: replicas.iter().map(|r| r.to_string()).collect(),
        generation: 3,
        state: ShardState::Active,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft_copy_ids: Default::default(),
        raft_target_counter: 0,
        raft_target: None,
        raft_floor: None,
        raft_formed: None,
        raft_voters: None,
        raft_seed: None,
        raft_bases: None,
        raft_leader: None,
        raft_ordered: None,
    }
}

/// `assignment` with its Raft group formed on the set it names: the target
/// stored for it and every copy a reported voter. What an operator's move of
/// a durable shard needs before it is decided.
fn formed(mut assignment: ShardAssignment) -> ShardAssignment {
    let members: BTreeMap<String, u64> = assignment.nodes().map(|n| (n.clone(), 7)).collect();
    assignment.raft_target = Some(crate::model::RaftTarget {
        counter: 2,
        members: members.clone(),
    });
    assignment.raft_formed = Some(crate::model::RaftFormed {
        incarnation: assignment.incarnation,
        epoch: 0,
    });
    assignment.raft_voters = Some(crate::model::RaftVoters {
        incarnation: assignment.incarnation,
        epoch: 0,
        index: 1,
        members: members.clone(),
    });
    assignment.raft_copy_ids = members;
    assignment
}
