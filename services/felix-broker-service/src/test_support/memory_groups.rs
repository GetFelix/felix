//! A cluster engine running on Raft whose runtime holds no memory group, so
//! every write to an in-memory shard that the fence admits is still refused.

use std::sync::Arc;

use felix_broker::Broker;
use felix_replication::raft::GroupRuntime;

use crate::shards::raft::RaftShards;
use crate::shards::raft::standalone::NoPeers;
use crate::shards::routing::StreamEngine;

/// Set Raft on `engine` over a fresh runtime with no groups. The runtime is
/// handed back so the caller can keep it alive.
pub(crate) fn set_raft_without_groups(engine: &StreamEngine, broker: &Arc<Broker>) -> GroupRuntime {
    let runtime =
        GroupRuntime::start("broker-a", Default::default(), Arc::new(NoPeers)).expect("runtime");
    engine.set_raft(RaftShards::new(
        Arc::clone(broker),
        runtime.clone(),
        "broker-a".to_string(),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));
    runtime
}
