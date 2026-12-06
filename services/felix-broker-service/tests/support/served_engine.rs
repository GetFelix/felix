//! A stand-in engine that serves, in memory, every shard the routes name this
//! broker the leader of: `Local` from dispatch, and a held lease from
//! `memory_reads` for the in-memory stream `events` only, as the Raft engine
//! answers for an in-memory shard it leads: durable streams and caches run on
//! their own groups. For tests
//! about what the broker does once a shard is served here, which do not need a
//! real group.

use std::net::SocketAddr;
use std::sync::Arc;

use felix_broker_service::shards::ShardKey;
use felix_broker_service::shards::routing::{
    BackupMember, Dispatch, EngineShards, IngressRouter, Taken,
};
use felix_broker_service::shards::watch::ShardAssignment;
use felix_replication::raft::MemoryRefusal;
use felix_router::{Resolution, ShardRouter};

struct ServedEngine {
    router: Arc<ShardRouter>,
}

impl ServedEngine {
    fn generation(&self, key: &ShardKey) -> Option<u64> {
        let key = felix_router::ShardKey {
            tenant_id: key.tenant_id.clone(),
            namespace: key.namespace.clone(),
            stream: key.stream.clone(),
            shard: key.shard,
            kind: match key.kind {
                felix_broker_service::shards::ShardKind::Stream => felix_router::ShardKind::Stream,
                felix_broker_service::shards::ShardKind::Cache => felix_router::ShardKind::Cache,
            },
        };
        match self.router.resolve(&key) {
            Resolution::Local { generation } => Some(generation),
            _ => None,
        }
    }
}

/// An ingress router over `router` whose engine serves the shards the routes
/// name this broker the leader of.
pub(crate) fn serving(router: Arc<ShardRouter>) -> Arc<IngressRouter> {
    let ingress = Arc::new(IngressRouter::new(Arc::clone(&router)));
    ingress.set_engine_shards(Arc::new(ServedEngine { router }));
    ingress
}

impl EngineShards for ServedEngine {
    fn take<'a>(
        &'a self,
        _: &'a mut felix_common::random::HashMap<ShardKey, ShardAssignment>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>> {
        Box::pin(std::future::ready(Taken::new()))
    }

    fn dispatch(&self, key: &ShardKey, _: &dyn Fn(&str) -> Option<SocketAddr>) -> Option<Dispatch> {
        let generation = self.generation(key)?;
        Some(Dispatch::Local { generation })
    }

    fn memory_reads(&self, key: &ShardKey) -> Option<Result<u64, MemoryRefusal>> {
        // Only an in-memory stream, as in `src/test_support/served_engine.rs`:
        // the other streams and caches run on Raft groups.
        if key.kind != felix_broker_service::shards::ShardKind::Stream || key.stream != "events" {
            return None;
        }
        self.generation(key).map(Ok)
    }

    fn elected_leader(&self, _: &ShardKey) -> Option<String> {
        None
    }

    fn serves_reads(&self, _: &ShardKey) -> bool {
        false
    }

    fn holds(&self, _: &ShardKey) -> bool {
        false
    }

    fn leads_unheard(&self, _: &ShardKey) -> bool {
        false
    }

    fn placed_elsewhere(&self, _: &ShardKey) -> bool {
        false
    }

    fn backup_members(&self) -> Vec<BackupMember> {
        Vec::new()
    }

    fn wake_with(&self, _: Arc<tokio::sync::Notify>) {}

    fn follow_lease(&self, _: Arc<felix_broker_service::cluster::lease::LeaseState>) {}

    fn answered(&self, _: Option<tokio::time::Instant>, _: Option<u64>) {}

    fn shutdown(&self) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(std::future::ready(true))
    }
}
