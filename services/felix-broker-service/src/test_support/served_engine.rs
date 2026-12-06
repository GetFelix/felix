//! A stand-in engine that serves shards in memory.
//!
//! It answers what the Raft engine answers for a shard it leads: `Local`
//! from dispatch, and the lease's verdict from `memory_reads`. For tests
//! about what a handler does once a shard is served here, which do not need
//! a real group. Built by [`serving`] over a router, it serves only the
//! shards the router's routes name this broker the leader of; the `Default`
//! engine serves every key.

use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};

use felix_common::random::HashMap;
use felix_replication::raft::MemoryRefusal;

use crate::cluster::lease::LeaseState;
use crate::shards::ShardKey;
use felix_router::{Resolution, ShardRouter};

use crate::shards::routing::{
    BackupMember, Dispatch, EngineShards, IngressRouter, Taken, to_router_key,
};
use crate::shards::watch::ShardAssignment;

pub(crate) const GENERATION: u64 = 1;

#[derive(Default)]
pub(crate) struct ServedEngine {
    lease: OnceLock<Arc<LeaseState>>,
    router: Option<Arc<ShardRouter>>,
}

/// An ingress router over `router` whose engine serves what the routes name
/// this broker the leader of.
pub(crate) fn serving(router: Arc<ShardRouter>) -> IngressRouter {
    let engine = ServedEngine {
        lease: OnceLock::new(),
        router: Some(Arc::clone(&router)),
    };
    let ingress = IngressRouter::new(router);
    ingress.set_engine_shards(Arc::new(engine));
    ingress
}

impl ServedEngine {
    fn leads(&self, key: &ShardKey) -> bool {
        self.router.as_ref().is_none_or(|router| {
            matches!(
                router.resolve(&to_router_key(key)),
                Resolution::Local { .. }
            )
        })
    }

    /// Refuse reads and writes once `lease` lapses, as the memory group does.
    pub(crate) fn follow(&self, lease: Arc<LeaseState>) {
        let _ = self.lease.set(lease);
    }
}

impl EngineShards for ServedEngine {
    fn take<'a>(
        &'a self,
        _: &'a mut HashMap<ShardKey, ShardAssignment>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>> {
        Box::pin(std::future::ready(Taken::new()))
    }

    fn dispatch(&self, key: &ShardKey, _: &dyn Fn(&str) -> Option<SocketAddr>) -> Option<Dispatch> {
        let generation = match &self.router {
            None => GENERATION,
            Some(router) => match router.resolve(&to_router_key(key)) {
                Resolution::Local { generation } => generation,
                _ => return None,
            },
        };
        Some(Dispatch::Local { generation })
    }

    fn memory_reads(&self, key: &ShardKey) -> Option<Result<u64, MemoryRefusal>> {
        if !self.leads(key) {
            return None;
        }
        let held = self.lease.get().is_none_or(|lease| lease.is_valid_now());
        Some(if held {
            Ok(GENERATION)
        } else {
            Err(MemoryRefusal::LeaseLapsed)
        })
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

    fn follow_lease(&self, lease: Arc<LeaseState>) {
        self.follow(lease);
    }

    fn answered(&self, _: Option<tokio::time::Instant>, _: Option<u64>) {}

    fn shutdown(&self) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(std::future::ready(true))
    }
}
