//! A stand-in engine that serves shards in memory.
//!
//! It answers what the Raft engine answers for a shard it leads: `Local`
//! from dispatch, and from `memory_reads` the lease's verdict, as the memory
//! group gives it, for an in-memory stream shard only. A durable stream or a
//! cache runs on its own Raft group in production and is never answered
//! here, so a test of the lease on one uses the Raft fixtures instead. For
//! tests about what a handler does once a shard is served here, which do not
//! need a real group. Built by [`serving`] over a router, it serves only the
//! shards the router's routes name this broker the leader of; the `Default`
//! engine serves every key of any kind, for tests that say nothing of the
//! lease.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock};

use felix_common::random::HashMap;
use felix_replication::raft::MemoryRefusal;

use crate::cluster::lease::LeaseState;
use crate::shards::{ShardKey, ShardKind};
use felix_router::{Resolution, ShardRouter};

use crate::shards::routing::{
    BackupMember, Dispatch, EngineShards, IngressRouter, Taken, to_router_key,
};
use crate::shards::watch::ShardAssignment;

pub(crate) const GENERATION: u64 = 1;

/// The stream a router-only stand-in serves as in memory: the others are
/// durable, and run on a Raft group in production. Matches
/// `leader::EPHEMERAL`.
const MEMORY_STREAM: &str = "events";

/// Which shards `memory_reads` answers for.
#[derive(Default)]
enum Memory {
    /// Every key of any kind, as the hybrid's fence admitted them. For tests
    /// of the hybrid store that make no claim about the lease.
    #[default]
    Anything,
    /// The streams named [`MEMORY_STREAM`], the in-memory stream of the
    /// fixtures.
    Streams,
    /// Every stream shard, durable or not.
    AnyStream,
    /// Only these stream shards: the rest run on Raft groups in production.
    Only(Vec<ShardKey>),
}

#[derive(Default)]
pub(crate) struct ServedEngine {
    lease: OnceLock<Arc<LeaseState>>,
    router: Option<Arc<ShardRouter>>,
    memory: Memory,
    /// What the memory group answers instead of its lease's verdict.
    refusal: Mutex<Option<MemoryRefusal>>,
}

/// An ingress router over `router` whose engine serves what the routes name
/// this broker the leader of, in memory for the stream [`MEMORY_STREAM`]
/// only.
pub(crate) fn serving(router: Arc<ShardRouter>) -> IngressRouter {
    serving_as(router, Memory::Streams)
}

/// [`serving`] for tests of routing and shard selection on a hybrid
/// publish path a Raft cluster does not take: every stream the routes name
/// is admitted, durable or not.
pub(crate) fn serving_every_stream(router: Arc<ShardRouter>) -> IngressRouter {
    serving_as(router, Memory::AnyStream)
}

fn serving_as(router: Arc<ShardRouter>, memory: Memory) -> IngressRouter {
    let engine = ServedEngine {
        router: Some(Arc::clone(&router)),
        memory,
        ..ServedEngine::default()
    };
    let ingress = IngressRouter::new(router);
    ingress.set_engine_shards(Arc::new(engine));
    ingress
}

impl ServedEngine {
    /// An engine serving every key, of which only `keys` are in-memory
    /// stream shards: the rest take the Raft paths in production.
    pub(crate) fn in_memory(keys: impl IntoIterator<Item = ShardKey>) -> Self {
        Self {
            memory: Memory::Only(keys.into_iter().collect()),
            ..Self::default()
        }
    }

    /// Answer reads as a memory group that is not ready does.
    pub(crate) fn refuse(&self, refusal: MemoryRefusal) {
        *self.refusal.lock().expect("refusal") = Some(refusal);
    }

    fn is_in_memory(&self, key: &ShardKey) -> bool {
        match &self.memory {
            Memory::Anything => true,
            Memory::AnyStream => key.kind == ShardKind::Stream,
            Memory::Streams => key.kind == ShardKind::Stream && key.stream == MEMORY_STREAM,
            Memory::Only(keys) => keys.contains(key),
        }
    }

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
        if !self.is_in_memory(key) || !self.leads(key) {
            return None;
        }
        if let Some(refusal) = *self.refusal.lock().expect("refusal") {
            return Some(Err(refusal));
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
