//! Which of a publisher's streams a publish goes to.
//!
//! Hashing by stream keeps every publish to one stream on one writer, which
//! is what keeps them in order. The hash is cached per stream so a hot
//! stream does not rehash on every publish.
//!
//! Under `HashStream` each shard goes to its own stream first
//! (`shard_streams`), and to the pool only when the client has no room for
//! another. A broker with one listener gets all of a stream's pooled shards on
//! the writer the hash picks. With several listeners they take turns over one
//! pooled writer per listener (`lanes`).
//!
//! Whichever it is, a shard has one writer. A publish that names its shard and
//! one that only has a key are sent the same way. If the client could not learn
//! the stream's width, and so cannot tell the key's shard, a split pool sends
//! both to shard 0's writer.
//!
//! The hash is seeded per client. Each worker's connection sits on one broker
//! listener, so a seed shared by every client in a process would send all of
//! them publishing one stream through the same listener.

use std::collections::VecDeque;
use std::hash::Hash;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use ahash::RandomState;
use anyhow::Result;
use bytes::Bytes;
use hashbrown::HashMap;

use super::Publisher;
use super::widths::Width;
use super::writer::PublishWorker;

pub(super) const STREAM_SHARD_CACHE_CAPACITY: usize = 1024;

/// How a publisher spreads publishes across its streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishSharding {
    /// Rotate through the streams. Publishes to one stream can reach the
    /// broker out of order.
    RoundRobin,
    /// Pick the stream by hashing the stream's name, so each stream's
    /// publishes share one writer and stay in order. The default.
    ///
    /// The client narrows that to each shard: every shard of a stream has
    /// one writer, its own while the client has room for one, so a shard's
    /// publishes stay in order, a stalled shard holds up no other, and one
    /// stream's shards can use several connections. A plain
    /// [`crate::Connection`] asks the broker for a stream's width before its
    /// first keyed publish to it.
    HashStream,
}

impl PublishSharding {
    pub(crate) fn from_env() -> Option<Self> {
        let value = std::env::var("FELIX_PUB_SHARDING").ok()?;
        match value.as_str() {
            "rr" => Some(Self::RoundRobin),
            "hash_stream" => Some(Self::HashStream),
            _ => None,
        }
    }
}

/// The writer a publish goes to: one from the pool, or one opened on demand,
/// which is usually its shard's own.
pub(super) enum Selected<'a> {
    Pooled(&'a PublishWorker),
    Shard(Arc<PublishWorker>),
}

impl Deref for Selected<'_> {
    type Target = PublishWorker;

    fn deref(&self) -> &PublishWorker {
        match self {
            Self::Pooled(worker) => worker,
            Self::Shard(worker) => worker,
        }
    }
}

/// A publish's writer, and the `publish_width` to send ahead of it.
pub(super) struct Routed<'a> {
    pub(super) worker: Selected<'a>,
    /// Set for a keyed publish whose width the broker checks, when the
    /// writer may carry more than one shard of the stream over time.
    pub(super) declaration: Option<Bytes>,
}

impl Deref for Routed<'_> {
    type Target = PublishWorker;

    fn deref(&self) -> &PublishWorker {
        &self.worker
    }
}

impl Publisher {
    /// The writer for a publish with `key`: its shard's (see
    /// [`Self::shard_writer`]) when the client can tell the shard, else its
    /// stream's in the pool. See [`Self::shard_of`] for which shard that is.
    ///
    /// Round-robin skips the shard's stream. It asked for spreading over
    /// order, and a stream of its own would put every publish on one writer.
    pub(super) async fn route(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: Option<&[u8]>,
        shard: Option<u32>,
    ) -> Result<Routed<'_>> {
        self.route_by(tenant_id, namespace, stream, key, shard, None)
            .await
    }

    /// [`Self::route`], by `given` rather than the client's own width when
    /// `given` is one the broker checks. An idempotent producer numbers a
    /// batch by the shard of the width it holds, so the batch has to be
    /// routed and declared by that same width: if it is stale, the broker
    /// refuses the batch instead of taking it on another shard's sequence.
    pub(super) async fn route_by(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: Option<&[u8]>,
        shard: Option<u32>,
        given: Option<Arc<Width>>,
    ) -> Result<Routed<'_>> {
        // A caller's width only routes when this client declares widths: the
        // broker refuses a stale one.
        let given = given.filter(|width| {
            width.declaration.is_some()
                && self.inner.sharding == PublishSharding::HashStream
                && self.inner.widths.is_some()
        });
        let (shard, width, given) = match (key, given) {
            (Some(key), Some(width)) => {
                let shard =
                    felix_wire::routing::shard_for_routing(width.routing, width.shards, Some(key));
                (Some(shard), Some(Arc::clone(&width)), Some(width))
            }
            _ => {
                let (shard, width) = self
                    .shard_of(tenant_id, namespace, stream, key, shard)
                    .await;
                (shard, width, None)
            }
        };
        let stream = StreamKeyRef::new(tenant_id, namespace, stream);
        let worker = match shard {
            Some(shard) if self.inner.sharding == PublishSharding::HashStream => {
                let settled = given.is_none();
                self.shard_writer(stream, shard, settled, given.as_ref())
                    .await?
            }
            _ => self.select_worker(stream).await?,
        };
        // With one writer for all of a stream's keys there is nothing for a
        // stale width to split.
        let declaration = width
            .and_then(|width| width.declaration.clone())
            .filter(|_| self.splits_streams());
        Ok(Routed {
            worker,
            declaration,
        })
    }

    /// The writer for a publish to a shard the caller named, which is the one
    /// a keyed publish to that shard takes, so the two stay in order with
    /// each other.
    pub(super) async fn route_to_shard(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<Routed<'_>> {
        let stream = StreamKeyRef::new(tenant_id, namespace, stream);
        let worker = if self.inner.sharding == PublishSharding::HashStream {
            self.shard_writer(stream, shard, false, None).await?
        } else {
            self.select_worker(stream).await?
        };
        Ok(Routed {
            worker,
            declaration: None,
        })
    }

    /// Whether one stream's shards can be on several writers.
    fn splits_streams(&self) -> bool {
        self.inner.lanes.is_some()
            || self
                .inner
                .shard_streams
                .as_ref()
                .is_some_and(|streams| streams.enabled())
    }

    /// The one writer of a shard: its own stream's, or past the cap on those
    /// the pooled one it was given (`lanes`), or its stream's pooled one.
    ///
    /// `settled` says the shard came from the width this client keeps. If it
    /// did not, a client that could not learn the width sends the stream's
    /// keyed publishes to shard 0's writer without knowing their shards, and
    /// with the pool split this publish has to go there with them.
    async fn shard_writer(
        &self,
        stream: StreamKeyRef<'_>,
        mut shard: u32,
        settled: bool,
        given: Option<&Arc<Width>>,
    ) -> Result<Selected<'_>> {
        let StreamKeyRef {
            tenant_id,
            namespace,
            stream: name,
        } = stream;
        let own = self.inner.shard_streams.as_ref();
        // Not without widths: such a publisher may not know a key's shard.
        let lanes = self.inner.widths.as_ref().zip(self.inner.lanes.as_ref());
        if let Some((widths, lanes)) = lanes {
            if let Some(slot) = lanes.get(stream, shard) {
                return self.pooled(slot).await;
            }
            if let Some(worker) = own.and_then(|own| own.running(tenant_id, namespace, name, shard))
            {
                return Ok(Selected::Shard(worker));
            }
            if !settled && shard != 0 && !widths.is_learned(stream, given).await {
                shard = 0;
            }
        }
        if let Some(own) = own
            && let Some(worker) = own.worker(tenant_id, namespace, name, shard).await?
        {
            return Ok(Selected::Shard(worker));
        }
        match lanes {
            Some((_, lanes)) => self.pooled(lanes.assign(stream, shard)).await,
            None => self.select_worker(stream).await,
        }
    }

    /// The shard whose writer a publish goes to: 0 without a key, else the
    /// one the key maps to under the width this client keeps for the stream,
    /// with that width.
    ///
    /// The caller's `shard` is used only by a publisher with no widths. Every
    /// other path publishing through this client, a `Client` or an
    /// idempotent producer included, gets its writer from the same kept
    /// width, so one key never has two writers however each caller worked
    /// its shard out. `None` sends a keyed publish to the pool.
    pub(super) async fn shard_of(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: Option<&[u8]>,
        shard: Option<u32>,
    ) -> (Option<u32>, Option<Arc<Width>>) {
        let Some(key) = key else {
            return (Some(0), None);
        };
        if self.inner.sharding != PublishSharding::HashStream {
            return (shard, None);
        }
        match &self.inner.widths {
            Some(widths) => {
                let (shard, width) = widths.shard_of(tenant_id, namespace, stream, key).await;
                (Some(shard), Some(width))
            }
            None => (shard, None),
        }
    }

    /// Ask a stream's width again once the broker says the stream is gone (it
    /// may be created again with another width) or that a publish was routed
    /// by a width it no longer has. Nothing refused either way landed, so no
    /// shard of the new stream is left on two writers.
    pub(super) fn forget_width_if_gone<T>(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: Option<&[u8]>,
        outcome: &Result<T>,
    ) {
        if key.is_some() {
            self.forget_width_if_stream_gone(tenant_id, namespace, stream, outcome);
        }
    }

    /// [`Self::forget_width_if_gone`] for a publish that named its shard, whose
    /// writer depends on whether the width could be learned.
    pub(super) fn forget_width_if_stream_gone<T>(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        outcome: &Result<T>,
    ) {
        if let (Some(widths), Err(err)) = (&self.inner.widths, outcome)
            && width_went_stale(err)
        {
            widths.forget(tenant_id, namespace, stream);
        }
    }

    /// The pooled writer for a publish to `stream`, when the pool is not
    /// split by shard.
    pub(super) async fn select_worker(&self, stream: StreamKeyRef<'_>) -> Result<Selected<'_>> {
        let on_demand = self.inner.pool_streams.as_ref();
        let count = on_demand.map_or(self.inner.workers.len(), |streams| streams.cap());
        if count == 0 {
            return Err(anyhow::anyhow!("publish pool is empty"));
        }
        self.pooled(self.pool_index(stream, count)).await
    }

    /// The writer in one slot of the pool.
    ///
    /// In a pool that opens on demand, a slot whose writer has exited gets a
    /// new one. The old writer failed everything it held, so nothing on the
    /// slot is reordered.
    async fn pooled(&self, index: usize) -> Result<Selected<'_>> {
        let workers = &self.inner.workers;
        let Some(streams) = &self.inner.pool_streams else {
            return live_from(workers, index).map(Selected::Pooled);
        };
        if let Some(worker) = workers.get(index).filter(|worker| !worker.tx.is_closed()) {
            return Ok(Selected::Pooled(worker));
        }
        streams
            .pooled(index)
            .await?
            .map(Selected::Shard)
            .ok_or_else(|| anyhow::anyhow!("this client's publish streams are finished"))
    }

    fn pool_index(&self, stream: StreamKeyRef<'_>, worker_count: usize) -> usize {
        let StreamKeyRef {
            tenant_id,
            namespace,
            stream,
        } = stream;
        match self.inner.sharding {
            PublishSharding::RoundRobin => {
                self.inner.rr.fetch_add(1, Ordering::Relaxed) % worker_count
            }
            PublishSharding::HashStream => {
                if let Ok(mut cache) = self.inner.stream_cache.try_lock() {
                    if let Some(index) = cache.get(StreamKeyRef::new(tenant_id, namespace, stream))
                    {
                        return index;
                    }
                    let index = hash_stream_index(
                        &self.inner.stream_hasher,
                        tenant_id,
                        namespace,
                        stream,
                        worker_count,
                    );
                    cache.insert(StreamKey::new(tenant_id, namespace, stream), index);
                    return index;
                }
                hash_stream_index(
                    &self.inner.stream_hasher,
                    tenant_id,
                    namespace,
                    stream,
                    worker_count,
                )
            }
        }
    }
}

/// Whether a failed publish says the width it was routed by may be stale:
/// the stream is gone (it may come back at another width), or the broker
/// said the width is not the stream's.
pub(crate) fn width_went_stale(err: &anyhow::Error) -> bool {
    err.downcast_ref::<crate::BrokerError>().is_some_and(|err| {
        matches!(
            err.code,
            felix_wire::ErrorCode::NotFound | felix_wire::ErrorCode::StaleWidth
        )
    })
}

/// The first worker at or after `index` whose writer is still running.
///
/// A writer that hit a broken stream has failed what it held and exited, and
/// its queue is closed for good; left in the pool, every stream hashed to it
/// would fail forever. Probing forward keeps a stream on one live writer, so
/// its publishes stay in order, and moves it only once its writer is gone.
fn live_from(workers: &[PublishWorker], index: usize) -> Result<&PublishWorker> {
    let count = workers.len();
    (0..count)
        .map(|step| &workers[(index + step) % count])
        .find(|worker| !worker.tx.is_closed())
        .ok_or_else(|| anyhow::anyhow!("every publish stream on this client has failed"))
}

pub(super) struct StreamShardCache {
    capacity: usize,
    order: VecDeque<StreamKey>,
    entries: HashMap<StreamKey, usize, RandomState>,
}

impl StreamShardCache {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::with_capacity(capacity.min(64)),
            entries: HashMap::with_capacity_and_hasher(capacity, RandomState::new()),
        }
    }

    pub(super) fn get(&self, key: StreamKeyRef<'_>) -> Option<usize> {
        self.entries.get(&key).copied()
    }

    pub(super) fn insert(&mut self, key: StreamKey, worker_index: usize) {
        if self.capacity == 0 || self.entries.contains_key(&key) {
            return;
        }
        if self.entries.len() == self.capacity
            && let Some(evicted) = self.order.pop_front()
        {
            self.entries.remove(&evicted);
        }
        self.order.push_back(key.clone());
        self.entries.insert(key, worker_index);
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct StreamKey {
    tenant_id: String,
    namespace: String,
    stream: String,
}

impl StreamKey {
    pub(super) fn new(tenant_id: &str, namespace: &str, stream: &str) -> Self {
        Self {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct StreamKeyRef<'a> {
    pub(super) tenant_id: &'a str,
    pub(super) namespace: &'a str,
    pub(super) stream: &'a str,
}

impl<'a> StreamKeyRef<'a> {
    pub(super) fn new(tenant_id: &'a str, namespace: &'a str, stream: &'a str) -> Self {
        Self {
            tenant_id,
            namespace,
            stream,
        }
    }
}

impl<'a> hashbrown::Equivalent<StreamKey> for StreamKeyRef<'a> {
    fn equivalent(&self, key: &StreamKey) -> bool {
        self.tenant_id == key.tenant_id
            && self.namespace == key.namespace
            && self.stream == key.stream
    }
}

fn hash_stream_index(
    hasher: &RandomState,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    worker_count: usize,
) -> usize {
    (hasher.hash_one((tenant_id, namespace, stream)) as usize) % worker_count
}
