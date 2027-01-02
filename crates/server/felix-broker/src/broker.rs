//! The [`Broker`]: every stream and cache this process serves.
//!
//! This file holds the struct, its construction and its accessors. The
//! behaviour is split by what it is about: `registry` administers tenants,
//! namespaces, streams and caches; `shards` resolves a stream shard to its
//! state; `publish` and `subscribe` are the data path; `shard_logs` is what
//! replication needs.

mod backup;
mod cache_incarnation;
mod commit;
mod incarnation;
mod inspect;
mod keys;
mod metadata;
mod mounts;
mod parked;
mod publish;
mod read;
mod registry;
mod shard_logs;
mod shards;
mod subscribe;
mod trim;

pub use backup::CommittedOffsets;
pub use commit::StateRead;
pub use inspect::SubscriptionPage;
pub use metadata::{CacheMetadata, ConsistencyLevel, StreamMetadata};
pub use mounts::MountedStream;
pub use publish::{
    Attribution, ClaimedPublish, IdempotentClaim, IdempotentOutcome, IdempotentProposal,
    LogDelivery, OwedRecords, OwedSequences, ProducerTurn, ProposalCommitted, ProposalFailed,
    ProposedPublish, PublishOutcome, RECORD_SEQUENCE_WRAP, RecordsClaim, SequenceReuse,
    encoded_stream_entry_bytes,
};
pub use read::ReadPage;
pub use shard_logs::LogKind;
pub use shards::{EngineLogs, FollowerReads, StreamHandle};
pub use subscribe::{Cursor, HistoryRange, JoinOffsets, ResumedSubscription, RingRecord};
pub use trim::{ProposedTrim, TrimFailed, TrimOutcome, TrimStep};

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use ahash::RandomState;
use felix_storage::StorageApi;
use hashbrown::HashMap;
use tokio::sync::RwLock;

use crate::cache::CacheWatchHub;
use crate::durable::DurableStorage;
use crate::error::{BrokerError, Result};
use crate::queue::GroupSettings;
use crate::storage_guard::StorageGuard;
use crate::stream::{QueueBytes, RingBytes, StreamState, SubQueuePolicy};
use keys::{CacheKey, NamespaceKey, StreamKey, TopicKey};

// Capacity defaults for streams this broker creates.
const DEFAULT_TOPIC_CAPACITY: usize = 1024;
const DEFAULT_LOG_CAPACITY: usize = 1024;
const DEFAULT_SUB_QUEUE_POLICY: SubQueuePolicy = SubQueuePolicy::DropNew;
const DEFAULT_SUB_QUEUE_MAX_BYTES: usize = 128 * 1024 * 1024;
const DEFAULT_REPLAY_RING_MAX_BYTES: usize = 64 * 1024 * 1024;

/// What a [`Broker`] calls when a tenant is removed.
#[derive(Clone)]
pub(crate) struct TenantRemoved(pub(crate) Arc<dyn Fn(&str) + Send + Sync>);

type EncryptsHook = dyn Fn(&str, Option<u64>) + Send + Sync;

/// A hook called with a tenant the control plane names as encrypting, and
/// its key counter at that moment.
#[derive(Clone)]
pub(crate) struct TenantEncrypts(pub(crate) Arc<EncryptsHook>);

impl std::fmt::Debug for TenantEncrypts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TenantEncrypts")
    }
}

impl std::fmt::Debug for TenantRemoved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TenantRemoved")
    }
}

/// In-process broker for pub/sub messaging.
///
/// ```
/// use bytes::Bytes;
/// use felix_broker::Broker;
/// use felix_storage::EphemeralCache;
///
/// let broker = Broker::new(EphemeralCache::new().into());
/// let rt = tokio::runtime::Runtime::new().expect("rt");
/// rt.block_on(async {
///     broker
///         .register_tenant("t1")
///         .await
///         .expect("tenant");
///     broker
///         .register_namespace("t1", "default")
///         .await
///         .expect("namespace");
///     broker
///         .register_stream("t1", "default", "topic", Default::default())
///         .await
///         .expect("register");
///     // Shard 0: a stream with one shard has only that one, and `publish`
///     // below resolves to the same.
///     let mut sub = broker
///         .subscribe("t1", "default", "topic", 0)
///         .await
///         .expect("subscribe");
///     broker
///         .publish("t1", "default", "topic", Bytes::from_static(b"hello"))
///         .await
///         .expect("publish");
///     let msg = sub.recv().await.expect("recv");
///     assert_eq!(msg, Bytes::from_static(b"hello"));
/// });
/// ```
#[derive(Debug)]
pub struct Broker {
    // Map of stream key -> stream state (subscriber registry + log).
    topics: RwLock<HashMap<TopicKey, Arc<StreamState>, RandomState>>,
    // Map of stream key -> metadata for existence checks.
    streams: RwLock<HashMap<StreamKey, StreamMetadata, RandomState>>,
    // Each stream's MQTT mount, kept in step with `streams` under its lock.
    mounts: mounts::Mounts,
    // The streams in `streams` registered as in memory, kept in step with it
    // under its lock so the log opens can check durability without an await.
    in_memory_streams: std::sync::RwLock<hashbrown::HashSet<StreamKey, RandomState>>,
    // Streams waiting for their tenant's key, written under the lock of
    // `streams`.
    parked_streams: std::sync::RwLock<HashMap<StreamKey, StreamMetadata, RandomState>>,
    // Map of cache key -> metadata for existence checks.
    caches: RwLock<HashMap<CacheKey, CacheMetadata, RandomState>>,
    // Map of tenant id -> active marker.
    tenants: RwLock<HashMap<String, (), RandomState>>,
    // Map of namespace key -> active marker.
    namespaces: RwLock<HashMap<NamespaceKey, (), RandomState>>,
    // Ephemeral cache used by demos and simple workflows.
    cache: Box<dyn StorageApi + Send>,
    // Per-subscriber queue capacity for each stream.
    topic_capacity: usize,
    // Per-topic in-memory log capacity.
    log_capacity: usize,
    // Subscriber queue backpressure policy.
    subscriber_queue_policy: SubQueuePolicy,
    // Byte bounds on subscriber queues.
    subscriber_queue_bytes: QueueBytes,
    // Byte bounds on replay rings.
    ring_bytes: RingBytes,
    next_stream_handle: AtomicU64,
    // Disk-backed storage for streams registered with `durable: true`. `None`
    // means the broker is in-memory only and durable streams are rejected at
    // registration rather than silently downgraded.
    durable_storage: Option<DurableStorage>,
    /// See [`Broker::require_registered_streams`].
    registration_required: std::sync::atomic::AtomicBool,
    cache_registration_required: std::sync::atomic::AtomicBool,
    /// See [`Broker::request_catalog_refresh`].
    catalog_wanted: Arc<tokio::sync::Notify>,
    /// See [`Broker::catalog_changes`].
    catalog_changes: AtomicU64,
    /// See [`Broker::catalog_updated`].
    catalog_updated: Arc<tokio::sync::Notify>,
    /// How consumer groups are served, when this broker serves them.
    ///
    /// `None` without durable storage: a broker that keeps nothing on disk
    /// refuses every group operation rather than run queues whose positions
    /// any restart loses.
    group_settings: Option<GroupSettings>,
    /// Counters, when this broker has somewhere to write their log.
    ///
    /// `None` without durable storage, and deliberately not faked in memory:
    /// a sum that any restart resets is worse than refusing to count at all.
    counters: Option<Arc<felix_storage::CounterStore>>,
    /// Fanout for cache watches, when the cache store can observe its writes.
    ///
    /// `None` for a store with no log: a watch's contract is built on log
    /// offsets, so offering one over an ephemeral cache would promise a resume
    /// anchor that does not exist.
    cache_watches: Option<Arc<CacheWatchHub>>,
    /// How far readers of a `Quorum` stream may see, once the cluster side
    /// says. Shared with every stream state, which asks it per shard.
    read_bounds: Arc<std::sync::OnceLock<Arc<dyn crate::stream::ReadBounds>>>,
    /// Durable stream shards are opened only by [`Self::open_stream_on_engine_log`].
    engine_streams: std::sync::atomic::AtomicBool,
    /// Closes the logs an engine opened itself, before their stream's
    /// directories are closed or deleted.
    engine_logs: std::sync::OnceLock<Arc<dyn EngineLogs>>,
    /// Asked before a read on an engine's log that could start below a
    /// head trim's floor.
    follower_reads: std::sync::OnceLock<Arc<dyn FollowerReads>>,
    /// Told when a tenant is removed from the registry.
    tenant_removed: std::sync::OnceLock<TenantRemoved>,
    /// Told when a tenant is added to the registry.
    tenant_added: std::sync::OnceLock<TenantRemoved>,
    /// Told which tenants the control plane names as encrypting.
    tenant_encrypts: std::sync::OnceLock<TenantEncrypts>,
    /// Whether a follower of a shard on Raft serves reads that could start
    /// below a floor, once the node says. Unset sends them to the leader.
    raft_follower_reads: std::sync::OnceLock<NodeGate>,
    /// How long a head trim waits on the mark or the ring.
    pub(crate) trim_wait: std::time::Duration,
    /// Whether head trims are allowed, once the node says. Unset refuses
    /// them.
    head_trims: std::sync::OnceLock<NodeGate>,
    /// Whether head trims on a shard on Raft are allowed, once the node
    /// says. Unset refuses them.
    raft_head_trims: std::sync::OnceLock<NodeGate>,
    /// Whether a shard on Raft stores publishers and record headers, once
    /// the node says. Unset stores neither.
    raft_record_headers: std::sync::OnceLock<NodeGate>,
    raft_batch_entries: std::sync::OnceLock<NodeGate>,
    /// The data directory's head-trim marker is known to be on disk.
    head_trim_marked: std::sync::atomic::AtomicBool,
    /// Serializes the first marker write: it goes through one temporary file.
    head_trim_marking: tokio::sync::Mutex<()>,
    /// The data directory's record-headers marker is known to be on disk.
    headers_marked: std::sync::atomic::AtomicBool,
    /// Serializes the first marker write, as `head_trim_marking` does.
    headers_marking: tokio::sync::Mutex<()>,
    /// Seeds producer ids; randomly keyed at construction.
    producer_ids: ahash::RandomState,
    producer_id_counter: std::sync::atomic::AtomicU64,
    /// Whether a durable stream stores each record's publisher, once the
    /// node says. Unset stores none.
    record_publishers: std::sync::OnceLock<NodeGate>,
    /// Whether publishes may carry record headers, once the node says.
    /// Unset refuses them.
    record_headers: std::sync::OnceLock<NodeGate>,
    /// Whether subscribers are offered the headers stored with records, once
    /// the node says. Unset offers none.
    record_headers_read: std::sync::OnceLock<NodeGate>,
    /// Whether this broker takes new data. See [`Broker::storage_guard`].
    storage_guard: Arc<StorageGuard>,
    /// Highest deleted incarnation applied per stream in this process, so a
    /// broker without durable storage can still answer delete fences accurately.
    deleted_streams_in_memory: parking_lot::Mutex<HashMap<StreamKey, u64>>,
    /// Highest deleted incarnation applied per cache in this process, for
    /// brokers without a log-backed cache store.
    deleted_caches_in_memory: parking_lot::Mutex<HashMap<CacheKey, u64>>,
}

/// A yes or no the node decides at startup and may change its answer to
/// later; see [`Broker::record_publishers_when`] and
/// [`Broker::allow_head_trims_when`].
struct NodeGate(Arc<dyn Fn() -> bool + Send + Sync>);

impl std::fmt::Debug for NodeGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NodeGate")
    }
}

// `Broker` is `Send + Sync` from its fields alone: every field is an `RwLock`,
// an atomic, a `usize`, `Box<dyn StorageApi + Send>`, or a `DurableStorage`
// (itself an `Arc` over `Send + Sync` state) — and `StorageApi`
// already requires `Send + Sync`. The compiler's auto-impls cover this, so no
// `unsafe impl` is needed. This assertion fails the build if a future field
// breaks the property instead of letting it be papered over.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Broker>();
};

impl Broker {
    /// A broker with no tenants yet, serving caches from `cache`.
    pub fn new(cache: Box<dyn StorageApi + Send>) -> Self {
        // Offered to the store unconditionally; the store's answer is the
        // truth about whether watches can be served over it.
        let hub = CacheWatchHub::new();
        let cache_watches = cache
            .set_change_observer(Arc::clone(&hub) as Arc<dyn felix_storage::CacheObserver>)
            .then_some(hub);
        Self {
            topics: RwLock::new(HashMap::with_hasher(felix_common::random::hash_state())),
            streams: RwLock::new(HashMap::with_hasher(felix_common::random::hash_state())),
            mounts: Default::default(),
            in_memory_streams: std::sync::RwLock::new(hashbrown::HashSet::with_hasher(
                felix_common::random::hash_state(),
            )),
            parked_streams: std::sync::RwLock::new(HashMap::with_hasher(
                felix_common::random::hash_state(),
            )),
            caches: RwLock::new(HashMap::with_hasher(felix_common::random::hash_state())),
            tenants: RwLock::new(HashMap::with_hasher(felix_common::random::hash_state())),
            namespaces: RwLock::new(HashMap::with_hasher(felix_common::random::hash_state())),
            cache,
            topic_capacity: DEFAULT_TOPIC_CAPACITY,
            log_capacity: DEFAULT_LOG_CAPACITY,
            subscriber_queue_policy: DEFAULT_SUB_QUEUE_POLICY,
            subscriber_queue_bytes: QueueBytes::new(
                DEFAULT_SUB_QUEUE_MAX_BYTES,
                0,
                "felix_sub_queue_bytes",
            ),
            ring_bytes: RingBytes::new(DEFAULT_REPLAY_RING_MAX_BYTES, 0),
            next_stream_handle: AtomicU64::new(1),
            durable_storage: None,
            registration_required: Default::default(),
            cache_registration_required: Default::default(),
            catalog_wanted: Default::default(),
            catalog_changes: AtomicU64::new(0),
            catalog_updated: Default::default(),
            group_settings: None,
            counters: None,
            cache_watches,
            read_bounds: Arc::default(),
            engine_streams: std::sync::atomic::AtomicBool::new(false),
            engine_logs: std::sync::OnceLock::new(),
            follower_reads: std::sync::OnceLock::new(),
            tenant_removed: std::sync::OnceLock::new(),
            tenant_added: std::sync::OnceLock::new(),
            tenant_encrypts: std::sync::OnceLock::new(),
            raft_follower_reads: std::sync::OnceLock::new(),
            head_trims: std::sync::OnceLock::new(),
            raft_head_trims: std::sync::OnceLock::new(),
            raft_record_headers: std::sync::OnceLock::new(),
            raft_batch_entries: std::sync::OnceLock::new(),
            head_trim_marked: std::sync::atomic::AtomicBool::new(false),
            head_trim_marking: tokio::sync::Mutex::new(()),
            headers_marked: std::sync::atomic::AtomicBool::new(false),
            headers_marking: tokio::sync::Mutex::new(()),
            trim_wait: crate::broker::trim::TRIM_WAIT,
            producer_ids: felix_common::random::id_state(),
            producer_id_counter: std::sync::atomic::AtomicU64::new(0),
            record_publishers: std::sync::OnceLock::new(),
            record_headers: std::sync::OnceLock::new(),
            record_headers_read: std::sync::OnceLock::new(),
            storage_guard: Arc::default(),
            deleted_streams_in_memory: parking_lot::Mutex::default(),
            deleted_caches_in_memory: parking_lot::Mutex::default(),
        }
    }

    /// What refuses new data on this broker. The node keeps it current;
    /// every durable write a shard's leader starts asks it.
    pub fn storage_guard(&self) -> &Arc<StorageGuard> {
        &self.storage_guard
    }

    /// Store each durable record's publisher whenever `gate` says so.
    ///
    /// Asked on every durable publish. A record with a publisher is one
    /// an older build in the fleet refuses, so the node turns this on only
    /// once that is acceptable: in a cluster when the fleet has finalized
    /// `publisher_principal`. Only the first call counts.
    pub fn record_publishers_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.record_publishers.set(NodeGate(Arc::new(gate)));
    }

    /// Whether a durable publish now stores its publisher.
    pub fn records_publishers(&self) -> bool {
        self.record_publishers.get().is_some_and(|gate| (gate.0)())
    }

    /// Accept record headers on publishes whenever `gate` says so.
    ///
    /// Asked on every durable publish. A durable record with headers is
    /// one an older build in the fleet refuses, so a cluster member says yes only when its fleet has finalized `record_headers`.
    /// Only the first call counts.
    pub fn record_headers_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.record_headers.set(NodeGate(Arc::new(gate)));
    }

    /// Whether publishes may now carry record headers.
    pub fn records_headers(&self) -> bool {
        self.record_headers.get().is_some_and(|gate| (gate.0)())
    }

    /// Offer subscribers the headers stored with records whenever `gate` says
    /// so, whether or not new publishes may carry any. A log that already
    /// holds headers stays readable after the publish switch is turned off.
    /// Only the first call counts.
    pub fn read_record_headers_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.record_headers_read.set(NodeGate(Arc::new(gate)));
    }

    /// Whether clients may now negotiate record headers. Anything that lets a
    /// publish carry them lets a subscriber read them.
    pub fn reads_headers(&self) -> bool {
        self.records_headers()
            || self
                .record_headers_read
                .get()
                .is_some_and(|gate| (gate.0)())
    }

    /// Per-subscriber queue capacity. Zero is rejected.
    pub fn with_topic_capacity(mut self, capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(BrokerError::CapacityTooLarge);
        }
        // Keep a single capacity value so new topics match existing ones.
        self.topic_capacity = capacity;
        Ok(self)
    }

    /// How many records each stream's replay ring keeps. Zero is rejected.
    pub fn with_log_capacity(mut self, capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(BrokerError::CapacityTooLarge);
        }
        self.log_capacity = capacity;
        Ok(self)
    }

    /// What a publish does when a subscriber's queue is full.
    pub fn with_subscriber_queue_policy(mut self, policy: SubQueuePolicy) -> Self {
        self.subscriber_queue_policy = policy;
        self
    }

    /// How many payload bytes one subscriber's queue may hold; zero for no
    /// bound. When it is full the queue policy applies, as for a full count.
    /// A batch larger than the bound is still queued into an empty queue.
    /// A receiver that moves a batch on into a queue of its own can stop
    /// counting it here once it has handed the batch on
    /// ([`HeldBytes::take_subscriber`](crate::HeldBytes::take_subscriber)).
    /// Defaults to 128 MiB.
    pub fn with_subscriber_queue_max_bytes(mut self, bytes: usize) -> Self {
        self.subscriber_queue_bytes.per_subscriber = bytes;
        self
    }

    /// How many payload bytes all subscriber queues together may hold,
    /// including batches a receiver has taken but not yet written; zero, the
    /// default, for no bound. A hard ceiling on queued memory, at the cost of
    /// isolation: once it is reached, a fast subscriber's batch is handled by
    /// the queue policy because slow ones hold the budget.
    pub fn with_subscriber_queue_max_bytes_total(mut self, bytes: usize) -> Self {
        self.subscriber_queue_bytes = QueueBytes::new(
            self.subscriber_queue_bytes.per_subscriber,
            bytes,
            "felix_sub_queue_bytes",
        );
        self
    }

    /// Payload bytes each stream shard's replay ring keeps, on top of its
    /// entry count, and across every ring on the broker; zero leaves that
    /// bound off. The oldest records go first. Readers further back are
    /// served from disk, or told their cursor is too old on an in-memory
    /// stream. Defaults to 64 MiB per ring and no broker-wide bound. Applies
    /// to streams created after the call.
    pub fn with_replay_ring_max_bytes(mut self, per_ring: usize, total: usize) -> Self {
        self.ring_bytes = RingBytes::new(per_ring, total);
        self
    }

    /// Payload bytes (key and value) one cache watch may have queued, and
    /// every watch on the broker together; zero leaves that bound off. A
    /// watch that would go over is ended as lagged, as for a full count, and
    /// the client re-watches from where it fell behind. Defaults to 64 MiB
    /// per watch and no broker-wide bound. Applies to watches registered
    /// after the call. Does nothing over a cache store with no log, which
    /// serves no watches.
    pub fn with_cache_watch_max_bytes(self, per_watch: usize, total: usize) -> Self {
        if let Some(hub) = &self.cache_watches {
            hub.set_queue_bytes(QueueBytes::new(
                per_watch,
                total,
                "felix_cache_watch_queue_bytes",
            ));
        }
        self
    }

    /// Attach disk-backed storage, enabling streams registered as durable.
    ///
    /// Without this, registering a durable stream fails rather than quietly
    /// producing an in-memory stream that claims a guarantee it cannot keep.
    pub fn with_durable_storage(mut self, storage: DurableStorage) -> Self {
        if self
            .registration_required
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            storage.require_registration();
        }
        self.durable_storage = Some(storage);
        self
    }

    /// Serve consumer groups with `settings`. Without this the broker
    /// serves none.
    pub fn with_group_settings(mut self, settings: GroupSettings) -> Self {
        self.group_settings = Some(settings);
        self
    }

    /// Where counters keep their logs.
    pub fn with_counters(mut self, counters: Arc<felix_storage::CounterStore>) -> Self {
        if self.cache_registration_required() {
            counters.require_registration();
        }
        self.counters = Some(counters);
        self
    }

    /// Bound what readers of `Quorum` streams see to what `bounds` says is
    /// committed. Set once, when the cluster side starts; a second call is
    /// ignored. Until it is set every stream is unbounded, which is right for
    /// a broker with no replicas.
    pub fn set_read_bounds(&self, bounds: Arc<dyn crate::stream::ReadBounds>) {
        let _ = self.read_bounds.set(bounds);
    }

    /// Leave every durable stream shard for its engine to open, with
    /// [`Self::open_stream_on_engine_log`]. From here on this broker opens
    /// no log of its own for one: registering a durable stream records it
    /// without opening shard 0, and a request for a shard its engine has
    /// not opened is refused with [`BrokerError::ShardNotOpen`]. Call it
    /// before the first stream is registered.
    ///
    /// A log this broker opened by itself would sit beside the engine's
    /// and be served as if it were the shard.
    pub fn leave_durable_streams_to_engines(&self) {
        self.engine_streams
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Ask `logs` to close an engine's own logs of a stream before this
    /// broker closes or deletes the stream's directories. Only the first
    /// call counts.
    pub fn set_engine_logs(&self, logs: Arc<dyn EngineLogs>) {
        let _ = self.engine_logs.set(logs);
    }

    /// Call `hook` with the tenant's id whenever a tenant is removed. Set
    /// once; a later call is ignored.
    pub fn on_tenant_removed(&self, hook: impl Fn(&str) + Send + Sync + 'static) {
        let _ = self.tenant_removed.set(TenantRemoved(Arc::new(hook)));
    }

    /// Call `hook` with the tenant's id whenever a tenant is added. Set
    /// once; a later call is ignored.
    pub fn on_tenant_added(&self, hook: impl Fn(&str) + Send + Sync + 'static) {
        let _ = self.tenant_added.set(TenantRemoved(Arc::new(hook)));
    }

    /// Tell the [`Self::on_tenant_added`] hook that a snapshot lists `tenant`,
    /// registered already or not: a delete and a create the feed missed look
    /// like no change, and what was learned about the old tenant is stale.
    pub fn tenant_listed(&self, tenant_id: &str) {
        if let Some(hook) = self.tenant_added.get() {
            (hook.0)(tenant_id);
        }
    }

    /// Call `hook` with the tenant's id whenever the control plane names it
    /// as encrypting, and with the control plane's tenant key counter as of
    /// that, when it sent one. Set once; a later call is ignored.
    pub fn on_tenant_encrypts(&self, hook: impl Fn(&str, Option<u64>) + Send + Sync + 'static) {
        let _ = self.tenant_encrypts.set(TenantEncrypts(Arc::new(hook)));
    }

    /// Tell the [`Self::on_tenant_encrypts`] hook that `tenant` has an
    /// encryption key, as of the tenant key counter at `seq`. Call it before
    /// acting on what the same control-plane answer lists, so no shard of it
    /// opens in the clear.
    pub fn tenant_encrypts(&self, tenant_id: &str, seq: Option<u64>) {
        if let Some(hook) = self.tenant_encrypts.get() {
            (hook.0)(tenant_id, seq);
        }
    }

    /// Ask `reads` before a read on an engine's log that could start below
    /// a head trim's floor. Only the first call counts.
    pub fn set_follower_reads(&self, reads: Arc<dyn FollowerReads>) {
        let _ = self.follower_reads.set(reads);
    }

    /// Let a follower of a shard on Raft serve reads that could start below
    /// a floor whenever `gate` says so. Only the first call counts.
    ///
    /// Such a read first asks the leader for a read index, a message a
    /// member that predates it does not know. Until the node says it runs
    /// alone or the fleet has finalized `raft_follower_read`, the read is
    /// sent to the leader instead.
    pub fn allow_raft_follower_reads_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.raft_follower_reads.set(NodeGate(Arc::new(gate)));
    }

    /// Whether a follower of a shard on Raft may serve a read that could
    /// start below a floor; see [`Self::allow_raft_follower_reads_when`].
    pub fn raft_follower_reads_allowed(&self) -> bool {
        self.raft_follower_reads
            .get()
            .is_some_and(|gate| (gate.0)())
    }

    pub(crate) async fn close_engine_logs(&self, key: &StreamKey, through: u64) {
        if let Some(logs) = self.engine_logs.get() {
            logs.close_through(&key.tenant_id, &key.namespace, &key.stream, through)
                .await;
        }
    }

    pub(crate) fn engines_open_durable_streams(&self) -> bool {
        self.engine_streams
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// How long a head trim waits for its commit and the replay ring before
    /// it answers [`BrokerError::TrimTimedOut`].
    pub fn trim_wait(&self) -> std::time::Duration {
        self.trim_wait
    }

    #[cfg(test)]
    pub(crate) fn with_trim_wait(mut self, wait: std::time::Duration) -> Self {
        self.trim_wait = wait;
        self
    }

    /// Allow head trims whenever `gate` says so. Only the first call counts.
    ///
    /// Until it is called every trim is refused: a follower that predates
    /// trim records would stop replicating at one, so the node says either
    /// that it runs alone or that the fleet has finalized `head_trim`.
    pub fn allow_head_trims_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.head_trims.set(NodeGate(Arc::new(gate)));
    }

    pub(crate) fn head_trims_allowed(&self) -> bool {
        self.head_trims.get().is_some_and(|gate| (gate.0)())
    }

    /// Allow head trims on a shard on Raft whenever `gate` says so. Only the
    /// first call counts.
    ///
    /// Until it is called every such trim is refused: the trim is an entry
    /// of its own kind, and a member that predates it refuses the entry and
    /// replicates nothing past it. So the node says either that it runs
    /// alone or that the fleet has finalized `raft_head_trim`.
    pub fn allow_raft_head_trims_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.raft_head_trims.set(NodeGate(Arc::new(gate)));
    }

    pub(crate) fn raft_head_trims_allowed(&self) -> bool {
        self.raft_head_trims.get().is_some_and(|gate| (gate.0)())
    }

    /// Let a shard on Raft store publishers and record headers whenever
    /// `gate` says so. Only the first call counts.
    ///
    /// Until it is called a publish with headers to such a shard is
    /// refused and its publisher is not stored: the record is an entry a
    /// member that predates them refuses, replicating nothing past it. So
    /// the node says either that it runs alone or that the fleet has
    /// finalized `raft_record_headers`.
    pub fn allow_raft_record_headers_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.raft_record_headers.set(NodeGate(Arc::new(gate)));
    }

    /// Whether a shard on Raft may store record headers now; see
    /// [`Self::allow_raft_record_headers_when`].
    pub fn raft_record_headers_allowed(&self) -> bool {
        self.raft_record_headers
            .get()
            .is_some_and(|gate| (gate.0)())
    }

    /// Let a shard on Raft take conditional publishes and idempotent
    /// batches of several records whenever `gate` says so. Only the first
    /// call counts.
    ///
    /// Until `gate` says so such a publish is
    /// [`BrokerError::NotOnEngineStream`], with nothing written: it must
    /// land whole, which takes one batch entry, and a member that predates
    /// batch entries refuses one. So the node says the fleet has finalized
    /// `raft_batch_entries`. A Kafka producer's records, each a batch of
    /// its own, and plain publishes are not held back.
    pub fn allow_raft_batch_entries_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.raft_batch_entries.set(NodeGate(Arc::new(gate)));
    }

    pub(crate) fn raft_batch_entries_allowed(&self) -> bool {
        self.raft_batch_entries.get().is_some_and(|gate| (gate.0)())
    }

    /// Put the data directory's head-trim marker on disk before the first
    /// trim is written, so the node can refuse a fleet that has not
    /// finalized `head_trim` (`felix_storage::run_state::head_trimmed`).
    /// After the first write this is one atomic load.
    pub(crate) async fn mark_head_trimmed(&self) -> Result<()> {
        use std::sync::atomic::Ordering;
        if self.head_trim_marked.load(Ordering::Acquire) {
            return Ok(());
        }
        let Some(storage) = &self.durable_storage else {
            return Ok(());
        };
        let _first = self.head_trim_marking.lock().await;
        if self.head_trim_marked.load(Ordering::Acquire) {
            return Ok(());
        }
        let root = storage.root().to_path_buf();
        felix_common::blocking::spawn(move || felix_storage::run_state::record_head_trimmed(&root))
            .await
            .map_err(|err| BrokerError::Storage(format!("record the head-trim marker: {err}")))?
            // Typed, so running out of descriptors answers as retryable.
            .map_err(BrokerError::from)?;
        self.head_trim_marked.store(true, Ordering::Release);
        Ok(())
    }

    /// Put the data directory's record-headers marker on disk before a
    /// record with a key or headers block is stored, so the node can refuse
    /// a fleet that has not finalized `record_headers`
    /// (`felix_storage::run_state::has_record_headers`). After the first
    /// write this is one atomic load.
    pub(crate) async fn mark_headers_stored(&self) -> Result<()> {
        use std::sync::atomic::Ordering;
        if self.headers_marked.load(Ordering::Acquire) {
            return Ok(());
        }
        let Some(storage) = &self.durable_storage else {
            return Ok(());
        };
        let _first = self.headers_marking.lock().await;
        if self.headers_marked.load(Ordering::Acquire) {
            return Ok(());
        }
        let root = storage.root().to_path_buf();
        felix_common::blocking::spawn(move || {
            felix_storage::run_state::record_headers_stored(&root)
        })
        .await
        .map_err(|err| BrokerError::Storage(format!("record the record-headers marker: {err}")))?
        .map_err(BrokerError::from)?;
        self.headers_marked.store(true, Ordering::Release);
        Ok(())
    }

    /// Tie a new stream state to the broker's read bounds.
    pub(crate) fn bind_reads(&self, state: &StreamState, topic: &TopicKey) {
        state.held.bind(crate::stream::ReadSource {
            bounds: Arc::clone(&self.read_bounds),
            tenant_id: topic.tenant_id.clone(),
            namespace: topic.namespace.clone(),
            stream: topic.stream.clone(),
            shard: topic.shard,
            log_capacity: self.log_capacity,
        });
    }

    /// The cache store.
    pub fn cache(&self) -> &(dyn StorageApi + Send) {
        self.cache.as_ref()
    }

    /// Durable storage, if this broker has any.
    pub fn durable_storage(&self) -> Option<&DurableStorage> {
        self.durable_storage.as_ref()
    }

    /// How consumer groups are served, if this broker serves them.
    pub fn group_settings(&self) -> Option<&GroupSettings> {
        self.group_settings.as_ref()
    }

    /// The counter store, if this broker can count.
    pub fn counters(&self) -> Option<&Arc<felix_storage::CounterStore>> {
        self.counters.as_ref()
    }

    /// Flush and stop every store this broker writes: stream logs, the cache
    /// and counters. Call once during
    /// graceful shutdown. Every store is flushed even when one fails; the
    /// first failure is returned.
    pub async fn shutdown_storage(&self) -> Result<()> {
        let mut first_error = None;
        let mut note = |stage: &str, result: Result<()>| {
            if let Err(err) = result {
                tracing::error!(store = stage, error = %err, "failed to flush on shutdown");
                first_error.get_or_insert(err);
            }
        };
        if let Some(storage) = &self.durable_storage {
            note("streams", storage.shutdown().await);
        }
        note(
            "cache",
            self.cache.shutdown().await.map_err(BrokerError::from),
        );
        if let Some(counters) = &self.counters {
            note(
                "counters",
                counters.shutdown().await.map_err(BrokerError::from),
            );
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Fanout for cache watches, if this broker's cache store can serve them.
    pub fn cache_watches(&self) -> Option<&Arc<CacheWatchHub>> {
        self.cache_watches.as_ref()
    }
}

#[cfg(test)]
mod tests;
