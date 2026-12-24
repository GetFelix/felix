//! [`Connection`]: one broker, reached over multiplexed QUIC connections.
//!
//! Publish, cache and event traffic each run on their own streams. A client
//! built with [`Connection::connect`] gives each kind its own pool of connections,
//! so one workload cannot head-of-line block another and each can be tuned
//! separately. One a [`crate::Client`] builds puts all of them on one
//! connection and adds more only when that one is saturated. The child
//! modules split `Connection`'s API by area; the struct and its fields live here.

mod cache;
mod cache_watch;
mod commit;
pub use commit::ConditionalWrite;
mod connect;
pub(crate) use connect::{DIAL_STAGGER, dial_staggered, fetch_from, fetch_token};
pub(crate) mod discovery;
mod groups;
mod identity;
mod inspect;
pub use inspect::SubscriptionsPage;

pub use groups::{GroupInfo, GroupMember, GroupPollOptions, GroupPosition};
pub use subscribe::StreamPage;
mod publish;
mod rechecks;
mod subscribe;
mod trim;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize};

use felix_transport::QuicConnection;

use crate::config::ClientRuntimeConfig;
use crate::connection::{Credentials, NodeConnections};
use crate::publish::{
    PoolLanes, PublishAdmission, PublishSharding, PublishWorker, ShardStreams, StreamWidths,
};

/// A single connection to one broker, over multiplexed QUIC connections.
///
/// This is the building block under [`crate::Client`] and is for tools that
/// talk to one named broker (inspection, conformance, load generation).
/// Applications should use [`crate::Client`]: a publish to a broker that does
/// not lead the shard is forwarded, which costs throughput, and a broker
/// failure ends this connection for good.
///
/// Built with [`Connection::connect`].
pub struct Connection {
    /// The address this client was built for.
    dialled: SocketAddr,
    // Where each kind of stream is opened. Three separate sets for a client
    // built with `connect`, so each can have its own transport tuning; the
    // same set three times for a shared one.
    publish_node: Arc<NodeConnections>,
    cache_node: Arc<NodeConnections>,
    event_node: Arc<NodeConnections>,
    // Streams on `event_node`, kept open between group requests.
    group_streams: groups::GroupStreams,
    // The connections the publish and cache workers' streams are on. Those
    // streams are opened once, so a client that has lost one of these has
    // lost workers it will not get back.
    worker_connections: Vec<QuicConnection>,

    // Publish worker pool: multiple streams, each with one writer.
    publish_workers: Arc<Vec<PublishWorker>>,
    // The rest of that pool, opened as publishes need it, when the broker has
    // several listeners to spread it over. `None` when it is all open.
    publish_pool_streams: Option<Arc<ShardStreams>>,
    // How the pool's streams share out the shards without one of their own.
    publish_lanes: Option<Arc<PoolLanes>>,
    publish_sharding: PublishSharding,
    publish_admission: Arc<PublishAdmission>,
    // Shared by every publisher from this client, so a stream keeps one
    // writer however many publishers publish to it.
    publish_stream_hasher: ahash::RandomState,
    // Opened on demand, one per shard published to, beside the pool.
    publish_shard_streams: Arc<ShardStreams>,
    // Learned once per stream, so every publisher from this client puts a
    // key on the same shard's stream.
    publish_widths: Arc<StreamWidths>,

    // Per-stream cache workers: each owns exactly one bi-directional QUIC stream and
    // serializes cache round-trips (encode -> write -> read -> decode).
    cache_workers: cache::CacheWorkers,

    cache_request_counter: Arc<AtomicU64>,
    cache_worker_rr: AtomicUsize,

    // In-flight work per connection slot, for the gauges. A cache count is
    // raised once a request is queued and lowered by the worker that answers
    // it; the two race, so the value is approximate.
    cache_conn_counts: Arc<Vec<AtomicUsize>>,
    event_conn_counts: Arc<Vec<AtomicUsize>>,
    auth_tenant_id: String,
    // What every stream this client opens authenticates as. A client from
    // `with_identity` shares its parent's connections but not these.
    credentials: Arc<Credentials>,
    runtime_config: ClientRuntimeConfig,
    worker_settings: connect::WorkerSettings,
    /// Optional requests this broker said it implements.
    server_features: u32,
    /// The same, from the extended feature word.
    server_features_hi: u32,
}
