//! Building a [`Connection`]: the connections, the streams on them, and where
//! they go.

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::task::Poll;
use std::time::Duration;

use anyhow::{Context, Result};
use felix_transport::{QuicClient, QuicConnection, TransportConfig};
use tokio::sync::mpsc;
use tracing::debug;

use super::Connection;
use super::cache::CacheWorkers;
use super::discovery::ask_stream_routing;
use super::groups::GroupStreams;
use crate::auth::{FETCH_TIMEOUT, TokenProvider};
use crate::cache::{CacheWorker, Ended, refuse_queued, run_cache_worker_with_limit};
use crate::config::{
    CACHE_WORKER_QUEUE_DEPTH, ClientConfig, ClientRuntimeConfig, cache_transport_config,
    event_transport_config, shared_transport_config,
};
use crate::connection::{Carries, Credentials, NodeConnections, NodeLimits, OpenedStream};
use crate::error::token_failure;
use crate::publish::{
    LearnWidth, OpenWorker, PoolLanes, PublishAdmission, PublishWorker, ShardStreams, StreamWidths,
    run_publisher_writer_with_limit,
};

/// Ask the token source for the current token, so a fetch happens once per
/// connect rather than inside each broker's handshake timer.
pub(crate) async fn fetch_token(config: &ClientConfig) -> Result<()> {
    fetch_from(config.tokens()?.as_ref()).await
}

/// One fetch from `tokens`, cut off at [`FETCH_TIMEOUT`] with the error
/// [`crate::RefreshingToken`] gives, so a custom provider that never answers
/// cannot hold a connect forever. A provider that bounds its own fetch is not
/// given a second timer: the outer one could fire first and skip the
/// provider's fallback to a still-valid token.
pub(crate) async fn fetch_from(tokens: &dyn TokenProvider) -> Result<()> {
    if tokens.bounds_its_own_fetch() {
        return tokens.token().await.map(drop).map_err(token_failure);
    }
    match tokio::time::timeout(FETCH_TIMEOUT, tokens.token()).await {
        Ok(token) => token.map(drop).map_err(token_failure),
        Err(_) => Err(crate::AuthError::token(format!(
            "the token fetch took longer than {}s",
            FETCH_TIMEOUT.as_secs()
        ))
        .into()),
    }
}

/// The error for a connect that every address refused. When each refusal was
/// the broker rejecting the token (see `is_auth_refusal`), that stays the error's type and cause, so a
/// caller sees an auth failure and not an unreachable cluster.
pub(crate) fn no_broker_answered(refusals: Vec<(SocketAddr, anyhow::Error)>) -> anyhow::Error {
    let detail = refusals
        .iter()
        .map(|(addr, err)| format!("{addr}: {err:#}"))
        .collect::<Vec<_>>()
        .join("; ");
    let all_rejected = !refusals.is_empty()
        && refusals
            .iter()
            .all(|(_, err)| crate::connection::is_auth_refusal(err));
    if all_rejected && let Some((_, first)) = refusals.into_iter().next() {
        return first.context(format!("no broker accepted the token ({detail})"));
    }
    anyhow::anyhow!("no broker answered ({detail})")
}

/// How long a dial runs alone before the next address is dialled beside it.
pub(crate) const DIAL_STAGGER: Duration = Duration::from_millis(250);

/// Dial `addrs` in order, each starting `stagger` after the one before it or
/// as soon as that one fails, and return the first success. The losers are
/// dropped, so a dial that stores its client on success (a node slot) stores
/// nothing for them. `fatal` ends the race at once with that error. When all
/// fail, the refusals are reported in address order.
pub(crate) async fn dial_staggered<T, Fut>(
    addrs: &[SocketAddr],
    stagger: Duration,
    fatal: impl Fn(&anyhow::Error) -> bool,
    dial: impl Fn(SocketAddr) -> Fut,
) -> Result<T>
where
    Fut: Future<Output = Result<T>>,
{
    let mut inflight: Vec<(usize, Pin<Box<Fut>>)> = Vec::new();
    let mut refusals: Vec<(usize, anyhow::Error)> = Vec::new();
    let mut next = 0;
    while next < addrs.len() || !inflight.is_empty() {
        if next < addrs.len() && inflight.is_empty() {
            inflight.push((next, Box::pin(dial(addrs[next]))));
            next += 1;
        }
        tokio::select! {
            (i, result) = first_done(&mut inflight), if !inflight.is_empty() => {
                match result {
                    Ok(value) => return Ok(value),
                    Err(err) if fatal(&err) => return Err(err),
                    Err(err) => refusals.push((i, err)),
                }
                if next < addrs.len() {
                    inflight.push((next, Box::pin(dial(addrs[next]))));
                    next += 1;
                }
            }
            () = tokio::time::sleep(stagger), if next < addrs.len() => {
                inflight.push((next, Box::pin(dial(addrs[next]))));
                next += 1;
            }
        }
    }
    refusals.sort_by_key(|(i, _)| *i);
    Err(no_broker_answered(
        refusals
            .into_iter()
            .map(|(i, err)| (addrs[i], err))
            .collect(),
    ))
}

/// Wait for any in-flight dial to finish and take it out of the set.
async fn first_done<T, Fut: Future<Output = Result<T>>>(
    inflight: &mut Vec<(usize, Pin<Box<Fut>>)>,
) -> (usize, Result<T>) {
    std::future::poll_fn(|cx| {
        for slot in 0..inflight.len() {
            if let Poll::Ready(result) = inflight[slot].1.as_mut().poll(cx) {
                let (i, _) = inflight.swap_remove(slot);
                return Poll::Ready((i, result));
            }
        }
        Poll::Pending
    })
    .await
}

impl Connection {
    /// Connect to the broker at `addr` with default transport settings.
    ///
    /// Every pool is built before this returns. `client_config` must name a
    /// tenant and a token or token provider.
    pub async fn connect(
        addr: SocketAddr,
        server_name: &str,
        client_config: ClientConfig,
    ) -> Result<Self> {
        Self::connect_with_transport(addr, server_name, client_config, TransportConfig::default())
            .await
    }

    /// Connect to whichever of `addrs` answers first.
    ///
    /// A cluster has more than one broker and any of them will serve a publish —
    /// one that does not own the shard forwards it. So a client given a single
    /// address has a single point of failure that the cluster itself does not:
    /// the broker it was pointed at can be the one that just died, and every
    /// other broker is sitting there able to serve.
    ///
    /// Dialled in the order given, so a caller can express preference, but
    /// each next address starts after `DIAL_STAGGER` (or as soon as the one
    /// before it fails) instead of waiting out a silent one. The first to
    /// connect wins and the rest are dropped. The errors
    /// are collected rather than discarded: "nothing answered" is the only
    /// outcome worth reporting, but *why* each endpoint refused is what an
    /// operator needs, and a bare "connection refused" from the last one in the
    /// list hides the credential error from the first.
    ///
    /// This picks a starting broker and nothing more: the client does not learn
    /// the rest of the cluster from it, and does not move if it later dies.
    /// [`crate::Client`] does both.
    pub async fn connect_any(
        addrs: &[SocketAddr],
        server_name: &str,
        client_config: ClientConfig,
    ) -> Result<Self> {
        Self::connect_any_with_transport(
            addrs,
            server_name,
            client_config,
            TransportConfig::default(),
        )
        .await
    }

    /// [`Connection::connect_any`] with an explicit transport configuration.
    pub async fn connect_any_with_transport(
        addrs: &[SocketAddr],
        server_name: &str,
        client_config: ClientConfig,
        transport: TransportConfig,
    ) -> Result<Self> {
        if addrs.is_empty() {
            return Err(anyhow::anyhow!(
                "no broker addresses were given to connect to"
            ));
        }
        fetch_token(&client_config).await?;
        dial_staggered(
            addrs,
            DIAL_STAGGER,
            |_| false,
            |addr| {
                Self::connect_with_transport(
                    addr,
                    server_name,
                    client_config.clone(),
                    transport.clone(),
                )
            },
        )
        .await
    }

    /// [`Connection::connect`] with an explicit transport configuration.
    pub async fn connect_with_transport(
        addr: SocketAddr,
        server_name: &str,
        client_config: ClientConfig,
        transport: TransportConfig,
    ) -> Result<Self> {
        Self::build(addr, server_name, client_config, transport, Layout::Pooled).await
    }

    /// A client whose publish, cache and event streams all share one
    /// connection. More open when it is saturated, or, for a broker with
    /// several listeners, when publish streams can be spread over them, up to
    /// `cluster_conn_pool` in all. What a [`crate::Client`] holds per broker.
    pub(crate) async fn connect_shared(
        addr: SocketAddr,
        server_name: &str,
        client_config: ClientConfig,
    ) -> Result<Self> {
        Self::build(
            addr,
            server_name,
            client_config,
            TransportConfig::default(),
            Layout::Shared,
        )
        .await
    }

    /// The handshake is bounded by `connect_timeout`: a broker that accepts it
    /// but never grants stream credit would otherwise hold the caller forever.
    /// The up-front token fetch is not part of it; `FETCH_TIMEOUT` bounds that.
    /// A refetch after a broker refuses the token happens inside the handshake
    /// and does count against it.
    async fn build(
        addr: SocketAddr,
        server_name: &str,
        client_config: ClientConfig,
        transport: TransportConfig,
        layout: Layout,
    ) -> Result<Self> {
        // Before the timer starts, so a slow provider is bounded by its own
        // timeout and reports its own error. The provider caches, so the
        // handshake below finds the token held.
        fetch_token(&client_config).await?;
        let limit = client_config.connect_timeout;
        tokio::time::timeout(
            limit,
            Self::build_unbounded(addr, server_name, client_config, transport, layout),
        )
        .await
        .map_err(|_| anyhow::anyhow!("connect to {addr} timed out after {limit:?}"))?
    }

    async fn build_unbounded(
        addr: SocketAddr,
        server_name: &str,
        client_config: ClientConfig,
        transport: TransportConfig,
        layout: Layout,
    ) -> Result<Self> {
        let runtime_config = client_config.runtime_config();
        let auth_tenant_id = client_config
            .auth_tenant_id
            .clone()
            .context("FELIX_AUTH_TENANT must be set")?;
        let credentials = Arc::new(
            Credentials::new(auth_tenant_id.clone(), client_config.tokens()?)
                .with_ack_on_commit(client_config.ack_on_commit)
                .with_publishers(client_config.publishers)
                .with_timestamps(client_config.timestamps)
                .with_record_headers(client_config.record_headers),
        );
        let publish_pool_size = client_config.publish_conn_pool;
        let publish_streams_per_conn = client_config.publish_streams_per_conn;
        if publish_pool_size == 0 || publish_streams_per_conn == 0 {
            return Err(anyhow::anyhow!("publish pool misconfigured"));
        }
        let cache_pool_size = client_config.cache_conn_pool;
        let cache_streams_per_conn = client_config.cache_streams_per_conn;
        if cache_pool_size == 0 || cache_streams_per_conn == 0 {
            return Err(anyhow::anyhow!("cache pool misconfigured"));
        }
        let bind_addr: SocketAddr = "0.0.0.0:0".parse().expect("bind addr");
        let limits = |role, ceiling, streams_per_conn, spread| NodeLimits {
            role,
            ceiling,
            streams_per_conn,
            spread,
            max_frame_bytes: runtime_config.max_frame_bytes,
            event_router_max_pending: runtime_config.event_router_max_pending,
        };
        let node = |endpoint, limits| {
            Arc::new(NodeConnections::new(
                endpoint,
                addr,
                server_name,
                Arc::clone(&credentials),
                limits,
            ))
        };
        let max_streams = usize::from(transport.max_streams);
        let (publish_node, cache_node, event_node) = match layout {
            Layout::Pooled => {
                let publish =
                    QuicClient::bind(bind_addr, client_config.quinn.clone(), transport.clone())?;
                let cache = QuicClient::bind(
                    bind_addr,
                    client_config.quinn.clone(),
                    cache_transport_config(transport.clone(), &client_config),
                )?;
                let event = QuicClient::bind(
                    bind_addr,
                    client_config.quinn.clone(),
                    event_transport_config(transport, &client_config),
                )?;
                // Each pool opens a connection only when a stream needs one,
                // one stream per connection until the pool is full, so a
                // client holds only the connections its traffic uses.
                (
                    node(
                        publish,
                        limits("publish", publish_pool_size, max_streams, true),
                    ),
                    node(cache, limits("cache", cache_pool_size, max_streams, true)),
                    node(
                        event,
                        limits("event", client_config.event_conn_pool, max_streams, true),
                    ),
                )
            }
            Layout::Shared => {
                let endpoint = QuicClient::bind(
                    bind_addr,
                    client_config.quinn.clone(),
                    shared_transport_config(transport, &client_config),
                )?;
                let shared = node(
                    endpoint,
                    limits(
                        "shared",
                        client_config.cluster_conn_pool,
                        client_config.cluster_streams_per_conn,
                        false,
                    ),
                );
                (Arc::clone(&shared), Arc::clone(&shared), shared)
            }
        };
        let nodes = [&publish_node, &cache_node, &event_node];

        let worker_settings = WorkerSettings {
            publish_queue_depth: client_config.publish_queue_depth.max(1),
            publish_inflight_bytes: client_config.publish_inflight_bytes,
            publish_shard_streams: client_config.publish_shard_streams,
        };
        let publish_admission = Arc::new(PublishAdmission::new(
            worker_settings.publish_inflight_bytes,
        ));
        let publish_stream_count = publish_pool_size * publish_streams_per_conn;
        let mut publish_workers = Vec::with_capacity(publish_stream_count);
        let mut worker_connections: Vec<QuicConnection> = Vec::new();

        // The first stream's `AuthOk` names the broker's listener ports, so it
        // is opened before any other connection is placed.
        //
        // A broker may bind several client-facing ports, each its own UDP
        // socket and so its own endpoint driver -- the single task that reads
        // every datagram for that socket. Connections that all dial one port
        // land entirely on one driver, which is the per-broker ceiling this
        // exists to lift.
        let mut first = publish_node.open().await?;
        debug!("client publish stream authenticated");
        let negotiated = first.negotiated.clone();
        // Every stream negotiates with the same broker, so any stream's answer
        // is the broker's answer.
        let server_features = negotiated.server_features;
        let server_features_hi = negotiated.server_features_hi;
        for node in dedup(&nodes) {
            node.learn_listeners(addr, &negotiated.listener_ports);
        }
        note_connection(&mut worker_connections, first.lease.connection());
        // The pool's first stream, so the rest of its round goes elsewhere.
        publish_node.count_publishes(&mut first, Carries::Pooled { round: 0 });
        let mut pool_listeners = vec![first.lease.target()];
        publish_workers.push(spawn_publish_worker(
            first,
            &runtime_config,
            worker_settings,
        ));
        // Opened now, the rest of the pool would all be on this connection, or
        // cost a client that never publishes a connection per listener.
        let pool_on_demand = publish_node.spreads_publishes();
        let opened_now = if pool_on_demand {
            1
        } else {
            publish_stream_count
        };
        for _ in 1..opened_now {
            let opened = publish_node.open().await?;
            debug!("client publish stream authenticated");
            note_connection(&mut worker_connections, opened.lease.connection());
            pool_listeners.push(opened.lease.target());
            publish_workers.push(spawn_publish_worker(
                opened,
                &runtime_config,
                worker_settings,
            ));
        }
        let publish_shard_streams = shard_streams(
            &publish_node,
            &credentials,
            &worker_connections,
            runtime_config,
            worker_settings,
        );
        let publish_pool_streams = pool_on_demand.then(|| {
            pool_streams(
                &publish_node,
                &credentials,
                &worker_connections,
                runtime_config,
                worker_settings,
                publish_stream_count,
            )
        });
        // Settled here, before the first publish, and never changed: a shard
        // that moved would be on two writers.
        let publish_lanes = if pool_on_demand {
            PoolLanes::on_demand(publish_stream_count, publish_node.usable_listeners())
        } else {
            PoolLanes::opened(&pool_listeners)
        };
        let cache_request_counter = Arc::new(AtomicU64::new(1));
        let publish_widths = stream_widths(
            &event_node,
            &credentials,
            &auth_tenant_id,
            &cache_request_counter,
            runtime_config,
        );

        // Several streams per cache connection: a new connection per cache op
        // would pay a handshake each time, and one stream would head-of-line
        // block independent ops behind each other. A pooled client opens them
        // on its first cache request; a shared one has them on its one
        // connection, where `is_usable` can judge them.
        let cache_slots = match layout {
            Layout::Pooled => cache_pool_size,
            Layout::Shared => client_config.cluster_conn_pool,
        };
        let cache_conn_counts: Arc<Vec<AtomicUsize>> = Arc::new(
            (0..cache_slots.max(1))
                .map(|_| AtomicUsize::new(0))
                .collect(),
        );
        let cache_worker_count = cache_pool_size * cache_streams_per_conn;
        let cache_workers = match layout {
            Layout::Pooled => CacheWorkers::on_demand(cache_worker_count),
            Layout::Shared => {
                let mut workers = Vec::with_capacity(cache_worker_count);
                for _ in 0..cache_worker_count {
                    workers.push(
                        open_cache_worker(
                            &cache_node,
                            &credentials,
                            &cache_conn_counts,
                            &mut worker_connections,
                            runtime_config.max_frame_bytes,
                        )
                        .await?,
                    );
                }
                CacheWorkers::opened(workers)
            }
        };

        let event_slots = match layout {
            Layout::Pooled => client_config.event_conn_pool,
            Layout::Shared => client_config.cluster_conn_pool,
        };
        let event_conn_counts = Arc::new(
            (0..event_slots.max(1))
                .map(|_| AtomicUsize::new(0))
                .collect(),
        );
        Ok(Self {
            dialled: addr,
            publish_node,
            cache_node,
            group_streams: GroupStreams::new(&event_node, &credentials),
            event_node,
            worker_connections,
            server_features,
            server_features_hi,
            publish_workers: Arc::new(publish_workers),
            publish_pool_streams,
            publish_lanes: publish_lanes.map(Arc::new),
            publish_stream_hasher: ahash::RandomState::new(),
            publish_shard_streams,
            publish_widths,
            publish_sharding: client_config.publish_sharding,
            publish_admission,
            cache_workers,
            cache_request_counter,
            cache_worker_rr: AtomicUsize::new(0),
            cache_conn_counts,
            event_conn_counts,
            auth_tenant_id,
            credentials,
            runtime_config,
            worker_settings,
        })
    }

    /// The distinct broker addresses this client's connections are on.
    ///
    /// More than one means the broker advertised several listeners and the
    /// connections were spread across them, which is what keeps a client off
    /// a single endpoint driver. One means a single-listener broker, an older
    /// one, or too few connections to spread.
    ///
    /// In the order they were first dialled, not sorted -- a caller wanting a
    /// set rather than an order should sort it.
    pub fn listeners_in_use(&self) -> Vec<SocketAddr> {
        let mut listeners = Vec::new();
        for node in dedup(&[&self.publish_node, &self.cache_node, &self.event_node]) {
            for listener in node.listeners() {
                if !listeners.contains(&listener) {
                    listeners.push(listener);
                }
            }
        }
        listeners
    }

    /// Live QUIC connections this client holds to its broker.
    pub fn connection_count(&self) -> usize {
        dedup(&[&self.publish_node, &self.cache_node, &self.event_node])
            .iter()
            .map(|node| node.connection_count())
            .sum()
    }

    /// The address this client was built for.
    pub fn dialled(&self) -> SocketAddr {
        self.dialled
    }

    /// Whether this client can still publish and serve cache requests.
    ///
    /// Its worker streams are opened once, so a client that has lost the
    /// connection under them, or every publish writer, is finished; the
    /// event side would open new streams, but a caller wanting a broker needs
    /// both.
    pub(crate) fn is_usable(&self) -> bool {
        self.worker_connections
            .iter()
            .all(|connection| connection.close_reason().is_none())
            && (self
                .publish_workers
                .iter()
                .any(|worker| !worker.tx.is_closed())
                || self
                    .publish_pool_streams
                    .as_ref()
                    .is_some_and(|streams| !streams.is_closed()))
    }

    /// Whether a publish that just failed was on a lost connection to another
    /// of the broker's listeners. This client then opens a new one for the
    /// next publish, and does not need replacing.
    pub(crate) async fn lost_only_a_listener(&self) -> bool {
        self.is_usable() && self.publish_node.lost_only_a_listener().await
    }

    /// Close the publish connections to the broker's other listeners if this
    /// client has lost its first one, before another client takes its place.
    ///
    /// They can outlive the first. A publish still in flight on one could then
    /// land after a later publish to the same shard through the new client.
    pub(crate) fn close_if_lost(&self) {
        self.publish_node.close_if_first_lost();
    }

    /// Open an authenticated stream for a request of its own, or a
    /// subscription, on the event connections.
    pub(crate) async fn open_event_stream(&self) -> Result<OpenedStream> {
        self.event_node.open_as(&self.credentials).await
    }

    /// [`open_event_stream`](Self::open_event_stream) under the connect
    /// timeout, with the token fetched first and outside it. Inside, a slow
    /// provider would trip the short timer with an error nothing marks as an
    /// auth failure, and each retry would wait out the timer again.
    pub(crate) async fn open_event_stream_bounded(&self) -> Result<OpenedStream> {
        self.credentials.fetch().await?;
        self.bounded("open a stream", self.open_event_stream())
            .await
    }
}

/// How a client lays its streams over connections.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Layout {
    /// A pool per kind of traffic, every connection opened up front.
    Pooled,
    /// One set for everything, starting from a single connection, with one
    /// more per further listener of the broker once publishes need it.
    Shared,
}

/// The publish settings a client keeps after connect, for the workers it
/// opens later: shard streams, and the workers of [`Connection::with_identity`].
#[derive(Clone, Copy)]
pub(super) struct WorkerSettings {
    pub(super) publish_queue_depth: usize,
    pub(super) publish_inflight_bytes: usize,
    pub(super) publish_shard_streams: usize,
}

/// The on-demand shard streams beside a client's publish pool, authenticated
/// with `credentials`.
///
/// A client that has lost a pooled stream's connection is finished
/// (`is_usable`), so it does not open shard streams on a fresh one: the caller
/// replaces the client instead.
pub(super) fn shard_streams(
    node: &Arc<NodeConnections>,
    credentials: &Arc<Credentials>,
    pooled: &[QuicConnection],
    runtime_config: ClientRuntimeConfig,
    settings: WorkerSettings,
) -> Arc<ShardStreams> {
    let open = open_publish_worker(node, credentials, pooled, runtime_config, settings, |_| {
        Carries::OneShard
    });
    Arc::new(ShardStreams::new(settings.publish_shard_streams, open))
}

/// A publish pool of `count` streams that open on first use, a round over
/// the broker's listeners at a time.
pub(super) fn pool_streams(
    node: &Arc<NodeConnections>,
    credentials: &Arc<Credentials>,
    pooled: &[QuicConnection],
    runtime_config: ClientRuntimeConfig,
    settings: WorkerSettings,
    count: usize,
) -> Arc<ShardStreams> {
    let width = node.usable_listeners().min(count).max(1);
    let open = open_publish_worker(
        node,
        credentials,
        pooled,
        runtime_config,
        settings,
        move |slot| Carries::Pooled {
            round: slot as usize / width,
        },
    );
    Arc::new(ShardStreams::new(count, open))
}

/// Opens one publish stream on demand and starts its writer. Refuses once
/// one of the `pooled` connections is lost; see [`shard_streams`].
fn open_publish_worker(
    node: &Arc<NodeConnections>,
    credentials: &Arc<Credentials>,
    pooled: &[QuicConnection],
    runtime_config: ClientRuntimeConfig,
    settings: WorkerSettings,
    carries: impl Fn(u32) -> Carries + Send + Sync + 'static,
) -> OpenWorker {
    let node = Arc::clone(node);
    let credentials = Arc::clone(credentials);
    let pooled = pooled.to_vec();
    Arc::new(move |index| {
        let carries = carries(index);
        let node = Arc::clone(&node);
        let credentials = Arc::clone(&credentials);
        let lost = pooled
            .iter()
            .any(|connection| connection.close_reason().is_some());
        Box::pin(async move {
            anyhow::ensure!(!lost, "the client's connection to the broker was lost");
            let opened = node.open_publish_as(&credentials, carries).await?;
            debug!("client publish stream authenticated");
            Ok(spawn_publish_worker(opened, &runtime_config, settings))
        })
    })
}

/// Where a client's publishers learn a stream's width: asked of the broker
/// as `credentials`, so an identity learns only what its own grants allow.
pub(super) fn stream_widths(
    event_node: &Arc<NodeConnections>,
    credentials: &Arc<Credentials>,
    auth_tenant_id: &str,
    requests: &Arc<AtomicU64>,
    runtime_config: ClientRuntimeConfig,
) -> Arc<StreamWidths> {
    let max_frame_bytes = runtime_config.max_frame_bytes;
    let (recheck_credentials, recheck_requests) = (Arc::clone(credentials), Arc::clone(requests));
    let node = Arc::clone(event_node);
    let credentials = Arc::clone(credentials);
    let requests = Arc::clone(requests);
    let tenant = auth_tenant_id.to_string();
    let learn: LearnWidth = Arc::new(move |tenant_id, namespace, stream| {
        let node = Arc::clone(&node);
        let credentials = Arc::clone(&credentials);
        let request_id = requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tenant = tenant.clone();
        Box::pin(async move {
            // The checks `Connection::stream_routing` makes before asking.
            anyhow::ensure!(tenant_id == tenant, "tenant mismatch");
            ask_stream_routing(
                &node,
                &credentials,
                request_id,
                runtime_config,
                &tenant_id,
                &namespace,
                &stream,
            )
            .await
        })
    });
    // Re-asks run every few seconds for every stream published to, so they
    // are pipelined on one shared stream; see `rechecks`.
    let rechecks = Arc::new(super::rechecks::WidthRechecks::new(
        Arc::clone(event_node),
        recheck_credentials,
        max_frame_bytes,
    ));
    let requests = recheck_requests;
    let tenant = auth_tenant_id.to_string();
    let recheck: LearnWidth = Arc::new(move |tenant_id, namespace, stream| {
        let rechecks = Arc::clone(&rechecks);
        let request_id = requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tenant = tenant.clone();
        Box::pin(async move {
            anyhow::ensure!(tenant_id == tenant, "tenant mismatch");
            rechecks
                .ask(request_id, &tenant_id, &namespace, &stream)
                .await
        })
    });
    Arc::new(StreamWidths::new(learn).rechecking_with(recheck))
}

/// Open one cache stream as `credentials` and start the worker that owns it.
///
/// When the broker ends the stream over a frame it would not read, the worker
/// opens another in its place and goes on with its queue.
pub(super) async fn open_cache_worker(
    node: &Arc<NodeConnections>,
    credentials: &Arc<Credentials>,
    counts: &Arc<Vec<AtomicUsize>>,
    worker_connections: &mut Vec<QuicConnection>,
    max_frame_bytes: usize,
) -> Result<CacheWorker> {
    let opened = node.open_as(credentials).await?;
    let conn_index = opened.lease.slot();
    debug!(conn_index, "client cache stream authenticated");
    note_connection(worker_connections, opened.lease.connection());
    let (tx, mut rx) = mpsc::channel(CACHE_WORKER_QUEUE_DEPTH);
    let counts = Arc::clone(counts);
    let node = Arc::clone(node);
    let credentials = Arc::clone(credentials);
    tokio::spawn(async move {
        let mut opened = opened;
        loop {
            let renewal = opened.renewal(max_frame_bytes);
            let OpenedStream {
                send, recv, lease, ..
            } = opened;
            let ended = run_cache_worker_with_limit(
                conn_index,
                send,
                recv,
                &mut rx,
                &counts,
                max_frame_bytes,
                Some(renewal),
            )
            .await;
            // Before the next open, which would not count its place as free.
            drop(lease);
            if !matches!(ended, Ended::FrameRefused) {
                break;
            }
            opened = match node.open_as(&credentials).await {
                Ok(next) => next,
                Err(err) => {
                    debug!(conn_index, error = %err, "could not replace a cache stream");
                    break;
                }
            };
        }
        refuse_queued(rx).await;
    });
    Ok(CacheWorker { tx, conn_index })
}

/// Start the writer for one publish stream. The writer holds the stream's
/// lease, so the connection's count drops when the writer exits.
pub(super) fn spawn_publish_worker(
    opened: OpenedStream,
    runtime_config: &ClientRuntimeConfig,
    settings: WorkerSettings,
) -> PublishWorker {
    let WorkerSettings {
        publish_queue_depth,
        ..
    } = settings;
    let renewal = opened.renewal(runtime_config.max_frame_bytes);
    let OpenedStream {
        send,
        recv,
        negotiated,
        lease,
        ..
    } = opened;
    let (tx, rx) = mpsc::channel(publish_queue_depth);
    let max_frame_bytes = runtime_config.max_frame_bytes;
    let window = lease.publish_window(&negotiated);
    let answers_on_completion = window.is_some()
        && felix_wire::supports_feature(
            negotiated.server_features_hi,
            felix_wire::FEATURE_PUBLISH_ANSWER_ON_COMPLETION,
        );
    // Not colocated with the transport drivers (unlike the subscription read
    // pump): publisher writers block in `write_all` against a full send
    // window, and parking them on the I/O thread starves the drivers they
    // wait on (measured 5x throughput loss).
    let handle = tokio::spawn(async move {
        let _lease = lease;
        run_publisher_writer_with_limit(
            send,
            recv,
            rx,
            max_frame_bytes,
            window,
            answers_on_completion,
            Some(renewal),
        )
        .await
    });
    PublishWorker {
        tx,
        handle: tokio::sync::Mutex::new(Some(handle)),
        request_counter: AtomicU64::new(1),
        server_flags: negotiated.server_flags,
        publish_window: negotiated.publish_window,
        takes_record_headers: negotiated.server_flags_ext & felix_wire::EXT_RECORD_HEADERS != 0,
    }
}

pub(super) fn note_connection(connections: &mut Vec<QuicConnection>, connection: &QuicConnection) {
    if !connections
        .iter()
        .any(|known| known.info().id == connection.info().id)
    {
        connections.push(connection.clone());
    }
}

/// The distinct sets among `nodes`: a shared client has one set three times.
fn dedup<'a>(nodes: &[&'a Arc<NodeConnections>]) -> Vec<&'a Arc<NodeConnections>> {
    let mut distinct: Vec<&Arc<NodeConnections>> = Vec::new();
    for node in nodes {
        if !distinct.iter().any(|seen| Arc::ptr_eq(seen, node)) {
            distinct.push(node);
        }
    }
    distinct
}

#[cfg(test)]
mod tests;
