//! The outbound half of the internal transport: connections to peer brokers.
//!
//! # Shape
//!
//! One [`PeerPool`] per broker, holding at most `conns_per_peer` connections to
//! each peer it has been asked to reach. Each connection carries a control
//! stream plus `streams_per_conn` streams for forwards and as many again for
//! replication; requests are spread round-robin within their class and matched
//! to responses by correlation id, which the protocol scopes to the connection.
//!
//! Several streams rather than one because a QUIC stream is ordered: a large
//! forwarded batch on a single stream would hold up every smaller request queued
//! behind it. Separate classes because a forward waits on a quorum that only
//! replication can reach (#1458).
//!
//! # What bounds it
//!
//! An unhealthy peer must not be able to consume this broker, so three limits
//! apply and each fails differently:
//!
//! - **In-flight requests per peer.** A peer that accepts frames and never
//!   answers otherwise accumulates one waiter per forwarded publish. At the
//!   limit, requests are shed immediately rather than queued. Forwards and
//!   replication each have their own allowance.
//! - **Reconnect backoff.** A peer that refuses connections is dialled on a
//!   jittered exponential schedule, and requests arriving inside the backoff
//!   window fail without a dial.
//! - **Request timeout.** Every request has one, so no waiter is unbounded even
//!   if the connection stays open.
//!
//! # Every request ends
//!
//! `docs/internal-protocol.md` requires that a forwarded publish is never left
//! pending. A connection loss fails every waiter on it at the moment it drops,
//! which is what makes "the requester treats it as failed" true rather than
//! merely eventual.

mod connection;
mod state;

use felix_common::random::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

use crate::peer::identity::PeerIdentity;
use anyhow::{Context, Result};
use felix_transport::QuicClient;
use felix_wire::internal::{InternalMessage, PeerCapabilities};
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

use super::KnownCapabilities;
use super::config::PeerTransportConfig;
use super::metrics;
use super::tls;
use connection::{LaneClass, PeerConnection};
use state::Peer;

/// Connections to peer brokers.
pub struct PeerPool {
    config: PeerTransportConfig,
    /// Test-only peer severing. `None` in any deployment that did not ask for
    /// it by setting `FELIX_PEER_PARTITION_FILE`.
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    partition: Option<super::PartitionInjector>,
    local_node_id: String,
    client: QuicClient,
    peers: Mutex<HashMap<String, Arc<Peer>>>,
    shutdown: CancellationToken,
    /// Whether this broker presents a certificate and verifies each peer's
    /// against the node id it dials.
    authenticated: bool,
    /// When a peer's certificate ends, under mTLS.
    cert_expiry: Option<felix_common::tls::ChainExpiry>,
    /// What each peer said it can do, shared with this broker's listener.
    known: KnownCapabilities,
    /// Connections to peers' Raft control listeners, which carry heartbeats
    /// and votes on another runtime (see [`Self::new_with_control`]).
    control: Option<Arc<PeerPool>>,
    /// The runtime a control pool's endpoint runs on, where it dials.
    home: Option<tokio::runtime::Handle>,
    /// See [`ControlEndpoint::progress_within`].
    progress_within: Duration,
    /// When a task on the runtime that built this pool, the broker runtime,
    /// last ran: milliseconds since `epoch`, plus one so 0 is never. Kept
    /// only with a control pool (see [`Self::spawn_alive_stamp`]).
    alive_at: std::sync::atomic::AtomicU64,
    /// What `alive_at` and `Peer::waiting_since` count from.
    epoch: Instant,
}

/// How often the broker runtime stamps `PeerPool::alive_at`. Well inside the
/// peer deadline, so a runtime running 100 to 400 ms behind (#3808) still
/// counts as alive and one stalled past the deadline does not.
const ALIVE_EVERY: Duration = Duration::from_millis(100);

/// The second endpoint [`PeerPool::new_with_control`] binds for
/// [`PeerPool::request_control`].
#[derive(Debug, Clone)]
pub struct ControlEndpoint {
    /// The runtime its endpoint is bound on, where its drivers, pumps and
    /// dials run.
    pub runtime: tokio::runtime::Handle,
    /// A control message goes to a peer's control listener only while the
    /// broker runtime has run a task within this, and no request on the
    /// data path to that peer has gone unanswered for longer than the
    /// transport's `request_timeout` (a longer window, so ordinary slow
    /// requests do not trip it). Otherwise control messages take the first
    /// connection, so they stall with the broker runtime or the data path
    /// the way they would without a control endpoint.
    pub progress_within: Duration,
}

/// How [`PeerPool::request_inner`] sends a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Path {
    /// Dialling if need be. Counted as owed until answered or failed (see
    /// `Peer::wait`).
    Data,
    /// A control message kept on the first connection. Not counted: the
    /// gate reads only the data path.
    ControlFallback,
    /// Over a control connection already up, never dialling.
    Control,
}

impl PeerPool {
    /// Bind the outbound endpoint without peer authentication. See
    /// [`Self::new_with_tls`].
    pub fn new(
        local_node_id: String,
        config: PeerTransportConfig,
        shutdown: CancellationToken,
    ) -> Result<Arc<Self>> {
        Self::new_with_tls(local_node_id, config, shutdown, None)
    }

    /// Bind the outbound endpoint. No peer is dialled until one is requested.
    ///
    /// With `tls`, every dial verifies the peer's certificate against the
    /// node id being dialled, so a catalog entry pointing at the wrong broker
    /// fails in the handshake rather than after a `HelloOk`.
    pub fn new_with_tls(
        local_node_id: String,
        config: PeerTransportConfig,
        shutdown: CancellationToken,
        tls: Option<Arc<tls::PeerTls>>,
    ) -> Result<Arc<Self>> {
        Self::new_with_control(local_node_id, config, shutdown, tls, None)
    }

    /// [`Self::new_with_tls`], with a second endpoint on `control` for what
    /// [`Self::request_control`] sends to a peer that has a control
    /// listener. Its
    /// drivers, streams and answers stay on `control`, away from a broker
    /// runtime that stream groups can keep busy (#3808); appends and
    /// everything else keep to the first endpoint.
    ///
    /// Call it on the broker runtime: with `control`, a task spawned here
    /// is how the pool tells that runtime still runs.
    pub fn new_with_control(
        local_node_id: String,
        config: PeerTransportConfig,
        shutdown: CancellationToken,
        tls: Option<Arc<tls::PeerTls>>,
        control: Option<ControlEndpoint>,
    ) -> Result<Arc<Self>> {
        let progress_within = control
            .as_ref()
            .map_or(Duration::ZERO, |control| control.progress_within);
        let control = match control {
            Some(ControlEndpoint { runtime, .. }) => {
                // An endpoint's drivers and pumps go to the runtime it is
                // bound on. One connection with one stream of each class:
                // only the control stream is used.
                let _on = runtime.enter();
                let config = PeerTransportConfig {
                    conns_per_peer: 1,
                    streams_per_conn: 1,
                    ..config.clone()
                };
                Some(Self::bind(
                    local_node_id.clone(),
                    config,
                    shutdown.clone(),
                    tls.clone(),
                    None,
                    Some(runtime.clone()),
                    Duration::ZERO,
                )?)
            }
            None => None,
        };
        let pool = Self::bind(
            local_node_id,
            config,
            shutdown,
            tls,
            control,
            None,
            progress_within,
        )?;
        if pool.control.is_some() {
            pool.clone().spawn_alive_stamp();
        }
        pool.clone().spawn_reaper();
        Ok(pool)
    }

    fn bind(
        local_node_id: String,
        config: PeerTransportConfig,
        shutdown: CancellationToken,
        tls: Option<Arc<tls::PeerTls>>,
        control: Option<Arc<PeerPool>>,
        home: Option<tokio::runtime::Handle>,
        progress_within: Duration,
    ) -> Result<Arc<Self>> {
        let addr = "0.0.0.0:0".parse().expect("literal address");
        let client_config = tls::client_config(tls.as_deref(), config.hybrid_key_exchange_only)?;
        // A control endpoint stays on its runtime even with the QUIC I/O
        // runtime pool on, where it would share a thread with every other
        // client endpoint.
        let client = match home {
            Some(_) => {
                QuicClient::bind_on_current_runtime(addr, client_config, config.quic_transport())
            }
            None => QuicClient::bind(addr, client_config, config.quic_transport()),
        }
        .context("bind peer QUIC endpoint")?;
        let authenticated = tls.is_some();
        let cert_expiry = tls
            .as_ref()
            .map(|tls| tls.chain_expiry(felix_common::tls::Presenter::Server));

        let pool = Arc::new(Self {
            #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
            partition: config
                .partition_file
                .clone()
                .map(super::PartitionInjector::new),
            config,
            local_node_id,
            client,
            peers: Mutex::new(HashMap::default()),
            shutdown,
            authenticated,
            cert_expiry,
            known: KnownCapabilities::default(),
            control,
            home,
            progress_within,
            alive_at: std::sync::atomic::AtomicU64::new(0),
            epoch: Instant::now(),
        });
        Ok(pool)
    }

    /// Send `message` to `node_id` at `addr` and wait for its response.
    ///
    /// Establishes the connection if there is not one already. The address is
    /// passed per call rather than cached because the catalog owns it: a peer
    /// that re-registers at a new address must be reached there on the next
    /// request, not after this pool notices.
    pub async fn request(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> std::result::Result<InternalMessage, PeerError> {
        self.request_identified(node_id, addr, message)
            .await
            .map(|(answer, _)| answer)
    }

    /// [`Self::request`], with the identity of the connection the answer
    /// came over. Unlike [`Self::identity`] this says who answered: a pooled
    /// connection can outlive the process it was opened to.
    pub(crate) async fn request_identified(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> std::result::Result<(InternalMessage, PeerIdentity), PeerError> {
        let started = Instant::now();
        let result = self.request_inner(node_id, addr, message, Path::Data).await;
        record(started, &result);
        result
    }

    /// [`Self::request`] for a Raft heartbeat, vote, transfer or read index
    /// of a group that runs off the broker runtime: over a connection to the
    /// peer's Raft control listener once one is up, while the broker runtime
    /// runs and the data path to the peer is not stuck (see
    /// [`ControlEndpoint::progress_within`]). Stream groups' own tasks run on
    /// the broker runtime, so their messages gain nothing there and only add
    /// work.
    pub async fn request_control(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> std::result::Result<InternalMessage, PeerError> {
        let started = Instant::now();
        let result = self.route(node_id, addr, message).await;
        record(started, &result);
        result.map(|(answer, _)| answer)
    }

    /// What `node_id` can do, dialling it if there is no connection yet.
    pub(crate) async fn capabilities(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> std::result::Result<PeerCapabilities, PeerError> {
        Ok(self.connection(node_id, addr).await?.capabilities())
    }

    /// What `node_id` can do and the Raft layouts it reads, from one
    /// handshake, dialling it if there is no connection yet.
    pub(crate) async fn raft_offer(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> std::result::Result<RaftOffer, PeerError> {
        let connection = self.connection(node_id, addr).await?;
        Ok(RaftOffer {
            capabilities: connection.capabilities(),
            layouts: connection.raft_layouts(),
        })
    }

    /// The storage identity and incarnation `node_id` gave in its
    /// handshake, dialling it if there is no connection yet.
    pub(crate) async fn identity(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> std::result::Result<PeerIdentity, PeerError> {
        Ok(self.connection(node_id, addr).await?.identity())
    }

    /// What each peer said in its latest handshake with this broker, in
    /// either direction. Hand it to the listener so inbound handshakes count.
    pub fn known_capabilities(&self) -> &KnownCapabilities {
        &self.known
    }

    /// Whether a Raft control connection to `node_id` is up.
    #[cfg(test)]
    pub(crate) fn control_connected(&self, node_id: &str) -> bool {
        self.control
            .as_ref()
            .is_some_and(|control| control.has_live(node_id))
    }

    /// Peers the pool holds an entry for.
    #[cfg(test)]
    pub(crate) fn peer_count(&self) -> usize {
        self.peers.lock().len()
    }

    /// Hold `node_id`'s dial lock until the guard drops, as a dial in
    /// progress would.
    #[cfg(test)]
    pub(crate) async fn hold_dialing(&self, node_id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let peer = self.peer(node_id);
        Arc::clone(&peer.dialing).lock_owned().await
    }

    /// Live connections across all peers. Test and metrics surface.
    #[cfg(test)]
    pub(crate) async fn connection_count(&self) -> usize {
        let peers: Vec<_> = self.peers.lock().values().cloned().collect();
        let mut total = 0;
        for peer in peers {
            total += peer.state.lock().live_connections();
        }
        total
    }

    /// Close every connection and stop the reaper.
    pub async fn shutdown(&self) {
        if let Some(control) = &self.control {
            Box::pin(control.shutdown()).await;
        }
        self.shutdown.cancel();
        let peers: Vec<_> = self.peers.lock().drain().map(|(_, peer)| peer).collect();
        for peer in peers {
            // After any dial in progress, so its connection is closed too.
            let _dialing = peer.dialing.lock().await;
            peer.state.lock().close_all("broker shutting down");
        }
        metrics::set_connections(0);
        metrics::set_streams(0);
    }

    async fn connection(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> std::result::Result<Arc<PeerConnection>, PeerError> {
        if self.shutdown.is_cancelled() {
            return Err(PeerError::ShuttingDown);
        }
        #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
        if let Some(partition) = &self.partition
            && partition.blocks(node_id)
        {
            return Err(PeerError::Unavailable {
                node_id: node_id.to_string(),
                detail: "partitioned from this broker (fault injection)".to_string(),
            });
        }
        self.peer(node_id).connection(self, addr).await
    }

    async fn route(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> std::result::Result<(InternalMessage, PeerIdentity), PeerError> {
        if let Some(control) = &self.control
            && is_raft_control(&message)
        {
            // Only over a connection already up, so a heartbeat never waits
            // out a dial to a port it cannot reach. And only while the
            // broker runtime runs and the data path to the peer is not
            // stuck: a leader that can no longer append must stop
            // heartbeating too, so the followers elect. Otherwise the first
            // connection carries them.
            if control.has_live(node_id) {
                if self.hold_first(node_id) && self.control_path_clear(node_id) {
                    match control
                        .request_inner(node_id, addr, message.clone(), Path::Control)
                        .await
                    {
                        // Lost since the check; nothing was sent.
                        Err(PeerError::Unavailable { .. }) if !control.has_live(node_id) => {}
                        answered => return answered,
                    }
                }
            } else if let Some(at) = self.control_addr(node_id, addr) {
                control.dial_soon(node_id, at);
            }
            return self
                .request_inner(node_id, addr, message, Path::ControlFallback)
                .await;
        }
        self.request_inner(node_id, addr, message, Path::Data).await
    }

    /// Whether the broker runtime ran within `progress_within`, and no
    /// data-path request to `node_id` has waited longer than the request
    /// timeout with no answer from it. A peer with nothing owed passes. A
    /// runtime that has not stamped yet fails.
    ///
    /// The two windows differ on purpose. A stalled leader runtime shows in
    /// the stamp, so that check stays tight. A request owed for longer than
    /// `progress_within` is normal under load: lag at both ends, a forward
    /// waiting on the owner's quorum, a snapshot piece, a base pull. Only a
    /// request that outlives its own timeout says the path is cut.
    fn control_path_clear(&self, node_id: &str) -> bool {
        let now = self.millis_since_epoch();
        let within = self.progress_within.as_millis() as u64;
        let owed_for = self.config.request_timeout.as_millis() as u64;
        let alive = self.alive_at.load(std::sync::atomic::Ordering::Relaxed);
        if alive == 0 || now.saturating_sub(alive - 1) > within {
            return false;
        }
        self.peers
            .lock()
            .get(node_id)
            .is_some_and(|peer| !peer.stuck(now, owed_for))
    }

    /// Stamp `alive_at` from the runtime this is called on, every
    /// [`ALIVE_EVERY`], until shutdown. One per broker, whatever the peers.
    /// A stalled broker runtime stops it, and with it the control path.
    fn spawn_alive_stamp(self: Arc<Self>) {
        tokio::spawn(async move {
            loop {
                self.alive_at.fetch_max(
                    self.millis_since_epoch() + 1,
                    std::sync::atomic::Ordering::Relaxed,
                );
                tokio::select! {
                    () = self.shutdown.cancelled() => return,
                    () = tokio::time::sleep(ALIVE_EVERY) => {}
                }
            }
        });
    }

    fn millis_since_epoch(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    /// The address of `node_id`'s Raft control listener, from a live
    /// connection's handshake to it at `addr`. None when `addr` is not the
    /// port its listener bound: a proxy or port mapping is in between, and
    /// the control port would go around it, or nowhere. A mapping that keeps
    /// the port number passes; an unforwarded control port then fails its
    /// dial and the peer backs off.
    fn control_addr(&self, node_id: &str, addr: SocketAddr) -> Option<SocketAddr> {
        let peer = self.peers.lock().get(node_id).cloned()?;
        let state = peer.state.lock();
        let control = state
            .connections
            .iter()
            .filter(|connection| connection.is_live())
            .find_map(|connection| connection.raft_control())?;
        (control.listener == addr.port()).then(|| SocketAddr::new(addr.ip(), control.port))
    }

    /// Whether a first connection to `node_id` is up, marking it used so
    /// the reaper keeps it. A peer that gets only control messages sends
    /// nothing over it, and once reaped, the next control message would
    /// wait on a redial through the broker runtime.
    fn hold_first(&self, node_id: &str) -> bool {
        let Some(peer) = self.peers.lock().get(node_id).cloned() else {
            return false;
        };
        let state = peer.state.lock();
        let mut live = false;
        for connection in state.connections.iter().filter(|c| c.is_live()) {
            *connection.last_used.lock() = Instant::now();
            live = true;
        }
        live
    }

    fn has_live(&self, node_id: &str) -> bool {
        self.peers
            .lock()
            .get(node_id)
            .is_some_and(|peer| peer.state.lock().live_connections() > 0)
    }

    /// Dial `node_id` at `addr` in the background, unless a dial is already
    /// queued or the peer is in its backoff.
    fn dial_soon(self: &Arc<Self>, node_id: &str, addr: SocketAddr) {
        let peer = self.peer(node_id);
        if peer.state.lock().in_backoff()
            || peer
                .dial_queued
                .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        let pool = Arc::clone(self);
        let dial = async move {
            if let Err(err) = peer.connection(&pool, addr).await {
                tracing::debug!(peer = %peer.node_id, error = %err, "no Raft control connection");
            }
            peer.dial_queued
                .store(false, std::sync::atomic::Ordering::Release);
        };
        match &self.home {
            Some(home) => drop(home.spawn(dial)),
            None => drop(tokio::spawn(dial)),
        }
    }

    async fn request_inner(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
        path: Path,
    ) -> std::result::Result<(InternalMessage, PeerIdentity), PeerError> {
        if self.shutdown.is_cancelled() {
            return Err(PeerError::ShuttingDown);
        }
        // Test-only, and `None` unless `FELIX_PEER_PARTITION_FILE` is set.
        //
        // Refused rather than dropped: a silently discarded packet would make
        // every partition test wait out a timeout, and what is under test is how
        // the broker behaves when a peer is unreachable, not how long the
        // transport takes to notice.
        #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
        if let Some(partition) = &self.partition
            && partition.blocks(node_id)
        {
            return Err(PeerError::Unavailable {
                node_id: node_id.to_string(),
                detail: "partitioned from this broker (fault injection)".to_string(),
            });
        }
        let peer = self.peer(node_id);

        // Taken before the connection is touched, so a peer at its limit is shed
        // without being dialled. Dropping the permit is what releases it, which
        // covers every exit below including a timeout.
        let class = LaneClass::of(&message);
        let budget = match (&message, class) {
            (InternalMessage::Raft(_), LaneClass::Replication) => &peer.raft_entries_inflight,
            (InternalMessage::Raft(_), _) => &peer.raft_control_inflight,
            (_, LaneClass::Forward) => &peer.inflight,
            _ => &peer.replication_inflight,
        };
        // A Raft leader keeps a window of appends in flight to each member,
        // so a slow but healthy peer fills this budget in the normal course.
        // Those wait for room, as one append at a time would have waited for
        // its answer, and are refused as busy only if none comes in time.
        let raft_entries = matches!(
            (&message, class),
            (InternalMessage::Raft(_), LaneClass::Replication)
        );
        let permit = match Arc::clone(budget).try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) if raft_entries => {
                // Half the sender's deadline, so the refusal reaches it
                // before its own timeout, which would count the peer lost.
                let deadline = match &message {
                    InternalMessage::Raft(call) => super::raft_deadline(&call.body),
                    _ => super::RAFT_MAX_DEADLINE,
                };
                let wait = (deadline / 2).min(request_timeout(&self.config, &message));
                tokio::select! {
                    permit = tokio::time::timeout(wait, Arc::clone(budget).acquire_owned()) => {
                        permit.ok().and_then(Result::ok)
                    }
                    () = self.shutdown.cancelled() => return Err(PeerError::ShuttingDown),
                }
            }
            Err(_) => None,
        };
        let Some(_permit) = permit else {
            metrics::record_request_shed();
            let detail = format!(
                "{} requests already in flight",
                self.config.max_inflight_per_peer
            );
            let node_id = node_id.to_string();
            return Err(if raft_entries {
                PeerError::Busy { node_id, detail }
            } else {
                PeerError::Unavailable { node_id, detail }
            });
        };

        let connection = match path {
            Path::Data | Path::ControlFallback => peer.connection(self, addr).await?,
            Path::Control => peer.live().ok_or_else(|| PeerError::Unavailable {
                node_id: node_id.to_string(),
                detail: "no Raft control connection".to_string(),
            })?,
        };
        // Checked here, where the handshake's answer is, so no caller can
        // send a peer a request it never said it understands.
        if let Some(needed) = required_capability(&message)
            && !connection.capabilities().contains(needed)
        {
            return Err(PeerError::Unsupported {
                node_id: node_id.to_string(),
                kind: message.kind(),
            });
        }
        let timeout = request_timeout(&self.config, &message);
        // Only a pool with a control path reads it.
        let waiting = (path == Path::Data && self.control.is_some())
            .then(|| peer.wait(|| self.millis_since_epoch()));
        let answer = connection.request(message, timeout, &self.shutdown).await?;
        if let Some(waiting) = waiting {
            waiting.answered(|| self.millis_since_epoch());
        }
        Ok((answer, connection.identity()))
    }

    fn peer(&self, node_id: &str) -> Arc<Peer> {
        let mut peers = self.peers.lock();
        // A borrowed lookup: the hit path, taken for every request, must not
        // allocate a key.
        if let Some(peer) = peers.get(node_id) {
            return Arc::clone(peer);
        }
        #[cfg(test)]
        KEY_ALLOCATIONS.with(|count| count.set(count.get() + 1));
        let peer = Arc::new(Peer::new(
            node_id.to_string(),
            self.config.max_inflight_per_peer,
        ));
        peers.insert(node_id.to_string(), Arc::clone(&peer));
        peer
    }

    /// Close connections that have gone unused, and republish the gauges.
    ///
    /// Rebalancing changes which peers a broker forwards to, so a pool that only
    /// grew would keep a connection and its keep-alives alive for every peer it
    /// had ever talked to.
    fn spawn_reaper(self: Arc<Self>) {
        let interval = (self.config.idle_timeout / 2).max(Duration::from_secs(1));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = self.shutdown.cancelled() => return,
                    _ = ticker.tick() => {}
                }
                self.reap().await;
            }
        });
    }

    pub(crate) async fn reap(&self) {
        let (mut connections, mut streams) = self.reap_counts();
        if let Some(control) = &self.control {
            let (more, more_streams) = control.reap_counts();
            connections += more;
            streams += more_streams;
        }
        metrics::set_connections(connections);
        metrics::set_streams(streams);
    }

    /// Close idle connections and forget idle peers; the live connections
    /// and streams left.
    fn reap_counts(&self) -> (usize, usize) {
        let peers: Vec<_> = self
            .peers
            .lock()
            .iter()
            .map(|(id, peer)| (id.clone(), Arc::clone(peer)))
            .collect();

        let mut connections = 0;
        let mut streams = 0;
        let mut idle_peers = Vec::new();
        for (id, peer) in peers {
            let mut state = peer.state.lock();
            state.evict_idle(self.config.idle_timeout);
            let live = state.live_connections();
            connections += live;
            // The control stream, and a forward and a replication class.
            streams += live * (1 + 2 * self.config.streams_per_conn.max(1));
            if live == 0 && !state.in_backoff() {
                idle_peers.push(id);
            }
        }

        if !idle_peers.is_empty() {
            let mut peers = self.peers.lock();
            for id in idle_peers {
                // Only if nothing took a reference since: a request between the
                // scan and here would otherwise lose its peer entry, and with it
                // the in-flight limit that request is already counted against.
                if peers
                    .get(&id)
                    .is_some_and(|peer| Arc::strong_count(peer) == 1)
                {
                    peers.remove(&id);
                }
            }
        }
        (connections, streams)
    }

    /// Establish one connection and complete the handshake.
    async fn dial(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> std::result::Result<Arc<PeerConnection>, PeerError> {
        // Under mTLS the certificate is verified for the node id being
        // dialled; without it the name is a fixed one both ends agree on.
        let server_name = if self.authenticated {
            node_id
        } else {
            tls::INTERNAL_SERVER_NAME
        };
        let connect = tokio::time::timeout(
            self.config.handshake_timeout,
            self.client.connect(addr, server_name),
        );
        let connection = match connect.await {
            Ok(Ok(connection)) => connection,
            Ok(Err(err)) => {
                metrics::record_connect_attempt(metrics::OUTCOME_UNREACHABLE);
                return Err(PeerError::Unavailable {
                    node_id: node_id.to_string(),
                    detail: err.to_string(),
                });
            }
            Err(_) => {
                metrics::record_connect_attempt(metrics::OUTCOME_UNREACHABLE);
                return Err(PeerError::Unavailable {
                    node_id: node_id.to_string(),
                    detail: format!("no answer within {:?}", self.config.handshake_timeout),
                });
            }
        };

        let established = PeerConnection::establish(
            connection,
            node_id.to_string(),
            self.local_node_id.clone(),
            // This side reads an identity whatever it offers itself.
            match self.control {
                Some(_) => self
                    .config
                    .outgoing_capabilities()
                    .union(felix_wire::internal::PeerCapabilities::RAFT_CONTROL_PORT),
                None => self.config.outgoing_capabilities(),
            },
            self.config.streams_per_conn,
            self.config.handshake_timeout,
            self.cert_expiry.as_ref(),
        )
        .await;

        match established {
            Ok(connection) => {
                metrics::record_connect_attempt(metrics::OUTCOME_CONNECTED);
                self.known.record(node_id, connection.capabilities());
                tracing::debug!(peer = %node_id, %addr, "peer connection established");
                Ok(connection)
            }
            Err(err) => {
                metrics::record_connect_attempt(metrics::OUTCOME_HANDSHAKE);
                Err(PeerError::Handshake {
                    node_id: node_id.to_string(),
                    detail: format!("{err:#}"),
                })
            }
        }
    }
}

/// Why a request to a peer did not produce a response.
///
/// Typed so a caller can tell "this broker refused to try" from "the peer was
/// asked and did not answer" — the first is retryable elsewhere immediately,
/// the second is not necessarily safe to retry at all.
#[derive(Debug, thiserror::Error)]
pub enum PeerError {
    /// The peer is in a reconnect backoff window, or at its in-flight limit.
    /// Nothing was sent.
    #[error("peer {node_id} is unavailable: {detail}")]
    Unavailable { node_id: String, detail: String },
    /// This broker has as many requests in flight to the peer as it allows,
    /// and none finished in time. Nothing was sent, and the peer may well be
    /// up: it says nothing about whether it can be reached.
    #[error("peer {node_id} is busy: {detail}")]
    Busy { node_id: String, detail: String },
    /// The connection could not be established or the handshake was refused.
    #[error("peer {node_id} handshake failed: {detail}")]
    Handshake { node_id: String, detail: String },
    /// The request was sent and the connection dropped before an answer.
    #[error("connection to peer {node_id} was lost")]
    Disconnected { node_id: String },
    /// The request was sent and no answer arrived in time.
    #[error("peer {node_id} did not respond within {timeout:?}")]
    Timeout { node_id: String, timeout: Duration },
    /// The pool is shutting down. Nothing was sent.
    #[error("peer transport is shutting down")]
    ShuttingDown,
    /// The request was sent and the pool shut down before an answer arrived.
    #[error("peer transport shut down while waiting on peer {node_id}")]
    Abandoned { node_id: String },
    /// The peer did not say it understands this request, so it was not sent.
    #[error("peer {node_id} does not support {kind:?}")]
    Unsupported {
        node_id: String,
        kind: felix_wire::internal::Kind,
    },
    /// The request does not fit one internal frame, so it was not sent, and
    /// no broker could be sent it.
    #[error("the request to peer {node_id} is larger than one frame carries")]
    TooLarge { node_id: String },
}

impl PeerError {
    /// Whether the same request may be sent to the same peer again.
    ///
    /// `Disconnected` and `Timeout` are absent on purpose: the peer may have
    /// applied the write before the answer was lost, so retrying is a duplicate
    /// rather than a repair. Deciding that is the caller's, with the ack mode in
    /// hand.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Unavailable { .. } | Self::Busy { .. })
    }

    /// Whether the peer may have received the request. Every other variant
    /// is returned before the frame left this broker, so a write that failed
    /// with one of them was certainly not applied.
    pub fn may_have_been_sent(&self) -> bool {
        matches!(
            self,
            Self::Disconnected { .. } | Self::Timeout { .. } | Self::Abandoned { .. }
        )
    }

    fn outcome(&self) -> &'static str {
        match self {
            Self::Unavailable { .. } | Self::Busy { .. } | Self::ShuttingDown => {
                metrics::OUTCOME_UNREACHABLE
            }
            Self::Handshake { .. } => metrics::OUTCOME_HANDSHAKE,
            Self::Disconnected { .. } | Self::Abandoned { .. } => metrics::OUTCOME_DISCONNECTED,
            Self::Timeout { .. } => metrics::OUTCOME_TIMEOUT,
            Self::Unsupported { .. } => metrics::OUTCOME_UNSUPPORTED,
            Self::TooLarge { .. } => metrics::OUTCOME_REFUSED,
        }
    }
}

/// What a peer said in one handshake about taking Raft messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftOffer {
    pub capabilities: PeerCapabilities,
    /// The layouts it reads, or `None` for a peer that did not say.
    pub layouts: Option<felix_wire::internal::RaftLayouts>,
}

/// The one thing forwarding asks of the connection pool.
///
/// A trait rather than the pool itself so the retry rules above — which decide
/// whether a batch may be sent a second time — can be tested against an owner
/// that answers on command, including with the answers a healthy cluster
/// almost never produces.
pub trait PeerRequester: Sync {
    fn request(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> impl std::future::Future<Output = std::result::Result<InternalMessage, PeerError>> + Send;

    /// [`Self::request`] for a message that may take a Raft control
    /// connection ([`PeerPool::request_control`]). Without one it is
    /// [`Self::request`].
    fn request_control(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> impl std::future::Future<Output = std::result::Result<InternalMessage, PeerError>> + Send
    {
        self.request(node_id, addr, message)
    }

    /// What `node_id` said it can do, reaching it if need be. A requester
    /// that cannot tell says it can do nothing, which keeps every request
    /// that needs a capability from being sent.
    fn capabilities(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> impl std::future::Future<Output = std::result::Result<PeerCapabilities, PeerError>> + Send
    {
        async { Ok(PeerCapabilities::NONE) }
    }

    /// What `node_id` said it can do and the Raft layouts it said it reads,
    /// from the same handshake. A requester that cannot tell the layouts
    /// says none were given.
    fn raft_offer(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> impl std::future::Future<Output = std::result::Result<RaftOffer, PeerError>> + Send {
        async move {
            Ok(RaftOffer {
                capabilities: self.capabilities(node_id, addr).await?,
                layouts: None,
            })
        }
    }

    /// What `node_id` said in its latest handshake with this broker, in
    /// either direction, without reaching it.
    fn recorded_capabilities(&self, _node_id: &str) -> Option<PeerCapabilities> {
        None
    }

    /// The storage identity and incarnation `node_id` gave in its
    /// handshake, reaching it if need be. A peer that gave neither cannot be
    /// told apart from a wiped copy of itself.
    fn identity(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> impl std::future::Future<Output = std::result::Result<PeerIdentity, PeerError>> + Send
    {
        async { Ok(PeerIdentity::default()) }
    }

    /// [`Self::request`], with the identity of the connection the answer
    /// came over. A requester that cannot tell answers with
    /// [`Self::identity`].
    fn request_identified(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> impl std::future::Future<
        Output = std::result::Result<(InternalMessage, PeerIdentity), PeerError>,
    > + Send {
        async move {
            let answer = self.request(node_id, addr, message).await?;
            let identity = self.identity(node_id, addr).await?;
            Ok((answer, identity))
        }
    }
}

impl<T: PeerRequester + Send> PeerRequester for std::sync::Arc<T> {
    fn request(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> impl std::future::Future<Output = std::result::Result<InternalMessage, PeerError>> + Send
    {
        T::request(self, node_id, addr, message)
    }

    fn request_control(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> impl std::future::Future<Output = std::result::Result<InternalMessage, PeerError>> + Send
    {
        T::request_control(self, node_id, addr, message)
    }

    fn capabilities(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> impl std::future::Future<Output = std::result::Result<PeerCapabilities, PeerError>> + Send
    {
        T::capabilities(self, node_id, addr)
    }

    fn raft_offer(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> impl std::future::Future<Output = std::result::Result<RaftOffer, PeerError>> + Send {
        T::raft_offer(self, node_id, addr)
    }

    fn recorded_capabilities(&self, node_id: &str) -> Option<PeerCapabilities> {
        T::recorded_capabilities(self, node_id)
    }

    fn identity(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> impl std::future::Future<Output = std::result::Result<PeerIdentity, PeerError>> + Send
    {
        T::identity(self, node_id, addr)
    }

    fn request_identified(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> impl std::future::Future<
        Output = std::result::Result<(InternalMessage, PeerIdentity), PeerError>,
    > + Send {
        T::request_identified(self, node_id, addr, message)
    }
}

impl PeerRequester for PeerPool {
    async fn request(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> std::result::Result<InternalMessage, PeerError> {
        PeerPool::request(self, node_id, addr, message).await
    }

    async fn request_control(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> std::result::Result<InternalMessage, PeerError> {
        PeerPool::request_control(self, node_id, addr, message).await
    }

    async fn capabilities(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> std::result::Result<PeerCapabilities, PeerError> {
        PeerPool::capabilities(self, node_id, addr).await
    }

    async fn raft_offer(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> std::result::Result<RaftOffer, PeerError> {
        PeerPool::raft_offer(self, node_id, addr).await
    }

    fn recorded_capabilities(&self, node_id: &str) -> Option<PeerCapabilities> {
        self.known.get(node_id)
    }

    async fn identity(
        &self,
        node_id: &str,
        addr: SocketAddr,
    ) -> std::result::Result<PeerIdentity, PeerError> {
        PeerPool::identity(self, node_id, addr).await
    }

    async fn request_identified(
        &self,
        node_id: &str,
        addr: SocketAddr,
        message: InternalMessage,
    ) -> std::result::Result<(InternalMessage, PeerIdentity), PeerError> {
        PeerPool::request_identified(self, node_id, addr, message).await
    }
}

fn record<T>(started: Instant, result: &std::result::Result<T, PeerError>) {
    match result {
        Ok(_) => metrics::record_request(metrics::OUTCOME_OK, started.elapsed()),
        Err(err) => metrics::record_request(err.outcome(), started.elapsed()),
    }
}

/// Whether `message` is a Raft heartbeat, vote or other message a control
/// listener carries.
fn is_raft_control(message: &InternalMessage) -> bool {
    #[cfg(feature = "raft")]
    if let InternalMessage::Raft(call) = message {
        return crate::raft::for_control_listener(&call.body);
    }
    let _ = message;
    false
}

/// How long the pool waits for `message`'s answer under `config`.
pub fn request_timeout(config: &PeerTransportConfig, message: &InternalMessage) -> Duration {
    // A forward's answer comes after the owner's quorum wait, so it gets
    // longer than that wait; anything shorter turns a slow commit into an
    // indeterminate one.
    match LaneClass::of(message) {
        LaneClass::Forward => config.forward_timeout.max(config.request_timeout),
        _ => config.request_timeout,
    }
}

/// The capability a peer must have said it has before `message` goes to it.
pub fn required_capability(message: &InternalMessage) -> Option<PeerCapabilities> {
    message.required_capability()
}

#[cfg(test)]
thread_local! {
    /// Peer keys allocated on this thread: one per miss, none per hit.
    pub(crate) static KEY_ALLOCATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests;
