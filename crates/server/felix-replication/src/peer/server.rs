//! The inbound half of the internal transport: the listener peers connect to.
//!
//! Separate from the client-facing listener, and that separation is the point.
//! Three things keep the two roles apart, in the order a connection meets them:
//!
//! 1. **A separate port.** Startup refuses a configuration where the two share
//!    one (see [`super::config::PeerTransportConfig`]).
//! 2. **ALPN.** Both ends negotiate `felix-internal/1`; the client-facing
//!    endpoint negotiates none, so there is no protocol in common and TLS
//!    refuses the handshake. A client pointed at this port never reaches frame
//!    decoding, and never touches broker state.
//! 3. **A distinct magic.** A client frame fails to decode here rather than
//!    parsing into something plausible.
//!
//! None of that is peer *authentication*. That is mTLS, configured in `tls.rs`.
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use anyhow::{Context, Result};
use felix_storage::StorageId;
use felix_transport::{QuicConnection, QuicServer};
use felix_wire::internal::{
    ErrorCode, ForwardCacheError, ForwardPublishError, HelloOk, InternalMessage, PeerCapabilities,
    Pong, RaftAnswer, RaftControl, ReplicateError,
};
use futures::FutureExt;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::KnownCapabilities;
use super::codec::{Incoming, read_frame, write_frame};
use super::config::{INTERNAL_ALPN, PeerTransportConfig};
use super::metrics;
use super::tls;

/// Forwards one stream may have running at once. A requester's own in-flight
/// limit spread over its forward streams comes to about this, and it bounds
/// what one stream can make this broker hold.
const MAX_CONCURRENT_FORWARDS_PER_STREAM: usize = 256;

/// Raft messages one stream may have being answered at once. Past it a
/// message is refused, and Raft sends it again. A group's appends all come on
/// one stream, each up to its window.
const MAX_RAFT_PER_STREAM: usize = 1024 * super::RAFT_APPEND_WINDOW;

/// Handle handed to [`PeerRequestHandler::handle_from_answering`] so a handler
/// can send its reply as soon as a write commits and then finish post-answer
/// work (such as releasing an idle publish hold) inline on the same task.
pub struct PeerAnswer(PeerAnswerKind);

enum PeerAnswerKind {
    Stream {
        send: Arc<tokio::sync::Mutex<quinn::SendStream>>,
        caller: PeerCapabilities,
        answered: Arc<std::sync::atomic::AtomicBool>,
    },
    Callback(Box<dyn FnOnce(InternalMessage) + Send>),
}

impl PeerAnswer {
    fn stream(
        send: Arc<tokio::sync::Mutex<quinn::SendStream>>,
        caller: PeerCapabilities,
        answered: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self(PeerAnswerKind::Stream {
            send,
            caller,
            answered,
        })
    }

    /// Build an answer sink that delivers the response to a callback, for
    /// in-process callers and tests.
    pub fn callback(answer: impl FnOnce(InternalMessage) + Send + 'static) -> Self {
        Self(PeerAnswerKind::Callback(Box::new(answer)))
    }

    /// Send `response` to the caller.
    pub async fn send(self, response: InternalMessage) {
        match self.0 {
            PeerAnswerKind::Stream {
                send,
                caller,
                answered,
            } => {
                answered.store(true, std::sync::atomic::Ordering::Relaxed);
                let mut send = send.lock().await;
                match write_frame(&mut send, &for_caller(response, caller)).await {
                    Ok(()) => metrics::record_served(metrics::OUTCOME_OK),
                    Err(_) => metrics::record_served(metrics::OUTCOME_ERROR),
                }
            }
            PeerAnswerKind::Callback(callback) => callback(response),
        }
    }
}

/// What answers a peer's request.
///
/// The broker implements it with `BrokerPeerHandler` (#106). A listener built
/// without one answers every forward with `Unavailable`, which is the honest
/// answer: this broker can be reached, and cannot apply a forwarded write.
#[async_trait::async_trait]
pub trait PeerRequestHandler: Send + Sync + 'static {
    /// Answer one request. Must always produce a terminal response — the
    /// protocol has no "no answer" outcome, and a requester that gets none has
    /// to wait out its timeout.
    async fn handle(&self, request: InternalMessage) -> InternalMessage;

    /// Answer one request from `peer`, the node id it gave in its `Hello`,
    /// which offered `caller`. `peer` is `None` when the peer has not said
    /// who it is; `caller` is empty
    /// before the `Hello` and for a peer that predates the bits. Handlers
    /// that do not care who asked need not implement it.
    async fn handle_from(
        &self,
        peer: Option<Arc<str>>,
        caller: PeerCapabilities,
        request: InternalMessage,
    ) -> InternalMessage {
        let _ = (peer, caller);
        self.handle(request).await
    }

    /// [`Self::handle_from`], delivering the response through `answer` as soon
    /// as it is known so post-answer work (such as an idle fanout release) can
    /// run inline on this task instead of spawning a release task.
    async fn handle_from_answering(
        &self,
        peer: Option<Arc<str>>,
        caller: PeerCapabilities,
        request: InternalMessage,
        answer: PeerAnswer,
    ) {
        let response = self.handle_from(peer, caller, request).await;
        answer.send(response).await;
    }
}

/// What answers a peer's Raft messages: the broker's group runtime.
///
/// Given to [`PeerServer::with_raft`]. A listener without one does not offer
/// [`PeerCapabilities::RAFT`], so no peer sends it a Raft message.
#[async_trait::async_trait]
pub trait RaftHandler: Send + Sync + 'static {
    /// Answer one `Raft` frame's body with the body of its `RaftAnswer`.
    /// `from` is the node id the connection's `Hello` bound; a message that
    /// names another broker as its sender must be refused.
    async fn answer(&self, from: Option<Arc<str>>, body: bytes::Bytes) -> bytes::Bytes;

    /// Which messages must reach the handler in the order they were read:
    /// those with the same key. `None`, the default, for one that need not.
    fn order_key(&self, body: &bytes::Bytes) -> Option<u64> {
        let _ = body;
        None
    }

    /// [`Self::answer`] for a message with an [`Self::order_key`]. The
    /// handler waits for `turn` before the part that must go in order, and
    /// drops it after. By default it is dropped at once.
    async fn answer_in_turn(
        &self,
        from: Option<Arc<str>>,
        body: bytes::Bytes,
        turn: super::Turn,
    ) -> bytes::Bytes {
        drop(turn);
        self.answer(from, body).await
    }

    /// The Raft body layouts this handler reads and answers in, given to a
    /// caller that offers [`PeerCapabilities::RAFT_LAYOUTS`].
    fn layouts(&self) -> felix_wire::internal::RaftLayouts;
}

/// Answers every forwarded request with `Unavailable`.
///
/// The listener is useful before forwarding is wired: peers can establish
/// connections, negotiate, and observe a live broker, and they are told plainly
/// that it cannot serve rather than being left to time out.
pub struct UnavailableHandler;

#[async_trait::async_trait]
impl PeerRequestHandler for UnavailableHandler {
    async fn handle(&self, request: InternalMessage) -> InternalMessage {
        InternalMessage::ForwardPublishError(ForwardPublishError {
            correlation_id: request.correlation_id(),
            code: ErrorCode::Unavailable,
            detail: "this broker does not apply forwarded publishes yet".to_string(),
        })
    }
}

/// How many inbound connections are open, in total and per source address.
///
/// The accept loop had no bound at all: QUIC caps streams per connection and
/// the decoder caps a frame, but nothing capped connections, so one caller
/// could make this broker hold 64 MiB × 1024 streams × as many connections as
/// it opened (#504).
///
/// Per-source as well as total, because the total alone does not stop one peer
/// consuming the whole allowance — and a peer looping on a reconnect bug is
/// likelier than a hostile one, and starves the rest of the cluster just the
/// same.
#[derive(Debug, Default)]
struct Admitted {
    total: usize,
    /// Keyed by address and whether it is the control listener. Counted
    /// apart so a control connection never takes the place a source needs
    /// to redial its first connection, which its control path waits on.
    per_source: felix_common::random::HashMap<(std::net::IpAddr, bool), usize>,
}

/// Holds a connection's place in the count, and gives it back on drop.
///
/// A guard rather than a decrement at the end of `serve_connection`: that
/// function has several exits and a task can be cancelled between any of them,
/// and a count that leaks is a broker that stops accepting peers after an
/// uptime nobody can correlate with anything.
struct Admission {
    counts: Arc<parking_lot::Mutex<Admitted>>,
    source: (std::net::IpAddr, bool),
}

impl Drop for Admission {
    fn drop(&mut self) {
        let mut counts = self.counts.lock();
        counts.total = counts.total.saturating_sub(1);
        if let Some(count) = counts.per_source.get_mut(&self.source) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                // Or the map grows by one entry per address ever seen, which is
                // its own slow exhaustion.
                counts.per_source.remove(&self.source);
            }
        }
    }
}

impl Admitted {
    /// Take a place for `source`, or say which limit refused it.
    fn admit(
        counts: &Arc<parking_lot::Mutex<Self>>,
        source: (std::net::IpAddr, bool),
        max_total: usize,
        max_per_source: usize,
    ) -> Result<Admission, &'static str> {
        let mut guard = counts.lock();
        if guard.total >= max_total {
            return Err("total");
        }
        let for_source = guard.per_source.entry(source).or_insert(0);
        if *for_source >= max_per_source {
            return Err("per_source");
        }
        *for_source += 1;
        guard.total += 1;
        Ok(Admission {
            counts: Arc::clone(counts),
            source,
        })
    }
}

/// The broker-internal listener.
pub struct PeerServer {
    server: QuicServer,
    node_id: String,
    handler: Arc<dyn PeerRequestHandler>,
    max_inbound_connections: usize,
    max_inbound_per_source: usize,
    handler_timeout: std::time::Duration,
    served_forwards: Arc<Semaphore>,
    /// `Some` when peers must present a certificate, and the name a peer
    /// claims in `Hello` is held to it.
    tls: Option<Arc<tls::PeerTls>>,
    /// The runtime handlers run on. Stream pumps sit on the QUIC I/O runtime
    /// when one is enabled, which is a single thread shared with the
    /// endpoint's driver; an auth check or quorum wait there stalls every
    /// peer's socket I/O.
    app: tokio::runtime::Handle,
    /// What this broker offers peers, and where it notes what they offer.
    capabilities: PeerCapabilities,
    known: KnownCapabilities,
    /// This broker's storage identity, given to a caller that asks for it.
    identity: Option<StorageId>,
    /// This process's node incarnation, `None` until it registers.
    incarnation: Option<tokio::sync::watch::Receiver<Option<u64>>>,
    /// Cancelled once this broker serves clients. `None` serves from the start.
    serving: Option<CancellationToken>,
    raft: Option<Arc<dyn RaftHandler>>,
    /// Where the listener bound, and its QUIC settings, for a second one.
    bind: std::net::SocketAddr,
    quic: felix_transport::TransportConfig,
    /// [`super::PeerTransportConfig::hybrid_key_exchange_only`], for the
    /// control listener.
    hybrid_only: bool,
    control: Option<ControlListener>,
}

/// A second listener for Raft heartbeats and votes, with its endpoint and
/// handlers on a runtime of their own. Appends and forwards keep to the
/// first, beside the groups they feed, so moving these costs a write
/// nothing; a broker runtime kept busy by stream groups would otherwise
/// hold up the heartbeats a lease read waits on (#3808).
struct ControlListener {
    server: QuicServer,
    runtime: tokio::runtime::Handle,
}

impl PeerServer {
    /// Bind the internal listener without peer authentication: encrypted, and
    /// anything that can reach the port is a peer. See [`Self::bind_with_tls`],
    /// including which runtime it must be called from.
    pub fn bind(
        node_id: String,
        config: &PeerTransportConfig,
        handler: Arc<dyn PeerRequestHandler>,
    ) -> Result<Self> {
        Self::bind_with_tls(node_id, config, handler, None)
    }

    /// Bind the internal listener, requiring every peer to present a
    /// certificate from the configured CA when `tls` is set.
    ///
    /// Must be called from the runtime request handlers should run on.
    pub fn bind_with_tls(
        node_id: String,
        config: &PeerTransportConfig,
        handler: Arc<dyn PeerRequestHandler>,
        tls: Option<Arc<tls::PeerTls>>,
    ) -> Result<Self> {
        let app = tokio::runtime::Handle::try_current()
            .context("the internal listener must be bound from inside a tokio runtime")?;
        let quic = config.quic_transport();
        let server = QuicServer::bind(
            config.bind,
            tls::server_config(tls.as_deref(), config.hybrid_key_exchange_only)?,
            quic.clone(),
        )
        .context("bind internal QUIC listener")?;
        Ok(Self {
            server,
            node_id,
            handler,
            max_inbound_connections: config.max_inbound_connections,
            max_inbound_per_source: config.max_inbound_per_source,
            handler_timeout: config.request_timeout,
            served_forwards: Arc::new(Semaphore::new(config.max_served_forwards.max(1))),
            tls,
            app,
            capabilities: config.capabilities(),
            known: KnownCapabilities::default(),
            identity: None,
            incarnation: None,
            serving: None,
            raft: None,
            bind: config.bind,
            quic,
            hybrid_only: config.hybrid_key_exchange_only,
            control: None,
        })
    }

    /// Bind a second listener, on the same address and any free port, whose
    /// endpoint and handlers run on `runtime`, and tell callers that offer
    /// [`PeerCapabilities::RAFT_CONTROL_PORT`] its port. It serves what the
    /// first does, to the same peers; the pool sends it only cache groups'
    /// Raft heartbeats, votes and read indexes.
    pub fn with_control_listener(mut self, runtime: tokio::runtime::Handle) -> Result<Self> {
        // Its drivers and pumps stay on `runtime`, also with the QUIC I/O
        // runtime pool on, where it would share a client listener's thread
        // and take a place the pool was not sized for.
        let _on = runtime.enter();
        let server = QuicServer::bind_on_current_runtime(
            std::net::SocketAddr::new(self.bind.ip(), 0),
            tls::server_config(self.tls.as_deref(), self.hybrid_only)?,
            self.quic.clone(),
        )
        .context("bind internal Raft control listener")?;
        self.control = Some(ControlListener { server, runtime });
        Ok(self)
    }

    /// The control listener's address, when there is one.
    pub fn control_addr(&self) -> Option<Result<std::net::SocketAddr>> {
        self.control
            .as_ref()
            .map(|control| control.server.local_addr())
    }

    /// Note what each inbound peer offers in `known`, which the broker's
    /// [`super::PeerPool`] also fills from the handshakes it makes.
    pub fn with_known_capabilities(mut self, known: KnownCapabilities) -> Self {
        self.known = known;
        self
    }

    /// Answer a handshake that offers [`PeerCapabilities::STORAGE_IDENTITY`]
    /// with `identity`. Without it the bit is never answered.
    pub fn with_storage_identity(mut self, identity: StorageId) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Answer a handshake that offers [`PeerCapabilities::NODE_INCARNATION`]
    /// with the incarnation `incarnation` holds, and close each connection so
    /// answered once it changes. Without it the bit is never answered.
    ///
    /// The close is what keeps a caller's view current: it learned the
    /// incarnation once, at the handshake, and dials again to learn the new
    /// one.
    pub fn with_node_incarnation(
        mut self,
        incarnation: tokio::sync::watch::Receiver<Option<u64>>,
    ) -> Self {
        self.incarnation = Some(incarnation);
        self
    }

    /// Refuse pings until `serving` is cancelled, so a broker that cannot serve
    /// clients yet reads as down to the followers that watch it. A follower
    /// stands for a shard only while it suspects the leader, and a restarted
    /// leader that answered pings before it could serve would hold its shards
    /// with nobody serving them.
    pub fn with_serving(mut self, serving: CancellationToken) -> Self {
        self.serving = Some(serving);
        self
    }

    /// Answer peers' Raft messages with `raft`, and offer
    /// [`PeerCapabilities::RAFT`] so they send them, with
    /// [`PeerCapabilities::RAFT_BEATS`] for heartbeats sent together and
    /// [`PeerCapabilities::RAFT_BASE_PULL`] for a re-formed stream's base,
    /// and [`PeerCapabilities::RAFT_READ_POINT`] for followers' reads. A
    /// caller that offers [`PeerCapabilities::RAFT_LAYOUTS`] is told the
    /// layouts `raft` reads.
    pub fn with_raft(mut self, raft: Arc<dyn RaftHandler>) -> Self {
        self.capabilities = self
            .capabilities
            .union(PeerCapabilities::RAFT)
            .union(PeerCapabilities::RAFT_BEATS)
            .union(PeerCapabilities::RAFT_BASE_PULL)
            .union(PeerCapabilities::RAFT_READ_POINT);
        self.raft = Some(raft);
        self
    }

    pub fn local_addr(&self) -> Result<std::net::SocketAddr> {
        self.server.local_addr()
    }

    /// Accept peer connections until cancelled.
    pub async fn serve(self, shutdown: CancellationToken) {
        let raft_control = self
            .control
            .as_ref()
            .and_then(|control| control.server.local_addr().ok())
            .zip(self.server.local_addr().ok())
            .map(|(control, listener)| RaftControl {
                listener: listener.port(),
                port: control.port(),
            });
        let listening = Listening {
            node_id: self.node_id,
            handler: self.handler,
            max_inbound_connections: self.max_inbound_connections,
            max_inbound_per_source: self.max_inbound_per_source,
            tls: self.tls,
            offered: Offered {
                capabilities: self.capabilities,
                known: self.known,
                identity: self.identity,
                incarnation: self.incarnation,
                serving: self.serving,
                handler_timeout: self.handler_timeout,
                served_forwards: self.served_forwards,
                raft: self.raft,
                raft_control,
            },
        };
        // One total across both listeners. Each counts its own per source
        // (see `Admitted`), so a caller holds at most one control
        // connection beside its first ones in the normal course.
        let counts: Arc<parking_lot::Mutex<Admitted>> = Arc::default();
        let control = self.control.map(|control| {
            let accepting = accept(
                control.server,
                listening.clone(),
                (Arc::clone(&counts), true),
                control.runtime.clone(),
                shutdown.clone(),
            );
            control.runtime.spawn(accepting)
        });
        accept(self.server, listening, (counts, false), self.app, shutdown).await;
        if let Some(control) = control {
            let _ = control.await;
        }
    }
}

/// What both listeners serve with.
#[derive(Clone)]
struct Listening {
    node_id: String,
    handler: Arc<dyn PeerRequestHandler>,
    max_inbound_connections: usize,
    max_inbound_per_source: usize,
    tls: Option<Arc<tls::PeerTls>>,
    offered: Offered,
}

/// Accept connections on `server` until cancelled, with handlers on `app`.
async fn accept(
    server: QuicServer,
    listening: Listening,
    (counts, control): (Arc<parking_lot::Mutex<Admitted>>, bool),
    app: tokio::runtime::Handle,
    shutdown: CancellationToken,
) {
    loop {
        let connection = tokio::select! {
            _ = shutdown.cancelled() => break,
            accepted = server.accept() => match accepted {
                Ok(connection) => connection,
                Err(err) => {
                    // An accept failure is per-connection; the endpoint is
                    // still bound, so stopping the loop would silently take
                    // this broker out of the cluster.
                    tracing::debug!(error = %err, "internal accept failed");
                    metrics::record_inbound_rejected("handshake");
                    continue;
                }
            },
        };

        // Admission before anything else is spawned for it. A connection
        // refused here has cost one handshake; one accepted can cost a
        // thousand streams of buffered frames, and the point is to decide
        // before that.
        //
        // Refused rather than queued: a peer told no can back off, where
        // one left waiting cannot tell a busy broker from a stuck one.
        let source = (connection.info().peer_addr.ip(), control);
        let admission = match Admitted::admit(
            &counts,
            source,
            listening.max_inbound_connections,
            listening.max_inbound_per_source,
        ) {
            Ok(admission) => admission,
            Err(limit) => {
                tracing::warn!(
                    peer = %connection.info().peer_addr,
                    limit,
                    "refusing an internal connection: at the inbound limit",
                );
                metrics::record_inbound_rejected(limit);
                connection.close(
                    CONNECTION_LIMIT_CLOSE_CODE.into(),
                    b"internal connection limit reached",
                );
                continue;
            }
        };

        // A backstop, not the enforcement: TLS has already refused any
        // connection that did not negotiate the internal ALPN, so this only
        // fires if that ever stops being true.
        if connection.negotiated_protocol().as_deref() != Some(INTERNAL_ALPN) {
            tracing::warn!(
                peer = %connection.info().peer_addr,
                "refusing connection on the internal listener: not an internal peer",
            );
            metrics::record_inbound_rejected("alpn");
            connection.close(
                NOT_INTERNAL_CLOSE_CODE.into(),
                b"internal listener requires felix-internal/1",
            );
            continue;
        }

        // Close this connection when the broker shuts down, from a task of
        // its own. Cancellation alone is not enough: a handler already
        // running is not interruptible, so a peer would otherwise wait out
        // its request timeout to learn this broker had gone.
        let closer = connection.clone();
        let closing = shutdown.clone();
        connection.spawn_pump(async move {
            closing.cancelled().await;
            closer.close(NO_ERROR_CLOSE_CODE.into(), b"broker shutting down");
        });

        let node_id = listening.node_id.clone();
        let handler = Arc::clone(&listening.handler);
        let shutdown = shutdown.clone();
        let served = connection.clone();
        let tls = listening.tls.clone();
        let app = app.clone();
        let offered = listening.offered.clone();
        connection.spawn_pump(async move {
            // The guard lives as long as the connection is served, and
            // gives its place back however that ends.
            let _admission = admission;
            serve_connection(served, node_id, handler, tls, offered, app, shutdown).await;
        });
    }
}

/// What this broker offers in the handshake, and where it notes what the
/// peer offered.
#[derive(Clone)]
struct Offered {
    capabilities: PeerCapabilities,
    known: KnownCapabilities,
    identity: Option<StorageId>,
    incarnation: Option<tokio::sync::watch::Receiver<Option<u64>>>,
    serving: Option<CancellationToken>,
    /// How long a request answered in turn may hold its stream: the
    /// requester's own timeout, after which no one is waiting for the answer.
    handler_timeout: std::time::Duration,
    /// Forwards being served across every connection.
    served_forwards: Arc<Semaphore>,
    raft: Option<Arc<dyn RaftHandler>>,
    /// The control listener, told to a caller that asks for it.
    raft_control: Option<RaftControl>,
}

// The application close codes of an internal connection. A peer reads the
// code, not the reason text, so a code keeps its meaning once shipped.

/// A close that is no fault of the peer: this broker is shutting down, or
/// the dialer is done with the connection.
pub(crate) const NO_ERROR_CLOSE_CODE: u32 = 0;

/// The connection did not negotiate the internal ALPN.
pub(crate) const NOT_INTERNAL_CLOSE_CODE: u32 = 1;

/// The listener is at its inbound connection limit, overall or for the
/// peer's source address.
pub(crate) const CONNECTION_LIMIT_CLOSE_CODE: u32 = 2;

/// The peer's `Hello` named a node its certificate does not, or another
/// node than the one the connection is already bound to.
pub(crate) const PEER_IDENTITY_CLOSE_CODE: u32 = 3;

/// This broker registered a new incarnation, which the caller learns by
/// dialling again.
pub(crate) const INCARNATION_CHANGED_CLOSE_CODE: u32 = 4;

/// A peer's certificate passed its `notAfter`, sent by whichever side
/// noticed. The dialer reconnects with a renewed one.
pub(crate) const CERT_EXPIRED_CLOSE_CODE: u32 = 5;

/// The peer sent a request before its `Hello` was accepted.
pub(crate) const HELLO_REQUIRED_CLOSE_CODE: u32 = 6;

/// The connection did not say `Hello` in time.
pub(crate) const HELLO_TIMEOUT_CLOSE_CODE: u32 = 7;

/// How long a connection may stay open without a `Hello`. A dialer greets
/// first, so a peer that holds a certificate and stays silent is holding a
/// connection slot for nothing.
#[cfg(not(test))]
pub(crate) const HELLO_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);
#[cfg(test)]
pub(crate) const HELLO_DEADLINE: std::time::Duration = std::time::Duration::from_millis(500);

/// How far before its certificate's `notAfter` a peer connection may close.
/// Brokers whose certificates were issued together would otherwise all drop
/// their links in the same instant. Closing early is safe; late is not.
pub(crate) const CERT_CLOSE_SPREAD: std::time::Duration = std::time::Duration::from_secs(30);

/// Serve every stream a peer opens on one connection.
async fn serve_connection(
    connection: QuicConnection,
    node_id: String,
    handler: Arc<dyn PeerRequestHandler>,
    tls: Option<Arc<tls::PeerTls>>,
    offered: Offered,
    app: tokio::runtime::Handle,
    shutdown: CancellationToken,
) {
    // Read once: the chain does not change for the life of a connection.
    let peer_certs = tls.as_ref().and_then(|_| connection.peer_certificates());
    // Who the peer's `Hello` proved it is, for every stream it opens. Set
    // once; every other request is refused until it is.
    let identity: Arc<parking_lot::Mutex<Option<Arc<str>>>> = Arc::default();
    // Whether the peer replaces a stream it gets no answer on, from its
    // `Hello`. Until it says so, a stream is never dropped under it.
    let renews = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // What the peer offered in its `Hello`, which shapes its answers.
    let caller = Arc::new(std::sync::atomic::AtomicU64::new(0));
    // The handshake checked the peer's certificate once; the connection must
    // not outlive it. A leaf that does not parse has no known end: close at
    // once.
    let cert_expiry = tls
        .as_ref()
        .zip(peer_certs.as_deref())
        .and_then(|(tls, chain)| {
            tls.chain_expiry(felix_common::tls::Presenter::Client)
                .close_at(chain, CERT_CLOSE_SPREAD)
        });
    let cert_expired = felix_common::clock::sleep_until_unix_or_never(cert_expiry);
    tokio::pin!(cert_expired);
    let hello_missing = {
        let identity = Arc::clone(&identity);
        async move {
            tokio::time::sleep(HELLO_DEADLINE).await;
            if identity.lock().is_some() {
                std::future::pending::<()>().await;
            }
        }
    };
    tokio::pin!(hello_missing);
    loop {
        let stream = tokio::select! {
            _ = shutdown.cancelled() => break,
            () = &mut cert_expired => {
                tracing::info!(node = %node_id, "closing an internal connection: the peer's certificate expired");
                connection.close(CERT_EXPIRED_CLOSE_CODE.into(), b"peer certificate expired");
                break;
            }
            () = &mut hello_missing => {
                tracing::warn!(node = %node_id, "closing an internal connection: no Hello within the deadline");
                connection.close(HELLO_TIMEOUT_CLOSE_CODE.into(), b"no Hello");
                break;
            }
            accepted = connection.accept_bi() => match accepted {
                Ok(stream) => stream,
                // The peer closed, or the connection dropped. Either way this
                // connection is finished; the accept loop keeps running.
                Err(_) => break,
            },
        };

        let node_id = node_id.clone();
        let handler = Arc::clone(&handler);
        let shutdown = shutdown.clone();
        let tls = tls.clone();
        let peer_certs = peer_certs.clone();
        let stream_connection = connection.clone();
        let app = app.clone();
        let offered = offered.clone();
        let identity = Arc::clone(&identity);
        let renews = Arc::clone(&renews);
        let caller = Arc::clone(&caller);
        connection.spawn_pump(async move {
            let connection = stream_connection;
            let (send, mut recv) = stream;
            // Shared with the forwards answered out of order below. One
            // `write_frame` per lock, so frames never interleave.
            let send = Arc::new(tokio::sync::Mutex::new(send));
            let forwards = Arc::new(Semaphore::new(MAX_CONCURRENT_FORWARDS_PER_STREAM));
            let rafts = Arc::new(Semaphore::new(MAX_RAFT_PER_STREAM));
            let order = Arc::new(super::order::Order::default());
            loop {
                let request = tokio::select! {
                    _ = shutdown.cancelled() => break,
                    frame = read_frame(&mut recv) => match frame {
                        Ok(Incoming::Message(request)) => request,
                        // A kind from a later build. The body has been read, so
                        // the stream is still on a frame boundary — refuse this
                        // one and carry on, rather than dropping a lane every
                        // other in-flight request is sharing. This is what makes
                        // "add a kind" an additive change rather than a cutover.
                        Ok(Incoming::UnknownKind { kind, correlation_id }) => {
                            // A retired kind was a request that needed a
                            // `Hello` first, and still ends the connection
                            // without one.
                            if felix_wire::internal::retired_kind(kind).is_some()
                                && identity.lock().is_none()
                            {
                                refuse_before_hello(kind, correlation_id, &send, &connection).await;
                                return;
                            }
                            tracing::debug!(kind, "refusing a frame kind this broker does not know");
                            metrics::record_served(metrics::OUTCOME_UNSUPPORTED);
                            let refusal = unknown_kind_refusal(kind, correlation_id);
                            if write_frame(&mut *send.lock().await, &refusal).await.is_err() {
                                break;
                            }
                            continue;
                        }
                        Ok(Incoming::Eof) => break,
                        Err(err) => {
                            // Not a frame of ours at all — wrong magic, a
                            // version this build does not speak, or a body that
                            // stopped short. The bytes are not laid out the way
                            // this assumes, so there is no boundary to skip to.
                            tracing::debug!(error = %err, "internal stream ended");
                            metrics::record_served(metrics::OUTCOME_ERROR);
                            break;
                        }
                    },
                };

                // The one place a request meets the connection's identity. The
                // handshake proved only that the peer holds a certificate from
                // the CA; until a `Hello` binds it to the node id that
                // certificate names, nothing else is served. The dialer always
                // greets first, so a peer that does not is not one of ours.
                let bound = identity.lock().clone();
                let from = match &request {
                    InternalMessage::Hello(_) => None,
                    request => match bound {
                        Some(from) => Some(from),
                        None => {
                            refuse_before_hello(
                                request.kind() as u16,
                                request.correlation_id(),
                                &send,
                                &connection,
                            )
                            .await;
                            return;
                        }
                    },
                };
                // Read per request: the `Hello` that sets it comes first.
                let offered_by = PeerCapabilities::from_bits(
                    caller.load(std::sync::atomic::Ordering::Relaxed),
                );
                let response = match request {
                    // Answered here rather than by the handler: identity is the
                    // transport's to assert, and it must work before the broker
                    // is able to serve anything.
                    InternalMessage::Hello(hello) => {
                        // The handshake proved the peer holds a certificate
                        // from the CA; this proves it is the broker it says it
                        // is. A refusal closes the connection: a peer that
                        // claims a name its certificate does not carry is not
                        // a peer that gets to try again on the next stream.
                        if let Some(tls) = &tls
                            && let Err(detail) =
                                tls.verify_identity(peer_certs.as_deref(), &hello.node_id)
                        {
                            tracing::warn!(
                                claimed = %hello.node_id,
                                peer = %connection.info().peer_addr,
                                %detail,
                                "refusing an internal peer: its certificate does not match \
                                 the identity it claims",
                            );
                            metrics::record_inbound_rejected("identity");
                            let refusal =
                                InternalMessage::ForwardPublishError(ForwardPublishError {
                                    correlation_id: hello.correlation_id,
                                    code: ErrorCode::Unauthorized,
                                    detail,
                                });
                            let mut send = send.lock().await;
                            let _ = write_frame(&mut send, &refusal).await;
                            let _ = send.finish();
                            connection.close(
                                PEER_IDENTITY_CLOSE_CODE.into(),
                                b"peer identity does not match its certificate",
                            );
                            return;
                        }
                        // Bound once. A certificate may name more than one
                        // node, and a connection that could switch between
                        // them would carry one node's state under another's.
                        let rebound = {
                            let mut bound = identity.lock();
                            match bound.as_deref() {
                                Some(was) if was != hello.node_id => Some(was.to_owned()),
                                Some(_) => None,
                                None => {
                                    *bound = Some(Arc::from(hello.node_id.as_str()));
                                    None
                                }
                            }
                        };
                        if let Some(was) = rebound {
                            tracing::warn!(
                                was = %was,
                                claimed = %hello.node_id,
                                peer = %connection.info().peer_addr,
                                "refusing an internal peer: it greeted again as another node",
                            );
                            metrics::record_inbound_rejected("identity");
                            let refusal =
                                InternalMessage::ForwardPublishError(ForwardPublishError {
                                    correlation_id: hello.correlation_id,
                                    code: ErrorCode::Unauthorized,
                                    detail: format!("this connection is already {was}"),
                                });
                            let mut send = send.lock().await;
                            let _ = write_frame(&mut send, &refusal).await;
                            let _ = send.finish();
                            connection.close(PEER_IDENTITY_CLOSE_CODE.into(), b"peer identity changed");
                            return;
                        }
                        tracing::debug!(peer = %hello.node_id, "internal peer connected");
                        renews.store(
                            hello
                                .capabilities
                                .is_some_and(|c| c.contains(PeerCapabilities::LANE_RENEWAL)),
                            std::sync::atomic::Ordering::Relaxed,
                        );
                        caller.store(
                            hello.capabilities.unwrap_or(PeerCapabilities::NONE).bits(),
                            std::sync::atomic::Ordering::Relaxed,
                        );
                        // A plain `Hello` is a peer that predates the bits, so
                        // it can do none of it, and is answered as it expects.
                        offered.known.record(
                            &hello.node_id,
                            hello.capabilities.unwrap_or(PeerCapabilities::NONE),
                        );
                        // Only to a caller that offered the bit, so an older
                        // one reads the answer it always has.
                        let asked = |bit| hello.capabilities.is_some_and(|c| c.contains(bit));
                        let identity = offered
                            .identity
                            .filter(|_| asked(PeerCapabilities::STORAGE_IDENTITY));
                        let incarnation = offered
                            .incarnation
                            .clone()
                            .filter(|_| asked(PeerCapabilities::NODE_INCARNATION));
                        let raft_layouts = offered
                            .raft
                            .as_ref()
                            .map(|raft| raft.layouts())
                            .filter(|_| asked(PeerCapabilities::RAFT_LAYOUTS));
                        let raft_control = offered
                            .raft_control
                            .filter(|_| asked(PeerCapabilities::RAFT_CONTROL_PORT));
                        let mut answered = offered.capabilities;
                        if raft_control.is_some() {
                            answered = answered.union(PeerCapabilities::RAFT_CONTROL_PORT);
                        }
                        if identity.is_some() {
                            answered = answered.union(PeerCapabilities::STORAGE_IDENTITY);
                        }
                        if raft_layouts.is_some() {
                            answered = answered.union(PeerCapabilities::RAFT_LAYOUTS);
                        }
                        let mut at = None;
                        if let Some(mut watch) = incarnation {
                            answered = answered.union(PeerCapabilities::NODE_INCARNATION);
                            let current = *watch.borrow_and_update();
                            at = current;
                            // The caller keeps what it was told for the life
                            // of the connection, so a new registration has to
                            // end the connection for the caller to learn it in
                            // bounded time. Forwarded publishes on it go too;
                            // a broker registers only at startup or once it
                            // was marked down, when it is not leading.
                            let closer = connection.clone();
                            connection.spawn_pump(async move {
                                tokio::select! {
                                    _ = closer.closed() => {}
                                    changed = watch.wait_for(|now| *now != current) => {
                                        if changed.is_ok() {
                                            closer.close(INCARNATION_CHANGED_CLOSE_CODE.into(), b"node incarnation changed");
                                        }
                                    }
                                }
                            });
                        }
                        InternalMessage::HelloOk(HelloOk {
                            correlation_id: hello.correlation_id,
                            node_id: node_id.clone(),
                            capabilities: hello.capabilities.map(|_| answered),
                            identity: identity.map(|id| id.to_bytes()),
                            incarnation: at,
                            raft_layouts,
                            raft_control,
                        })
                    }
                    // A kind that needs a capability this broker never offered
                    // (ELECTION, today) is refused as a build that predates it
                    // would, not decoded and acted on.
                    request
                        if request
                            .required_capability()
                            .is_some_and(|needed| !offered.capabilities.contains(needed)) =>
                    {
                        metrics::record_served(metrics::OUTCOME_UNSUPPORTED);
                        let refusal = InternalMessage::ForwardPublishError(ForwardPublishError {
                            correlation_id: request.correlation_id(),
                            code: ErrorCode::UnsupportedKind,
                            detail: "this broker does not offer the capability this kind needs"
                                .to_string(),
                        });
                        if write_frame(&mut *send.lock().await, &refusal).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    // Answered by the serving runtime, not the pump, so a
                    // broker whose runtime is stuck reads as unreachable. Out
                    // of order and without a permit, so a ping never waits
                    // behind a slow request: that would read as a dead leader.
                    InternalMessage::Ping(ping) => {
                        let send = Arc::clone(&send);
                        // Anything but a `Pong` is silence to a pinger, an
                        // older one included.
                        let serving = offered
                            .serving
                            .as_ref()
                            .is_none_or(CancellationToken::is_cancelled);
                        app.spawn(async move {
                            let pong = if serving {
                                InternalMessage::Pong(Pong {
                                    correlation_id: ping.correlation_id,
                                })
                            } else {
                                InternalMessage::ForwardPublishError(ForwardPublishError {
                                    correlation_id: ping.correlation_id,
                                    code: ErrorCode::Unavailable,
                                    detail: "this broker is not serving yet".to_string(),
                                })
                            };
                            answer_out_of_order(&send, offered_by, async { pong }).await;
                        });
                        continue;
                    }
                    // Raft messages are answered as they finish. openraft
                    // matches each answer to its own call and never relies
                    // on a stream's order, and an append can wait out an
                    // fsync that a vote or heartbeat behind it should not.
                    InternalMessage::Raft(call) => {
                        let (Some(raft), Ok(running)) =
                            (offered.raft.clone(), Arc::clone(&rafts).try_acquire_owned())
                        else {
                            metrics::record_served(metrics::OUTCOME_REFUSED);
                            let refusal = InternalMessage::ReplicateError(ReplicateError {
                                correlation_id: call.correlation_id,
                                code: ErrorCode::Overload,
                                expected_offset: 0,
                                detail: "this broker is answering as many Raft messages as it allows"
                                    .to_string(),
                                reason: None,
                            });
                            let send = Arc::clone(&send);
                            app.spawn(async move {
                                answer_out_of_order(&send, offered_by, async { refusal }).await;
                            });
                            continue;
                        };
                        // Bounded by the sender's own deadline: past it the
                        // sender has given up, and a member stuck on storage
                        // would otherwise hold the permit for good. The
                        // refusal clears the sender's waiter.
                        let deadline = super::raft_deadline(&call.body);
                        // Taken here, in the order the stream is read: the
                        // handler's task may start after a later one's.
                        let turn = raft.order_key(&call.body).map(|key| order.take(key));
                        let send = Arc::clone(&send);
                        app.spawn(async move {
                            let _running = running;
                            let correlation_id = call.correlation_id;
                            answer_out_of_order(&send, offered_by, async move {
                                let answer = async {
                                    match turn {
                                        Some(turn) => raft.answer_in_turn(from, call.body, turn).await,
                                        None => raft.answer(from, call.body).await,
                                    }
                                };
                                match tokio::time::timeout(deadline, answer).await {
                                    Ok(body) => InternalMessage::RaftAnswer(RaftAnswer {
                                        correlation_id,
                                        body,
                                    }),
                                    Err(_) => InternalMessage::ReplicateError(ReplicateError {
                                        correlation_id,
                                        code: ErrorCode::Unavailable,
                                        expected_offset: 0,
                                        detail: "the Raft message was not answered in time"
                                            .to_string(),
                                        reason: None,
                                    }),
                                }
                            })
                            .await;
                        });
                        continue;
                    }
                    // A forward can sit out a whole quorum wait, and that wait
                    // may need replication a peer has queued behind it on this
                    // stream (#1458). So forwards are answered as they finish,
                    // matched by correlation id, and the stream reads on.
                    // Requesters never relied on a stream's order: the ingress
                    // holds a shard's next forward until this one is answered.
                    request @ (InternalMessage::ForwardPublish(_)
                    | InternalMessage::ForwardCacheOp(_)
                    | InternalMessage::LeaseForwardCacheOp(_)
                    | InternalMessage::ClientCertified(_)) => {
                        // Refused rather than queued: waiting would stall the
                        // stream, and an older requester puts replication on
                        // it too. Nothing was applied, so the forwarder may
                        // retry.
                        let permits = Arc::clone(&forwards)
                            .try_acquire_owned()
                            .ok()
                            .zip(Arc::clone(&offered.served_forwards).try_acquire_owned().ok());
                        let Some(permit) = permits else {
                            metrics::record_served(metrics::OUTCOME_REFUSED);
                            let refusal = overloaded(&request);
                            if write_frame(&mut *send.lock().await, &refusal).await.is_err() {
                                break;
                            }
                            continue;
                        };
                        let handler = Arc::clone(&handler);
                        let peer = identity.lock().clone();
                        let send = Arc::clone(&send);
                        app.spawn(async move {
                            let _permit = permit;
                            let answered = Arc::new(std::sync::atomic::AtomicBool::new(false));
                            let answer = PeerAnswer::stream(
                                Arc::clone(&send),
                                offered_by,
                                Arc::clone(&answered),
                            );
                            let ran = AssertUnwindSafe(
                                handler.handle_from_answering(peer, offered_by, request, answer),
                            )
                            .catch_unwind()
                            .await;
                            if ran.is_err() && !answered.load(std::sync::atomic::Ordering::Relaxed) {
                                tracing::warn!("internal request handler panicked");
                                metrics::record_served(metrics::OUTCOME_ERROR);
                                let _ = send.lock().await.finish();
                            }
                        });
                        continue;
                    }
                    // Off the pump's runtime; the pump only waits. Everything
                    // else on a stream is answered one request at a time.
                    request => {
                        let handler = Arc::clone(&handler);
                        let peer = identity.lock().clone();
                        let handling =
                            app.spawn(async move { handler.handle_from(peer, offered_by, request).await });
                        let bound = handler_bound(&renews, &offered);
                        let handled = tokio::time::timeout(bound, handling).await.ok();
                        match handled.and_then(|joined| joined.ok()).ok_or(()) {
                            Ok(response) => for_caller(
                                response,
                                PeerCapabilities::from_bits(
                                    caller.load(std::sync::atomic::Ordering::Relaxed),
                                ),
                            ),
                            // A handler that panicked may have applied the
                            // write, so no answer here is safe to retry on.
                            // Drop the stream, as the panic did when it ran
                            // inline.
                            Err(()) => {
                                // Past the requester's own timeout it has given
                                // up, and every request behind this one on the
                                // stream would wait too. Drop the stream and let
                                // the handler finish on its own; the requester
                                // opens another.
                                tracing::warn!(
                                    timeout = ?offered.handler_timeout,
                                    "internal request handler failed or overran; dropping its stream",
                                );
                                metrics::record_served(metrics::OUTCOME_ERROR);
                                break;
                            }
                        }
                    }
                };

                if write_frame(&mut *send.lock().await, &response).await.is_err() {
                    metrics::record_served(metrics::OUTCOME_ERROR);
                    break;
                }
                metrics::record_served(metrics::OUTCOME_OK);
            }
            // Let the requests still running answer before the stream ends.
            tokio::select! {
                _ = shutdown.cancelled() => {}
                _ = async {
                    tokio::join!(
                        forwards.acquire_many(MAX_CONCURRENT_FORWARDS_PER_STREAM as u32),
                        rafts.acquire_many(MAX_RAFT_PER_STREAM as u32),
                    )
                } => {}
            }
            let _ = send.lock().await.finish();
        });
    }
}

/// Refuse a request that came before the peer's `Hello`, and end the
/// connection.
async fn refuse_before_hello(
    kind: u16,
    correlation_id: u64,
    send: &tokio::sync::Mutex<quinn::SendStream>,
    connection: &QuicConnection,
) {
    tracing::warn!(
        kind,
        peer = %connection.info().peer_addr,
        "refusing an internal peer: it sent a request before its Hello",
    );
    metrics::record_inbound_rejected("no_hello");
    let refusal = InternalMessage::ForwardPublishError(ForwardPublishError {
        correlation_id,
        code: ErrorCode::Unauthorized,
        detail: "a peer must say Hello before anything else".to_string(),
    });
    let mut send = send.lock().await;
    let _ = write_frame(&mut send, &refusal).await;
    let _ = send.finish();
    connection.close(HELLO_REQUIRED_CLOSE_CODE.into(), b"request before Hello");
}

/// The answer to a frame whose kind this build does not decode. A retired
/// kind gets the answer the broker gave it before it was retired, so a peer
/// that still sends one sees no change.
pub(crate) fn unknown_kind_refusal(kind: u16, correlation_id: u64) -> InternalMessage {
    match felix_wire::internal::retired_kind(kind) {
        Some(retired) => retired.refuse(correlation_id),
        None => InternalMessage::ForwardPublishError(ForwardPublishError {
            correlation_id,
            code: ErrorCode::UnsupportedKind,
            detail: format!("this broker does not know frame kind {kind}"),
        }),
    }
}

/// `response` as a caller that offered `caller` reads it: a refusal to one
/// that did not offer [`PeerCapabilities::REFUSAL_REASONS`] goes without its
/// reason, a body such a caller would not decode.
pub fn for_caller(response: InternalMessage, caller: PeerCapabilities) -> InternalMessage {
    match response {
        InternalMessage::ReplicateError(err)
            if err.reason.is_some() && !caller.contains(PeerCapabilities::REFUSAL_REASONS) =>
        {
            InternalMessage::ReplicateError(felix_wire::internal::ReplicateError {
                reason: None,
                ..err
            })
        }
        response => response,
    }
}

/// Write the answer to a request handed off so its stream could read on,
/// shaped for a caller that offered `caller` ([`for_caller`]).
///
/// A handler that panicked may have applied the write, so the stream is ended
/// rather than answered, as a panic in a request answered in turn ends it.
async fn answer_out_of_order(
    send: &tokio::sync::Mutex<quinn::SendStream>,
    caller: PeerCapabilities,
    answering: impl std::future::Future<Output = InternalMessage>,
) {
    let answered = AssertUnwindSafe(answering).catch_unwind().await;
    let mut send = send.lock().await;
    let Ok(response) = answered else {
        tracing::warn!("internal request handler panicked");
        metrics::record_served(metrics::OUTCOME_ERROR);
        let _ = send.finish();
        return;
    };
    match write_frame(&mut send, &for_caller(response, caller)).await {
        Ok(()) => metrics::record_served(metrics::OUTCOME_OK),
        Err(_) => metrics::record_served(metrics::OUTCOME_ERROR),
    }
}

/// How long a handler answered on a stream may run before the stream is given
/// up. Only a requester that replaces streams may have one dropped under it;
/// an older one would lose the lane for the life of the connection, so it
/// waits.
fn handler_bound(renews: &std::sync::atomic::AtomicBool, offered: &Offered) -> std::time::Duration {
    if renews.load(std::sync::atomic::Ordering::Relaxed) {
        offered.handler_timeout
    } else {
        std::time::Duration::MAX
    }
}

/// A forward refused at a limit, in the shape of the request.
fn overloaded(request: &InternalMessage) -> InternalMessage {
    let correlation_id = request.correlation_id();
    let detail = "this broker is serving as many forwards as it allows".to_string();
    let request = match request {
        InternalMessage::ClientCertified(certified) => &*certified.message,
        request => request,
    };
    match request {
        InternalMessage::ForwardCacheOp(_) | InternalMessage::LeaseForwardCacheOp(_) => {
            InternalMessage::ForwardCacheError(ForwardCacheError {
                correlation_id,
                code: ErrorCode::Overload,
                detail,
            })
        }
        _ => InternalMessage::ForwardPublishError(ForwardPublishError {
            correlation_id,
            code: ErrorCode::Overload,
            detail,
        }),
    }
}

#[cfg(test)]
mod tests;
