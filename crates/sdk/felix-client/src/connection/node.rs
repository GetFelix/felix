//! The connections a client holds to one broker, and which of them a new
//! stream goes on.
//!
//! Streams are multiplexed: every stream this client opens to the broker is
//! placed on the least-loaded live connection, and a connection is added only
//! when every existing one is saturated -- past its stream budget, or out of
//! the stream credit the broker granted (QUIC `MAX_STREAMS`). The ceiling
//! bounds how far that goes; at the ceiling a new stream waits for whichever
//! connection gets credit back first, as QUIC itself would. A set that spreads
//! instead adds a connection for each new stream while every one carries a
//! stream, up to the ceiling: a pool that opens only the connections in use.
//!
//! Publish streams are placed differently when the broker has several
//! listeners (`listeners`): each goes to the listener with the fewest like it,
//! over a connection opened for it if need be.
//!
//! What a stream carries is its owner's business: a publish writer, a cache
//! worker and a subscription all hold a stream and its lease the same way.
//!
//! A connection that dies takes only its own streams with it. It is dropped
//! from the set the next time a stream is placed, and its slot is refilled
//! when a stream needs the room.

use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context as TaskContext, Poll, Waker};

use anyhow::{Context, Result};
use felix_transport::{QuicClient, QuicConnection};
use quinn::{RecvStream, SendStream};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::Instant;
use tracing::debug;

use listeners::Listener;

use super::idle_streams::{GivingWay, IdleStream, IdleStreams};
use super::{
    Credentials, EventRouterCommand, Negotiated, listener_targets, spawn_conn_stats_logger,
    spawn_event_router_with_config,
};
use crate::auth::read_exp;

mod listeners;

pub(crate) use listeners::Carries;

/// The connections to one broker, grown on demand up to a ceiling.
pub(crate) struct NodeConnections {
    endpoint: Arc<QuicClient>,
    server_name: String,
    credentials: Arc<Credentials>,
    role: &'static str,
    ceiling: usize,
    streams_per_conn: usize,
    spread: bool,
    max_frame_bytes: usize,
    event_router_max_pending: usize,
    /// Which listener wins a tie for a publish stream. Random, so clients
    /// with one stream each do not all pick the same listener.
    first_choice: usize,
    state: Mutex<State>,
    /// One connect at a time, so a burst of streams that all find the set
    /// saturated adds one connection rather than one each.
    growing: tokio::sync::Mutex<()>,
    /// One caller at a time asks the first connection to answer.
    asking_first: tokio::sync::Mutex<()>,
}

impl NodeConnections {
    /// A set with no connections yet; the first stream opens the first one,
    /// at `dialled`.
    pub(crate) fn new(
        endpoint: QuicClient,
        dialled: SocketAddr,
        server_name: &str,
        credentials: Arc<Credentials>,
        limits: NodeLimits,
    ) -> Self {
        Self {
            endpoint: Arc::new(endpoint),
            server_name: server_name.to_string(),
            credentials,
            role: limits.role,
            ceiling: limits.ceiling.max(1),
            streams_per_conn: limits.streams_per_conn.max(1),
            spread: limits.spread,
            max_frame_bytes: limits.max_frame_bytes,
            event_router_max_pending: limits.event_router_max_pending,
            first_choice: ahash::RandomState::new().hash_one(0) as usize,
            state: Mutex::new(State {
                targets: vec![Listener::new(dialled)],
                listeners: Vec::new(),
                links: Vec::new(),
                first: None,
                missed_wait: false,
                listener_lost: None,
                first_answered: None,
                grown: 0,
            }),
            growing: tokio::sync::Mutex::new(()),
            asking_first: tokio::sync::Mutex::new(()),
        }
    }

    /// Live connections in the set.
    pub(crate) fn connection_count(&self) -> usize {
        let mut state = self.state.lock().expect("node state");
        state.prune();
        state.links.len()
    }

    /// Streams kept for later requests, over every connection.
    #[cfg(test)]
    pub(crate) fn idle_streams(&self) -> usize {
        let state = self.state.lock().expect("node state");
        state.links.iter().map(|link| link.idle.len()).sum()
    }

    /// Every address a connection in this set has dialled, in first-use order.
    pub(crate) fn listeners(&self) -> Vec<SocketAddr> {
        self.state.lock().expect("node state").listeners.clone()
    }

    /// Spread later connections across the listener ports the broker
    /// reported. Only ports: see [`listener_targets`].
    pub(crate) fn learn_listeners(&self, dialled: SocketAddr, ports: &[u16]) {
        let targets = listener_targets(dialled, ports);
        if targets.len() > 1 {
            debug!(
                role = self.role,
                listeners = targets.len(),
                "spreading connections across listeners"
            );
        }
        self.state.lock().expect("node state").targets =
            targets.into_iter().map(Listener::new).collect();
    }

    /// Open and authenticate a stream on the connection with the most room,
    /// adding a connection first if every one is saturated, or, in a
    /// spreading set below its ceiling, if every one already carries a stream.
    ///
    /// The lease counts the stream against its connection until dropped, so
    /// whoever owns the stream should hold it for as long as the stream is in
    /// use.
    pub(crate) async fn open(&self) -> Result<OpenedStream> {
        self.open_as(&self.credentials).await
    }

    /// [`NodeConnections::open`], authenticating the stream with
    /// `credentials` instead of the set's own.
    ///
    /// The broker authenticates and authorizes each stream on its own, so
    /// streams for different principals can share a connection without one's
    /// grants reaching the other's requests.
    pub(crate) async fn open_as(&self, credentials: &Arc<Credentials>) -> Result<OpenedStream> {
        // Token first: placing may dial a connection, which a refused or
        // slow token would leave idle until the broker's auth timeout.
        let token = credentials.current_token().await?;
        self.open_with(credentials, token).await
    }

    /// A stream [`NodeConnections::keep`] put by that was opened with these
    /// credentials and their current token, or a new one if there is none.
    pub(crate) async fn take_or_open(
        &self,
        credentials: &Arc<Credentials>,
    ) -> Result<OpenedStream> {
        let token = credentials.current_token().await?;
        match self.take_idle(credentials, &token) {
            Some(opened) => Ok(opened),
            None => self.open_with(credentials, token).await,
        }
    }

    /// Put `opened` by for the next request made with its credentials. The
    /// caller has read the answer to everything it sent on it.
    ///
    /// It stops counting toward its connection's load, so it never makes the
    /// set add a connection.
    pub(crate) fn keep(&self, opened: OpenedStream) {
        let OpenedStream {
            send,
            recv,
            negotiated,
            lease,
            token,
            expires_at,
            credentials,
        } = opened;
        let idle = Arc::clone(&lease.link.idle);
        drop(lease);
        idle.keep(IdleStream {
            send,
            recv,
            negotiated,
            token,
            expires_at,
            credentials,
            since: Instant::now(),
        });
    }

    /// Close the idle streams opened with `credentials`.
    pub(crate) fn close_idle(&self, credentials: &Arc<Credentials>) {
        let links = self.state.lock().expect("node state").links.clone();
        for link in links {
            link.idle.close_for(credentials);
        }
    }

    fn take_idle(&self, credentials: &Arc<Credentials>, token: &str) -> Option<OpenedStream> {
        let mut links = {
            let mut state = self.state.lock().expect("node state");
            state.prune();
            state.links.clone()
        };
        links.sort_by_key(|link| (link.for_publishes, link.load()));
        links.into_iter().find_map(|link| {
            let IdleStream {
                send,
                recv,
                negotiated,
                token,
                expires_at,
                credentials,
                ..
            } = link.idle.take(&link.connection, credentials, token)?;
            Some(OpenedStream {
                send,
                recv,
                negotiated,
                lease: StreamLease::new(link),
                token,
                expires_at,
                credentials,
            })
        })
    }

    async fn open_with(
        &self,
        credentials: &Arc<Credentials>,
        token: String,
    ) -> Result<OpenedStream> {
        let (lease, first) = self.place().await?;
        let opened = credentials
            .open(lease.connection(), first, token, self.max_frame_bytes)
            .await;
        let (send, recv, negotiated, token) = match opened {
            Ok(opened) => opened,
            Err(err) => {
                // A spreading set may have dialled this connection for the
                // refused stream. Idle, it would only wait out the broker's
                // auth timeout and count against the per-address cap.
                if self.spread && lease.link.load() == 1 {
                    lease.connection().close(0u32.into(), b"stream refused");
                }
                return Err(err);
            }
        };
        Ok(OpenedStream {
            send,
            recv,
            negotiated,
            lease,
            expires_at: read_exp(&token),
            token,
            credentials: Arc::clone(credentials),
        })
    }

    /// Pick a connection and open a raw stream on it.
    async fn place(&self) -> Result<(StreamLease, (SendStream, RecvStream))> {
        loop {
            let (candidates, can_grow, grown) = {
                let mut state = self.state.lock().expect("node state");
                state.prune();
                let mut candidates = state.links.clone();
                // Connections opened for publishes last: they close with the
                // first one, and would take a subscription with them.
                candidates.sort_by_key(|link| (link.for_publishes, link.load()));
                (candidates, state.links.len() < self.ceiling, state.grown)
            };
            // Spreading: a connection is added while every one already
            // carries a stream, so streams land one per connection up to the
            // ceiling, and connections open only as streams need them.
            let spread_first =
                self.spread && can_grow && candidates.first().is_none_or(|link| link.load() > 0);
            // Below the ceiling, a spreading set takes only idle connections.
            let mut idle_only = self.spread && can_grow;
            if spread_first {
                match self.grow(grown).await {
                    Ok(()) => continue,
                    Err(err) if !candidates.is_empty() => {
                        idle_only = false;
                        debug!(role = self.role, error = %err, "could not add a connection; using an existing one");
                    }
                    Err(err) => return Err(err),
                }
            }
            for link in &candidates {
                if link.load() >= self.streams_per_conn {
                    continue;
                }
                // Counted before the open, so concurrent placers see the
                // connection taken. One that lost an idle connection to
                // another falls through to growing the set.
                let Some(lease) = StreamLease::claim(link, idle_only) else {
                    continue;
                };
                match lease.try_open_bi() {
                    Probe::Opened(pair) => return Ok((lease, pair)),
                    // Out of the broker's stream credit, or already closed:
                    // either way this one has no room right now.
                    Probe::Saturated | Probe::Closed => continue,
                }
            }
            if can_grow {
                match self.grow(grown).await {
                    Ok(()) => continue,
                    // Somewhere to queue beats failing the stream outright.
                    Err(err) if !candidates.is_empty() => {
                        debug!(role = self.role, error = %err, "could not add a connection; queueing on an existing one");
                    }
                    Err(err) => return Err(err),
                }
            }
            // At the ceiling, and every connection is saturated: wait for
            // whichever gets credit back first, as QUIC itself would. A stream
            // put by meanwhile would hold on to the credit being waited for.
            let _giving_way: Vec<GivingWay> =
                candidates.iter().map(|link| link.idle.give_way()).collect();
            match first_to_open(&candidates).await {
                Some((index, pair)) => {
                    return Ok((StreamLease::new(Arc::clone(&candidates[index])), pair));
                }
                // All of them closed while waiting; place again.
                None if !candidates.is_empty() => continue,
                None => anyhow::bail!("no connection to the broker"),
            }
        }
    }

    /// Add one connection, unless another caller added one since `seen`.
    async fn grow(&self, seen: u64) -> Result<()> {
        let _growing = self.growing.lock().await;
        if self.state.lock().expect("node state").grown != seen {
            return Ok(());
        }
        self.connect().await
    }

    /// Callers hold `growing`, which is what keeps the set under its ceiling.
    async fn connect(&self) -> Result<()> {
        let target = {
            let mut state = self.state.lock().expect("node state");
            state.prune();
            anyhow::ensure!(
                state.links.len() < self.ceiling,
                "already at {} connections to the broker",
                self.ceiling
            );
            state.next_target()
        };
        let connection = self
            .endpoint
            .connect(target, &self.server_name)
            .await
            .with_context(|| format!("connect to {target}"))?;
        let mut state = self.state.lock().expect("node state");
        state.prune();
        // Dials to listeners do not hold `growing`, so one may have taken the
        // last place meanwhile.
        if state.links.len() < self.ceiling {
            self.add_link(&mut state, target, connection, false);
        }
        Ok(())
    }

    /// Callers have checked that the set is under its ceiling.
    fn add_link(
        &self,
        state: &mut State,
        target: SocketAddr,
        connection: QuicConnection,
        for_publishes: bool,
    ) {
        let slot = (0..)
            .find(|slot| state.links.iter().all(|link| link.slot != *slot))
            .expect("a free slot");
        debug!(role = self.role, slot, %target, "client established connection");
        spawn_conn_stats_logger(&connection, self.role);
        let router = spawn_event_router_with_config(
            connection.clone(),
            self.event_router_max_pending,
            self.max_frame_bytes,
        );
        let link = Arc::new(Link {
            slot,
            target,
            for_publishes,
            connection,
            router,
            streams: AtomicUsize::new(0),
            idle: IdleStreams::new(),
        });
        state.first.get_or_insert_with(|| Arc::downgrade(&link));
        if !state.listeners.contains(&target) {
            state.listeners.push(target);
        }
        state.links.push(link);
        state.grown += 1;
    }
}

/// How a [`NodeConnections`] grows.
#[derive(Clone, Copy)]
pub(crate) struct NodeLimits {
    /// Named in logs and connection stats.
    pub(crate) role: &'static str,
    /// Most connections the set will hold.
    pub(crate) ceiling: usize,
    /// Streams a connection carries before another is opened beside it.
    pub(crate) streams_per_conn: usize,
    /// Open a new connection for each stream until the ceiling, instead of
    /// filling one first. Spreads the work over connections (and listeners)
    /// without opening any a stream does not need.
    pub(crate) spread: bool,
    pub(crate) max_frame_bytes: usize,
    pub(crate) event_router_max_pending: usize,
}

/// An authenticated stream, and the lease that counts it against its
/// connection.
pub(crate) struct OpenedStream {
    pub(crate) send: SendStream,
    pub(crate) recv: RecvStream,
    pub(crate) negotiated: Negotiated,
    pub(crate) lease: StreamLease,
    /// The token the broker accepted on this stream.
    pub(crate) token: String,
    /// The token's `exp`, if it has one.
    pub(crate) expires_at: Option<i64>,
    /// What the stream authenticated with, kept so it can authenticate
    /// again; see [`Renewal`](super::Renewal).
    pub(crate) credentials: Arc<Credentials>,
}

impl OpenedStream {
    /// What keeps this stream on the provider's current token.
    pub(crate) fn renewal(&self, max_frame_bytes: usize) -> super::Renewal {
        super::Renewal::new(
            Arc::clone(&self.credentials),
            self.lease.connection().clone(),
            Arc::clone(&self.lease.link.idle),
            self.token.clone(),
            max_frame_bytes,
        )
    }
}

/// One stream's claim on a connection. Dropping it frees the room.
pub(crate) struct StreamLease {
    link: Arc<Link>,
    /// Counts a publish stream against its listener.
    publishing: Option<listeners::Publishing>,
}

impl StreamLease {
    fn new(link: Arc<Link>) -> Self {
        link.streams.fetch_add(1, Ordering::Relaxed);
        Self {
            link,
            publishing: None,
        }
    }

    /// [`StreamLease::new`], except that with `idle_only` the connection is
    /// taken only if it carries no stream: `None` means another one got there.
    fn claim(link: &Arc<Link>, idle_only: bool) -> Option<Self> {
        if !idle_only {
            return Some(Self::new(Arc::clone(link)));
        }
        link.streams
            .compare_exchange(0, 1, Ordering::Relaxed, Ordering::Relaxed)
            .ok()?;
        Some(Self {
            link: Arc::clone(link),
            publishing: None,
        })
    }

    pub(crate) fn connection(&self) -> &QuicConnection {
        &self.link.connection
    }

    /// [`try_open_bi`] for a stream to use, not just a question. Without credit
    /// it closes the connection's idle streams, which are holding some; it is
    /// not back yet when this returns.
    fn try_open_bi(&self) -> Probe {
        let probe = try_open_bi(&self.link.connection);
        if matches!(probe, Probe::Saturated) {
            self.link.idle.close_all();
        }
        probe
    }

    /// The router that hands this connection's server-opened event streams
    /// to the subscriptions waiting for them.
    pub(crate) fn router(&self) -> &mpsc::Sender<EventRouterCommand> {
        &self.link.router
    }

    /// The publish window this stream's acked publishes take slots from, or
    /// `None` when the broker granted none.
    ///
    /// A broker that advertises `FEATURE_STREAM_PUBLISH_WINDOW` counts the
    /// window per stream, so the stream gets one of its own and a stream stuck
    /// behind a stalled shard cannot hold the slots its neighbours need. Any
    /// other broker counts it per connection, and every stream on the
    /// connection shares one, sized by the first to ask: they all negotiate
    /// with the same broker, so they all ask for the same size.
    pub(crate) fn publish_window(&self, negotiated: &Negotiated) -> Option<Arc<Semaphore>> {
        let size = negotiated.publish_window as usize;
        if size == 0 {
            return None;
        }
        Some(Arc::new(Semaphore::new(size)))
    }

    /// The listener this stream's connection was dialled to.
    pub(crate) fn target(&self) -> SocketAddr {
        self.link.target
    }

    /// The connection's position in the set, stable while it lives and below
    /// the ceiling. Used to label per-connection metrics.
    pub(crate) fn slot(&self) -> usize {
        self.link.slot
    }
}

impl Drop for StreamLease {
    fn drop(&mut self) {
        self.link.streams.fetch_sub(1, Ordering::Relaxed);
    }
}

struct State {
    /// Where new connections go: the broker's listeners, the one dialled
    /// first.
    targets: Vec<Listener>,
    listeners: Vec<SocketAddr>,
    links: Vec<Arc<Link>>,
    /// The first connection of the set.
    first: Option<Weak<Link>>,
    /// A listener took longer than `LISTENER_WAIT` to connect, so no publish
    /// stream waits for one again.
    missed_wait: bool,
    /// When a connection opened for publishes was last found closed.
    listener_lost: Option<Instant>,
    /// When the first connection last answered after such a loss.
    first_answered: Option<Instant>,
    /// Connections added so far, so a grower can tell whether someone beat it.
    grown: u64,
}

impl State {
    fn prune(&mut self) {
        let closed = |link: &Arc<Link>| link.connection.close_reason().is_some();
        if self
            .links
            .iter()
            .any(|link| link.for_publishes && closed(link))
        {
            self.listener_lost = Some(Instant::now());
        }
        self.links
            .retain(|link| link.connection.close_reason().is_none());
    }

    /// The listener with the fewest connections, the first of them on a tie.
    /// One that recently failed to connect is taken only if all have.
    fn next_target(&self) -> SocketAddr {
        self.targets
            .iter()
            .min_by_key(|listener| {
                let connections = self.links_to(listener.addr).count();
                let dialling = usize::from(listener.is_dialling());
                (listener.is_avoided(), connections + dialling)
            })
            .expect("a set always has the address it was built for")
            .addr
    }

    fn links_to(&self, addr: SocketAddr) -> impl Iterator<Item = &Arc<Link>> {
        self.links.iter().filter(move |link| link.target == addr)
    }
}

/// One connection in the set.
struct Link {
    slot: usize,
    /// The listener it was dialled to.
    target: SocketAddr,
    /// Opened to spread publish streams, rather than for room.
    for_publishes: bool,
    connection: QuicConnection,
    router: mpsc::Sender<EventRouterCommand>,
    streams: AtomicUsize,
    /// Kept for the next group request. They do not count in `streams`.
    idle: Arc<IdleStreams>,
}

impl Link {
    fn load(&self) -> usize {
        self.streams.load(Ordering::Relaxed)
    }
}

pub(super) enum Probe {
    Opened((SendStream, RecvStream)),
    Saturated,
    Closed,
}

/// Open a stream only if the broker's credit allows it right now.
///
/// quinn's `open_bi` completes at once when a stream id is free and waits for
/// the peer's `MAX_STREAMS` otherwise, so one poll tells the two apart without
/// a timer. Dropping the pending future releases nothing, because nothing was
/// taken.
pub(super) fn try_open_bi(connection: &QuicConnection) -> Probe {
    let mut open = pin!(connection.open_bi());
    match open
        .as_mut()
        .poll(&mut TaskContext::from_waker(Waker::noop()))
    {
        Poll::Ready(Ok(pair)) => Probe::Opened(pair),
        Poll::Ready(Err(_)) => Probe::Closed,
        Poll::Pending => Probe::Saturated,
    }
}

/// Wait for the first of `links` to open a stream, or `None` once every one
/// has closed. Only the winner's stream is taken: the others' opens are
/// dropped while still pending, which claims nothing.
async fn first_to_open(links: &[Arc<Link>]) -> Option<(usize, (SendStream, RecvStream))> {
    type Open<'a> = Pin<Box<dyn Future<Output = Result<(SendStream, RecvStream)>> + Send + 'a>>;
    let mut opens: Vec<Option<Open<'_>>> = links
        .iter()
        .map(|link| Some(Box::pin(link.connection.open_bi()) as Open<'_>))
        .collect();
    poll_fn(|cx| {
        let mut pending = false;
        for (index, slot) in opens.iter_mut().enumerate() {
            let Some(open) = slot else { continue };
            match open.as_mut().poll(cx) {
                Poll::Ready(Ok(pair)) => return Poll::Ready(Some((index, pair))),
                Poll::Ready(Err(_)) => *slot = None,
                Poll::Pending => pending = true,
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    })
    .await
}

#[cfg(test)]
mod tests;
