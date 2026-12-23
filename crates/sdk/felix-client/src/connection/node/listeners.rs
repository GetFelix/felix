//! Spreading publish streams over the broker's listeners.
//!
//! Each listener is one socket, read by one task on the broker, so publishes
//! that all arrive on one are held to what one core can read. A shared client
//! starts with a single connection, made before the broker has named its
//! ports. Each publish stream opened after that goes to the listener carrying
//! the fewest, dialling it if there is no connection to it yet.
//!
//! An advertised port may not be reachable from here (a firewall, NAT). The
//! dial runs beside the publish: a stream waits for it once, briefly, and
//! otherwise takes a connection that is already up.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use felix_transport::QuicConnection;
use tokio::sync::watch;
use tokio::time::Instant;
use tracing::debug;

use super::{Link, NodeConnections, OpenedStream, Probe, State, StreamLease, try_open_bi};
use crate::connection::{Credentials, is_auth_refusal};
use crate::error::is_token_failure;

/// The longest a publish stream waits for a new listener's connection.
#[cfg(not(test))]
const LISTENER_WAIT: Duration = Duration::from_millis(250);
/// Longer, so a loaded test machine does not miss it for a live listener.
#[cfg(test)]
const LISTENER_WAIT: Duration = Duration::from_secs(1);

/// The longest a dial to a listener runs, waited for or not.
const LISTENER_DIAL: Duration = Duration::from_secs(10);

/// How long a listener that failed is left alone before it is tried again.
const LISTENER_RETRY: Duration = Duration::from_secs(60);

/// How long after a listener's connection is lost a failed publish is put
/// down to it. Everything on the connection fails as soon as it closes.
const LISTENER_LOSS_BLAME: Duration = Duration::from_secs(5);

/// One of the broker's listeners.
pub(super) struct Listener {
    pub(super) addr: SocketAddr,
    /// Publish streams on a connection to it, or waiting for one.
    publishes: Arc<AtomicUsize>,
    /// The dial in progress. Closes when it ends.
    dialling: Option<watch::Receiver<()>>,
    avoid_until: Option<Instant>,
}

impl Listener {
    pub(super) fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            publishes: Arc::default(),
            dialling: None,
            avoid_until: None,
        }
    }

    pub(super) fn is_dialling(&self) -> bool {
        self.dialling.is_some()
    }

    pub(super) fn is_avoided(&self) -> bool {
        self.avoid_until.is_some_and(|until| Instant::now() < until)
    }
}

/// One publish stream's place in its listener's count.
pub(super) struct Publishing(Arc<AtomicUsize>);

impl Publishing {
    fn on(listener: &Listener) -> Self {
        listener.publishes.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(&listener.publishes))
    }
}

impl Drop for Publishing {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl NodeConnections {
    /// Whether publish streams are spread over several listeners. A
    /// spreading set already puts each on a connection of its own.
    pub(crate) fn spreads_publishes(&self) -> bool {
        !self.spread && self.ceiling > 1 && self.state.lock().expect("node state").targets.len() > 1
    }

    /// [`NodeConnections::open_as`] for a stream that carries publishes.
    pub(crate) async fn open_publish_as(
        self: &Arc<Self>,
        credentials: &Arc<Credentials>,
    ) -> Result<OpenedStream> {
        let mut failed_on = None;
        if self.spreads_publishes() {
            // Token first, as in `open_as`.
            let token = credentials.current_token().await?;
            if let Some(lease) = self.place_publish().await
                && let Probe::Opened(first) = try_open_bi(lease.connection())
            {
                let opened = credentials
                    .open(lease.connection(), first, token, self.max_frame_bytes)
                    .await;
                match opened {
                    Ok((send, recv, negotiated, token)) => {
                        return Ok(OpenedStream {
                            send,
                            recv,
                            negotiated,
                            lease,
                            token,
                            credentials: Arc::clone(credentials),
                        });
                    }
                    // The broker's answer, or the token source's: asking
                    // again elsewhere would spend another token refresh.
                    Err(err) if is_auth_refusal(&err) || is_token_failure(&err) => {
                        return Err(err);
                    }
                    Err(err) => {
                        debug!(error = %err, "a listener did not take a publish stream");
                        failed_on = Some(lease.link.target);
                    }
                }
            }
        }
        let mut opened = self.open_as(credentials).await?;
        let mut state = self.state.lock().expect("node state");
        // Another connection took the stream, so the fault is that
        // listener's own.
        if let Some(addr) = failed_on
            && addr != opened.lease.link.target
        {
            state.avoid(addr);
        }
        opened.lease.publishing = state.listener(opened.lease.link.target).map(Publishing::on);
        drop(state);
        Ok(opened)
    }

    /// Whether a connection opened for publishes was lost just now while the
    /// first one is still up: a publish that failed on it says nothing about
    /// the broker.
    pub(crate) fn lost_only_a_listener(&self) -> bool {
        let mut state = self.state.lock().expect("node state");
        state.prune();
        !state.first_is_lost()
            && state
                .listener_lost
                .is_some_and(|at| at.elapsed() < LISTENER_LOSS_BLAME)
    }

    /// Close the connections opened for publishes if the first one is lost.
    pub(crate) fn close_if_first_lost(&self) {
        let state = self.state.lock().expect("node state");
        if !state.first_is_lost() {
            return;
        }
        for link in state.links.iter().filter(|link| link.for_publishes) {
            link.connection.close(0u32.into(), b"first connection lost");
        }
    }

    /// A connection to the listener with the fewest publish streams. `None`
    /// when no listener has a connection with room.
    async fn place_publish(self: &Arc<Self>) -> Option<StreamLease> {
        let (addr, publishing, mut dialling) = {
            let mut state = self.state.lock().expect("node state");
            state.prune();
            let index = self.pick_listener(&state)?;
            let addr = state.targets[index].addr;
            let publishing = Publishing::on(&state.targets[index]);
            if let Some(link) = self.link_with_room(&state, addr) {
                return Some(StreamLease::publishing(link, publishing));
            }
            let dialling = match &state.targets[index].dialling {
                Some(dialling) => dialling.clone(),
                None => self.dial_listener(&mut state, index),
            };
            if state.missed_wait {
                drop(publishing);
                return self.place_on_connected(&state);
            }
            (addr, publishing, dialling)
        };
        // An error here is the dial's end.
        let waited = tokio::time::timeout(LISTENER_WAIT, dialling.changed()).await;
        let mut state = self.state.lock().expect("node state");
        state.prune();
        if let Some(link) = self.link_with_room(&state, addr) {
            return Some(StreamLease::publishing(link, publishing));
        }
        if waited.is_err() {
            state.missed_wait = true;
        }
        drop(publishing);
        self.place_on_connected(&state)
    }

    /// The listener with the fewest publish streams, out of those that have a
    /// connection with room or could get one.
    fn pick_listener(&self, state: &State) -> Option<usize> {
        let dialling = state.targets.iter().filter(|l| l.is_dialling());
        let can_dial = state.links.len() + dialling.count() < self.ceiling;
        let count = state.targets.len();
        (0..count)
            .filter(|index| {
                let listener = &state.targets[*index];
                if listener.is_avoided() {
                    return false;
                }
                self.link_with_room(state, listener.addr).is_some()
                    || (listener.is_dialling() && !state.missed_wait)
                    || (can_dial
                        && !listener.is_dialling()
                        && state.links_to(listener.addr).next().is_none())
            })
            .min_by_key(|index| {
                let publishes = state.targets[*index].publishes.load(Ordering::Relaxed);
                (
                    publishes,
                    (index + count - self.first_choice % count) % count,
                )
            })
    }

    /// [`NodeConnections::pick_listener`] among the connections already up.
    fn place_on_connected(&self, state: &State) -> Option<StreamLease> {
        let (listener, link) = state
            .targets
            .iter()
            .filter(|listener| !listener.is_avoided())
            .filter_map(|listener| Some((listener, self.link_with_room(state, listener.addr)?)))
            .min_by_key(|(listener, _)| listener.publishes.load(Ordering::Relaxed))?;
        Some(StreamLease::publishing(link, Publishing::on(listener)))
    }

    fn link_with_room(&self, state: &State, addr: SocketAddr) -> Option<Arc<Link>> {
        state
            .links_to(addr)
            .filter(|link| link.load() < self.streams_per_conn)
            .min_by_key(|link| link.load())
            .cloned()
    }

    /// Start connecting to a listener. In a task of its own, so a publish
    /// that stops waiting leaves it running, and without `growing`, so a port
    /// that never answers does not hold up a set that needs room.
    fn dial_listener(self: &Arc<Self>, state: &mut State, index: usize) -> watch::Receiver<()> {
        let (done, dialling) = watch::channel(());
        let addr = state.targets[index].addr;
        state.targets[index].dialling = Some(dialling.clone());
        // Not a handle on the set: that would hold a dropped client's
        // connections open until the dial gives up.
        let node = Arc::downgrade(self);
        let (endpoint, server_name) = (Arc::clone(&self.endpoint), self.server_name.clone());
        tokio::spawn(async move {
            let dialled = tokio::time::timeout(LISTENER_DIAL, endpoint.connect(addr, &server_name))
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("no answer within {LISTENER_DIAL:?}")));
            if let Some(node) = node.upgrade() {
                node.finish_dial(addr, dialled);
            }
            drop(done);
        });
        dialling
    }

    fn finish_dial(&self, addr: SocketAddr, dialled: Result<QuicConnection>) {
        let mut state = self.state.lock().expect("node state");
        state.prune();
        if let Some(listener) = state.targets.iter_mut().find(|l| l.addr == addr) {
            listener.dialling = None;
        }
        let first = state.first.as_ref().and_then(|first| first.upgrade());
        let refused = match dialled {
            Ok(connection) => match first {
                Some(first) if !same_certificate(&first.connection, &connection) => {
                    connection.close(0u32.into(), b"not the same broker");
                    anyhow::anyhow!("it presented another certificate")
                }
                // The set filled up, or lost its first connection, meanwhile.
                Some(first)
                    if state.links.len() >= self.ceiling
                        || first.connection.close_reason().is_some() =>
                {
                    connection.close(0u32.into(), b"not needed");
                    return;
                }
                None => return,
                Some(_) => {
                    self.add_link(&mut state, addr, connection, true);
                    return;
                }
            },
            Err(err) => err,
        };
        debug!(role = self.role, %addr, error = %refused, "could not use a listener the broker named");
        state.avoid(addr);
    }
}

impl State {
    fn first_is_lost(&self) -> bool {
        self.first.as_ref().is_some_and(|first| {
            first
                .upgrade()
                .is_none_or(|link| link.connection.close_reason().is_some())
        })
    }

    fn listener(&self, addr: SocketAddr) -> Option<&Listener> {
        self.targets.iter().find(|listener| listener.addr == addr)
    }

    fn avoid(&mut self, addr: SocketAddr) {
        if let Some(listener) = self.targets.iter_mut().find(|l| l.addr == addr) {
            listener.avoid_until = Some(Instant::now() + LISTENER_RETRY);
        }
    }
}

impl StreamLease {
    fn publishing(link: Arc<Link>, publishing: Publishing) -> Self {
        let mut lease = Self::new(link);
        lease.publishing = Some(publishing);
        lease
    }
}

/// Whether two connections were answered with the same certificate. A
/// remapped port can lead to another broker, and the broker's listeners all
/// present one certificate.
fn same_certificate(one: &QuicConnection, other: &QuicConnection) -> bool {
    let leaf = |connection: &QuicConnection| {
        let chain = connection.peer_certificates()?;
        chain.first().cloned()
    };
    leaf(one) == leaf(other)
}
