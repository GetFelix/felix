//! Spreading publish streams over the broker's listeners.
//!
//! Each listener is one socket, read by one task on the broker, so publishes
//! that all arrive on one are held to what one core can read. A shared client
//! starts with a single connection, made before the broker has named its
//! ports. Each publish stream opened after that goes to the listener carrying
//! the fewest like it ([`Carries`]), dialling it if there is no connection to
//! it yet.
//!
//! An advertised port may not be reachable from here (a firewall, NAT). The
//! dial runs beside the publish: a stream waits for it once, briefly, and
//! otherwise takes a connection that is already up.

use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use felix_transport::QuicConnection;
use tokio::sync::watch;
use tokio::time::Instant;
use tracing::debug;

use super::{Link, NodeConnections, OpenedStream, Probe, State, StreamLease, try_open_bi};
use crate::auth::read_exp;
use crate::connection::{Credentials, is_auth_refusal};
use crate::error::is_token_failure;

/// How far into a dial a publish stream still waits for it.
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

/// How long the first connection has to answer once a listener's is lost, or
/// three round trips if that is longer.
#[cfg(not(test))]
const FIRST_ANSWER: Duration = Duration::from_millis(500);
/// Longer, so a loaded test machine does not lose a live connection.
#[cfg(test)]
const FIRST_ANSWER: Duration = Duration::from_secs(1);

/// What a publish stream carries. Each kind is spread over the listeners by
/// itself: a stream of the pool can carry many times what one shard's does.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Carries {
    OneShard,
    /// A stream of the pool, which is spread one round at a time, a round
    /// having one stream per listener.
    Pooled {
        round: usize,
    },
}

/// One of the broker's listeners, and the publish streams on a connection to
/// it or waiting for one.
pub(super) struct Listener {
    pub(super) addr: SocketAddr,
    one_shard: Arc<AtomicUsize>,
    /// By round.
    pooled: Vec<Arc<AtomicUsize>>,
    /// The dial in progress. Changes when it is no longer worth waiting for,
    /// and closes when it ends.
    dialling: Option<watch::Receiver<()>>,
    avoid_until: Option<Instant>,
}

impl Listener {
    pub(super) fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            one_shard: Arc::default(),
            pooled: Vec::new(),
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

    fn carrying(&self, what: Carries) -> usize {
        let count = match what {
            Carries::OneShard => Some(&self.one_shard),
            Carries::Pooled { round } => self.pooled.get(round),
        };
        count.map_or(0, |count| count.load(Ordering::Relaxed))
    }
}

/// One publish stream's place in its listener's count.
pub(super) struct Publishing(Arc<AtomicUsize>);

impl Publishing {
    fn on(listener: &mut Listener, what: Carries) -> Self {
        let count = match what {
            Carries::OneShard => &listener.one_shard,
            Carries::Pooled { round } => {
                if listener.pooled.len() <= round {
                    listener.pooled.resize_with(round + 1, Arc::default);
                }
                &listener.pooled[round]
            }
        };
        count.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(count))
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
        !self.spread && self.usable_listeners() > 1
    }

    /// The most of the broker's listeners this set can have connections to at
    /// once. Fixed once [`NodeConnections::learn_listeners`] has run.
    pub(crate) fn usable_listeners(&self) -> usize {
        let named = self.state.lock().expect("node state").targets.len();
        named.min(self.ceiling)
    }

    /// Count a stream opened by [`NodeConnections::open_as`] as one that
    /// carries publishes.
    pub(crate) fn count_publishes(&self, opened: &mut OpenedStream, what: Carries) {
        let mut state = self.state.lock().expect("node state");
        let listener = state.listener(opened.lease.link.target);
        opened.lease.publishing = listener.map(|listener| Publishing::on(listener, what));
    }

    /// [`NodeConnections::open_as`] for a stream that carries publishes.
    pub(crate) async fn open_publish_as(
        self: &Arc<Self>,
        credentials: &Arc<Credentials>,
        what: Carries,
    ) -> Result<OpenedStream> {
        let mut failed_on = None;
        if self.spreads_publishes() {
            // Token first, as in `open_as`.
            let token = credentials.current_token().await?;
            if let Some(lease) = self.place_publish(what).await
                && let Probe::Opened(first) = lease.try_open_bi()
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
                            expires_at: read_exp(&token),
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
        // Another connection took the stream, so the fault is that
        // listener's own.
        if let Some(addr) = failed_on
            && addr != opened.lease.link.target
        {
            self.state.lock().expect("node state").avoid(addr);
        }
        self.count_publishes(&mut opened, what);
        Ok(opened)
    }

    /// Whether a connection opened for publishes was lost just now while the
    /// first one still works: a publish that failed on it says nothing about
    /// the broker.
    ///
    /// The connections to a broker that died do not time out together, so an
    /// open first one is asked to prove itself. If it does not, it is closed.
    pub(crate) async fn lost_only_a_listener(&self) -> bool {
        // The publishes lost with a connection all ask at once, and one
        // answer does for them all.
        let _asking = self.asking_first.lock().await;
        let first = {
            let mut state = self.state.lock().expect("node state");
            state.prune();
            let lost = state.listener_lost;
            let Some(lost) = lost.filter(|at| at.elapsed() < LISTENER_LOSS_BLAME) else {
                return false;
            };
            if state.first_is_lost() {
                return false;
            }
            if state.first_answered.is_some_and(|at| at >= lost) {
                return true;
            }
            state.first.as_ref().and_then(|first| first.upgrade())
        };
        let Some(first) = first else { return false };
        if !answers(&first.connection).await {
            debug!(role = self.role, "the broker stopped answering");
            // The client is replaced next, and a publish still in flight here
            // must not land after one the new client makes.
            first.connection.close(0u32.into(), b"no answer");
            return false;
        }
        self.state.lock().expect("node state").first_answered = Some(Instant::now());
        true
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

    /// A connection to the listener with the fewest publish streams like this
    /// one. `None` when no listener has a connection with room.
    async fn place_publish(self: &Arc<Self>, what: Carries) -> Option<StreamLease> {
        let (addr, publishing, mut dialling) = {
            let mut state = self.state.lock().expect("node state");
            state.prune();
            let index = self.pick_listener(&state, what)?;
            let addr = state.targets[index].addr;
            let publishing = Publishing::on(&mut state.targets[index], what);
            if let Some(link) = self.link_with_room(&state, addr) {
                return Some(StreamLease::publishing(link, publishing));
            }
            let dialling = match &state.targets[index].dialling {
                Some(dialling) => dialling.clone(),
                None => self.dial_listener(&mut state, index),
            };
            if state.missed_wait {
                drop(publishing);
                return self.place_on_connected(&mut state, what);
            }
            (addr, publishing, dialling)
        };
        // An error here is the dial's end.
        let _ = dialling.changed().await;
        let mut state = self.state.lock().expect("node state");
        state.prune();
        if let Some(link) = self.link_with_room(&state, addr) {
            return Some(StreamLease::publishing(link, publishing));
        }
        drop(publishing);
        self.place_on_connected(&mut state, what)
    }

    /// The listener with the fewest publish streams like this one, out of
    /// those that have a connection with room or could get one.
    fn pick_listener(&self, state: &State, what: Carries) -> Option<usize> {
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
                (
                    state.targets[*index].carrying(what),
                    (index + count - self.first_choice % count) % count,
                )
            })
    }

    /// [`NodeConnections::pick_listener`] among the connections already up.
    fn place_on_connected(&self, state: &mut State, what: Carries) -> Option<StreamLease> {
        let (index, link) = state
            .targets
            .iter()
            .enumerate()
            .filter(|(_, listener)| !listener.is_avoided())
            .filter_map(|(index, l)| Some((index, self.link_with_room(state, l.addr)?)))
            .min_by_key(|(index, _)| state.targets[*index].carrying(what))?;
        let publishing = Publishing::on(&mut state.targets[index], what);
        Some(StreamLease::publishing(link, publishing))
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
            let dial = tokio::time::timeout(LISTENER_DIAL, endpoint.connect(addr, &server_name));
            let mut dial = pin!(dial);
            let dialled = match tokio::time::timeout(LISTENER_WAIT, &mut dial).await {
                Ok(dialled) => dialled,
                Err(_) => {
                    // Noted here and not by the publish that waits, which its
                    // caller may have given up on by now.
                    if let Some(node) = node.upgrade() {
                        node.state.lock().expect("node state").missed_wait = true;
                    }
                    done.send_replace(());
                    dial.await
                }
            };
            let dialled = dialled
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
        if let Some(listener) = state.listener(addr) {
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

    fn listener(&mut self, addr: SocketAddr) -> Option<&mut Listener> {
        self.targets.iter_mut().find(|l| l.addr == addr)
    }

    fn avoid(&mut self, addr: SocketAddr) {
        if let Some(listener) = self.listener(addr) {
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

/// Whether the peer answers on a connection now. Taken to be so if the
/// connection has no stream left to ask with.
///
/// An empty stream, which the broker takes for one that was opened and closed
/// again, is enough to make it acknowledge something.
pub(super) async fn answers(connection: &QuicConnection) -> bool {
    let received = || connection.stats().udp_rx.datagrams;
    let before = received();
    match try_open_bi(connection) {
        Probe::Opened((mut send, _recv)) => {
            let _ = send.finish();
        }
        // Nothing can be sent for it to answer, so silence says nothing.
        // Better to keep a dead connection until it times out than to close a
        // live one with its subscriptions.
        Probe::Saturated => return true,
        Probe::Closed => return false,
    }
    let wait = FIRST_ANSWER.max(connection.stats().path.rtt * 3);
    tokio::time::timeout(wait, async {
        while received() == before {
            if connection.close_reason().is_some() {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // A restarted broker answers too, with a reset.
        connection.close_reason().is_none()
    })
    .await
    .unwrap_or(false)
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
