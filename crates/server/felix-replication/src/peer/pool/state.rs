//! Per-peer bookkeeping: which connections exist, which one a request uses,
//! when a refused peer may be dialled again, and what the reaper may close.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

use tokio::sync::Semaphore;

use super::connection::PeerConnection;
use super::{PeerError, PeerPool};
use crate::peer::metrics;

/// One peer broker, and this broker's connections to it.
pub(super) struct Peer {
    pub(super) node_id: String,
    /// Never held across an await. Every Raft group on the broker sends
    /// through here, many from their group threads, and an async lock hands
    /// itself to its next waiter, which then holds it until its thread polls
    /// it: one busy stream group thread would hold up a cache group's sends
    /// (#3503).
    pub(super) state: parking_lot::Mutex<PeerState>,
    /// Held across a dial, so concurrent requests to a cold peer produce one
    /// connection attempt, not one each. A request waits on it only while the
    /// peer has fewer connections than `conns_per_peer`, even if one exists.
    pub(super) dialing: Arc<tokio::sync::Mutex<()>>,
    /// Forwards and everything else are bounded apart: forwards can sit out a
    /// whole quorum wait, and if they could take every permit the replication
    /// that ends those waits would be shed.
    pub(super) inflight: Arc<Semaphore>,
    pub(super) replication_inflight: Arc<Semaphore>,
    /// Raft messages have their own, so thousands of groups waiting on a slow
    /// follower cannot take the budget its pings and fences need. Appends
    /// that carry entries are bounded apart from heartbeats and votes, so
    /// appends stalled on a slow disk cannot shed the heartbeats that keep
    /// other groups' leaders in place.
    pub(super) raft_entries_inflight: Arc<Semaphore>,
    pub(super) raft_control_inflight: Arc<Semaphore>,
    /// Set while a background dial is queued, so a burst of heartbeats
    /// queues one.
    pub(super) dial_queued: std::sync::atomic::AtomicBool,
    /// Requests sent on the data path and not yet answered or failed.
    pub(super) waiting: std::sync::atomic::AtomicU32,
    /// Since when, in milliseconds from the pool's epoch, this peer has owed
    /// an answer without giving one. Read only while `waiting` is above 0.
    /// Only moves forward, so concurrent writers cannot set it back.
    pub(super) waiting_since: std::sync::atomic::AtomicU64,
}

impl Peer {
    pub(super) fn new(node_id: String, max_inflight: usize) -> Self {
        Self {
            node_id,
            state: parking_lot::Mutex::new(PeerState::default()),
            dialing: Arc::default(),
            inflight: Arc::new(Semaphore::new(max_inflight)),
            replication_inflight: Arc::new(Semaphore::new(max_inflight)),
            raft_entries_inflight: Arc::new(Semaphore::new(
                max_inflight.saturating_mul(super::super::RAFT_APPEND_WINDOW),
            )),
            raft_control_inflight: Arc::new(Semaphore::new(max_inflight)),
            dial_queued: std::sync::atomic::AtomicBool::new(false),
            waiting: std::sync::atomic::AtomicU32::new(0),
            waiting_since: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Count a data-path request about to be sent, until the guard is
    /// answered, or dropped on a failure. This is on every append, so it is
    /// two atomic adds, plus a clock read only when nothing was owed.
    pub(super) fn wait(&self, now: impl FnOnce() -> u64) -> Waiting<'_> {
        use std::sync::atomic::Ordering;
        // Store the time before the count becomes 1, so `stuck` never pairs
        // the new episode with the last one's time. If another send emptied
        // the count between the load and the add, set it after instead.
        let mut now = Some(now);
        if self.waiting.load(Ordering::Acquire) == 0
            && let Some(now) = now.take()
        {
            self.waiting_since.fetch_max(now(), Ordering::Release);
        }
        if self.waiting.fetch_add(1, Ordering::AcqRel) == 0
            && let Some(now) = now
        {
            self.waiting_since.fetch_max(now(), Ordering::Release);
        }
        Waiting { peer: self }
    }

    /// Whether this peer has owed a data-path answer for longer than
    /// `within` milliseconds without giving any. Nothing owed is not stuck.
    pub(super) fn stuck(&self, now: u64, within: u64) -> bool {
        use std::sync::atomic::Ordering;
        self.waiting.load(Ordering::Acquire) > 0
            && now.saturating_sub(self.waiting_since.load(Ordering::Acquire)) > within
    }

    /// A live connection to this peer, without dialling.
    pub(super) fn live(&self) -> Option<Arc<PeerConnection>> {
        let mut state = self.state.lock();
        state.drop_dead();
        state.next(1)
    }

    /// A live connection to this peer, dialling if there is not one.
    pub(super) async fn connection(
        &self,
        pool: &PeerPool,
        addr: SocketAddr,
    ) -> std::result::Result<Arc<PeerConnection>, PeerError> {
        if let Some(ready) = self.ready(pool, addr) {
            return ready;
        }
        let _dialing = self.dialing.lock().await;
        // Another request may have dialled while this one waited.
        if let Some(ready) = self.ready(pool, addr) {
            return ready;
        }
        let attempts = self.state.lock().attempts;
        if attempts > 0 {
            metrics::record_reconnect();
        }
        let dialled = pool.dial(&self.node_id, addr).await;
        let mut state = self.state.lock();
        match dialled {
            Ok(connection) => {
                state.attempts = 0;
                state.backoff_until = None;
                state.connections.push(Arc::clone(&connection));
                Ok(connection)
            }
            Err(err) => {
                let delay = pool.config.reconnect_delay(state.attempts);
                state.attempts = state.attempts.saturating_add(1);
                state.backoff_until = Some(Instant::now() + delay);
                Err(err)
            }
        }
    }

    /// A connection to use or the refusal to give, or `None` when this
    /// request should dial.
    fn ready(
        &self,
        pool: &PeerPool,
        addr: SocketAddr,
    ) -> Option<std::result::Result<Arc<PeerConnection>, PeerError>> {
        let mut state = self.state.lock();
        state.drop_dead();

        if let Some(connection) = state.next(pool.config.conns_per_peer) {
            return Some(Ok(connection));
        }
        // Port 0 is a node the catalog has no address for. Use a connection
        // already open to it, or refuse without dialling: a failed dial would
        // start a backoff that outlasts the catalog catching up.
        if addr.port() == 0 {
            return Some(state.next(1).ok_or_else(|| PeerError::Unavailable {
                node_id: self.node_id.clone(),
                detail: "no address for it in the node catalog".to_string(),
            }));
        }

        if let Some(remaining) = state.backoff_remaining() {
            return Some(Err(PeerError::Unavailable {
                node_id: self.node_id.clone(),
                detail: format!(
                    "reconnecting in {remaining:?} after {} failed attempts",
                    state.attempts
                ),
            }));
        }
        None
    }
}

/// A data-path request [`Peer::wait`] counts as owed.
pub(super) struct Waiting<'a> {
    peer: &'a Peer,
}

impl Waiting<'_> {
    /// The peer answered, so what it still owes counts from `now`. Read
    /// only when something is still owed: the next send from nothing owed
    /// sets the time itself. A failure is not an answer. Dropping the guard
    /// ends the count and leaves the time alone, so a path that only times
    /// out stays stuck.
    pub(super) fn answered(self, now: impl FnOnce() -> u64) {
        use std::sync::atomic::Ordering;
        // Counted down first, so a send racing this either sees nothing
        // owed and sets the time, or is counted here and gets it from us.
        if self.peer.waiting.fetch_sub(1, Ordering::AcqRel) > 1 {
            let now = now();
            if self.peer.waiting_since.load(Ordering::Relaxed) < now {
                self.peer.waiting_since.fetch_max(now, Ordering::Release);
            }
        }
        std::mem::forget(self);
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.peer
            .waiting
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// What the pool needs of a connection in order to manage one.
///
/// Named as a trait so the pooling policy below — growth before reuse, backoff,
/// idle eviction — can be tested without a QUIC endpoint behind every
/// connection.
pub(super) trait Pooled {
    fn is_live(&self) -> bool;
    fn has_pending(&self) -> bool;
    fn idle_for(&self) -> Duration;
    fn close(&self, reason: &str);
}

pub(super) struct PeerState<C = PeerConnection> {
    pub(super) connections: Vec<Arc<C>>,
    pub(super) cursor: usize,
    pub(super) attempts: u32,
    pub(super) backoff_until: Option<Instant>,
}

impl<C> Default for PeerState<C> {
    fn default() -> Self {
        Self {
            connections: Vec::new(),
            cursor: 0,
            attempts: 0,
            backoff_until: None,
        }
    }
}

impl<C: Pooled> PeerState<C> {
    pub(super) fn drop_dead(&mut self) {
        self.connections.retain(|connection| connection.is_live());
    }

    pub(super) fn live_connections(&self) -> usize {
        self.connections
            .iter()
            .filter(|connection| connection.is_live())
            .count()
    }

    pub(super) fn in_backoff(&self) -> bool {
        self.backoff_remaining().is_some()
    }

    pub(super) fn backoff_remaining(&self) -> Option<Duration> {
        let until = self.backoff_until?;
        until.checked_duration_since(Instant::now())
    }

    /// The next connection to use, or `None` if the pool is not yet full.
    ///
    /// Growing to the configured size takes precedence over reuse: a pool of one
    /// connection would otherwise never reach two, since the first is always
    /// available.
    pub(super) fn next(&mut self, target: usize) -> Option<Arc<C>> {
        // Also guards the remainder below: a target of zero would otherwise
        // divide by an empty pool's length, panicking the forwarding path.
        if self.connections.is_empty() || self.connections.len() < target {
            return None;
        }
        let connection = self.connections.get(self.cursor % self.connections.len())?;
        self.cursor = self.cursor.wrapping_add(1);
        Some(Arc::clone(connection))
    }

    pub(super) fn evict_idle(&mut self, idle_timeout: Duration) {
        self.connections.retain(|connection| {
            // A connection with work outstanding is not idle no matter how long
            // ago it was handed out.
            if connection.idle_for() < idle_timeout || connection.has_pending() {
                return true;
            }
            connection.close("idle");
            false
        });
    }

    pub(super) fn close_all(&mut self, reason: &str) {
        for connection in self.connections.drain(..) {
            connection.close(reason);
        }
    }
}

#[cfg(test)]
mod tests;
