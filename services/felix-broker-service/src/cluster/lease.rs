//! The broker's authority to serve the shards it leads.
//!
//! An assignment says who *should* lead a shard. A lease says who may still act
//! on that, and it expires on its own. The difference matters because a
//! revocation cannot be delivered to a broker that is partitioned — which is
//! exactly the case where it is needed. See `docs/replication-design.md`.
//!
//! # The lease is the heartbeat
//!
//! No separate protocol. A broker renews by heartbeating, which it already
//! does, and the control plane grants by keeping the node live, which it already
//! decides. The lease is the time since the last *accepted* heartbeat, measured
//! on the broker's own clock — so the two ends never compare wall clocks, and
//! no clock synchronisation is assumed. That clock keeps running through host
//! suspend; see [`clock`].
//!
//! # Two checks, and why they differ
//!
//! `docs/replication-design.md` requires the lease be checked when a request is
//! admitted and again before its record is committed. They are not the same
//! check:
//!
//! - **Admission** ([`LeaseState::looks_valid`]) reads one atomic and may be
//!   stale by up to the refresh interval. It sheds early and cheaply, on a path
//!   that prides itself on costing two atomic loads.
//! - **Commit** ([`LeaseState::is_valid_now`]) reads the clock. It is the
//!   authoritative one, and it is the reason a process suspended past its expiry
//!   cannot write on waking: the cached flag would still say yes, and the clock
//!   says no. It sits behind an fsync, so its cost is not measurable. The
//!   shard fence makes it, because every write path (publish, forward, cache,
//!   counter, group) enters the fence; a `Quorum` ack makes it once more
//!   before it is released.
pub(crate) mod clock;
pub mod metrics;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use self::clock::{LeaseClock, LeaseInstant};

/// How much of the lease is given up as safety margin.
///
/// The broker stops serving this long before the control plane could possibly
/// regrant, which is the gap that makes two leaders impossible. Expressed as a
/// fraction because it has to scale with the lease: a fixed margin is either
/// most of a short lease or negligible against a long one.
const SAFETY_MARGIN_FRACTION: u32 = 4;

/// How often the cached admission flag is refreshed, as a fraction of the
/// margin. Frequent enough that the cached answer is never far behind, cheap
/// enough to be invisible.
const REFRESH_FRACTION: u32 = 4;

/// Whether this broker may currently serve the shards it leads.
#[derive(Debug)]
pub struct LeaseState {
    /// Millis since `base` of the last accepted heartbeat, **plus one**.
    ///
    /// Zero means never renewed. The offset is what keeps that sentinel from
    /// colliding with a real renewal in the first millisecond of the process,
    /// which is otherwise a broker that heartbeats immediately and reads as
    /// holding no lease.
    renewed_at_millis: AtomicU64,
    /// The admission-path answer. Refreshed on a timer; authoritative only in
    /// the negative direction, since it can lag a renewal but is re-derived
    /// from the clock before any commit.
    looks_valid: AtomicBool,
    /// Where validity is measured. Not tokio's clock: that one stops while
    /// the host is suspended.
    clock: LeaseClock,
    /// Origin on `clock`; everything is kept as a duration from here.
    base: LeaseInstant,
    /// How long a lease lasts without renewal, already net of the margin, in
    /// millis. Atomic because the control plane owns this cadence and can change
    /// it, exactly as it owns the heartbeat interval.
    usable_millis: AtomicU64,
    /// Signalled when the lease goes from held to lapsed, for whatever has to
    /// stop when it does: the readers of the shards this broker led.
    lapsed: tokio::sync::Notify,
    /// Whether an assignment watch confirms this broker's routes, so a
    /// surrender can wait for it. See [`LeaseState::follow_routes`].
    routes_followed: AtomicBool,
    /// Set by a surrender while routes are followed: no renewal counts until
    /// the routes are confirmed newer than it.
    routes_unconfirmed: AtomicBool,
    /// What routes have to be newer than to confirm the renewals since the
    /// surrender. Set by the first of them.
    confirm: parking_lot::Mutex<Option<RoutesWanted>>,
    /// Signalled when a renewal is waiting on the routes, so the watch asks at
    /// once instead of finishing a long-poll.
    routes_wanted: tokio::sync::Notify,
    /// Set while a shard this broker leads waits for the assignment feed's
    /// head, so the heartbeat asks for it.
    head_wanted: AtomicBool,
    /// The newest head an accepted heartbeat brought, with the tokio instant
    /// that heartbeat was sent at.
    head: parking_lot::Mutex<Option<Head>>,
    /// Woken when a head arrives while one is wanted.
    head_wake: std::sync::OnceLock<Arc<tokio::sync::Notify>>,
    /// The highest placement incarnation an accepted heartbeat reported.
    placement: AtomicU64,
    /// Counts asks for a feed view that starts after them. See
    /// [`LeaseState::want_view`].
    views_wanted: AtomicU64,
    /// Signalled with each such ask, so the watch drops a held long poll.
    view_wanted: tokio::sync::Notify,
}

/// The assignment feed's head as the control plane accepted a heartbeat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Head {
    /// When the heartbeat was sent, on tokio's clock, which the feed's
    /// answers are stamped on too.
    pub(crate) sent: tokio::time::Instant,
    pub(crate) seq: u64,
}

/// The routes that confirm the renewals since a surrender.
#[derive(Debug, Clone, Copy)]
struct RoutesWanted {
    /// When the first renewal arrived: routes fetched by a request that
    /// started earlier may predate it.
    after: tokio::time::Instant,
    /// The assignment feed's head when the control plane accepted a renewal.
    /// A watch answer from a Raft member that has not applied a move can be
    /// newer than `after` and still miss it, but not reach this. `None` from
    /// a control plane that predates it, where `after` alone decides.
    seq: Option<u64>,
}

impl RoutesWanted {
    fn met_by(&self, started: tokio::time::Instant, checkpoint: Option<u64>) -> bool {
        started >= self.after
            && self
                .seq
                .is_none_or(|seq| checkpoint.is_some_and(|checkpoint| checkpoint >= seq))
    }

    /// Take a later renewal's head. Heads only grow on one feed, so a lower
    /// one means the feed was reset: it replaces the held one, and the anchor
    /// moves to now so an answer from the old feed does not meet it.
    fn add_seq(&mut self, seq: Option<u64>) {
        match (self.seq, seq) {
            (Some(held), Some(seq)) if seq < held => {
                self.seq = Some(seq);
                self.after = tokio::time::Instant::now();
            }
            (None, Some(seq)) => self.seq = Some(seq),
            _ => {}
        }
    }
}

impl LeaseState {
    /// A lease of `lease` duration, of which a quarter is held back as margin.
    ///
    /// Starts **invalid**: a broker has no authority until its first heartbeat
    /// is accepted. Starting valid would let a broker that never successfully
    /// registered serve for a full lease period.
    pub fn new(lease: Duration) -> Self {
        Self::with_clock(lease, LeaseClock::System)
    }

    /// A lease driven by tokio's clock, for tests that run on paused time.
    #[cfg(test)]
    pub(crate) fn on_tokio_clock(lease: Duration) -> Self {
        Self::with_clock(lease, LeaseClock::Tokio(tokio::time::Instant::now()))
    }

    fn with_clock(lease: Duration, clock: LeaseClock) -> Self {
        Self {
            renewed_at_millis: AtomicU64::new(0),
            looks_valid: AtomicBool::new(false),
            base: clock.now(),
            clock,
            usable_millis: AtomicU64::new(usable_millis(lease)),
            lapsed: tokio::sync::Notify::new(),
            routes_followed: AtomicBool::new(false),
            routes_unconfirmed: AtomicBool::new(false),
            confirm: parking_lot::Mutex::new(None),
            routes_wanted: tokio::sync::Notify::new(),
            head_wanted: AtomicBool::new(false),
            head: parking_lot::Mutex::new(None),
            head_wake: std::sync::OnceLock::new(),
            placement: AtomicU64::new(0),
            views_wanted: AtomicU64::new(0),
            view_wanted: tokio::sync::Notify::new(),
        }
    }

    /// Whether a led shard waits for the feed's head. The heartbeat asks
    /// for it while so.
    pub(crate) fn wants_head(&self) -> bool {
        self.head_wanted.load(Ordering::Acquire)
    }

    pub(crate) fn want_head(&self, wanted: bool) {
        self.head_wanted.store(wanted, Ordering::Release);
    }

    /// Ask the watch for a feed view from a request that starts after this
    /// call, without the long poll's hold. A new term takes its target only
    /// from such a view, and a long poll already held may answer only when
    /// it times out.
    pub(crate) fn want_view(&self) {
        self.views_wanted.fetch_add(1, Ordering::AcqRel);
        self.view_wanted.notify_one();
    }

    /// How many views [`LeaseState::want_view`] asked for. A request that
    /// starts after reading `n` and is answered serves every ask up to `n`.
    pub(crate) fn views_wanted(&self) -> u64 {
        self.views_wanted.load(Ordering::Acquire)
    }

    /// Resolves after a [`LeaseState::want_view`]. One waiter, the watch.
    pub(crate) fn view_wanted(&self) -> tokio::sync::futures::Notified<'_> {
        self.view_wanted.notified()
    }

    /// Wake `wake` when a head arrives while one is wanted. Only the first
    /// call counts.
    pub(crate) fn wake_on_head(&self, wake: Arc<tokio::sync::Notify>) {
        let _ = self.head_wake.set(wake);
    }

    /// The highest placement incarnation a heartbeat reported. A target
    /// from a lower one was ordered before a restore.
    pub(crate) fn placement(&self) -> u64 {
        self.placement.load(Ordering::Acquire)
    }

    /// Record the placement incarnation a heartbeat reported. Before its
    /// head is recorded, so whoever reads that head reads this too.
    pub(crate) fn record_placement(&self, incarnation: u64) {
        self.placement.fetch_max(incarnation, Ordering::AcqRel);
    }

    /// The newest head a heartbeat brought.
    pub(crate) fn head(&self) -> Option<Head> {
        *self.head.lock()
    }

    /// Record the head an accepted heartbeat sent at `sent` brought. An
    /// answer to an older heartbeat does not replace a newer one's.
    pub(crate) fn record_head(&self, sent: tokio::time::Instant, seq: u64) {
        {
            let mut head = self.head.lock();
            if head.is_some_and(|held| held.sent > sent) {
                return;
            }
            *head = Some(Head { sent, seq });
        }
        if self.wants_head()
            && let Some(wake) = self.head_wake.get()
        {
            wake.notify_one();
        }
    }

    /// Hold every renewal after a surrender until [`LeaseState::routes_current`]
    /// confirms the routes. Called by the assignment watch when it starts.
    ///
    /// A surrender means the control plane marked this broker down, and may
    /// have moved its shards meanwhile. Renewing at once would bring back the
    /// authority to serve them on routes from before the move, which can lag
    /// for as long as a long-poll lost in a partition takes to time out (#1955).
    pub(crate) fn follow_routes(&self) {
        self.routes_followed.store(true, Ordering::Release);
    }

    /// Resolves when a renewal is waiting on the routes. One waiter, the watch.
    pub(crate) fn routes_wanted(&self) -> tokio::sync::futures::Notified<'_> {
        self.routes_wanted.notified()
    }

    /// Whether renewals are held until the routes are confirmed: the heartbeat
    /// then asks for the assignment feed's head.
    pub(crate) fn awaits_routes(&self) -> bool {
        self.routes_unconfirmed.load(Ordering::Acquire)
    }

    /// Whether a renewal is waiting for the routes to be confirmed.
    pub(crate) fn wants_routes(&self) -> bool {
        self.awaits_routes() && self.confirm.lock().is_some()
    }

    /// The routes in use were built from assignments fetched by a request that
    /// started at `started`, which brought the feed to `checkpoint`. Confirms
    /// a renewal that arrived before that request, and whose answer's feed
    /// head the checkpoint reached.
    pub(crate) fn routes_current(&self, started: tokio::time::Instant, checkpoint: Option<u64>) {
        if !self.awaits_routes() {
            return;
        }
        let mut confirm = self.confirm.lock();
        if confirm
            .as_ref()
            .is_some_and(|wanted| wanted.met_by(started, checkpoint))
        {
            *confirm = None;
            self.routes_unconfirmed.store(false, Ordering::Release);
            if !self.remaining().is_zero() {
                self.looks_valid.store(true, Ordering::Release);
            }
            tracing::info!(
                "routes confirmed since the control plane marked this broker down; serving again"
            );
        }
    }

    /// Resolves the next time the lease lapses (or at once, for a lapse no
    /// one has waited for yet). One waiter: a lapse is kept for it rather than
    /// lost when it is busy with the previous one.
    pub fn lapsed(&self) -> tokio::sync::futures::Notified<'_> {
        self.lapsed.notified()
    }

    /// Adopt the control plane's expiry window.
    ///
    /// The lease must never outlive it: a broker still serving after the control
    /// plane has declared it down is the split this exists to prevent. Taken
    /// from the heartbeat response for the same reason the interval is — the
    /// cadence belongs to the control plane, not to broker configuration.
    pub fn adopt(&self, expiry_timeout: Duration) {
        self.usable_millis
            .store(usable_millis(expiry_timeout), Ordering::Release);
    }

    /// The lease clock's current reading, for anchoring a renewal.
    pub(crate) fn now(&self) -> LeaseInstant {
        self.clock.now()
    }

    /// How long a renewal is good for, net of the margin.
    pub fn usable(&self) -> Duration {
        Duration::from_millis(self.usable_millis.load(Ordering::Acquire))
    }

    /// Record an accepted heartbeat, anchored at the moment it was **sent**.
    ///
    /// Anchoring at arrival instead would add the round trip — and any pause in
    /// it — to a lease the control plane already started counting, which is the
    /// safety interval being spent.
    ///
    /// `assignment_seq` is the assignment feed's head as the control plane
    /// accepted it, when it said. After a surrender the renewal waits for
    /// routes built from the feed at or past it (see
    /// [`LeaseState::follow_routes`]).
    pub(crate) fn renew_at(&self, sent: LeaseInstant, assignment_seq: Option<u64>) {
        let stamp = sent.saturating_duration_since(self.base).as_millis() as u64 + 1;
        // `fetch_max`, not `store`: two heartbeat responses can race, and an
        // out-of-order one must not move the anchor backwards and shorten the
        // lease.
        self.renewed_at_millis.fetch_max(stamp, Ordering::Release);
        if self.awaits_routes() {
            let mut confirm = self.confirm.lock();
            match confirm.as_mut() {
                // Anchored once: moving it on every heartbeat could outrun a
                // watch slower than the heartbeat interval for good.
                Some(wanted) => wanted.add_seq(assignment_seq),
                None => {
                    *confirm = Some(RoutesWanted {
                        after: tokio::time::Instant::now(),
                        seq: assignment_seq,
                    });
                    self.routes_wanted.notify_one();
                }
            }
            return;
        }
        self.looks_valid.store(true, Ordering::Release);
    }

    /// [`LeaseState::renew_at`] anchored at now. Tests only — the heartbeat
    /// path has a send instant, and using it is the point.
    #[cfg(test)]
    pub fn renew(&self) {
        self.renew_at(self.now(), None);
    }

    /// Give up the lease immediately.
    ///
    /// For a broker that has been told it is no longer a member: it should stop
    /// serving now rather than run out the remaining margin.
    pub fn surrender(&self) {
        if self.routes_followed.load(Ordering::Acquire) {
            *self.confirm.lock() = None;
            self.routes_unconfirmed.store(true, Ordering::Release);
        }
        let held = self.looks_valid.swap(false, Ordering::AcqRel);
        self.renewed_at_millis.store(0, Ordering::Release);
        if held {
            self.lapsed.notify_one();
        }
    }

    /// The cheap admission check. One relaxed load.
    #[inline]
    pub fn looks_valid(&self) -> bool {
        self.looks_valid.load(Ordering::Relaxed)
    }

    /// The authoritative check, against the clock.
    ///
    /// Called before a record is committed. A broker suspended past its expiry
    /// fails here even though the cached flag still says otherwise, which is the
    /// entire reason this exists separately.
    pub fn is_valid_now(&self) -> bool {
        !self.remaining().is_zero()
    }

    /// How long the lease has left, against the clock. Zero once it has lapsed
    /// or was never held.
    pub fn remaining(&self) -> Duration {
        let stamp = self.renewed_at_millis.load(Ordering::Acquire);
        if stamp == 0 || self.awaits_routes() {
            return Duration::ZERO;
        }
        let elapsed = self.now().saturating_duration_since(self.base).as_millis() as u64 + 1;
        self.usable()
            .saturating_sub(Duration::from_millis(elapsed.saturating_sub(stamp)))
    }

    /// Keep the cached flag in step with the clock.
    ///
    /// Only ever moves it to `false`; a renewal is what moves it back. That
    /// asymmetry is deliberate — this task being late must not extend a lease.
    pub fn spawn_refresh(
        self: Arc<Self>,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                // Re-derived every pass: the broker starts on a placeholder
                // lease and adopts the control plane's, usually much shorter,
                // on its first heartbeat.
                let period = (self.usable() / (SAFETY_MARGIN_FRACTION * REFRESH_FRACTION))
                    .max(Duration::from_millis(10));
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(period) => {}
                }
                if !self.is_valid_now() && self.looks_valid.swap(false, Ordering::AcqRel) {
                    tracing::warn!(
                        usable_ms = self.usable().as_millis() as u64,
                        "lease expired; this broker is no longer serving the shards it led",
                    );
                    crate::cluster::lease::metrics::record_expiry();
                    self.lapsed.notify_one();
                }
                crate::cluster::lease::metrics::set_held(self.is_valid_now());
            }
        })
    }
}

/// A lease is only usable for part of its life; the rest is the safety margin
/// the control plane's regrant wait is measured against.
fn usable_millis(lease: Duration) -> u64 {
    lease
        .saturating_sub(lease / SAFETY_MARGIN_FRACTION)
        .as_millis() as u64
}

/// A memory group reads the lease against the clock before it admits a
/// write, before it answers one and before it takes a new reader.
#[cfg(feature = "raft")]
impl felix_replication::raft::BrokerLease for LeaseState {
    fn holds(&self) -> bool {
        self.is_valid_now()
    }
}

#[cfg(test)]
mod tests;
