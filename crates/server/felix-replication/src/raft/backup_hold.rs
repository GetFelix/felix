//! Holding cache snapshots back while a backup copies the logs.
//!
//! A backup point names an offset in each shard's log, and a restore cuts a
//! copy of the log back to it. A cache snapshot past the point holds entries
//! the cut cannot take back, and a busy cache writes one within seconds. So
//! after a point is read, cache members put off their snapshots for a while.
//! The log is purged only below a snapshot, so it is kept too.
//!
//! The route that starts a hold has no authentication, so a hold must not be
//! a way to fill the disk. Each member's is bounded in time and in the bytes
//! its log gains, and the broker's in the bytes all of them gain. One that
//! reaches a bound ends: the member takes the snapshot it put off, or the next
//! one it is asked for, and its hold starts over from there.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

/// How often a broker checks its holds while one is on.
pub(crate) const CHECK_EVERY: Duration = Duration::from_secs(1);

/// How far a hold goes. See the fields of the same names, with `backup_hold`
/// in front, on [`RuntimeConfig`](super::RuntimeConfig).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub(crate) length: Duration,
    pub(crate) shard_bytes: u64,
    pub(crate) broker_bytes: u64,
}

/// One broker's hold, shared by its cache members. Not kept across a
/// restart: the check of the finished copy finds what that let through.
#[derive(Debug)]
pub(crate) struct BackupHold {
    limits: Limits,
    state: parking_lot::Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// When the hold lapses, unless another point is read first.
    until: Option<Instant>,
    /// A task is checking the members.
    watched: bool,
}

/// One member's part in the hold, shared by its state machine and the check.
#[derive(Debug, Default)]
pub(crate) struct MemberHold {
    held: parking_lot::Mutex<Held>,
    /// Snapshots being built.
    builds: watch::Sender<usize>,
}

/// Started over only by a snapshot, or by a check that finds the hold lapsed
/// and no snapshot owed. A point read as the hold lapses is neither, so
/// points read on a timer cannot reset what the bounds are measured from.
#[derive(Debug, Default)]
struct Held {
    /// The log's size when a check first saw this member held.
    from_bytes: Option<u64>,
    /// When it first put off a snapshot that it has not taken since.
    owes: Option<Instant>,
    /// It reached a bound: the next snapshot goes ahead.
    ended: bool,
}

/// A snapshot build under way, until dropped.
#[derive(Debug)]
pub(crate) struct Building(Arc<MemberHold>);

/// Why a member's hold ended before the window did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Bound {
    /// It had put a snapshot off for twice the hold.
    Time,
    /// Its log gained the bytes one shard may.
    ShardBytes,
    /// The held logs together gained the bytes a broker may, and this one
    /// the most of them.
    BrokerBytes,
}

impl Bound {
    /// The `reason` label of the ended-holds counter.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Time => "time",
            Self::ShardBytes => "shard_bytes",
            Self::BrokerBytes => "broker_bytes",
        }
    }
}

/// What a check found of one member.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Found {
    /// The hold ended early just now, and how many bytes its log had gained.
    pub(crate) ended: Option<(Bound, u64)>,
    /// It owes a snapshot nothing holds back any more. openraft asks for one
    /// only as the log grows, so a cache gone quiet must be told to.
    pub(crate) due: bool,
}

impl BackupHold {
    pub(crate) fn new(limits: Limits) -> Self {
        Self {
            limits,
            state: parking_lot::Mutex::default(),
        }
    }

    /// Hold snapshots back from now on. Call it before the point is read.
    /// Returns whether the caller must start a task that runs [`Self::check`]
    /// until it says to stop.
    #[must_use]
    pub(crate) fn extend(&self) -> bool {
        let mut state = self.state.lock();
        state.until = Some(Instant::now() + self.limits.length);
        !std::mem::replace(&mut state.watched, true)
    }

    /// Whether a backup hold currently defers snapshots for `member`.
    pub(crate) fn holds(&self, member: &MemberHold) -> bool {
        let state = self.state.lock();
        state.holds(Instant::now()) && !member.held.lock().ended
    }

    /// Start the snapshot openraft asks `member` for, or `None` to put it
    /// off. Under the hold's lock, so once [`Self::extend`] returns every
    /// build that was let through shows in [`MemberHold::built`].
    pub(crate) fn build(&self, member: &Arc<MemberHold>) -> Option<Building> {
        let state = self.state.lock();
        let now = Instant::now();
        if state.holds(now) {
            let mut held = member.held.lock();
            if !held.ended {
                held.owes.get_or_insert(now);
                return None;
            }
        }
        Some(member.building())
    }

    /// Look at every member, given with its log's size, and end the holds
    /// that reached a bound. One answer per member, and whether to look
    /// again: `false` once the hold is over and no member owes a snapshot.
    pub(crate) fn check(&self, members: &[(&MemberHold, u64)]) -> (Vec<Found>, bool) {
        let now = Instant::now();
        let mut state = self.state.lock();
        let holds = state.holds(now);
        let mut found = vec![Found::default(); members.len()];
        if holds {
            self.end_at_bounds(now, members, &mut found);
        }
        let mut again = holds;
        for ((member, _), found) in members.iter().zip(&mut found) {
            let mut held = member.held.lock();
            found.due = held.owes.is_some() && (held.ended || !holds);
            again |= found.due;
            if !holds && !found.due {
                *held = Held::default();
            }
        }
        state.watched = again;
        (found, again)
    }

    fn end_at_bounds(&self, now: Instant, members: &[(&MemberHold, u64)], found: &mut [Found]) {
        let mut gained = Vec::with_capacity(members.len());
        for (at, (member, bytes)) in members.iter().enumerate() {
            let mut held = member.held.lock();
            if held.ended {
                continue;
            }
            // A purge from before the hold can still land.
            let from = held.from_bytes.map_or(*bytes, |from| from.min(*bytes));
            held.from_bytes = Some(from);
            let grown = bytes - from;
            let bound = if grown >= self.limits.shard_bytes {
                Some(Bound::ShardBytes)
            } else if held
                .owes
                .is_some_and(|since| now >= since + self.limits.length * 2)
            {
                Some(Bound::Time)
            } else {
                gained.push((grown, at));
                None
            };
            if let Some(bound) = bound {
                held.ended = true;
                found[at].ended = Some((bound, grown));
            }
        }
        gained.sort_unstable();
        let mut total: u64 = gained.iter().map(|(grown, _)| grown).sum();
        while total >= self.limits.broker_bytes
            && let Some((grown, at)) = gained.pop()
        {
            total -= grown;
            members[at].0.held.lock().ended = true;
            found[at].ended = Some((Bound::BrokerBytes, grown));
        }
    }
}

impl State {
    fn holds(&self, now: Instant) -> bool {
        self.until.is_some_and(|until| now < until)
    }
}

impl MemberHold {
    /// Count a snapshot build that starts now, whatever the hold says, and
    /// let what the member owed go.
    pub(crate) fn building(self: &Arc<Self>) -> Building {
        *self.held.lock() = Held::default();
        self.builds.send_modify(|builds| *builds += 1);
        Building(Arc::clone(self))
    }

    /// Wait until no snapshot is being built.
    pub(crate) async fn built(&self) {
        // Fails only when the sender is gone, and `self` holds it.
        let _ = self
            .builds
            .subscribe()
            .wait_for(|builds| *builds == 0)
            .await;
    }
}

impl Drop for Building {
    fn drop(&mut self) {
        self.0.builds.send_modify(|builds| *builds -= 1);
    }
}

#[cfg(test)]
mod tests;
