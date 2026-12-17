//! One timer per runtime for the periodic work every open log does: the
//! `Periodic` fsync and the retention pass.
//!
//! A task per log per job costs a future, a timer and a wakeup per interval
//! for every log, idle or not. Here each log is an entry in one deadline heap.
//! The driver pops what is due, asks the entry for work, and spawns that work
//! as its own task, so a slow fsync on one log never holds back another log's
//! deadline. An entry with nothing to do costs a heap push and no task.
//!
//! Flush entries are aligned: their deadlines fall on one grid per runtime,
//! so every log with a periodic flush due syncs at the same moment. Spread
//! out, N logs' fdatasyncs each force a filesystem journal commit of their
//! own; started together, the kernel can fold them into one.
//!
//! See `docs/durable-storage.md` ("Periodic timers") for the guarantees.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

/// The work a tick starts, run on a task of its own.
pub(super) type Work = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What an entry does when its deadline comes.
pub(super) trait Job: Send + Sync + 'static {
    /// The work for this tick, or `None` when there is nothing to do. Called
    /// on the driver, so it must not block.
    fn start(&self) -> Option<Work>;

    /// Whether the entry is done for good. Only asked of entries put on with
    /// [`detach_aligned`], which have no [`Registration`] to drop. Called on
    /// the driver, so it must not block.
    fn finished(&self) -> bool {
        false
    }
}

/// A log's place on its runtime's sweeper. Dropping it takes the log off.
pub(super) struct Registration {
    entry: Arc<Entry>,
}

impl std::fmt::Debug for Registration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registration")
            .field("interval", &self.entry.interval)
            .finish_non_exhaustive()
    }
}

impl Registration {
    /// Put `job` on the current runtime's sweeper, first due one `interval`
    /// from now. `None` outside a Tokio runtime.
    pub(super) fn register(interval: Duration, job: impl Job) -> Option<Self> {
        let sweeper = Sweeper::current()?;
        let entry = Entry::new(interval, job, Placement::Free);
        sweeper.schedule(Instant::now() + interval, &entry);
        Some(Self { entry })
    }

    /// Put `job` on the current runtime's sweeper with its deadlines on the
    /// runtime's grid for `interval`, so it fires together with every other
    /// aligned entry of that interval. The first deadline is the next grid
    /// point, at most one interval away. `None` outside a Tokio runtime.
    pub(super) fn register_aligned(interval: Duration, job: impl Job) -> Option<Self> {
        let sweeper = Sweeper::current()?;
        let entry = Entry::new(interval, job, Placement::Aligned);
        sweeper.schedule(sweeper.grid_after(Instant::now(), interval), &entry);
        Some(Self { entry })
    }

    /// Take the entry off, and wait for any work it has in flight.
    pub(super) async fn stop(&self) {
        loop {
            let settled = self.entry.settled.notified();
            {
                let mut state = self.entry.state.lock();
                state.stopped = true;
                if !state.in_flight {
                    return;
                }
            }
            settled.await;
        }
    }
}

/// [`Registration::register_aligned`] for a job that ends itself: the sweeper
/// holds it until [`Job::finished`] says so. False outside a Tokio runtime.
#[cfg_attr(not(feature = "raft"), allow(dead_code))]
pub(super) fn detach_aligned(interval: Duration, job: impl Job) -> bool {
    let Some(sweeper) = Sweeper::current() else {
        return false;
    };
    let entry = Entry::new(interval, job, Placement::Detached);
    sweeper.schedule(sweeper.grid_after(Instant::now(), interval), &entry);
    true
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.entry.state.lock().stopped = true;
    }
}

struct Entry {
    interval: Duration,
    job: Box<dyn Job>,
    placement: Placement,
    state: Mutex<EntryState>,
    /// Told when work in flight finishes, for [`Registration::stop`].
    settled: Notify,
}

impl Entry {
    fn new(interval: Duration, job: impl Job, placement: Placement) -> Arc<Self> {
        Arc::new(Self {
            interval,
            job: Box::new(job),
            placement,
            state: Mutex::new(EntryState::default()),
            settled: Notify::new(),
        })
    }

    fn aligned(&self) -> bool {
        !matches!(self.placement, Placement::Free)
    }
}

#[derive(Clone, Copy)]
enum Placement {
    /// One interval after the last deadline fired, held by a [`Registration`].
    Free,
    /// On the grid, held by a [`Registration`].
    Aligned,
    /// On the grid, held by the heap until [`Job::finished`]. Only Raft
    /// frame logs use it.
    #[cfg_attr(not(feature = "raft"), allow(dead_code))]
    Detached,
}

#[derive(Default)]
struct EntryState {
    in_flight: bool,
    stopped: bool,
}

struct Due {
    at: Instant,
    seq: u64,
    entry: Slot,
}

enum Slot {
    Held(Weak<Entry>),
    Owned(Arc<Entry>),
}

impl PartialEq for Due {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.seq) == (other.at, other.seq)
    }
}
impl Eq for Due {}
impl PartialOrd for Due {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Due {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.at, self.seq).cmp(&(other.at, other.seq))
    }
}

/// The deadline heap and its driver, one per runtime.
struct Sweeper {
    runtime: tokio::runtime::Id,
    /// Where every aligned entry's grid starts: its deadlines are this plus
    /// whole intervals.
    origin: Instant,
    heap: Mutex<BinaryHeap<Reverse<Due>>>,
    seq: AtomicU64,
    /// Told when an entry may now be due sooner than the driver is sleeping.
    wake: Notify,
    /// False once the driver task is gone, as when its runtime shuts down.
    alive: AtomicBool,
}

/// The sweepers of the runtimes that have opened logs. Few: one per runtime,
/// and a dead one is replaced on the next lookup.
static SWEEPERS: Mutex<Vec<Arc<Sweeper>>> = Mutex::new(Vec::new());

/// Test for #3899 only: a third of the 250 ms interval per broker number, so
/// three brokers on one disk never flush together.
fn test_phase() -> Duration {
    let digit = std::env::var("FELIX_NODE_ID")
        .ok()
        .and_then(|id| id.chars().last())
        .and_then(|last| last.to_digit(10))
        .unwrap_or(0);
    Duration::from_millis(u64::from(digit % 3) * 83)
}

impl Sweeper {
    fn current() -> Option<Arc<Self>> {
        let handle = tokio::runtime::Handle::try_current().ok()?;
        let runtime = handle.id();
        let mut sweepers = SWEEPERS.lock();
        sweepers.retain(|sweeper| sweeper.alive.load(Ordering::Acquire));
        if let Some(sweeper) = sweepers.iter().find(|sweeper| sweeper.runtime == runtime) {
            return Some(Arc::clone(sweeper));
        }
        let sweeper = Arc::new(Self {
            runtime,
            origin: Instant::now() - test_phase(),
            heap: Mutex::new(BinaryHeap::new()),
            seq: AtomicU64::new(0),
            wake: Notify::new(),
            alive: AtomicBool::new(true),
        });
        // The guard goes in before the first poll: a runtime dropped before
        // the driver ever runs drops the future unpolled, and that must still
        // mark the sweeper dead.
        handle.spawn(Self::drive(Gone(Arc::clone(&sweeper))));
        sweepers.push(Arc::clone(&sweeper));
        Some(sweeper)
    }

    /// The first point of `interval`'s grid strictly after `at`.
    fn grid_after(&self, at: Instant, interval: Duration) -> Instant {
        let step = interval.as_nanos();
        if step == 0 {
            return at;
        }
        let steps = at.saturating_duration_since(self.origin).as_nanos() / step + 1;
        let offset = u64::try_from(steps * step).unwrap_or(u64::MAX);
        self.origin + Duration::from_nanos(offset)
    }

    fn schedule(&self, at: Instant, entry: &Arc<Entry>) {
        let entry_slot = match entry.placement {
            Placement::Detached => Slot::Owned(Arc::clone(entry)),
            Placement::Free | Placement::Aligned => Slot::Held(Arc::downgrade(entry)),
        };
        let due = Due {
            at,
            seq: self.seq.fetch_add(1, Ordering::Relaxed),
            entry: entry_slot,
        };
        let mut heap = self.heap.lock();
        let sooner = heap.peek().is_none_or(|Reverse(head)| at < head.at);
        heap.push(Reverse(due));
        drop(heap);
        if sooner {
            // `notify_one` keeps a permit, so a driver between its peek and
            // its sleep still sees this.
            self.wake.notify_one();
        }
    }

    async fn drive(gone: Gone) {
        let this = &gone.0;
        let mut due = Vec::new();
        loop {
            let now = Instant::now();
            let next = {
                let mut heap = this.heap.lock();
                while let Some(Reverse(head)) = heap.peek()
                    && head.at <= now
                {
                    let Reverse(head) = heap.pop().expect("peeked");
                    due.push(head);
                }
                heap.peek().map(|Reverse(head)| head.at)
            };
            for head in due.drain(..) {
                let entry = match head.entry {
                    Slot::Held(entry) => entry.upgrade(),
                    Slot::Owned(entry) => Some(entry),
                };
                if let Some(entry) = entry {
                    Arc::clone(this).fire(entry, head.at, now);
                }
            }
            match next {
                Some(at) => {
                    tokio::select! {
                        _ = tokio::time::sleep_until(at) => {}
                        _ = this.wake.notified() => {}
                    }
                }
                None => this.wake.notified().await,
            }
        }
    }

    /// Start `entry`'s work for `deadline`, which the driver saw pass at
    /// `fired`. Never waits for the work: that is what keeps one slow log
    /// off the others' deadlines.
    fn fire(self: Arc<Self>, entry: Arc<Entry>, deadline: Instant, fired: Instant) {
        // A panicking check counts as not finished: ending the entry would
        // take the log off periodic sync for good.
        let finished = matches!(entry.placement, Placement::Detached)
            && match std::panic::catch_unwind(AssertUnwindSafe(|| entry.job.finished())) {
                Ok(finished) => finished,
                Err(panic) => {
                    tracing::error!(
                        reason = panic_reason(&*panic),
                        interval_ms = entry.interval.as_millis() as u64,
                        entry = ?Arc::as_ptr(&entry),
                        "a periodic log job panicked in its finished check; keeping it scheduled"
                    );
                    false
                }
            };
        {
            let mut state = entry.state.lock();
            if finished {
                state.stopped = true;
            }
            if state.stopped {
                return;
            }
            // Cannot be in flight here: an entry is back on the heap only
            // once its work is done.
            state.in_flight = true;
        }
        // An aligned entry stays on the grid from its deadline, whatever the
        // driver's lag. One that overran fires off the grid once, and the
        // next grid point after that puts it back.
        let next = if entry.aligned() {
            self.grid_after(deadline, entry.interval)
        } else {
            fired + entry.interval
        };
        let done = Done {
            sweeper: self,
            next,
            entry,
        };
        // A panic in one log's `start` must not take down the driver, which
        // would stop every log on this runtime and leave this entry in flight
        // for `stop` to wait on forever. Dropping `done` puts it back.
        let started = std::panic::catch_unwind(AssertUnwindSafe(|| done.entry.job.start()));
        let work = match started {
            Ok(Some(work)) => work,
            Ok(None) => return,
            Err(panic) => {
                tracing::error!(
                    reason = panic_reason(&*panic),
                    "a periodic log job panicked while starting; retrying next tick"
                );
                return;
            }
        };
        tokio::spawn(async move {
            // Dropped after the work, or in its place if it panics, so the
            // entry is never left in flight.
            let _done = done;
            work.await;
        });
    }
}

fn panic_reason(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic")
}

/// Marks its sweeper dead when the driver future is dropped, polled or not.
struct Gone(Arc<Sweeper>);

impl Drop for Gone {
    fn drop(&mut self) {
        self.0.alive.store(false, Ordering::Release);
    }
}

/// Puts an entry back on the heap when its work ends.
struct Done {
    sweeper: Arc<Sweeper>,
    entry: Arc<Entry>,
    next: Instant,
}

impl Drop for Done {
    fn drop(&mut self) {
        // A tick that overran its interval runs again at once, then keeps the
        // interval from there: one late flush, never a burst.
        let next = self.next.max(Instant::now());
        let stopped = {
            let mut state = self.entry.state.lock();
            state.in_flight = false;
            state.stopped
        };
        self.entry.settled.notify_waiters();
        if !stopped {
            self.sweeper.schedule(next, &self.entry);
        }
    }
}

#[cfg(test)]
mod tests;
