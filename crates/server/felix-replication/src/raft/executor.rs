//! Threads that run Raft groups' tasks, a few groups to a thread.
//!
//! openraft spawns its tasks on the runtime it is started from. A group
//! started on one of these threads keeps its core, state machine worker,
//! IO forwarder and replication streams there, so a wake between them is
//! a local queue push instead of a cross-thread unpark, and one unpark
//! serves every ready group on the thread. See docs/per-shard-raft.md,
//! "Group threads".

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod tests;

/// How long a thread's busy share is measured over before placement uses
/// it. Shorter would let one wake-up in a burst of opens skew placement.
const SAMPLE_EVERY: Duration = Duration::from_secs(1);

/// Busy shares are kept in thousandths of the thread's time.
const SHARE_SCALE: u64 = 1000;

/// A thread less than one step busier than the least busy counts as equally
/// busy, and placement falls back to the group count.
const SHARE_STEP: u64 = SHARE_SCALE / 8;

/// A fixed set of group threads. Stops them when dropped.
pub(crate) struct GroupThreads {
    threads: Vec<GroupThread>,
    stop: CancellationToken,
    sample_every: Duration,
    sample: parking_lot::Mutex<Sample>,
}

struct GroupThread {
    handle: Handle,
    placed: Arc<AtomicUsize>,
    busy: Arc<Busy>,
}

/// How long a thread has spent running tasks, kept by its runtime's park
/// and unpark hooks.
#[derive(Default)]
struct Busy {
    /// Nanoseconds spent unparked, up to the last park.
    nanos: AtomicU64,
    /// When the thread last unparked, in nanoseconds from `base`.
    since: AtomicU64,
}

/// Each thread's busy share over the last sample, out of `SHARE_SCALE`.
struct Sample {
    at: Instant,
    nanos: Vec<u64>,
    share: Vec<u64>,
    /// Groups placed on each thread since the sample. Each counts as one
    /// step of share until the next sample measures it, so a burst of opens
    /// inside one window spreads instead of all landing on one thread.
    since: Vec<u64>,
}

/// A group's place on a thread. Dropping it frees the place.
pub(crate) struct Placed {
    handle: Handle,
    placed: Arc<AtomicUsize>,
}

impl GroupThreads {
    /// Start `count` threads. `count` must be at least one.
    pub(crate) fn start(count: usize) -> std::io::Result<Self> {
        Self::start_named(count, "felix-raft-group")
    }

    /// [`Self::start`], with threads named `{name}-{n}`.
    pub(crate) fn start_named(count: usize, name: &str) -> std::io::Result<Self> {
        Self::start_sampling(count, name, SAMPLE_EVERY)
    }

    fn start_sampling(count: usize, name: &str, sample_every: Duration) -> std::io::Result<Self> {
        let base = Instant::now();
        // Built up in place, so a thread that fails to start drops the
        // pool and stops the ones already started.
        let mut pool = Self {
            threads: Vec::with_capacity(count),
            stop: CancellationToken::new(),
            sample_every,
            sample: parking_lot::Mutex::new(Sample {
                at: base,
                nanos: vec![0; count],
                share: vec![0; count],
                since: vec![0; count],
            }),
        };
        for at in 0..count {
            let busy = Arc::new(Busy::default());
            let (parks, unparks) = (Arc::clone(&busy), Arc::clone(&busy));
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .on_thread_unpark(move || {
                    unparks.since.store(nanos_since(base), Ordering::Relaxed);
                })
                .on_thread_park(move || {
                    let ran = nanos_since(base).saturating_sub(parks.since.load(Ordering::Relaxed));
                    parks.nanos.fetch_add(ran, Ordering::Relaxed);
                })
                .build()?;
            let handle = runtime.handle().clone();
            let stopped = pool.stop.clone();
            std::thread::Builder::new()
                .name(format!("{name}-{at}"))
                // The runtime is dropped here, off any async context, once
                // the stop comes. Tasks still on it are dropped with it.
                .spawn(move || runtime.block_on(stopped.cancelled()))?;
            pool.threads.push(GroupThread {
                handle,
                placed: Arc::default(),
                busy,
            });
        }
        Ok(pool)
    }

    /// Diagnostics (#3808): every thread's runtime.
    pub(crate) fn diag_handles(&self) -> Vec<Handle> {
        self.threads
            .iter()
            .map(|thread| thread.handle.clone())
            .collect()
    }

    /// A place on the least busy thread, and of those within a step of it
    /// the one with the fewest groups. Groups never move, since tasks
    /// cannot, so placing new ones is the only balancing: a thread a hot
    /// group keeps busy takes no more groups while a quieter one has room.
    pub(crate) fn place(&self) -> Placed {
        let mut sample = self.sample.lock();
        let now = Instant::now();
        let window = now.duration_since(sample.at);
        if window >= self.sample_every {
            let window = window.as_nanos().max(1) as u64;
            for (at, thread) in self.threads.iter().enumerate() {
                let nanos = thread.busy.nanos.load(Ordering::Relaxed);
                let ran = nanos.saturating_sub(sample.nanos[at]);
                sample.share[at] = ran.saturating_mul(SHARE_SCALE) / window;
                sample.nanos[at] = nanos;
                sample.since[at] = 0;
            }
            sample.at = now;
        }
        let at = least_busy(&sample, |at| {
            self.threads[at].placed.load(Ordering::Acquire)
        });
        sample.since[at] += 1;
        let thread = &self.threads[at];
        thread.placed.fetch_add(1, Ordering::AcqRel);
        Placed {
            handle: thread.handle.clone(),
            placed: Arc::clone(&thread.placed),
        }
    }

    /// Stop every thread. Tasks still on them are dropped.
    pub(crate) fn stop(&self) {
        self.stop.cancel();
    }

    /// Takes a sample now with the given shares, as if measured, so a test
    /// does not depend on how long the threads ran.
    #[cfg(test)]
    fn set_shares(&self, share: &[u64]) {
        let mut sample = self.sample.lock();
        sample.share = share.to_vec();
        sample.since = vec![0; share.len()];
        sample.at = Instant::now();
    }

    /// Groups placed on each thread.
    #[cfg(test)]
    pub(crate) fn placed(&self) -> Vec<usize> {
        self.threads
            .iter()
            .map(|thread| thread.placed.load(Ordering::Acquire))
            .collect()
    }
}

/// The thread to place on: of those less than a step busier than the least
/// busy, counting groups placed since the sample, the one with the fewest
/// groups. Recent groups count no more than the thread holds, so ones that
/// closed again are not counted.
fn least_busy(sample: &Sample, placed: impl Fn(usize) -> usize) -> usize {
    let busy = |at: usize| {
        let recent = sample.since[at].min(placed(at) as u64);
        sample.share[at] + recent * SHARE_STEP
    };
    let threads = 0..sample.share.len();
    let least = threads
        .clone()
        .map(busy)
        .min()
        .expect("at least one group thread");
    threads
        .filter(|&at| busy(at) < least + SHARE_STEP)
        .min_by_key(|&at| placed(at))
        .expect("the least busy thread qualifies")
}

fn nanos_since(base: Instant) -> u64 {
    base.elapsed().as_nanos() as u64
}

impl Drop for GroupThreads {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Placed {
    pub(crate) fn handle(&self) -> &Handle {
        &self.handle
    }
}

impl Drop for Placed {
    fn drop(&mut self) {
        self.placed.fetch_sub(1, Ordering::AcqRel);
    }
}
