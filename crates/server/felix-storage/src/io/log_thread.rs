//! A thread that belongs to one log and runs one kind of its blocking work:
//! its flushes on one, its appends on another.
//!
//! An `fsync` blocks, and so does a `write` once the kernel throttles a
//! process that dirties pages faster than the device takes them, so neither
//! can run on a reactor thread. Tokio's blocking pool is a poor place for them
//! too. Every `spawn_blocking` goes through one queue shared with reads,
//! rollovers and every other shard's work, so a job waits behind all of them
//! and the dispatch cost climbs with the number of shards busy at once. A
//! thread of the log's own is one channel send and one wake-up away, whatever
//! else the process is doing.
//!
//! The thread starts on the first job and exits after `IDLE` without one, so
//! a broker holding many quiet shards does not hold threads for them. A
//! spinning thread polls for its next job only while jobs keep arriving
//! within the spin window, so a quiet log parks instead of burning the window
//! after every job, and only while the process-wide [`SpinBudget`] has room.
//! See `docs/storage-performance.md` for the measurements.

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak, mpsc};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::oneshot;

/// How long the thread waits for another job before exiting. The same
/// keep-alive the blocking pool uses for its threads.
const IDLE: Duration = Duration::from_secs(10);

/// A job, which sends its own result back, given the count of jobs not yet
/// finished.
type Job = Box<dyn FnOnce(&AtomicUsize) + Send>;

/// A job and when it was sent, which tells the thread how soon it came after
/// the job before, whatever the thread's own wake-up cost.
type Sent = (Instant, Job);

/// Runs one log's jobs of one kind on a dedicated thread, one at a time, in
/// the order they were submitted.
pub(crate) struct LogThread {
    name: String,
    idle: Duration,
    /// How long the thread polls for its next job before parking. See
    /// [`Self::spinning`].
    spin: Duration,
    /// Shared by every log thread in the process, so polling threads never
    /// outnumber what the host has room for however many logs are busy.
    budget: &'static SpinBudget,
    /// Jobs submitted and not yet finished.
    pending: Arc<AtomicUsize>,
    /// Held by whatever is running this log's work: a job, for its whole
    /// run, or a caller working inline ([`Self::try_inline`]). With
    /// `pending`, it is what keeps an inline write from passing a job.
    turn: Arc<Mutex<()>>,
    /// The running thread's queue, if there is a thread. Jobs are only sent
    /// under this lock, and the thread clears it under the same lock before
    /// exiting, so no job can be left behind in a queue nobody reads.
    queue: Arc<Mutex<Option<mpsc::Sender<Sent>>>>,
    /// The thread's polls, by how they ended.
    #[cfg(test)]
    polls: Arc<PollCounts>,
}

impl LogThread {
    pub(crate) fn new(name: impl Into<String>) -> Self {
        Self::with_idle(name, IDLE)
    }

    /// A thread for jobs shorter than a wake-up: after a job it polls for the
    /// next for up to `spin` before parking, as long as the job before came
    /// within `spin` too and the process's [`SpinBudget`] has a slot free.
    /// Back-to-back jobs then pay no wake-up of the thread, and jobs spaced
    /// wider than `spin` pay no polling. The caller always awaits its result:
    /// it is on a runtime worker, which must not spin.
    pub(crate) fn spinning(name: impl Into<String>, spin: Duration) -> Self {
        Self {
            spin,
            ..Self::new(name)
        }
    }

    /// The same thread, polling under `budget` instead of the process's.
    #[cfg(test)]
    fn with_budget(mut self, budget: &'static SpinBudget) -> Self {
        self.budget = budget;
        self
    }

    fn with_idle(name: impl Into<String>, idle: Duration) -> Self {
        Self {
            name: name.into(),
            idle,
            spin: Duration::ZERO,
            budget: SpinBudget::process(),
            pending: Arc::new(AtomicUsize::new(0)),
            turn: Arc::default(),
            queue: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            polls: Arc::default(),
        }
    }

    /// Run `work` behind every job already submitted: on the calling thread
    /// when none is pending, since there is nothing to queue behind, and on
    /// the thread otherwise. For short work that only reads what earlier
    /// jobs left. Skipping the hand-off saves a wake-up of the thread and of
    /// the caller.
    ///
    /// On the calling thread `work` is told it may not wait, and gives `None`
    /// where it would: the caller may be a group thread other groups' tasks
    /// queue behind. It then runs on the thread, told it may. With `inline`
    /// false it always runs on the thread.
    pub(crate) async fn run_behind<T: Send + 'static>(
        &self,
        inline: bool,
        work: impl Fn(bool) -> Option<io::Result<T>> + Send + 'static,
    ) -> io::Result<T> {
        if inline
            && self.pending.load(Ordering::Acquire) == 0
            && let Some(done) = work(false)
        {
            return done;
        }
        self.run(move || {
            work(true).unwrap_or_else(|| Err(io::Error::other("work that may wait gave nothing")))
        })
        .await
    }

    /// The right to run work on the calling thread, granted only while no
    /// job is queued or running: every job takes the turn for its whole run,
    /// so a job submitted meanwhile waits for the guard to drop. The caller
    /// runs its work before giving the guard back, so nothing submitted
    /// after it can land first, and nothing submitted before it can be
    /// passed.
    pub(crate) fn try_inline(&self) -> Option<Inline<'_>> {
        let turn = self.turn.try_lock()?;
        // Under the turn, so a job counted here has not finished, and one
        // not counted yet is submitted after this caller.
        (self.pending.load(Ordering::Acquire) == 0).then_some(Inline { _turn: turn })
    }

    /// Jobs submitted and not yet finished.
    #[cfg(test)]
    pub(crate) fn pending(&self) -> usize {
        self.pending.load(Ordering::Acquire)
    }

    /// Run `work` on the thread and return its result.
    ///
    /// The work owns everything it touches and runs to the end even if the
    /// caller stops waiting, so a caller that gives up does not close a file
    /// under a sync in progress. If no thread can be started the work goes to
    /// the blocking pool instead: durability must not depend on getting a
    /// thread of our own.
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.run_then(move |_| (work(), ()), |()| {}).await
    }

    /// [`Self::run`], with `then` run on the thread after the caller has its
    /// result: work the caller does not wait for. The next job still waits
    /// behind it. `work` is told whether the caller has stopped waiting.
    pub(crate) async fn run_then<T: Send + 'static, A: Send + 'static>(
        &self,
        work: impl FnOnce(&dyn Fn() -> bool) -> (io::Result<T>, A) + Send + 'static,
        then: impl FnOnce(A) + Send + 'static,
    ) -> io::Result<T> {
        let (reply, answer) = oneshot::channel();
        self.pending.fetch_add(1, Ordering::AcqRel);
        let turn = Arc::clone(&self.turn);
        let job: Job = Box::new(move |pending: &AtomicUsize| {
            let _turn = turn.lock();
            let (result, after) = work(&|| reply.is_closed());
            pending.fetch_sub(1, Ordering::AcqRel);
            let _ = reply.send(result);
            then(after);
        });
        // Under a simulator the job runs on the simulated runtime, as if no
        // thread could be started.
        let submitted = if felix_common::blocking::on_runtime() {
            Err(job)
        } else {
            self.submit(job)
        };
        if let Err(job) = submitted {
            // Off the thread, jobs keep their order only through whatever
            // locks they take: the append lock, for appends. Callers that
            // need submission order (a shard's claims) are serialised above.
            let pending = Arc::clone(&self.pending);
            felix_common::blocking::spawn(move || job(&pending))
                .await
                .map_err(io::Error::other)?;
        }
        // The reply is dropped unsent only if the work panicked.
        answer
            .await
            .unwrap_or_else(|_| Err(io::Error::other("the job panicked")))
    }

    /// Run `work` on the thread without waiting for it, behind every job
    /// already submitted. Work that only helps: when no thread can be
    /// started, or under a simulator, it is dropped rather than sent to the
    /// blocking pool, where it would queue ahead of work that matters.
    /// Returns whether it was submitted.
    pub(crate) fn try_detached(&self, work: impl FnOnce() + Send + 'static) -> bool {
        if felix_common::blocking::on_runtime() {
            return false;
        }
        self.pending.fetch_add(1, Ordering::AcqRel);
        let turn = Arc::clone(&self.turn);
        let job: Job = Box::new(move |pending: &AtomicUsize| {
            let _turn = turn.lock();
            work();
            pending.fetch_sub(1, Ordering::AcqRel);
        });
        match self.submit(job) {
            Ok(()) => true,
            Err(_) => {
                self.pending.fetch_sub(1, Ordering::AcqRel);
                false
            }
        }
    }

    /// Hand `job` to the thread, starting one if there is none. Gives the job
    /// back if no thread could be started.
    fn submit(&self, job: Job) -> Result<(), Job> {
        let mut queue = self.queue.lock();
        let job = match queue.as_ref() {
            Some(sender) => match sender.send((Instant::now(), job)) {
                Ok(()) => return Ok(()),
                Err(mpsc::SendError((_, job))) => job,
            },
            None => job,
        };
        let (sender, receiver) = mpsc::channel();
        let slot = Arc::downgrade(&self.queue);
        let pending = Arc::clone(&self.pending);
        let spin = Spin {
            window: self.spin,
            budget: self.budget,
            #[cfg(test)]
            polls: Arc::clone(&self.polls),
        };
        let idle = self.idle;
        let started = std::thread::Builder::new()
            .name(self.name.clone())
            .spawn(move || serve(receiver, slot, &pending, idle, &spin));
        match started {
            Ok(_) => {
                // The thread cannot exit before it takes the lock held here.
                let result = sender
                    .send((Instant::now(), job))
                    .map_err(|mpsc::SendError((_, job))| job);
                *queue = Some(sender);
                result
            }
            Err(err) => {
                tracing::warn!(error = %err, "could not start a log thread; using the blocking pool");
                *queue = None;
                Err(job)
            }
        }
    }
}

impl std::fmt::Debug for LogThread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogThread")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// The turn [`LogThread::try_inline`] gave; jobs wait while it is held.
pub(crate) struct Inline<'a> {
    _turn: parking_lot::MutexGuard<'a, ()>,
}

/// The process-wide cap on log threads polling for their next job at once.
///
/// A poll keeps a core busy for the whole window. Uncapped, every busy log
/// would poll on top of the runtime's one worker per core, and on a small
/// machine they would preempt each other and the workers. Past the cap a
/// thread parks and pays the wake-up instead.
pub(crate) struct SpinBudget {
    cap: usize,
    spinning: AtomicUsize,
}

impl SpinBudget {
    pub(crate) const fn new(cap: usize) -> Self {
        Self {
            cap,
            spinning: AtomicUsize::new(0),
        }
    }

    /// The budget every log thread in the process shares, sized from the
    /// cores the process may use.
    fn process() -> &'static Self {
        static BUDGET: std::sync::OnceLock<SpinBudget> = std::sync::OnceLock::new();
        BUDGET.get_or_init(|| {
            Self::new(spin_cap(
                std::thread::available_parallelism().map_or(1, std::num::NonZero::get),
            ))
        })
    }

    /// A slot to poll in, or `None` if the cap is reached.
    pub(crate) fn enter(&self) -> Option<Spinning<'_>> {
        self.spinning
            .try_update(Ordering::AcqRel, Ordering::Acquire, |now| {
                (now < self.cap).then_some(now + 1)
            })
            .ok()
            .map(|_| Spinning(self))
    }

    /// Threads polling right now.
    #[cfg(test)]
    pub(crate) fn spinning(&self) -> usize {
        self.spinning.load(Ordering::Acquire)
    }
}

/// None under four cores, one under eight, and one per core from eight up.
///
/// On a small host a poller preempts a runtime worker, so few may poll. From
/// eight cores, one per core is as many as could ever poll at once before
/// the cap existed, so those hosts poll as much as they used to.
pub(crate) fn spin_cap(cores: usize) -> usize {
    match cores {
        0..4 => 0,
        4..8 => 1,
        _ => cores,
    }
}

/// A slot in a [`SpinBudget`], given back when dropped.
pub(crate) struct Spinning<'a>(&'a SpinBudget);

impl Drop for Spinning<'_> {
    fn drop(&mut self) {
        self.0.spinning.fetch_sub(1, Ordering::AcqRel);
    }
}

/// How long the thread polls for its next job before parking.
struct Spin {
    window: Duration,
    budget: &'static SpinBudget,
    #[cfg(test)]
    polls: Arc<PollCounts>,
}

#[cfg(test)]
#[derive(Default)]
struct PollCounts {
    /// Polls that found a job.
    caught: std::sync::atomic::AtomicU64,
    /// Polls that ran out the window and parked.
    wasted: std::sync::atomic::AtomicU64,
    /// Polls skipped because the budget was full.
    refused: std::sync::atomic::AtomicU64,
}

/// The thread body. Returns when the log is dropped, or after `IDLE` with
/// nothing to do.
fn serve(
    queue: mpsc::Receiver<Sent>,
    slot: Weak<Mutex<Option<mpsc::Sender<Sent>>>>,
    pending: &AtomicUsize,
    idle: Duration,
    spin: &Spin,
) {
    // Whether the last job was sent within the window after the one before
    // it finished. A job that came later says the log is not that busy, and
    // the next one will likely be late too: polling for it would burn the
    // whole window for nothing. Measured from the send, so a slow wake-up
    // does not keep a busy log parking.
    let mut busy = false;
    let mut finished = Instant::now();
    loop {
        let polled = if busy { poll(&queue, spin) } else { None };
        let (sent, job) = match polled.map_or_else(|| queue.recv_timeout(idle), Ok) {
            Ok(job) => job,
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let Some(slot) = slot.upgrade() else { return };
                let mut sender = slot.lock();
                // A job may have been sent since the timeout fired. With the
                // lock held nothing more can arrive, so an empty queue here
                // is safe to walk away from.
                match queue.try_recv() {
                    Ok(job) => job,
                    Err(_) => {
                        *sender = None;
                        return;
                    }
                }
            }
        };
        busy = sent.saturating_duration_since(finished) < spin.window;
        // A panic is this job's failure, not the thread's: if it took the
        // thread down, jobs already queued behind it would fail with it.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job(pending)));
        finished = Instant::now();
    }
}

/// The next job, if one arrives within the spin window. With the budget
/// full it does not poll at all, and the thread parks.
fn poll(queue: &mpsc::Receiver<Sent>, spin: &Spin) -> Option<Sent> {
    let Some(_slot) = spin.budget.enter() else {
        #[cfg(test)]
        spin.polls.refused.fetch_add(1, Ordering::Relaxed);
        return None;
    };
    let started = Instant::now();
    loop {
        match queue.try_recv() {
            Ok(job) => {
                #[cfg(test)]
                spin.polls.caught.fetch_add(1, Ordering::Relaxed);
                return Some(job);
            }
            Err(mpsc::TryRecvError::Empty) if started.elapsed() < spin.window => {
                std::hint::spin_loop();
            }
            Err(mpsc::TryRecvError::Empty) => {
                #[cfg(test)]
                spin.polls.wasted.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            Err(mpsc::TryRecvError::Disconnected) => return None,
        }
    }
}

#[cfg(test)]
mod tests;
