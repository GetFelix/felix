//! Device flushes submitted to `io_uring` instead of a blocking thread.
//!
//! Every other way of issuing an `fsync` from async Rust hands the call to a
//! thread and waits for it to come back: `spawn_blocking` uses the shared pool,
//! a dedicated flusher uses one warm thread. Both keep a reactor thread free,
//! which is the point, and both cost two thread wake-ups per flush.
//!
//! `IORING_OP_FSYNC` removes the hand-off rather than making it cheaper. The
//! request goes into a submission queue, the kernel performs it, and a
//! completion arrives. No thread is parked for the duration, and — unlike
//! running the sync inline — the `await` is still a yield point, so background
//! work like rollover and retention still gets scheduled.
//!
//! One ring serves the whole process. Flushes are already serialised per log by
//! the group-commit lock, so the concurrency that matters here is *across* logs:
//! a broker with fifty shards can have fifty flushes outstanding, and on the
//! blocking pool that is fifty threads. Here it is one ring and one thread.
//!
//! That thread spends its life blocked in `submit_and_wait`, so a request that
//! arrives while other flushes are in flight has to wake it, or it sits in the
//! channel until one of them completes and one log's slow sync delays every
//! other log's. Callers ring an eventfd the thread keeps a poll armed on.
//!
//! **Measured expectations, so nobody is surprised.** On a 4-way NVMe RAID0 the
//! hand-off is about 9% of a flush (583µs with it, 530µs without), and the
//! device itself sustains ~1,346 MB/s against Felix's ~940 MB/s. This is not a
//! throughput fix; it removes a hand-off that should not be there on a
//! Linux-only server, and the dividend is small. See #547 and #548.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::io::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, OnceLock};

use io_uring::{IoUring, opcode, types};
use tokio::sync::oneshot;

use super::OnFailure;
use crate::fs::File;

/// How many flushes may be outstanding in the ring at once.
///
/// One per shard log is the shape to size for; a broker with more shards than
/// this simply queues, which is what the blocking pool did anyway.
const RING_ENTRIES: u32 = 256;

/// Operations in flight at once, leaving a slot for the wake poll. Requests
/// past this wait in the service thread's backlog until completions free a
/// slot. A full ring must never become an I/O error: a failed flush poisons
/// its log.
const MAX_IN_FLIGHT: usize = RING_ENTRIES as usize - 1;

static RING: OnceLock<Option<Ring>> = OnceLock::new();
/// Flush ids start at 1; this one marks the wake poll's completion.
const WAKE_ID: u64 = 0;
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// The process-wide ring's submission side; the service thread owns the rest.
struct Ring {
    tx: std::sync::mpsc::Sender<Submission>,
    wake: Arc<Wake>,
    /// An errno the service thread reports in place of its next submit.
    #[cfg(test)]
    submit_fault: Arc<std::sync::atomic::AtomicI32>,
    /// Makes the service thread panic the next time it reaps.
    #[cfg(test)]
    panic_fault: Arc<AtomicBool>,
}

/// Interrupts the service thread's wait when a request is queued.
struct Wake {
    fd: OwnedFd,
    /// Set by the first caller to signal since the thread last drained the
    /// channel, so a burst of requests costs one eventfd write, not one each.
    pending: AtomicBool,
}

impl Wake {
    fn new() -> io::Result<Self> {
        // Non-blocking, so resetting an already-zero counter returns instead
        // of parking the service thread.
        // Safety: plain syscall; the result is checked before use.
        let raw = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // Safety: `raw` is a fresh descriptor nothing else owns.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        Ok(Self {
            fd,
            pending: AtomicBool::new(false),
        })
    }

    /// Call after queueing. Pairs with the fence in the service loop: either
    /// the thread's drain sees the request, or this sees `pending` cleared and
    /// writes.
    fn signal(&self) {
        fence(Ordering::SeqCst);
        if self.pending.swap(true, Ordering::SeqCst) {
            return;
        }
        let one: u64 = 1;
        // Safety: writes 8 bytes from a live local. Can only fail if the
        // counter would overflow, and then the thread is already woken.
        unsafe { libc::write(self.fd.as_raw_fd(), (&raw const one).cast(), 8) };
    }

    /// Reset the counter, so the next poll waits for a new signal.
    fn consume(&self) {
        let mut count: u64 = 0;
        // Safety: reads 8 bytes into a live local.
        unsafe { libc::read(self.fd.as_raw_fd(), (&raw mut count).cast(), 8) };
    }

    /// Arm a one-shot poll that completes once the eventfd is signalled.
    fn arm(&self, uring: &mut IoUring) {
        let entry = opcode::PollAdd::new(types::Fd(self.fd.as_raw_fd()), libc::POLLIN as u32)
            .build()
            .user_data(WAKE_ID);
        // Safety: the eventfd lives as long as the ring's thread. The queue
        // has room: at most `MAX_IN_FLIGHT` other entries are outstanding.
        let _ = unsafe { uring.submission().push(&entry) };
    }
}

/// One flush waiting to be pushed into the ring, and where to send its result.
///
/// Owns the file until the completion arrives. A caller that stops waiting
/// would otherwise close the descriptor under an in-flight sync, and the
/// kernel could hand the number to an unrelated file.
///
/// Dropped unanswered (the service thread unwinding, the channel closing),
/// its hook runs as a failure. It is declared before `reply` so it drops
/// first, and the log is stopped before the waiter hears.
struct Submission {
    file: Arc<File>,
    op: Op,
    on_failure: Option<OnFailure>,
    reply: oneshot::Sender<io::Result<()>>,
    /// An errno reported in place of the kernel's result.
    #[cfg(test)]
    fail_with: i32,
}

#[derive(Clone, Copy)]
enum Op {
    Fsync,
    /// Completes when the descriptor becomes readable. Tests use it on a pipe
    /// to hold an operation in the ring for as long as they like.
    #[cfg(test)]
    PollReadable,
}

/// Operations the kernel may still be using, keyed by flush id.
type Waiting = HashMap<u64, InFlight>;

/// One operation in the ring. The reply and hook are taken when a submit
/// error fails it early; the file stays until the completion is reaped.
struct InFlight {
    _file: Arc<File>,
    reply: Option<oneshot::Sender<io::Result<()>>>,
    on_failure: Option<OnFailure>,
    #[cfg(test)]
    fail_with: i32,
}

impl InFlight {
    fn complete(&mut self, outcome: io::Result<()>) {
        if let Some(reply) = self.reply.take() {
            complete(reply, self.on_failure.take(), outcome);
        }
    }
}

/// An operation dropped before its completion was handled, as when the
/// service thread panics, fails like one the kernel failed: it may have
/// failed and used up the file's writeback error.
impl Drop for InFlight {
    fn drop(&mut self) {
        self.complete(Err(io::Error::other(
            "the io_uring flusher dropped an fsync without answering it",
        )));
    }
}

/// Report an outcome, running the failure hook first so the log is stopped
/// before any waiter hears about it, and whether or not one still listens.
/// The hook is dropped here either way, before the reply.
fn complete(
    reply: oneshot::Sender<io::Result<()>>,
    on_failure: Option<OnFailure>,
    outcome: io::Result<()>,
) {
    if let Some(on_failure) = on_failure {
        on_failure.answer(&outcome);
    }
    let _ = reply.send(outcome);
}

/// The next fsync of `target` waits on `gate` becoming readable instead,
/// then fails with `errno`. Holds a flush in the ring as long as a test
/// likes, and fails it where it is reaped.
#[cfg(test)]
pub(crate) fn hold_and_fail_next_fsync(target: Arc<File>, gate: Arc<File>, errno: i32) {
    *HELD.lock().expect("held") = Some((target, gate, errno));
}

/// The file whose fsync to hold, the gate to hold it on, and the errno.
#[cfg(test)]
type Held = (Arc<File>, Arc<File>, i32);

#[cfg(test)]
static HELD: std::sync::Mutex<Option<Held>> = std::sync::Mutex::new(None);

/// Whether flushes should go through `io_uring`.
///
/// `FELIX_STORAGE_IO_URING=1`. Off by default: the kernel floor is 5.1 for
/// `IORING_OP_FSYNC`, and a broker that cannot build a ring must keep working,
/// so this stays opt-in until it has run somewhere real.
pub(crate) fn enabled() -> bool {
    #[cfg(test)]
    if FORCED.load(Ordering::SeqCst) > 0 {
        return true;
    }
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("FELIX_STORAGE_IO_URING")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    })
}

/// While one is held, every log's flushes go through the ring whatever the
/// environment says. For tests that must cover this path; a test running
/// alongside simply flushes through the ring too, which is a correct path.
#[cfg(test)]
pub(crate) struct ForceForTests(());

#[cfg(test)]
static FORCED: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
impl ForceForTests {
    pub(crate) fn hold() -> Self {
        FORCED.fetch_add(1, Ordering::SeqCst);
        Self(())
    }
}

#[cfg(test)]
impl Drop for ForceForTests {
    fn drop(&mut self) {
        FORCED.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Whether a ring could be (or has been) built in this process.
#[cfg(test)]
pub(crate) fn available() -> bool {
    ring().is_some()
}

/// For tests that need the ring: whether it is here, skipping otherwise.
#[cfg(test)]
pub(crate) fn available_or_required() -> bool {
    available() || {
        skip_without_ring();
        false
    }
}

/// Note a test skipped for want of a ring, or panic when
/// `FELIX_TEST_REQUIRE_IO_URING=1` says CI has one.
#[cfg(test)]
pub(crate) fn skip_without_ring() {
    let required = std::env::var("FELIX_TEST_REQUIRE_IO_URING").is_ok_and(|v| v == "1");
    assert!(
        !required,
        "FELIX_TEST_REQUIRE_IO_URING=1 but io_uring is unavailable"
    );
    eprintln!("io_uring is unavailable here; skipping");
}

/// `fdatasync` the file through the ring.
///
/// `None` means the ring is unavailable and the caller should use its own
/// fallback; nothing was attempted and `on_failure` does not run. Otherwise
/// `on_failure` runs on any failure, even if this future was dropped, and is
/// dropped no earlier than the ring's answer.
pub(crate) async fn fsync(file: Arc<File>, on_failure: OnFailure) -> Option<io::Result<()>> {
    // Checked first so a missing ring falls back before the fault hooks run:
    // the fallback runs them itself. A file in memory has no descriptor to
    // give the ring.
    let Some(ring) = ring().filter(|_| super::os_file(&file).is_some()) else {
        on_failure.withdraw();
        return None;
    };
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    {
        crate::fault::refresh();
        if let Some(delay) = crate::fault::fsync_delay() {
            tokio::time::sleep(delay).await;
        }
        if let Some(err) = crate::fault::injected_failure(super::IoSite::Segment) {
            let outcome = Err(err);
            on_failure.answer(&outcome);
            return Some(outcome);
        }
    }
    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    if let Some(os) = super::os_file(&file) {
        super::power_loss::observe_file(os, super::SyncKind::Uring);
    }
    submit_to(ring, file, Op::Fsync, Some(on_failure)).await
}

/// Wait through the ring for `file` to become readable.
#[cfg(test)]
async fn poll_readable(file: Arc<File>) -> Option<io::Result<()>> {
    submit_to(ring()?, file, Op::PollReadable, None).await
}

async fn submit_to(
    ring: &Ring,
    file: Arc<File>,
    op: Op,
    mut on_failure: Option<OnFailure>,
) -> Option<io::Result<()>> {
    let (reply, wait) = oneshot::channel();
    if let Some(on_failure) = on_failure.as_mut() {
        on_failure.submitted();
    }
    #[allow(unused_mut)]
    let mut submission = Submission {
        file,
        op,
        reply,
        on_failure,
        #[cfg(test)]
        fail_with: 0,
    };
    #[cfg(test)]
    {
        let mut held = HELD.lock().expect("held");
        if matches!(op, Op::Fsync)
            && let Some((target, gate, errno)) =
                held.take_if(|(target, ..)| Arc::ptr_eq(target, &submission.file))
        {
            drop(target);
            submission.file = gate;
            submission.op = Op::PollReadable;
            submission.fail_with = errno;
        }
    }
    // A send failure means the service thread is gone, which is the same
    // situation as no ring at all. Whatever this log had in the ring went
    // with the thread and poisoned it before freeing its gate, so a fallback
    // reached here has no unanswered fsync of this log behind it.
    if let Err(unsent) = ring.tx.send(submission) {
        if let Some(on_failure) = unsent.0.on_failure {
            on_failure.withdraw();
        }
        return None;
    }
    ring.wake.signal();
    match wait.await {
        Ok(outcome) => Some(outcome),
        Err(_) => Some(Err(io::Error::other("io_uring service thread stopped"))),
    }
}

/// Start the ring and its service thread, once.
///
/// Returns `None` if the ring cannot be created — an old kernel, or a
/// container that forbids the syscall. The caller falls back to the blocking
/// path rather than failing the publish: a durability mechanism must not
/// depend on an optimisation being available.
fn ring() -> Option<&'static Ring> {
    RING.get_or_init(Ring::start).as_ref()
}

impl Ring {
    fn start() -> Option<Self> {
        let uring = match IoUring::new(RING_ENTRIES) {
            Ok(uring) => uring,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "io_uring unavailable; device flushes stay on the blocking pool"
                );
                return None;
            }
        };
        let wake = match Wake::new() {
            Ok(wake) => Arc::new(wake),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "eventfd unavailable; device flushes stay on the blocking pool"
                );
                return None;
            }
        };
        let (tx, rx) = std::sync::mpsc::channel::<Submission>();
        #[cfg(test)]
        let submit_fault = Arc::new(std::sync::atomic::AtomicI32::new(0));
        #[cfg(test)]
        let panic_fault = Arc::new(AtomicBool::new(false));
        let service = Service {
            uring,
            wake: Arc::clone(&wake),
            rx,
            waiting: Waiting::new(),
            backlog: VecDeque::new(),
            #[cfg(test)]
            submit_fault: Arc::clone(&submit_fault),
            #[cfg(test)]
            panic_fault: Arc::clone(&panic_fault),
        };
        std::thread::Builder::new()
            .name("felix-uring-fsync".into())
            .spawn(move || service.run())
            .ok()?;
        Some(Ring {
            tx,
            wake,
            #[cfg(test)]
            submit_fault,
            #[cfg(test)]
            panic_fault,
        })
    }
}

/// The service thread's state. Owned exclusively by that thread: the
/// submission and completion queues are not safe to touch from several.
struct Service {
    uring: IoUring,
    wake: Arc<Wake>,
    rx: std::sync::mpsc::Receiver<Submission>,
    waiting: Waiting,
    backlog: VecDeque<Submission>,
    #[cfg(test)]
    submit_fault: Arc<std::sync::atomic::AtomicI32>,
    #[cfg(test)]
    panic_fault: Arc<AtomicBool>,
}

impl Service {
    fn run(mut self) {
        // The wake poll is always armed, so the wait below returns on either a
        // completion or a newly queued request.
        self.wake.arm(&mut self.uring);
        loop {
            // Cleared before draining: a request queued after the drain
            // signals again and ends the next wait.
            self.wake.pending.store(false, Ordering::SeqCst);
            fence(Ordering::SeqCst);
            self.backlog.extend(self.rx.try_iter());
            while self.waiting.len() < MAX_IN_FLIGHT {
                let Some(submission) = self.backlog.pop_front() else {
                    break;
                };
                if let Err(submission) = push(&mut self.uring, &mut self.waiting, submission) {
                    // The queue drains on the submit below.
                    self.backlog.push_front(submission);
                    break;
                }
            }

            let submitted = self.submit_and_wait();
            if let Err(err) = &submitted {
                self.on_submit_error(err);
            }
            let reaped = self.reap();
            if submitted.is_err() && reaped == 0 {
                // A ring that keeps refusing must not become a busy loop.
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
    }

    fn submit_and_wait(&mut self) -> io::Result<usize> {
        #[cfg(test)]
        {
            let errno = self.submit_fault.swap(0, Ordering::SeqCst);
            if errno != 0 {
                return Err(io::Error::from_raw_os_error(errno));
            }
        }
        self.uring.submit_and_wait(1)
    }

    /// A failed `io_uring_enter` leaves every entry the kernel already took
    /// in flight, and every entry it did not take in the submission queue for
    /// the next submit. Either way the kernel may still use the descriptor, so
    /// each file stays in `waiting` until its completion is reaped.
    fn on_submit_error(&mut self, err: &io::Error) {
        // Interrupted, or the kernel asking for completions to be reaped
        // before it takes more: nothing failed, so collect and go round.
        if err.kind() == io::ErrorKind::Interrupted
            || matches!(err.raw_os_error(), Some(libc::EAGAIN | libc::EBUSY))
        {
            return;
        }
        // Otherwise the ring cannot be trusted to report what happened, and
        // nothing outstanding can be called durable.
        let fail = || Err(io::Error::new(err.kind(), err.to_string()));
        for in_flight in self.waiting.values_mut() {
            in_flight.complete(fail());
        }
        // Never pushed, so these are safe to drop. Failing them now keeps a
        // ring whose slots are all held by failed entries from parking them.
        for submission in self.backlog.drain(..) {
            complete(submission.reply, submission.on_failure, fail());
        }
    }

    /// Deliver every available completion and release its file.
    fn reap(&mut self) -> usize {
        let completions: Vec<(u64, i32)> = self
            .uring
            .completion()
            .map(|cqe| (cqe.user_data(), cqe.result()))
            .collect();
        #[cfg(test)]
        assert!(
            !self.panic_fault.swap(false, Ordering::SeqCst),
            "injected io_uring service thread panic"
        );
        for &(id, result) in &completions {
            if id == WAKE_ID {
                self.wake.consume();
                self.wake.arm(&mut self.uring);
                continue;
            }
            if let Some(mut in_flight) = self.waiting.remove(&id) {
                #[cfg(test)]
                let result = if in_flight.fail_with != 0 {
                    -in_flight.fail_with
                } else {
                    result
                };
                in_flight.complete(if result < 0 {
                    Err(io::Error::from_raw_os_error(-result))
                } else {
                    Ok(())
                });
            }
        }
        completions.len()
    }
}

/// Queue one operation, or hand it back if the submission queue is full.
fn push(
    uring: &mut IoUring,
    waiting: &mut Waiting,
    submission: Submission,
) -> Result<(), Submission> {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    // `DATASYNC`, matching `io::sync_data` on the blocking path: an append
    // changes data and size, not the metadata a full fsync also writes.
    let fd = types::Fd(
        super::os_file(&submission.file)
            .expect("only files with a descriptor are submitted")
            .as_raw_fd(),
    );
    let entry = match submission.op {
        Op::Fsync => opcode::Fsync::new(fd)
            .flags(types::FsyncFlags::DATASYNC)
            .build(),
        #[cfg(test)]
        Op::PollReadable => opcode::PollAdd::new(fd, libc::POLLIN as u32).build(),
    }
    .user_data(id);
    // Safety: `waiting` keeps the `File` alive until its completion is
    // collected, so the descriptor stays open for the whole operation.
    let pushed = unsafe { uring.submission().push(&entry).is_ok() };
    if !pushed {
        return Err(submission);
    }
    waiting.insert(
        id,
        InFlight {
            _file: submission.file,
            reply: Some(submission.reply),
            on_failure: submission.on_failure,
            #[cfg(test)]
            fail_with: submission.fail_with,
        },
    );
    Ok(())
}

#[cfg(test)]
mod tests;
