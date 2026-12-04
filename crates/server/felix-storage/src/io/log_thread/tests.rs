use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

#[tokio::test]
async fn the_result_of_the_work_reaches_the_caller() {
    let flusher = LogThread::new("test-flush");
    flusher.run(|| Ok(())).await.expect("ok");
    let err = flusher
        .run(|| Err::<(), _>(io::Error::other("device gone")))
        .await
        .expect_err("the failure must be reported");
    assert_eq!(err.to_string(), "device gone");
    // A failed flush does not take the thread with it.
    flusher.run(|| Ok(())).await.expect("ok after a failure");
}

#[tokio::test]
async fn work_runs_off_the_calling_thread() {
    let flusher = LogThread::new("test-flush");
    let caller = std::thread::current().id();
    let (tx, rx) = std::sync::mpsc::channel();
    flusher
        .run(move || {
            let _ = tx.send(std::thread::current().id());
            Ok(())
        })
        .await
        .expect("run");
    assert_ne!(rx.recv().expect("thread id"), caller);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_callers_are_served_one_at_a_time() {
    let flusher = Arc::new(LogThread::new("test-flush"));
    let running = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();
    for _ in 0..64 {
        let flusher = Arc::clone(&flusher);
        let running = Arc::clone(&running);
        let done = Arc::clone(&done);
        tasks.push(tokio::spawn(async move {
            flusher
                .run(move || {
                    assert_eq!(
                        running.fetch_add(1, Ordering::SeqCst),
                        0,
                        "overlapping flushes"
                    );
                    std::thread::sleep(Duration::from_micros(50));
                    running.fetch_sub(1, Ordering::SeqCst);
                    done.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
                .await
        }));
    }
    for task in tasks {
        task.await.expect("join").expect("run");
    }
    assert_eq!(done.load(Ordering::SeqCst), 64);
}

/// A caller that gives up must not stop the work, or a later flush that
/// finds nothing to do would be trusting a sync that never happened.
#[tokio::test]
async fn an_abandoned_call_still_runs_its_work() {
    let flusher = LogThread::new("test-flush");
    let (started_tx, started) = std::sync::mpsc::channel();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (ran_tx, ran) = std::sync::mpsc::channel();
    let call = flusher.run(move || {
        let _ = started_tx.send(());
        let _ = held.recv();
        let _ = ran_tx.send(());
        Ok(())
    });
    let abandoned = tokio::time::timeout(Duration::from_millis(20), call).await;
    assert!(abandoned.is_err(), "the call should still be waiting");
    started.recv().expect("the work started");
    release.send(()).expect("release");
    ran.recv_timeout(Duration::from_secs(5))
        .expect("the work finished after its caller left");
    flusher
        .run(|| Ok(()))
        .await
        .expect("the thread still serves");
}

#[tokio::test]
async fn a_panicking_job_is_reported_and_the_thread_keeps_serving() {
    let flusher = LogThread::new("test-flush");
    let err = flusher
        .run(|| -> io::Result<()> { panic!("injected") })
        .await
        .expect_err("a panic is a failed flush");
    assert!(err.to_string().contains("panicked"), "{err}");
    flusher.run(|| Ok(())).await.expect("the next flush");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_queued_behind_a_panicking_one_still_runs() {
    let flusher = Arc::new(LogThread::new("test-flush"));
    let (started_tx, started) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let first = {
        let flusher = Arc::clone(&flusher);
        tokio::spawn(async move {
            flusher
                .run(move || -> io::Result<()> {
                    started_tx.send(()).expect("started");
                    release_rx.recv().expect("release");
                    panic!("injected")
                })
                .await
        })
    };
    started.recv().expect("the first flush started");
    // Queued on the same thread while the first is still running.
    let second = {
        let flusher = Arc::clone(&flusher);
        tokio::spawn(async move { flusher.run(|| Ok(())).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    release.send(()).expect("release");

    assert!(first.await.expect("task").is_err(), "the panic is reported");
    second
        .await
        .expect("task")
        .expect("a healthy flush queued behind a panic is not failed with it");
}

#[test]
fn the_thread_exits_when_the_log_is_dropped() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let flusher = LogThread::new("test-flush");
    let (tx, rx) = std::sync::mpsc::channel();
    runtime
        .block_on(flusher.run(move || {
            // Dropped when the thread's stack unwinds on exit.
            struct Exit(std::sync::mpsc::Sender<()>);
            impl Drop for Exit {
                fn drop(&mut self) {
                    let _ = self.0.send(());
                }
            }
            thread_local!(static EXIT: std::cell::RefCell<Option<Exit>> = const { std::cell::RefCell::new(None) });
            EXIT.with(|exit| *exit.borrow_mut() = Some(Exit(tx)));
            Ok(())
        }))
        .expect("run");
    drop(flusher);
    rx.recv_timeout(Duration::from_secs(5))
        .expect("the flush thread outlived its log");
}

#[tokio::test]
async fn an_idle_thread_exits_and_the_next_flush_starts_another() {
    let flusher = LogThread::with_idle("test-flush", Duration::from_millis(5));
    let first = thread_of(&flusher).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        flusher.queue.lock().is_none(),
        "the idle thread should have exited"
    );
    assert_ne!(thread_of(&flusher).await, first);
}

/// A flush submitted just as the thread decides it is idle must still run.
/// Losing it would fail a durable append for no reason at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_racing_the_idle_exit_is_not_lost() {
    let flusher = LogThread::with_idle("test-flush", Duration::from_micros(200));
    for round in 0..2_000u32 {
        // Land submissions on both sides of the idle deadline.
        std::thread::sleep(Duration::from_micros(150 + u64::from(round % 100)));
        flusher
            .run(|| Ok(()))
            .await
            .unwrap_or_else(|err| panic!("round {round}: {err}"));
    }
}

async fn thread_of(flusher: &LogThread) -> std::thread::ThreadId {
    let (tx, rx) = std::sync::mpsc::channel();
    flusher
        .run(move || {
            let _ = tx.send(std::thread::current().id());
            Ok(())
        })
        .await
        .expect("run");
    rx.recv().expect("thread id")
}

/// The round trip a flush pays before and after the sync itself, against the
/// blocking pool it replaces. The work is a no-op, so this is dispatch cost
/// only. Run with:
/// `cargo test --release -p felix-storage --lib dispatch_overhead -- --ignored --nocapture`
#[test]
#[ignore = "timing measurement, not a correctness check"]
fn dispatch_overhead() {
    const ROUNDS: usize = 20_000;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .expect("runtime");
    for logs in [1usize, 8, 32] {
        for pool in [true, false] {
            let latencies = runtime.block_on(async {
                let mut tasks = Vec::new();
                for _ in 0..logs {
                    tasks.push(tokio::spawn(async move {
                        let flusher = LogThread::new("bench-flush");
                        let mut samples = Vec::with_capacity(ROUNDS);
                        for _ in 0..ROUNDS {
                            let started = std::time::Instant::now();
                            if pool {
                                tokio::task::spawn_blocking(|| Ok::<_, io::Error>(()))
                                    .await
                                    .expect("join")
                                    .expect("run");
                            } else {
                                flusher.run(|| Ok(())).await.expect("run");
                            }
                            samples.push(started.elapsed());
                        }
                        samples
                    }));
                }
                let mut all = Vec::new();
                for task in tasks {
                    all.extend(task.await.expect("join"));
                }
                all
            });
            let mut sorted = latencies;
            sorted.sort();
            let mean = sorted.iter().sum::<Duration>() / sorted.len() as u32;
            println!(
                "{:<14} logs={logs:<3} mean={:>8.1}us p50={:>8.1}us p99={:>8.1}us",
                if pool {
                    "spawn_blocking"
                } else {
                    "flush thread"
                },
                mean.as_secs_f64() * 1e6,
                sorted[sorted.len() / 2].as_secs_f64() * 1e6,
                sorted[sorted.len() * 99 / 100].as_secs_f64() * 1e6,
            );
        }
    }
}

/// Jobs spaced wider than the spin window find the thread parked: polling
/// for them after every job would burn the window each time for nothing.
#[tokio::test]
async fn a_quiet_thread_parks_without_polling() {
    let appender =
        LogThread::spinning("test-append", Duration::from_micros(200)).with_budget(budget(1));
    for _ in 0..20 {
        appender.run(|| Ok(())).await.expect("run");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let wasted = appender.polls.wasted.load(Ordering::Relaxed);
    assert!(
        wasted <= 1,
        "{wasted} polls of 20 spaced jobs found nothing"
    );
}

/// Jobs that keep coming within the window are still polled for, so a busy
/// log pays no wake-up between them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_thread_polls_for_its_next_job() {
    let appender = Arc::new(
        LogThread::spinning("test-append", Duration::from_millis(5)).with_budget(budget(1)),
    );
    let (caught, polled) = queue_behind_a_held_job(&appender).await;
    assert_eq!(caught, 16);
    assert!(
        polled >= 16,
        "only {polled} of 16 queued jobs were polled for"
    );
}

/// With every slot of the budget taken, a busy thread parks between jobs
/// instead of polling, and every job still runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_budget_keeps_a_busy_thread_from_polling() {
    let appender = Arc::new(
        LogThread::spinning("test-append", Duration::from_millis(5)).with_budget(budget(0)),
    );
    let (caught, polled) = queue_behind_a_held_job(&appender).await;
    assert_eq!(caught, 16);
    assert_eq!(polled, 0, "the thread polled with no budget");
    assert!(appender.polls.refused.load(Ordering::Relaxed) >= 1);
}

/// Holds one job while 16 more queue behind it, then lets them all run.
/// Returns how many ran and how many the thread polled for.
async fn queue_behind_a_held_job(appender: &Arc<LogThread>) -> (usize, u64) {
    let caught = Arc::new(AtomicUsize::new(0));
    // A held job lets the others queue up, so they arrive back to back.
    let (release, held) = std::sync::mpsc::channel::<()>();
    let first = {
        let appender = Arc::clone(appender);
        tokio::spawn(async move {
            appender
                .run(move || {
                    let _ = held.recv();
                    Ok(())
                })
                .await
        })
    };
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let appender = Arc::clone(appender);
        let caught = Arc::clone(&caught);
        tasks.push(tokio::spawn(async move {
            appender
                .run(move || {
                    caught.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                })
                .await
        }));
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    release.send(()).expect("release");
    first.await.expect("join").expect("run");
    for task in tasks {
        task.await.expect("join").expect("run");
    }
    (
        caught.load(Ordering::Relaxed),
        appender.polls.caught.load(Ordering::Relaxed),
    )
}

/// A caller waiting on a spinning thread yields its worker: another task on
/// the only worker runs while the job is still in progress.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_caller_yields_its_worker_instead_of_polling() {
    let appender = Arc::new(
        LogThread::spinning("test-append", Duration::from_millis(500)).with_budget(budget(8)),
    );
    let other_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let caller = {
        let appender = Arc::clone(&appender);
        let other_ran = Arc::clone(&other_ran);
        tokio::spawn(async move {
            appender
                .run(move || {
                    let deadline = Instant::now() + Duration::from_millis(200);
                    while !other_ran.load(Ordering::SeqCst) && Instant::now() < deadline {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Ok(other_ran.load(Ordering::SeqCst))
                })
                .await
        })
    };
    // Spawned once the caller is waiting, so it can only run on the worker
    // if the caller gave it up.
    while appender.pending.load(Ordering::SeqCst) == 0 {
        std::thread::yield_now();
    }
    let other = {
        let other_ran = Arc::clone(&other_ran);
        tokio::spawn(async move { other_ran.store(true, Ordering::SeqCst) })
    };
    assert!(
        caller.await.expect("join").expect("run"),
        "the caller held its worker while the job ran"
    );
    other.await.expect("join");
}

/// Small hosts keep a small cap; from eight cores the cap is the core
/// count, which is as many threads as could poll at once with no cap.
#[test]
fn the_spin_cap_is_small_on_small_hosts_and_never_below_the_cores_on_large_ones() {
    for (cores, cap) in [
        (1, 0),
        (2, 0),
        (3, 0),
        (4, 1),
        (7, 1),
        (8, 8),
        (9, 9),
        (15, 15),
        (16, 16),
        (32, 32),
        (64, 64),
    ] {
        assert_eq!(spin_cap(cores), cap, "{cores} cores");
    }
}

#[test]
fn the_budget_admits_up_to_its_cap_and_frees_a_slot_on_drop() {
    let budget = SpinBudget::new(2);
    let first = budget.enter().expect("first slot");
    let second = budget.enter().expect("second slot");
    assert!(budget.enter().is_none(), "a third spinner past a cap of 2");
    assert_eq!(budget.spinning(), 2);
    drop(first);
    let third = budget.enter().expect("a freed slot");
    assert!(budget.enter().is_none());
    drop((second, third));
    assert_eq!(budget.spinning(), 0);
    assert!(
        SpinBudget::new(0).enter().is_none(),
        "a cap of 0 never spins"
    );
}

/// A budget of a test's own, so tests running at once do not share the
/// process's slots.
fn budget(cap: usize) -> &'static SpinBudget {
    Box::leak(Box::new(SpinBudget::new(cap)))
}

/// With nothing pending, work that only has to follow earlier jobs runs on
/// the caller; behind a pending job it waits its turn on the thread.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_behind_waits_only_for_pending_jobs() {
    let appender = Arc::new(LogThread::new("test-append"));
    let caller = std::thread::current().id();
    let ran_on = appender
        .run_behind(true, |_| Some(Ok(std::thread::current().id())))
        .await
        .expect("run");
    assert_eq!(ran_on, caller, "nothing was pending");

    let (release, held) = std::sync::mpsc::channel::<()>();
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let first = {
        let appender = Arc::clone(&appender);
        let done = Arc::clone(&done);
        tokio::spawn(async move {
            appender
                .run(move || {
                    let _ = held.recv();
                    done.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .await
        })
    };
    while appender.pending.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let behind = {
        let appender = Arc::clone(&appender);
        let done = Arc::clone(&done);
        tokio::spawn(async move {
            appender
                .run_behind(true, move |_| Some(Ok(done.load(Ordering::SeqCst))))
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    release.send(()).expect("release");
    first.await.expect("join").expect("run");
    assert!(
        behind.await.expect("join").expect("run"),
        "it ran before the job ahead of it"
    );
}

/// The calling thread gets the turn only while nothing is queued or running,
/// and a job submitted while it holds the turn waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_inline_turn_excludes_queued_and_running_jobs() {
    let thread = Arc::new(LogThread::new("test-inline"));
    assert!(thread.try_inline().is_some(), "an idle thread refused");

    let (release, held) = std::sync::mpsc::channel::<()>();
    let (started, running) = tokio::sync::oneshot::channel();
    let first = {
        let thread = Arc::clone(&thread);
        tokio::spawn(async move {
            thread
                .run(move || {
                    let _ = started.send(());
                    let _ = held.recv();
                    Ok(())
                })
                .await
        })
    };
    running.await.expect("started");
    assert!(thread.try_inline().is_none(), "granted while a job runs");
    let queued_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let queued = {
        let thread = Arc::clone(&thread);
        let queued_ran = Arc::clone(&queued_ran);
        tokio::spawn(async move {
            thread
                .run(move || {
                    queued_ran.store(true, Ordering::Release);
                    Ok(())
                })
                .await
        })
    };
    while thread.pending() < 2 {
        tokio::task::yield_now().await;
    }
    release.send(()).expect("release");
    first.await.expect("join").expect("run");
    // The second job may not have started. Judge it by whether its work ran,
    // not by the task awaiting its reply, which lags behind the job.
    let inline = thread.try_inline();
    assert!(
        inline.is_none() || queued_ran.load(Ordering::Acquire),
        "granted while a job was queued"
    );
    drop(inline);
    queued.await.expect("join").expect("run");

    // The thread keeps its turn briefly after replying.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let turn = loop {
        if let Some(turn) = thread.try_inline() {
            break turn;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the thread never went idle"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    };
    let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let job = {
        let thread = Arc::clone(&thread);
        let ran = Arc::clone(&ran);
        tokio::spawn(async move {
            thread
                .run(move || {
                    ran.store(true, Ordering::Release);
                    Ok(())
                })
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !ran.load(Ordering::Acquire),
        "a job ran under an inline turn"
    );
    drop(turn);
    job.await.expect("join").expect("run");
    assert!(ran.load(Ordering::Acquire));
}

/// Work a job does after its caller has the result (an append's index
/// write) still holds the turn, though nothing is pending by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_inline_turn_waits_for_a_jobs_trailing_work() {
    let thread = LogThread::new("test-inline-then");
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (done, trailing) = std::sync::mpsc::channel::<()>();
    thread
        .run_then(
            |_| (Ok(()), ()),
            move |()| {
                let _ = held.recv();
                let _ = done.send(());
            },
        )
        .await
        .expect("run");
    assert_eq!(thread.pending(), 0);
    assert!(
        thread.try_inline().is_none(),
        "granted while a job's trailing work ran"
    );
    release.send(()).expect("release");
    trailing.recv().expect("trailing work done");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while thread.try_inline().is_none() {
        assert!(std::time::Instant::now() < deadline, "never idle again");
        tokio::task::yield_now().await;
    }
}
