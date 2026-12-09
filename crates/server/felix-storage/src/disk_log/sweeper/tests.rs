use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

use super::{Job, Registration, SWEEPERS, Work, detach_aligned};

/// A log as the syncer sees it: writes bump `written`, a flush makes
/// everything written before it `synced`.
#[derive(Default)]
struct FakeLog {
    written: AtomicU64,
    synced: AtomicU64,
    flush_time: Duration,
}

struct FlushFake(Arc<FakeLog>);

impl Job for FlushFake {
    fn start(&self) -> Option<Work> {
        let log = Arc::clone(&self.0);
        if log.written.load(Ordering::SeqCst) == log.synced.load(Ordering::SeqCst) {
            return None;
        }
        Some(Box::pin(async move {
            let upto = log.written.load(Ordering::SeqCst);
            tokio::time::sleep(log.flush_time).await;
            log.synced.fetch_max(upto, Ordering::SeqCst);
        }))
    }
}

struct Counting {
    starts: Arc<AtomicUsize>,
    done: Arc<AtomicUsize>,
    work: Duration,
}

impl Job for Counting {
    fn start(&self) -> Option<Work> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        let done = Arc::clone(&self.done);
        let work = self.work;
        Some(Box::pin(async move {
            tokio::time::sleep(work).await;
            done.fetch_add(1, Ordering::SeqCst);
        }))
    }
}

fn counting(work: Duration) -> (Counting, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let starts = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicUsize::new(0));
    let job = Counting {
        starts: Arc::clone(&starts),
        done: Arc::clone(&done),
        work,
    };
    (job, starts, done)
}

/// The `Periodic` promise: a write is on disk within one interval (plus the
/// flush itself), for every log, however slow another log's flush is.
#[tokio::test(start_paused = true)]
async fn every_write_is_synced_within_its_interval_while_one_log_is_slow() {
    synced_within_interval(Registration::register).await;
}

/// The same promise with the flushes aligned on one grid.
#[tokio::test(start_paused = true)]
async fn every_aligned_write_is_synced_within_its_interval_while_one_log_is_slow() {
    synced_within_interval(Registration::register_aligned).await;
}

async fn synced_within_interval(register: fn(Duration, FlushFake) -> Option<Registration>) {
    const LOGS: usize = 64;
    const INTERVAL: Duration = Duration::from_millis(10);
    const FAST: Duration = Duration::from_millis(1);
    const SLOW: Duration = Duration::from_millis(250);

    let logs: Vec<Arc<FakeLog>> = (0..LOGS)
        .map(|index| {
            Arc::new(FakeLog {
                flush_time: if index == 0 { SLOW } else { FAST },
                ..FakeLog::default()
            })
        })
        .collect();
    let _registrations: Vec<Registration> = logs
        .iter()
        .map(|log| register(INTERVAL, FlushFake(Arc::clone(log))).expect("runtime"))
        .collect();

    let late = Arc::new(Mutex::new(Vec::new()));
    let mut checks = Vec::new();
    let start = Instant::now();
    let mut step = 0usize;
    while start.elapsed() < Duration::from_secs(2) {
        // Spread the writes over the logs and over each interval.
        let index = (step * 37) % LOGS;
        step += 1;
        let log = Arc::clone(&logs[index]);
        let seq = log.written.fetch_add(1, Ordering::SeqCst) + 1;
        // One tick of the interval, then its flush. The slow log may have a
        // flush in flight that missed this write, and needs a second.
        let bound = if index == 0 {
            INTERVAL + SLOW * 2
        } else {
            INTERVAL + FAST
        } + Duration::from_millis(1);
        let late = Arc::clone(&late);
        checks.push(tokio::spawn(async move {
            tokio::time::sleep(bound).await;
            if log.synced.load(Ordering::SeqCst) < seq {
                late.lock().push((index, seq));
            }
        }));
        tokio::time::sleep(Duration::from_micros(700)).await;
    }
    for check in checks {
        check.await.expect("check");
    }
    let late = late.lock();
    assert!(
        late.is_empty(),
        "{} writes were not synced within their interval, first {:?}",
        late.len(),
        &late[..late.len().min(5)]
    );
}

#[tokio::test(start_paused = true)]
async fn an_entry_with_nothing_to_do_starts_no_work() {
    let log = Arc::new(FakeLog::default());
    let _registration =
        Registration::register(Duration::from_millis(5), FlushFake(Arc::clone(&log))).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(log.synced.load(Ordering::SeqCst), 0);
    log.written.store(3, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(log.synced.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn the_first_tick_is_one_interval_after_registration() {
    let (job, starts, _) = counting(Duration::ZERO);
    let _registration = Registration::register(Duration::from_millis(50), job).unwrap();
    tokio::time::sleep(Duration::from_millis(49)).await;
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    tokio::time::sleep(Duration::from_millis(2)).await;
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn an_overrun_runs_once_more_at_once_and_never_in_a_burst() {
    let (job, starts, done) = counting(Duration::from_millis(35));
    let _registration = Registration::register(Duration::from_millis(10), job).unwrap();
    // Ticks start at 10, 45, 80, 115: each at the end of the one before.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(starts.load(Ordering::SeqCst), 4);
    assert_eq!(done.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn stop_waits_out_work_in_flight_and_ends_the_ticks() {
    let (job, starts, done) = counting(Duration::from_millis(30));
    let registration = Registration::register(Duration::from_millis(10), job).unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(
        (starts.load(Ordering::SeqCst), done.load(Ordering::SeqCst)),
        (1, 0)
    );
    registration.stop().await;
    assert_eq!(done.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_dropped_registration_ticks_no_more() {
    let (job, starts, _) = counting(Duration::ZERO);
    let registration = Registration::register(Duration::from_millis(10), job).unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    drop(registration);
    let seen = starts.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(starts.load(Ordering::SeqCst), seen);
}

/// The first runtime is dropped before its driver is ever polled, so the
/// driver future is dropped unpolled. That must still mark the sweeper dead.
#[test]
fn a_runtime_that_shut_down_leaves_no_dead_sweeper_behind() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    };
    let first = runtime();
    let first_id = first.handle().id();
    let (job, _, _) = counting(Duration::ZERO);
    let kept = first.block_on(async { Registration::register(Duration::from_millis(1), job) });
    drop(first);

    let second = runtime();
    let (job, starts, _) = counting(Duration::ZERO);
    second.block_on(async {
        let _registration = Registration::register(Duration::from_millis(1), job).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    });
    assert!(starts.load(Ordering::SeqCst) > 0);
    assert!(
        !SWEEPERS
            .lock()
            .iter()
            .any(|sweeper| sweeper.runtime == first_id),
        "the dropped runtime's sweeper is still listed"
    );
    drop(kept);
}

struct PanicsOnStart(Arc<AtomicUsize>);

impl Job for PanicsOnStart {
    fn start(&self) -> Option<Work> {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("injected start panic");
    }
}

/// A panic in one log's `start` must not stop the driver for every other log,
/// nor leave that log in flight for `stop` to wait on.
#[tokio::test(start_paused = true)]
async fn a_panicking_start_stops_neither_the_other_logs_nor_stop() {
    const INTERVAL: Duration = Duration::from_millis(10);
    let starts = Arc::new(AtomicUsize::new(0));
    let panicky = Registration::register(INTERVAL, PanicsOnStart(Arc::clone(&starts))).unwrap();
    let logs: Vec<Arc<FakeLog>> = (0..4).map(|_| Arc::new(FakeLog::default())).collect();
    let _registrations: Vec<Registration> = logs
        .iter()
        .map(|log| Registration::register(INTERVAL, FlushFake(Arc::clone(log))).unwrap())
        .collect();

    for round in 1..=5u64 {
        for log in &logs {
            log.written.store(round, Ordering::SeqCst);
        }
        tokio::time::sleep(INTERVAL * 2).await;
        for log in &logs {
            assert_eq!(log.synced.load(Ordering::SeqCst), round, "round {round}");
        }
    }
    assert!(
        starts.load(Ordering::SeqCst) > 1,
        "the panicking entry was not rescheduled"
    );
    tokio::time::timeout(Duration::from_secs(1), panicky.stop())
        .await
        .expect("stop waited on a start that panicked");
}

#[test]
fn registering_outside_a_runtime_is_refused() {
    let (job, _, _) = counting(Duration::ZERO);
    assert!(Registration::register(Duration::from_millis(1), job).is_none());
}

/// Records when each of its ticks started.
struct Stamps(Arc<Mutex<Vec<Instant>>>);

impl Job for Stamps {
    fn start(&self) -> Option<Work> {
        self.0.lock().push(Instant::now());
        Some(Box::pin(async {}))
    }
}

/// Logs opened at different moments still flush on the same ticks, so N
/// logs cost one tick's worth of syncs per interval, not N spread out.
#[tokio::test(start_paused = true)]
async fn aligned_entries_registered_apart_tick_together() {
    const LOGS: usize = 16;
    const INTERVAL: Duration = Duration::from_millis(50);
    let stamps = Arc::new(Mutex::new(Vec::new()));
    let mut registrations = Vec::new();
    let mut opened = Vec::new();
    for _ in 0..LOGS {
        opened.push(Instant::now());
        registrations
            .push(Registration::register_aligned(INTERVAL, Stamps(Arc::clone(&stamps))).unwrap());
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    let start = Instant::now();
    tokio::time::sleep(INTERVAL * 10).await;

    let stamps = stamps.lock();
    let after: Vec<Instant> = stamps.iter().copied().filter(|at| *at >= start).collect();
    let mut ticks = after.clone();
    ticks.sort();
    ticks.dedup();
    assert_eq!(after.len(), LOGS * 10, "every log ticks once per interval");
    assert_eq!(
        ticks.len(),
        10,
        "the logs' ticks did not line up: {ticks:?}"
    );
    // No log waits longer than one interval for its first tick.
    let first = stamps.iter().min().copied().unwrap();
    assert!(first - opened[0] <= INTERVAL);
    drop(registrations);
}

/// A detached entry needs no registration to keep ticking, and comes off
/// the heap once its job says it is finished.
#[tokio::test(start_paused = true)]
async fn a_detached_entry_ticks_until_it_is_finished() {
    struct Ends {
        starts: Arc<AtomicUsize>,
        finished: Arc<std::sync::atomic::AtomicBool>,
    }
    impl Job for Ends {
        fn start(&self) -> Option<Work> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Some(Box::pin(async {}))
        }
        fn finished(&self) -> bool {
            self.finished.load(Ordering::SeqCst)
        }
    }
    let starts = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let job = Ends {
        starts: Arc::clone(&starts),
        finished: Arc::clone(&finished),
    };
    assert!(detach_aligned(Duration::from_millis(10), job));
    tokio::time::sleep(Duration::from_millis(55)).await;
    let seen = starts.load(Ordering::SeqCst);
    assert!(seen >= 5, "only {seen} ticks");
    finished.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(starts.load(Ordering::SeqCst), seen);
}

/// A panic in `finished` must not take a log off the grid for good.
#[tokio::test(start_paused = true)]
async fn a_panicking_finished_check_keeps_the_entry_ticking() {
    const INTERVAL: Duration = Duration::from_millis(10);
    struct PanicsOnce {
        starts: Arc<AtomicUsize>,
        asked: AtomicUsize,
    }
    impl Job for PanicsOnce {
        fn start(&self) -> Option<Work> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Some(Box::pin(async {}))
        }
        fn finished(&self) -> bool {
            if self.asked.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("injected finished panic");
            }
            false
        }
    }
    let starts = Arc::new(AtomicUsize::new(0));
    let job = PanicsOnce {
        starts: Arc::clone(&starts),
        asked: AtomicUsize::new(0),
    };
    assert!(detach_aligned(INTERVAL, job));
    tokio::time::sleep(INTERVAL * 5 + Duration::from_millis(5)).await;
    let seen = starts.load(Ordering::SeqCst);
    assert!(seen >= 4, "only {seen} ticks after the panic");
}
