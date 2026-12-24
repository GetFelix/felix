//! #3263: a leader's openraft core runs every log storage call inline, so a
//! call that waits on the disk stops its heartbeats and writes for as long.
//! These measure how long the core goes without answering while one of
//! the leader's flushes is held, as an fsync on a slow disk holds it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use felix_storage::raft_log::SlowCall;

use super::*;

/// How long the leader's flushes are held: one slow fsync.
const SLOW_FLUSH: Duration = Duration::from_secs(3);

/// Hold `log`'s flushes for [`SLOW_FLUSH`] from when this returns, as one
/// slow fsync would.
async fn hold_flushes_a_while(log: FrameStore) {
    let (held, holding) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let guard = log.hold_flushes().await;
        let _ = held.send(());
        tokio::time::sleep(SLOW_FLUSH).await;
        drop(guard);
    });
    holding.await.expect("held");
}

/// Ask `raft`'s core something every 10 ms for `window`, and return the
/// longest it took to answer.
pub(super) async fn longest_answer(
    raft: &openraft::Raft<ShardTypes, machine::Machine>,
    window: Duration,
) -> Duration {
    longest_answer_at(raft, window).await.0
}

/// As [`longest_answer`], with when it was asked.
async fn longest_answer_at(
    raft: &openraft::Raft<ShardTypes, machine::Machine>,
    window: Duration,
) -> (Duration, Instant) {
    let until = Instant::now() + window;
    let mut longest = (Duration::ZERO, Instant::now());
    while Instant::now() < until {
        let asked = Instant::now();
        let _ = tokio::time::timeout(PATIENCE, raft.with_raft_state(|_| ())).await;
        longest = longest.max((asked.elapsed(), asked));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    longest
}

/// Write one record through `raft`: how long the answer took, and the
/// error when it did not commit.
async fn commit_time(
    raft: &openraft::Raft<ShardTypes, machine::Machine>,
) -> (Duration, Option<String>) {
    let asked = Instant::now();
    let written = raft.client_write(Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 1_700_000_000,
        payload: Bytes::from_static(b"during"),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    });
    let answer = tokio::time::timeout(PATIENCE, written)
        .await
        .expect("answered");
    (asked.elapsed(), answer.err().map(|err| err.to_string()))
}

/// The leader of a written-commit group (periodic fsync), with one follower
/// cut off, its log snapshotted through `last`, and its flushes held.
/// Returns the leader's raft, its log and the index the snapshot covers.
async fn slow_leader(
    cluster: &mut Cluster,
) -> (
    MemberId,
    openraft::Raft<ShardTypes, machine::Machine>,
    FrameStore,
    u64,
) {
    cluster.form_relaxed(0, &BROKERS).await;
    let last = cluster.write_many(0, 300).await;
    cluster.committed_everywhere(0, last).await;
    let leader = cluster.elected(0).await;
    cluster.snapshot(&leader.broker, 0, last).await;
    let raft = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group")
        .raft()
        .clone();
    let log = cluster.logs[&(leader.broker.to_string(), 0)].clone();
    (leader, raft, log, last)
}

/// Control: with nothing but appends and heartbeats, a held flush does not
/// reach the core of a written-commit leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_flush_alone_leaves_a_written_commit_leader_answering() {
    let mut cluster = Cluster::new(true);
    let (leader, raft, log, _) = slow_leader(&mut cluster).await;
    let follower = BROKERS
        .iter()
        .find(|broker| **broker != &*leader.broker)
        .expect("a follower");
    cluster.net.cut.lock().insert((*follower).into());

    hold_flushes_a_while(log).await;
    let (longest, commit) = tokio::join!(longest_answer(&raft, SLOW_FLUSH), async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        commit_time(&raft).await
    });
    eprintln!("no purge: longest core answer {longest:?}, commit {commit:?}");
    assert!(
        longest < Duration::from_millis(500),
        "the core waited {longest:?}"
    );
    cluster.net.cut.lock().clear();
    cluster.stop().await;
}

/// **A purge does not wait on the flush lock on the core** (#3263). openraft runs a leader's purge on
/// the core, and holds one back while a replication stream reads the range,
/// so a purge asked for while a follower is going away runs when that
/// follower's stream fails. A purge inside the log must not wait on the
/// flush: the core keeps answering and a write commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_core_keeps_answering_while_a_purge_waits_on_a_slow_flush() {
    let mut cluster = Cluster::new(true);
    let (leader, raft, log, last) = slow_leader(&mut cluster).await;
    let follower = BROKERS
        .iter()
        .find(|broker| **broker != &*leader.broker)
        .expect("a follower");
    cluster.net.cut.lock().insert((*follower).into());

    hold_flushes_a_while(log).await;
    raft.trigger()
        .purge_log(last / 2)
        .await
        .expect("purge asked");
    let (longest, commit) = tokio::join!(longest_answer(&raft, SLOW_FLUSH), async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        commit_time(&raft).await
    });
    eprintln!("purge: longest core answer {longest:?}, commit {commit:?}");
    assert!(
        longest < Duration::from_millis(500),
        "the leader's core answered nothing for {longest:?} while its purge waited on a flush"
    );
    assert!(
        commit.0 < Duration::from_millis(500) && commit.1.is_none(),
        "a write: {commit:?}"
    );
    let deadline = Instant::now() + PATIENCE;
    while cluster.purged(&leader.broker, 0) < Some(last / 2) {
        assert!(Instant::now() < deadline, "the purge never ran");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cluster.net.cut.lock().clear();
    cluster.stop().await;
}

/// **A seal held up at the ceiling does not stop a leader's core** (#3666).
/// With the leader's flushes held, as a seal fsync on a slow disk holds
/// them, its writes fill the active segment to the ceiling within a few
/// segments' worth. The append there used to wait for the seal, and the
/// core with it, so the leader sent no heartbeat and lost its leadership.
/// It now writes on at once, so the core keeps answering and
/// writes keep committing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seal_held_at_the_ceiling_leaves_the_leader_answering() {
    const SEGMENT: u64 = 64 * 1024;
    const PAYLOAD: usize = 4 * 1024;
    let mut cluster = Cluster::new(true);
    cluster.segment_bytes = Some(SEGMENT);
    cluster.form_relaxed(0, &BROKERS).await;
    let leader = cluster.elected(0).await;
    let raft = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group")
        .raft()
        .clone();
    let log = cluster.logs[&(leader.broker.to_string(), 0)].clone();
    use openraft::async_runtime::watch::WatchReceiver;
    let last = || raft.metrics().borrow_watched().last_log_index.unwrap_or(0);
    let before = last();

    hold_flushes_a_while(log.clone()).await;
    let writing = Arc::new(AtomicBool::new(true));
    let writers: Vec<_> = (0..4)
        .map(|_| {
            let (raft, writing) = (raft.clone(), writing.clone());
            tokio::spawn(async move {
                let mut failed = 0;
                while writing.load(Ordering::Relaxed) {
                    let written = raft.client_write(Command {
                        offset_rule: false,
                        packed: 0,
                        timestamp_micros: 1_700_000_000,
                        payload: Bytes::from(vec![7u8; PAYLOAD]),
                        producer: None,
                        expected: None,
                        trim: None,
                        commit: false,
                        group: false,
                        publisher: None,
                        headers: None,
                        written: None,
                    });
                    if tokio::time::timeout(PATIENCE, written).await.is_err() {
                        failed += 1;
                    }
                }
                failed
            })
        })
        .collect();
    let longest = longest_answer(&raft, SLOW_FLUSH).await;
    writing.store(false, Ordering::Relaxed);
    for writer in writers {
        assert_eq!(writer.await.expect("writer"), 0, "a write timed out");
    }
    let written = (last() - before) * PAYLOAD as u64;
    eprintln!("held seal: longest core answer {longest:?}, {written} bytes written");
    assert!(
        written > 3 * SEGMENT,
        "the writes never passed the ceiling ({written} bytes)"
    );
    assert!(
        longest < Duration::from_millis(500),
        "the leader's core answered nothing for {longest:?} while a seal was held"
    );
    assert_eq!(cluster.elected(0).await, leader, "the leadership moved");
    cluster.stop().await;
}

/// One 4 KiB publish through the proposer.
fn publish_4k() -> Batch {
    Batch {
        expected: None,
        trim: None,
        commit: false,
        records: vec![Record {
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from(vec![7u8; 4 * 1024]),
            headers: None,
        }],
        ack: AckAt::Written,
        term: None,
        producer: None,
        publisher: None,
    }
}

/// **A write held for an overdue seal is held once, not once per drain**
/// (#3870). With the leader's flushes held for 8 s, its writes pass the
/// ceiling and the proposer holds the ones that follow. A write queued while
/// another is held goes on 2.5 s after it was queued, well inside a
/// publish's 5 s deadline, and the core keeps answering throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_write_goes_on_before_its_deadline() {
    const HELD: Duration = Duration::from_secs(8);
    let mut cluster = Cluster::new(true);
    cluster.segment_bytes = Some(64 * 1024);
    cluster.form_relaxed(0, &BROKERS).await;
    let leader = cluster.elected(0).await;
    let raft = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group")
        .raft()
        .clone();
    let engine = Arc::new(RaftEngine::new(cluster.runtime(&leader.broker)));
    let log = cluster.logs[&(leader.broker.to_string(), 0)].clone();
    let guard = log.hold_flushes().await;
    let until = Instant::now() + HELD;
    // Staggered, so writes queue while the proposer holds an earlier one.
    let writers: Vec<_> = (0..4)
        .map(|writer| {
            let engine = Arc::clone(&engine);
            tokio::spawn(async move {
                let mut longest = Duration::ZERO;
                tokio::time::sleep(Duration::from_millis(50) * writer).await;
                while Instant::now() < until {
                    let asked = Instant::now();
                    let shard = engine.shard(&shard(0)).expect("a member here");
                    tokio::time::timeout(PATIENCE, shard.propose(publish_4k()))
                        .await
                        .expect("in time")
                        .expect("written");
                    longest = longest.max(asked.elapsed());
                }
                longest
            })
        })
        .collect();
    let core = longest_answer(&raft, HELD).await;
    let mut longest = Duration::ZERO;
    for writer in writers {
        longest = longest.max(writer.await.expect("writer"));
    }
    drop(guard);
    eprintln!("held writes: longest {longest:?}, longest core answer {core:?}");
    assert!(
        longest > Duration::from_secs(1),
        "no write was held for the seal ({longest:?})"
    );
    assert!(
        longest < Duration::from_secs(4),
        "a write was held {longest:?}, near or past a publish's deadline"
    );
    assert!(
        core < Duration::from_millis(500),
        "the leader's core answered nothing for {core:?} while writes were held"
    );
    assert_eq!(cluster.elected(0).await, leader, "the leadership moved");
    cluster.stop().await;
}

/// **A group with one voter does not pace its writes** (#3870). At the rate
/// set here one paced write would take over a minute.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lone_voter_does_not_pace_its_writes() {
    let mut cluster = Cluster::new(true);
    cluster.open_relaxed(0, &BROKERS).await;
    let broker = BROKERS[0];
    let runtime = cluster.runtime(broker);
    runtime
        .initialize(&shard(0), [MemberId::new(broker, 1)].into())
        .await
        .expect("initialize");
    let deadline = Instant::now() + PATIENCE;
    while runtime.status(&shard(0)).expect("a member here").role != Role::Leader {
        assert!(Instant::now() < deadline, "the lone voter never led");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cluster.logs[&(broker.to_string(), 0)].set_admission_for_tests(50.0, 1);
    let engine = RaftEngine::new(runtime);
    for _ in 0..5 {
        let shard = engine.shard(&shard(0)).expect("a member here");
        tokio::time::timeout(Duration::from_secs(10), shard.propose(publish_4k()))
            .await
            .expect("a lone voter's write was paced")
            .expect("written");
    }
    cluster.stop().await;
}

/// #3666: a leader whose log is ahead of its disk paces writes before they
/// reach openraft, so each waits a little and the core never waits at all.
/// Every member's log is set to pace; only the leader's proposals do, since
/// a follower's appends come through the core.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paced_leader_spreads_the_wait_and_keeps_answering() {
    const PAYLOAD: usize = 4 * 1024;
    const WRITES: usize = 40;
    // A 4 KiB write's share is about 27 ms.
    const RATE: f64 = 150_000.0;
    let mut cluster = Cluster::new(true);
    cluster.form_relaxed(0, &BROKERS).await;
    let leader = cluster.elected(0).await;
    for broker in BROKERS {
        cluster.logs[&(broker.to_string(), 0)].set_admission_for_tests(RATE, 1);
    }
    let raft = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group")
        .raft()
        .clone();
    let engine = Arc::new(RaftEngine::new(cluster.runtime(&leader.broker)));

    let started = Instant::now();
    let writers: Vec<_> = (0..2)
        .map(|_| {
            let engine = Arc::clone(&engine);
            tokio::spawn(async move {
                let mut longest = Duration::ZERO;
                for _ in 0..WRITES / 2 {
                    let batch = Batch {
                        expected: None,
                        trim: None,
                        commit: false,
                        records: vec![Record {
                            timestamp_micros: 1_700_000_000,
                            payload: Bytes::from(vec![7u8; PAYLOAD]),
                            headers: None,
                        }],
                        ack: AckAt::Written,
                        term: None,
                        producer: None,
                        publisher: None,
                    };
                    let asked = Instant::now();
                    let written = tokio::time::timeout(
                        PATIENCE,
                        engine
                            .shard(&shard(0))
                            .expect("a member here")
                            .propose(batch),
                    );
                    written.await.expect("in time").expect("written");
                    longest = longest.max(asked.elapsed());
                }
                (longest, started.elapsed())
            })
        })
        .collect();
    let paced = (WRITES * PAYLOAD) as f64 / RATE;
    let core = longest_answer(&raft, Duration::from_secs_f64(paced)).await;
    let (mut longest, mut took) = (Duration::ZERO, Duration::ZERO);
    for writer in writers {
        let (waited, done) = writer.await.expect("writer");
        (longest, took) = (longest.max(waited), took.max(done));
    }
    let took = took.as_secs_f64();
    eprintln!("paced leader: {took:.3} s, longest write {longest:?}, longest core answer {core:?}");
    assert!(
        took >= paced * 0.8,
        "{WRITES} writes took {took:.3} s; the leader did not pace them ({paced:.3} s)"
    );
    // A share of the run rather than a fixed time, so a slow runner slows
    // both alike. Spread, a write waits about 1/20 of it; one write that took
    // the backlog's whole wait would take nearly all of it.
    assert!(
        longest.as_secs_f64() < took / 5.0,
        "one write waited {longest:?}, over 1/5 of the {took:.3} s run"
    );
    assert!(
        core < Duration::from_millis(100),
        "the leader's core answered nothing for {core:?} while it paced"
    );
    assert_eq!(cluster.elected(0).await, leader, "the leadership moved");
    cluster.stop().await;
}

/// #3666: a follower's core never waits on a pending seal. With one
/// follower's flushes held, the writes it is sent fill segments past their
/// ceiling, and its core keeps answering: it writes past the ceiling
/// instead of waiting.
///
/// The core does await its own writes, so a disk that stalls can hold it up.
/// Only that is tried again; a wait in our code fails at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_core_never_waits_on_a_pending_seal() {
    const TRIES: u32 = 3;
    for attempt in 1..=TRIES {
        let answer = answer_with_a_follower_seal_held(None).await;
        if answer.took < CORE_BOUND {
            return;
        }
        answer.print(attempt);
        assert!(
            answer.is_slow_disk(),
            "the follower's core waited {:?} while a seal was held, {:?} of it not in a write",
            answer.took,
            answer.outside_writes()
        );
    }
    panic!("the follower's core answered nothing for {CORE_BOUND:?} in each of {TRIES} tries");
}

/// The test above tells a slow write from a wait by the split the log
/// reports, so a write that takes long shows up there as one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_write_under_a_held_seal_is_reported_as_a_write() {
    const SLOW: Duration = Duration::from_millis(600);
    let answer = answer_with_a_follower_seal_held(Some(SLOW)).await;
    assert!(answer.took >= CORE_BOUND, "{answer:?}");
    assert!(
        answer.calls.iter().any(|call| call.wrote >= SLOW),
        "{answer:?}"
    );
}

/// What counts as a slow disk: only time inside the log's file writes, and
/// only the part of it the core's silence covers.
#[test]
fn only_time_in_a_write_counts_as_a_slow_disk() {
    let ms = Duration::from_millis;
    let asked = Instant::now() + ms(1000);
    let answer = |began: Instant, took: u64, wrote: u64| Answer {
        took: ms(600),
        asked,
        after_hold: ms(1000),
        calls: vec![SlowCall {
            call: "append",
            began,
            took: ms(took),
            started_after: Duration::ZERO,
            wrote: ms(wrote),
            backed_off: Duration::ZERO,
            polled_late: ms(took - wrote),
        }],
    };
    assert!(answer(asked, 600, 595).is_slow_disk());
    assert!(!answer(asked, 600, 0).is_slow_disk(), "a wait");
    assert!(!answer(asked, 600, 300).is_slow_disk(), "half of it a wait");
    let over_before = answer(asked - ms(590), 600, 600);
    assert!(!over_before.is_slow_disk(), "a write that ended early on");
    let no_call = Answer {
        calls: Vec::new(),
        ..answer(asked, 600, 600)
    };
    assert!(!no_call.is_slow_disk(), "no log call at all");
}

/// The longest a core may go without answering here.
const CORE_BOUND: Duration = Duration::from_millis(500);

/// The longest a follower's core took to answer while its flushes were held.
#[derive(Debug)]
struct Answer {
    took: Duration,
    asked: Instant,
    /// How long after the hold began it was asked.
    after_hold: Duration,
    /// The calls into the follower's log that ran meanwhile.
    calls: Vec<SlowCall>,
}

impl Answer {
    /// The part of the wait that no file write of the log accounts for.
    fn outside_writes(&self) -> Duration {
        let until = self.asked + self.took;
        let writes = self.calls.iter().map(|call| {
            let shared = (call.began + call.took)
                .min(until)
                .saturating_duration_since(call.began.max(self.asked));
            call.wrote.min(shared)
        });
        self.took.saturating_sub(writes.sum())
    }

    /// Whether the wait was a write's, but for what a busy machine adds.
    fn is_slow_disk(&self) -> bool {
        self.outside_writes() < Duration::from_millis(100)
    }

    /// To the process's stderr, which libtest does not capture, so a run
    /// that passes shows it too.
    fn print(&self, attempt: u32) {
        use std::io::Write;
        let mut text = format!(
            "held follower seal, try {attempt}: the core took {:?} to answer, asked {:?} into the {SLOW_FLUSH:?} hold\n",
            self.took, self.after_hold
        );
        for call in &self.calls {
            text += &format!("  {call:?}\n");
        }
        let _ = std::io::stderr().write_all(text.as_bytes());
    }
}

/// Form a group, hold one follower's flushes while it is written to, and
/// return its core's longest answer meanwhile. With `slow_write`, one of its
/// writes takes that much longer.
async fn answer_with_a_follower_seal_held(slow_write: Option<Duration>) -> Answer {
    const SEGMENT: u64 = 64 * 1024;
    const PAYLOAD: usize = 4 * 1024;
    let mut cluster = Cluster::new(true);
    cluster.segment_bytes = Some(SEGMENT);
    cluster.form_relaxed(0, &BROKERS).await;
    let leader = cluster.elected(0).await;
    let follower = BROKERS
        .iter()
        .copied()
        .find(|broker| leader.broker.to_string() != *broker)
        .expect("a follower");
    let raft = |broker: &str| {
        cluster
            .runtime(broker)
            .group(&shard(0))
            .expect("group")
            .raft()
            .clone()
    };
    let (leading, following) = (raft(&leader.broker), raft(follower));
    let log = cluster.logs[&(follower.to_string(), 0)].clone();
    use openraft::async_runtime::watch::WatchReceiver;
    let last = || {
        following
            .metrics()
            .borrow_watched()
            .last_log_index
            .unwrap_or(0)
    };
    let before = last();

    hold_flushes_a_while(log.clone()).await;
    let writing = Arc::new(AtomicBool::new(true));
    let writers: Vec<_> = (0..4)
        .map(|_| {
            let (raft, writing) = (leading.clone(), writing.clone());
            tokio::spawn(async move {
                while writing.load(Ordering::Relaxed) {
                    let written = raft.client_write(Command {
                        offset_rule: false,
                        packed: 0,
                        timestamp_micros: 1_700_000_000,
                        payload: Bytes::from(vec![7u8; PAYLOAD]),
                        producer: None,
                        expected: None,
                        trim: None,
                        commit: false,
                        group: false,
                        publisher: None,
                        headers: None,
                        written: None,
                    });
                    let _ = tokio::time::timeout(PATIENCE, written).await;
                }
            })
        })
        .collect();
    let held = Instant::now();
    if let Some(slow) = slow_write {
        log.delay_next_write(slow);
    }
    let (took, asked) = longest_answer_at(&following, SLOW_FLUSH).await;
    writing.store(false, Ordering::Relaxed);
    for writer in writers {
        writer.await.expect("writer");
    }
    let written = (last() - before) * PAYLOAD as u64;
    eprintln!("held follower seal: longest core answer {took:?}, {written} bytes written");
    assert!(
        written > 3 * SEGMENT,
        "the follower never passed the ceiling ({written} bytes)"
    );
    let mut calls = cluster
        .runtime(follower)
        .group(&shard(0))
        .expect("group")
        .slow_calls();
    calls.retain(|call| call.began < asked + took && call.began + call.took > asked);
    assert_eq!(cluster.elected(0).await, leader, "the leadership moved");
    cluster.stop().await;
    Answer {
        took,
        asked,
        after_hold: asked - held,
        calls,
    }
}
