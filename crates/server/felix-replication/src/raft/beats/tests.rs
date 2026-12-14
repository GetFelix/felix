use std::sync::atomic::{AtomicUsize, Ordering};

use openraft::EntryPayload;
use openraft::raft::AppendEntriesRequest;
use openraft::type_config::alias::{EntryOf, LeaderIdOf, LogIdOf, VoteOf};
use openraft::vote::{RaftLeaderId, RaftVote};
use tokio::time::Instant;

use super::*;
use crate::raft::network::{Ask, Beat, Reply};
use crate::raft::types::{GroupId, MemberId, ShardTypes};
use crate::{ShardKey, ShardKind};

const WINDOW: Duration = Duration::from_millis(1);

fn group(n: u32) -> GroupId {
    GroupId::new(
        ShardKey {
            tenant_id: "t".into(),
            namespace: "ns".into(),
            stream: "s".into(),
            shard: n,
            kind: ShardKind::Stream,
        },
        0,
    )
}

fn append(n: u32, to: &str, entries: Vec<EntryOf<ShardTypes>>) -> RaftRequest {
    let leader = LeaderIdOf::<ShardTypes>::new(1, MemberId::new("a", 1));
    RaftRequest {
        group: group(n),
        reform_epoch: 0,
        to: MemberId::new(to, 1),
        beat: Beat::default(),
        report: Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: Request::Append(AppendEntriesRequest {
            vote: VoteOf::<ShardTypes>::from_leader_id(leader, true),
            prev_log_id: None,
            entries,
            leader_commit: None,
        }),
    }
}

fn beat(n: u32, to: &str) -> RaftRequest {
    append(n, to, Vec::new())
}

/// The answer that names group `n`, so a test can tell whose answer it got.
fn answer_for(n: u32) -> Answer {
    let at = LogIdOf::<ShardTypes>::new(1.into(), u64::from(n));
    Ok(RaftReply(Reply::Append(Ok(Some(at)))))
}

fn named(answer: &Answer) -> Option<u64> {
    match answer {
        Ok(RaftReply(Reply::Append(Ok(Some(at))))) => Some(at.index),
        _ => None,
    }
}

/// A transport that answers each group with its own number, and counts
/// messages: one per `send`, one per `send_beats`.
#[derive(Default)]
struct Counting {
    messages: AtomicUsize,
    batches: parking_lot::Mutex<Vec<Vec<u32>>>,
    /// The group whose heartbeat this transport fails.
    fails: Option<u32>,
}

#[async_trait]
impl RaftTransport for Counting {
    async fn send(&self, request: RaftRequest) -> Answer {
        self.messages.fetch_add(1, Ordering::SeqCst);
        answer_for(request.group.shard.shard)
    }

    async fn send_beats(&self, beats: Vec<RaftRequest>, _wait: Duration) -> Vec<Answer> {
        self.messages.fetch_add(1, Ordering::SeqCst);
        let groups: Vec<u32> = beats.iter().map(|beat| beat.group.shard.shard).collect();
        self.batches.lock().push(groups.clone());
        groups
            .into_iter()
            .map(|n| match Some(n) == self.fails {
                true => Err(Refused::Unreachable("lost".into())),
                false => answer_for(n),
            })
            .collect()
    }
}

#[tokio::test(start_paused = true)]
async fn heartbeats_to_one_broker_within_the_window_go_as_one_message() {
    let inner = Arc::new(Counting::default());
    let beats = Beats::wrap(inner.clone(), WINDOW, WINDOW);
    let sent = (0..8).map(|n| beats.send(beat(n, "b")));
    let answers = futures::future::join_all(sent).await;
    // Each caller got its own group's answer.
    for (n, answer) in answers.iter().enumerate() {
        assert_eq!(named(answer), Some(n as u64));
    }
    assert_eq!(inner.messages.load(Ordering::SeqCst), 1);
    assert_eq!(*inner.batches.lock(), vec![(0..8).collect::<Vec<_>>()]);
}

#[tokio::test(start_paused = true)]
async fn each_broker_gets_its_own_message() {
    let inner = Arc::new(Counting::default());
    let beats = Beats::wrap(inner.clone(), WINDOW, WINDOW);
    let sent = (0..6).map(|n| beats.send(beat(n, if n % 2 == 0 { "b" } else { "c" })));
    let answers = futures::future::join_all(sent).await;
    for (n, answer) in answers.iter().enumerate() {
        assert_eq!(named(answer), Some(n as u64));
    }
    let mut batches = inner.batches.lock().clone();
    batches.sort();
    assert_eq!(batches, vec![vec![0, 2, 4], vec![1, 3, 5]]);
}

#[tokio::test(start_paused = true)]
async fn a_heartbeat_waits_no_longer_than_the_window() {
    let inner = Arc::new(Counting::default());
    let beats = Beats::wrap(inner.clone(), WINDOW, WINDOW);
    let start = Instant::now();
    let _ = beats.send(beat(0, "b")).await;
    assert!(start.elapsed() <= WINDOW + Duration::from_millis(1));
    // A heartbeat after the window starts a new message.
    let _ = beats.send(beat(1, "b")).await;
    assert_eq!(*inner.batches.lock(), vec![vec![0], vec![1]]);
}

#[tokio::test(start_paused = true)]
async fn an_append_with_entries_goes_at_once_on_its_own() {
    let inner = Arc::new(Counting::default());
    let beats = Beats::wrap(inner.clone(), Duration::from_secs(60), WINDOW);
    let entry = EntryOf::<ShardTypes> {
        log_id: LogIdOf::<ShardTypes>::new(1.into(), 1),
        payload: EntryPayload::Blank,
    };
    let start = Instant::now();
    let answer = beats.send(append(3, "b", vec![entry])).await;
    assert_eq!(
        start.elapsed(),
        Duration::ZERO,
        "an append with entries waited"
    );
    assert_eq!(named(&answer), Some(3));
    assert!(inner.batches.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_full_batch_goes_without_waiting_out_the_window() {
    let inner = Arc::new(Counting::default());
    let beats = Beats::wrap(inner.clone(), Duration::from_secs(60), WINDOW);
    let start = Instant::now();
    let sent = (0..MAX_BEATS as u32).map(|n| beats.send(beat(n, "b")));
    let answers = futures::future::join_all(sent).await;
    assert_eq!(start.elapsed(), Duration::ZERO, "a full batch waited");
    assert!(answers.iter().all(Result::is_ok));
    assert_eq!(inner.batches.lock().len(), 1);
    // One more starts the next batch, which waits for its window.
    let _ = beats.send(beat(0, "b")).await;
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    let lens: Vec<_> = inner.batches.lock().iter().map(Vec::len).collect();
    assert_eq!(lens, vec![MAX_BEATS, 1]);
}

#[tokio::test(start_paused = true)]
async fn one_groups_failure_fails_only_its_own_heartbeat() {
    let inner = Arc::new(Counting {
        fails: Some(2),
        ..Default::default()
    });
    let beats = Beats::wrap(inner.clone(), WINDOW, WINDOW);
    let answers = futures::future::join_all((0..5).map(|n| beats.send(beat(n, "b")))).await;
    for (n, answer) in answers.iter().enumerate() {
        match n {
            2 => assert!(matches!(answer, Err(Refused::Unreachable(_)))),
            _ => assert_eq!(named(answer), Some(n as u64)),
        }
    }
}

#[tokio::test]
async fn a_zero_window_sends_each_on_its_own() {
    let inner = Arc::new(Counting::default());
    let beats = Beats::wrap(inner.clone(), Duration::ZERO, WINDOW);
    let _ = futures::future::join_all((0..4).map(|n| beats.send(beat(n, "b")))).await;
    assert_eq!(inner.messages.load(Ordering::SeqCst), 4);
    assert!(inner.batches.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_answers_keep_the_heartbeats_order() {
    let beats: Vec<_> = (0..6).map(|n| beat(n, "b")).collect();
    // Later groups answer sooner.
    let answers = answer_each(beats, WINDOW, Duration::ZERO, |beat| async move {
        let n = beat.group.shard.shard;
        tokio::time::sleep(Duration::from_micros(u64::from(100 * (6 - n)))).await;
        answer_for(n)
    })
    .await;
    let named: Vec<_> = answers.iter().map(named).collect();
    assert_eq!(named, (0..6).map(|n| Some(n as u64)).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn a_silent_member_holds_the_others_up_for_one_wait_at_most() {
    let beats: Vec<_> = (0..4).map(|n| beat(n, "b")).collect();
    let start = Instant::now();
    let answers = answer_each(beats, WINDOW, Duration::ZERO, |beat| async move {
        let n = beat.group.shard.shard;
        if n == 1 {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        answer_for(n)
    })
    .await;
    assert_eq!(start.elapsed(), Duration::from_millis(5) + WINDOW);
    for (n, answer) in answers.iter().enumerate() {
        match n {
            1 => assert!(
                matches!(answer, Err(Refused::Slow(to)) if to.group == group(1)),
                "{:?}",
                answer.as_ref().err()
            ),
            _ => assert_eq!(named(answer), Some(n as u64)),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_broker_is_waited_for_until_its_first_answer() {
    let beats: Vec<_> = (0..3).map(|n| beat(n, "b")).collect();
    // Every member takes far longer than the wait: the broker is slow, so
    // none is answered as slow.
    let answers = answer_each(beats, WINDOW, Duration::ZERO, |beat| async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        answer_for(beat.group.shard.shard)
    })
    .await;
    assert!(answers.iter().all(Result::is_ok));
}

/// A transport that answers a batch as the receiving broker does, with
/// group `n` answering `delays[n]` after the batch arrives.
struct Answering {
    delays: Vec<Duration>,
}

#[async_trait]
impl RaftTransport for Answering {
    async fn send(&self, request: RaftRequest) -> Answer {
        answer_for(request.group.shard.shard)
    }

    async fn send_beats(&self, beats: Vec<RaftRequest>, wait: Duration) -> Vec<Answer> {
        let deadline = beats
            .iter()
            .map(|beat| beat.deadline)
            .max()
            .unwrap_or_default();
        answer_each(beats, wait, deadline, |beat| async move {
            let n = beat.group.shard.shard;
            tokio::time::sleep(self.delays[n as usize]).await;
            answer_for(n)
        })
        .await
    }
}

#[tokio::test(start_paused = true)]
async fn members_a_little_behind_the_first_answer_are_not_refused() {
    // A stalled broker: the first member answers after 300 ms, the others
    // 5 and 45 ms after it.
    let ms = Duration::from_millis;
    let inner = Arc::new(Answering {
        delays: vec![ms(300), ms(305), ms(345)],
    });
    let beats = Beats::for_config(inner, &RuntimeConfig::default(), None);
    let answers = futures::future::join_all((0..3).map(|n| beats.send(beat(n, "b")))).await;
    for (n, answer) in answers.iter().enumerate() {
        assert_eq!(named(answer), Some(n as u64), "{:?}", answer.as_ref().err());
    }
}

#[tokio::test(start_paused = true)]
async fn the_wait_counts_from_the_first_answer_not_the_latest() {
    // Each answers within one wait of the one before, but the last comes
    // more than one wait after the first.
    let beats: Vec<_> = (0..4).map(|n| beat(n, "b")).collect();
    let wait = Duration::from_millis(10);
    let start = Instant::now();
    let answers = answer_each(beats, wait, Duration::ZERO, |beat| async move {
        let n = beat.group.shard.shard;
        tokio::time::sleep(Duration::from_millis(u64::from(6 * n))).await;
        answer_for(n)
    })
    .await;
    assert_eq!(start.elapsed(), wait);
    assert!(answers[..2].iter().all(Result::is_ok));
    assert!(
        answers[2..]
            .iter()
            .all(|a| matches!(a, Err(Refused::Slow(_))))
    );
}

#[tokio::test(start_paused = true)]
async fn a_late_first_answer_leaves_time_for_the_trip_back() {
    // The first answers 70 ms before the 1 s deadline: the rest get only
    // until one wait before the deadline, so the batch is back in time.
    let ms = Duration::from_millis;
    let (wait, deadline) = (ms(50), ms(1000));
    let beats: Vec<_> = (0..2).map(|n| beat(n, "b")).collect();
    let start = Instant::now();
    let answers = answer_each(beats, wait, deadline, |beat| async move {
        let n = beat.group.shard.shard;
        tokio::time::sleep(ms(930 + 30 * u64::from(n))).await;
        answer_for(n)
    })
    .await;
    assert_eq!(start.elapsed(), deadline - wait);
    assert_eq!(named(&answers[0]), Some(0));
    assert!(matches!(&answers[1], Err(Refused::Slow(_))));
}

/// A broker whose members answer as `answer_each` hands them out, group
/// `slow` 300 ms after the rest, as a member stuck behind its core's queue
/// does under load (#3032).
struct LateMember {
    slow: u32,
}

impl LateMember {
    async fn handle(slow: u32, beat: RaftRequest) -> Answer {
        let n = beat.group.shard.shard;
        let after = if n == slow { 300 } else { 5 };
        tokio::time::sleep(Duration::from_millis(after)).await;
        answer_for(n)
    }
}

#[async_trait]
impl RaftTransport for LateMember {
    async fn send(&self, request: RaftRequest) -> Answer {
        Self::handle(self.slow, request).await
    }

    async fn send_beats(&self, beats: Vec<RaftRequest>, wait: Duration) -> Vec<Answer> {
        let slow = self.slow;
        answer_each(beats, wait, Duration::ZERO, |beat| Self::handle(slow, beat)).await
    }
}

/// A heartbeat a read-index round waits on gets its member's answer however
/// late it comes. Batched with others, a member that answers more than the
/// straggler wait after the first is refused as slow, the leader counts no
/// answer, and the round waits out its whole lease (#3032).
#[tokio::test(start_paused = true)]
async fn a_heartbeat_a_read_waits_on_is_not_cut_short_by_the_others() {
    let wait = Duration::from_millis(50);
    let beats = Beats::wrap(Arc::new(LateMember { slow: 0 }), WINDOW, wait);
    let mut read = beat(0, "b");
    read.beat.alone = true;
    let sent = std::iter::once(read)
        .chain((1..4).map(|n| beat(n, "b")))
        .map(|request| beats.send(request));
    let answers = futures::future::join_all(sent).await;
    for (n, answer) in answers.iter().enumerate() {
        assert_eq!(named(answer), Some(n as u64), "{:?}", answer.as_ref().err());
    }
}

/// The same heartbeat without a read waiting goes in the batch, and is
/// refused as slow: what the read's heartbeat is kept out of.
#[tokio::test(start_paused = true)]
async fn a_late_member_in_a_batch_is_refused_as_slow() {
    let wait = Duration::from_millis(50);
    let beats = Beats::wrap(Arc::new(LateMember { slow: 0 }), WINDOW, wait);
    let sent = (0..4).map(|n| beats.send(beat(n, "b")));
    let answers = futures::future::join_all(sent).await;
    assert!(
        matches!(&answers[0], Err(Refused::Slow(_))),
        "{:?}",
        named(&answers[0])
    );
}

/// A batch's timer and send run on the runtime the transport was built on.
/// A heartbeat that joins a batch another group's thread opened is answered
/// while that thread is busy, so a cache group's heartbeat does not wait on a
/// stream group's thread (#3503).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_goes_while_the_thread_that_opened_it_is_busy() {
    let inner = Arc::new(Counting::default());
    let beats = Beats::wrap(inner.clone(), WINDOW, WINDOW);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let thread = runtime.handle().clone();
    let (stop, stopped) = oneshot::channel::<()>();
    let runner = std::thread::spawn(move || drop(runtime.block_on(stopped)));

    // The first heartbeat opens the batch from the other thread, which is
    // then kept busy before the window ends.
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (opened, opening) = oneshot::channel();
    let first = thread.spawn({
        let beats = Arc::clone(&beats);
        async move {
            let mut send = beats.send(beat(0, "b"));
            assert!(futures::poll!(&mut send).is_pending());
            let _ = opened.send(());
            let _ = held.recv();
            send.await
        }
    });
    opening.await.expect("opened");

    let second = tokio::time::timeout(Duration::from_secs(5), beats.send(beat(1, "b"))).await;
    assert_eq!(
        second.as_ref().ok().and_then(named),
        Some(1),
        "the heartbeat waited on the busy thread"
    );
    drop(release);
    assert_eq!(named(&first.await.expect("first")), Some(0));
    assert_eq!(*inner.batches.lock(), vec![vec![0, 1]]);
    drop(stop);
    runner.join().expect("runner");
}

/// A transport that notes which runtime each batch was sent from.
#[derive(Default)]
struct SentFrom(parking_lot::Mutex<Vec<tokio::runtime::Id>>);

#[async_trait]
impl RaftTransport for SentFrom {
    async fn send(&self, request: RaftRequest) -> Answer {
        answer_for(request.group.shard.shard)
    }

    async fn send_beats(&self, beats: Vec<RaftRequest>, _wait: Duration) -> Vec<Answer> {
        self.0.lock().push(tokio::runtime::Handle::current().id());
        beats
            .iter()
            .map(|beat| answer_for(beat.group.shard.shard))
            .collect()
    }
}

/// **A cache group's heartbeats are batched apart and timed and sent on the
/// transport's control runtime when it has one; a stream group's stay on the
/// runtime the groups started from.** There a broker runtime kept busy by
/// stream groups held a cache's heartbeats up for hundreds of milliseconds,
/// and stream groups gain nothing from leaving it (#3808).
#[test]
fn cache_batches_go_from_the_control_runtime_and_stream_batches_stay() {
    let control = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("control runtime");
    let broker = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("broker runtime");
    let inner = Arc::new(SentFrom::default());
    let beats = broker.block_on(async {
        Beats::wrap_on(
            Arc::clone(&inner) as Arc<dyn RaftTransport>,
            WINDOW,
            WINDOW,
            Some(control.handle().clone()),
        )
    });
    let cache_beat = |n| {
        let mut beat = beat(n, "b");
        let mut shard = (*beat.group.shard).clone();
        shard.kind = ShardKind::Cache;
        beat.group = GroupId::new(shard, 0);
        beat
    };
    let answers = broker.block_on(futures::future::join_all(
        (0..2).map(|n| beats.send(cache_beat(n))),
    ));
    assert!(answers.iter().all(|answer| named(answer).is_some()));
    let answers = broker.block_on(futures::future::join_all(
        (0..2).map(|n| beats.send(beat(n, "b"))),
    ));
    assert!(answers.iter().all(|answer| named(answer).is_some()));
    assert_eq!(
        *inner.0.lock(),
        vec![control.handle().id(), broker.handle().id()]
    );
}
