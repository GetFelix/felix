use std::sync::{Arc, Mutex};

use futures::channel::mpsc;
use openraft::entry::RaftEntry;
use openraft::error::Unreachable;
use openraft::type_config::alias::{CommittedLeaderIdOf, EntryOf, LogIdOf};
use openraft::vote::{RaftLeaderId, RaftVote};
use tokio::sync::oneshot;

use super::*;
use crate::raft::types::MemberId;

const HOLD: Duration = Duration::from_millis(1);

/// A follower that takes every append whole, and records when each came
/// and whether it was sent as a commit.
#[derive(Clone, Default)]
struct Follower(Arc<Mutex<Vec<(tokio::time::Instant, Append, bool)>>>);

impl Follower {
    /// What each append was, as `(term, prev, last, commit)`.
    fn sent(&self) -> Vec<(u64, u64, u64, u64)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|(_, rpc, _)| shape(rpc))
            .collect()
    }

    fn sent_at(&self) -> Vec<tokio::time::Instant> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|(at, _, _)| *at)
            .collect()
    }

    fn commits(&self) -> Vec<bool> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|(_, _, commit)| *commit)
            .collect()
    }
}

impl Appender for Follower {
    async fn append(&self, rpc: Append, _: RPCOption, commit: bool) -> Answer {
        let matched = last_of(&rpc);
        self.0
            .lock()
            .unwrap()
            .push((tokio::time::Instant::now(), rpc, commit));
        Ok(Ok(matched))
    }
}

fn last_of(rpc: &Append) -> Option<LogIdOf<ShardTypes>> {
    rpc.entries
        .last()
        .map(|entry| entry.log_id())
        .or(rpc.prev_log_id)
}

fn log_id(index: u64) -> LogIdOf<ShardTypes> {
    LogIdOf::<ShardTypes> {
        leader_id: CommittedLeaderIdOf::<ShardTypes> { term: 2 },
        index,
    }
}

fn append(term: u64, prev: u64, last: u64, commit: u64) -> Append {
    let leader = openraft::impls::leader_id_std::LeaderId::new(term, MemberId::new("a", 1));
    Append {
        vote: VoteOf::<ShardTypes>::from_leader_id(leader, true),
        prev_log_id: Some(log_id(prev)),
        leader_commit: Some(log_id(commit)),
        entries: (prev + 1..=last)
            .map(|index| EntryOf::<ShardTypes>::new_blank(log_id(index)))
            .collect(),
    }
}

fn shape(rpc: &Append) -> (u64, u64, u64, u64) {
    let index = |log_id: Option<LogIdOf<ShardTypes>>| log_id.map_or(0, |log_id| log_id.index);
    let last = rpc
        .entries
        .last()
        .map(|entry| entry.log_id())
        .or(rpc.prev_log_id);
    (
        rpc.vote.leader_id().term(),
        index(rpc.prev_log_id),
        index(last),
        index(rpc.leader_commit),
    )
}

fn option() -> RPCOption {
    RPCOption::new(Duration::from_secs(1))
}

/// Sends `appends` through the stream, then waits `then` with the input
/// still open before ending it. Returns every answer.
async fn run(follower: &mut Follower, appends: Vec<Append>, then: Duration) -> Vec<Answer> {
    run_holding(HOLD, follower, appends, then).await
}

/// [`run`] with a commit hold of `hold`.
async fn run_holding(
    hold: Duration,
    follower: &mut Follower,
    appends: Vec<Append>,
    then: Duration,
) -> Vec<Answer> {
    let (tx, rx) = mpsc::unbounded();
    for rpc in appends {
        tx.unbounded_send(rpc).unwrap();
    }
    let follower = Arc::new(follower.clone());
    let answers = stream_append(follower, rx, option(), hold, WINDOW, false)
        .await
        .unwrap();
    let ending = async move {
        tokio::time::sleep(then).await;
        drop(tx);
    };
    let (answers, ()) = tokio::join!(answers.collect::<Vec<_>>(), ending);
    answers
}

#[tokio::test(start_paused = true)]
async fn a_commit_only_append_goes_with_the_next_append() {
    let mut follower = Follower::default();
    let answers = run(
        &mut follower,
        vec![append(2, 5, 5, 5), append(2, 5, 7, 5)],
        Duration::ZERO,
    )
    .await;
    assert_eq!(follower.sent(), vec![(2, 5, 7, 5)]);
    // One answer acknowledges both requests: openraft drains its in-flight
    // queue up to the matching log id.
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].as_ref().unwrap(), &Ok(Some(log_id(7))));
}

#[tokio::test(start_paused = true)]
async fn a_later_commit_replaces_an_earlier_one() {
    let mut follower = Follower::default();
    let start = tokio::time::Instant::now();
    run(
        &mut follower,
        vec![append(2, 5, 5, 4), append(2, 5, 5, 5)],
        Duration::from_millis(10),
    )
    .await;
    assert_eq!(follower.sent(), vec![(2, 5, 5, 5)]);
    // The hold runs from the first one, so a stream of commits cannot keep
    // the followers waiting.
    let waited = follower.sent_at()[0] - start;
    assert!(waited >= HOLD && waited < HOLD * 2, "{waited:?}");
}

/// With no hold a commit waits on no timer: one set for now still fires up
/// to a millisecond later, and a follower's subscribers wait it out (#3907).
#[tokio::test(start_paused = true)]
async fn without_a_hold_a_commit_goes_at_once() {
    let mut follower = Follower::default();
    // Off the timer's whole-millisecond tick, where rounding up shows.
    tokio::time::advance(Duration::from_micros(300)).await;
    let start = tokio::time::Instant::now();
    run_holding(
        Duration::ZERO,
        &mut follower,
        vec![append(2, 5, 5, 5)],
        Duration::from_secs(1),
    )
    .await;
    assert_eq!(follower.sent(), vec![(2, 5, 5, 5)]);
    assert_eq!(follower.sent_at()[0] - start, Duration::ZERO);
}

/// An append that is ready still replaces the commit before it.
#[tokio::test(start_paused = true)]
async fn without_a_hold_a_ready_append_still_carries_the_commit() {
    let mut follower = Follower::default();
    run_holding(
        Duration::ZERO,
        &mut follower,
        vec![append(2, 5, 5, 5), append(2, 5, 7, 5)],
        Duration::ZERO,
    )
    .await;
    assert_eq!(follower.sent(), vec![(2, 5, 7, 5)]);
}

#[tokio::test(start_paused = true)]
async fn a_commit_with_nothing_after_it_goes_after_the_hold() {
    let mut follower = Follower::default();
    let start = tokio::time::Instant::now();
    run(
        &mut follower,
        vec![append(2, 5, 5, 5)],
        Duration::from_secs(1),
    )
    .await;
    assert_eq!(follower.sent(), vec![(2, 5, 5, 5)]);
    let waited = follower.sent_at()[0] - start;
    assert!(waited >= HOLD && waited < HOLD * 2, "{waited:?}");
}

/// A commit-only append from the replication client is sent as a commit,
/// which the router keeps out of heartbeat batches. One from openraft's
/// heartbeat client is sent as a heartbeat (#3687).
#[tokio::test(start_paused = true)]
async fn a_commit_is_sent_as_a_commit_and_a_heartbeat_as_a_heartbeat() {
    let mut follower = Follower::default();
    run(
        &mut follower,
        vec![append(2, 5, 6, 5), append(2, 6, 6, 6)],
        Duration::from_secs(1),
    )
    .await;
    let heartbeat = futures::stream::iter([append(2, 6, 6, 6)]);
    let answers = stream_append(
        Arc::new(follower.clone()),
        heartbeat,
        option(),
        HOLD,
        WINDOW,
        true,
    )
    .await
    .unwrap();
    assert_eq!(answers.collect::<Vec<_>>().await.len(), 1);
    assert_eq!(
        follower.sent(),
        vec![(2, 5, 6, 5), (2, 6, 6, 6), (2, 6, 6, 6)]
    );
    assert_eq!(follower.commits(), vec![false, true, false]);
}

/// A commit that reaches an idle replication task goes as a stream of one
/// append with no entries, the shape of a heartbeat. It is still a commit:
/// in a heartbeat batch it held up the follower's next write for the
/// window (#3849).
#[tokio::test(start_paused = true)]
async fn a_commit_alone_in_its_stream_is_still_a_commit() {
    let mut follower = Follower::default();
    run(&mut follower, vec![append(2, 6, 6, 6)], Duration::ZERO).await;
    assert_eq!(follower.sent(), vec![(2, 6, 6, 6)]);
    assert_eq!(follower.commits(), vec![true]);
}

/// A commit that is the last append of its stream is still a commit. openraft
/// opens the next stream only once every append of this one is answered, so
/// in a heartbeat batch it would hold up the next write for the window.
#[tokio::test(start_paused = true)]
async fn a_commit_that_ends_its_stream_is_still_a_commit() {
    let mut follower = Follower::default();
    run(
        &mut follower,
        vec![append(2, 5, 6, 5), append(2, 6, 6, 6)],
        Duration::ZERO,
    )
    .await;
    assert_eq!(follower.sent(), vec![(2, 5, 6, 5), (2, 6, 6, 6)]);
    assert_eq!(follower.commits(), vec![false, true]);
}

#[tokio::test(start_paused = true)]
async fn a_held_append_goes_when_openraft_ends_the_stream() {
    let mut follower = Follower::default();
    let start = tokio::time::Instant::now();
    let answers = run(&mut follower, vec![append(2, 5, 5, 5)], Duration::ZERO).await;
    assert_eq!(follower.sent(), vec![(2, 5, 5, 5)]);
    assert_eq!(follower.sent_at()[0], start);
    assert_eq!(answers.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_append_that_would_answer_differently_replaces_nothing() {
    for next in [
        // Another vote: the follower may refuse one and take the other.
        append(3, 5, 7, 5),
        // Another previous entry to check.
        append(2, 4, 7, 5),
        // A lower commit, which would leave the follower behind.
        append(2, 5, 7, 4),
    ] {
        let mut follower = Follower::default();
        let held = append(2, 5, 5, 5);
        let shapes = vec![shape(&held), shape(&next)];
        let answers = run(&mut follower, vec![held, next], Duration::ZERO).await;
        assert_eq!(follower.sent(), shapes);
        assert_eq!(answers.len(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn an_append_with_entries_is_never_held() {
    let mut follower = Follower::default();
    let start = tokio::time::Instant::now();
    run(
        &mut follower,
        vec![append(2, 5, 7, 5)],
        Duration::from_secs(1),
    )
    .await;
    assert_eq!(follower.sent_at(), vec![start]);
}

/// An append as `(term, prev, last, commit)`.
type Shape = (u64, u64, u64, u64);

/// A follower that answers each append only when the test says so, with
/// the answer the test gives.
#[derive(Default)]
struct Gated {
    waiting: Mutex<Vec<(Shape, oneshot::Sender<Answer>)>>,
}

impl Gated {
    fn arrived(&self) -> Vec<Shape> {
        self.waiting
            .lock()
            .unwrap()
            .iter()
            .map(|(shape, _)| *shape)
            .collect()
    }

    /// Answers the append that arrived `nth`, with what `answer` makes of it.
    fn answer(&self, nth: usize, answer: impl FnOnce(Shape) -> Answer) {
        let mut waiting = self.waiting.lock().unwrap();
        let (shape, _) = waiting[nth];
        let (_, tx) = std::mem::replace(&mut waiting[nth], (shape, oneshot::channel().0));
        tx.send(answer(shape)).ok();
    }
}

impl Appender for Gated {
    async fn append(&self, rpc: Append, _: RPCOption, _: bool) -> Answer {
        let (tx, rx) = oneshot::channel();
        self.waiting.lock().unwrap().push((shape(&rpc), tx));
        rx.await
            .unwrap_or_else(|_| Err(Unreachable::new(&std::io::Error::other("dropped")).into()))
    }
}

fn whole((_, _, last, _): Shape) -> Answer {
    Ok(Ok(Some(log_id(last))))
}

fn refused((_, prev, _, _): Shape) -> Answer {
    Ok(Err(AppendError::Conflict {
        log_id: log_id(prev),
        hint: None,
    }))
}

fn unreachable(_: Shape) -> Answer {
    Err(Unreachable::new(&std::io::Error::other("lost")).into())
}

fn higher(_: Shape) -> Answer {
    let leader = openraft::impls::leader_id_std::LeaderId::new(3, MemberId::new("b", 1));
    Ok(Err(AppendError::HigherVote(
        VoteOf::<ShardTypes>::from_leader_id(leader, true),
    )))
}

/// Starts a stream of `appends` to `follower` that stays open, and
/// collects its answers as they come.
fn start(
    follower: &Arc<Gated>,
    appends: Vec<Append>,
) -> (
    mpsc::UnboundedSender<Append>,
    Arc<Mutex<Vec<Answer>>>,
    tokio::task::JoinHandle<()>,
) {
    let (tx, rx) = mpsc::unbounded();
    for rpc in appends {
        tx.unbounded_send(rpc).unwrap();
    }
    let got = Arc::new(Mutex::new(Vec::new()));
    let follower = Arc::clone(follower);
    let into = Arc::clone(&got);
    let task = tokio::spawn(async move {
        let mut answers = stream_append(follower, rx, option(), HOLD, WINDOW, false)
            .await
            .unwrap();
        while let Some(answer) = answers.next().await {
            into.lock().unwrap().push(answer);
        }
    });
    (tx, got, task)
}

async fn settle() {
    tokio::time::sleep(Duration::from_millis(10)).await;
}

fn acked(answers: &Mutex<Vec<Answer>>) -> Vec<String> {
    answers
        .lock()
        .unwrap()
        .iter()
        .map(|answer| match answer {
            Ok(Ok(Some(log_id))) => format!("ok {}", log_id.index),
            Ok(Ok(None)) => "ok none".to_string(),
            Ok(Err(AppendError::Conflict { log_id, .. })) => format!("refused {}", log_id.index),
            Ok(Err(AppendError::HigherVote(_))) => "higher vote".to_string(),
            Err(_) => "error".to_string(),
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn appends_to_a_follower_go_out_before_their_answers_come_back() {
    let follower = Arc::new(Gated::default());
    let appends = (0..4).map(|n| append(2, 5 + n, 6 + n, 5)).collect();
    let (tx, got, task) = start(&follower, appends);
    settle().await;
    // A window's worth is out with no answer back, and no more.
    assert_eq!(
        follower.arrived(),
        vec![(2, 5, 6, 5), (2, 6, 7, 5), (2, 7, 8, 5)]
    );
    // Answered out of order, they reach openraft in the order they went.
    follower.answer(2, whole);
    follower.answer(1, whole);
    settle().await;
    assert!(acked(&got).is_empty(), "{:?}", acked(&got));
    follower.answer(0, whole);
    settle().await;
    assert_eq!(acked(&got), ["ok 6", "ok 7", "ok 8"]);
    // Each answer freed a place, and the next append went.
    assert_eq!(follower.arrived().len(), 4);
    follower.answer(3, whole);
    settle().await;
    assert_eq!(acked(&got), ["ok 6", "ok 7", "ok 8", "ok 9"]);
    drop(tx);
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_refusal_after_an_acknowledgement_ends_the_stream_unreported() {
    for (behind, reported) in [
        (refused as fn(_) -> Answer, None),
        (unreachable, None),
        (higher, Some("higher vote")),
    ] {
        let follower = Arc::new(Gated::default());
        let appends = (0..3).map(|n| append(2, 5 + n, 6 + n, 5)).collect();
        let (_tx, got, task) = start(&follower, appends);
        settle().await;
        follower.answer(1, behind);
        follower.answer(0, whole);
        // The stream ends without the third append's answer.
        task.await.unwrap();
        let mut want = vec!["ok 6"];
        want.extend(reported);
        assert_eq!(acked(&got), want);
    }
}

#[tokio::test(start_paused = true)]
async fn the_first_answer_of_a_stream_reaches_openraft_whatever_it_is() {
    for (first, reported) in [
        (refused as fn(_) -> Answer, "refused 5"),
        (unreachable, "error"),
        (higher, "higher vote"),
    ] {
        let follower = Arc::new(Gated::default());
        let appends = (0..2).map(|n| append(2, 5 + n, 6 + n, 5)).collect();
        let (_tx, got, task) = start(&follower, appends);
        settle().await;
        follower.answer(1, whole);
        follower.answer(0, first);
        task.await.unwrap();
        assert_eq!(acked(&got), [reported]);
    }
}

/// A follower with openraft's check: it takes an append only when it holds
/// the entry before it. The first append it is sent arrives after the
/// second, as when the follower's broker starts the second's task first.
#[derive(Default)]
struct Reordering {
    last: Mutex<u64>,
    first: tokio::sync::Notify,
    seen: Mutex<u32>,
}

impl Appender for Reordering {
    async fn append(&self, rpc: Append, _: RPCOption, _: bool) -> Answer {
        let nth = {
            let mut seen = self.seen.lock().unwrap();
            *seen += 1;
            *seen
        };
        if nth == 1 {
            self.first.notified().await;
        }
        let (_, prev, last, _) = shape(&rpc);
        let answer = {
            let mut held = self.last.lock().unwrap();
            if prev <= *held {
                *held = (*held).max(last);
                Ok(Ok(Some(log_id(last))))
            } else {
                Ok(Err(AppendError::Conflict {
                    log_id: log_id(prev),
                    hint: None,
                }))
            }
        };
        if nth == 2 {
            self.first.notify_one();
        }
        answer
    }
}

#[tokio::test(start_paused = true)]
async fn a_reordered_append_is_refused_and_sent_again() {
    let follower = Arc::new(Reordering::default());
    *follower.last.lock().unwrap() = 5;
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(append(2, 5, 6, 5)).unwrap();
    tx.unbounded_send(append(2, 6, 7, 5)).unwrap();
    let answers = stream_append(Arc::clone(&follower), rx, option(), HOLD, WINDOW, false)
        .await
        .unwrap()
        .collect::<Vec<_>>();
    // Sent one at a time, the first would wait for the second for good.
    let answers = tokio::time::timeout(Duration::from_secs(1), answers)
        .await
        .expect("both appends went out");
    // The second got there first and was refused; openraft hears only that
    // the first was taken, and the stream ends.
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].as_ref().unwrap(), &Ok(Some(log_id(6))));
    assert_eq!(*follower.last.lock().unwrap(), 6);
    // openraft's next stream starts from what was acknowledged.
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(append(2, 6, 7, 5)).unwrap();
    drop(tx);
    let answers: Vec<_> = stream_append(Arc::clone(&follower), rx, option(), HOLD, WINDOW, false)
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].as_ref().unwrap(), &Ok(Some(log_id(7))));
    assert_eq!(*follower.last.lock().unwrap(), 7);
}

#[tokio::test(start_paused = true)]
async fn a_commit_only_append_waits_for_the_appends_in_flight() {
    let follower = Arc::new(Gated::default());
    let (tx, got, task) = start(&follower, vec![append(2, 5, 6, 5), append(2, 6, 6, 6)]);
    settle().await;
    // It would go on another stream than the append before it and could
    // get there first.
    assert_eq!(follower.arrived(), vec![(2, 5, 6, 5)]);
    follower.answer(0, whole);
    settle().await;
    assert_eq!(follower.arrived(), vec![(2, 5, 6, 5), (2, 6, 6, 6)]);
    follower.answer(1, whole);
    settle().await;
    assert_eq!(acked(&got), ["ok 6", "ok 6"]);
    drop(tx);
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_held_commit_only_append_is_replaced_by_the_next_append() {
    let follower = Arc::new(Gated::default());
    let (tx, got, task) = start(&follower, vec![append(2, 5, 6, 5), append(2, 6, 6, 6)]);
    settle().await;
    tx.unbounded_send(append(2, 6, 8, 6)).unwrap();
    settle().await;
    assert_eq!(follower.arrived(), vec![(2, 5, 6, 5), (2, 6, 8, 6)]);
    follower.answer(0, whole);
    follower.answer(1, whole);
    settle().await;
    assert_eq!(acked(&got), ["ok 6", "ok 8"]);
    drop(tx);
    task.await.unwrap();
}

/// A follower that writes an append, answers it once synced, and can crash:
/// appends written and not yet synced are lost, and those in flight get no
/// answer.
#[derive(Default)]
struct Crashing {
    /// The last entry written, and the last synced.
    log: Mutex<(u64, u64)>,
    /// Syncs waiting, by the entry they make durable.
    syncing: Mutex<Vec<(u64, oneshot::Sender<()>)>>,
}

impl Crashing {
    /// Syncs everything written up to `upto`.
    fn sync(&self, upto: u64) {
        let mut log = self.log.lock().unwrap();
        log.1 = log.1.max(upto);
        let mut syncing = self.syncing.lock().unwrap();
        for (_, tx) in syncing.extract_if(.., |(last, _)| *last <= upto) {
            tx.send(()).ok();
        }
    }

    /// Drops what is not synced and every sync waiting.
    fn crash(&self) {
        let mut log = self.log.lock().unwrap();
        log.0 = log.1;
        self.syncing.lock().unwrap().clear();
    }
}

impl Appender for Crashing {
    async fn append(&self, rpc: Append, _: RPCOption, _: bool) -> Answer {
        let (_, prev, last, _) = shape(&rpc);
        let synced = {
            let mut log = self.log.lock().unwrap();
            if prev > log.0 {
                return refused(shape(&rpc));
            }
            log.0 = last;
            let (tx, rx) = oneshot::channel();
            self.syncing.lock().unwrap().push((last, tx));
            rx
        };
        match synced.await {
            Ok(()) => Ok(Ok(Some(log_id(last)))),
            Err(_) => unreachable(shape(&rpc)),
        }
    }
}

/// **A follower that crashes with a window in flight loses only entries it
/// never acknowledged, and the leader hears of none of them.** The answers
/// cut off by the crash end the stream quietly behind the acknowledgement,
/// and the next stream starts from it and fills the lost tail.
#[tokio::test(start_paused = true)]
async fn a_crash_mid_window_loses_only_what_was_never_acknowledged() {
    let follower = Arc::new(Crashing::default());
    follower.log.lock().unwrap().0 = 5;
    follower.log.lock().unwrap().1 = 5;
    let (tx, rx) = mpsc::unbounded();
    for n in 0..3 {
        tx.unbounded_send(append(2, 5 + n, 6 + n, 5)).unwrap();
    }
    let answers = stream_append(Arc::clone(&follower), rx, option(), HOLD, WINDOW, false)
        .await
        .unwrap()
        .collect::<Vec<_>>();
    let crash = async {
        settle().await;
        // All three are written; only the first is synced and answered.
        assert_eq!(follower.log.lock().unwrap().0, 8);
        follower.sync(6);
        settle().await;
        follower.crash();
    };
    let (answers, ()) = tokio::join!(answers, crash);
    let acked: Vec<_> = answers
        .iter()
        .map(|answer| answer.as_ref().ok().cloned())
        .collect();
    assert_eq!(acked, [Some(Ok(Some(log_id(6))))]);
    assert_eq!(*follower.log.lock().unwrap(), (6, 6));
    drop(tx);

    // openraft's next stream sends again from what was acknowledged.
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(append(2, 6, 8, 5)).unwrap();
    drop(tx);
    let answers = stream_append(Arc::clone(&follower), rx, option(), HOLD, WINDOW, false)
        .await
        .unwrap()
        .collect::<Vec<_>>();
    let sync = async {
        settle().await;
        follower.sync(8);
    };
    let (answers, ()) = tokio::join!(answers, sync);
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].as_ref().unwrap(), &Ok(Some(log_id(8))));
    assert_eq!(*follower.log.lock().unwrap(), (8, 8));
}

/// **An append goes ahead of the answer before it only once that answer is
/// late.** Answered on time, appends go one at a time and each carries what
/// came meanwhile; a follower slower than its last round trip opens the
/// window.
#[tokio::test(start_paused = true)]
async fn the_window_opens_only_when_an_answer_is_late() {
    let follower = Arc::new(Gated::default());
    let (tx, got, task) = start(&follower, vec![append(2, 5, 6, 5)]);
    settle().await;
    // Answered after ten milliseconds: that is the round trip now.
    follower.answer(0, whole);
    settle().await;
    assert_eq!(acked(&got), ["ok 6"]);
    tx.unbounded_send(append(2, 6, 7, 5)).unwrap();
    tokio::time::sleep(Duration::from_millis(1)).await;
    tx.unbounded_send(append(2, 7, 8, 5)).unwrap();
    tokio::time::sleep(Duration::from_millis(4)).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    // The second append is out for less than two round trips: the third
    // waits.
    assert_eq!(follower.arrived().len(), 2);
    tokio::time::sleep(Duration::from_millis(10)).await;
    // Now its answer is late, and the third goes beside it.
    assert_eq!(follower.arrived().len(), 3);
    follower.answer(1, whole);
    follower.answer(2, whole);
    settle().await;
    assert_eq!(acked(&got), ["ok 6", "ok 7", "ok 8"]);
    drop(tx);
    task.await.unwrap();
}
