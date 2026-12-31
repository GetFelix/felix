//! Subscribers of a Raft shard get committed records only: on the leader
//! from the publisher's own batch, and on any other member from its log,
//! up to what it has applied.

use felix_broker::{
    Attribution, Broker, BrokerError, ConsistencyLevel, DeliveryEnvelope, ReadBound, StartPosition,
    StreamHandle, StreamMetadata, SubscriptionGuard, SubscriptionReceiver,
};
use felix_storage::EphemeralCache;
use felix_storage::log::Index;
use felix_storage::log::{AppendOnlyLog, ReadRange, RecordMark};
use tokio::sync::oneshot;

use super::super::deliver::{Proposed, settled};
use super::super::lease;
use super::super::propose::{Heard, Unacknowledged};
use super::commit::{Led, led, led_batched, led_switched, led_with, lost};
use super::propose::{cut_after_first, write_each};
use super::*;
use crate::engine::{CommitError, Written};

/// A broker whose `orders` stream is bounded by `engine` at every level and
/// told each time the commit index moves.
pub(super) async fn broker_on(engine: &RaftEngine) -> (Broker, StreamHandle) {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.set_read_bounds(Arc::new(RaftReads::new(engine.clone())));
    broker.register_tenant("t").await.expect("tenant");
    broker.register_namespace("t", "ns").await.expect("ns");
    let metadata = StreamMetadata {
        consistency: ConsistencyLevel::Leader,
        ..Default::default()
    };
    let registered = broker.register_stream("t", "ns", "orders", metadata);
    registered.await.expect("stream");
    let handle = broker.resolve_stream_handle("t", "ns", "orders", 0).await;
    let handle = handle.expect("handle");
    handle.bound_every_level();
    engine
        .shard(&shard(0))
        .expect("a member here")
        .follow_commits(handle.clone())
        .expect("a member here");
    (broker, handle)
}

async fn subscriber(broker: &Broker) -> (SubscriptionReceiver, SubscriptionGuard) {
    let subscription = broker.subscribe("t", "ns", "orders", 0).await;
    subscription.expect("subscribe").into_parts()
}

async fn nothing(receiver: &mut SubscriptionReceiver) {
    let got = tokio::time::timeout(Duration::from_millis(300), receiver.recv()).await;
    assert!(got.is_err(), "delivered before it was committed: {got:?}");
}

async fn next(receiver: &mut SubscriptionReceiver) -> DeliveryEnvelope {
    let got = tokio::time::timeout(PATIENCE, receiver.recv()).await;
    got.expect("delivered in time").expect("subscription open")
}

type Publishing = tokio::task::JoinHandle<Result<felix_broker::PublishOutcome, CommitError>>;

fn publish(led: &Led, broker: &Broker, handle: &StreamHandle, payload: Bytes) -> Publishing {
    publish_within(&led.engine, broker, handle, payload, PATIENCE)
}

fn publish_within(
    engine: &RaftEngine,
    broker: &Broker,
    handle: &StreamHandle,
    payload: Bytes,
    timeout: Duration,
) -> Publishing {
    publish_answered(engine, broker, handle, payload, AnswerAt::Commit, timeout)
}

/// A publish answered on the leader lease when it holds, as a `Leader`
/// stream's is.
fn publish_on_lease(
    led: &Led,
    broker: &Broker,
    handle: &StreamHandle,
    payload: Bytes,
) -> Publishing {
    let answer = AnswerAt::Lease;
    publish_answered(&led.engine, broker, handle, payload, answer, PATIENCE)
}

fn publish_answered(
    engine: &RaftEngine,
    broker: &Broker,
    handle: &StreamHandle,
    payload: Bytes,
    answer: AnswerAt,
    timeout: Duration,
) -> Publishing {
    let ack = AckAt::Flushed;
    publish_acked(engine, broker, handle, payload, ack, answer, timeout)
}

/// A publish answered once a majority has written it, as a `Quorum`
/// stream's is when it is not fsynced on commit.
fn publish_on_majority(
    led: &Led,
    broker: &Broker,
    handle: &StreamHandle,
    payload: Bytes,
) -> Publishing {
    let (ack, answer) = (AckAt::Written, AnswerAt::Majority);
    publish_acked(&led.engine, broker, handle, payload, ack, answer, PATIENCE)
}

fn publish_acked(
    engine: &RaftEngine,
    broker: &Broker,
    handle: &StreamHandle,
    payload: Bytes,
    ack: AckAt,
    answer: AnswerAt,
    timeout: Duration,
) -> Publishing {
    let proposed = engine.shard(&shard(0)).expect("a member here").publish(
        broker,
        handle,
        None,
        vec![payload],
        ack,
        answer,
        timeout,
    );
    tokio::spawn(proposed.expect("proposed").complete())
}

/// **A record no majority holds reaches no subscriber, and once one holds
/// it the subscriber gets the publisher's own bytes at the offset the log
/// gave it.** Fed at the write instead, a subscriber would hold a record a
/// failover can still take.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_is_delivered_only_once_a_majority_holds_it() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;

    led.cut_followers();
    let payload = Bytes::from(vec![42u8; 32]);
    let published = publish(&led, &broker, &handle, payload.clone());
    eventually(|| {
        let status = led.status();
        (status.flushed?.index > Index::new(led.committed)).then_some(())
    })
    .await;
    nothing(&mut receiver).await;
    assert_eq!(handle.read_bound(), ReadBound::Committed(led.committed + 1));

    led.heal();
    let envelope = next(&mut receiver).await;
    let offset = led.committed + 1;
    assert_eq!(envelope.base_offset(), Some(offset));
    assert_eq!(envelope.payloads().len(), 1);
    assert_eq!(envelope.payloads()[0].as_ptr(), payload.as_ptr());
    let outcome = published.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((offset, offset)));
    led.cluster.stop().await;
}

/// **A leader that wrote a record and was deposed before it committed never
/// delivers it, though a newer leader's entry later commits at its
/// offset.** Released when the commit index passed the offset, the old
/// leader's subscriber would hold a record no log keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_a_later_leader_replaced_reaches_no_subscriber() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;

    led.cut_followers();
    let published = publish(&led, &broker, &handle, Bytes::from_static(b"mine"));
    eventually(|| {
        let status = led.status();
        (status.flushed?.index > Index::new(led.committed)).then_some(())
    })
    .await;

    let old = led.leader.broker.to_string();
    led.cluster.net.muted.lock().insert(old.clone());
    *led.cluster.net.cut.lock() = HashSet::from([old]);
    let theirs = led.cluster.write(0, b"theirs").await;
    assert!(theirs > led.committed + 1, "the offset was not taken");
    assert_ne!(led.cluster.elected(0).await, led.leader);

    led.heal();
    eventually(|| match handle.read_bound() {
        ReadBound::Committed(bound) => (bound > theirs).then_some(()),
        _ => None,
    })
    .await;
    let outcome = published.await.expect("joined");
    assert!(
        matches!(outcome, Err(CommitError::LeadershipLost { .. })),
        "{outcome:?}"
    );
    nothing(&mut receiver).await;
    led.cluster.stop().await;
}

/// **A follower's readers never see past what it has applied, and are
/// woken each time that moves.** Bounded by its log instead, a reader on a
/// follower that has flushed records but not yet heard them committed would
/// be shown records the leader has not committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_followers_readers_stop_at_what_it_applied() {
    let mut led = led().await;
    let follower = led.followers().next().expect("a follower");
    let engine = RaftEngine::new(led.cluster.runtime(&follower));
    let (_broker, handle) = broker_on(&engine).await;
    let applied = |handle: &StreamHandle| match handle.read_bound() {
        ReadBound::Committed(bound) => bound,
        other => panic!("not bounded by the commit index: {other:?}"),
    };
    let within = async |handle: &StreamHandle| {
        let bound = applied(handle);
        let leader = led.committed_on(&led.leader.broker).await;
        let here = led.committed_on(&follower).await;
        assert!(bound <= leader, "bound {bound} past the leader's {leader}");
        assert!(bound <= here, "bound {bound} past this member's {here}");
        bound
    };
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while within(&handle).await != led.committed + 1 {
        assert!(tokio::time::Instant::now() < deadline, "never applied");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // The leader's log runs ahead of every follower's.
    led.cut_followers();
    let mut end = 0;
    for round in 0..4 {
        end = led.propose(round % 3 + 1).await.end;
        assert_eq!(within(&handle).await, led.committed + 1);
    }

    let appended = handle.appended();
    let woken = appended.notified();
    tokio::pin!(woken);
    woken.as_mut().enable();
    led.heal();
    // Sampled while the follower stores, flushes and applies, racing the
    // leader's commit: the bound never runs ahead of either.
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while within(&handle).await < end {
        assert!(tokio::time::Instant::now() < deadline, "never applied");
        tokio::task::yield_now().await;
    }
    tokio::time::timeout(PATIENCE, woken)
        .await
        .expect("a reader waiting at the bound is woken");
    led.cluster.stop().await;
}

/// **A batch whose commit outlasted its publisher's timeout is still
/// delivered once it commits, before the batch proposed after it.** Dropped
/// at the timeout, the later batch would go out at the higher offset and
/// live subscribers would never get the earlier, committed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_committed_after_its_timeout_goes_out_before_the_next() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;

    led.cut_followers();
    let slow = Bytes::from_static(b"slow");
    let timeout = Duration::from_millis(200);
    let slow_published = publish_within(&led.engine, &broker, &handle, slow.clone(), timeout);
    let next_published = publish(&led, &broker, &handle, Bytes::from_static(b"next"));
    let outcome = slow_published.await.expect("joined");
    assert!(
        matches!(outcome, Err(CommitError::TimedOut { .. })),
        "{outcome:?}"
    );
    nothing(&mut receiver).await;

    led.heal();
    let first = next(&mut receiver).await;
    assert_eq!(first.base_offset(), Some(led.committed + 1));
    assert_eq!(first.payloads(), [slow]);
    let second = next(&mut receiver).await;
    assert_eq!(second.base_offset(), Some(led.committed + 2));
    let outcome = next_published.await.expect("joined").expect("committed");
    assert_eq!(
        outcome.offsets,
        Some((led.committed + 2, led.committed + 2))
    );
    led.cluster.stop().await;
}

/// **Publishes dropped while their leader cannot commit leave no task or
/// waiter behind once the shard closes.** The commit wait behind a delivery
/// has no deadline, so nothing but the commit, a lost leadership or the
/// member's stop ends it; a dropped publisher's delivery runs on a task of
/// its own until one does. Closing the stream ends its release of the gaps
/// they leave.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publishes_dropped_on_a_leader_that_cannot_commit_end_when_the_shard_closes() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    // Only the publishes run here, so its live tasks are theirs.
    let publishers = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime");

    led.cut_followers();
    let mut publishing = Vec::new();
    for _ in 0..8 {
        let proposed = led.engine.shard(&shard(0)).expect("a member here").publish(
            &broker,
            &handle,
            None,
            vec![Bytes::from_static(b"never")],
            AckAt::Flushed,
            AnswerAt::Commit,
            PATIENCE,
        );
        publishing.push(publishers.spawn(proposed.expect("proposed").complete()));
    }
    // The publishers' connections drop before any commit.
    for publish in &publishing {
        publish.abort();
    }
    for publish in publishing {
        assert!(publish.await.expect_err("aborted").is_cancelled());
    }
    let metrics = publishers.metrics();
    assert!(
        metrics.num_alive_tasks() > 0,
        "the deliveries ended before the shard closed"
    );

    let runtime = led.cluster.runtime(&led.leader.broker);
    assert!(runtime.close(&shard(0)).await, "the shard was open");
    // As a broker closes a shard: its group, then the stream's state, whose
    // release of held batches ends with it.
    let close = broker.close_stream_shard("t", "ns", "orders", 0, None);
    close.await.expect("closed");
    eventually(|| (metrics.num_alive_tasks() == 0).then_some(())).await;
    publishers.shutdown_background();
    led.cluster.stop().await;
}

/// **Offsets the log used for entries holding no record reach subscribers
/// as skipped.** A new group's first entries are its membership and the
/// leader's blank entry; reported as nothing, the first record would arrive
/// after a jump a subscriber reads as a drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn entries_holding_no_record_reach_subscribers_as_skipped() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let engine = RaftEngine::new(cluster.runtime(&leader.broker));
    let (broker, handle) = broker_on(&engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;

    let published = publish_within(
        &engine,
        &broker,
        &handle,
        Bytes::from_static(b"a"),
        PATIENCE,
    );
    let envelope = next(&mut receiver).await;
    let first = envelope.base_offset().expect("an offset");
    assert!(first > 0, "nothing came before the first record");
    assert_eq!(envelope.skipped_before(), first);
    published.await.expect("joined").expect("committed");
    cluster.stop().await;
}

/// **A batch admitted at another term than the one this broker leads is
/// not written and not delivered.** A broker deposed and elected again
/// between the caller's look and the proposal leads a term whose stream
/// may not be at the committed tail yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_admitted_at_another_term_is_not_written() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let term = led.status().term;
    let at = |term: u64, payload: &'static [u8]| {
        let payloads = vec![Bytes::from_static(payload)];
        let proposed = led.engine.shard(&shard(0)).expect("a member here").publish(
            &broker,
            &handle,
            Some(term),
            payloads,
            AckAt::Flushed,
            AnswerAt::Commit,
            PATIENCE,
        );
        tokio::spawn(proposed.expect("proposed").complete())
    };

    let outcome = at(term - 1, b"stale").await.expect("joined");
    assert!(
        matches!(outcome, Err(CommitError::NotAppended { .. })),
        "{outcome:?}"
    );
    nothing(&mut receiver).await;

    // The next batch takes the offset the stale one would have.
    let outcome = at(term, b"current").await.expect("joined");
    let offset = led.committed + 1;
    assert_eq!(outcome.expect("committed").offsets, Some((offset, offset)));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(offset));
    assert_eq!(envelope.payloads(), [Bytes::from_static(b"current")]);
    led.cluster.stop().await;
}

/// **A batch written in part moves the stream's offsets past what was
/// written.** Its first record commits. A reader resuming at that record
/// is sent below the ring, to the log, and is not joined live above it;
/// a reader joining at the tail starts after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_resuming_in_a_batch_written_in_part_goes_to_the_log() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let term = led.status().term;
    let before = led.engine.shard(&shard(0)).expect("a member here").publish(
        &broker,
        &handle,
        Some(term),
        vec![Bytes::from_static(b"before")],
        AckAt::Flushed,
        AnswerAt::Commit,
        PATIENCE,
    );
    let before = before.expect("proposed").complete().await;
    let first = led.committed + 2;
    assert_eq!(
        before.expect("committed").offsets,
        Some((first - 1, first - 1))
    );

    let raft = led.cluster.runtime(&led.leader.broker).group(&shard(0));
    let raft = raft.expect("group").raft().clone();
    let engine = led.engine.clone();
    let payloads = vec![Bytes::from_static(b"in"), Bytes::from_static(b"out")];
    let proposed = broker.propose_publish(&handle, payloads, PATIENCE, |_| {
        let written = async move {
            match cut_after_first(&raft, term, &[b"in", b"out"]).await {
                Ok(span) => panic!("written whole at {span:?}"),
                Err(unacked) => Err::<Written, _>(unacked),
            }
        };
        let batch = Proposed {
            skips: None,
            shard: engine.shard(&shard(0)).expect("a member here"),
            term: Some(term),
            timeout: PATIENCE,
            on_lease: None,
            on_majority: None,
            refused: None,
        };
        settled(batch, written)
    });
    let outcome = proposed.expect("proposed").complete().await;
    assert!(
        matches!(outcome, Err(CommitError::LeadershipLost { .. })),
        "{outcome:?}"
    );

    // The failed batch's place is released on a task of its own. A tail
    // read just before it moves is refused as too old.
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        let latest = broker.subscribe_from("t", "ns", "orders", 0, StartPosition::Latest);
        let latest = latest.await.map(|latest| latest.backlog_start);
        if latest.is_ok_and(|start| start == first + 1) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the stream's tail stayed below the written record"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let resumed = broker.subscribe_from("t", "ns", "orders", 0, StartPosition::Offset(first));
    let resumed = resumed.await.map(|resumed| resumed.backlog_start);
    assert!(
        matches!(
            resumed,
            Err(BrokerError::CursorTooOld { oldest, requested, .. })
                if oldest == first + 1 && requested == first
        ),
        "joined above a record in the log: {resumed:?}"
    );
    led.cluster.stop().await;
}

/// The leader's lease holds: a majority answered it a moment ago.
async fn leased(led: &Led) {
    eventually(|| {
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .admit_local_ack(led.term)
            .ok()
    })
    .await;
}

async fn unanswered(published: &Publishing) {
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!published.is_finished(), "answered before its commit");
}

/// **A `Leader` publish is answered inside the lease once it is on the
/// leader's log, before any follower holds it, and its subscribers still
/// get it only at its commit. A `Quorum` publish beside it is answered at
/// its commit.** Answered at the commit, a `Leader` publisher would wait
/// out a round to the followers that its level does not ask for; delivered
/// at the answer, a subscriber would hold a record a failover can take.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_publish_is_answered_on_the_lease_and_delivered_at_its_commit() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    leased(&led).await;

    led.cut_followers();
    let quorum = publish(&led, &broker, &handle, Bytes::from_static(b"quorum"));
    let leader = publish_on_lease(&led, &broker, &handle, Bytes::from_static(b"leader"));
    let first = led.committed + 1;
    let answered = tokio::time::timeout(timers().lease, leader).await;
    let outcome = answered
        .expect("answered inside the lease")
        .expect("joined");
    assert_eq!(
        outcome.expect("on the lease").offsets,
        Some((first + 1, first + 1))
    );
    assert_eq!(led.status().committed, Some(led.committed));
    unanswered(&quorum).await;
    nothing(&mut receiver).await;
    assert_eq!(handle.read_bound(), ReadBound::Committed(first));

    led.heal();
    for (offset, payload) in [(first, &b"quorum"[..]), (first + 1, b"leader")] {
        let envelope = next(&mut receiver).await;
        assert_eq!(envelope.base_offset(), Some(offset));
        assert_eq!(envelope.payloads(), [Bytes::copy_from_slice(payload)]);
    }
    let outcome = quorum.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((first, first)));
    led.cluster.stop().await;
}

/// A `Leader` publish stopped between its write and the lease check.
struct Held {
    published: Publishing,
    /// Fires once the batch is on the leader's log.
    landed: oneshot::Receiver<()>,
    /// The lease is asked once this is sent.
    go: oneshot::Sender<()>,
}

fn publish_held(led: &Led, broker: &Broker, handle: &StreamHandle, payload: &'static [u8]) -> Held {
    let (on_lease, answered) = oneshot::channel();
    let (landing, landed) = oneshot::channel();
    let (go, gone) = oneshot::channel::<()>();
    let engine = led.engine.clone();
    let term = Some(led.term);
    let payload = Bytes::from_static(payload);
    let proposed = broker.propose_publish(handle, vec![payload.clone()], PATIENCE, |at| {
        let record = Record {
            timestamp_micros: at,
            payload,
            headers: None,
        };
        let batch = Batch {
            expected: None,
            trim: None,
            commit: false,
            records: vec![record],
            ack: AckAt::Flushed,
            term,
            producer: None,
            publisher: None,
        };
        let written = engine
            .shard(&shard(0))
            .expect("a member here")
            .propose_reaching(batch, Heard::Written);
        let written = async move {
            let written = written.await;
            let _ = landing.send(());
            let _ = gone.await;
            written
        };
        let batch = Proposed {
            skips: None,
            shard: engine.shard(&shard(0)).expect("a member here"),
            term,
            timeout: PATIENCE,
            on_lease: Some((AckAt::Flushed, on_lease)),
            on_majority: None,
            refused: None,
        };
        settled(batch, written)
    });
    let proposed = proposed.expect("proposed").answer_at(answered);
    Held {
        published: tokio::spawn(proposed.complete()),
        landed,
        go,
    }
}

fn leader_member(led: &Led) -> Arc<super::super::group::Group> {
    let runtime = led.cluster.runtime(&led.leader.broker);
    runtime.group(&shard(0)).expect("group")
}

/// **A `Leader` publish whose term is given up after its write landed is
/// answered at its commit, not on the lease.** The lease is asked once the
/// batch is on the log, so a transfer or a higher term seen while it was
/// being written counts. Asked before the write, the publisher would hold
/// an acknowledgement from a leader that had already given its term away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_term_given_up_after_the_write_landed_is_not_answered_on_the_lease() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    leased(&led).await;

    led.cut_followers();
    let held = publish_held(&led, &broker, &handle, b"mine");
    held.landed.await.expect("written");
    leader_member(&led).lease().void_through(led.term);
    held.go.send(()).expect("held");
    unanswered(&held.published).await;
    nothing(&mut receiver).await;
    assert_eq!(led.status().role, Role::Leader);

    led.heal();
    let outcome = held.published.await.expect("joined").expect("committed");
    let offset = led.committed + 1;
    assert_eq!(outcome.offsets, Some((offset, offset)));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(offset));
    led.cluster.stop().await;
}

/// **A `Leader` publish written across a suspend is answered at its
/// commit.** The leader's clock stood still while the others may have
/// elected, so the majority's answer looks newer than it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_publish_written_across_a_suspend_waits_for_its_commit() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    leased(&led).await;

    led.cut_followers();
    let held = publish_held(&led, &broker, &handle, b"mine");
    held.landed.await.expect("written");
    let slept = Duration::from_secs(5);
    leader_member(&led).lease().suspended_for(slept);
    held.go.send(()).expect("held");
    unanswered(&held.published).await;
    nothing(&mut receiver).await;

    led.heal();
    let outcome = held.published.await.expect("joined").expect("committed");
    let offset = led.committed + 1;
    assert_eq!(outcome.offsets, Some((offset, offset)));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(offset));
    led.cluster.stop().await;
}

/// **A `Leader` publish that is on the leader's log only after the lease
/// ran out waits for its commit.** A leader nobody has answered for a
/// lease may have been replaced, and the new leader's log does not hold
/// what it wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_publish_outside_the_lease_waits_for_its_commit() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    leased(&led).await;

    // Nobody hears the leader and it hears nobody, so it stays leader.
    led.cluster.net.cut.lock().extend(BROKERS.map(String::from));
    let held = publish_held(&led, &broker, &handle, b"late");
    held.landed.await.expect("written");
    let first = led.committed + 1;
    assert!(
        led.status()
            .flushed
            .is_some_and(|at| at.index > Index::new(led.committed))
    );
    tokio::time::sleep(timers().lease + Duration::from_millis(100)).await;
    held.go.send(()).expect("held");
    unanswered(&held.published).await;
    nothing(&mut receiver).await;
    assert_eq!(led.status().role, Role::Leader);

    // The commit answers it, unless the others elected meanwhile.
    led.heal();
    if let Ok(outcome) = held.published.await.expect("joined") {
        assert_eq!(outcome.offsets, Some((first, first)));
        assert_eq!(next(&mut receiver).await.base_offset(), Some(first));
    }
    led.cluster.stop().await;
}

/// **A leader the others replaced after its write landed answers no
/// `Leader` publish, though it has not heard of the new leader and still
/// says it leads.** Its lease ran out before the others could elect.
/// Answered on its own log, the publisher would hold an acknowledgement
/// for a record the new leader's log has already replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_leader_answers_no_leader_publish() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    leased(&led).await;

    led.cut_followers();
    let held = publish_held(&led, &broker, &handle, b"mine");
    held.landed.await.expect("written");
    let old = led.leader.broker.to_string();
    led.cluster.net.muted.lock().insert(old.clone());
    *led.cluster.net.cut.lock() = HashSet::from([old]);
    let theirs = led.cluster.write(0, b"theirs").await;
    assert!(theirs > led.committed + 1, "the offset was not taken");
    assert_ne!(led.cluster.elected(0).await, led.leader);
    assert_eq!(led.status().role, Role::Leader, "the old leader heard");
    held.go.send(()).expect("held");
    unanswered(&held.published).await;

    led.heal();
    eventually(|| match handle.read_bound() {
        ReadBound::Committed(bound) => (bound > theirs).then_some(()),
        _ => None,
    })
    .await;
    let outcome = held.published.await.expect("joined");
    assert!(
        matches!(outcome, Err(CommitError::LeadershipLost { .. })),
        "{outcome:?}"
    );
    nothing(&mut receiver).await;
    led.cluster.stop().await;
}

/// **A batch written at another term than it was admitted at is not
/// answered on the lease, though the lease holds for the term that wrote
/// it.** The stream may not be at that term's committed tail, so the
/// batch is given up, and its publisher must not hear otherwise first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_written_at_another_term_is_not_answered_on_the_lease() {
    let mut led = led().await;
    let written = led.propose(1).await;
    let (on_lease, mut answered) = oneshot::channel();
    let batch = Proposed {
        skips: None,
        shard: led.engine.shard(&shard(0)).expect("a member here"),
        term: Some(written.generation + 1),
        timeout: PATIENCE,
        on_lease: Some((AckAt::Flushed, on_lease)),
        on_majority: None,
        refused: None,
    };
    let admitted = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .admit_local_ack(written.generation);
    admitted.expect("the lease holds");
    let landed = async move { Ok::<_, Unacknowledged>(written) };
    let outcome = settled(batch, landed).await;
    assert!(outcome.is_err(), "settled at another term");
    assert_eq!(
        answered.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    );
    led.cluster.stop().await;
}

/// **A `Leader` publish answered on the lease and then replaced by a later
/// leader reaches no subscriber.** That loss is the level's contract. The
/// answer must not put the batch in front of subscribers: the log the
/// group agreed on never held it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_answered_on_the_lease_and_then_replaced_reaches_no_subscriber() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    leased(&led).await;

    led.cut_followers();
    let published = publish_on_lease(&led, &broker, &handle, Bytes::from_static(b"mine"));
    let outcome = published.await.expect("joined").expect("on the lease");
    let mine = led.committed + 1;
    assert_eq!(outcome.offsets, Some((mine, mine)));

    let old = led.leader.broker.to_string();
    led.cluster.net.muted.lock().insert(old.clone());
    *led.cluster.net.cut.lock() = HashSet::from([old]);
    let theirs = led.cluster.write(0, b"theirs").await;
    assert!(theirs > mine, "the offset was not taken");

    led.heal();
    eventually(|| match handle.read_bound() {
        ReadBound::Committed(bound) => (bound > theirs).then_some(()),
        _ => None,
    })
    .await;
    nothing(&mut receiver).await;
    led.cluster.stop().await;
}

/// **A `Leader` publisher that outruns slow followers waits for its commit
/// and is then answered, not refused.** The followers answer inside the
/// lease, only late, so every batch could be answered on the leader's log.
/// Past `ANSWERED_AHEAD` uncommitted batches the answer is left at the
/// commit. Answered on the lease every time, the publisher keeps coming
/// back for more and the batches waiting for a commit grow until
/// `ProposalsStalled` refuses the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_publisher_ahead_of_slow_followers_waits_for_its_commit() {
    const OVER: usize = 40;
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    leased(&led).await;
    // Under the heartbeat interval, so the lease holds throughout.
    *led.cluster.net.answer_after.lock() = Some(timers().heartbeat / 2);

    // Nothing commits while the batches are handed over.
    led.cut_followers();
    let published: Vec<_> = (0..felix_broker::ANSWERED_AHEAD + OVER)
        .map(|_| {
            let engine = led.engine.clone();
            let answered = publish_on_lease(&led, &broker, &handle, Bytes::from_static(b"p"));
            // Whether the batch was committed when its publisher heard.
            tokio::spawn(async move {
                let outcome = answered.await.expect("joined").expect("not refused");
                let (_, last) = outcome.offsets.expect("offsets");
                engine.shard(&shard(0)).expect("served").read_bound() > last
            })
        })
        .collect();
    led.heal();
    let mut early = 0;
    for (place, committed) in published.into_iter().enumerate() {
        let committed = tokio::time::timeout(PATIENCE, committed).await;
        let committed = committed.expect("answered in time").expect("joined");
        early += usize::from(!committed);
        assert!(
            committed || place < felix_broker::ANSWERED_AHEAD,
            "batch {place} was answered before its commit"
        );
    }
    assert!(early > 0, "no batch was answered on the lease");
    led.cluster.stop().await;
}

/// A broker holding `member`'s stream on the member's own log, as a broker
/// with a Raft member does, served from that log as commits move.
async fn broker_on_log_of(led: &Led, member: &str) -> (Broker, StreamHandle) {
    let engine = RaftEngine::new(led.cluster.runtime(member));
    let broker = Broker::new(EphemeralCache::new().into());
    broker.leave_durable_streams_to_engines();
    broker.set_read_bounds(Arc::new(RaftReads::new(engine.clone())));
    broker.register_tenant("t").await.expect("tenant");
    broker.register_namespace("t", "ns").await.expect("ns");
    let metadata = StreamMetadata {
        durable: true,
        ..Default::default()
    };
    let registered = broker.register_stream("t", "ns", "orders", metadata);
    registered.await.expect("stream");
    let log = led.cluster.logs[&(member.to_string(), 0)].clone();
    let log = felix_broker::StreamLog::from_frames(log);
    let opened = broker.open_stream_on_engine_log("t", "ns", "orders", 0, log);
    let handle = opened.await.expect("open");
    engine
        .shard(&shard(0))
        .expect("a member here")
        .follow_commits(handle.clone())
        .expect("a member here");
    (broker, handle)
}

/// The next `count` records a subscriber is handed, with their offsets.
/// A follower batches by append time, so one envelope may carry several.
async fn records(receiver: &mut SubscriptionReceiver, count: usize) -> Vec<(u64, Bytes)> {
    let mut got = Vec::new();
    while got.len() < count {
        let envelope = next(receiver).await;
        let base = envelope.base_offset().expect("an offset");
        let payloads = envelope.payloads().iter().cloned();
        got.extend((base..).zip(payloads));
    }
    got
}

/// The next `count` records past `after`. A subscriber opened on a follower
/// that was still applying gets the earlier ones first.
async fn records_past(
    receiver: &mut SubscriptionReceiver,
    after: u64,
    count: usize,
) -> Vec<(u64, Bytes)> {
    let mut got = Vec::new();
    while got.len() < count {
        let more = records(receiver, 1).await;
        got.extend(more.into_iter().filter(|(offset, _)| *offset > after));
    }
    got
}

/// **A follower's subscriber gets each committed record at the offset the
/// group gave it, and nothing its member has not applied.** Held back from
/// the leader, the follower delivers nothing; caught up, it delivers what
/// it missed, in order, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_followers_subscriber_gets_what_its_member_applied() {
    let mut led = led().await;
    let follower = led.followers().next().expect("a follower");
    let (broker, _handle) = broker_on_log_of(&led, &follower).await;
    let (mut receiver, _guard) = subscriber(&broker).await;

    let one = led.cluster.write(0, b"one").await;
    assert_eq!(
        records(&mut receiver, 1).await,
        [(one, Bytes::from_static(b"one"))]
    );

    // The leader goes on with the other follower.
    led.cluster.net.cut.lock().insert(follower.clone());
    let two = led.cluster.write(0, b"two").await;
    let three = led.cluster.write(0, b"three").await;
    nothing(&mut receiver).await;

    led.heal();
    assert_eq!(
        records(&mut receiver, 2).await,
        [
            (two, Bytes::from_static(b"two")),
            (three, Bytes::from_static(b"three"))
        ]
    );
    nothing(&mut receiver).await;
    led.cluster.stop().await;
}

/// **Follower subscriber fanout serves newly committed records from the
/// Raft tail cache rather than re-reading segment files.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_followers_subscriber_reads_committed_records_from_the_tail_cache() {
    let mut led = led().await;
    let follower = led.followers().next().expect("a follower");
    let log = led.cluster.logs[&(follower.clone(), 0)].clone();
    let (broker, _handle) = broker_on_log_of(&led, &follower).await;
    let (mut receiver, _guard) = subscriber(&broker).await;

    let tail_before = log.tail_reads_for_tests();
    let disk_before = log.segment_page_reads_for_tests();

    let one = led.cluster.write(0, b"cached-one").await;
    let two = led.cluster.write(0, b"cached-two").await;
    assert_eq!(
        records(&mut receiver, 2).await,
        [
            (one, Bytes::from_static(b"cached-one")),
            (two, Bytes::from_static(b"cached-two")),
        ]
    );

    assert!(
        log.tail_reads_for_tests() > tail_before,
        "expected follower fanout to hit the tail cache"
    );
    assert_eq!(
        log.segment_page_reads_for_tests(),
        disk_before,
        "follower fanout should not re-read committed records from disk"
    );
    led.cluster.stop().await;
}

/// **A follower's fanout runs on the broker runtime, not its group's
/// thread.** A pass can hand a page of records to many subscribers without
/// yielding, and every group on the thread would wait behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_followers_fanout_runs_off_its_group_thread() {
    let threads = RuntimeConfig {
        group_threads: 2,
        ..timers()
    };
    let mut led = led_with(threads).await;
    let follower = led.followers().next().expect("a follower");
    assert!(
        !led.cluster
            .runtime(&follower)
            .group_thread_loads()
            .is_empty()
    );
    let (broker, _handle) = broker_on_log_of(&led, &follower).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let one = led.cluster.write(0, b"one").await;
    assert_eq!(
        records(&mut receiver, 1).await,
        [(one, Bytes::from_static(b"one"))]
    );
    let on = super::FOLLOWED_ON.lock().clone();
    assert!(!on.is_empty());
    assert!(
        on.iter().all(|name| !name.starts_with("felix-raft-group-")),
        "ran on {on:?}"
    );
    led.cluster.stop().await;
}

/// **An entry a deposed leader wrote and a later leader cut reaches no
/// subscriber of the deposed leader's log.** It sits in that log, above
/// the commit index, until it is cut. Delivered from the log's tail, the
/// subscriber would hold a record no member keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_cut_from_a_deposed_leaders_log_reaches_no_subscriber() {
    let mut led = led().await;
    let old = led.leader.broker.to_string();
    let (broker, handle) = broker_on_log_of(&led, &old).await;
    let (mut receiver, _guard) = subscriber(&broker).await;

    led.cut_followers();
    let mine = led.propose(1).await;
    eventually(|| {
        let status = led.status();
        (status.flushed?.index > Index::new(led.committed)).then_some(())
    })
    .await;
    nothing(&mut receiver).await;

    led.cluster.net.muted.lock().insert(old.clone());
    *led.cluster.net.cut.lock() = HashSet::from([old]);
    let theirs = led.cluster.write(0, b"theirs").await;
    assert!(theirs >= mine.end, "the offset was not taken");
    led.heal();
    eventually(|| match handle.read_bound() {
        ReadBound::Committed(bound) => (bound > theirs).then_some(()),
        _ => None,
    })
    .await;

    assert_eq!(
        records(&mut receiver, 1).await,
        [(theirs, Bytes::from_static(b"theirs"))]
    );
    nothing(&mut receiver).await;
    led.cluster.stop().await;
}

/// **A reader moves between members by offset and misses nothing.** What
/// it read on one member it resumes after on another, which serves the
/// same records at the same offsets from its own log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_resumes_on_another_member_by_offset() {
    a_reader_resumes_on_another_member(false).await;
}

/// The same when the member delivered the record before the reader came:
/// nobody was subscribed, so its ring moved past the record and the reader
/// reads it from the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_resumes_on_a_member_that_delivered_the_record_unwatched() {
    a_reader_resumes_on_another_member(true).await;
}

/// With `unwatched`, the member has delivered the record, and so moved its
/// ring past it, before the reader resumes, and the reader must be served
/// it from the log.
async fn a_reader_resumes_on_another_member(unwatched: bool) {
    let mut led = led().await;
    let mut followers = led.followers();
    let (first, second) = (
        followers.next().expect("a follower"),
        followers.next().expect("another"),
    );
    drop(followers);
    let (broker_one, _one) = broker_on_log_of(&led, &first).await;
    let (broker_two, two) = broker_on_log_of(&led, &second).await;
    let (mut receiver, guard) = subscriber(&broker_one).await;
    let a = led.cluster.write(0, b"a").await;
    assert_eq!(
        records(&mut receiver, 1).await,
        [(a, Bytes::from_static(b"a"))]
    );
    drop((receiver, guard));

    // Written while the reader is away.
    let b = led.cluster.write(0, b"b").await;
    if unwatched {
        // Nobody is subscribed to the member, so a pass over what it has
        // committed moves its ring to the bound without reading the record.
        eventually(|| match two.read_bound() {
            ReadBound::Committed(bound) => (bound > b).then_some(()),
            _ => None,
        })
        .await;
        two.deliver_from_log().await.expect("a pass");
    }
    // The member serves it from its ring if it is still there, else from
    // its log: with nobody subscribed, a member that has delivered the
    // record moves the ring past it. Either way the reader gets it once.
    let deadline = tokio::time::Instant::now() + PATIENCE;
    let (resumed, mut got) = loop {
        let resumed =
            broker_two.subscribe_from("t", "ns", "orders", 0, StartPosition::Offset(a + 1));
        let resumed = resumed.await.expect("resumed");
        let mut got: Vec<(u64, Bytes)> = Vec::new();
        if let Some(history) = resumed.history {
            let read =
                broker_two.read_committed("t", "ns", "orders", 0, history.from_offset, 1 << 20);
            let read = read.await.expect("history");
            got.extend(
                read.into_iter()
                    .take_while(|r| r.offset < history.until_offset)
                    .map(|r| (r.offset, r.payload)),
            );
        }
        got.extend(
            resumed
                .backlog
                .iter()
                .map(|r| (r.offset, r.payload.clone())),
        );
        if !got.is_empty() {
            assert!(
                resumed.history.is_some() || !unwatched,
                "the ring held the record"
            );
            break (resumed, got);
        }
        assert!(tokio::time::Instant::now() < deadline, "never delivered");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    got.sort_by_key(|(offset, _)| *offset);
    assert_eq!(got, [(b, Bytes::from_static(b"b"))]);
    let (mut receiver, _guard) = resumed.subscription.into_parts();
    let c = led.cluster.write(0, b"c").await;

    assert_eq!(
        records(&mut receiver, 1).await,
        [(c, Bytes::from_static(b"c"))]
    );
    led.cluster.stop().await;
}

/// **A read confirmed after a `Leader` publish was answered sees the write,
/// or is refused.** The answer comes before the leader applies the write,
/// so a read that took its bound before the leader applied it would miss a
/// write its client was already told about.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_confirmed_after_a_leader_answer_sees_the_write_or_is_refused() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    leased(&led).await;
    let runtime = led.cluster.runtime(&led.leader.broker);
    let member = runtime.group(&shard(0)).expect("group");

    let held = Arc::clone(&member.apply_hold).lock_owned().await;
    let published = publish_on_lease(&led, &broker, &handle, Bytes::from_static(b"answered"));
    let offset = led.committed + 1;
    let outcome = published.await.expect("joined").expect("on the lease");
    assert_eq!(outcome.offsets, Some((offset, offset)));
    // Committed, and not applied on the leader.
    eventually(|| (led.status().committed? >= offset).then_some(())).await;
    assert_eq!(
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .read_bound(),
        offset
    );

    let term = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .open_term()
        .expect("open");
    let confirmed = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .confirm_read(term)
        .await;
    let bound = led.engine.shard(&shard(0)).expect("bound").read_bound();
    assert!(
        confirmed.is_err() || bound > offset,
        "a read confirmed below an answered write: {confirmed:?}, bound {bound}"
    );

    drop(held);
    let confirmed = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .confirm_read(term)
        .await;
    assert_eq!(confirmed, Ok(()));
    assert!(led.engine.shard(&shard(0)).expect("bound").read_bound() > offset);
    led.cluster.stop().await;
}

/// **A conditional publish lands only at its expected offset, and one that
/// would not is refused with nothing appended: the leader's last index does
/// not move, the refusal names the next offset, and the next record takes
/// that offset on every member with nothing skipped.** openraft compares the
/// leader's last log id with the entry right before the offset as it
/// appends, so the write lands where it would have landed, or nowhere.
/// Backs `RefusedNeverAppended` and `RefusedOnlyOnMismatch`
/// (`FelixRaftCondPrecondition.cfg`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_conditional_publish_appends_nothing() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let follower = led.followers().next().expect("a follower");
    let (follower_broker, _follower_handle) = broker_on_log_of(&led, &follower).await;
    let (mut on_follower, _follower_guard) = subscriber(&follower_broker).await;
    let backstop = super::super::codec::backstop_blanks();

    let at = led.committed + 1;
    let publish_at = |payload: &'static [u8]| {
        let proposed = led
            .engine
            .shard(&shard(0))
            .expect("a member here")
            .publish_at(
                &broker,
                &handle,
                Some(led.term),
                vec![Bytes::from_static(payload)],
                Default::default(),
                at,
                AckAt::Flushed,
                PATIENCE,
            );
        tokio::spawn(proposed.expect("proposed").complete())
    };
    let landed = publish_at(b"first").await.expect("joined");
    assert_eq!(landed.expect("written").offsets, Some((at, at)));
    let refused = publish_at(b"stale").await.expect("joined");
    assert_eq!(refused, Err(CommitError::OffsetMismatch { tail: at + 1 }));
    assert_eq!(led.status().last_index, Some(at), "nothing was appended");

    let after = publish(&led, &broker, &handle, Bytes::from_static(b"after"));
    let outcome = after.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((at + 1, at + 1)));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(at));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(at + 1));
    assert_eq!(envelope.skipped_before(), 0);
    assert_eq!(
        records(&mut on_follower, 2).await,
        [
            (at, Bytes::from_static(b"first")),
            (at + 1, Bytes::from_static(b"after"))
        ]
    );
    assert_eq!(
        super::super::codec::backstop_blanks(),
        backstop,
        "the append's blank rule fired behind the precondition"
    );
    led.cluster.stop().await;
}

/// **Past the offset-rule marker, a conditional publish at an offset the
/// log has passed or will never reach is refused and the group goes on.**
/// A second marker takes no offset, so the log's next index runs ahead of
/// its next offset. The refusals name the next offset, nothing is appended,
/// and a conditional publish at the tail lands there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_conditional_publish_past_the_marker_is_refused_and_the_group_goes_on() {
    let mut led = led_switched().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let group = led.cluster.runtime(&led.leader.broker).group(&shard(0));
    let group = group.expect("group");
    let again = group.raft().client_write(Command::offset_rule_marker());
    let again = again.await.expect("a second marker").log_id.index;
    eventually(|| (group.commits().borrow().applied()?.index >= Index::new(again)).then_some(()))
        .await;
    let publish_at = |at: u64, payload: &'static [u8]| {
        let proposed = led
            .engine
            .shard(&shard(0))
            .expect("a member here")
            .publish_at(
                &broker,
                &handle,
                Some(led.term),
                vec![Bytes::from_static(payload)],
                Default::default(),
                at,
                AckAt::Flushed,
                PATIENCE,
            );
        tokio::spawn(proposed.expect("proposed").complete())
    };
    let at = led.engine.shard(&shard(0)).expect("bound").read_bound();
    let never = publish_at(u64::MAX, b"never").await.expect("joined");
    assert_eq!(never, Err(CommitError::OffsetMismatch { tail: at }));
    let landed = publish_at(at, b"first").await.expect("joined");
    assert_eq!(landed.expect("written").offsets, Some((at, at)));
    let refused = publish_at(at, b"stale").await.expect("joined");
    assert_eq!(refused, Err(CommitError::OffsetMismatch { tail: at + 1 }));
    let after = publish(&led, &broker, &handle, Bytes::from_static(b"after"));
    let outcome = after.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((at + 1, at + 1)));
    let landed = publish_at(at + 2, b"at the tail").await.expect("joined");
    assert_eq!(landed.expect("written").offsets, Some((at + 2, at + 2)));
    led.cluster.stop().await;
}

/// **A conditional entry that reaches the leader's append off its offset is
/// a blank on every member, and the next record counts it as skipped.** The
/// propose task's precondition makes this unreachable; the append's own rule
/// stays behind it. Written here without the precondition, as a raw write,
/// which also carries no token, so the backstop counter does not move.
/// Backs `CondKeptAtExpected` with the backstop on (`FelixRaftCond.cfg`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conditional_entry_off_its_offset_is_a_blank_on_every_member() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let backstop = super::super::codec::backstop_blanks();
    let at = led.committed + 1;
    let raft = leader_member(&led).raft().clone();
    let off = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 1_700_000_000,
        payload: Bytes::from_static(b"off"),
        producer: None,
        expected: Some(at + 1),
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    };
    let told = write_each(&raft, vec![off], Some(led.term)).await;
    for answer in told {
        let span = answer.await.expect("answered").expect("written");
        assert_eq!(span.first.point.index, Index::new(at));
    }
    for marks in marks_on_every_member(&led, at, 1).await {
        assert!(marks.iter().all(|mark| !mark.is_data()), "{marks:?}");
    }
    let after = publish(&led, &broker, &handle, Bytes::from_static(b"after"));
    let outcome = after.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((at + 1, at + 1)));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(at + 1));
    assert_eq!(envelope.skipped_before(), 1);
    assert_eq!(super::super::codec::backstop_blanks(), backstop);
    led.cluster.stop().await;
}

/// **A proposed conditional entry that gets past the precondition and
/// reaches the append off its offset is stored as a blank, and the backstop
/// counts it once.** Sent here without the precondition but with the
/// token the propose task gives it, as only the leader's own append sees.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_backstop_blanks_and_counts_a_proposed_entry_off_its_offset() {
    let mut led = led().await;
    let at = led.committed + 1;
    let raft = leader_member(&led).raft().clone();
    let (token, _written) = felix_storage::raft_log::WrittenToken::channel();
    let off = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 1_700_000_000,
        payload: Bytes::from_static(b"off"),
        producer: None,
        expected: Some(at + 1),
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: Some(token),
    };
    let before = super::super::codec::backstop_blanks();
    let (to, told) = oneshot::channel();
    let responders = super::super::propose::respond(vec![(1, to)], true);
    super::super::propose::write(&raft, vec![off], responders, Some(led.term), None)
        .await
        .expect("running");
    let span = told.await.expect("answered").expect("written");
    assert_eq!(span.first.point.index, Index::new(at));
    for marks in marks_on_every_member(&led, at, 1).await {
        assert!(marks.iter().all(|mark| !mark.is_data()), "{marks:?}");
    }
    assert_eq!(super::super::codec::backstop_blanks(), before + 1);
    led.cluster.stop().await;
}

/// A conditional publish of `payload` at `expected`, admitted at `led`'s
/// term and answered within `timeout`.
fn publish_at_within(
    led: &Led,
    broker: &Broker,
    handle: &StreamHandle,
    payload: &'static [u8],
    expected: u64,
    timeout: Duration,
) -> Publishing {
    let proposed = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .publish_at(
            broker,
            handle,
            Some(led.term),
            vec![Bytes::from_static(payload)],
            Default::default(),
            expected,
            AckAt::Flushed,
            timeout,
        );
    tokio::spawn(proposed.expect("proposed").complete())
}

/// **A refusal is answered only once the entry it met commits.** That entry
/// is not yet committed when openraft refuses the write; told at once, the
/// publisher could hear of a tail a later leader cuts. Backs
/// `MismatchCommitted`, whose broken twin is
/// `FelixRaftCondPreconditionEarlyAnswer.cfg`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mismatch_waits_for_the_entry_that_caused_it_to_commit() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let at = led.committed + 1;
    // The followers' flushes held, nothing the leader appends commits.
    let followers: Vec<String> = led.followers().collect();
    let logs = logs_of(&led, &followers);
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let ahead = publish(&led, &broker, &handle, Bytes::from_static(b"ahead"));
    eventually(|| (led.status().last_index == Some(at)).then_some(())).await;
    let refused = publish_at_within(&led, &broker, &handle, b"late", at, PATIENCE);
    unanswered(&refused).await;
    assert_eq!(led.status().last_index, Some(at), "nothing was appended");

    drop(held);
    let outcome = ahead.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((at, at)));
    let refused = refused.await.expect("joined");
    assert_eq!(refused, Err(CommitError::OffsetMismatch { tail: at + 1 }));
    led.cluster.stop().await;
}

/// **A refusal whose entry never commits in time is answered as not
/// appended, never as unknown.** openraft refused the write, so nothing of
/// it can commit; "timed out" would send its publisher to read for a
/// record that was never written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_publish_whose_tail_never_commits_is_answered_not_appended() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let at = led.committed + 1;
    // The followers' flushes held, nothing the leader appends commits.
    let followers: Vec<String> = led.followers().collect();
    let logs = logs_of(&led, &followers);
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let ahead = publish(&led, &broker, &handle, Bytes::from_static(b"ahead"));
    eventually(|| (led.status().last_index == Some(at)).then_some(())).await;
    let short = Duration::from_secs(2);
    let refused = publish_at_within(&led, &broker, &handle, b"late", at, short);
    let refused = refused.await.expect("joined");
    assert!(
        matches!(refused, Err(CommitError::NotAppended { .. })),
        "{refused:?}"
    );

    drop(held);
    let outcome = ahead.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((at, at)));
    led.cluster.stop().await;
}

/// **A conditional publish admitted at an earlier term is answered not
/// appended, even where its offset would match, and the precondition does
/// not turn that into a mismatch.** The term check runs first, so the
/// publisher hears that it may resend, not that the shard moved on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conditional_publish_at_a_lost_term_is_not_appended() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let at = led.committed + 1;
    let at_term = |term: u64| {
        let proposed = led
            .engine
            .shard(&shard(0))
            .expect("a member here")
            .publish_at(
                &broker,
                &handle,
                Some(term),
                vec![Bytes::from_static(b"r")],
                Default::default(),
                at,
                AckAt::Flushed,
                PATIENCE,
            );
        tokio::spawn(proposed.expect("proposed").complete())
    };
    let stale = at_term(led.term - 1).await.expect("joined");
    assert!(
        matches!(stale, Err(CommitError::NotAppended { .. })),
        "{stale:?}"
    );
    assert_eq!(
        led.status().last_index,
        Some(at - 1),
        "nothing was appended"
    );
    let landed = at_term(led.term).await.expect("joined");
    assert_eq!(landed.expect("written").offsets, Some((at, at)));
    led.cluster.stop().await;
}

/// **A conditional publish whose offset a new leader's blank took is
/// refused with nothing appended, and one at the new tail lands.** The
/// writer computed its offset before the leader changed; the new leader's
/// own first entry sits there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conditional_publish_behind_a_new_leaders_blank_is_refused() {
    let mut led = led().await;
    let at = led.committed + 1;
    let old = led.leader.broker.to_string();
    led.cluster.net.muted.lock().insert(old.clone());
    *led.cluster.net.cut.lock() = HashSet::from([old]);
    let next = led.cluster.elected(0).await;
    assert_ne!(next, led.leader);
    let engine = RaftEngine::new(led.cluster.runtime(&next.broker));
    eventually(|| (engine.shard(&shard(0))?.read_bound() >= at).then_some(())).await;
    let status = || {
        let status = led.cluster.runtime(&next.broker).status(&shard(0));
        status.expect("status")
    };
    let last = status().last_index.expect("the new leader's blank");
    assert!(last >= at, "the blank is at or past the offset");
    let (broker, handle) = broker_on(&engine).await;
    let publish_at = |expected: u64| {
        let proposed = engine.shard(&shard(0)).expect("a member here").publish_at(
            &broker,
            &handle,
            Some(status().term),
            vec![Bytes::from_static(b"r")],
            Default::default(),
            expected,
            AckAt::Flushed,
            PATIENCE,
        );
        tokio::spawn(proposed.expect("proposed").complete())
    };
    let refused = publish_at(at).await.expect("joined");
    assert_eq!(refused, Err(CommitError::OffsetMismatch { tail: last + 1 }));
    assert_eq!(status().last_index, Some(last), "nothing was appended");
    let landed = publish_at(last + 1).await.expect("joined");
    assert_eq!(landed.expect("written").offsets, Some((last + 1, last + 1)));
    led.heal();
    led.cluster.stop().await;
}

/// How long a publish answered on a written majority may take while no
/// follower fsyncs. Short of `PATIENCE`, so an answer left at the commit
/// fails quickly.
const ON_MAJORITY: Duration = Duration::from_secs(10);

/// The logs of `members`, to hold their flushes.
fn logs_of(led: &Led, members: &[String]) -> Vec<FrameStore> {
    let log = |member: &String| led.cluster.logs[&(member.clone(), 0)].clone();
    members.iter().map(log).collect()
}

/// A first publish answered on a written majority, so the leader asks its
/// followers for their written positions from then on. Answered at its
/// commit: no follower has reported yet.
async fn primed(led: &Led, broker: &Broker, handle: &StreamHandle) -> u64 {
    let primed = publish_on_majority(led, broker, handle, Bytes::from_static(b"prime"));
    let primed = primed.await.expect("joined").expect("committed");
    let (first, _) = primed.offsets.expect("offsets");
    first
}

/// **A `Quorum` publish on a stream not fsynced on commit is answered once
/// a majority has written it, while no follower has fsynced it, and its
/// subscribers get it only at its commit.** Answered at the commit, the
/// publisher would wait on a follower's fsync that the stream's policy does
/// not ask for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quorum_publish_is_answered_once_a_majority_has_written_it() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let primed = primed(&led, &broker, &handle).await;
    assert_eq!(next(&mut receiver).await.base_offset(), Some(primed));

    let followers: Vec<String> = led.followers().collect();
    let logs = logs_of(&led, &followers);
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let published = publish_on_majority(&led, &broker, &handle, Bytes::from_static(b"early"));
    let outcome = tokio::time::timeout(ON_MAJORITY, published).await;
    let outcome = outcome
        .expect("answered before its commit")
        .expect("joined");
    let offset = primed + 1;
    assert_eq!(outcome.expect("answered").offsets, Some((offset, offset)));
    assert!(
        led.committed_on(&led.leader.broker).await <= offset,
        "it committed"
    );
    nothing(&mut receiver).await;

    drop(held);
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(offset));
    assert_eq!(envelope.payloads()[0], Bytes::from_static(b"early"));
    led.cluster.stop().await;
}

/// `a` alone in group 0, leading with its first entry applied.
async fn sole_voter(cluster: &mut Cluster) -> (RaftEngine, u64) {
    cluster.open(0).await;
    let only = BTreeSet::from([MemberId::new("a", 1)]);
    let runtime = cluster.runtime("a");
    runtime
        .initialize(&shard(0), only)
        .await
        .expect("initialize");
    let engine = RaftEngine::new(runtime.clone());
    let term = eventually(|| {
        let status = runtime.status(&shard(0))?;
        let ready = status.role == Role::Leader
            && engine
                .shard(&shard(0))
                .map(|raft| raft.read_bound())
                .is_some_and(|b| b > 0);
        ready.then_some(status.term)
    })
    .await;
    (engine, term)
}

/// Publish `payload` as a `Leader` write on the sole voter `a` with its
/// flushes held, so nothing commits: the answer comes at the write or not
/// at all. Its
/// subscribers get it only once the flushes go.
async fn sole_voter_answers_before_its_commit(
    cluster: &Cluster,
    engine: &RaftEngine,
    payload: &'static [u8],
) {
    let (broker, handle) = broker_on(engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let log = cluster.logs[&("a".to_string(), 0)].clone();
    let held = log.hold_flushes().await;
    let payload = Bytes::from_static(payload);
    let published = publish_acked(
        engine,
        &broker,
        &handle,
        payload.clone(),
        AckAt::Written,
        AnswerAt::Lease,
        PATIENCE,
    );
    let outcome = tokio::time::timeout(ON_MAJORITY, published).await;
    let outcome = outcome
        .expect("answered before its commit")
        .expect("joined");
    let (offset, _) = outcome.expect("answered").offsets.expect("offsets");
    nothing(&mut receiver).await;

    drop(held);
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(offset));
    assert_eq!(envelope.payloads()[0], payload);
}

/// **A sole voter answers a `Leader` publish on a stream not fsynced on
/// commit on its lease, once written, for as long as it is the only
/// voter**, and its subscribers get it only at the commit. Nobody answers
/// a sole voter, and no other member can lead without taking a membership
/// it wrote first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sole_voter_answers_a_leader_publish_on_its_lease() {
    let mut cluster = Cluster::new(true);
    let (engine, term) = sole_voter(&mut cluster).await;
    // Past openraft's first answer, which counts as a majority's.
    tokio::time::sleep(timers().lease + Duration::from_millis(100)).await;
    assert_eq!(
        engine
            .shard(&shard(0))
            .expect("a member here")
            .admit_local_ack(term),
        Ok(())
    );
    sole_voter_answers_before_its_commit(&cluster, &engine, b"sole").await;
    assert_eq!(
        engine
            .shard(&shard(0))
            .expect("a member here")
            .admit_local_ack(term),
        Ok(())
    );
    cluster.stop().await;
}

/// **A zero lease turns local acknowledgements off for a sole voter too**,
/// and a `Leader` publish on a stream not fsynced on commit is answered
/// where a `Quorum` one is: once a majority, here the voter alone, has
/// written it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sole_voter_with_no_lease_answers_a_leader_publish_once_written() {
    let off = RuntimeConfig {
        lease: Duration::ZERO,
        ..timers()
    };
    let mut cluster = Cluster::with(off, true);
    let (engine, term) = sole_voter(&mut cluster).await;
    let refused = engine
        .shard(&shard(0))
        .expect("a member here")
        .admit_local_ack(term);
    assert_eq!(lost(&refused), lease::LAPSED);
    sole_voter_answers_before_its_commit(&cluster, &engine, b"sole").await;
    cluster.stop().await;
}

/// **A read confirmed after a `Quorum` publish was answered on a written
/// majority sees the write, or is refused.** The answer comes before the
/// commit, so a read bounded by the commit index alone would miss a write
/// its client was already told about.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_confirmed_after_a_majority_answer_sees_the_write_or_is_refused() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let primed = primed(&led, &broker, &handle).await;

    let followers: Vec<String> = led.followers().collect();
    let logs = logs_of(&led, &followers);
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let published = publish_on_majority(&led, &broker, &handle, Bytes::from_static(b"answered"));
    let outcome = tokio::time::timeout(ON_MAJORITY, published).await;
    let outcome = outcome
        .expect("answered before its commit")
        .expect("joined");
    let offset = primed + 1;
    assert_eq!(outcome.expect("answered").offsets, Some((offset, offset)));

    let term = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .open_term()
        .expect("open");
    let confirmed = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .confirm_read(term)
        .await;
    let bound = led.engine.shard(&shard(0)).expect("bound").read_bound();
    assert!(
        confirmed.is_err() || bound > offset,
        "a read confirmed below an answered write: {confirmed:?}, bound {bound}"
    );

    drop(held);
    let confirmed = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .confirm_read(term)
        .await;
    assert_eq!(confirmed, Ok(()));
    assert!(led.engine.shard(&shard(0)).expect("bound").read_bound() > offset);
    led.cluster.stop().await;
}

/// **A read that waits for an answered write to apply is refused if the
/// shard closes during the wait.** The apply alone does not say the term
/// is still open: here the term is voided by a transfer while the member
/// stays Raft leader. A member deposed outright goes through the same
/// `open_term` check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_is_refused_if_the_shard_closes_while_it_waits_for_the_apply() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    primed(&led, &broker, &handle).await;

    let followers: Vec<String> = led.followers().collect();
    let logs = logs_of(&led, &followers);
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let published = publish_on_majority(&led, &broker, &handle, Bytes::from_static(b"answered"));
    let outcome = tokio::time::timeout(ON_MAJORITY, published).await;
    let outcome = outcome
        .expect("answered before its commit")
        .expect("joined");
    assert!(outcome.expect("answered").offsets.is_some());

    let term = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .open_term()
        .expect("open");
    let engine = led.engine.clone();
    let read = tokio::spawn(async move {
        engine
            .shard(&shard(0))
            .expect("a member here")
            .confirm_read(term)
            .await
    });
    // Past its read-index round, waiting on the unsynced write's apply.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!read.is_finished(), "the read did not wait for the apply");
    assert_eq!(
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .transfer_starting()
            .await,
        Some(term)
    );

    drop(held);
    let confirmed = read.await.expect("joined");
    assert!(
        matches!(confirmed, Err(CommitError::LeadershipLost { .. })),
        "a read confirmed after its shard closed: {confirmed:?}"
    );
    led.cluster.stop().await;
}

/// **A conditional publish of no record proposes nothing, and one of
/// several waits for its gate.** No record has no offset to land at, and
/// several must be one batch entry, which a member that predates them
/// refuses.
#[tokio::test]
async fn a_conditional_publish_of_other_than_one_record_is_refused() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let publish_at = |payloads: Vec<Bytes>| {
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .publish_at(
                &broker,
                &handle,
                None,
                payloads,
                Default::default(),
                led.committed + 1,
                AckAt::Flushed,
                PATIENCE,
            )
    };
    assert!(matches!(
        publish_at(Vec::new()),
        Err(BrokerError::EmptyConditionalPublish)
    ));
    let two = vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")];
    assert!(matches!(
        publish_at(two),
        Err(BrokerError::NotOnEngineStream { .. })
    ));
    led.cluster.stop().await;
}

/// The marks every member's log holds from `start`, once it has `count`
/// records there.
async fn marks_on_every_member(led: &Led, start: u64, count: usize) -> Vec<Vec<RecordMark>> {
    let mut all = Vec::new();
    for log in led.cluster.logs.values() {
        eventually(|| (log.durable_offset() >= start + count as u64).then_some(())).await;
        let read = ReadRange {
            start,
            max_bytes: 1 << 20,
        };
        let page = log.read_range(read).await.expect("read");
        all.push(page.records.iter().take(count).map(|r| r.mark).collect());
    }
    all
}

/// **A conditional batch of several records is kept whole at its offsets
/// on every member, or refused whole with nothing appended.** It is one
/// entry, so openraft's precondition admits or refuses all of it. Backs
/// `RefusedNeverAppended` and `WholeBatchesOnly`
/// (`FelixRaftCondWholeBatchPrecondition.cfg`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conditional_batch_is_kept_whole_or_refused_with_nothing_appended() {
    let mut led = led_batched().await;
    let (broker, handle) = broker_on(&led.engine).await;
    broker.allow_raft_batch_entries_when(|| true);
    let at = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .read_bound();
    let publish_at = |payloads: &[&'static [u8]], expected: u64| {
        let proposed = led
            .engine
            .shard(&shard(0))
            .expect("a member here")
            .publish_at(
                &broker,
                &handle,
                Some(led.term),
                payloads.iter().copied().map(Bytes::from_static).collect(),
                Default::default(),
                expected,
                AckAt::Flushed,
                PATIENCE,
            );
        tokio::spawn(proposed.expect("proposed").complete())
    };
    let landed = publish_at(&[b"a", b"b", b"c"], at).await.expect("joined");
    assert_eq!(landed.expect("written").offsets, Some((at, at + 2)));
    for marks in marks_on_every_member(&led, at, 3).await {
        assert_eq!(marks, [RecordMark::None; 3]);
    }

    let last = led.status().last_index;
    let refused = publish_at(&[b"x", b"y"], at).await.expect("joined");
    assert_eq!(refused, Err(CommitError::OffsetMismatch { tail: at + 3 }));
    assert_eq!(led.status().last_index, last, "nothing was appended");
    let landed = publish_at(&[b"x", b"y"], at + 3).await.expect("joined");
    assert_eq!(landed.expect("written").offsets, Some((at + 3, at + 4)));
    led.cluster.stop().await;
}

/// **A `Quorum` publish answered on a written majority survives the loss
/// of its leader.** The leader and one follower hold it, unsynced; the
/// other follower never got it. With the leader gone, the follower without
/// it cannot be elected, since the one with it refuses its vote, so the
/// new leader commits the record at the offset its publisher was given.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_majority_answered_publish_survives_its_leader() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let primed = primed(&led, &broker, &handle).await;
    let old = led.leader.broker.to_string();
    let mut followers = led.followers();
    let (holder, without) = (
        followers.next().expect("a follower"),
        followers.next().expect("another"),
    );
    drop(followers);
    let (on_holder, _h) = broker_on_log_of(&led, &holder).await;
    let (on_without, _w) = broker_on_log_of(&led, &without).await;
    let (mut from_holder, _hg) = subscriber(&on_holder).await;
    let (mut from_without, _wg) = subscriber(&on_without).await;
    led.cluster.committed_everywhere(0, primed).await;

    led.cluster.net.cut.lock().insert(without.clone());
    let logs = logs_of(&led, std::slice::from_ref(&holder));
    let held = logs[0].hold_flushes().await;
    let published = publish_on_majority(&led, &broker, &handle, Bytes::from_static(b"kept"));
    let outcome = tokio::time::timeout(ON_MAJORITY, published).await;
    let outcome = outcome
        .expect("answered before its commit")
        .expect("joined");
    let offset = primed + 1;
    assert_eq!(outcome.expect("answered").offsets, Some((offset, offset)));
    assert!(led.committed_on(&old).await <= offset, "it committed");

    // The leader is gone: nothing reaches it and nothing it sends arrives.
    led.cluster.net.muted.lock().insert(old.clone());
    *led.cluster.net.cut.lock() = HashSet::from([old.clone()]);
    drop(held);
    let kept = [(offset, Bytes::from_static(b"kept"))];
    assert_eq!(records_past(&mut from_holder, primed, 1).await, kept);
    // Committed with the old leader muted, so by a leader elected since.
    assert_eq!(records_past(&mut from_without, primed, 1).await, kept);
    led.cluster.stop().await;
}

/// **A trim entry holds no record.** A subscriber reading past one is told
/// its offset was skipped, not dropped, as for a blank.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trim_entry_is_counted_as_skipped() {
    let mut led = led().await;
    let leader = led.leader.broker.to_string();
    let (broker, handle) = broker_on_log_of(&led, &leader).await;
    broker.allow_raft_head_trims_when(|| true);
    let (mut receiver, _guard) = subscriber(&broker).await;

    let at = led.committed + 1;
    let first = publish(&led, &broker, &handle, Bytes::from_static(b"first"));
    let outcome = first.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((at, at)));
    let raft = led.engine.shard(&shard(0)).expect("a member here");
    let proposed = raft.trim_at(
        &broker,
        &handle,
        None,
        at,
        at + 1,
        Bytes::from_static(b"holder"),
        AckAt::Flushed,
        PATIENCE,
    );
    let trimmed = proposed.await.expect("proposed").complete().await;
    assert_eq!(trimmed.expect("trimmed").offset, Some(at + 1));

    let after = publish(&led, &broker, &handle, Bytes::from_static(b"after"));
    let outcome = after.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((at + 2, at + 2)));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(at));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(at + 2));
    assert_eq!(envelope.skipped_before(), 1, "the trim's offset was a drop");
    led.cluster.stop().await;
}

/// **Past the offset-rule marker a trim takes no offset.** It is answered at
/// the offset it expected, a retry finds its floor in force, and the next
/// record lands at that same offset with nothing reported skipped. The
/// trim's entry still takes an index, so the offsets run behind the indexes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trim_past_the_marker_takes_no_offset() {
    let mut led = led_switched().await;
    let leader = led.leader.broker.to_string();
    let (broker, handle) = broker_on_log_of(&led, &leader).await;
    broker.allow_raft_head_trims_when(|| true);
    let (mut receiver, _guard) = subscriber(&broker).await;

    let first = publish(&led, &broker, &handle, Bytes::from_static(b"first"));
    let outcome = first.await.expect("joined").expect("committed");
    let (at, _) = outcome.offsets.expect("offsets");
    let raft = led.engine.shard(&shard(0)).expect("a member here");
    let trim = |before: u64, expected: u64| {
        raft.trim_at(
            &broker,
            &handle,
            None,
            before,
            expected,
            Bytes::from_static(b"holder"),
            AckAt::Flushed,
            PATIENCE,
        )
    };
    let trimmed = trim(at, at + 1).await.expect("proposed").complete().await;
    let trimmed = trimmed.expect("trimmed");
    assert_eq!((trimmed.offset, trimmed.oldest), (Some(at + 1), at));
    let again = trim(at, at + 1).await.expect("proposed").complete().await;
    assert_eq!(again.expect("a floor in force").offset, None);

    let after = publish(&led, &broker, &handle, Bytes::from_static(b"after"));
    let outcome = after.await.expect("joined").expect("committed");
    assert_eq!(
        outcome.offsets,
        Some((at + 1, at + 1)),
        "the trim took none"
    );
    assert_eq!(next(&mut receiver).await.base_offset(), Some(at));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(at + 1));
    assert_eq!(envelope.skipped_before(), 0, "the trim took no offset");
    led.cluster.stop().await;
}

/// **A trim whose floor is the tail hides every record and the group goes
/// on.** Past the marker an earlier trim took no offset, so the tail is still
/// where the last record ended, and the floor may sit there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trim_to_the_tail_past_the_marker_hides_everything_and_the_group_goes_on() {
    let mut led = led_switched().await;
    let leader = led.leader.broker.to_string();
    let (broker, handle) = broker_on_log_of(&led, &leader).await;
    broker.allow_raft_head_trims_when(|| true);

    let first = publish(&led, &broker, &handle, Bytes::from_static(b"first"));
    let outcome = first.await.expect("joined").expect("committed");
    let (at, _) = outcome.offsets.expect("offsets");
    let tail = at + 1;
    let raft = led.engine.shard(&shard(0)).expect("a member here");
    let trim = |before: u64, expected: u64| {
        raft.trim_at(
            &broker,
            &handle,
            None,
            before,
            expected,
            Bytes::from_static(b"holder"),
            AckAt::Flushed,
            PATIENCE,
        )
    };
    let below = trim(at, tail).await.expect("proposed").complete().await;
    assert_eq!(below.expect("trimmed").oldest, at);
    let all = trim(tail, tail).await.expect("proposed").complete().await;
    assert_eq!(all.expect("trimmed to the tail").oldest, tail);

    let after = publish(&led, &broker, &handle, Bytes::from_static(b"after"));
    let outcome = after.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((tail, tail)));
    led.cluster.stop().await;
}

/// **A conditional publish queued right behind a trim lands at the tail
/// the trim left.** Past the marker the trim takes no offset, so the tail
/// is where the last record ended. The precondition must not count an
/// offset for the trim while openraft holds it and the log does not yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conditional_publish_behind_a_trim_in_flight_lands_at_the_tail() {
    let mut led = led_switched().await;
    let leader = led.leader.broker.to_string();
    let (broker, handle) = broker_on_log_of(&led, &leader).await;
    broker.allow_raft_head_trims_when(|| true);
    let key = shard(0);
    for round in 0..20 {
        let written = publish(&led, &broker, &handle, Bytes::from_static(b"record"));
        let outcome = written.await.expect("joined").expect("committed");
        let (_, last) = outcome.offsets.expect("offsets");
        let tail = last + 1;
        let trim = led
            .engine
            .shard(&key)
            .expect("a member here")
            .trim_below(
                &broker,
                &handle,
                None,
                tail,
                Bytes::from_static(b"holder"),
                AckAt::Flushed,
                PATIENCE,
            )
            .await
            .expect("proposed");
        let landed = publish_at_within(&led, &broker, &handle, b"behind", tail, PATIENCE);
        trim.complete().await.expect("trimmed");
        let landed = landed.await.expect("joined");
        let landed = landed.map(|outcome| outcome.offsets);
        assert_eq!(landed, Ok(Some((tail, tail))), "round {round}");
    }
    led.cluster.stop().await;
}

/// **A refused conditional batch of three goes through the hold taking no
/// offset.** The next record goes out right after the last one, with
/// nothing reported skipped, and the refusal does not stall the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_batch_of_three_takes_no_offset() {
    let mut led = led_batched().await;
    let leader = led.leader.broker.to_string();
    let (broker, handle) = broker_on_log_of(&led, &leader).await;
    broker.allow_raft_batch_entries_when(|| true);
    let (mut receiver, _guard) = subscriber(&broker).await;

    let first = publish(&led, &broker, &handle, Bytes::from_static(b"first"));
    let outcome = first.await.expect("joined").expect("committed");
    let (at, _) = outcome.offsets.expect("offsets");
    let proposed = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .publish_at(
            &broker,
            &handle,
            Some(led.term),
            vec![Bytes::from_static(b"x"); 3],
            Default::default(),
            at,
            AckAt::Flushed,
            PATIENCE,
        );
    let refused = proposed.expect("proposed").complete().await;
    assert_eq!(refused, Err(CommitError::OffsetMismatch { tail: at + 1 }));

    let after = publish(&led, &broker, &handle, Bytes::from_static(b"after"));
    let outcome = after.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((at + 1, at + 1)));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(at));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(at + 1));
    assert_eq!(envelope.skipped_before(), 0, "the refused batch took none");
    led.cluster.stop().await;
}

/// A publish carrying `publisher` and `headers` for its one record.
fn publish_attributed(
    led: &Led,
    broker: &Broker,
    handle: &StreamHandle,
    payload: Bytes,
    publisher: Option<Bytes>,
    headers: Option<Bytes>,
) -> Result<Publishing, BrokerError> {
    let attribution = felix_broker::Attribution {
        publisher,
        headers: headers.map(|headers| vec![Some(headers)]),
    };
    let proposed = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .publish_with(
            broker,
            handle,
            None,
            vec![payload],
            attribution,
            AckAt::Flushed,
            AnswerAt::Commit,
            PATIENCE,
        )?;
    Ok(tokio::spawn(proposed.complete()))
}

/// **A record's publisher and headers are stored in every member's log and
/// reach subscribers on the leader and on a follower.** Dropped from the
/// entry, a follower, a restart or a history read would hand out the record
/// without them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_records_publisher_and_headers_reach_every_member() {
    use felix_storage::log::{AppendOnlyLog, ReadRange};

    let mut led = led().await;
    let leader = led.leader.broker.to_string();
    let follower = led.followers().next().expect("a follower");
    let (broker, handle) = broker_on_log_of(&led, &leader).await;
    broker.record_headers_when(|| true);
    broker.record_publishers_when(|| true);
    broker.allow_raft_record_headers_when(|| true);
    let (on_follower, _follower_handle) = broker_on_log_of(&led, &follower).await;
    let (mut from_leader, _guard) = subscriber(&broker).await;
    let (mut from_follower, _follower_guard) = subscriber(&on_follower).await;

    let publisher = Bytes::from_static(b"svc-orders");
    let headers = Bytes::from_static(b"\x00\x01k\x00\x01v");
    let at = led.committed + 1;
    let published = publish_attributed(
        &led,
        &broker,
        &handle,
        Bytes::from_static(b"one"),
        Some(publisher.clone()),
        Some(headers.clone()),
    );
    let outcome = published.expect("admitted").await.expect("joined");
    assert_eq!(outcome.expect("committed").offsets, Some((at, at)));

    for receiver in [&mut from_leader, &mut from_follower] {
        let envelope = next(receiver).await;
        assert_eq!(envelope.base_offset(), Some(at));
        assert_eq!(envelope.publisher(), Some(&publisher));
        assert_eq!(
            envelope.record_headers(),
            Some(&[Some(headers.clone())][..])
        );
    }
    for (member, log) in &led.cluster.logs {
        eventually(|| (log.durable_offset() > at).then_some(())).await;
        let read = ReadRange {
            start: at,
            max_bytes: 1 << 20,
        };
        let page = log.read_range(read).await.expect("read");
        let record = &page.records[0];
        assert_eq!(record.offset, at, "{member:?}");
        assert_eq!(record.publisher.as_ref(), Some(&publisher), "{member:?}");
        assert_eq!(record.headers.as_deref(), Some(&headers), "{member:?}");
    }
    led.cluster.stop().await;
}

/// **Headers on a Raft shard wait for the fleet to store them.** A member
/// that cannot read them must not be handed an entry holding them, so the
/// publish is refused, naming the feature, before anything is proposed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn headers_are_refused_until_the_fleet_stores_them_on_raft() {
    let mut led = led().await;
    let leader = led.leader.broker.to_string();
    let (broker, handle) = broker_on_log_of(&led, &leader).await;
    broker.record_headers_when(|| true);
    let headers = Bytes::from_static(b"\x00\x01k\x00\x01v");
    let tail = led.cluster.logs[&(leader.clone(), 0)].tail_offset().await;
    let refused = publish_attributed(
        &led,
        &broker,
        &handle,
        Bytes::from_static(b"one"),
        None,
        Some(headers),
    );
    assert!(
        matches!(
            refused,
            Err(BrokerError::RecordHeadersNotEnabled { feature })
                if feature == felix_common::fleet::RAFT_RECORD_HEADERS.name()
        ),
        "{:?}",
        refused.map(|_| ())
    );
    // Nothing was proposed: the next publish takes the next offset.
    let at = led.committed + 1;
    let after = publish(&led, &broker, &handle, Bytes::from_static(b"after"));
    let outcome = after.await.expect("joined").expect("committed");
    assert_eq!(outcome.offsets, Some((at, at)));
    let now = led.cluster.logs[&(leader.clone(), 0)].tail_offset().await;
    assert_eq!(now.expect("tail"), tail.expect("tail") + 1);

    // A publisher is not refused but is not stored either: a member that
    // cannot read the entry must not be sent one.
    broker.record_publishers_when(|| true);
    let named = publish_attributed(
        &led,
        &broker,
        &handle,
        Bytes::from_static(b"named"),
        Some(Bytes::from_static(b"svc-orders")),
        None,
    );
    let outcome = named.expect("admitted").await.expect("joined");
    assert_eq!(outcome.expect("committed").offsets, Some((at + 1, at + 1)));
    let read = felix_storage::log::ReadRange {
        start: at + 1,
        max_bytes: 1 << 20,
    };
    let log = &led.cluster.logs[&(leader, 0)];
    let page = felix_storage::log::AppendOnlyLog::read_range(log, read).await;
    assert_eq!(page.expect("read").records[0].publisher, None);
    led.cluster.stop().await;
}

/// `key`'s value and version in `broker`'s state of its `orders` shard.
async fn state_of(
    (broker, handle): (&Broker, &StreamHandle),
    key: &str,
) -> (Option<Bytes>, Option<u64>) {
    let read = broker.state_get(handle, key).await;
    let read = read.expect("readable");
    (read.value, read.version)
}

/// **An atomic commit on a Raft shard is one entry every member applies
/// whole: its event to readers, its state updates to the state view, at one
/// offset.** Each member stores it with the commit mark, which a view
/// rebuilt from that member's log reads, and a view built before the commit
/// is moved by the event's delivery on the leader and on a follower alike. A commit
/// off its expected offset is a blank on every member and moves no state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_atomic_commit_applies_whole_on_every_member() {
    use felix_broker::StateOp;
    use felix_storage::log::{AppendOnlyLog, ReadRange};

    let mut led = led().await;
    let leader = led.leader.broker.to_string();
    let follower = led.followers().next().expect("a follower");
    let (broker, handle) = broker_on_log_of(&led, &leader).await;
    let (on_follower, follower_handle) = broker_on_log_of(&led, &follower).await;
    let (mut from_leader, _guard) = subscriber(&broker).await;
    let (mut from_follower, _follower_guard) = subscriber(&on_follower).await;
    let members = [(&broker, &handle), (&on_follower, &follower_handle)];
    // Built now, so only the commit's delivery can move them.
    for member in members {
        assert_eq!(state_of(member, "order-42").await, (None, None));
    }

    let at = led.committed + 1;
    let commit = |event: &'static [u8], value: &'static [u8], expected| {
        let proposed = led
            .engine
            .shard(&shard(0))
            .expect("a member here")
            .commit_at(
                &broker,
                &handle,
                None,
                Bytes::from_static(event),
                vec![StateOp::Put {
                    key: "order-42".into(),
                    value: Bytes::from_static(value),
                }],
                None,
                expected,
                AckAt::Flushed,
                PATIENCE,
            );
        tokio::spawn(proposed.expect("proposed").complete())
    };
    let landed = commit(b"placed", b"placed", None).await.expect("joined");
    assert_eq!(landed.expect("committed").offsets, Some((at, at)));
    // Answered once the leader's view has it, so its writer reads it back.
    let placed = (Some(Bytes::from_static(b"placed")), Some(at));
    assert_eq!(state_of(members[0], "order-42").await, placed);
    let refused = commit(b"stale", b"stale", Some(at)).await.expect("joined");
    assert_eq!(refused, Err(CommitError::OffsetMismatch { tail: at + 1 }));
    assert_eq!(led.status().last_index, Some(at), "nothing was appended");

    for receiver in [&mut from_leader, &mut from_follower] {
        assert_eq!(
            records(receiver, 1).await,
            [(at, Bytes::from_static(b"placed"))]
        );
    }
    for (member, log) in &led.cluster.logs {
        eventually(|| (log.durable_offset() > at).then_some(())).await;
        let read = ReadRange {
            start: at,
            max_bytes: 1 << 20,
        };
        let page = log.read_range(read).await.expect("read");
        assert!(page.records[0].mark.is_commit(), "{member:?}");
        assert_eq!(page.records[0].offset, at, "{member:?}");
    }
    // The follower's view moves once its member applies the commit.
    for (index, member) in members.into_iter().enumerate() {
        let deadline = tokio::time::Instant::now() + PATIENCE;
        loop {
            let read = state_of(member, "order-42").await;
            if read == placed {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "state on member {index} is {read:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    led.cluster.stop().await;
}

/// **Every record of one long apply run is told exactly the offsets below
/// it that hold no record.** Records alternate with group entries, so each
/// has a one-entry run below it, many more than any short history keeps.
/// A record told of none would read as a drop to an offset-counting
/// subscriber.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_between_group_entries_in_one_apply_run_count_no_drop() {
    use felix_broker::{CreatedBy, CreationToken, GroupEntry, GroupOp};
    const RECORDS: u64 = 80;
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    leased(&led).await;
    let member = leader_member(&led);

    let held = Arc::clone(&member.apply_hold).lock_owned().await;
    let mut offsets = Vec::new();
    for at in 0..RECORDS {
        let published = publish_on_lease(&led, &broker, &handle, Bytes::from_static(b"r"));
        let outcome = published.await.expect("joined").expect("on the lease");
        offsets.push(outcome.offsets.expect("an offset").0);
        let write = GroupEntry {
            group: "g".to_owned(),
            op: GroupOp::Advance {
                cre: CreationToken {
                    term: 0,
                    index: 0,
                    by: CreatedBy::Hydrate,
                },
                to: at + 1,
            },
        };
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .propose_group(led.term, 1_700_000_000, &write)
            .await
            .expect("written");
    }
    // Released with the tail still uncommitted, the applier takes the run
    // in pieces as the commits land, and it never outgrows the history.
    eventually(|| {
        let status = led.cluster.runtime(&led.leader.broker).status(&shard(0))?;
        (status.last_index.is_some() && status.committed == status.last_index).then_some(())
    })
    .await;
    drop(held);

    // The claim only matters if the run outgrows what a bounded history
    // keeps; a run cut short by openraft would pass without the fix.
    eventually(|| (super::super::machine::longest_run(&member.apply_hold) > 128).then_some(()))
        .await;

    let mut previous: Option<u64> = None;
    for expected in &offsets {
        let envelope = next(&mut receiver).await;
        let offset = envelope.base_offset().expect("an offset");
        assert_eq!(offset, *expected);
        if let Some(previous) = previous {
            assert_eq!(offset - previous, 2, "a group entry between records");
            assert_eq!(
                envelope.skipped_before(),
                1,
                "the group entry below {offset} read as a drop"
            );
        }
        previous = Some(offset);
    }
    led.cluster.stop().await;
}

/// A future that counts its polls: one per wake of the task running it.
struct Counted<F> {
    run: std::pin::Pin<Box<F>>,
    polls: Arc<std::sync::atomic::AtomicU64>,
}

impl<F: std::future::Future> std::future::Future for Counted<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        self.polls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.run.as_mut().poll(cx)
    }
}

/// **A publish answered at its commit wakes its publisher at the write and
/// at the commit, not for the flush in between, and is fanned out in order
/// after its answer.** The commit covers the flush, so waiting on both is
/// one more wake per publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_answered_at_its_commit_does_not_wait_for_the_flush_too() {
    let mut cluster = Cluster::new(true);
    let (engine, _) = sole_voter(&mut cluster).await;
    let (broker, handle) = broker_on(&engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let polls = Arc::new(std::sync::atomic::AtomicU64::new(0));
    const PUBLISHES: u64 = 50;
    let mut last = None;
    for _ in 0..PUBLISHES {
        let proposed = engine.shard(&shard(0)).expect("a member here").publish(
            &broker,
            &handle,
            None,
            vec![Bytes::from_static(b"w")],
            AckAt::Flushed,
            AnswerAt::Commit,
            PATIENCE,
        );
        let run = Box::pin(proposed.expect("proposed").complete());
        let polls = Arc::clone(&polls);
        let outcome = tokio::spawn(Counted { run, polls }).await;
        let (first, _) = outcome
            .expect("joined")
            .expect("committed")
            .offsets
            .expect("offsets");
        let envelope = next(&mut receiver).await;
        assert_eq!(envelope.base_offset(), Some(first));
        assert!(last.is_none_or(|last| first == last + 1), "out of order");
        last = Some(first);
    }
    let polls = polls.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        polls < 4 * PUBLISHES,
        "{polls} polls for {PUBLISHES} publishes"
    );
    assert!(receiver.try_recv().is_err(), "delivered twice");
    cluster.stop().await;
}

/// Lookups of shard groups `engine`'s runtime made while `publish` ran to
/// its commit and its subscriber got it.
async fn lookups_of(
    engine: &RaftEngine,
    receiver: &mut SubscriptionReceiver,
    publish: impl FnOnce() -> Publishing,
) -> u64 {
    let before = engine.lookups();
    let published = publish();
    published.await.expect("joined").expect("answered");
    // Delivered only once the batch's wait for its commit has ended.
    next(receiver).await;
    engine.lookups() - before
}

/// **A publish looks its shard's group up once**: its proposal, its skip
/// count, its lease answer, its written majority and its commit wait all use
/// the group it found. Each lookup is a read lock and a hash of the shard key.
/// The other lookup counted is the broker's: it asks the read bound
/// ([`RaftReads`]) before it releases the committed batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_looks_its_shards_group_up_once() {
    let mut cluster = Cluster::new(true);
    let (engine, term) = sole_voter(&mut cluster).await;
    tokio::time::sleep(timers().lease + Duration::from_millis(100)).await;
    assert_eq!(
        engine
            .shard(&shard(0))
            .expect("a member here")
            .admit_local_ack(term),
        Ok(())
    );
    let (broker, handle) = broker_on(&engine).await;
    let (mut receiver, _guard) = subscriber(&broker).await;

    for (ack, answer) in [
        (AckAt::Written, AnswerAt::Lease),
        (AckAt::Written, AnswerAt::Majority),
        (AckAt::Flushed, AnswerAt::Commit),
    ] {
        let payload = Bytes::from_static(b"once");
        let looked = lookups_of(&engine, &mut receiver, || {
            publish_acked(&engine, &broker, &handle, payload, ack, answer, PATIENCE)
        })
        .await;
        assert_eq!(looked, 2, "{answer:?}");
    }
    // Looked up ahead, the publish itself looks up nothing.
    let held = engine.shard(&shard(0)).expect("a member here");
    let looked = lookups_of(&engine, &mut receiver, || {
        let proposed = held.publish_with(
            &broker,
            &handle,
            None,
            vec![Bytes::from_static(b"held")],
            Attribution::default(),
            AckAt::Written,
            AnswerAt::Lease,
            PATIENCE,
        );
        tokio::spawn(proposed.expect("proposed").complete())
    })
    .await;
    assert_eq!(looked, 1);
    cluster.stop().await;
}

/// **A publish to a shard's group looked up before the group closed, or
/// before another member of the shard opened in its place, is refused as
/// leadership lost, as a broker holding no member is, and reaches neither.**
/// Held past the close,
/// the old member would take a write no member of the shard serves, or
/// answer one the new member never saw.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_to_a_closed_or_replaced_group_is_refused_as_with_no_group() {
    let mut cluster = Cluster::new(true);
    let (engine, _) = sole_voter(&mut cluster).await;
    let (broker, handle) = broker_on(&engine).await;
    let held = engine.shard(&shard(0)).expect("a member here");
    let publish_held = || {
        let proposed = held.publish_with(
            &broker,
            &handle,
            None,
            vec![Bytes::from_static(b"stale")],
            Attribution::default(),
            AckAt::Written,
            AnswerAt::Lease,
            PATIENCE,
        );
        tokio::spawn(proposed.expect("proposed").complete())
    };

    let runtime = cluster.runtime("a");
    assert!(runtime.close(&shard(0)).await, "the shard was open");
    assert!(engine.shard(&shard(0)).is_none(), "no member here");
    let closed = publish_held().await.expect("joined");
    let refused = closed.expect_err("closed");
    let no_group = crate::raft::propose::lost(crate::raft::engine::NO_GROUP);
    assert_eq!(refused, no_group);

    // The shard's member opens again on the same log: another group.
    let log = cluster.logs[&("a".to_string(), 0)].clone();
    log.close().await.expect("close");
    let log = open_log(cluster.root.path(), "a", 0, log_config());
    cluster.logs.insert(("a".into(), 0), log.clone());
    runtime.open(group(0), 1, log).await.expect("reopen");
    assert!(engine.shard(&shard(0)).is_some(), "a member again");
    assert_eq!(
        engine.shard(&shard(0)).expect("a member here").proposals(),
        0,
        "a new member"
    );
    let replaced = publish_held().await.expect("joined");
    assert_eq!(replaced.expect_err("replaced"), refused);
    assert_eq!(
        engine.shard(&shard(0)).expect("a member here").proposals(),
        0,
        "reached the new member"
    );
    cluster.stop().await;
}

/// **A publish with `AnswerAt::Commit` returns as soon as Raft commits the
/// entry, even while the state machine's apply is held, and a confirmed read
/// waits for apply so it observes the write** (#3453).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_answered_publish_returns_while_apply_is_held_and_a_confirmed_read_sees_it() {
    let mut led = led().await;
    let (broker, handle) = broker_on(&led.engine).await;
    let offset = primed(&led, &broker, &handle).await + 1;
    // `primed` returns on a written majority, so wait for it to apply before
    // holding apply for the commit-answered write under test.
    eventually(|| (led.engine.shard(&shard(0))?.read_bound() >= offset).then_some(())).await;
    let runtime = led.cluster.runtime(&led.leader.broker);
    let member = runtime.group(&shard(0)).expect("group");

    let held = Arc::clone(&member.apply_hold).lock_owned().await;
    let published = publish(&led, &broker, &handle, Bytes::from_static(b"committed"));
    let outcome = tokio::time::timeout(PATIENCE, published)
        .await
        .expect("commit-answered publish waited behind apply_hold")
        .expect("joined")
        .expect("committed");
    assert_eq!(outcome.offsets, Some((offset, offset)));
    assert_eq!(
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .read_bound(),
        offset,
        "read_bound moved before apply"
    );

    let term = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .open_term()
        .expect("open");
    let reading = {
        let engine = led.engine.clone();
        tokio::spawn(async move {
            engine
                .shard(&shard(0))
                .expect("a member here")
                .confirm_read(term)
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(150)).await;
    let still_waiting = !reading.is_finished();
    drop(held);
    assert!(
        still_waiting,
        "confirm_read returned before apply of a commit-answered publish"
    );
    let confirmed = tokio::time::timeout(PATIENCE, reading)
        .await
        .expect("confirm_read hung after apply resumed")
        .expect("joined");
    assert_eq!(confirmed, Ok(()));
    assert!(
        led.engine.shard(&shard(0)).expect("bound").read_bound() > offset,
        "read_bound did not advance past the commit-answered write"
    );
    led.cluster.stop().await;
}
