//! A batch whose offsets an engine gives reaches subscribers once the engine
//! says it is committed, in the order it was handed over, as the bytes the
//! publisher handed in.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use felix_storage::EphemeralCache;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::{
    Broker, BrokerError, ConsistencyLevel, DeliveryEnvelope, ProposalCommitted, ProposalFailed,
    ReadBound, ReadBounds, StreamHandle, StreamMetadata, SubscriptionReceiver,
};

/// An engine that gives offsets in hand-over order and commits a batch when
/// the test says so.
#[derive(Default)]
struct Engine {
    next: Mutex<u64>,
    pending: Mutex<Vec<oneshot::Sender<Result<(), &'static str>>>>,
}

impl Engine {
    fn propose(
        &self,
        records: u64,
    ) -> impl std::future::Future<Output = Result<ProposalCommitted, ProposalFailed<&'static str>>>
    + Send
    + use<> {
        self.propose_after(0, records)
    }

    /// Propose `records` behind `skipped` entries that hold none.
    fn propose_after(
        &self,
        skipped: u64,
        records: u64,
    ) -> impl std::future::Future<Output = Result<ProposalCommitted, ProposalFailed<&'static str>>>
    + Send
    + use<> {
        let end = {
            let mut next = self.next.lock();
            *next += skipped + records;
            *next
        };
        let (commit, committed) = oneshot::channel();
        self.pending.lock().push(commit);
        async move {
            committed
                .await
                .map_err(|_| "dropped")
                .flatten()
                .map_err(|err| ProposalFailed::written(err, end))?;
            Ok(ProposalCommitted {
                first: end - records,
                end,
                skipped_before: skipped,
            })
        }
    }

    fn commit(&self, which: usize, outcome: Result<(), &'static str>) {
        let commit = std::mem::replace(&mut self.pending.lock()[which], oneshot::channel().0);
        let _ = commit.send(outcome);
    }
}

#[derive(Debug)]
struct Bound(Mutex<ReadBound>);

impl ReadBounds for Bound {
    fn stream_bound(&self, _: &str, _: &str, _: &str, _: u32) -> ReadBound {
        *self.0.lock()
    }
}

async fn broker(bound: ReadBound) -> (Broker, StreamHandle, Arc<Bound>) {
    broker_on(Broker::new(EphemeralCache::new().into()), bound).await
}

/// [`broker`], on a broker built by the caller.
async fn broker_on(broker: Broker, bound: ReadBound) -> (Broker, StreamHandle, Arc<Bound>) {
    let bounds = Arc::new(Bound(Mutex::new(bound)));
    broker.set_read_bounds(Arc::clone(&bounds) as Arc<dyn ReadBounds>);
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "ns")
        .await
        .expect("namespace");
    broker
        .register_stream(
            "t1",
            "ns",
            "raft",
            StreamMetadata {
                consistency: ConsistencyLevel::Leader,
                ..Default::default()
            },
        )
        .await
        .expect("stream");
    let handle = broker
        .resolve_stream_handle("t1", "ns", "raft", 0)
        .await
        .expect("handle");
    handle.bound_every_level();
    (broker, handle, bounds)
}

/// A subscriber's queue, and the guard that keeps it subscribed.
async fn subscriber(broker: &Broker) -> (SubscriptionReceiver, crate::SubscriptionGuard) {
    broker
        .subscribe("t1", "ns", "raft", 0)
        .await
        .expect("subscribe")
        .into_parts()
}

async fn next(receiver: &mut SubscriptionReceiver) -> DeliveryEnvelope {
    tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .expect("delivered in time")
        .expect("subscription open")
}

async fn nothing(receiver: &mut SubscriptionReceiver) {
    let got = tokio::time::timeout(Duration::from_millis(150), receiver.recv()).await;
    assert!(got.is_err(), "delivered before it was committed: {got:?}");
}

/// **Batches reach subscribers in the order they were handed to the engine,
/// whichever is committed first, and one whose publisher went away is still
/// delivered in its place.** Joined in the order publishers hear back, the
/// later offsets would go out first; skipped when its publisher is dropped,
/// the batch would be a hole live subscribers never hear about.
#[tokio::test]
async fn batches_go_out_in_hand_over_order_whoever_hears_first() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let publish = |payload: &'static [u8]| {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(payload)],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over")
    };
    let first = publish(b"a");
    let second = tokio::spawn(publish(b"b").complete());
    let third = tokio::spawn(publish(b"c").complete());
    // The first publisher goes away before anything is committed.
    drop(first);

    engine.commit(2, Ok(()));
    engine.commit(1, Ok(()));
    nothing(&mut receiver).await;
    engine.commit(0, Ok(()));

    for (offset, payload) in [(0, b"a"), (1, b"b"), (2, b"c")] {
        let envelope = next(&mut receiver).await;
        assert_eq!(envelope.base_offset(), Some(offset));
        assert_eq!(envelope.payloads(), [Bytes::from_static(payload)]);
    }
    let second = second.await.expect("joined").expect("committed");
    assert_eq!(second.offsets, Some((1, 1)));
    assert_eq!(
        third.await.expect("joined").expect("committed").offsets,
        Some((2, 2))
    );
}

/// **A committed batch with nothing held ahead of it is answered first and
/// then fanned out on its publisher's task, once each and in order.** Left
/// to a release task, every publish would wake one more task; the
/// single-thread runtime has not run any other task when `complete_then`
/// returns.
#[tokio::test]
async fn a_batch_with_nothing_held_goes_out_on_its_publishers_task() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    for (at, payload) in [b"a", b"b", b"c"].into_iter().enumerate() {
        let engine_ = Arc::clone(&engine);
        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(payload)],
                Duration::MAX,
                move |_| engine_.propose(1),
            )
            .expect("handed over");
        engine.commit(at, Ok(()));
        let mut answered = None;
        proposed
            .complete_then(|outcome| answered = Some(outcome))
            .await;
        let offset = at as u64;
        let outcome = answered.expect("answered").expect("committed");
        assert_eq!(outcome.offsets, Some((offset, offset)));
        let envelope = receiver.try_recv().expect("delivered on the same task");
        assert_eq!(envelope.base_offset(), Some(offset));
        assert_eq!(envelope.payloads(), [Bytes::from_static(payload)]);
        assert!(receiver.try_recv().is_err(), "delivered twice");
    }
    assert!(!handle.state.held.is_busy());
    assert!(handle.state.proposals.is_idle());
    nothing(&mut receiver).await;
}

/// Propose one record `payload`, on `engine`'s next offset.
fn propose_one(
    broker: &Broker,
    handle: &StreamHandle,
    engine: &Arc<Engine>,
    payload: Bytes,
) -> crate::ProposedPublish<&'static str> {
    let engine = Arc::clone(engine);
    broker
        .propose_publish(handle, vec![payload], Duration::MAX, move |_| {
            engine.propose(1)
        })
        .expect("handed over")
}

/// `count` subscribers, each with its guard.
async fn subscribers(
    broker: &Broker,
    count: usize,
) -> (Vec<SubscriptionReceiver>, Vec<crate::SubscriptionGuard>) {
    let mut receivers = Vec::new();
    let mut guards = Vec::new();
    for _ in 0..count {
        let (receiver, guard) = subscriber(broker).await;
        receivers.push(receiver);
        guards.push(guard);
    }
    (receivers, guards)
}

/// Wait until `done` holds, or fail.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never: {what}");
}

/// **A publisher is answered before its batch is fanned out, however many
/// subscribers there are, batch after batch.** Answered after, its ack
/// would wait on one queue per subscriber. The batch has already left the
/// order, so the next one need not wait on the fanout either, and the hold
/// stays busy until the fanout is done, so a pass over the log cannot read
/// in under it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_answer_does_not_wait_for_the_fanout() {
    const SUBSCRIBERS: usize = 1000;
    const BATCHES: usize = 5;
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receivers, _guards) = subscribers(&broker, SUBSCRIBERS).await;
    let engine = Arc::new(Engine::default());
    for at in 0..BATCHES {
        let proposed = propose_one(&broker, &handle, &engine, Bytes::from(at.to_string()));
        engine.commit(at, Ok(()));
        let mut at_answer = None;
        proposed
            .complete_then(|outcome| {
                outcome.expect("committed");
                let queued: usize = receivers.iter().map(|r| r.receiver.len()).sum();
                at_answer = Some((
                    queued,
                    handle.state.proposals.is_idle(),
                    handle.state.held.is_busy(),
                ));
            })
            .await;
        assert_eq!(
            at_answer,
            Some((at * SUBSCRIBERS, true, true)),
            "(batches queued for subscribers, order empty, hold busy) at answer {at}"
        );
        assert!(!handle.state.held.is_busy());
    }
    for receiver in &mut receivers {
        for at in 0..BATCHES {
            let envelope = receiver.try_recv().expect("delivered");
            assert_eq!(envelope.base_offset(), Some(at as u64));
        }
    }
}

/// **Batches published at once reach every subscriber in offset order,
/// each once, and a subscriber that joins while they go out sees a run with
/// no gap and no repeat, from where it joined to the end.** Commits arrive
/// in bursts in reverse, so releases run on publishers' tasks, hand over to
/// tasks, and overlap fanouts of more subscribers than one offer run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_batches_go_out_in_order_to_every_subscriber() {
    const BATCHES: usize = 200;
    const SUBSCRIBERS: usize = 100;
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let broker = Arc::new(broker);
    let (mut receivers, _guards) = subscribers(&broker, SUBSCRIBERS).await;
    let engine = Arc::new(Engine::default());
    let mut publishes = Vec::new();
    for at in 0..BATCHES {
        let proposed = propose_one(&broker, &handle, &engine, Bytes::from(at.to_string()));
        publishes.push(tokio::spawn(proposed.complete_then(|outcome| {
            outcome.expect("committed");
        })));
    }
    let joining = {
        let broker = Arc::clone(&broker);
        tokio::spawn(async move {
            let mut joined = Vec::new();
            for _ in 0..20 {
                let resumed = broker
                    .subscribe_from("t1", "ns", "raft", 0, crate::StartPosition::Latest)
                    .await
                    .expect("subscribe");
                joined.push(resumed);
                tokio::task::yield_now().await;
            }
            joined
        })
    };
    for burst in (0..BATCHES).collect::<Vec<_>>().chunks(25).rev() {
        for &at in burst.iter().rev() {
            engine.commit(at, Ok(()));
        }
        tokio::task::yield_now().await;
    }
    for publish in publishes {
        publish.await.expect("joined");
    }
    // A release handed to a task may still be going.
    until("the release ended", || !handle.state.held.is_busy()).await;
    for receiver in &mut receivers {
        for at in 0..BATCHES {
            let envelope = next(receiver).await;
            assert_eq!(envelope.base_offset(), Some(at as u64));
            assert_eq!(envelope.payloads(), [Bytes::from(at.to_string())]);
        }
        assert!(receiver.try_recv().is_err(), "delivered twice");
    }
    for resumed in joining.await.expect("joined") {
        assert!(resumed.history.is_none());
        let mut seen: Vec<u64> = resumed.backlog.iter().map(|record| record.offset).collect();
        let first = seen.first().copied().unwrap_or(resumed.backlog_start);
        let (mut receiver, _guard) = resumed.subscription.into_parts();
        while let Ok(envelope) = receiver.try_recv() {
            seen.push(envelope.base_offset().expect("offset"));
        }
        let run: Vec<u64> = (first..BATCHES as u64).collect();
        assert_eq!(
            seen, run,
            "a gap or a repeat for a reader that joined at {first}"
        );
    }
}

/// **Batches committed out of order reach slow subscribers in offset
/// order.** Under `Block` every subscriber gets every batch; under
/// `DropNew` a slow one may lose some but never sees a later batch before
/// an earlier one. Answered before the fanout, a batch whose publisher
/// released it on its own task could otherwise pass one a full subscriber
/// still holds up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_subscribers_get_interleaved_batches_in_offset_order() {
    const BATCHES: usize = 120;
    for policy in [crate::SubQueuePolicy::Block, crate::SubQueuePolicy::DropNew] {
        let configured = Broker::new(EphemeralCache::new().into())
            .with_topic_capacity(2)
            .expect("capacity")
            .with_subscriber_queue_policy(policy);
        let (broker, handle, _) = broker_on(configured, ReadBound::Unbounded).await;
        let (receivers, _guards) = subscribers(&broker, 8).await;
        // Half the subscribers read slowly, so their queues stay full and
        // the fanouts of later batches meet them mid-wait.
        let readers: Vec<_> = receivers
            .into_iter()
            .enumerate()
            .map(|(at, mut receiver)| {
                tokio::spawn(async move {
                    let mut seen = Vec::new();
                    while let Ok(Some(envelope)) =
                        tokio::time::timeout(Duration::from_millis(500), receiver.recv()).await
                    {
                        seen.push(envelope.base_offset().expect("offset"));
                        if at % 2 == 0 {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                    }
                    seen
                })
            })
            .collect();
        let engine = Arc::new(Engine::default());
        let publishes: Vec<_> = (0..BATCHES)
            .map(|at| {
                let proposed = propose_one(&broker, &handle, &engine, Bytes::from(at.to_string()));
                tokio::spawn(proposed.complete_then(|outcome| {
                    outcome.expect("committed");
                }))
            })
            .collect();
        // Commits land in reversed bursts, so publishers hear back out of
        // order and several releases could be wanted at once.
        for burst in (0..BATCHES).collect::<Vec<_>>().chunks(10) {
            for &at in burst.iter().rev() {
                engine.commit(at, Ok(()));
            }
            tokio::task::yield_now().await;
        }
        for publish in publishes {
            publish.await.expect("joined");
        }
        for (at, reader) in readers.into_iter().enumerate() {
            let seen = reader.await.expect("reader");
            assert!(
                seen.windows(2).all(|pair| pair[0] < pair[1]),
                "{policy:?} subscriber {at} saw batches out of order: {seen:?}"
            );
            if policy == crate::SubQueuePolicy::Block {
                let all: Vec<u64> = (0..BATCHES as u64).collect();
                assert_eq!(seen, all, "{policy:?} subscriber {at} missed a batch");
            }
        }
        until("the release ended", || !handle.state.held.is_busy()).await;
    }
}

/// **A release on a publisher's task hands what is left to a task once it
/// has made its passes.** Left there, a publisher's task under steady load
/// would release every batch behind its own and keep its publish permits.
#[tokio::test]
async fn an_inline_release_hands_over_after_its_passes() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    handle
        .state
        .inline_passes
        .store(1, std::sync::atomic::Ordering::Relaxed);
    handle.state.stall_release.set(true);
    let first = propose_one(&broker, &handle, &engine, Bytes::from_static(b"a"));
    let first = tokio::spawn(first.complete_then(|outcome| {
        outcome.expect("committed");
    }));
    engine.commit(0, Ok(()));
    until("the first release is held", || {
        handle.state.stall_release.holds()
    })
    .await;
    // Pushed while the first pass runs, so a second pass has work.
    let second = propose_one(&broker, &handle, &engine, Bytes::from_static(b"b"));
    let second = tokio::spawn(second.complete_then(|outcome| {
        outcome.expect("committed");
    }));
    engine.commit(1, Ok(()));
    second.await.expect("answered without releasing");
    assert_eq!(
        handle
            .state
            .release_handoffs
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    handle.state.stall_release.set(false);
    first.await.expect("released");
    assert_eq!(
        handle
            .state
            .release_handoffs
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(1));
    until("the handed-over release ended", || {
        !handle.state.held.is_busy()
    })
    .await;
    nothing(&mut receiver).await;
}

/// **Once the hold is full, the next batch waits with its turn, so the
/// batches behind it wait, and the engine is handed no more once they
/// have waited too long.** By count and by bytes. Answered and settled
/// on joining the hold, publishers would otherwise pile batches into a
/// hold a slow release cannot drain.
#[tokio::test]
async fn a_full_hold_holds_back_its_publishers() {
    for (batches, bytes) in [(2, usize::MAX), (usize::MAX, 2)] {
        let (broker, handle, _) = broker(ReadBound::Unbounded).await;
        let (mut receiver, _guard) = subscriber(&broker).await;
        let engine = Arc::new(Engine::default());
        handle.state.held.set_limits(batches, bytes);
        handle.state.stall_release.set(true);
        let mut publishes = Vec::new();
        for at in 0..4 {
            let proposed = propose_one(&broker, &handle, &engine, Bytes::from(at.to_string()));
            publishes.push(tokio::spawn(proposed.complete_then(|outcome| {
                outcome.expect("committed");
            })));
            engine.commit(at, Ok(()));
        }
        until("the first release is held", || {
            handle.state.stall_release.holds()
        })
        .await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        // The first is releasing, the second joined the hold, the rest wait.
        assert!(publishes[1].is_finished(), "the second never joined");
        assert!(!publishes[2].is_finished(), "answered past a full hold");
        assert!(!publishes[3].is_finished(), "answered past a full hold");
        assert_eq!(handle.state.held.occupancy(), (2, 2));
        let refused = broker.propose_publish(
            &handle,
            vec![Bytes::from_static(b"x")],
            Duration::from_millis(100),
            |_| engine.propose(1),
        );
        assert!(
            matches!(refused, Err(BrokerError::ProposalsStalled { .. })),
            "handed over behind batches waiting for room: {:?}",
            refused.err()
        );

        handle.state.stall_release.set(false);
        for publish in publishes {
            publish.await.expect("answered");
        }
        for at in 0..4 {
            assert_eq!(next(&mut receiver).await.base_offset(), Some(at));
        }
        until("the hold emptied", || {
            handle.state.held.occupancy() == (0, 0)
        })
        .await;
    }
}

/// **Nothing is delivered before the engine says it is committed, and a
/// batch the engine cannot vouch for is never delivered and holds up
/// nothing behind it.** A write a later leader cut ends in such an error.
#[tokio::test]
async fn only_what_the_engine_committed_is_delivered() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let mut publishes = Vec::new();
    for payload in [b"lost".as_slice(), b"kept"] {
        let engine = Arc::clone(&engine);
        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(payload)],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over");
        publishes.push(tokio::spawn(proposed.complete()));
    }
    nothing(&mut receiver).await;

    engine.commit(1, Ok(()));
    nothing(&mut receiver).await;
    engine.commit(0, Err("a newer leader's entry took the offset"));

    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(1));
    assert_eq!(envelope.payloads(), [Bytes::from_static(b"kept")]);
    nothing(&mut receiver).await;
    let mut outcomes = Vec::new();
    for publish in publishes {
        outcomes.push(publish.await.expect("joined"));
    }
    assert!(outcomes[0].is_err());
    assert_eq!(outcomes[1].as_ref().expect("kept").offsets, Some((1, 1)));
}

/// **The publisher's bytes are what every subscriber gets, encoded once.**
/// One envelope is shared, its records are the very `Bytes` handed in, and
/// each frame shape (with and without event offsets) is encoded once however
/// many subscribers ask for it.
#[tokio::test]
async fn every_subscriber_shares_one_envelope_of_the_publishers_bytes() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let mut receivers = Vec::new();
    let mut guards = Vec::new();
    for _ in 0..3 {
        let (receiver, guard) = subscriber(&broker).await;
        receivers.push(receiver);
        guards.push(guard);
    }
    let engine = Arc::new(Engine::default());
    let payload = Bytes::from(vec![7u8; 64]);
    let proposed = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(&handle, vec![payload.clone()], Duration::MAX, move |_| {
                engine.propose(1)
            })
            .expect("handed over")
    };
    let publish = tokio::spawn(proposed.complete());
    engine.commit(0, Ok(()));
    publish.await.expect("joined").expect("committed");

    let mut envelopes = Vec::new();
    for receiver in &mut receivers {
        envelopes.push(next(receiver).await);
    }
    let frame = envelopes[0]
        .shared_event_frame_with_offsets()
        .expect("encoded");
    let plain = envelopes[1].shared_event_frame().expect("encoded");
    assert_ne!(plain, frame, "the two shapes are different frames");
    for envelope in &envelopes {
        assert!(envelope.same_batch(&envelopes[0]));
        assert_eq!(envelope.payloads()[0].as_ptr(), payload.as_ptr());
        let again = envelope.shared_event_frame_with_offsets().expect("encoded");
        assert_eq!(again.as_ptr(), frame.as_ptr());
        let again = envelope.shared_event_frame().expect("encoded");
        assert_eq!(again.as_ptr(), plain.as_ptr());
    }
    // One frame with event offsets, one without, however many subscribers
    // of each.
    assert_eq!(envelopes[0].encodes(), 2);
}

/// **On a shard bounded at every level a `Leader` stream's readers stop at
/// the bound too.** Left unbounded, a batch could go out as soon as the
/// engine reported it while this member's applied index trailed it.
#[tokio::test]
async fn a_leader_stream_bounded_at_every_level_waits_for_the_bound() {
    let (broker, handle, bound) = broker(ReadBound::Committed(0)).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let proposed = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"a")],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over")
    };
    let publish = tokio::spawn(proposed.complete());
    engine.commit(0, Ok(()));
    publish.await.expect("joined").expect("committed");
    nothing(&mut receiver).await;

    *bound.0.lock() = ReadBound::Committed(1);
    handle.release_committed();
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
}

/// **A batch whose publisher was answered with a timeout still goes out if
/// it commits, before the batch handed over after it.** Given up at the
/// timeout, the later batch would reach subscribers and the earlier one,
/// committed at a lower offset, never would.
#[tokio::test]
async fn a_batch_that_commits_after_its_publisher_timed_out_goes_out_first() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let publish = |payload: &'static [u8]| {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(payload)],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over")
    };
    let slow = publish(b"slow").answer_within(Duration::from_millis(50), || "timed out");
    let slow = tokio::spawn(slow.complete());
    let next_one = tokio::spawn(publish(b"next").complete());
    engine.commit(1, Ok(()));
    assert!(matches!(slow.await.expect("joined"), Err("timed out")));
    nothing(&mut receiver).await;

    engine.commit(0, Ok(()));
    for (offset, payload) in [(0, b"slow".as_slice()), (1, b"next")] {
        let envelope = next(&mut receiver).await;
        assert_eq!(envelope.base_offset(), Some(offset));
        assert_eq!(envelope.payloads(), [Bytes::copy_from_slice(payload)]);
    }
    let next_one = next_one.await.expect("joined").expect("committed");
    assert_eq!(next_one.offsets, Some((1, 1)));
}

/// **A batch the engine gave up on restarts the replay ring in its place.**
/// Its records may have committed after all; a ring that went on past them
/// would serve a resuming reader the records around the hole and never the
/// ones in it, where the log has them.
#[tokio::test]
async fn a_batch_given_up_on_restarts_the_ring_above_it() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    for payload in [b"a".as_slice(), b"lost", b"b"] {
        let engine = Arc::clone(&engine);
        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::copy_from_slice(payload)],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over");
        drop(proposed);
    }
    engine.commit(0, Ok(()));
    engine.commit(1, Err("this broker stopped leading the shard"));
    engine.commit(2, Ok(()));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(2));
    assert_eq!(handle.state.oldest_seq(), 2);
}

/// **A conditional publish stored as a blank keeps the replay ring.** Its
/// outcome is known, so unlike a batch given up on it is no reason to send
/// readers to the log, and the next record reports the blank as skipped.
#[tokio::test]
async fn a_refused_conditional_publish_keeps_the_ring() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let first = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"a")],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over")
    };
    let (told, tail) = oneshot::channel();
    let refused = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish_at(
                &handle,
                vec![Bytes::from_static(b"if")],
                crate::Attribution::default(),
                0,
                Duration::MAX,
                move |tail| {
                    let _ = told.send(tail);
                    "offset mismatch"
                },
                move |_| engine.propose(1),
            )
            .expect("handed over")
    };
    let first = tokio::spawn(first.complete());
    let refused = tokio::spawn(refused.complete());
    engine.commit(0, Ok(()));
    engine.commit(1, Ok(()));
    first.await.expect("joined").expect("committed");
    assert_eq!(
        refused.await.expect("joined").err(),
        Some("offset mismatch")
    );
    assert_eq!(tail.await, Ok(2));
    let last = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"b")],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over")
    };
    let last = tokio::spawn(last.complete());
    engine.commit(2, Ok(()));
    last.await.expect("joined").expect("committed");
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(2));
    assert_eq!(
        envelope.skipped_before(),
        1,
        "the blank is a skip, not a drop"
    );
    assert_eq!(
        handle.state.oldest_seq(),
        0,
        "the ring still holds offset 0"
    );
}

/// **A conditional publish stored as a blank that took no offset holds and
/// moves nothing.** Past the offset-rule marker a blank takes none, so the
/// engine answers it starting where it ends. Read as `end` less its record
/// count, it would start at the expected offset and go out as a record.
#[tokio::test]
async fn a_blank_that_took_no_offset_holds_and_moves_nothing() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let publish = |payload: &'static [u8]| {
        let engine = Arc::clone(&engine);
        let proposed = broker.propose_publish(
            &handle,
            vec![Bytes::from_static(payload)],
            Duration::MAX,
            move |_| engine.propose(1),
        );
        tokio::spawn(proposed.expect("handed over").complete())
    };
    let first = publish(b"a");
    engine.commit(0, Ok(()));
    assert_eq!(
        first.await.expect("joined").expect("committed").offsets,
        Some((0, 0))
    );
    let (told, tail) = oneshot::channel();
    let blank = broker
        .propose_publish_at(
            &handle,
            vec![Bytes::from_static(b"stale")],
            crate::Attribution::default(),
            0,
            Duration::MAX,
            move |tail| {
                let _ = told.send(tail);
                "offset mismatch"
            },
            |_| async {
                Ok(ProposalCommitted {
                    first: 1,
                    end: 1,
                    skipped_before: 0,
                })
            },
        )
        .expect("handed over");
    assert_eq!(blank.complete().await.err(), Some("offset mismatch"));
    assert_eq!(tail.await, Ok(1));
    let last = publish(b"b");
    engine.commit(1, Ok(()));
    assert_eq!(
        last.await.expect("joined").expect("committed").offsets,
        Some((1, 1))
    );
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(1));
    assert_eq!(envelope.payloads(), [Bytes::from_static(b"b")]);
    assert_eq!(envelope.skipped_before(), 0, "the blank took no offset");
}

/// **A conditional publish the engine refused before appending it keeps the
/// replay ring and takes no offset.** Nothing of it can commit, so unlike a
/// batch given up on it is no reason to send readers to the log, and the
/// next record follows the last one with nothing skipped. Held as a gap,
/// every refusal among writers racing for one tail would empty the ring.
#[tokio::test]
async fn a_conditional_publish_refused_before_its_append_keeps_the_ring() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let one = |payload: &'static [u8]| {
        let engine = Arc::clone(&engine);
        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(payload)],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over");
        tokio::spawn(proposed.complete())
    };
    let first = one(b"a");
    engine.commit(0, Ok(()));
    first.await.expect("joined").expect("committed");
    let refused = broker
        .propose_publish_at(
            &handle,
            vec![Bytes::from_static(b"if")],
            crate::Attribution::default(),
            0,
            Duration::MAX,
            |_| "blanked",
            |_| async { Err::<ProposalCommitted, _>(ProposalFailed::refused("offset mismatch")) },
        )
        .expect("handed over");
    assert_eq!(refused.complete().await.err(), Some("offset mismatch"));
    let last = one(b"b");
    engine.commit(1, Ok(()));
    last.await.expect("joined").expect("committed");
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(1));
    assert_eq!(envelope.skipped_before(), 0, "the refusal took no offset");
    assert_eq!(
        handle.state.oldest_seq(),
        0,
        "the ring still holds offset 0"
    );
}

/// **Until the fleet takes batch entries, a conditional publish or an
/// idempotent batch of several records is refused before it is handed
/// over**, with nothing written: an entry per record could commit only
/// some of them. A batch of one is not held back.
#[tokio::test]
async fn several_records_that_must_land_whole_wait_for_batch_entries() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    broker.allow_raft_batch_entries_when(|| false);
    let two = vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")];
    let proposed = AtomicBool::new(false);
    let never = || {
        proposed.store(true, Ordering::Relaxed);
        async { Err::<ProposalCommitted, _>(ProposalFailed::refused("never proposed")) }
    };
    let conditional = broker.propose_publish_at(
        &handle,
        two.clone(),
        crate::Attribution::default(),
        0,
        Duration::MAX,
        |_| "mismatch",
        |_| never(),
    );
    assert!(
        matches!(
            &conditional,
            Err(BrokerError::NotOnEngineStream { what }) if what.contains("raft_batch_entries")
        ),
        "{:?}",
        conditional.err()
    );
    let turn = broker.producer_turn(&handle, 7).await;
    let idempotent = broker.propose_idempotent(
        &handle,
        turn,
        0,
        two,
        crate::Attribution::default(),
        crate::SequenceReuse::Refuse,
        Duration::MAX,
        |_, _, _| never(),
    );
    assert!(
        matches!(
            &idempotent,
            Err(BrokerError::NotOnEngineStream { what }) if what.contains("raft_batch_entries")
        ),
        "{:?}",
        idempotent.err()
    );
    // One record passes the gate: this stream has no log, which is what
    // refuses it next.
    let turn = broker.producer_turn(&handle, 7).await;
    let one = broker.propose_idempotent(
        &handle,
        turn,
        0,
        vec![Bytes::from_static(b"a")],
        crate::Attribution::default(),
        crate::SequenceReuse::Refuse,
        Duration::MAX,
        |_, _, _| never(),
    );
    assert!(
        matches!(one, Err(BrokerError::Storage(_))),
        "{:?}",
        one.err()
    );
    assert!(!proposed.load(Ordering::Relaxed), "nothing was proposed");
}

/// **A refused conditional publish releases every offset its blank took,
/// in its turn.** The engine here reports three, so the stream's sequence
/// moves past all of them while the ring stays. Moved past only one, the
/// stream would expect the next record two offsets too low.
#[tokio::test]
async fn a_refused_conditional_batch_releases_every_offset() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    broker.allow_raft_batch_entries_when(|| true);
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let first = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"a")],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over")
    };
    let first = tokio::spawn(first.complete());
    engine.commit(0, Ok(()));
    first.await.expect("joined").expect("committed");
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
    let next_seq = || handle.state.log_state.lock().next_seq;
    assert_eq!(next_seq(), 1);

    let refused = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish_at(
                &handle,
                vec![Bytes::from_static(b"x"); 3],
                crate::Attribution::default(),
                0,
                Duration::MAX,
                |_| "offset mismatch",
                move |_| engine.propose(3),
            )
            .expect("handed over")
    };
    let refused = tokio::spawn(refused.complete());
    engine.commit(1, Ok(()));
    assert_eq!(
        refused.await.expect("joined").err(),
        Some("offset mismatch")
    );
    // The release runs on its own task and moves the sequence in one step.
    tokio::time::timeout(Duration::from_secs(5), async {
        while next_seq() == 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the blank released");
    assert_eq!(next_seq(), 4, "every offset of the blanked batch");
    assert_eq!(handle.state.oldest_seq(), 0, "the ring stays");

    let last = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"b")],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over")
    };
    let last = tokio::spawn(last.complete());
    engine.commit(2, Ok(()));
    last.await.expect("joined").expect("committed");
    assert_eq!(next(&mut receiver).await.base_offset(), Some(4));
    assert_eq!(next_seq(), 5);
    assert_eq!(handle.state.oldest_seq(), 0);
}

/// **A reader resuming right after a batch the engine gave up on starts
/// above it.** The ring is empty then, so the reader joins live at the
/// stream's sequence. Left at the batch before, it would read history only
/// up to there and get the given-up batch, if it committed, as a drop.
#[tokio::test]
async fn a_reader_resuming_after_a_batch_given_up_on_starts_above_it() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    for payload in [b"a".as_slice(), b"lost"] {
        let engine = Arc::clone(&engine);
        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::copy_from_slice(payload)],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over");
        drop(proposed);
    }
    engine.commit(0, Ok(()));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
    engine.commit(1, Err("this broker stopped leading the shard"));
    tokio::time::timeout(Duration::from_secs(5), async {
        while handle.tail_seq() != 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the sequence moves past the batch given up on");
    assert_eq!(handle.state.oldest_seq(), 2, "the ring restarts above it");
}

/// **An engine that settles nothing is handed no more batches.** A leader
/// cut off from its majority is not deposed and commits nothing; every
/// batch handed to it waits with its payload in memory. Taking them
/// without limit grows until the partition heals.
#[tokio::test]
async fn an_engine_that_settles_nothing_is_handed_no_more_batches() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let engine = Arc::new(Engine::default());
    let stalled_after = Duration::from_secs(2);
    let propose = |payload: &'static [u8]| {
        let engine = Arc::clone(&engine);
        broker.propose_publish(
            &handle,
            vec![Bytes::from_static(payload)],
            stalled_after,
            move |_| engine.propose(1),
        )
    };
    let first = propose(b"a").expect("handed over");
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let second = propose(b"b").expect("the oldest is still within its time");
    tokio::time::sleep(Duration::from_millis(1200)).await;
    match propose(b"c") {
        Err(BrokerError::ProposalsStalled { waited }) => assert!(waited > stalled_after),
        other => panic!("handed a stalled engine another batch: {:?}", other.err()),
    }
    assert_eq!(engine.pending.lock().len(), 2, "the engine was not asked");

    // The oldest settles; the next oldest is still within its time.
    engine.commit(0, Ok(()));
    first.complete().await.expect("committed");
    let third = propose(b"c").expect("handed over once the oldest settled");
    engine.commit(1, Ok(()));
    engine.commit(2, Ok(()));
    second.complete().await.expect("committed");
    third.complete().await.expect("committed");
}

/// **Offsets an engine used for entries holding no record reach subscribers
/// as skipped.** A Raft leader's first entry of a term is blank; reported
/// as nothing, the jump past it reads as a dropped record.
#[tokio::test]
async fn offsets_holding_no_record_are_reported_skipped() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let proposed = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"a")],
                Duration::MAX,
                move |_| engine.propose_after(2, 1),
            )
            .expect("handed over")
    };
    let publish = tokio::spawn(proposed.complete());
    engine.commit(0, Ok(()));
    publish.await.expect("joined").expect("committed");
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(2));
    assert_eq!(envelope.skipped_before(), 2);
}

/// **Live delivery reports both a leader-change start run and an engine skip
/// right before the first publish (#2869).** `generation_start_run` holds
/// offset 391 and the engine reports offset 392 skipped on the batch at 393;
/// live delivery must report `skipped_before == 2`, matching a log re-read.
#[tokio::test]
async fn live_delivery_combines_generation_start_run_with_engine_skip() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    handle.state.set_generation_start_run(392, 1);
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    *engine.next.lock() = 392;
    let proposed = {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"after-leader-change")],
                Duration::MAX,
                move |_| engine.propose_after(1, 1),
            )
            .expect("handed over")
    };
    let publish = tokio::spawn(proposed.complete());
    engine.commit(0, Ok(()));
    publish.await.expect("joined").expect("committed");
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(393));
    assert_eq!(envelope.skipped_before(), 2);
}

/// **A shard bounded at every level shows nothing until its engine states a
/// bound.** Read as unbounded, a stream routed before the engine's bounds
/// were installed would serve what no majority holds.
#[tokio::test]
async fn a_shard_bounded_at_every_level_with_no_bounds_shows_nothing() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "ns")
        .await
        .expect("namespace");
    broker
        .register_stream("t1", "ns", "raft", StreamMetadata::default())
        .await
        .expect("stream");
    let handle = broker
        .resolve_stream_handle("t1", "ns", "raft", 0)
        .await
        .expect("handle");
    assert_eq!(handle.read_bound(), ReadBound::Unbounded);
    handle.bound_every_level();
    assert_eq!(handle.read_bound(), ReadBound::Refused);
}

/// **A batch answered where it was written is not delivered until the
/// engine commits it, and is never delivered if the engine gives up on
/// it.** The answer is the publisher's alone. Joined to the hold at the
/// answer, subscribers would get records the engine has not committed.
#[tokio::test]
async fn a_batch_answered_where_it_was_written_is_delivered_only_at_its_commit() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let publish = |payload: &'static [u8]| {
        let engine = Arc::clone(&engine);
        let (written, answer) = oneshot::channel();
        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(payload), Bytes::from_static(payload)],
                Duration::MAX,
                move |_| engine.propose(2),
            )
            .expect("handed over");
        (written, tokio::spawn(proposed.answer_at(answer).complete()))
    };
    let (kept, first) = publish(b"kept");
    let (lost, second) = publish(b"lost");
    let (unsent, third) = publish(b"late");

    // Answered out of order: each answer is its own publisher's.
    lost.send(4).expect("waiting");
    let second = second.await.expect("joined").expect("answered");
    assert_eq!(second.offsets, Some((2, 3)));
    kept.send(2).expect("waiting");
    let first = first.await.expect("joined").expect("answered");
    assert_eq!(first.offsets, Some((0, 1)));
    nothing(&mut receiver).await;

    // A sender dropped unsent leaves the answer at the commit.
    drop(unsent);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!third.is_finished(), "answered with nothing said");

    engine.commit(1, Err("deposed"));
    engine.commit(2, Ok(()));
    nothing(&mut receiver).await;
    engine.commit(0, Ok(()));
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(0));
    assert_eq!(envelope.payloads().len(), 2);
    let envelope = next(&mut receiver).await;
    assert_eq!(envelope.base_offset(), Some(4));
    let third = third.await.expect("joined").expect("committed");
    assert_eq!(third.offsets, Some((4, 5)));
    nothing(&mut receiver).await;
}

/// A publisher answered as soon as its batch is written, on an engine that
/// commits when the test says so.
fn publish_written(
    broker: &Broker,
    handle: &StreamHandle,
    engine: &Arc<Engine>,
    stalled_after: Duration,
) -> tokio::task::JoinHandle<Result<crate::PublishOutcome, &'static str>> {
    let engine = Arc::clone(engine);
    let (written, answer) = oneshot::channel();
    let end = *engine.next.lock() + 1;
    let proposed = broker
        .propose_publish(
            handle,
            vec![Bytes::from_static(b"p")],
            stalled_after,
            move |_| engine.propose(1),
        )
        .expect("handed over");
    written.send(end).expect("held");
    tokio::spawn(proposed.answer_at(answer).complete())
}

/// **A publisher answered before its commit is held to the engine's pace
/// once the stream has `ANSWERED_AHEAD` batches waiting for theirs.** It
/// waits for its own commit and is then answered. Answered at once every
/// time, it comes back faster than slow followers commit, and the waiting
/// batches grow until the next publish is refused.
#[tokio::test]
async fn a_publisher_answered_early_waits_once_enough_batches_are_uncommitted() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let engine = Arc::new(Engine::default());
    let publish = || publish_written(&broker, &handle, &engine, Duration::MAX);
    for at in 0..crate::ANSWERED_AHEAD as u64 {
        let answered = tokio::time::timeout(Duration::from_secs(5), publish()).await;
        let outcome = answered.expect("answered where it was written");
        let outcome = outcome.expect("joined").expect("answered");
        assert_eq!(outcome.offsets, Some((at, at)));
    }
    let over = publish();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!over.is_finished(), "answered past the bound");
    assert_eq!(engine.pending.lock().len(), crate::ANSWERED_AHEAD + 1);

    for which in 0..=crate::ANSWERED_AHEAD {
        engine.commit(which, Ok(()));
    }
    let outcome = over.await.expect("joined").expect("committed, not refused");
    let at = crate::ANSWERED_AHEAD as u64;
    assert_eq!(outcome.offsets, Some((at, at)));
    // Settled, so the next is answered early again.
    let next = tokio::time::timeout(Duration::from_secs(5), publish()).await;
    let next = next.expect("answered where it was written");
    next.expect("joined").expect("answered");
}

/// **A publisher answered before its commit waits for it once the oldest
/// uncommitted batch has waited a quarter of the time after which
/// hand-overs are refused.** Followers too slow for even a few batches are
/// then met with a slower publisher, not with a refusal.
#[tokio::test]
async fn a_publisher_answered_early_waits_once_the_oldest_batch_is_late() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let engine = Arc::new(Engine::default());
    let stalled_after = Duration::from_secs(2);
    let publish = || publish_written(&broker, &handle, &engine, stalled_after);
    let first = publish().await.expect("joined").expect("answered");
    assert_eq!(first.offsets, Some((0, 0)));
    tokio::time::sleep(Duration::from_millis(600)).await;
    let late = publish();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!late.is_finished(), "answered behind a late batch");

    engine.commit(0, Ok(()));
    engine.commit(1, Ok(()));
    let late = late.await.expect("joined").expect("committed, not refused");
    assert_eq!(late.offsets, Some((1, 1)));
}

/// **`complete_then` answers at the write and then finishes the batch
/// itself.** The publisher hears before the commit, and the same future
/// runs to the commit and the delivery, so no task is spawned to finish it.
#[tokio::test]
async fn complete_then_answers_early_and_finishes_on_its_own_task() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let proposer = Arc::clone(&engine);
    let (written, answer) = oneshot::channel();
    let proposed = broker
        .propose_publish(
            &handle,
            vec![Bytes::from_static(b"p")],
            Duration::MAX,
            move |_| proposer.propose(1),
        )
        .expect("handed over");
    let (told, heard) = oneshot::channel();
    let finished = tokio::spawn(proposed.answer_at(answer).complete_then(move |outcome| {
        let _ = told.send(outcome);
    }));
    written.send(1).expect("waiting");
    let outcome = heard.await.expect("answered").expect("written");
    assert_eq!(outcome.offsets, Some((0, 0)));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !finished.is_finished(),
        "returned before the batch it answered was committed"
    );
    nothing(&mut receiver).await;
    engine.commit(0, Ok(()));
    finished.await.expect("finished");
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
}

/// **A batch the engine refused before writing any of it is answered at
/// once, behind an earlier batch answered on its write and never
/// committed.** It holds no offset, so its refusal says nothing about the
/// order. Answered only at its turn, its publisher waits out the timeout
/// and is told the outcome is unknown, where "not written" is known.
#[tokio::test]
async fn a_refusal_is_answered_at_once_behind_an_unsettled_batch() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let engine = Arc::new(Engine::default());
    let earlier = publish_written(&broker, &handle, &engine, Duration::MAX);
    let earlier = earlier
        .await
        .expect("joined")
        .expect("answered on its write");
    assert_eq!(earlier.offsets, Some((0, 0)));

    let started = tokio::time::Instant::now();
    let refused = broker
        .propose_publish(
            &handle,
            vec![Bytes::from_static(b"refused")],
            Duration::MAX,
            |_| async { Err::<ProposalCommitted, _>(ProposalFailed::refused("refused")) },
        )
        .expect("handed over")
        .answer_within(Duration::from_secs(2), || "timed out");
    let answer = refused.complete().await;
    let waited = started.elapsed();
    assert!(
        matches!(answer, Err("refused")),
        "told {answer:?} after {waited:?}"
    );
    assert!(waited < Duration::from_secs(1), "answered after {waited:?}");
}

/// A refused publish and its re-send behind a batch answered on its write,
/// then `earlier`'s outcome. Returns what subscribers got, in order.
async fn resend_behind_unsettled(earlier: Result<(), &'static str>) -> Vec<(u64, Bytes)> {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    publish_written(&broker, &handle, &engine, Duration::MAX)
        .await
        .expect("joined")
        .expect("answered on its write");
    let refused = broker
        .propose_publish(
            &handle,
            vec![Bytes::from_static(b"r")],
            Duration::MAX,
            |_| async { Err::<ProposalCommitted, _>(ProposalFailed::refused("refused")) },
        )
        .expect("handed over");
    let refused = tokio::time::timeout(Duration::from_secs(1), refused.complete()).await;
    assert!(matches!(refused, Ok(Err("refused"))), "{refused:?}");

    // The client, told nothing was written, sends it again.
    let proposer = Arc::clone(&engine);
    let resent = broker
        .propose_publish(
            &handle,
            vec![Bytes::from_static(b"r")],
            Duration::MAX,
            move |_| proposer.propose(1),
        )
        .expect("handed over");
    let resent = tokio::spawn(resent.complete());
    engine.commit(1, Ok(()));
    nothing(&mut receiver).await;
    assert!(!resent.is_finished(), "answered ahead of the earlier batch");

    engine.commit(0, earlier);
    let resent = resent.await.expect("joined").expect("committed");
    assert_eq!(resent.offsets, Some((1, 1)));
    let mut got = Vec::new();
    while let Ok(Some(envelope)) =
        tokio::time::timeout(Duration::from_millis(150), receiver.recv()).await
    {
        let first = envelope.base_offset().expect("offsets");
        for (at, payload) in envelope.payloads().iter().enumerate() {
            got.push((first + at as u64, payload.clone()));
        }
    }
    got
}

/// **The re-send of a refused publish lands once, after the earlier batch,
/// when that batch commits.**
#[tokio::test]
async fn a_resent_refusal_lands_once_after_an_earlier_batch_that_commits() {
    let got = resend_behind_unsettled(Ok(())).await;
    assert_eq!(
        got,
        [(0, Bytes::from_static(b"p")), (1, Bytes::from_static(b"r"))]
    );
}

/// **The re-send of a refused publish lands once when the earlier batch is
/// lost.** Nothing of the refused one is delivered, and the lost batch
/// never appears after it.
#[tokio::test]
async fn a_resent_refusal_lands_once_when_the_earlier_batch_is_lost() {
    let got = resend_behind_unsettled(Err("deposed")).await;
    assert_eq!(got, [(1, Bytes::from_static(b"r"))]);
}

/// **A failure the engine cannot say wrote nothing still waits for its
/// turn.** It may yet commit, so it is answered in order, as before.
#[tokio::test]
async fn an_unknown_failure_waits_behind_an_unsettled_batch() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let engine = Arc::new(Engine::default());
    publish_written(&broker, &handle, &engine, Duration::MAX)
        .await
        .expect("joined")
        .expect("answered on its write");
    let unknown = broker
        .propose_publish(
            &handle,
            vec![Bytes::from_static(b"u")],
            Duration::MAX,
            |_| async { Err::<ProposalCommitted, _>(ProposalFailed::unwritten("unknown")) },
        )
        .expect("handed over");
    let unknown = tokio::spawn(unknown.complete());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!unknown.is_finished(), "answered ahead of its turn");
    engine.commit(0, Ok(()));
    assert!(matches!(unknown.await.expect("joined"), Err("unknown")));
}

/// **`answer_within` answers an uncommitted batch when its timeout passes,
/// on one timer, and `without_deadline` arms none.** Forwarded, direct,
/// Kafka and MQTT publishes are bounded by the first; a caller that bounds
/// the answer itself, as a client's control stream does, uses the second.
#[tokio::test(start_paused = true)]
async fn answer_within_bounds_the_answer_on_one_timer_and_without_deadline_on_none() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let engine = Arc::new(Engine::default());
    let publish = |payload: &'static [u8]| {
        let engine = Arc::clone(&engine);
        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(payload)],
                Duration::MAX,
                move |_| engine.propose(1),
            )
            .expect("handed over")
    };
    let timeout = Duration::from_secs(5);

    let armed = crate::timer_probe::armed();
    let started = tokio::time::Instant::now();
    let bounded = publish(b"bounded").answer_within(timeout, || "timed out");
    assert!(matches!(bounded.complete().await, Err("timed out")));
    assert_eq!(started.elapsed(), timeout);
    assert_eq!(crate::timer_probe::armed() - armed, 1);

    let armed = crate::timer_probe::armed();
    let unbounded = publish(b"unbounded")
        .answer_within(timeout, || "timed out")
        .without_deadline();
    let waited = tokio::time::timeout(10 * timeout, unbounded.complete()).await;
    assert!(waited.is_err(), "answered with no commit: {waited:?}");
    assert_eq!(crate::timer_probe::armed() - armed, 0);
}

/// **`complete_then` under `answer_within` returns once the timeout
/// answers, and the batch is still delivered when it commits later.**
/// Waiting there for the commit would hold a direct publish to a leader
/// cut off from its followers for as long as the cut lasts.
#[tokio::test]
async fn complete_then_returns_at_its_timeout_and_delivers_on_a_late_commit() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let bounded = propose_one(&broker, &handle, &engine, Bytes::from_static(b"late"))
        .answer_within(Duration::from_millis(50), || "timed out");
    let mut answered = None;
    let returned = tokio::time::timeout(
        Duration::from_secs(5),
        bounded.complete_then(|outcome| answered = Some(outcome)),
    )
    .await;
    assert!(returned.is_ok(), "held past its timeout");
    assert!(matches!(answered, Some(Err("timed out"))));
    engine.commit(0, Ok(()));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
}

/// **A publisher dropped while its commit's state updates reach the view
/// still has its batch released, once, and the stream goes on.** The
/// finished batch is not run again, and its release is not lost with it:
/// a lost release leaves the hold busy, and nothing after it is delivered.
#[tokio::test]
async fn a_publisher_dropped_waiting_on_the_view_still_releases_its_batch() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());
    let proposer = Arc::clone(&engine);
    let ops: Arc<[crate::commit::StateOp]> = Arc::new([crate::commit::StateOp::Put {
        key: "k".to_owned(),
        value: Bytes::from_static(b"v"),
    }]);
    let proposed = broker
        .propose(
            &handle,
            vec![Bytes::from_static(b"first")],
            crate::Attribution::default(),
            None::<crate::broker::publish::Expected<&'static str>>,
            None,
            Some(crate::broker::publish::HeldCommit {
                ops,
                in_flight: handle.state.commits.begin(),
            }),
            Duration::MAX,
            move |_| proposer.propose(1),
        )
        .expect("handed over");
    // The release stalls before its append, so the view never applies.
    handle.stall_releases(true);
    let waiting = tokio::spawn(async move { proposed.complete().await.map(|_| ()) });
    engine.commit(0, Ok(()));
    until("the release is held", || handle.release_stalled()).await;
    waiting.abort();
    assert!(waiting.await.expect_err("dropped").is_cancelled());
    handle.stall_releases(false);
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));
    let second = propose_one(&broker, &handle, &engine, Bytes::from_static(b"second"));
    engine.commit(1, Ok(()));
    second.complete().await.expect("answered");
    assert_eq!(next(&mut receiver).await.base_offset(), Some(1));
    until("the hold is idle", || !handle.state.held.is_busy()).await;
}

/// **`complete_then_async` under `answer_at` and `answer_within` answers early
/// before commit, delivers inline when commit arrives within the deadline, and
/// returns at the deadline while handing a late commit to `Drop`.**
#[tokio::test]
async fn complete_then_async_bounds_early_ack_wait_and_delivers_inline() {
    let (broker, handle, _) = broker(ReadBound::Unbounded).await;
    let (mut receiver, _guard) = subscriber(&broker).await;
    let engine = Arc::new(Engine::default());

    // 1. Prompt commit: answered before commit, then delivered inline.
    let proposer = Arc::clone(&engine);
    let (written, answer) = oneshot::channel();
    let proposed = broker
        .propose_publish(
            &handle,
            vec![Bytes::from_static(b"prompt")],
            Duration::MAX,
            move |_| proposer.propose(1),
        )
        .expect("handed over")
        .answer_at(answer)
        .answer_within(Duration::from_secs(5), || "timed out");
    let (told, heard) = oneshot::channel();
    let finished = tokio::spawn(proposed.complete_then_async(move |outcome| async move {
        let _ = told.send(outcome);
    }));
    written.send(1).expect("waiting");
    let outcome = heard.await.expect("answered").expect("written");
    assert_eq!(outcome.offsets, Some((0, 0)));
    nothing(&mut receiver).await;
    engine.commit(0, Ok(()));
    finished.await.expect("finished");
    assert_eq!(next(&mut receiver).await.base_offset(), Some(0));

    // 2. Late commit: answered immediately on written, returns at deadline,
    //    and still delivers once the commit arrives later via `Drop`.
    let proposer = Arc::clone(&engine);
    let (written, answer) = oneshot::channel();
    let proposed = broker
        .propose_publish(
            &handle,
            vec![Bytes::from_static(b"late")],
            Duration::MAX,
            move |_| proposer.propose(1),
        )
        .expect("handed over")
        .answer_at(answer)
        .answer_within(Duration::from_millis(50), || "timed out");
    let (told, heard) = oneshot::channel();
    let finished = tokio::spawn(proposed.complete_then_async(move |outcome| async move {
        let _ = told.send(outcome);
    }));
    written.send(2).expect("waiting");
    let outcome = heard.await.expect("answered").expect("written");
    assert_eq!(outcome.offsets, Some((1, 1)));
    let returned = tokio::time::timeout(Duration::from_secs(5), finished).await;
    assert!(returned.is_ok(), "held past its deadline");
    returned.expect("joined").expect("finished cleanly");
    nothing(&mut receiver).await;
    engine.commit(1, Ok(()));
    assert_eq!(next(&mut receiver).await.base_offset(), Some(1));
}
