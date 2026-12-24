//! A publish cut off at each step: what it says, and what goes on without it.
//! The clock is paused, so a deadline comes as soon as nothing else can run.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use felix_wire::AckMode;
use felix_wire::routing::ShardRouting;
use tokio::sync::{Semaphore, mpsc};
use tokio::time::Instant;

use super::{fake_worker, test_publish_permit};
use crate::publish::admission::PublishAdmission;
use crate::publish::writer::{PublishRequest, PublishWorker};
use crate::publish::{
    AckOutcome, Cutoff, LearnWidth, OpenWorker, PublishSharding, Publisher, PublisherInner,
};
use crate::{answer, outcome_unknown};

/// A publisher over `inner` cut off in a second, and where late failures go.
fn cut_off(inner: PublisherInner) -> (Publisher, mpsc::UnboundedReceiver<anyhow::Error>) {
    let (late, heard) = mpsc::unbounded_channel();
    let cutoff = Cutoff::new(
        Instant::now() + Duration::from_secs(1),
        Arc::new(move |err| {
            let _ = late.send(err);
            Box::pin(async {})
        }),
    );
    let publisher = Publisher {
        cutoff: None,
        inner: Arc::new(inner),
    };
    (publisher.cut_off_by(Some(cutoff)), heard)
}

async fn publish(publisher: &Publisher) -> AckOutcome {
    let payload = vec![0; 32];
    publisher
        .publish_reporting_owner("t", "ns", "orders", payload, AckMode::PerBatch)
        .await
}

/// The next late failure. The timeout ends a test nothing is reported to.
async fn reported(late: &mut mpsc::UnboundedReceiver<anyhow::Error>) -> anyhow::Error {
    let reported = tokio::time::timeout(Duration::from_secs(60), late.recv());
    reported.await.expect("nothing was reported").expect("open")
}

fn assert_nothing_sent(outcome: AckOutcome) {
    let err = outcome.expect_err("cut off");
    assert!(!outcome_unknown(&err), "{err:#}");
    assert!(format!("{err:#}").contains("nothing was sent"), "{err:#}");
}

/// A worker whose queue nobody reads, and the queue.
fn stuck_worker(depth: usize) -> (PublishWorker, mpsc::Receiver<PublishRequest>) {
    let (tx, rx) = mpsc::channel(depth);
    let worker = PublishWorker {
        tx,
        ..fake_worker()
    };
    (worker, rx)
}

/// An opener that waits for a permit from `gate`, then succeeds if `works`.
fn gated(gate: &Arc<Semaphore>, opens: &Arc<AtomicUsize>, works: bool) -> OpenWorker {
    let (gate, opens) = (Arc::clone(gate), Arc::clone(opens));
    Arc::new(move |_| {
        let (gate, opens) = (Arc::clone(&gate), Arc::clone(&opens));
        Box::pin(async move {
            opens.fetch_add(1, Ordering::SeqCst);
            gate.acquire().await?.forget();
            anyhow::ensure!(works, "the broker did not answer");
            Ok(fake_worker())
        })
    })
}

fn over_shard_streams(open: OpenWorker) -> PublisherInner {
    PublisherInner::with_shard_streams(Arc::new(vec![fake_worker()]), 4, open)
}

/// **The open goes on**, for a caller cut off and for one that went away.
#[tokio::test(start_paused = true)]
async fn an_open_outlives_the_publishes_waiting_for_it() {
    let (gate, opens) = (Arc::new(Semaphore::new(0)), Arc::default());
    let (publisher, _) = cut_off(over_shard_streams(gated(&gate, &opens, true)));
    let patient = publisher.clone().cut_off_by(None);
    let gone = tokio::time::timeout(Duration::from_millis(1), publish(&patient));
    gone.await.expect_err("still opening");
    assert_nothing_sent(publish(&publisher).await);
    assert_nothing_sent(publish(&publisher).await);
    gate.add_permits(1);
    publish(&patient).await.expect("opened");
    assert_eq!(opens.load(Ordering::SeqCst), 1);
}

/// **An open that fails after the cut is heard of**, and the next publish
/// starts another.
#[tokio::test(start_paused = true)]
async fn a_late_failure_to_open_is_reported() {
    let (gate, opens) = (Arc::new(Semaphore::new(0)), Arc::default());
    let (publisher, mut late) = cut_off(over_shard_streams(gated(&gate, &opens, false)));
    assert_nothing_sent(publish(&publisher).await);
    assert!(late.try_recv().is_err(), "nothing has failed yet");
    gate.add_permits(1);
    let err = reported(&mut late).await;
    assert!(format!("{err:#}").contains("did not answer"), "{err:#}");
    gate.add_permits(1);
    assert_nothing_sent(publish(&publisher).await);
    reported(&mut late).await;
    assert_eq!(opens.load(Ordering::SeqCst), 2);
}

/// **An open does not outlive `finish`.** Nothing would flush what its writer
/// took, so the writer is dropped, and later publishes are refused.
#[tokio::test(start_paused = true)]
async fn an_open_left_running_is_dropped_by_finish() {
    let gate = Arc::new(Semaphore::new(0));
    let (opened, mut queues) = mpsc::unbounded_channel();
    let open: OpenWorker = {
        let gate = Arc::clone(&gate);
        Arc::new(move |_| {
            let (gate, opened) = (Arc::clone(&gate), opened.clone());
            Box::pin(async move {
                gate.acquire().await?.forget();
                let (worker, queue) = stuck_worker(1);
                let _ = opened.send(queue);
                Ok(worker)
            })
        })
    };
    let (publisher, _late) = cut_off(over_shard_streams(open));
    assert_nothing_sent(publish(&publisher).await);
    let patient = publisher.clone().cut_off_by(None);
    // One publish is still waiting for the open when the client is finished.
    let waiting = tokio::time::timeout(Duration::from_secs(60), publish(&patient));
    let (waiting, ()) = tokio::join!(waiting, async {
        tokio::task::yield_now().await;
        patient.finish().await.expect("finish");
        gate.add_permits(1);
    });
    assert_nothing_sent(waiting.expect("opened another"));
    let mut queue = queues.recv().await.expect("the open went on");
    let left = tokio::time::timeout(Duration::from_secs(60), queue.recv()).await;
    assert!(left.expect("the writer was kept").is_none());

    // Not acknowledged, so an accepted one would be lost without a word.
    let payload = vec![0; 32];
    let sent = patient.publish("t", "ns", "orders", payload, AckMode::None);
    sent.await.expect_err("the client is finished");
}

/// **The width question goes on**, so an answer slower than the deadline is
/// asked for once.
#[tokio::test(start_paused = true)]
async fn a_width_question_outlives_the_publishes_waiting_for_it() {
    let (gate, asked) = (Arc::new(Semaphore::new(0)), Arc::new(AtomicUsize::new(0)));
    let learn: LearnWidth = {
        let (gate, asked) = (Arc::clone(&gate), Arc::clone(&asked));
        Arc::new(move |_, _, _| {
            asked.fetch_add(1, Ordering::SeqCst);
            let gate = Arc::clone(&gate);
            Box::pin(async move {
                gate.acquire().await?.forget();
                Ok((4, ShardRouting::Modulo))
            })
        })
    };
    let open: OpenWorker = Arc::new(|_| Box::pin(async { Ok(fake_worker()) }));
    let pool = Arc::new(vec![fake_worker()]);
    let (publisher, _late) = cut_off(PublisherInner::with_widths(pool, 4, open, learn));
    for _ in 0..3 {
        let routed = publisher.route("t", "ns", "orders", Some(b"k"), None).await;
        let err = routed.err().expect("no width yet");
        assert!(format!("{err:#}").contains("nothing was sent"), "{err:#}");
    }
    gate.add_permits(1);
    let patient = publisher.cut_off_by(None);
    let routed = patient.route("t", "ns", "orders", Some(b"k"), None).await;
    routed.map(drop).expect("the width is known");
    assert_eq!(asked.load(Ordering::SeqCst), 1);
}

/// **A publish still waiting for room sent nothing**, in the budget or in the
/// queue.
#[tokio::test(start_paused = true)]
async fn waiting_for_room_is_not_sending() {
    let admission = Arc::new(PublishAdmission::new(1));
    let _all = admission.acquire(1).await.expect("the whole budget");
    let inner = PublisherInner::with_admission(
        Arc::new(vec![fake_worker()]),
        PublishSharding::HashStream,
        Arc::clone(&admission),
        ahash::RandomState::new(),
    );
    assert_nothing_sent(publish(&cut_off(inner).0).await);

    let (worker, mut queue) = stuck_worker(1);
    let (response, _answer) = answer::for_write("stopped");
    let permit = test_publish_permit();
    let first = super::binary_request(AckMode::PerBatch, Some(1), permit, response);
    assert!(worker.tx.send(first).await.is_ok());
    let inner = PublisherInner::new(Arc::new(vec![worker]), PublishSharding::HashStream);
    assert_nothing_sent(publish(&cut_off(inner).0).await);
    assert!(queue.try_recv().is_ok());
    assert!(queue.try_recv().is_err(), "it was queued after all");
}

/// **Once queued the outcome is unknown.** What the answer turns out to be is
/// reported if it is a failure.
#[tokio::test(start_paused = true)]
async fn a_queued_publish_is_in_doubt() {
    let (worker, mut queue) = stuck_worker(1);
    let inner = PublisherInner::new(Arc::new(vec![worker]), PublishSharding::HashStream);
    let (publisher, mut late) = cut_off(inner);
    let err = publish(&publisher).await.expect_err("cut off");
    assert!(outcome_unknown(&err), "{err:#}");
    assert!(late.try_recv().is_err(), "nothing has failed yet");
    let Ok(PublishRequest::BinaryBytes { response, .. }) = queue.try_recv() else {
        panic!("not queued");
    };
    assert!(response.send(Err(anyhow::anyhow!("no ack"))).is_ok());
    let err = reported(&mut late).await;
    assert!(format!("{err:#}").contains("no ack"), "{err:#}");
}
