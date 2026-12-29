//! A publish handed to an idempotent producer runs to its answer even when
//! the caller stops waiting, so a dropped future leaves the producer usable.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use felix_wire::{ErrorCode, Message, RetryClass};

use super::stub_broker::StubBroker;
use crate::client::Connection;
use crate::test_support::build_client_config_with_overrides;
use crate::{Client, Handed, IdempotentProducer};

fn ok(request_id: u64) -> Message {
    Message::PublishOk {
        request_id,
        offset: None,
    }
}

/// Polls `publish` until the broker has received `count` batches, then drops it.
async fn drop_once_received(
    broker: &StubBroker,
    count: usize,
    publish: impl Future<Output = Result<Option<u64>>>,
) {
    let received = async {
        while broker.publishes() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        answered = publish => panic!("answered while the broker held its ack: {answered:?}"),
        () = received => {}
    }
}

/// **Dropping a publish mid-flight neither stops the producer nor reuses its
/// sequence.** The dropped batch still gets its answer, so the next batch
/// goes out under the next number and nothing is sent twice.
#[tokio::test]
#[serial_test::serial]
async fn a_dropped_publish_leaves_the_producer_usable() -> Result<()> {
    let (broker, cert) = StubBroker::start(ok)?;
    let client = Arc::new(
        Connection::connect(
            broker.addr,
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
        )
        .await?,
    );
    let producer = client.idempotent_producer().await?;

    broker.hold_acks();
    drop_once_received(
        &broker,
        1,
        producer.publish("t1", "default", "orders", b"dropped".to_vec()),
    )
    .await;
    broker.release_acks();

    producer
        .publish("t1", "default", "orders", b"next".to_vec())
        .await?;
    assert_eq!(
        broker.sequences(),
        vec![(None, 0), (None, 1)],
        "each batch went out once, under its own sequence"
    );

    // The dropped batch was answered, so sending it again is a new record.
    producer
        .publish("t1", "default", "orders", b"dropped".to_vec())
        .await?;
    assert_eq!(broker.sequences().last(), Some(&(None, 2)));
    Ok(())
}

/// The same through a `Client`, whose producer owns the client too.
#[tokio::test]
#[serial_test::serial]
async fn a_dropped_cluster_publish_leaves_the_producer_usable() -> Result<()> {
    let (broker, cert) = StubBroker::start(ok)?;
    let cluster = Arc::new(
        Client::connect(
            &[broker.addr],
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
        )
        .await?,
    );
    let producer = cluster.idempotent_producer().await?;
    // Owning its client, the producer can be moved into a task.
    let producer = tokio::spawn(async move {
        producer
            .publish("t1", "default", "orders", b"first".to_vec())
            .await
            .map(|_| producer)
    })
    .await??;

    broker.hold_acks();
    drop_once_received(
        &broker,
        2,
        producer.publish("t1", "default", "orders", b"in flight".to_vec()),
    )
    .await;
    // Behind the first, so still queued in the producer when dropped.
    let queued = tokio::time::timeout(
        Duration::from_millis(50),
        producer.publish("t1", "default", "orders", b"queued".to_vec()),
    )
    .await;
    assert!(queued.is_err(), "answered while the broker held its ack");
    broker.release_acks();

    producer
        .publish("t1", "default", "orders", b"next".to_vec())
        .await?;
    assert_eq!(
        broker.sequences(),
        vec![(None, 0), (None, 1), (None, 2), (None, 3)]
    );
    Ok(())
}

/// **A batch left in doubt with nobody waiting is settled before the next.**
/// Its caller cannot re-send it, so the producer does, under the sequence it
/// was sent with, and only then sends the next caller's batch.
#[tokio::test]
#[serial_test::serial]
async fn an_abandoned_batch_in_doubt_is_re_sent_before_the_next() -> Result<()> {
    let answered = Arc::new(AtomicUsize::new(0));
    let script = {
        let answered = Arc::clone(&answered);
        move |request_id| match answered.fetch_add(1, Ordering::SeqCst) {
            0 => Message::PublishError {
                request_id,
                message: "no majority".to_string(),
                code: Some(ErrorCode::QuorumTimeout),
                retry: Some(RetryClass::OutcomeUnknown),
                detail: None,
            },
            _ => ok(request_id),
        }
    };
    let (broker, cert) = StubBroker::start(script)?;
    let client = Arc::new(
        Connection::connect(
            broker.addr,
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
        )
        .await?,
    );
    let producer = client.idempotent_producer().await?;

    broker.hold_acks();
    drop_once_received(
        &broker,
        1,
        producer.publish("t1", "default", "orders", b"abandoned".to_vec()),
    )
    .await;
    broker.release_acks();

    producer
        .publish("t1", "default", "orders", b"next".to_vec())
        .await?;
    assert_eq!(
        broker.sequences(),
        vec![(None, 0), (None, 0), (None, 1)],
        "the abandoned batch was re-sent under its own sequence, then the next went out"
    );
    Ok(())
}

/// A stub that leaves its first batch in doubt and accepts every other, and a
/// producer on it.
async fn in_doubt_first() -> Result<(StubBroker, IdempotentProducer)> {
    let answered = AtomicUsize::new(0);
    producer_on(
        move |request_id| match answered.fetch_add(1, Ordering::SeqCst) {
            0 => no_majority(request_id),
            _ => ok(request_id),
        },
    )
    .await
}

/// An answer that leaves its batch in doubt.
fn no_majority(request_id: u64) -> Message {
    Message::PublishError {
        request_id,
        message: "no majority".to_string(),
        code: Some(ErrorCode::QuorumTimeout),
        retry: Some(RetryClass::OutcomeUnknown),
        detail: None,
    }
}

async fn producer_on(
    script: impl Fn(u64) -> Message + Send + Sync + 'static,
) -> Result<(StubBroker, IdempotentProducer)> {
    let (broker, cert) = StubBroker::start(script)?;
    let client = Arc::new(
        Connection::connect(
            broker.addr,
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
        )
        .await?,
    );
    let producer = client.idempotent_producer().await?;
    Ok((broker, producer))
}

async fn hand_off(producer: &IdempotentProducer, stream: &str, payload: &str) -> Result<Handed> {
    producer
        .hand_off_batch("t1", "default", stream, None, vec![payload.into()])
        .await
}

/// **An answer that arrives and is dropped unread was not heard either.** That
/// is what a cancel leaves behind when it falls together with the answer.
#[tokio::test]
#[serial_test::serial]
async fn a_doubt_that_nobody_read_is_settled_before_the_next() -> Result<()> {
    let (broker, producer) = in_doubt_first().await?;
    let unread = hand_off(&producer, "orders", "abandoned").await?;
    // Calls are answered in turn, so the first has its answer by now.
    producer
        .publish("t1", "default", "other", b"after".to_vec())
        .await?;
    drop(unread);

    producer
        .publish("t1", "default", "orders", b"next".to_vec())
        .await?;
    assert_eq!(
        broker.sequences(),
        vec![(None, 0), (None, 0), (None, 0), (None, 1)],
        "the batch, the other stream's, the batch again, then the next"
    );
    Ok(())
}

/// **Only the caller of the batch in doubt can abandon it.** One whose own
/// batch was refused behind it says nothing of whether that caller heard, and
/// settling it here would make the caller's re-send a second copy.
#[tokio::test]
#[serial_test::serial]
async fn a_refused_batch_does_not_abandon_the_one_in_doubt() -> Result<()> {
    let (broker, producer) = in_doubt_first().await?;
    let doubted = hand_off(&producer, "orders", "charge").await?;
    assert!(doubted.offset().await.is_err());
    drop(hand_off(&producer, "orders", "behind it").await?);

    producer
        .publish("t1", "default", "orders", b"charge".to_vec())
        .await?;
    assert_eq!(broker.sequences(), vec![(None, 0), (None, 0)]);
    Ok(())
}

/// **A shorter re-send owns only what it sends.** The batches behind it stay
/// with the caller that heard they are in doubt, so cancelling the re-send must
/// not make the producer send them as well.
#[tokio::test]
#[serial_test::serial]
async fn a_dropped_shorter_resend_leaves_the_rest_to_their_caller() -> Result<()> {
    let (broker, producer) = in_doubt_first().await?;
    let run = vec![vec![b"one".to_vec()], vec![b"two".to_vec()]];
    let handed = producer
        .hand_off_batches("t1", "default", "orders", run)
        .await?;
    assert!(handed.done().await.is_err());

    // Drop the shorter re-send's `Handed` before the broker answers it.
    let before_resend = broker.sequences().len();
    broker.hold_acks();
    let unread = hand_off(&producer, "orders", "one").await?;
    while broker.sequences().len() <= before_resend {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(unread);
    broker.release_acks();
    producer
        .publish("t1", "default", "other", b"after".to_vec())
        .await?;
    let sent = broker.sequences().len();

    producer
        .publish("t1", "default", "orders", b"two".to_vec())
        .await?;
    assert_eq!(broker.sequences()[sent..], [(None, 1)]);
    Ok(())
}

/// **A shorter re-send that fails owns only what it sent.** Cancelled, it
/// leaves the producer to settle those batches, and the ones behind them still
/// to the caller that heard.
#[tokio::test]
#[serial_test::serial]
async fn a_dropped_failed_resend_is_settled_without_the_batches_behind_it() -> Result<()> {
    let doubts = Arc::new(AtomicUsize::new(1));
    let remaining = Arc::clone(&doubts);
    let script = move |request_id| {
        let doubt = remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        if doubt {
            no_majority(request_id)
        } else {
            ok(request_id)
        }
    };
    let (broker, producer) = producer_on(script).await?;
    let run = vec![vec![b"one".to_vec()], vec![b"two".to_vec()]];
    let handed = producer
        .hand_off_batches("t1", "default", "orders", run)
        .await?;
    assert!(handed.done().await.is_err());

    doubts.store(1, Ordering::SeqCst);
    let unread = hand_off(&producer, "orders", "one").await?;
    producer
        .publish("t1", "default", "other", b"after".to_vec())
        .await?;
    drop(unread);
    let sent = broker.sequences().len();

    producer
        .publish("t1", "default", "orders", b"two".to_vec())
        .await?;
    assert_eq!(broker.sequences()[sent..], [(None, 0), (None, 1)]);
    Ok(())
}

/// **Dropping the producer lets what it was handed finish.** `close` waits
/// for it.
#[tokio::test]
#[serial_test::serial]
async fn a_closed_producer_finishes_what_it_was_handed() -> Result<()> {
    let (broker, cert) = StubBroker::start(ok)?;
    let client = Arc::new(
        Connection::connect(
            broker.addr,
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
        )
        .await?,
    );
    let producer = client.idempotent_producer().await?;

    broker.hold_acks();
    drop_once_received(
        &broker,
        1,
        producer.publish("t1", "default", "orders", b"in flight".to_vec()),
    )
    .await;
    let queued = tokio::time::timeout(
        Duration::from_millis(50),
        producer.publish("t1", "default", "orders", b"queued".to_vec()),
    )
    .await;
    assert!(queued.is_err(), "answered while the broker held its ack");
    let closed = tokio::spawn(producer.close());
    broker.release_acks();
    closed.await??;

    assert_eq!(broker.sequences(), vec![(None, 0), (None, 1)]);
    Ok(())
}

/// **A producer that cannot finish in time is stopped, not left running.**
/// `close_within` gives up at its timeout and nothing handed to the producer
/// goes out afterwards.
#[tokio::test]
#[serial_test::serial]
async fn a_producer_closed_within_a_timeout_sends_nothing_after_it() -> Result<()> {
    let (broker, cert) = StubBroker::start(ok)?;
    let client = Arc::new(
        Connection::connect(
            broker.addr,
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
        )
        .await?,
    );
    let producer = client.idempotent_producer().await?;

    broker.hold_acks();
    drop_once_received(
        &broker,
        1,
        producer.publish("t1", "default", "orders", b"in flight".to_vec()),
    )
    .await;
    let queued = tokio::time::timeout(
        Duration::from_millis(50),
        producer.publish("t1", "default", "orders", b"queued".to_vec()),
    )
    .await;
    assert!(queued.is_err(), "answered while the broker held its ack");
    let closed = producer.close_within(Duration::from_millis(100)).await;
    assert!(closed.is_err(), "closed while the broker held its ack");

    broker.release_acks();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        broker.sequences(),
        vec![(None, 0)],
        "the queued batch went out after the producer was stopped"
    );
    Ok(())
}

/// **`close` settles a cancelled batch left in doubt even when nothing else
/// follows on its shard.**
#[tokio::test]
#[serial_test::serial]
async fn close_settles_a_cancelled_batch_in_doubt_with_nothing_after_it() -> Result<()> {
    let (broker, producer) = in_doubt_first().await?;
    drop(hand_off(&producer, "orders", "abandoned").await?);

    producer.close().await?;
    assert_eq!(
        broker.sequences(),
        vec![(None, 0), (None, 0)],
        "the cancelled batch must be re-sent and settled on close"
    );
    Ok(())
}

/// **`close` fails when a cancelled batch in doubt still cannot be settled.**
#[tokio::test]
#[serial_test::serial]
async fn close_errors_when_a_cancelled_batch_stays_in_doubt() -> Result<()> {
    let (_broker, producer) = producer_on(no_majority).await?;
    drop(hand_off(&producer, "orders", "stuck").await?);

    let err = producer
        .close()
        .await
        .expect_err("close must not return Ok while a cancelled batch is still in doubt");
    assert!(format!("{err:#}").contains("in doubt"), "{err:#}");
    assert!(crate::outcome_unknown(&err), "{err:#}");
    Ok(())
}

/// **A producer call made after `client.finish()` fails at once without
/// retrying and without leaving the shard in doubt.**
#[tokio::test]
#[serial_test::serial]
async fn producer_publish_after_client_finish_fails_immediately_without_doubt() -> Result<()> {
    let (broker, cert) = StubBroker::start(ok)?;
    let policy = crate::ReconnectPolicy {
        backoff: Duration::from_secs(10),
        max_backoff: Duration::from_secs(10),
        attempts: Some(5),
        ..Default::default()
    };
    let client = Arc::new(
        Client::connect_with_policy(
            &[broker.addr],
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
            policy,
        )
        .await?,
    );
    let producer = client.idempotent_producer().await?;
    client.finish().await?;

    let started = std::time::Instant::now();
    let first = producer
        .publish("t1", "default", "orders", b"first".to_vec())
        .await
        .expect_err("publishing has ended");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "producer retried after finish: {:?}",
        started.elapsed()
    );
    assert!(format!("{first:#}").contains("finished"), "{first:#}");
    assert!(!crate::outcome_unknown(&first), "{first:#}");

    // A different batch afterwards also fails as finished, not as a batch in doubt.
    let second = producer
        .publish("t1", "default", "orders", b"different".to_vec())
        .await
        .expect_err("publishing has ended");
    assert!(format!("{second:#}").contains("finished"), "{second:#}");
    assert!(
        !format!("{second:#}").contains("failed without a definite answer"),
        "{second:#}"
    );
    assert!(broker.sequences().is_empty());
    Ok(())
}
