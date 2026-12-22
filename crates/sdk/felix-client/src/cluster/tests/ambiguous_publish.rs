//! Once any attempt of a publish may have been written, the final error says
//! so, whatever the last attempt failed with.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use felix_wire::{AckMode, ErrorCode, Message, PublishRefusalReason};

use super::connections::{default_config, policy};
use super::stub_broker::StubBroker;
use crate::cluster::Client;
use crate::{PublishRefused, outcome_unknown};

/// A broker whose first publish answer is ambiguous and the rest are `then`.
async fn doubtful(then: &ErrorCode) -> Result<(StubBroker, Arc<Client>)> {
    let then = then.clone();
    let answered = AtomicUsize::new(0);
    connect(move |id| match answered.fetch_add(1, Ordering::SeqCst) {
        0 => coded(id, ErrorCode::QuorumTimeout),
        _ => coded(id, then.clone()),
    })
    .await
}

fn coded(id: u64, code: ErrorCode) -> Message {
    Message::PublishError {
        request_id: id,
        message: format!("refused with {code}"),
        retry: Some(code.default_retry()),
        code: Some(code),
        detail: None,
    }
}

async fn connect(
    script: impl Fn(u64) -> Message + Send + Sync + 'static,
) -> Result<(StubBroker, Arc<Client>)> {
    let (broker, cert) = StubBroker::start(script)?;
    let client =
        Client::connect_with_policy(&[broker.addr], "localhost", default_config(cert)?, policy())
            .await?;
    Ok((broker, Arc::new(client)))
}

/// Run `publish` against a broker that takes the first batch, dies without
/// answering it and is never reachable again.
async fn lose_the_ack<F, Fut>(publish: F) -> Result<anyhow::Error>
where
    F: FnOnce(Arc<Client>) -> Fut,
    Fut: Future<Output = Result<Option<u64>>> + Send + 'static,
{
    let (broker, client) = connect(|id| Message::PublishOk {
        request_id: id,
        offset: None,
    })
    .await?;
    broker.hold_acks();
    let publishing = tokio::spawn(publish(client));
    tokio::time::timeout(Duration::from_secs(10), async {
        while broker.publishes() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    broker.shut_down();
    Ok(publishing.await?.expect_err("no broker is left"))
}

async fn unkeyed(client: Arc<Client>) -> Result<Option<u64>> {
    client
        .publish_at_least_once(
            "t1",
            "default",
            "orders",
            b"x".to_vec(),
            AckMode::PerMessage,
        )
        .await
}

async fn keyed(client: Arc<Client>) -> Result<Option<u64>> {
    client
        .publish_keyed_at_least_once(
            "t1",
            "default",
            "orders",
            Bytes::from_static(b"k"),
            b"x".to_vec(),
            AckMode::PerMessage,
        )
        .await
}

#[tokio::test]
#[serial_test::serial]
async fn a_lost_ack_survives_a_failed_reconnect() -> Result<()> {
    let err = lose_the_ack(unkeyed).await?;
    assert!(outcome_unknown(&err), "{err:#}");
    Ok(())
}

#[tokio::test]
#[serial_test::serial]
async fn a_lost_keyed_ack_survives_a_failed_reconnect() -> Result<()> {
    let err = lose_the_ack(keyed).await?;
    assert!(outcome_unknown(&err), "{err:#}");
    Ok(())
}

/// Both ways a run ends: out of attempts, and on a refusal no retry can fix.
#[tokio::test]
#[serial_test::serial]
async fn a_later_clean_refusal_does_not_hide_the_doubt() -> Result<()> {
    for then in [ErrorCode::ShardUnavailable, ErrorCode::Forbidden] {
        let (broker, client) = doubtful(&then).await?;
        let err = unkeyed(client).await.expect_err("refused");
        assert!(broker.publishes() > 1, "{then}");
        assert!(outcome_unknown(&err), "{then}: {err:#}");
        assert!(format!("{err:#}").contains(&then.to_string()), "{err:#}");

        let (broker, client) = doubtful(&then).await?;
        let err = keyed(client).await.expect_err("refused");
        assert!(broker.publishes() > 1, "{then}");
        assert!(outcome_unknown(&err), "{then}: {err:#}");
        assert!(format!("{err:#}").contains(&then.to_string()), "{err:#}");
    }
    Ok(())
}

/// The producer keeps the batch in doubt either way; the error agrees. The
/// refusals are the three ways its run ends: out of attempts, on a width no
/// retry can fix, and on a fatal code.
#[tokio::test]
#[serial_test::serial]
async fn an_idempotent_producer_reports_the_doubt_too() -> Result<()> {
    for then in [
        ErrorCode::ShardUnavailable,
        ErrorCode::StaleWidth,
        ErrorCode::Forbidden,
    ] {
        let (broker, client) = doubtful(&then).await?;
        let producer = client.idempotent_producer().await?;
        let err = producer
            .publish("t1", "default", "orders", b"x".to_vec())
            .await
            .expect_err("refused");
        assert!(broker.publishes() > 1, "{then}");
        assert!(outcome_unknown(&err), "{then}: {err:#}");
        assert!(format!("{err:#}").contains(&then.to_string()), "{err:#}");
    }
    Ok(())
}

fn refused(id: u64) -> Message {
    Message::PublishRefused {
        request_id: id,
        reason: PublishRefusalReason::UnknownProducer,
        message: "no such producer".into(),
    }
}

/// The first attempt may have been written before the broker forgot the
/// producer. The refusal still ends the producer and can still be downcast.
#[tokio::test]
#[serial_test::serial]
async fn a_typed_refusal_does_not_hide_the_doubt() -> Result<()> {
    let answered = AtomicUsize::new(0);
    let (broker, client) = connect(move |id| match answered.fetch_add(1, Ordering::SeqCst) {
        0 => coded(id, ErrorCode::QuorumTimeout),
        _ => refused(id),
    })
    .await?;
    let producer = client.idempotent_producer().await?;
    let publish = || producer.publish("t1", "default", "orders", b"x".to_vec());
    let err = publish().await.expect_err("refused");
    assert!(outcome_unknown(&err), "{err:#}");
    let refusal = err.downcast_ref::<PublishRefused>().expect("the refusal");
    assert_eq!(refusal.reason, PublishRefusalReason::UnknownProducer);

    let sent = broker.publishes();
    let err = publish().await.expect_err("the producer is over");
    assert!(err.is::<PublishRefused>(), "{err:#}");
    assert_eq!(broker.publishes(), sent, "nothing more is sent");

    let (_broker, client) = connect(refused).await?;
    let producer = client.idempotent_producer().await?;
    let err = producer
        .publish("t1", "default", "orders", b"x".to_vec())
        .await
        .expect_err("refused");
    assert!(!outcome_unknown(&err), "{err:#}");
    Ok(())
}

/// A batch in doubt that the caller sends again is still in doubt when the
/// second call is refused cleanly.
#[tokio::test]
#[serial_test::serial]
async fn a_clean_refusal_of_a_resend_keeps_the_doubt_of_the_call_before() -> Result<()> {
    let forbidden = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let says = Arc::clone(&forbidden);
    let (_broker, client) = connect(move |id| {
        coded(
            id,
            match says.load(Ordering::SeqCst) {
                false => ErrorCode::QuorumTimeout,
                true => ErrorCode::Forbidden,
            },
        )
    })
    .await?;
    let producer = client.idempotent_producer().await?;
    let publish = || producer.publish("t1", "default", "orders", b"x".to_vec());
    let err = publish().await.expect_err("in doubt");
    assert!(outcome_unknown(&err), "{err:#}");
    forbidden.store(true, Ordering::SeqCst);
    for _ in 0..2 {
        let err = publish().await.expect_err("refused");
        assert!(outcome_unknown(&err), "{err:#}");
        assert!(format!("{err:#}").contains("forbidden"), "{err:#}");
    }
    Ok(())
}

/// Stopping the producer's task mid-publish leaves the batch in doubt.
#[tokio::test]
#[serial_test::serial]
async fn a_stopped_producer_leaves_its_batch_in_doubt() -> Result<()> {
    let (broker, client) = connect(|id| coded(id, ErrorCode::Forbidden)).await?;
    broker.hold_acks();
    let producer = client.idempotent_producer().await?;
    let handed = producer
        .hand_off_batch("t1", "default", "orders", None, vec![b"x".to_vec()])
        .await?;
    producer
        .close_within(Duration::from_millis(200))
        .await
        .expect_err("still waiting");
    let err = handed.offset().await.expect_err("no answer");
    assert!(outcome_unknown(&err), "{err:#}");
    Ok(())
}

/// Nothing ambiguous happened, so the last refusal is the answer.
#[tokio::test]
#[serial_test::serial]
async fn clean_refusals_stay_clean() -> Result<()> {
    let refuse = |id| Message::PublishError {
        request_id: id,
        message: "opening".into(),
        retry: None,
        code: Some(ErrorCode::ShardUnavailable),
        detail: None,
    };
    let (_broker, client) = connect(refuse).await?;
    let err = unkeyed(Arc::clone(&client)).await.expect_err("refused");
    assert!(!outcome_unknown(&err), "{err:#}");
    let err = keyed(client).await.expect_err("refused");
    assert!(!outcome_unknown(&err), "{err:#}");
    Ok(())
}
