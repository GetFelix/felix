//! Once any attempt of a publish may have been written, the final error says
//! so, whatever the last attempt failed with.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use felix_wire::{AckMode, ErrorCode, Message};

use super::connections::{default_config, policy};
use super::stub_broker::StubBroker;
use crate::cluster::Client;
use crate::outcome_unknown;

/// A broker whose first publish answer is ambiguous and the rest are `then`.
async fn doubtful(then: &ErrorCode) -> Result<(StubBroker, Arc<Client>)> {
    let then = then.clone();
    let answered = AtomicUsize::new(0);
    connect(move |id| {
        let code = match answered.fetch_add(1, Ordering::SeqCst) {
            0 => ErrorCode::QuorumTimeout,
            _ => then.clone(),
        };
        Message::PublishError {
            request_id: id,
            message: format!("refused with {code}"),
            retry: Some(code.default_retry()),
            code: Some(code),
            detail: None,
        }
    })
    .await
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

/// The producer keeps the batch in doubt either way; the error agrees.
#[tokio::test]
#[serial_test::serial]
async fn an_idempotent_producer_reports_the_doubt_too() -> Result<()> {
    let (broker, client) = doubtful(&ErrorCode::ShardUnavailable).await?;
    let producer = client.idempotent_producer().await?;
    let err = producer
        .publish("t1", "default", "orders", b"x".to_vec())
        .await
        .expect_err("refused");
    assert!(broker.publishes() > 1);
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
