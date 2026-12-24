//! A publish refused because the tenant's storage quota or the broker's disk
//! is used up, and what an idempotent producer may send after it.

use std::sync::Arc;
use std::sync::Mutex;

use anyhow::Result;
use felix_wire::{ErrorCode, ErrorDetail, Message, RetryClass, limit_reason, overloaded_reason};

use super::stub_broker::StubBroker;
use crate::client::Connection;
use crate::config::ClientConfig;
use crate::publish::IdempotentProducer;
use crate::test_support::build_client_config_with_overrides;
use crate::{BrokerError, Client};

/// One scripted answer.
#[derive(Clone)]
enum Say {
    Ok,
    Refused(ErrorCode, RetryClass, Option<&'static str>),
    /// A failure with no code, from a broker that predates them.
    Uncoded,
}

/// A refusal as the broker sends it: a wait longer than the client sleeps.
fn full(code: ErrorCode, reason: &'static str) -> Say {
    Say::Refused(code, RetryClass::RetryAfter, Some(reason))
}

fn quota() -> Say {
    full(ErrorCode::LimitExceeded, limit_reason::STORAGE_QUOTA)
}

/// A broker that gives each publish the next of `answers`, then `Ok`.
fn broker(answers: Vec<Say>) -> Result<(StubBroker, ClientConfig)> {
    let answers = Mutex::new(answers.into_iter());
    let (broker, cert) = StubBroker::start(move |request_id| {
        match answers.lock().unwrap().next().unwrap_or(Say::Ok) {
            Say::Ok => Message::PublishOk {
                request_id,
                offset: None,
            },
            Say::Refused(code, retry, reason) => Message::PublishError {
                request_id,
                message: "refused".into(),
                code: Some(code),
                retry: Some(retry),
                detail: reason.map(|reason| ErrorDetail {
                    reason: Some(reason.to_string()),
                    retry_after_ms: Some(30_000),
                    ..ErrorDetail::default()
                }),
            },
            Say::Uncoded => Message::PublishError {
                request_id,
                message: "failed".into(),
                code: None,
                retry: None,
                detail: None,
            },
        }
    })?;
    Ok((broker, build_client_config_with_overrides(cert, 1)?))
}

async fn cluster_producer(answers: Vec<Say>) -> Result<(StubBroker, IdempotentProducer)> {
    let (broker, config) = broker(answers)?;
    let client = Client::connect(&[broker.addr], "localhost", config).await?;
    let producer = Arc::new(client).idempotent_producer().await?;
    Ok((broker, producer))
}

async fn send(producer: &IdempotentProducer, batches: &[&str]) -> Result<()> {
    let batches = batches.iter().map(|b| vec![b.as_bytes().to_vec()]);
    producer
        .publish_batches("t1", "default", "orders", batches.collect())
        .await
}

fn sequences(broker: &StubBroker) -> Vec<u64> {
    broker.sequences().into_iter().map(|(_, seq)| seq).collect()
}

/// **A batch refused for want of storage leaves its sequence free.** The
/// answer reaches the caller at once with its code and hint, and a different
/// batch goes out next under the same sequence. Held in doubt, the producer
/// would send nothing else for as long as the tenant is full.
#[tokio::test]
#[serial_test::serial]
async fn a_producer_refused_once_sends_a_different_batch_next() -> Result<()> {
    let namespace = limit_reason::NAMESPACE_STORAGE_QUOTA;
    let low = overloaded_reason::DISK_LOW;
    let answers = [
        quota(),
        full(ErrorCode::LimitExceeded, namespace),
        full(ErrorCode::Overloaded, low),
        // A broker that says not to retry leaves by the other exit.
        Say::Refused(
            ErrorCode::LimitExceeded,
            RetryClass::Fatal,
            Some(limit_reason::STORAGE_QUOTA),
        ),
    ];
    for answer in answers {
        let Say::Refused(code, retry, reason) = answer.clone() else {
            unreachable!()
        };
        let (broker, producer) = cluster_producer(vec![answer]).await?;
        let err = send(&producer, &["a"]).await.expect_err("refused");
        let refusal = err.downcast_ref::<BrokerError>().expect("a typed refusal");
        assert_eq!((&refusal.code, refusal.retry), (&code, retry));
        assert_eq!(refusal.reason(), reason);
        assert!(!crate::outcome_unknown(&err), "{err:#}");
        assert_eq!(broker.publishes(), 1, "{reason:?} was sent again");
        let said = format!("{err:#}");
        assert!(!said.contains("re-send"), "{said}");
        // The broker's own "do not retry" is returned without giving up.
        if retry == RetryClass::RetryAfter {
            assert!(said.contains("the next call may send any batch"), "{said}");
        }

        send(&producer, &["b"]).await?;
        assert_eq!(sequences(&broker), [0, 0], "{reason:?}");
        send(&producer, &["c"]).await?;
        assert_eq!(sequences(&broker), [0, 0, 1], "{reason:?}");
    }
    Ok(())
}

/// The same on a client connected to one broker.
#[tokio::test]
#[serial_test::serial]
async fn a_producer_on_one_connection_sends_a_different_batch_next() -> Result<()> {
    let (broker, config) = broker(vec![quota()])?;
    let client = Connection::connect(broker.addr, "localhost", config).await?;
    let producer = Arc::new(client).idempotent_producer().await?;
    send(&producer, &["a"]).await.expect_err("refused");
    send(&producer, &["b"]).await?;
    assert_eq!(sequences(&broker), [0, 0]);
    Ok(())
}

/// **A refusal speaks only for the attempt it answers.** An earlier one that
/// ended without an answer may still land under the sequence, whether it was
/// in the same call or in the one before, so only the same batch goes out.
#[tokio::test]
#[serial_test::serial]
async fn a_producer_with_an_earlier_attempt_in_doubt_sends_only_the_same_batch() -> Result<()> {
    let coded = Say::Refused(ErrorCode::QuorumTimeout, RetryClass::OutcomeUnknown, None);
    // One answer for each attempt of the first call, so it ends in doubt and
    // the second is refused.
    let attempts = crate::ReconnectPolicy::default().attempts;
    for (lost, typed) in [(coded, true), (Say::Uncoded, false)] {
        let same_call = vec![lost.clone(), quota()];
        let call_before = [vec![lost; attempts], vec![quota()]].concat();
        for (answers, calls) in [(same_call, 1), (call_before, 2)] {
            let sent = answers.len();
            let (broker, producer) = cluster_producer(answers).await?;
            for _ in 0..calls {
                let err = send(&producer, &["a"]).await.expect_err("refused");
                assert_eq!(crate::outcome_unknown(&err), typed, "{err:#}");
                let said = format!("{err:#}");
                assert!(said.contains("re-send the same batch"), "{said}");
                assert!(!said.contains("may send any batch"), "{said}");
            }
            assert_eq!(broker.publishes(), sent);

            let err = send(&producer, &["b"]).await.expect_err("in doubt");
            assert!(format!("{err:#}").contains("re-send the same batch"));
            assert_eq!(broker.publishes(), sent, "another batch was sent");
            send(&producer, &["a"]).await?;
            send(&producer, &["b"]).await?;
            assert_eq!(sequences(&broker).last(), Some(&1));
        }
    }
    Ok(())
}

/// **Several refused batches are kept together.** Which of them reached the
/// broker is not known, so the next call sends the same ones.
#[tokio::test]
#[serial_test::serial]
async fn a_run_of_refused_batches_is_sent_again_whole() -> Result<()> {
    let (broker, producer) = cluster_producer(vec![Say::Ok, quota(), quota()]).await?;
    let err = send(&producer, &["a", "b", "c"])
        .await
        .expect_err("refused from b on");
    assert!(
        !format!("{err:#}").contains("may send any batch"),
        "{err:#}"
    );
    let sent = broker.publishes();
    send(&producer, &["d"]).await.expect_err("b is in doubt");
    assert_eq!(broker.publishes(), sent, "another batch was sent");
    Ok(())
}

/// Any other refusal still leaves the batch in doubt, one with the same code
/// included.
#[tokio::test]
#[serial_test::serial]
async fn another_limit_keeps_the_batch() -> Result<()> {
    let other = full(ErrorCode::LimitExceeded, "something_else");
    let (_broker, producer) = cluster_producer(vec![other]).await?;
    send(&producer, &["a"]).await.expect_err("refused");
    send(&producer, &["b"]).await.expect_err("a is kept");
    send(&producer, &["a"]).await?;
    Ok(())
}
