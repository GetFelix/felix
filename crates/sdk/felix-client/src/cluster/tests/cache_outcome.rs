//! What a failed cache or counter write says about whether it was applied.

use std::time::Duration;

use anyhow::Result;
use felix_wire::{CacheCondition, ErrorCode, Message};

use super::connections::{default_config, policy};
use super::stub_broker::StubBroker;
use crate::cluster::Client;
use crate::{BrokerError, outcome_unknown};

async fn answering(answer: Message) -> Result<(StubBroker, Client)> {
    let (broker, cert) = StubBroker::start(move |_| answer.clone())?;
    let client =
        Client::connect_with_policy(&[broker.addr], "localhost", default_config(cert)?, policy())
            .await?;
    Ok((broker, client))
}

/// **A cache write whose stream dies after the send is an unknown outcome**,
/// and is sent once. An add sent again on the strength of a plain error would
/// count twice.
#[tokio::test]
#[serial_test::serial]
async fn a_lost_cache_write_is_unknown() -> Result<()> {
    let (broker, client) = answering(Message::Ok).await?;
    broker.leave_cache_unanswered();
    let (t, n, c, k) = ("t1", "default", "sessions", "alice");
    let failures = [
        client.cache_put(t, n, c, k, "v".into(), None).await.err(),
        client.cache_delete(t, n, c, k).await.err(),
        client
            .cache_put_if(t, n, c, k, "v".into(), None, CacheCondition::Absent)
            .await
            .err(),
        client.counter_add(t, n, c, k, 1).await.err(),
    ];
    for (index, err) in failures.into_iter().enumerate() {
        let err = err.expect("nothing answered it");
        assert!(outcome_unknown(&err), "{index}: {err:#}");
    }
    assert_eq!(broker.cache_requests(), 4);
    Ok(())
}

/// **An error without a code leaves a write in doubt too**, since it does not
/// say when it happened. A coded refusal says nothing was applied.
#[tokio::test]
#[serial_test::serial]
async fn a_refused_cache_write_is_unknown_only_without_a_code() -> Result<()> {
    for (code, unknown) in [(None, true), (Some(ErrorCode::Forbidden), false)] {
        let (_broker, client) = answering(Message::Error {
            message: "no".into(),
            retry: code.as_ref().map(ErrorCode::default_retry),
            code,
            detail: None,
        })
        .await?;
        let err = client
            .cache_put("t1", "default", "sessions", "alice", "v".into(), None)
            .await
            .expect_err("refused");
        assert_eq!(outcome_unknown(&err), unknown, "{err:#}");
    }
    Ok(())
}

/// **A read that got no answer changed nothing**, so its outcome is not in
/// doubt.
#[tokio::test]
#[serial_test::serial]
async fn a_lost_cache_read_is_not_in_doubt() -> Result<()> {
    let (broker, client) = answering(Message::Ok).await?;
    broker.leave_cache_unanswered();
    let err = client
        .cache_get("t1", "default", "sessions", "alice")
        .await
        .expect_err("nothing answered it");
    assert!(!outcome_unknown(&err), "{err:#}");
    Ok(())
}

/// **A put the broker will not read reports the broker's refusal**, whether or
/// not all of it was written before the refusal came. The next put is not
/// affected.
#[tokio::test]
#[serial_test::serial]
async fn an_oversized_put_is_refused_with_its_code() -> Result<()> {
    // The second is larger than the stream's flow control window, so writing
    // it fails.
    for size in [64 * 1024, 24 * 1024 * 1024] {
        let (broker, cert) = StubBroker::start(|_| Message::Ok)?;
        broker.limit_frames(16 * 1024);
        let config = default_config(cert)?;
        let client =
            Client::connect_with_policy(&[broker.addr], "localhost", config, policy()).await?;
        let err = client
            .cache_put(
                "t1",
                "default",
                "sessions",
                "alice",
                vec![0; size].into(),
                None,
            )
            .await
            .expect_err("the broker does not read it");
        assert!(!outcome_unknown(&err), "{size}: {err:#}");
        let refusal = err.downcast_ref::<BrokerError>().expect("coded");
        assert_eq!(refusal.code, ErrorCode::LimitExceeded, "{size}");
        assert_eq!(refusal.limit_bytes(), Some(16 * 1024), "{size}");
        for _ in 0..16 {
            client
                .cache_put("t1", "default", "sessions", "alice", "v".into(), None)
                .await?;
        }
    }
    Ok(())
}

/// **A write that could not be sent is a connection error.** The stream was
/// dead before it, so it cannot have been applied.
#[tokio::test]
#[serial_test::serial]
async fn a_put_on_a_dead_stream_was_not_applied() -> Result<()> {
    let (t, n, c, k) = ("t1", "default", "sessions", "alice");
    for write in ["put", "put_if", "counter_add"] {
        let (broker, client) = answering(Message::Ok).await?;
        // Opens the cache streams.
        client.cache_put(t, n, c, k, "v".into(), None).await?;
        broker.drop_connections();
        // The close reaches the client on its own.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let sent = broker.cache_requests();
        let err = match write {
            "put" => client.cache_put(t, n, c, k, "v".into(), None).await.err(),
            "put_if" => {
                let absent = CacheCondition::Absent;
                client
                    .cache_put_if(t, n, c, k, "v".into(), None, absent)
                    .await
                    .err()
            }
            _ => client.counter_add(t, n, c, k, 1).await.err(),
        }
        .expect("its stream is dead");
        assert_eq!(broker.cache_requests(), sent, "{write}");
        assert!(!outcome_unknown(&err), "{write}: {err:#}");
        assert!(format!("{err:#}").contains("connect"), "{write}: {err:#}");
    }
    Ok(())
}
