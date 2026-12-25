//! What a [`Client`] does with a broker's typed error, end to end
//! against stub brokers.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use felix_wire::{AckMode, ErrorCode, ErrorDetail, Message, RetryClass};

use super::stub_broker::StubBroker;
use crate::cluster::{Client, CutShort, Owner, ReconnectPolicy, ShardKey};
use crate::test_support::{build_client_config_with_overrides, build_server_config};
use crate::{BrokerError, ClientConfig};

fn fast_policy() -> ReconnectPolicy {
    ReconnectPolicy {
        attempts: Some(5),
        backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(1),
        deadline: None,
    }
}

fn publish_error(request_id: u64, code: ErrorCode, reason: Option<&str>) -> Message {
    Message::PublishError {
        request_id,
        message: format!("refused with {code}"),
        retry: Some(code.default_retry()),
        code: Some(code),
        detail: reason.map(|reason| ErrorDetail {
            reason: Some(reason.to_string()),
            ..ErrorDetail::default()
        }),
    }
}

fn error(code: ErrorCode, reason: Option<&str>) -> Message {
    Message::Error {
        message: format!("refused with {code}"),
        retry: Some(code.default_retry()),
        code: Some(code),
        detail: reason.map(|reason| ErrorDetail {
            reason: Some(reason.to_string()),
            ..ErrorDetail::default()
        }),
    }
}

async fn cluster(seed: &StubBroker, config: ClientConfig) -> Result<Client> {
    Client::connect_with_policy(&[seed.addr], "localhost", config, fast_policy()).await
}

fn shard0() -> ShardKey {
    ("t1".into(), "default".into(), "orders".into(), 0)
}

/// **A cached owner that answers "fenced" is dropped and the publish goes
/// through the entry broker at once.** The owner said it did not apply the
/// batch, so sending it elsewhere cannot duplicate it, and the entry broker
/// routes by the current assignment rather than the one this client cached.
#[tokio::test]
#[serial_test::serial]
async fn a_fenced_owner_is_forgotten_and_the_publish_rerouted() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let entry = StubBroker::start_with(server_config.clone(), |id| Message::PublishOk {
        request_id: id,
        offset: None,
    })?;
    let old_owner = StubBroker::start_with(server_config, |id| {
        publish_error(id, ErrorCode::ShardUnavailable, Some("fenced"))
    })?;
    let cluster = cluster(&entry, build_client_config_with_overrides(cert, 0)?).await?;
    let owner_client = cluster.connect_to(old_owner.addr).await?;
    cluster.owners.write().await.insert(
        shard0(),
        std::sync::Arc::new(Owner {
            node_id: "broker-old".into(),
            generation: 1,
            addr: old_owner.addr,
            client: Arc::new(crate::once::Once::made(Some(owner_client))),
            width: None,
        }),
    );

    cluster
        .publish(
            "t1",
            "default",
            "orders",
            b"x".to_vec(),
            AckMode::PerMessage,
        )
        .await?;

    assert_eq!(old_owner.publishes(), 1);
    assert_eq!(
        entry.publishes(),
        1,
        "the refused batch goes to the entry broker"
    );
    assert!(cluster.owners.read().await.is_empty());
    Ok(())
}

/// **A fatal code ends the retry loop on the first answer.** Before codes the
/// client only recognised "forbidden" in the text, so a request that can never
/// succeed as sent burned the whole attempt schedule.
#[tokio::test]
#[serial_test::serial]
async fn a_fatal_code_is_not_retried() -> Result<()> {
    let (entry, cert) = StubBroker::start(|id| publish_error(id, ErrorCode::InvalidRequest, None))?;
    let cluster = cluster(&entry, build_client_config_with_overrides(cert, 0)?).await?;

    let err = cluster
        .publish_at_least_once(
            "t1",
            "default",
            "orders",
            b"x".to_vec(),
            AckMode::PerMessage,
        )
        .await
        .expect_err("refused");

    let broker = err.downcast_ref::<BrokerError>().expect("typed");
    assert_eq!(broker.code, ErrorCode::InvalidRequest);
    assert_eq!(entry.publishes(), 1);
    Ok(())
}

/// **A publish that may have been applied is reported, not re-sent.** Only
/// `publish_at_least_once` and an idempotent producer send it again.
#[tokio::test]
#[serial_test::serial]
async fn an_outcome_unknown_publish_is_surfaced() -> Result<()> {
    let (entry, cert) = StubBroker::start(|id| publish_error(id, ErrorCode::QuorumTimeout, None))?;
    let cluster = cluster(&entry, build_client_config_with_overrides(cert, 0)?).await?;

    let err = cluster
        .publish(
            "t1",
            "default",
            "orders",
            b"x".to_vec(),
            AckMode::PerMessage,
        )
        .await
        .expect_err("refused");

    let broker = err.downcast_ref::<BrokerError>().expect("typed");
    assert_eq!(broker.retry, RetryClass::OutcomeUnknown);
    assert_eq!(entry.publishes(), 1);
    Ok(())
}

/// `publish_at_least_once` re-sends an ambiguous outcome: that is the
/// duplicate its name warns about, and the reason a caller chose it.
#[tokio::test]
#[serial_test::serial]
async fn at_least_once_resends_an_outcome_unknown() -> Result<()> {
    let (entry, cert) = StubBroker::start(|id| publish_error(id, ErrorCode::QuorumTimeout, None))?;
    let cluster = cluster(&entry, build_client_config_with_overrides(cert, 0)?).await?;

    cluster
        .publish_at_least_once(
            "t1",
            "default",
            "orders",
            b"x".to_vec(),
            AckMode::PerMessage,
        )
        .await
        .expect_err("refused every time");

    assert_eq!(entry.publishes(), fast_policy().max_attempts());
    Ok(())
}

/// A subscribe refusal is a [`BrokerError`] with its code and reason, not
/// the debug text of the message it arrived in.
#[tokio::test]
#[serial_test::serial]
async fn a_subscribe_refusal_is_typed() -> Result<()> {
    let (entry, cert) =
        StubBroker::start(|_| error(ErrorCode::ShardUnavailable, Some("not_ready")))?;
    let cluster = Arc::new(cluster(&entry, build_client_config_with_overrides(cert, 1)?).await?);

    let err = cluster
        .subscribe("t1", "default", "orders")
        .await
        .err()
        .expect("refused");

    let broker = err.downcast_ref::<BrokerError>().expect("typed");
    assert_eq!(broker.code, ErrorCode::ShardUnavailable);
    assert_eq!(broker.reason(), Some("not_ready"));
    assert_eq!(
        entry.subscribes(),
        fast_policy().max_attempts(),
        "a shard that stays unready is asked once per attempt, then given up on"
    );
    Ok(())
}

/// **A shard still opening is waited for, not reported.** A promoted leader
/// fences a majority before it serves, and a subscribe that lands in that
/// window must not fail the whole call.
#[tokio::test]
#[serial_test::serial]
async fn a_subscribe_waits_out_a_shard_that_is_still_opening() -> Result<()> {
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (entry, cert) = StubBroker::start(move |_| {
        if asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
            error(ErrorCode::ShardUnavailable, Some("not_ready"))
        } else {
            Message::Subscribed {
                subscription_id: 0,
                start_offset: None,
                live_offset: None,
                queue_capacity: None,
            }
        }
    })?;
    let cluster = Arc::new(cluster(&entry, build_client_config_with_overrides(cert, 1)?).await?);

    cluster
        .subscribe("t1", "default", "orders")
        .await
        .expect("opened once the shard was ready");

    assert_eq!(entry.subscribes(), 3);
    Ok(())
}

/// **A misspelled stream name fails after the ordinary attempts**, whichever
/// call names it. The default policy waits 30 s for a shard whose leader is
/// not ready, and a stream that does not exist never gets one.
#[tokio::test]
#[serial_test::serial]
async fn a_stream_with_no_assignment_is_not_waited_for() -> Result<()> {
    let policy = ReconnectPolicy {
        attempts: None,
        ..fast_policy()
    };
    let attempts = policy.max_attempts();
    let why = Some("not_assigned");
    let ack = AckMode::PerMessage;
    let payload = || b"x".to_vec();

    let (broker, cert) =
        StubBroker::start(move |id| publish_error(id, ErrorCode::ShardUnavailable, why))?;
    let config = build_client_config_with_overrides(cert, 1)?;
    let client =
        Client::connect_with_policy(&[broker.addr], "localhost", config, policy.clone()).await?;
    let asked = |before: usize| broker.publishes() - before;

    let before = broker.publishes();
    let publish = client.publish("t1", "default", "ordres", payload(), ack);
    assert_not_assigned(publish).await;
    assert_eq!(asked(before), attempts, "publish");

    let before = broker.publishes();
    let key = bytes::Bytes::from_static(b"k");
    let publish = client.publish_keyed("t1", "default", "ordres", payload(), key, ack);
    assert_not_assigned(publish).await;
    assert_eq!(asked(before), attempts, "publish_keyed");

    let before = broker.publishes();
    let publish = client.publish_at_least_once("t1", "default", "ordres", payload(), ack);
    assert_not_assigned(publish).await;
    assert_eq!(asked(before), attempts, "publish_at_least_once");

    let (broker, cert) = StubBroker::start(move |_| error(ErrorCode::ShardUnavailable, why))?;
    let config = build_client_config_with_overrides(cert, 1)?;
    let client = Client::connect_with_policy(&[broker.addr], "localhost", config, policy).await?;
    let client = Arc::new(client);
    assert_not_assigned(client.subscribe("t1", "default", "ordres")).await;
    assert_eq!(broker.subscribes(), attempts, "subscribe");
    assert_not_assigned(client.group_ack("t1", "default", "ordres", 0, "g", 0)).await;
    assert_eq!(broker.group_requests(), attempts, "group_ack");
    Ok(())
}

async fn assert_not_assigned<T>(call: impl Future<Output = Result<T>>) {
    let ended = tokio::time::timeout(Duration::from_secs(5), call).await;
    let err = ended.expect("still retrying").err().expect("refused");
    let broker = err.downcast_ref::<BrokerError>().expect("typed");
    assert_eq!(broker.reason(), Some("not_assigned"), "{err:#}");
}

/// A fatal subscribe refusal is not retried.
#[tokio::test]
#[serial_test::serial]
async fn a_fatal_subscribe_refusal_is_not_retried() -> Result<()> {
    let (entry, cert) = StubBroker::start(|_| error(ErrorCode::Forbidden, None))?;
    let cluster = Arc::new(cluster(&entry, build_client_config_with_overrides(cert, 1)?).await?);

    cluster
        .subscribe("t1", "default", "orders")
        .await
        .err()
        .expect("refused");

    assert_eq!(entry.subscribes(), 1);
    Ok(())
}

/// **An owner reached by redirect that turns out to be fenced sends the
/// subscribe back to the entry broker**, which answers from the current
/// assignment, instead of failing on the stale hop.
#[tokio::test]
#[serial_test::serial]
async fn a_fenced_redirect_target_sends_the_subscribe_back() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let old_owner = StubBroker::start_with(server_config.clone(), |_| {
        error(ErrorCode::ShardUnavailable, Some("fenced"))
    })?;
    let old_addr = old_owner.addr.to_string();
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let entry = StubBroker::start_with(server_config, move |_| {
        // First the stale owner, then an answer that shows the second ask.
        if asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            Message::NotLeader {
                node_id: "broker-old".into(),
                addr: Some(old_addr.clone()),
                generation: 1,
            }
        } else {
            error(ErrorCode::Forbidden, None)
        }
    })?;
    let cluster = Arc::new(cluster(&entry, build_client_config_with_overrides(cert, 1)?).await?);

    let err = cluster
        .subscribe("t1", "default", "orders")
        .await
        .err()
        .expect("refused");

    assert_eq!(old_owner.subscribes(), 1);
    assert_eq!(entry.subscribes(), 2, "the entry broker is asked again");
    let broker = err.downcast_ref::<BrokerError>().expect("typed");
    assert_eq!(broker.code, ErrorCode::Forbidden);
    Ok(())
}

/// **A chosen shard is subscribed to on its owner.** The redirect is for that
/// shard, and the shard number travels on both asks.
#[tokio::test]
#[serial_test::serial]
async fn a_chosen_shard_follows_its_own_redirect() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let owner = StubBroker::start_with(server_config.clone(), |_| Message::Subscribed {
        subscription_id: 0,
        start_offset: None,
        live_offset: None,
        queue_capacity: None,
    })?;
    let owner_addr = owner.addr.to_string();
    let entry = StubBroker::start_with(server_config, move |_| Message::NotLeader {
        node_id: "broker-2".into(),
        addr: Some(owner_addr.clone()),
        generation: 1,
    })?;
    let cluster = Arc::new(cluster(&entry, build_client_config_with_overrides(cert, 1)?).await?);

    let subscription = cluster
        .subscribe_shard("t1", "default", "orders", 3, None)
        .await?;

    assert_eq!(entry.subscribed_shards(), [Some(3)]);
    assert_eq!(owner.subscribed_shards(), [Some(3)]);
    assert_eq!(subscription.client().dialled(), owner.addr);
    Ok(())
}

/// **A deadline stops a client that still has attempts left.** The stub
/// refuses every publish with a retryable code, so only the deadline ends the
/// loop. This is `retry.deadline_bounds_an_operation` from the conformance
/// catalogue, against stub brokers.
#[tokio::test]
#[serial_test::serial]
async fn a_deadline_ends_retries_that_the_attempt_budget_would_allow() -> Result<()> {
    let (entry, cert) =
        StubBroker::start(|id| publish_error(id, ErrorCode::ShardUnavailable, Some("fenced")))?;
    let policy = ReconnectPolicy {
        attempts: Some(10_000),
        backoff: Duration::from_millis(50),
        max_backoff: Duration::from_millis(100),
        deadline: Some(Duration::from_millis(600)),
    };
    let cluster = Client::connect_with_policy(
        &[entry.addr],
        "localhost",
        build_client_config_with_overrides(cert, 0)?,
        policy,
    )
    .await?;

    let started = std::time::Instant::now();
    let err = cluster
        .publish_at_least_once(
            "t1",
            "default",
            "orders",
            b"x".to_vec(),
            AckMode::PerMessage,
        )
        .await
        .expect_err("every attempt is refused");

    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}: the deadline did not stop the retries",
        started.elapsed()
    );
    assert!(entry.publishes() > 1, "the deadline left room to retry");
    // The refusal, or the deadline itself when it came during an attempt.
    assert!(
        err.downcast_ref::<BrokerError>().is_some() || err.downcast_ref::<CutShort>().is_some(),
        "neither the refusal nor the deadline: {err:#}"
    );
    Ok(())
}

/// **A broker that stays `not_ready` does not pin the subscribe.** The next
/// attempts ask the other brokers in the book, and one that serves the shard
/// ends the wait.
#[tokio::test]
#[serial_test::serial]
async fn a_subscribe_leaves_a_broker_that_stays_not_ready() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let stuck = StubBroker::start_with(server_config.clone(), |_| {
        error(ErrorCode::ShardUnavailable, Some("not_ready"))
    })?;
    let serving = StubBroker::start_with(server_config, |_| Message::Subscribed {
        subscription_id: 0,
        start_offset: None,
        live_offset: None,
        queue_capacity: None,
    })?;
    let cluster = Arc::new(
        Client::connect_with_policy(
            &[stuck.addr, serving.addr],
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
            fast_policy(),
        )
        .await?,
    );

    cluster
        .subscribe("t1", "default", "orders")
        .await
        .expect("the second broker serves the shard");

    assert_eq!(serving.subscribes(), 1);
    assert!(stuck.subscribes() <= 2, "not asked in a loop");
    Ok(())
}

/// A shard no broker has opened is still given up on after the policy's
/// attempts in total, however many brokers there are to ask.
#[tokio::test]
#[serial_test::serial]
async fn rotating_on_not_ready_stays_within_the_attempts() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let not_ready = || error(ErrorCode::ShardUnavailable, Some("not_ready"));
    let a = StubBroker::start_with(server_config.clone(), move |_| not_ready())?;
    let b = StubBroker::start_with(server_config, move |_| not_ready())?;
    let cluster = Arc::new(
        Client::connect_with_policy(
            &[a.addr, b.addr],
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
            fast_policy(),
        )
        .await?,
    );

    cluster
        .subscribe("t1", "default", "orders")
        .await
        .err()
        .expect("nobody serves it");

    assert_eq!(
        a.subscribes() + b.subscribes(),
        fast_policy().max_attempts()
    );
    assert!(a.subscribes() > 0 && b.subscribes() > 0, "both were asked");
    Ok(())
}
