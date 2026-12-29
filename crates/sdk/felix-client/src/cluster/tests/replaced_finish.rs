//! `finish` and the connections the client has replaced.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use felix_wire::{AckMode, Message};
use rustls::pki_types::CertificateDer;

use super::connections::{default_config, policy};
use super::stub_broker::StubBroker;
use crate::cluster::Client;
use crate::config::ClientConfig;
use crate::test_support::build_server_config;

const TEST_LIMIT: Duration = Duration::from_secs(10);

fn publish_ok(id: u64) -> Message {
    Message::PublishOk {
        request_id: id,
        offset: None,
    }
}

fn two_brokers() -> Result<(StubBroker, StubBroker, CertificateDer<'static>)> {
    let (server_config, cert) = build_server_config()?;
    let a = StubBroker::start_with(server_config.clone(), publish_ok)?;
    let b = StubBroker::start_with(server_config, publish_ok)?;
    Ok((a, b, cert))
}

async fn connect(a: &StubBroker, b: &StubBroker, config: ClientConfig) -> Result<Arc<Client>> {
    let client =
        Client::connect_with_policy(&[a.addr, b.addr], "localhost", config, policy()).await?;
    assert_eq!(client.client().await.dialled(), a.addr);
    Ok(Arc::new(client))
}

async fn publish(client: &Client, payload: &str, ack: AckMode) -> Result<Option<u64>> {
    client
        .publish("t1", "default", "orders", payload.into(), ack)
        .await
}

async fn replace(client: &Client) -> Result<()> {
    let failed = client.client().await;
    client.reconnect(&failed).await
}

fn payloads(broker: &StubBroker) -> Vec<Vec<u8>> {
    let batches = broker.batches().into_iter();
    batches
        .flat_map(|(_, payloads)| payloads)
        .map(|payload| payload.to_vec())
        .collect()
}

/// **`finish` waits for a replaced connection, and ends publishing.**
#[tokio::test]
async fn finish_flushes_a_replaced_connection() -> Result<()> {
    let (a, b, cert) = two_brokers()?;
    let client = connect(&a, &b, default_config(cert)?).await?;
    // Kept, as a cached shard owner keeps it.
    let old = client.client().await;
    let producer = client.idempotent_producer().await?;
    producer
        .publish("t1", "default", "orders", b"sequenced".to_vec())
        .await?;
    a.hold_unacked();
    publish(&client, "first", AckMode::None).await?;
    replace(&client).await?;
    publish(&client, "second", AckMode::None).await?;

    let finishing = Arc::clone(&client);
    let finish = tokio::spawn(async move { finishing.finish().await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!finish.is_finished(), "the old broker has not taken it yet");
    a.release_unacked();
    tokio::time::timeout(TEST_LIMIT, finish).await???;

    assert_eq!(payloads(&a), [b"sequenced".to_vec(), b"first".to_vec()]);
    assert_eq!(payloads(&b), [b"second".to_vec()]);
    // Again and again: a failed publish must not reconnect into a new life.
    for ack in [AckMode::None, AckMode::None, AckMode::PerBatch] {
        publish(&client, "late", ack)
            .await
            .expect_err("publishing has ended");
    }
    client
        .publish_at_least_once("t1", "default", "orders", b"late".to_vec(), AckMode::None)
        .await
        .expect_err("publishing has ended");
    let started = std::time::Instant::now();
    let err = producer
        .publish("t1", "default", "orders", b"late".to_vec())
        .await
        .expect_err("publishing has ended");
    assert!(!crate::outcome_unknown(&err), "{err:#}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "producer retried after finish: {:?}",
        started.elapsed()
    );
    old.publisher_handle()
        .publish("t1", "default", "orders", b"late".to_vec(), AckMode::None)
        .await
        .expect_err("the replaced connection is closed to publishes");
    Ok(())
}

/// **A replaced broker that no longer answers fails `finish`, in time.**
#[tokio::test]
async fn finish_errors_when_a_replaced_broker_no_longer_answers() -> Result<()> {
    let (a, b, cert) = two_brokers()?;
    let mut config = default_config(cert)?;
    config.finish_timeout = Duration::from_millis(300);
    let client = connect(&a, &b, config).await?;
    a.hold_unacked();
    publish(&client, "stuck", AckMode::None).await?;
    replace(&client).await?;

    for _ in 0..2 {
        let err = tokio::time::timeout(TEST_LIMIT, client.finish())
            .await
            .expect("finish hung")
            .expect_err("nothing took the record");
        assert!(format!("{err:#}").contains("timed out"), "{err:#}");
        assert!(format!("{err:#}").contains("unknown"), "{err:#}");
        assert!(crate::outcome_unknown(&err), "{err:#}");
    }
    Ok(())
}

/// **A lost connection replaced by the next dial is not forgotten.**
#[tokio::test]
async fn finish_errors_for_records_on_a_lost_connection() -> Result<()> {
    let (a, b, cert) = two_brokers()?;
    let client = connect(&a, &b, default_config(cert)?).await?;
    a.hold_unacked();
    publish(&client, "lost", AckMode::None).await?;
    let old = client.client().await;
    a.drop_connections();
    while old.is_usable() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(old);
    let fresh = client.connect_to(a.addr).await?;
    assert!(fresh.is_usable());

    let err = tokio::time::timeout(TEST_LIMIT, client.finish())
        .await?
        .expect_err("the record never arrived");
    assert!(crate::outcome_unknown(&err), "{err:#}");
    Ok(())
}

/// **Publishes that waited for their acks leave nothing to report.**
#[tokio::test]
async fn a_lost_connection_that_only_took_acked_publishes_does_not_fail_finish() -> Result<()> {
    let (a, b, cert) = two_brokers()?;
    let client = connect(&a, &b, default_config(cert)?).await?;
    publish(&client, "acked", AckMode::PerBatch).await?;
    a.shut_down();
    replace(&client).await?;

    tokio::time::timeout(TEST_LIMIT, client.finish()).await??;
    Ok(())
}

/// **Replaced connections do not pile up.**
#[tokio::test]
async fn replaced_connections_are_let_go() -> Result<()> {
    let (a, b, cert) = two_brokers()?;
    let client = connect(&a, &b, default_config(cert)?).await?;
    for _ in 0..4 {
        publish(&client, "x", AckMode::None).await?;
        replace(&client).await?;
    }
    let released = async {
        while client.nodes.retired_count().await > 0 || a.live_connections() > 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(TEST_LIMIT, released)
        .await
        .expect("replaced connections are still held");
    client.finish().await?;
    assert_eq!(payloads(&a).len() + payloads(&b).len(), 4);
    Ok(())
}

/// **`finish` stops an in-flight `publish_at_least_once` retry from
/// reconnecting onto a fresh, unflushed connection.**
#[tokio::test]
async fn publish_at_least_once_caught_by_finish_does_not_reconnect_and_succeed() -> Result<()> {
    let (a, b, cert) = two_brokers()?;
    let mut slow_policy = policy();
    slow_policy.backoff = Duration::from_millis(250);
    slow_policy.max_backoff = Duration::from_millis(250);
    slow_policy.attempts = Some(5);
    let client = Arc::new(
        Client::connect_with_policy(
            &[a.addr, b.addr],
            "localhost",
            default_config(cert)?,
            slow_policy,
        )
        .await?,
    );
    let dialled = client.client().await.dialled();
    let (first, second) = if dialled == a.addr {
        (&a, &b)
    } else {
        (&b, &a)
    };

    // Kill the active broker so the first attempt fails and enters backoff before reconnecting.
    let old = client.client().await;
    first.shut_down();
    while old.is_usable() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(old);

    let publishing = Arc::clone(&client);
    let retrying = tokio::spawn(async move {
        publishing
            .publish_at_least_once("t1", "default", "orders", b"late".to_vec(), AckMode::None)
            .await
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    // Finish ends publishing while the retry is backing off.
    let _ = tokio::time::timeout(TEST_LIMIT, client.finish()).await?;

    let err = tokio::time::timeout(TEST_LIMIT, retrying)
        .await
        .expect("retrying publish hung")?
        .expect_err("publish_at_least_once must not succeed after finish");
    assert!(format!("{err:#}").contains("finished"), "{err:#}");
    assert!(
        payloads(second).is_empty(),
        "nothing may be sent onto a new connection after finish"
    );
    Ok(())
}
