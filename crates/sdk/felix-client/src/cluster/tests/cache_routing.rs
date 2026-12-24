//! Where a [`Client`]'s cache requests go, against stub brokers.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use felix_wire::{AckMode, ErrorCode, ErrorDetail, Message, ShardOwner};

use super::stub_broker::{STREAM_SHARDS, StubBroker};
use crate::cluster::{Client, ReconnectPolicy};
use crate::test_support::{build_client_config_with_overrides, build_server_config};

fn fast_policy() -> ReconnectPolicy {
    ReconnectPolicy {
        attempts: Some(2),
        backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(1),
        deadline: None,
    }
}

fn success(_: u64) -> Message {
    Message::Ok
}

/// An entry broker that says `owner` owns a one-shard cache, and the owner.
fn entry_and_owner(
    owner_script: impl Fn(u64) -> Message + Send + Sync + 'static,
) -> Result<(
    StubBroker,
    StubBroker,
    rustls::pki_types::CertificateDer<'static>,
)> {
    entry_and_owner_advertised(owner_script, |owner| owner.to_string())
}

/// [`entry_and_owner`], with the owner advertising whatever `advertise` makes
/// of its address.
fn entry_and_owner_advertised(
    owner_script: impl Fn(u64) -> Message + Send + Sync + 'static,
    advertise: impl Fn(std::net::SocketAddr) -> String,
) -> Result<(
    StubBroker,
    StubBroker,
    rustls::pki_types::CertificateDer<'static>,
)> {
    let (server_config, cert) = build_server_config()?;
    let owner = StubBroker::start_with(server_config.clone(), owner_script)?;
    let entry = StubBroker::start_with(server_config, success)?;
    entry.set_cache_owners(vec![ShardOwner {
        shard: 0,
        node_id: Some("broker-2".into()),
        addr: Some(advertise(owner.addr)),
        generation: 1,
        unavailable: None,
    }]);
    Ok((entry, owner, cert))
}

/// **An owner that advertises a name is resolved and reached**, rather than
/// dropped for not parsing as an address. The name is also what its
/// certificate is checked against, and the stub's says `localhost`.
#[tokio::test]
#[serial_test::serial]
async fn an_owner_advertised_by_name_is_reached() -> Result<()> {
    let (entry, owner, cert) =
        entry_and_owner_advertised(success, |addr| format!("localhost:{}", addr.port()))?;
    let cluster = Client::connect_with_policy(
        &[entry.addr],
        "localhost",
        build_client_config_with_overrides(cert, 1)?,
        fast_policy(),
    )
    .await?;

    cluster
        .cache_put("t1", "default", "sessions", "alice", "v".into(), None)
        .await?;

    assert_eq!(owner.cache_requests(), 1);
    assert_eq!(entry.cache_requests(), 0);
    Ok(())
}

/// A name that does not resolve leaves the request with the entry broker.
#[tokio::test]
#[serial_test::serial]
async fn an_owner_whose_name_does_not_resolve_is_skipped() -> Result<()> {
    let (entry, owner, cert) =
        entry_and_owner_advertised(success, |_| "felix-absent.invalid:5000".to_string())?;
    let cluster = Client::connect_with_policy(
        &[entry.addr],
        "localhost",
        build_client_config_with_overrides(cert, 1)?,
        fast_policy(),
    )
    .await?;

    cluster
        .cache_put("t1", "default", "sessions", "alice", "v".into(), None)
        .await?;

    assert_eq!(owner.cache_requests(), 0);
    assert_eq!(entry.cache_requests(), 1);
    Ok(())
}

/// **A cache request goes straight to the shard's owner.** The entry broker
/// is asked who owns the cache, once, and then carries nothing.
#[tokio::test]
#[serial_test::serial]
async fn a_cache_request_goes_to_the_owner() -> Result<()> {
    let (entry, owner, cert) = entry_and_owner(success)?;
    let cluster = Client::connect_with_policy(
        &[entry.addr],
        "localhost",
        build_client_config_with_overrides(cert, 1)?,
        fast_policy(),
    )
    .await?;

    cluster
        .cache_put("t1", "default", "sessions", "alice", "v".into(), None)
        .await?;
    let value = cluster
        .cache_get("t1", "default", "sessions", "alice")
        .await?;

    assert_eq!(value.as_deref(), Some(&b"stub"[..]));
    assert_eq!(owner.cache_requests(), 2);
    assert_eq!(entry.cache_requests(), 0);
    Ok(())
}

/// **An owner that says it no longer serves the shard is forgotten and the
/// put goes through the entry broker.** It applied nothing, so sending it on
/// cannot apply it twice.
#[tokio::test]
#[serial_test::serial]
async fn an_owner_that_lost_the_shard_sends_the_put_through_the_entry() -> Result<()> {
    let (entry, owner, cert) = entry_and_owner(|_| Message::Error {
        message: "moved".into(),
        code: Some(ErrorCode::ShardUnavailable),
        retry: Some(ErrorCode::ShardUnavailable.default_retry()),
        detail: Some(ErrorDetail {
            reason: Some("not_assigned".into()),
            ..ErrorDetail::default()
        }),
    })?;
    let cluster = Client::connect_with_policy(
        &[entry.addr],
        "localhost",
        build_client_config_with_overrides(cert, 1)?,
        fast_policy(),
    )
    .await?;

    cluster
        .cache_put("t1", "default", "sessions", "alice", "v".into(), None)
        .await?;

    assert_eq!(owner.cache_requests(), 1);
    assert_eq!(entry.cache_requests(), 1);
    Ok(())
}

/// **An owner that would not read an oversized put still takes the next one.**
/// The refusal ends the cache stream, so another is opened in its place.
#[tokio::test]
#[serial_test::serial]
async fn an_oversized_put_does_not_spoil_the_owner() -> Result<()> {
    let (entry, owner, cert) = entry_and_owner(success)?;
    owner.limit_frames(16 * 1024);
    let cluster = Client::connect_with_policy(
        &[entry.addr],
        "localhost",
        build_client_config_with_overrides(cert, 1)?,
        fast_policy(),
    )
    .await?;
    let err = cluster
        .cache_put(
            "t1",
            "default",
            "sessions",
            "alice",
            vec![0; 64 * 1024].into(),
            None,
        )
        .await
        .expect_err("the owner does not read it");
    let refusal = err.downcast_ref::<crate::BrokerError>().expect("coded");
    assert_eq!(refusal.code, ErrorCode::LimitExceeded);
    for _ in 0..16 {
        cluster
            .cache_put("t1", "default", "sessions", "alice", "v".into(), None)
            .await?;
    }
    assert_eq!(owner.cache_requests(), 16);
    assert_eq!(entry.cache_requests(), 0);
    Ok(())
}

/// **A put too large to read replaces its stream and not the connection.**
/// Publishes hold that connection too, and `finish` only reaches the ones the
/// client still holds, so publishes on a replaced one would not be flushed.
#[tokio::test]
#[serial_test::serial]
async fn an_oversized_put_keeps_the_publishes_finish_must_flush() -> Result<()> {
    for owned in [true, false] {
        let (entry, owner, cert) = entry_and_owner(success)?;
        let broker = if owned { &owner } else { &entry };
        broker.limit_frames(16 * 1024);
        // Under the stream's width, or publishes stay with the entry broker.
        let shards = if owned { STREAM_SHARDS } else { 0 };
        let owners = (0..shards).map(|shard| ShardOwner {
            shard,
            node_id: Some("broker-2".into()),
            addr: Some(owner.addr.to_string()),
            generation: 1,
            unavailable: None,
        });
        entry.set_cache_owners(owners.collect());
        let cluster = Client::connect_with_policy(
            &[entry.addr],
            "localhost",
            build_client_config_with_overrides(cert, 1)?,
            fast_policy(),
        )
        .await?;
        let publish = async |payload: &str| {
            let payload = payload.as_bytes().to_vec();
            cluster
                .publish("t1", "default", "orders", payload, AckMode::None)
                .await
        };

        publish("before").await?;
        let held = cluster.connect_to(broker.addr).await?;
        cluster
            .cache_put("t1", "default", "c", "k", vec![0; 64 * 1024].into(), None)
            .await
            .expect_err("the broker does not read it");
        assert!(
            Arc::ptr_eq(&held, &cluster.connect_to(broker.addr).await?),
            "owned {owned}: the connection was replaced"
        );
        publish("after").await?;
        cluster.finish().await?;

        // The stub reads a stream on its own time.
        let deadline = Instant::now() + Duration::from_secs(5);
        while broker.batches().len() < 2 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let sent: Vec<_> = broker.batches().into_iter().map(|(_, sent)| sent).collect();
        assert_eq!(sent, [["before"], ["after"]], "owned {owned}");
        assert!(publish("late").await.is_err(), "owned {owned}: not ended");
    }
    Ok(())
}
