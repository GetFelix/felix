//! The same checks through `felix-client`, the reference client.

use std::time::Duration;

use anyhow::{Result, anyhow};
use bytes::Bytes;
use felix_client::{Connection, Subscription};
use felix_wire::{AckMode, StartPosition};
use rustls::pki_types::CertificateDer;

use super::checks::{
    CACHE_TTL, PAST_CACHE_TTL, ensure_cache_expired, ensure_cache_value, ensure_client_event,
};
use super::fixture::{AuthFixture, build_client_config};

/// A durable stream of its own, so the range checks know every offset in it.
pub(crate) const RANGE_STREAM: &str = "ranged";

pub(crate) async fn run_client_pubsub(
    addr: std::net::SocketAddr,
    cert: CertificateDer<'static>,
    auth: &AuthFixture,
) -> Result<()> {
    println!("Running client pub/sub checks...");
    let client = Connection::connect(addr, "localhost", build_client_config(cert, auth)?).await?;
    let mut subscription = client.subscribe("t1", "default", "conformance").await?;
    let publisher = client.publisher().await?;
    publisher
        .publish(
            "t1",
            "default",
            "conformance",
            b"client-alpha".to_vec(),
            AckMode::None,
        )
        .await?;
    let event = subscription
        .next_event()
        .await?
        .ok_or_else(|| anyhow!("client subscription ended early"))?;
    ensure_client_event(&event.payload, Bytes::from_static(b"client-alpha"))?;
    publisher.finish().await?;
    Ok(())
}

pub(crate) async fn run_client_cache(
    addr: std::net::SocketAddr,
    cert: CertificateDer<'static>,
    auth: &AuthFixture,
) -> Result<()> {
    println!("Running client cache checks...");
    let client = Connection::connect(addr, "localhost", build_client_config(cert, auth)?).await?;
    client
        .cache_put(
            "t1",
            "default",
            "primary",
            "client-key",
            Bytes::from_static(b"value"),
            Some(CACHE_TTL.as_millis() as u64),
        )
        .await?;
    let value = client
        .cache_get("t1", "default", "primary", "client-key")
        .await?;
    ensure_cache_value(
        value.clone(),
        Bytes::from_static(b"value"),
        "client cache get",
    )?;
    tokio::time::sleep(PAST_CACHE_TTL).await;
    let expired = client
        .cache_get("t1", "default", "primary", "client-key")
        .await?;
    ensure_cache_expired(expired, "client cache entry should be expired")?;

    // Delete reports what it removed, and removes it.
    client
        .cache_put(
            "t1",
            "default",
            "primary",
            "doomed",
            Bytes::from_static(b"gone soon"),
            None,
        )
        .await?;
    let removed = client
        .cache_delete("t1", "default", "primary", "doomed")
        .await?;
    ensure_cache_value(
        removed,
        Bytes::from_static(b"gone soon"),
        "client cache delete should report the value it removed",
    )?;
    let after = client
        .cache_get("t1", "default", "primary", "doomed")
        .await?;
    ensure_cache_expired(after, "a deleted key should read as absent")?;

    // Deleting what is not there is an answer, not a failure.
    let missing = client
        .cache_delete("t1", "default", "primary", "never-written")
        .await?;
    ensure_cache_expired(missing, "deleting a missing key should report nothing")?;
    Ok(())
}

/// A subscription with an end delivers `[start, end)` and then says it
/// reached its end, whether the range is in the log or filled later.
pub(crate) async fn run_client_range(
    addr: std::net::SocketAddr,
    cert: CertificateDer<'static>,
    auth: &AuthFixture,
) -> Result<()> {
    println!("Running client range checks...");
    let client = Connection::connect(addr, "localhost", build_client_config(cert, auth)?).await?;
    let publisher = client.publisher().await?;
    let publish = |payload: &'static [u8]| {
        let publisher = &publisher;
        async move {
            publisher
                .publish(
                    "t1",
                    "default",
                    RANGE_STREAM,
                    payload.to_vec(),
                    AckMode::PerMessage,
                )
                .await
        }
    };
    // The last is past the range's end, so delivering it would overrun.
    for payload in [&b"range-0"[..], b"range-1", b"range-2", b"range-past"] {
        publish(payload).await?;
    }
    // Where they landed: the stream is this check's alone.
    let mut all = client
        .subscribe_from("t1", "default", RANGE_STREAM, Some(StartPosition::Earliest))
        .await?;
    let mut landed = Vec::new();
    while landed.len() < 4 {
        let event = tokio::time::timeout(Duration::from_secs(10), all.next_event())
            .await
            .map_err(|_| anyhow!("the published records did not arrive"))??
            .ok_or_else(|| anyhow!("the subscription ended early"))?;
        landed.push(
            event
                .offset
                .ok_or_else(|| anyhow!("a durable stream delivered an event without an offset"))?,
        );
    }
    drop(all);
    let (first, last, past) = (landed[0], landed[2], landed[3]);

    let mut in_log = client
        .subscribe_range(
            "t1",
            "default",
            RANGE_STREAM,
            0,
            StartPosition::Offset(first),
            last + 1,
        )
        .await?;
    ensure_range(&mut in_log, first, last + 1, "a range in the log").await?;

    let tail = past + 1;
    let mut ahead = client
        .subscribe_range(
            "t1",
            "default",
            RANGE_STREAM,
            0,
            StartPosition::Offset(tail),
            tail + 2,
        )
        .await?;
    for payload in [&b"later-0"[..], b"later-1", b"later-2"] {
        publish(payload).await?;
    }
    ensure_range(&mut ahead, tail, tail + 2, "a range past the tail").await?;

    let mut empty = client
        .subscribe_range(
            "t1",
            "default",
            RANGE_STREAM,
            0,
            StartPosition::Offset(tail),
            tail,
        )
        .await?;
    ensure_range(&mut empty, tail, tail, "an empty range").await?;

    // Without an end there is none to reach.
    let open = client
        .subscribe_from("t1", "default", RANGE_STREAM, Some(StartPosition::Latest))
        .await?;
    if open.reached_end() {
        return Err(anyhow!(
            "a subscription without an end reports reaching one"
        ));
    }
    publisher.finish().await?;
    Ok(())
}

async fn ensure_range(range: &mut Subscription, start: u64, end: u64, what: &str) -> Result<()> {
    let mut offsets = Vec::new();
    while let Some(event) = tokio::time::timeout(Duration::from_secs(10), range.next_event())
        .await
        .map_err(|_| anyhow!("{what}: did not end"))??
    {
        offsets.push(
            event
                .offset
                .ok_or_else(|| anyhow!("{what}: an event has no offset"))?,
        );
    }
    let expected: Vec<u64> = (start..end).collect();
    if offsets != expected {
        return Err(anyhow!(
            "{what}: delivered {offsets:?}, expected {expected:?}"
        ));
    }
    if !range.reached_end() {
        return Err(anyhow!("{what}: ended without reaching its end"));
    }
    Ok(())
}
