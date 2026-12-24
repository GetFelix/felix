//! A sharded subscription whose feeds are lost before they delivered anything.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use felix_wire::{CursorErrorReason, Message, StartPosition};
use rustls::pki_types::CertificateDer;

use super::stub_broker::{STREAM_SHARDS, StubBroker};
use crate::Client;
use crate::cluster::ReconnectPolicy;
use crate::cluster::sharded::{Missed, ShardEvent, ShardOffsets, ShardedSubscription};
use crate::test_support::build_client_config_with_overrides;

/// Where every shard's subscription began.
const STARTED: u64 = 7;

fn event(offset: u64) -> Message {
    Message::Event {
        tenant_id: "t1".into(),
        namespace: "default".into(),
        stream: "orders".into(),
        payload: offset.to_string().into_bytes(),
        offset: Some(offset),
    }
}

async fn connect(stub: &StubBroker, cert: CertificateDer<'static>) -> Result<Arc<Client>> {
    let config = build_client_config_with_overrides(cert, 0)?;
    let policy = ReconnectPolicy::default();
    let client = Client::connect_with_policy(&[stub.addr], "localhost", config, policy).await?;
    Ok(Arc::new(client))
}

fn started(start_offset: Option<u64>) -> Message {
    Message::Subscribed {
        subscription_id: 0,
        start_offset,
        live_offset: start_offset,
        queue_capacity: None,
    }
}

/// A stub whose shards each start at [`STARTED`] and, resumed at an offset,
/// deliver that one record. `refuse_at` is the subscribe (counting from 0) it
/// answers as a cursor below the oldest retained offset, 12.
async fn subscribed(refuse_at: Option<usize>) -> Result<(StubBroker, ShardedSubscription)> {
    let calls = Arc::new(AtomicUsize::new(0));
    let (stub, cert) = StubBroker::start(move |_| {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        if Some(call) == refuse_at {
            return Message::SubscribeCursorError {
                reason: CursorErrorReason::TooOld,
                requested: STARTED,
                available: 12,
                trim_headers: None,
            };
        }
        started(Some(STARTED))
    })?;
    stub.set_events(|_, start| match start {
        Some(StartPosition::Offset(at)) => vec![event(at)],
        _ => Vec::new(),
    });
    let subscription = connect(&stub, cert)
        .await?
        .subscribe_sharded("t1", "default", "orders", Some(StartPosition::Latest))
        .await?;
    Ok((stub, subscription))
}

/// **A feed lost before its first record resumes where it began.** Resuming
/// at the tail would skip what was written while the shard was being
/// re-established, so the whole stream would read as silent.
#[tokio::test]
#[serial_test::serial]
async fn a_feed_lost_before_any_record_resumes_where_it_started() -> Result<()> {
    let (stub, mut subscription) = subscribed(None).await?;
    stub.drop_connections();

    let mut delivered = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        while delivered.len() < STREAM_SHARDS as usize {
            let next = subscription
                .next()
                .await
                .context("the subscription ended")?;
            if let ShardEvent::Record { shard, event } = next {
                delivered.push((shard, event.offset.context("offset")?));
            }
        }
        anyhow::Ok(())
    })
    .await
    .context("a shard resumed past the records written while it was lost")??;

    delivered.sort_unstable();
    let want: Vec<_> = (0..STREAM_SHARDS).map(|shard| (shard, STARTED)).collect();
    assert_eq!(delivered, want);
    Ok(())
}

/// **A resume below the retained floor is reported, not retried forever.**
/// The refused shard says what was skipped and carries on from the oldest
/// retained offset.
#[tokio::test]
#[serial_test::serial]
async fn a_resume_below_the_retained_floor_is_reported_and_continues_at_the_floor() -> Result<()> {
    // Subscribes 0 to 3 open the shards; 4 is the first resume.
    let (stub, mut subscription) = subscribed(Some(STREAM_SHARDS as usize)).await?;
    stub.drop_connections();

    let (mut skipped, mut at_floor) = (false, false);
    tokio::time::timeout(Duration::from_secs(20), async {
        while !(skipped && at_floor) {
            match subscription
                .next()
                .await
                .context("the subscription ended")?
            {
                ShardEvent::ShardLost { error, .. }
                    if error.missed() == Some(&Missed::Range(STARTED..12)) =>
                {
                    assert!(error.is::<crate::SubscribeCursorError>(), "{error}");
                    let end = "; resuming at 12, records before it are skipped";
                    assert!(error.to_string().ends_with(end), "{error}");
                    skipped = true
                }
                ShardEvent::Record { event, .. } if event.offset == Some(12) => at_floor = true,
                ShardEvent::ShardLost { error, .. } => assert_eq!(error.missed(), None),
                _ => {}
            }
        }
        anyhow::Ok(())
    })
    .await
    .context("the refused shard was neither reported nor resumed")??;
    Ok(())
}

/// **A shard that delivered nothing still says where it began.** Left out, a
/// restart would skip what was written to it since, or replay its history.
#[tokio::test]
#[serial_test::serial]
async fn every_shard_can_be_resumed_before_it_delivers() -> Result<()> {
    let (stub, mut subscription) = subscribed(None).await?;
    let want: ShardOffsets = (0..STREAM_SHARDS).map(|shard| (shard, STARTED)).collect();
    assert_eq!(subscription.resume_offsets(), want);
    assert!(subscription.positions().is_empty());

    // One shard delivers its record, so only that shard moves on.
    stub.drop_connections();
    let moved = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match subscription.next().await {
                Some(ShardEvent::Record { shard, .. }) => return shard,
                Some(_) => {}
                None => panic!("the subscription ended"),
            }
        }
    })
    .await?;
    let mut want = want;
    want.insert(moved, STARTED + 1);
    assert_eq!(subscription.resume_offsets(), want);
    Ok(())
}

/// A resume offset is the first one wanted, and `positions` the last one seen.
#[tokio::test]
#[serial_test::serial]
async fn resuming_starts_at_the_resume_offset() -> Result<()> {
    let (stub, cert) = StubBroker::start(|_| started(None))?;
    let client = connect(&stub, cert).await?;
    let from = ShardOffsets::from([(0, 0), (1, 9)]);
    let subscription = client
        .subscribe_sharded_from("t1", "default", "orders", from, Some(StartPosition::Latest))
        .await?;
    assert_eq!(subscription.positions(), ShardOffsets::from([(1, 8)]));
    let mut starts = stub.subscribe_starts();
    starts.sort_by_key(|(shard, _)| *shard);
    assert_eq!(starts[0].1, Some(StartPosition::Offset(0)));
    assert_eq!(starts[1].1, Some(StartPosition::Offset(9)));
    assert_eq!(starts[2].1, Some(StartPosition::Latest));
    Ok(())
}

/// The refusal of one shard is the cause of the failed call, so the caller can
/// act on it.
#[tokio::test]
#[serial_test::serial]
async fn a_refused_start_offset_keeps_its_type() -> Result<()> {
    let err = subscribed(Some(2))
        .await
        .err()
        .context("a refused shard must fail the call")?;
    let cursor = err
        .downcast_ref::<crate::SubscribeCursorError>()
        .context("the cursor error")?;
    assert_eq!(cursor.available, 12);
    assert!(
        format!("{err:#}").contains("silently incomplete"),
        "{err:#}"
    );
    Ok(())
}

/// Without an offset there is nothing to resume from, so losing the shard loses
/// records, and the notice says so.
#[tokio::test]
#[serial_test::serial]
async fn a_shard_without_offsets_reports_a_miss() -> Result<()> {
    let (stub, cert) = StubBroker::start(|_| started(None))?;
    let mut subscription = connect(&stub, cert)
        .await?
        .subscribe_sharded("t1", "default", "orders", Some(StartPosition::Latest))
        .await?;
    assert!(subscription.resume_offsets().is_empty());
    stub.drop_connections();
    let next = tokio::time::timeout(Duration::from_secs(20), subscription.next()).await?;
    let Some(ShardEvent::ShardLost { error, .. }) = next else {
        anyhow::bail!("expected a loss, got {next:?}");
    };
    assert_eq!(error.missed(), Some(&Missed::Unknown));
    Ok(())
}
