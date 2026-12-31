//! A sharded subscription whose entry broker dies under every shard's feed.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use felix_wire::{CursorErrorReason, Message, StartPosition};

use super::stub_broker::{STREAM_SHARDS, StubBroker};
use crate::Client;
use crate::cluster::ReconnectPolicy;
use crate::cluster::sharded::{Missed, ShardEvent, ShardedSubscription};
use crate::test_support::{build_client_config_with_overrides, build_server_config};

/// Where every shard's subscription began.
const STARTED: u64 = 3;

/// A broker serving every shard. Resumed at an offset, a shard delivers that
/// one record, standing in for what was written while its feed was down.
/// Opened at the tail, it delivers [`STARTED`] when `deliver_first` is set.
fn broker(server_config: quinn::ServerConfig, deliver_first: bool) -> Result<StubBroker> {
    let stub = StubBroker::start_with(server_config, |_| Message::Subscribed {
        subscription_id: 0,
        start_offset: Some(STARTED),
        live_offset: Some(STARTED),
        queue_capacity: None,
    })?;
    stub.set_events(move |_, start| match start {
        Some(StartPosition::Offset(at)) => vec![event(at)],
        _ if deliver_first => vec![event(STARTED)],
        _ => Vec::new(),
    });
    Ok(stub)
}

fn event(offset: u64) -> Message {
    Message::Event {
        tenant_id: "t1".into(),
        namespace: "default".into(),
        stream: "orders".into(),
        payload: offset.to_string().into_bytes(),
        offset: Some(offset),
    }
}

/// Every shard's record, read until each shard has delivered `per_shard`.
async fn records(
    subscription: &mut ShardedSubscription,
    per_shard: usize,
) -> Result<Vec<(u32, u64)>> {
    let mut delivered = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        while delivered.len() < per_shard * STREAM_SHARDS as usize {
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
    .context("a shard never delivered")??;
    delivered.sort_unstable();
    Ok(delivered)
}

/// Enter through one broker, subscribe to every shard there, kill it, and
/// return what each shard delivered afterwards.
async fn entry_dies(deliver_first: bool) -> Result<Vec<(u32, u64)>> {
    let (server_config, cert) = build_server_config()?;
    let entry = broker(server_config.clone(), deliver_first)?;
    let other = broker(server_config, deliver_first)?;
    let cluster = Arc::new(
        Client::connect_with_policy(
            &[entry.addr, other.addr],
            "localhost",
            build_client_config_with_overrides(cert, 0)?,
            ReconnectPolicy::default(),
        )
        .await?,
    );
    anyhow::ensure!(
        cluster.client().await.dialled() == entry.addr,
        "the client did not enter through the first seed"
    );
    let mut subscription = cluster
        .subscribe_sharded("t1", "default", "orders", Some(StartPosition::Latest))
        .await?;
    anyhow::ensure!(
        other.subscribes() == 0,
        "a shard opened on the other broker"
    );
    if deliver_first {
        let want: Vec<_> = (0..STREAM_SHARDS).map(|shard| (shard, STARTED)).collect();
        assert_eq!(records(&mut subscription, 1).await?, want);
    }

    entry.shut_down();

    let after = records(&mut subscription, 1)
        .await
        .context("after the entry broker died")?;
    assert_eq!(cluster.client().await.dialled(), other.addr);
    Ok(after)
}

/// **Losing the entry broker moves every shard's feed to one that answers.**
/// Each feed was opened on the entry connection, so resubscribing on it
/// again would be refused for as long as the client ran.
#[tokio::test]
#[serial_test::serial]
async fn every_shard_resumes_on_another_broker_when_the_entry_broker_dies_before_delivering()
-> Result<()> {
    let want: Vec<_> = (0..STREAM_SHARDS).map(|shard| (shard, STARTED)).collect();
    assert_eq!(entry_dies(false).await?, want);
    Ok(())
}

/// The same after each shard delivered a record: each resumes after it.
#[tokio::test]
#[serial_test::serial]
async fn every_shard_resumes_after_its_last_record_when_the_entry_broker_dies() -> Result<()> {
    let want: Vec<_> = (0..STREAM_SHARDS)
        .map(|shard| (shard, STARTED + 1))
        .collect();
    assert_eq!(entry_dies(true).await?, want);
    Ok(())
}

/// **A refused redirect during failover keeps a healthy entry connection.**
/// Reconnecting the entry broker just because a redirect target refused the
/// connection tears down a healthy shared connection unnecessarily.
#[tokio::test]
#[serial_test::serial]
async fn a_refused_redirect_during_failover_keeps_a_healthy_entry_connection() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let entry = broker(server_config.clone(), false)?;
    let owner = broker(server_config, false)?;
    let owner_addr = owner.addr.to_string();
    let initial_redirect = Arc::new(AtomicUsize::new(0));
    let failover_redirects = Arc::new(AtomicUsize::new(0));
    let entry_initial = Arc::clone(&initial_redirect);
    let entry_failover = Arc::clone(&failover_redirects);
    let owner_is_down = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entry_sees_down = Arc::clone(&owner_is_down);
    entry.set_subscribe_reply(move |shard, _| {
        if shard.unwrap_or(0) != 0 {
            return None;
        }
        if !entry_sees_down.load(Ordering::SeqCst) {
            entry_initial.fetch_add(1, Ordering::SeqCst);
            return Some(Message::NotLeader {
                node_id: "owner".into(),
                addr: Some(owner_addr.clone()),
                generation: 1,
            });
        }
        if entry_failover.fetch_add(1, Ordering::SeqCst) < 2 {
            return Some(Message::NotLeader {
                node_id: "owner".into(),
                addr: Some(owner_addr.clone()),
                generation: 1,
            });
        }
        None
    });

    let policy = ReconnectPolicy {
        attempts: Some(5),
        backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(20),
        deadline: Some(Duration::from_secs(5)),
    };
    let cluster = Arc::new(
        Client::connect_with_policy(
            &[entry.addr, owner.addr],
            "localhost",
            build_client_config_with_overrides(cert, 0)?,
            policy,
        )
        .await?,
    );
    let entry_before = cluster.client().await;
    assert_eq!(entry_before.dialled(), entry.addr);

    let mut subscription = cluster
        .subscribe_sharded("t1", "default", "orders", Some(StartPosition::Latest))
        .await?;
    assert_eq!(owner.subscribes(), 1, "shard 0 should open on owner");
    let accepted_before = entry.accepted_connections();

    owner_is_down.store(true, Ordering::SeqCst);
    owner.shut_down();

    let mut recovered = false;
    let mut got_record = false;
    tokio::time::timeout(Duration::from_secs(20), async {
        while !(recovered && got_record) {
            match subscription
                .next()
                .await
                .context("the subscription ended")?
            {
                ShardEvent::ShardRecovered { shard: 0 } => recovered = true,
                ShardEvent::Record { shard: 0, event } if event.offset == Some(STARTED) => {
                    got_record = true;
                }
                _ => {}
            }
        }
        anyhow::Ok(())
    })
    .await
    .context("shard 0 never recovered after refused redirects")??;

    assert!(
        failover_redirects.load(Ordering::SeqCst) >= 2,
        "entry should have issued at least two redirects to the dead owner"
    );
    let entry_after = cluster.client().await;
    assert_eq!(entry_after.dialled(), entry.addr);
    assert!(
        Arc::ptr_eq(&entry_before, &entry_after),
        "healthy entry connection was replaced on a refused redirect"
    );
    assert_eq!(
        entry.accepted_connections(),
        accepted_before,
        "healthy entry broker received a new connection during redirect failover"
    );
    Ok(())
}

/// **With every broker down, retries stay bounded and do not leak tasks.**
#[test]
#[serial_test::serial]
fn every_broker_down_retries_boundedly_without_growing_tasks() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let (server_config, cert) = build_server_config()?;
        let entry = broker(server_config.clone(), false)?;
        let other = broker(server_config, false)?;
        let policy = ReconnectPolicy {
            attempts: Some(2),
            backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(20),
            deadline: Some(Duration::from_millis(50)),
        };
        let cluster = Arc::new(
            Client::connect_with_policy(
                &[entry.addr, other.addr],
                "localhost",
                build_client_config_with_overrides(cert, 0)?,
                policy,
            )
            .await?,
        );
        let mut subscription = cluster
            .subscribe_sharded("t1", "default", "orders", Some(StartPosition::Latest))
            .await?;

        entry.shut_down();
        other.shut_down();

        let mut lost = std::collections::BTreeSet::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            while lost.len() < STREAM_SHARDS as usize {
                if let ShardEvent::ShardLost { shard, .. } = subscription
                    .next()
                    .await
                    .context("the subscription ended")?
                {
                    lost.insert(shard);
                }
            }
            anyhow::Ok(())
        })
        .await
        .context("not every shard reported loss")??;

        let handle = tokio::runtime::Handle::current();
        // Quinn holds each refused client dial's EndpointDriver and
        // ConnectionDriver in RFC 9000's 3 * PTO (3 * (smoothed_rtt + 4 * rttvar))
        // draining state (~49 tasks at sub-ms localhost RTT, ~77 under CPU
        // contention jitter, ~160 at RFC 9002's 333ms initial_rtt). Check:
        // 1. Bounded retry rate (active retries, no tight spin loop).
        // 2. Bounded in-flight task plateau across ~25 retry cycles.
        // 3. Exact drain back to zero tasks on teardown.
        tokio::time::sleep(Duration::from_millis(3800)).await;
        let dials_before = entry.refused_connections() + other.refused_connections();
        let mut first_peak = 0;
        for _ in 0..6 {
            first_peak = first_peak.max(handle.metrics().num_alive_tasks());
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
        tokio::time::sleep(Duration::from_millis(2500)).await;
        let mut later_peak = 0;
        for _ in 0..6 {
            later_peak = later_peak.max(handle.metrics().num_alive_tasks());
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
        let dials = (entry.refused_connections() + other.refused_connections()) - dials_before;
        assert!(
            (4..=250).contains(&dials),
            "retry rate out of bounds over 3.2s window: {dials} refused dials"
        );
        assert!(
            first_peak < 320 && later_peak < 320 && later_peak <= first_peak.max(80) + 80,
            "alive tasks grew across retry cycles: {first_peak} -> {later_peak}"
        );

        drop(subscription);
        drop(cluster);
        drop(entry);
        drop(other);
        let cleanup_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        loop {
            let remaining = handle.metrics().num_alive_tasks();
            if remaining == 0 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < cleanup_deadline,
                "{remaining} background task(s) remained alive after teardown"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok(())
    })
}

/// **Dropping a sharded subscription mid-reconnect leaves no leaked tasks.**
#[test]
#[serial_test::serial]
fn dropping_a_sharded_subscription_mid_reconnect_leaves_no_tasks() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let (server_config, cert) = build_server_config()?;
        let entry = broker(server_config.clone(), false)?;
        let other = broker(server_config, false)?;
        let policy = ReconnectPolicy {
            attempts: Some(2),
            backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(20),
            deadline: Some(Duration::from_millis(50)),
        };
        let cluster = Arc::new(
            Client::connect_with_policy(
                &[entry.addr, other.addr],
                "localhost",
                build_client_config_with_overrides(cert, 0)?,
                policy,
            )
            .await?,
        );
        let handle = tokio::runtime::Handle::current();
        let baseline = handle.metrics().num_alive_tasks();

        let mut subscription = cluster
            .subscribe_sharded("t1", "default", "orders", Some(StartPosition::Latest))
            .await?;

        entry.shut_down();
        other.shut_down();

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if matches!(
                    subscription
                        .next()
                        .await
                        .context("the subscription ended")?,
                    ShardEvent::ShardLost { .. }
                ) {
                    return anyhow::Ok(());
                }
            }
        })
        .await
        .context("never observed ShardLost before dropping")??;

        tokio::time::sleep(Duration::from_millis(350)).await;
        drop(subscription);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while handle.metrics().num_alive_tasks() > baseline {
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!(
                    "tasks remained alive after dropping subscription: {} > baseline {}",
                    handle.metrics().num_alive_tasks(),
                    baseline
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    })
}

/// **Resuming below the retained floor after switching brokers reports the gap.**
#[tokio::test]
#[serial_test::serial]
async fn resuming_below_the_retained_floor_after_switching_brokers_reports_the_gap() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let entry = broker(server_config.clone(), false)?;
    let other = StubBroker::start_with(server_config, |_| Message::Subscribed {
        subscription_id: 0,
        start_offset: Some(12),
        live_offset: Some(12),
        queue_capacity: None,
    })?;
    other.set_subscribe_reply(|shard, start| {
        if shard.unwrap_or(0) == 0 && start == Some(StartPosition::Offset(STARTED)) {
            return Some(Message::SubscribeCursorError {
                reason: CursorErrorReason::TooOld,
                requested: STARTED,
                available: 12,
                trim_headers: None,
            });
        }
        None
    });
    other.set_events(|_, start| match start {
        Some(StartPosition::Offset(at)) => vec![event(at)],
        _ => Vec::new(),
    });

    let cluster = Arc::new(
        Client::connect_with_policy(
            &[entry.addr, other.addr],
            "localhost",
            build_client_config_with_overrides(cert, 0)?,
            ReconnectPolicy::default(),
        )
        .await?,
    );
    let mut subscription = cluster
        .subscribe_sharded("t1", "default", "orders", Some(StartPosition::Latest))
        .await?;
    assert_eq!(cluster.client().await.dialled(), entry.addr);

    entry.shut_down();

    let mut saw_gap = false;
    let mut recovered = false;
    let mut saw_12 = false;
    tokio::time::timeout(Duration::from_secs(20), async {
        while !(saw_gap && recovered && saw_12) {
            match subscription
                .next()
                .await
                .context("the subscription ended")?
            {
                ShardEvent::ShardLost { shard: 0, error }
                    if error.missed() == Some(&Missed::Range(STARTED..12)) =>
                {
                    assert!(error.is::<crate::SubscribeCursorError>(), "{error}");
                    saw_gap = true;
                }
                ShardEvent::ShardRecovered { shard: 0 } => recovered = true,
                ShardEvent::Record { shard: 0, event } if event.offset == Some(12) => {
                    saw_12 = true;
                }
                _ => {}
            }
        }
        anyhow::Ok(())
    })
    .await
    .context("never observed floor gap, recovery, and record 12 on shard 0")??;
    assert_eq!(cluster.client().await.dialled(), other.addr);
    Ok(())
}
