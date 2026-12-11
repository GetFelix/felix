//! Heartbeats sent together: how many messages idle groups cost a broker,
//! and the lease under the wait. See `docs/per-shard-raft.md`, "Heartbeats
//! sent together".

use std::sync::atomic::Ordering::Relaxed;

use openraft::Instant as _;
use openraft::async_runtime::watch::WatchReceiver;

use super::commit::led_with;
use super::*;

/// Messages a second each broker sends while `groups` groups sit idle,
/// heartbeating at the short gap, with heartbeats held for `window`.
async fn messages_per_broker_second(groups: u32, window: Duration) -> f64 {
    let timers = RuntimeConfig {
        // Every heartbeat at the short gap, so the count does not hang on
        // when the groups slow down.
        idle_heartbeat: timers().heartbeat,
        beat_window: window,
        ..timers()
    };
    let mut cluster = Cluster::with(timers, true);
    for n in 0..groups {
        cluster.form(n).await;
    }
    // Past the elections and their first appends.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let start = cluster.net.messages();
    let began = std::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let sent = cluster.net.messages() - start;
    let rate = sent as f64 / began.elapsed().as_secs_f64() / BROKERS.len() as f64;
    cluster.stop().await;
    rate
}

/// The count behind the change: Raft messages per broker per second at a
/// number of idle groups, with heartbeats each on their own and together.
/// `FELIX_TEST_BEAT_GROUPS` sets the number of groups.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_groups_cost_a_broker_fewer_messages_with_heartbeats_together() {
    let groups = std::env::var("FELIX_TEST_BEAT_GROUPS")
        .ok()
        .and_then(|groups| groups.parse().ok())
        .unwrap_or(24);
    let alone = messages_per_broker_second(groups, Duration::ZERO).await;
    let together = messages_per_broker_second(groups, Duration::from_millis(1)).await;
    println!(
        "{groups} idle groups: {alone:.0} messages/s per broker alone, {together:.0} together"
    );
    assert!(
        together * 4.0 < alone,
        "{together:.0}/s together is not well under {alone:.0}/s alone"
    );
}

/// The lease counts from when openraft handed a heartbeat off, before it
/// waited for others: with every answer from a heartbeat that waited the
/// window, the lease is always at least the window old. A follower's
/// promise starts when it takes the heartbeat, after the wait, so the wait
/// only shortens the lease against that promise and never lengthens it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lease_is_no_younger_than_the_heartbeat_wait() {
    // Far longer than any real window, so the age shows above the noise.
    let window = Duration::from_millis(80);
    let timers = RuntimeConfig {
        beat_window: window,
        ..timers()
    };
    let led = led_with(timers).await;
    let member = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    // Only heartbeats go out from here: no write waits for an answer.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let beats = led.cluster.net.batched_beats.load(Relaxed);
    let mut answers = 0;
    let mut newest = None;
    let until = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < until {
        let acked = member.raft().metrics().borrow_watched().last_quorum_acked;
        let acked = acked.expect("the leader was answered");
        let age = acked.elapsed();
        assert!(
            age >= window,
            "a heartbeat that waited {window:?} made the lease {age:?} old"
        );
        if newest != Some(acked) {
            newest = Some(acked);
            answers += 1;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(answers > 3, "only {answers} answers came back");
    assert!(
        led.cluster.net.batched_beats.load(Relaxed) > beats,
        "no heartbeat waited"
    );
    // The lease still holds: the wait is well inside it.
    assert!(
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .admit_local_ack(led.term)
            .is_ok(),
        "the lease lapsed under a {window:?} wait"
    );
    let mut cluster = led.cluster;
    cluster.stop().await;
}

/// A commit-only append goes at once, not in a heartbeat batch (#3687).
/// The answers from a follower reach openraft in send order, so a write
/// sent behind a batched commit waited out the window for its own commit.
/// Writes spread over a broker's shards hit this on most commits, since a
/// shard's next write rarely comes within the commit hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_after_a_commit_does_not_wait_out_the_heartbeat_window() {
    // Far longer than any real window, so a write held behind it shows.
    let window = Duration::from_millis(150);
    let timers = RuntimeConfig {
        beat_window: window,
        ..timers()
    };
    let led = led_with(timers).await;
    let raft = led.engine.shard(&shard(0)).expect("a member here");
    let mut slowest = Duration::ZERO;
    for _ in 0..5 {
        let first = led.propose(1).await;
        let committed = raft.await_commit(first, PATIENCE);
        assert_eq!(committed.await, Ok(()));
        // Past the commit hold, so the commit-only append goes on its own,
        // and well inside the window.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let began = std::time::Instant::now();
        let second = led.propose(1).await;
        let committed = raft.await_commit(second, PATIENCE);
        assert_eq!(committed.await, Ok(()));
        slowest = slowest.max(began.elapsed());
    }
    assert!(
        slowest < window / 2,
        "a write took {slowest:?} to commit behind a {window:?} heartbeat window"
    );
    let mut cluster = led.cluster;
    cluster.stop().await;
}

/// A window as long as the heartbeat would hold every heartbeat past the
/// next one, so the runtime refuses it.
#[test]
fn a_window_as_long_as_the_heartbeat_is_refused() {
    let config = RuntimeConfig {
        beat_window: RuntimeConfig::default().heartbeat,
        ..RuntimeConfig::default()
    };
    assert!(config.raft(crate::ShardKind::Stream).is_err());
}
