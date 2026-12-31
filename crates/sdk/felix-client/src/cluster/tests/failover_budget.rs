//! How long a call keeps trying while a shard has no leader ready. On a paused
//! clock, so the waits are the policy's own and cost no real time.

use std::time::Duration;

use felix_wire::{ErrorCode, ErrorDetail, shard_unavailable_reason};
use tokio::time::Instant;

use crate::cluster::retry::{DEFAULT_ATTEMPTS, FAILOVER_BUDGET, Pace, ReconnectPolicy};
use crate::error::refused;

fn refusal(code: ErrorCode, reason: Option<&str>) -> anyhow::Error {
    refused(
        "publish failed",
        format!("refused with {code}"),
        Some(code),
        None,
        Some(ErrorDetail {
            reason: reason.map(str::to_string),
            ..Default::default()
        }),
    )
}

fn still_opening() -> anyhow::Error {
    refusal(
        ErrorCode::ShardUnavailable,
        Some(shard_unavailable_reason::NOT_READY),
    )
}

/// Retry `error` until `pace` gives up.
async fn exhaust(pace: &mut Pace<'_>, error: &anyhow::Error) -> usize {
    let mut waits = 0;
    while pace.wait(error, Duration::ZERO).await {
        waits += 1;
    }
    waits
}

/// **The default outlasts a failover.** Counting attempts, full jitter could
/// spend all five in under a second while the new leader was still opening
/// the shard.
#[tokio::test(start_paused = true)]
async fn the_default_waits_out_a_shard_with_no_leader_ready() {
    use shard_unavailable_reason as reason;
    let unavailable = |reason| refusal(ErrorCode::ShardUnavailable, Some(reason));
    for error in [
        still_opening(),
        unavailable(reason::OWNER_UNAVAILABLE),
        unavailable(reason::STALE),
        unavailable(reason::FENCED),
        unavailable(reason::MOVING),
        refusal(ErrorCode::NotLeader, None),
        refusal(ErrorCode::Draining, None),
    ] {
        let policy = ReconnectPolicy::default();
        let mut pace = Pace::new(&policy);
        let started = Instant::now();
        exhaust(&mut pace, &error).await;
        let waited = started.elapsed();
        // It stops when the next wait would end past the budget. Tokio's timer
        // wheel rounds sub-millisecond jittered sleeps up to the next 1 ms tick.
        assert!(
            waited >= FAILOVER_BUDGET - policy.max_backoff
                && waited <= FAILOVER_BUDGET + Duration::from_millis(1),
            "{error:#}: waited {waited:?}"
        );
    }
}

/// **Only a shard with no leader ready gets the time.** An answer that may
/// follow a write, a broker that does not answer and a refusal a failover does
/// not settle keep the attempt count.
#[tokio::test(start_paused = true)]
async fn other_failures_keep_the_attempt_count() {
    let policy = ReconnectPolicy::default();
    for error in [
        refusal(ErrorCode::QuorumTimeout, None),
        refusal(ErrorCode::Overloaded, None),
        refusal(ErrorCode::StaleWidth, None),
        refusal(
            ErrorCode::ShardUnavailable,
            Some(shard_unavailable_reason::REGION_NOT_ROUTABLE),
        ),
        // The answer for a stream that does not exist, or is not placed yet.
        refusal(
            ErrorCode::ShardUnavailable,
            Some(shard_unavailable_reason::NOT_ASSIGNED),
        ),
        refusal(ErrorCode::ShardUnavailable, None),
        anyhow::anyhow!("connection lost"),
    ] {
        let waits = exhaust(&mut Pace::new(&policy), &error).await;
        assert_eq!(waits, DEFAULT_ATTEMPTS - 1, "{error:#}");
    }
}

/// **A number of attempts the caller named is what they get**, the default's
/// own number included.
#[tokio::test(start_paused = true)]
async fn named_attempts_are_kept_to() {
    for attempts in [1, 3, DEFAULT_ATTEMPTS] {
        let policy = ReconnectPolicy {
            attempts: Some(attempts),
            ..ReconnectPolicy::default()
        };
        let waits = exhaust(&mut Pace::new(&policy), &still_opening()).await;
        assert_eq!(waits, attempts - 1);
    }
}

/// **Setting something else does not give the failover up.** A deadline
/// shorter than the budget still ends the call first.
#[tokio::test(start_paused = true)]
async fn other_options_keep_the_failover_budget() {
    let secs = Duration::from_secs;
    let default = ReconnectPolicy::default();
    for (policy, until) in [
        (
            ReconnectPolicy {
                deadline: Some(secs(60)),
                ..default.clone()
            },
            FAILOVER_BUDGET,
        ),
        (
            ReconnectPolicy {
                backoff: Duration::from_millis(50),
                max_backoff: secs(1),
                ..default.clone()
            },
            FAILOVER_BUDGET,
        ),
        (
            ReconnectPolicy {
                deadline: Some(secs(8)),
                ..default.clone()
            },
            secs(8),
        ),
    ] {
        let started = Instant::now();
        exhaust(&mut Pace::new(&policy), &still_opening()).await;
        let waited = started.elapsed();
        assert!(
            waited >= until - policy.max_backoff && waited < until,
            "{policy:?}: waited {waited:?}"
        );
    }
}

/// **Waiting out a failover does not use up the attempts.** A broker promoted
/// a moment ago can go from "still opening" to another refusal, which must not
/// end the call at once.
#[tokio::test(start_paused = true)]
async fn a_failover_leaves_the_attempts_for_what_follows() {
    let policy = ReconnectPolicy::default();
    let mut pace = Pace::new(&policy);
    for _ in 0..DEFAULT_ATTEMPTS * 2 {
        assert!(pace.wait(&still_opening(), Duration::ZERO).await);
    }
    let waits = exhaust(&mut pace, &refusal(ErrorCode::NotFound, None)).await;
    assert_eq!(waits, DEFAULT_ATTEMPTS - 1);
}
