//! How long a call keeps trying while a shard has no leader ready. On a paused
//! clock, so the waits are the policy's own and cost no real time.

use std::time::Duration;

use felix_wire::{ErrorCode, ErrorDetail, shard_unavailable_reason};
use tokio::time::Instant;

use crate::cluster::retry::{FAILOVER_BUDGET, Pace, ReconnectPolicy};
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
    for error in [
        still_opening(),
        refusal(ErrorCode::NotLeader, None),
        refusal(ErrorCode::Draining, None),
    ] {
        let policy = ReconnectPolicy::default();
        let mut pace = Pace::new(&policy);
        let started = Instant::now();
        exhaust(&mut pace, &error).await;
        let waited = started.elapsed();
        // It stops when the next wait would end past the budget.
        assert!(
            waited >= FAILOVER_BUDGET - policy.max_backoff && waited < FAILOVER_BUDGET,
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
        anyhow::anyhow!("connection lost"),
    ] {
        let waits = exhaust(&mut Pace::new(&policy), &error).await;
        assert_eq!(waits, policy.attempts - 1, "{error:#}");
    }
}

/// **A policy the caller chose is kept to**, whichever field they changed.
#[tokio::test(start_paused = true)]
async fn a_callers_own_policy_waits_no_longer() {
    let default = ReconnectPolicy::default();
    for policy in [
        ReconnectPolicy {
            attempts: 3,
            ..default.clone()
        },
        ReconnectPolicy {
            backoff: Duration::from_millis(10),
            ..default.clone()
        },
        ReconnectPolicy {
            max_backoff: Duration::from_secs(1),
            ..default.clone()
        },
        ReconnectPolicy {
            deadline: Some(Duration::from_secs(60)),
            ..default.clone()
        },
    ] {
        let waits = exhaust(&mut Pace::new(&policy), &still_opening()).await;
        assert_eq!(waits, policy.attempts - 1, "{policy:?}");
    }
}

/// **Waiting out a failover does not use up the attempts.** A broker promoted
/// a moment ago can go from "still opening" to another refusal, which must not
/// end the call at once.
#[tokio::test(start_paused = true)]
async fn a_failover_leaves_the_attempts_for_what_follows() {
    let policy = ReconnectPolicy::default();
    let mut pace = Pace::new(&policy);
    for _ in 0..policy.attempts * 2 {
        assert!(pace.wait(&still_opening(), Duration::ZERO).await);
    }
    let waits = exhaust(&mut pace, &refusal(ErrorCode::NotFound, None)).await;
    assert_eq!(waits, policy.attempts - 1);
}
