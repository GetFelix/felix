use super::*;
use crate::shards::raft::tests::{assigned, key};

/// Fail an open that took `took` and return how long the copy then waits.
async fn wait_after(
    failures: &mut OpenFailures,
    assignment: &ShardAssignment,
    took: Duration,
) -> Duration {
    let tries = failures.tries(assignment);
    failures.failed(assignment, "damaged".to_string());
    failures.back_off(assignment, tries, took);
    let start = Instant::now();
    while !failures.due(assignment, true) {
        tokio::time::advance(Duration::from_millis(500)).await;
    }
    start.elapsed()
}

/// **A copy that keeps failing is tried less and less often**, up to once a
/// minute, and one whose open is slow waits ten times what it cost, up to ten
/// minutes.
#[tokio::test(start_paused = true)]
async fn a_copy_that_keeps_failing_waits_longer() {
    let mut failures = OpenFailures::default();
    let copy = assigned(key("orders", 0), 1);
    let mut waits = Vec::new();
    for _ in 0..9 {
        waits.push(
            wait_after(&mut failures, &copy, Duration::ZERO)
                .await
                .as_secs(),
        );
    }
    assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
    let slow = Duration::from_secs(20);
    assert_eq!(wait_after(&mut failures, &copy, slow).await, slow * 10);
    let slower = Duration::from_secs(3600);
    let longest = Duration::from_secs(600);
    assert_eq!(wait_after(&mut failures, &copy, slower).await, longest);

    failures.opened(&copy.key);
    let first = wait_after(&mut failures, &copy, Duration::ZERO).await;
    assert_eq!(first, Duration::from_secs(1), "it opened in between");
}

/// A new incarnation is another copy, so nothing is held against it.
#[tokio::test(start_paused = true)]
async fn a_new_incarnation_is_tried_at_once() {
    let mut failures = OpenFailures::default();
    let copy = assigned(key("orders", 0), 1);
    failures.failed(&copy, "damaged".to_string());
    failures.back_off(&copy, 5, Duration::ZERO);
    assert!(!failures.due(&copy, true));
    let next = assigned(key("orders", 0), 2);
    assert!(failures.due(&next, true));
    assert_eq!(failures.tries(&next), 0);
}

/// **A shard that comes back is tried at once**, though while it was away
/// its copy kept waiting.
#[tokio::test(start_paused = true)]
async fn a_shard_that_moved_away_and_back_starts_over() {
    let mut failures = OpenFailures::default();
    let copy = assigned(key("orders", 0), 1);
    failures.failed(&copy, "damaged".to_string());
    failures.back_off(&copy, 5, Duration::ZERO);
    assert_eq!(failures.settle(|_| Some(false)), 0);
    assert!(!failures.due(&copy, false));
    assert!(failures.due(&copy, true));
    assert_eq!(failures.tries(&copy), 0);
}
