//! A leader's appends in flight side by side, and the order a follower
//! takes them in.

use std::sync::atomic::Ordering::Relaxed;

use super::commit::led;
use super::*;

/// Refusals for a missing previous entry while `writes` writes go side by
/// side, every other append held back on its way to the follower so the
/// one sent after it gets there first.
async fn refusals(in_turn: bool, writes: usize) -> u64 {
    let led = led().await;
    let net = &led.cluster.net;
    net.in_turn.store(in_turn, Relaxed);
    // Slow answers keep more than one append out to each follower.
    *net.answer_after.lock() = Some(Duration::from_millis(20));
    net.swap_pairs.store(true, Relaxed);
    // One every few milliseconds, so each append carries a few and the
    // next goes before the last is answered.
    let written = futures::future::join_all((0..writes).map(|n| {
        let led = &led;
        async move {
            tokio::time::sleep(Duration::from_millis(3 * n as u64)).await;
            led.propose(1).await
        }
    }))
    .await;
    net.swap_pairs.store(false, Relaxed);
    assert_eq!(written.len(), writes);
    net.refusals.load(Relaxed)
}

/// **Appends a leader sends side by side reach a follower's openraft in the
/// order sent, even when the later one's task runs first.** The listener
/// numbers them as it reads them, and the follower hands each to openraft
/// in its turn, so none is refused for arriving early.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_sent_side_by_side_are_taken_in_the_order_sent() {
    // Without the turns the swap is seen: the test reaches the reordering.
    assert!(refusals(false, 40).await > 0, "the swap reorders nothing");
    assert_eq!(refusals(true, 40).await, 0);
}
