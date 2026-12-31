use openraft::rt::AsyncRuntime;
use rand::Rng;

use super::{ShardRuntime, seed_timers};

fn draws() -> Vec<u64> {
    (0..4)
        .map(|_| ShardRuntime::thread_rng().next_u64())
        .collect()
}

#[test]
fn a_seed_repeats_its_draws() {
    let first = {
        let _seed = seed_timers(7);
        draws()
    };
    let second = {
        let _seed = seed_timers(7);
        draws()
    };
    assert_eq!(first, second);
    let other = {
        let _seed = seed_timers(8);
        draws()
    };
    assert_ne!(first, other);
}

#[test]
fn dropping_a_seed_resumes_the_stream_it_replaced() {
    let straight = {
        let _seed = seed_timers(1);
        [draws(), draws()]
    };
    let _outer = seed_timers(1);
    let first = draws();
    {
        let _inner = seed_timers(2);
        draws();
    }
    assert_eq!([first, draws()], straight);
}

#[test]
fn without_a_seed_draws_are_not_repeated() {
    assert_ne!(draws(), draws());
}

#[test]
fn shard_mpsc_starts_empty_and_enforces_buffer_size_range() {
    use openraft::rt::Mpsc;
    let range = super::mpsc::ShardMpsc::buffer_size_range();
    assert_eq!(1..=tokio::sync::Semaphore::MAX_PERMITS, range);

    let (_tx, rx) = super::mpsc::ShardMpsc::channel::<u64>(65_536);
    assert_eq!(rx.queue_capacity(), 0);

    let below = std::panic::catch_unwind(|| super::mpsc::ShardMpsc::channel::<u32>(0));
    assert!(below.is_err(), "zero capacity must panic");
    let above =
        std::panic::catch_unwind(|| super::mpsc::ShardMpsc::channel::<u32>(*range.end() + 1));
    assert!(above.is_err(), "capacity above MAX_PERMITS must panic");
}

#[tokio::test]
async fn shard_mpsc_shrinks_after_burst_and_preserves_fifo() {
    use openraft::rt::{Mpsc, MpscReceiver, MpscSender};
    let (tx, mut rx) = super::mpsc::ShardMpsc::channel::<usize>(64);
    assert_eq!(rx.queue_capacity(), 0);
    for i in 0..32 {
        tx.send(i).await.expect("send");
    }
    assert!(rx.queue_capacity() >= 32);
    for i in 0..32 {
        assert_eq!(rx.recv().await, Some(i));
    }
    assert!(
        rx.queue_capacity() <= 4,
        "queue did not shrink after draining burst: {}",
        rx.queue_capacity()
    );
}

#[tokio::test]
async fn shard_mpsc_passes_wakeup_baton_when_first_waiter_is_cancelled() {
    use openraft::rt::{Mpsc, MpscReceiver, MpscSender};
    let (tx, mut rx) = super::mpsc::ShardMpsc::channel::<u32>(1);
    tx.send(1).await.expect("fill");

    let tx1 = tx.clone();
    let mut s1 = Box::pin(async move { tx1.send(2).await });
    let tx2 = tx.clone();
    let s2 = tokio::spawn(async move { tx2.send(3).await });

    // Poll s1 once so it queues ahead of s2.
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    assert!(s1.as_mut().poll(&mut cx).is_pending());
    tokio::task::yield_now().await;
    assert!(!s2.is_finished(), "s2 bypassed full channel");

    // Pop the single item (waking s1), then immediately cancel s1 before it polls.
    assert_eq!(rx.try_recv().ok(), Some(1));
    drop(s1);

    // s2 must receive the wakeup baton and complete.
    tokio::time::timeout(std::time::Duration::from_secs(2), s2)
        .await
        .expect("s2 missed wakeup baton after s1 cancelled")
        .expect("join")
        .expect("send");
    assert_eq!(rx.recv().await, Some(3));
}

#[tokio::test]
async fn shard_mpsc_weak_sender_and_receiver_drop_semantics() {
    use openraft::rt::{Mpsc, MpscReceiver, MpscSender, MpscWeakSender, TryRecvError};
    let (tx, mut rx) = super::mpsc::ShardMpsc::channel::<u32>(1);
    let weak = tx.downgrade();
    assert!(weak.upgrade().is_some());

    // Dropping the last strong sender closes the channel even while weak and rx exist.
    drop(tx);
    assert!(weak.upgrade().is_none());
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
    assert_eq!(rx.recv().await, None);

    // Dropping rx wakes blocked senders and weak upgrade still succeeds while a strong sender lives.
    let (tx, rx) = super::mpsc::ShardMpsc::channel::<u32>(1);
    let weak = tx.downgrade();
    tx.send(10).await.expect("fill");
    let tx_wait = tx.clone();
    let waiting = tokio::spawn(async move { tx_wait.send(20).await });
    tokio::task::yield_now().await;
    drop(rx);
    let res = tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
        .await
        .expect("blocked sender not woken on rx drop")
        .expect("join");
    assert_eq!(res.expect_err("rx dropped").0, 20);
    let upgraded = weak.upgrade().expect("strong sender still alive");
    assert_eq!(upgraded.send(30).await.expect_err("rx dropped").0, 30);
}
