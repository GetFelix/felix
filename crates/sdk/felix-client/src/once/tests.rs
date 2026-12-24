use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::sync::oneshot;

use super::*;

type Asked = Pin<Box<dyn Future<Output = Result<u32, Unmade<u32>>>>>;

/// Ask `once`, whose value is what `made` says.
fn ask(once: &Arc<Once<u32>>, made: oneshot::Receiver<Result<u32>>) -> Asked {
    let once = Arc::clone(once);
    Box::pin(async move {
        let make = |once: Arc<Once<u32>>| async move {
            once.set(made.await??);
            Ok(())
        };
        once.get_or_make(None, make).await
    })
}

/// Ask for a value somebody else is making.
fn wait(once: &Arc<Once<u32>>) -> Asked {
    ask(once, oneshot::channel().1)
}

fn poll(asked: &mut Asked) -> Poll<Option<u32>> {
    let mut cx = Context::from_waker(Waker::noop());
    asked.as_mut().poll(&mut cx).map(Result::ok)
}

async fn until_set(once: &Once<u32>) {
    while once.peek().is_none() {
        tokio::task::yield_now().await;
    }
}

/// **Nobody waits for the others who wait.** Were they let go one by one, a
/// publish still queued would be passed by one that asked after the value was
/// there.
#[tokio::test]
async fn the_waiting_are_let_go_together() {
    let once = Arc::new(Once::default());
    let (made, making) = oneshot::channel();
    let mut first = ask(&once, making);
    let mut waiting: Vec<_> = (0..8).map(|_| wait(&once)).collect();
    assert!(poll(&mut first).is_pending());
    assert!(waiting.iter_mut().all(|asked| poll(asked).is_pending()));

    assert!(made.send(Ok(7)).is_ok());
    until_set(&once).await;
    assert_eq!(poll(&mut first), Poll::Ready(Some(7)));
    // The last alone, with the others not polled yet.
    assert_eq!(poll(&mut waiting[7]), Poll::Ready(Some(7)));
    assert_eq!(once.get(), Some(&7));
}

/// **The one who asked first goes first**, though the value is there before it
/// is polled again.
#[tokio::test]
async fn nobody_passes_the_first() {
    let once = Arc::new(Once::default());
    let (made, making) = oneshot::channel();
    let mut first = ask(&once, making);
    let mut second = wait(&once);
    assert!(poll(&mut first).is_pending());
    assert!(poll(&mut second).is_pending());

    assert!(made.send(Ok(7)).is_ok());
    until_set(&once).await;
    tokio::task::yield_now().await;
    let mut third = wait(&once);
    assert!(poll(&mut second).is_pending());
    assert!(poll(&mut third).is_pending());
    assert_eq!(once.get(), None);

    assert_eq!(poll(&mut first), Poll::Ready(Some(7)));
    assert_eq!(poll(&mut second), Poll::Ready(Some(7)));
    assert_eq!(poll(&mut third), Poll::Ready(Some(7)));
}

/// **A failure is one caller's.** The next one waiting tries again.
#[tokio::test]
async fn the_next_one_tries_again_after_a_failure() {
    let once = Arc::new(Once::default());
    let tries = Arc::new(AtomicUsize::new(0));
    let ask = || {
        let (once, tries) = (Arc::clone(&once), Arc::clone(&tries));
        async move {
            let make = |once: Arc<Once<u32>>| async move {
                tokio::task::yield_now().await;
                anyhow::ensure!(tries.fetch_add(1, Ordering::SeqCst) > 0, "refused");
                once.set(7);
                Ok(())
            };
            once.get_or_make(None, make).await.ok()
        }
    };
    assert_eq!(tokio::join!(ask(), ask(), ask()), (None, Some(7), Some(7)));
    assert_eq!(tries.load(Ordering::SeqCst), 2);
}

/// **The work goes on without the caller that started it**, dropped or past
/// its deadline.
#[tokio::test(start_paused = true)]
async fn the_work_outlives_its_caller() {
    let once = Arc::new(Once::default());
    let (made, making) = oneshot::channel::<()>();
    let deadline = Instant::now() + Duration::from_secs(1);
    let late = once.get_or_make(Some(deadline), |once: Arc<Once<u32>>| async move {
        making.await?;
        once.set(7);
        Ok(())
    });
    let Err(Unmade::Late(Some(making))) = late.await else {
        panic!("nothing was made yet");
    };
    assert_eq!(Instant::now(), deadline);
    let waits = once.get_or_make(Some(deadline), |_| async { panic!("made twice") });
    assert!(matches!(waits.await, Err(Unmade::Late(None))));

    drop(making);
    let mut next = wait(&once);
    assert!(poll(&mut next).is_pending());
    made.send(()).expect("the work was dropped");
    assert_eq!(next.await.ok(), Some(7));
}

/// **A first caller that nobody polls any more does not hold the rest up for
/// good**, such as one kept aside while its owner waits for another.
#[tokio::test(start_paused = true)]
async fn a_first_caller_left_alone_is_passed() {
    let once = Arc::new(Once::default());
    let (made, making) = oneshot::channel();
    let mut first = ask(&once, making);
    let mut second = wait(&once);
    assert!(poll(&mut first).is_pending());
    assert!(poll(&mut second).is_pending());

    assert!(made.send(Ok(7)).is_ok());
    until_set(&once).await;
    let started = Instant::now();
    let second = tokio::time::timeout(GRACE * 10, second).await;
    assert_eq!(second.expect("held up for good").ok(), Some(7));
    assert!((GRACE..=GRACE * 2).contains(&started.elapsed()));
    // Only once.
    assert_eq!(once.get(), Some(&7));
    assert_eq!(poll(&mut first), Poll::Ready(Some(7)));
}

/// **Callers let go past a stalled first one keep the order they came in**,
/// though a later one is polled sooner and its wait runs out sooner.
#[tokio::test(start_paused = true)]
async fn the_passed_over_go_in_the_order_they_came() {
    let once = Arc::new(Once::default());
    let (made, making) = oneshot::channel();
    let mut first = ask(&once, making);
    assert!(poll(&mut first).is_pending());
    let mut waiting = [0, 500, 600].map(|after| {
        let once = Arc::clone(&once);
        Some(Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(after)).await;
            wait(&once).await
        }))
    });
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(made.send(Ok(7)).is_ok());
    });

    let mut order = Vec::new();
    std::future::poll_fn(|cx| {
        // The latest comer is polled first.
        for (came, asked) in waiting.iter_mut().enumerate().rev() {
            let Some(pending) = asked else { continue };
            if pending.as_mut().poll(cx).is_ready() {
                order.push(came);
                *asked = None;
            }
        }
        if order.len() == 3 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    assert_eq!(order, [0, 1, 2]);
}

/// **Nor does a second caller nobody polls hold the rest up for good.**
#[tokio::test(start_paused = true)]
async fn two_callers_left_alone_are_passed() {
    let once = Arc::new(Once::default());
    let (made, making) = oneshot::channel();
    let mut first = ask(&once, making);
    let (mut second, third) = (wait(&once), wait(&once));
    assert!(poll(&mut first).is_pending());
    assert!(poll(&mut second).is_pending());

    assert!(made.send(Ok(7)).is_ok());
    until_set(&once).await;
    let third = tokio::time::timeout(GRACE * 4, third).await;
    assert_eq!(third.expect("held up for good").ok(), Some(7));
}
