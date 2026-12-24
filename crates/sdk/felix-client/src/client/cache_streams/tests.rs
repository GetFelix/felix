//! How a worker gets another stream, with the opening scripted and the clock
//! paused.

use std::cell::Cell;

use felix_wire::Message;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::*;
use crate::answer;
use crate::cache::Unsent;

fn counts() -> Vec<AtomicUsize> {
    vec![AtomicUsize::new(0)]
}

fn put(request_id: u64) -> (CacheRequest, answer::Answer<()>) {
    let (response, answer) = answer::for_write("stopped");
    let message = Message::CacheOk { request_id };
    let request = CacheRequest::Put {
        request_id,
        message,
        response,
    };
    (request, answer)
}

/// **A failed open is tried again**, with waits that grow to the ceiling, for
/// as long as it takes.
#[tokio::test(start_paused = true)]
async fn a_failed_open_is_tried_until_one_succeeds() {
    let (_tx, mut rx) = mpsc::channel(1);
    let (state, seen) = watch::channel(StreamState::Open);
    let try_now = Notify::new();
    let tries = Cell::new(0);
    let started = Instant::now();
    let opened = reopen(
        || {
            tries.set(tries.get() + 1);
            let nth = tries.get();
            let state = seen.borrow().clone();
            async move {
                match nth {
                    1 => assert!(matches!(state, StreamState::Reopening), "{state:?}"),
                    _ => assert!(matches!(state, StreamState::Down(_)), "{state:?}"),
                }
                anyhow::ensure!(nth == 40, "not yet");
                Ok(nth)
            }
        },
        std::future::pending::<()>(),
        &state,
        &try_now,
        &mut rx,
        &counts(),
        0,
    )
    .await;
    assert_eq!(opened, Some(40));
    assert!(
        started.elapsed() > REOPEN_MAX_BACKOFF,
        "it did not back off"
    );
    assert!(started.elapsed() < REOPEN_MAX_BACKOFF * 40);
}

/// **A request that reaches a worker with no stream comes straight back**,
/// whole, while the open is still going.
#[tokio::test(start_paused = true)]
async fn a_request_is_handed_back_while_the_open_hangs() {
    let (tx, mut rx) = mpsc::channel(4);
    let (state, _seen) = watch::channel(StreamState::Open);
    let try_now = Notify::new();
    let (request, answer) = put(7);
    assert!(tx.send(request).await.is_ok());
    let counts = counts();
    let hung = reopen(
        std::future::pending::<Result<()>>,
        std::future::pending::<()>(),
        &state,
        &try_now,
        &mut rx,
        &counts,
        0,
    );
    let err = tokio::select! {
        _ = hung => panic!("nothing was opened"),
        _ = tokio::time::sleep(Duration::from_secs(60)) => panic!("the request was kept"),
        answer = answer => answer.expect_err("not sent"),
    };
    assert!(!crate::outcome_unknown(&err), "{err:#}");
    let unsent = err.downcast::<Unsent>().expect("handed back");
    assert!(matches!(*unsent.0, Message::CacheOk { request_id: 7 }));
}

/// **The tries end with the connection, or with the last sender.**
#[tokio::test(start_paused = true)]
async fn the_tries_end_with_the_connection_and_with_the_client() {
    let (tx, mut rx) = mpsc::channel(1);
    let (state, _seen) = watch::channel(StreamState::Open);
    let try_now = Notify::new();
    let (lose, lost) = oneshot::channel::<()>();
    let lose = Cell::new(Some(lose));
    let tries = Cell::new(0);
    let counts = counts();
    let opened: Option<()> = reopen(
        || {
            tries.set(tries.get() + 1);
            if tries.get() == 3 {
                drop(lose.take());
            }
            async { anyhow::bail!("refused") }
        },
        lost,
        &state,
        &try_now,
        &mut rx,
        &counts,
        0,
    )
    .await;
    assert_eq!(opened, None);
    assert_eq!(tries.get(), 3);

    drop(tx);
    let ended = reopen(
        || async { anyhow::bail!("refused") },
        std::future::pending::<()>(),
        &state,
        &try_now,
        &mut rx,
        &counts,
        0,
    );
    let opened: Option<()> = tokio::time::timeout(Duration::from_secs(3600), ended)
        .await
        .expect("still trying for a client that is gone");
    assert_eq!(opened, None);
}

/// **A worker between two tries can be told to try now.**
#[tokio::test(start_paused = true)]
async fn a_wait_between_tries_can_be_cut_short() {
    let (_tx, mut rx) = mpsc::channel(1);
    let (state, mut seen) = watch::channel(StreamState::Open);
    let (try_now, counts, tries) = (Notify::new(), counts(), Cell::new(0));
    let opened = reopen(
        || {
            tries.set(tries.get() + 1);
            let nth = tries.get();
            async move {
                anyhow::ensure!(nth > 1, "not yet");
                Ok(nth)
            }
        },
        std::future::pending::<()>(),
        &state,
        &try_now,
        &mut rx,
        &counts,
        0,
    );
    let started = Instant::now();
    let (opened, ()) = tokio::join!(opened, async {
        let down = seen.wait_for(|state| matches!(state, StreamState::Down(_)));
        assert!(down.await.is_ok());
        try_now.notify_one();
    });
    assert_eq!(opened, Some(2));
    assert_eq!(started.elapsed(), Duration::ZERO);
}
