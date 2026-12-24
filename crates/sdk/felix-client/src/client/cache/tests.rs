//! Which worker a request waits for while streams are being opened again, with
//! the workers' states set by hand and the clock paused.

use std::sync::Arc;

use tokio::sync::mpsc;

use super::*;

/// A worker in `state`, what sets it, and the far end of its queue.
fn worker(state: StreamState) -> (CacheWorker, (watch::Sender<StreamState>, Queue)) {
    let (tx, queue) = mpsc::channel(1);
    let (set, stream) = watch::channel(state);
    let worker = CacheWorker {
        tx,
        conn_index: 0,
        stream,
        try_now: Arc::default(),
    };
    (worker, (set, queue))
}

type Queue = mpsc::Receiver<CacheRequest>;

fn down() -> StreamState {
    StreamState::Down(Arc::new(anyhow::anyhow!("the token service is down")))
}

/// **The first stream to open is taken**, whoever's turn it was and whether
/// its worker was on its first try or a later one.
#[tokio::test(start_paused = true)]
async fn a_request_does_not_wait_for_one_worker() {
    for other in [StreamState::Reopening, down()] {
        for turn in 0..2 {
            let (hangs, _hung) = worker(StreamState::Reopening);
            let (opens, (state, _queue)) = worker(other.clone());
            let workers = [hangs, opens];
            let mut patience = STREAM_WAIT;
            let (found, ()) = tokio::join!(with_stream(&workers, turn, &mut patience), async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                state.send_replace(StreamState::Open);
            });
            assert!(std::ptr::eq(found.expect("one opened"), &workers[1]));
            assert_eq!(patience, STREAM_WAIT - Duration::from_millis(10));
        }
    }
}

/// **The wait is bounded, and says why it ended.**
#[tokio::test(start_paused = true)]
async fn a_request_gives_up_on_streams_that_do_not_open() {
    let (hangs, _hung) = worker(StreamState::Reopening);
    let (failing, _failed) = worker(down());
    let workers = [hangs, failing];
    let started = Instant::now();
    let mut patience = STREAM_WAIT;
    let Err(err) = with_stream(&workers, 0, &mut patience).await else {
        panic!("no stream was open");
    };
    assert_eq!(started.elapsed(), STREAM_WAIT);
    assert!(format!("{err:#}").contains("token service"), "{err:#}");
}

/// **A worker whose task was dropped is passed over**, though it never said
/// that it stopped.
#[tokio::test(start_paused = true)]
async fn a_dropped_worker_is_passed_over() {
    let (dead, dropped) = worker(StreamState::Open);
    drop(dropped);
    let Err(err) = with_stream(&[dead], 0, &mut STREAM_WAIT.clone()).await else {
        panic!("nobody reads that queue");
    };
    assert!(format!("{err:#}").contains("was lost"), "{err:#}");
}
