use std::time::Duration;

use tokio::sync::oneshot;

use super::finish_if_dropped;

#[tokio::test]
async fn a_dropped_future_still_finishes() {
    let (start, started) = oneshot::channel::<()>();
    let (finish, finished) = oneshot::channel();
    let waiting = finish_if_dropped(async move {
        let _ = started.await;
        let _ = finish.send(());
    });

    let gave_up = tokio::time::timeout(Duration::from_millis(10), waiting).await;
    assert!(gave_up.is_err());

    start.send(()).expect("the future is still waiting");
    finished.await.expect("it ran to the end");
}
