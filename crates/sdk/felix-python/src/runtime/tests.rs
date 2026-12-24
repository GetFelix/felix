use std::time::Duration;

use tokio::sync::oneshot;

use super::finish_if_dropped;

#[tokio::test]
async fn a_dropped_future_finishes_and_its_output_goes_to_the_handler() {
    let (answer, answered) = oneshot::channel::<u32>();
    let (handed, handed_back) = oneshot::channel();
    let waiting = finish_if_dropped(answered, |output| async move {
        let _ = handed.send(output);
    });

    let gave_up = tokio::time::timeout(Duration::from_millis(10), waiting).await;
    assert!(gave_up.is_err());

    answer.send(7).expect("the future is still waiting");
    assert_eq!(handed_back.await.expect("handed back"), Ok(7));
}

#[tokio::test]
async fn a_finished_future_is_the_callers() {
    let (handed, handed_back) = oneshot::channel::<()>();
    let output = finish_if_dropped(async { 7 }, |_| async move {
        let _ = handed.send(());
    })
    .await;

    assert_eq!(output, 7);
    assert!(handed_back.await.is_err(), "the handler ran");
}
