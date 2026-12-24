use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::oneshot;

use super::{ParkedPolls, PollKey};

const KEEP: Duration = Duration::from_secs(30);

fn key() -> PollKey {
    PollKey {
        tenant_id: "t".into(),
        namespace: "n".into(),
        stream: "s".into(),
        shard: 0,
        group: "g".into(),
        consumer: None,
        max_records: 32,
    }
}

/// A poll answered by `answer`, counting that it was sent.
async fn poll(
    polls: &Arc<ParkedPolls<u32>>,
    sent: &Arc<AtomicUsize>,
    answer: oneshot::Receiver<Vec<u32>>,
) -> Option<Vec<u32>> {
    let sent = Arc::clone(sent);
    let call = Arc::clone(polls).poll(key(), KEEP, async move {
        sent.fetch_add(1, Ordering::SeqCst);
        Ok(answer.await?)
    });
    tokio::time::timeout(Duration::from_millis(20), call)
        .await
        .ok()
        .map(|records| records.expect("records"))
}

#[tokio::test]
async fn repeated_interrupts_leave_one_poll_and_its_records() {
    let polls = ParkedPolls::new();
    let sent = Arc::new(AtomicUsize::new(0));
    let (answer, answered) = oneshot::channel();
    assert_eq!(poll(&polls, &sent, answered).await, None);
    for _ in 0..3 {
        let (_unused, never) = oneshot::channel();
        assert_eq!(poll(&polls, &sent, never).await, None);
    }
    assert_eq!(sent.load(Ordering::SeqCst), 1);

    answer.send(vec![7]).expect("still waiting");
    let (_unused, never) = oneshot::channel();
    assert_eq!(poll(&polls, &sent, never).await, Some(vec![7]));
}

#[tokio::test]
async fn an_empty_answer_kept_from_earlier_is_asked_again() {
    let polls = ParkedPolls::new();
    let sent = Arc::new(AtomicUsize::new(0));
    let (answer, answered) = oneshot::channel();
    assert_eq!(poll(&polls, &sent, answered).await, None);
    answer.send(Vec::new()).expect("still waiting");

    let (answer, answered) = oneshot::channel();
    answer.send(vec![8]).expect("a receiver");
    assert_eq!(poll(&polls, &sent, answered).await, Some(vec![8]));
    assert_eq!(sent.load(Ordering::SeqCst), 2);
}
