use std::sync::Mutex;
use std::time::Duration;

use super::*;

#[tokio::test(start_paused = true)]
async fn turns_of_one_key_go_in_the_order_they_were_taken() {
    let order = Arc::new(Order::default());
    let turns: Vec<Turn> = (0..3).map(|_| order.take(7)).collect();
    let went = Arc::new(Mutex::new(Vec::new()));
    let mut tasks = Vec::new();
    // Started last first, as tasks on a busy runtime may be.
    for (n, turn) in turns.into_iter().enumerate().rev() {
        let went = Arc::clone(&went);
        tasks.push(tokio::spawn(async move {
            turn.wait().await;
            went.lock().unwrap().push(n);
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(*went.lock().unwrap(), [0, 1, 2]);
    assert_eq!(order.keys(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_turn_held_up_by_an_earlier_one_shows_as_waiting() {
    let order = Arc::new(Order::default());
    let first = order.take(3);
    let second = order.take(3);
    assert!(!order.waiting(3), "taken, not yet waiting");
    let waiting = tokio::spawn(async move { second.wait().await });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(order.waiting(3));
    drop(first);
    waiting.await.unwrap();
    assert!(!order.waiting(3));
}

#[tokio::test(start_paused = true)]
async fn a_turn_dropped_unused_lets_the_next_go() {
    let order = Arc::new(Order::default());
    let first = order.take(1);
    let second = order.take(1);
    let third = order.take(1);
    drop(second);
    let waiting = tokio::spawn(async move { third.wait().await });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(!waiting.is_finished(), "the third waits for the first");
    drop(first);
    tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .expect("the third goes")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn keys_do_not_wait_on_each_other() {
    let order = Arc::new(Order::default());
    let _held = order.take(1);
    let other = order.take(2);
    tokio::time::timeout(Duration::from_secs(1), other.wait())
        .await
        .expect("another key goes at once");
}
