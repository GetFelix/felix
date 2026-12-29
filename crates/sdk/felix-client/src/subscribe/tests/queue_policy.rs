use crate::config::ClientSubQueuePolicy;
use crate::subscribe::queue::{Enqueued, QueueSender, channel, enqueue_with_policy};

const ENQUEUED: &str = "test_enqueued";
const DROPPED: &str = "test_dropped";

async fn enqueue(
    tx: &QueueSender<u64>,
    item: u64,
    policy: ClientSubQueuePolicy,
    capacity: usize,
) -> Enqueued {
    enqueue_with_policy(tx, item, policy, capacity, ENQUEUED, DROPPED).await
}

/// Room in the queue: every policy takes the item and reports success.
#[tokio::test]
async fn an_item_that_fits_is_enqueued_under_every_policy() {
    for policy in [
        ClientSubQueuePolicy::Block,
        ClientSubQueuePolicy::DropNew,
        ClientSubQueuePolicy::DropOld,
    ] {
        let (tx, mut rx) = channel(2, policy);

        assert_eq!(
            enqueue(&tx, 1, policy, 2).await,
            Enqueued::Queued,
            "{policy:?}"
        );
        assert_eq!(rx.recv().await, Some(1), "{policy:?}");
    }
}

/// **A full queue is not a closed one.** Dropping is the point of these
/// policies, so the queue stays open rather than reporting closed.
#[tokio::test]
async fn a_full_queue_drops_without_ending_the_subscription() {
    for (policy, expected) in [
        (ClientSubQueuePolicy::DropNew, Enqueued::Dropped),
        (ClientSubQueuePolicy::DropOld, Enqueued::Evicted),
    ] {
        let (tx, _rx) = channel(1, policy);
        assert_eq!(enqueue(&tx, 1, policy, 1).await, Enqueued::Queued);
        assert_eq!(enqueue(&tx, 2, policy, 1).await, expected, "{policy:?}");
    }
}

/// `DropNew` keeps what is already queued, so the oldest events survive.
#[tokio::test]
async fn drop_new_keeps_what_is_already_queued() {
    let (tx, mut rx) = channel(1, ClientSubQueuePolicy::DropNew);
    assert_eq!(
        enqueue(&tx, 1, ClientSubQueuePolicy::DropNew, 1).await,
        Enqueued::Queued
    );
    assert_eq!(
        enqueue(&tx, 2, ClientSubQueuePolicy::DropNew, 1).await,
        Enqueued::Dropped
    );

    assert_eq!(rx.recv().await, Some(1));
    assert!(rx.try_recv().is_err(), "the dropped item was queued anyway");
}

/// `DropOld` evicts the oldest queued items, so the newest items survive in
/// arrival order (#4126).
#[tokio::test]
async fn drop_old_drops_the_oldest_and_keeps_the_newest() {
    let (tx, mut rx) = channel(2, ClientSubQueuePolicy::DropOld);
    assert_eq!(
        enqueue(&tx, 1, ClientSubQueuePolicy::DropOld, 2).await,
        Enqueued::Queued
    );
    assert_eq!(
        enqueue(&tx, 2, ClientSubQueuePolicy::DropOld, 2).await,
        Enqueued::Queued
    );
    assert_eq!(
        enqueue(&tx, 3, ClientSubQueuePolicy::DropOld, 2).await,
        Enqueued::Evicted
    );
    assert_eq!(
        enqueue(&tx, 4, ClientSubQueuePolicy::DropOld, 2).await,
        Enqueued::Evicted
    );

    assert_eq!(rx.recv().await, Some(3));
    assert_eq!(rx.recv().await, Some(4));
    assert!(
        rx.try_recv().is_err(),
        "only the newest two items should remain"
    );
}

/// A non-droppable item (such as history or a control frame sent via `Block`)
/// is never evicted by `DropOld`.
#[tokio::test]
async fn drop_old_waits_rather_than_evicting_a_blocking_item() {
    let (tx, mut rx) = channel(1, ClientSubQueuePolicy::DropOld);
    assert!(tx.send_blocking(1).await);

    let writer = tokio::spawn(async move {
        assert_eq!(
            enqueue(&tx, 2, ClientSubQueuePolicy::DropOld, 1).await,
            Enqueued::Queued
        );
    });

    assert_eq!(rx.recv().await, Some(1));
    assert_eq!(rx.recv().await, Some(2));
    writer
        .await
        .expect("writer finishes once the blocking item is read");
}

/// **A closed receiver ends the loop.** The application has gone away, so
/// unlike a full queue there is nothing to carry on for.
#[tokio::test]
async fn a_closed_receiver_ends_the_subscription() {
    for policy in [
        ClientSubQueuePolicy::Block,
        ClientSubQueuePolicy::DropNew,
        ClientSubQueuePolicy::DropOld,
    ] {
        let (tx, rx) = channel::<u64>(1, policy);
        drop(rx);

        assert_eq!(
            enqueue(&tx, 1, policy, 1).await,
            Enqueued::Closed,
            "{policy:?} carried on writing to a receiver that had gone",
        );
    }
}

/// `Block` waits for room rather than dropping — the guarantee an application
/// chooses it for.
#[tokio::test]
async fn block_waits_for_room_rather_than_dropping() {
    let (tx, mut rx) = channel(1, ClientSubQueuePolicy::Block);
    assert_eq!(
        enqueue(&tx, 1, ClientSubQueuePolicy::Block, 1).await,
        Enqueued::Queued
    );

    let writer = tokio::spawn(async move {
        assert_eq!(
            enqueue(&tx, 2, ClientSubQueuePolicy::Block, 1).await,
            Enqueued::Queued
        );
    });

    assert_eq!(rx.recv().await, Some(1));
    assert_eq!(rx.recv().await, Some(2), "the blocked item was dropped");
    writer.await.expect("the writer should finish");
}
