//! Which delete fences a broker answers as stopped (#3433).
use super::*;
use crate::cluster::membership::{Fence, StreamFence};

fn orders_at(incarnation: u64) -> Fence {
    Fence::Stream(StreamFence {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        incarnation,
    })
}

/// **An open member of the incarnation or an older one holds the fence; a
/// newer one does not; and with no delete on disk nothing is reported.**
#[tokio::test]
async fn a_fence_holds_only_with_no_older_member_open_and_the_delete_on_disk() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    lead_orders(&shards).await;

    // The member of INCARNATION is open: it holds a fence at it and above.
    for at in [INCARNATION, INCARNATION + 1] {
        assert!(
            shards.stopped(vec![orders_at(at)]).await.is_empty(),
            "a member at {INCARNATION} is open, fence at {at}"
        );
    }
    // A fence of an older incarnation is not held by a newer member, but
    // nothing on disk records that incarnation deleted.
    assert!(
        shards
            .stopped(vec![orders_at(INCARNATION - 1)])
            .await
            .is_empty()
    );

    broker
        .delete_stream_through("t1", "ns", "orders", INCARNATION - 1)
        .await
        .expect("record the older delete");
    assert_eq!(
        shards.stopped(vec![orders_at(INCARNATION - 1)]).await,
        vec![orders_at(INCARNATION - 1)],
        "a newer member does not hold an older incarnation's fence"
    );

    broker
        .delete_stream_through("t1", "ns", "orders", INCARNATION)
        .await
        .expect("delete");
    assert_eq!(
        shards.stopped(vec![orders_at(INCARNATION)]).await,
        vec![orders_at(INCARNATION)],
        "closed and recorded"
    );
    shards.shutdown().await;
}

/// **A member still open holds the fence even once the delete is on disk.**
/// A delete writes its marker before it closes the member, and a report in
/// between would count a member that can still vote.
#[tokio::test]
async fn an_open_member_holds_the_fence_after_the_marker_is_written() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    lead_orders(&shards).await;

    // Holding the members keeps the delete between its marker and the close.
    let open = shards.open.lock().await;
    let deleting = tokio::spawn({
        let broker = Arc::clone(&broker);
        async move {
            broker
                .delete_stream_through("t1", "ns", "orders", INCARNATION)
                .await
        }
    });
    for _ in 0..500 {
        if broker
            .stream_deleted_through("t1", "ns", "orders")
            .await
            .expect("read")
            == Some(INCARNATION)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        broker
            .stream_deleted_through("t1", "ns", "orders")
            .await
            .expect("read"),
        Some(INCARNATION)
    );
    assert!(
        open.contains_key(&key("orders", 0)),
        "the member is still open"
    );
    assert!(
        shards
            .stopped_under(&open, vec![orders_at(INCARNATION)])
            .await
            .is_empty(),
        "an open member was reported stopped"
    );
    drop(open);
    deleting.await.expect("join").expect("delete");
    assert_eq!(
        shards.stopped(vec![orders_at(INCARNATION)]).await,
        vec![orders_at(INCARNATION)]
    );
    shards.shutdown().await;
}
