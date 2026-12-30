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

/// **A leader that has not applied a delete stops reads once its lease runs
/// out.** A delete is no log entry, so no read barrier waits for it: what ends
/// the reads is that the members a finished delete stopped no longer answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_missed_the_delete_stops_reads_when_its_lease_ends() {
    let (_net, members, leader) = trio_past_the_marker().await;
    let orders = key("orders", 0);
    let lead = &members[leader];
    let term = lead.shards.leading(&orders).expect("term");
    let first = lead.publish(term, b"r0").await;

    for (at, member) in members.iter().enumerate() {
        if at != leader {
            member
                .broker
                .delete_stream_through("t1", "ns", "orders", INCARNATION)
                .await
                .expect("delete");
            assert_eq!(
                member.shards.stopped(vec![orders_at(INCARNATION)]).await,
                vec![orders_at(INCARNATION)]
            );
        }
    }

    let read = || {
        lead.broker
            .read_committed("t1", "ns", "orders", 0, first, 1 << 16)
    };
    // One that starts on the lease may still be served.
    tokio::time::sleep(timers().lease * 4).await;
    let late = read().await;
    assert!(
        matches!(late, Err(felix_broker::BrokerError::NotReadable { .. })),
        "a deleted stream was read past the lease: {late:?}"
    );
    stop(&members).await;
}

/// **An open memory group holds a delete fence on a diskless broker until the
/// delete is applied and the group closes**, and an unstopped fence wakes the
/// catalog sync loop immediately (#4021).
#[tokio::test]
async fn an_open_memory_group_holds_the_fence_and_wakes_catalog_sync() {
    let broker = Arc::new(felix_broker::Broker::new(
        felix_storage::EphemeralCache::new().into(),
    ));
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "ns")
        .await
        .expect("namespace");
    broker
        .register_stream(
            "t1",
            "ns",
            "scratch",
            felix_broker::StreamMetadata {
                durable: false,
                incarnation: INCARNATION,
                ..Default::default()
            },
        )
        .await
        .expect("stream");
    let shards = held_shards(&broker);
    let scratch = key("scratch", 0);
    shards
        .memory()
        .follow_lease(Arc::new(crate::shards::raft::standalone::AlwaysHeld));
    let mut assignment = assigned(scratch.clone(), INCARNATION);
    assignment.replicas.clear();
    shards.memory().apply(&assignments([assignment])).await;
    assert!(shards.memory().serves(&scratch));

    let fence = Fence::Stream(StreamFence {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "scratch".to_string(),
        incarnation: INCARNATION,
    });
    let wanted = broker.catalog_wanted();
    let notified = wanted.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    assert!(
        shards.stopped(vec![fence.clone()]).await.is_empty(),
        "an open memory group must hold the fence"
    );
    tokio::time::timeout(Duration::from_secs(1), notified)
        .await
        .expect("an unstopped fence must wake catalog sync");

    // Closing the memory group without recording the delete still holds the
    // fence on a diskless broker until catalog sync applies the delete.
    shards.memory().apply(&HashMap::default()).await;
    assert!(!shards.memory().serves(&scratch));
    assert!(
        shards.stopped(vec![fence.clone()]).await.is_empty(),
        "a diskless broker must not report stopped before applying the delete"
    );

    broker
        .delete_stream_through("t1", "ns", "scratch", INCARNATION)
        .await
        .expect("delete");
    assert_eq!(
        shards.stopped(vec![fence.clone()]).await,
        vec![fence],
        "closed memory group plus applied delete satisfies the fence"
    );
    shards.shutdown().await;
}
