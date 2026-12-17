use bytes::Bytes;
use felix_storage::EphemeralCache;
use felix_storage::log::{FsyncMode, LogConfig};

use crate::error::BrokerError;
use crate::{Broker, Cursor, DurableStorage, StartPosition, StreamMetadata};

#[tokio::test]
async fn cursor_replays_log_then_streams_new_events() {
    let broker = Broker::new(EphemeralCache::new().into());

    broker.register_tenant("t1").await.expect("tenant");

    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await
        .expect("register");
    let cursor = broker
        .cursor_tail("t1", "default", "orders", 0)
        .await
        .expect("cursor");
    broker
        .publish("t1", "default", "orders", Bytes::from_static(b"one"))
        .await
        .expect("publish");
    broker
        .publish("t1", "default", "orders", Bytes::from_static(b"two"))
        .await
        .expect("publish");
    let (backlog, mut sub) = broker
        .subscribe_with_cursor("t1", "default", "orders", 0, cursor)
        .await
        .expect("subscribe");
    assert_eq!(
        backlog,
        vec![Bytes::from_static(b"one"), Bytes::from_static(b"two")]
    );
    broker
        .publish("t1", "default", "orders", Bytes::from_static(b"three"))
        .await
        .expect("publish");
    assert_eq!(
        sub.recv().await.expect("recv"),
        Bytes::from_static(b"three")
    );
}

#[tokio::test]
async fn subscribe_drop_unregisters_subscriber() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await
        .expect("register");

    let stream_state = broker
        .get_stream_state("t1", "default", "orders", 0)
        .await
        .expect("stream state");
    assert_eq!(stream_state.subscriber_count(), 0);

    let sub = broker
        .subscribe("t1", "default", "orders", 0)
        .await
        .expect("subscribe");
    assert_eq!(stream_state.subscriber_count(), 1);
    drop(sub);
    assert_eq!(stream_state.subscriber_count(), 0);
}

#[tokio::test]
async fn subscribe_to_nonexistent_stream_errors() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "default")
        .await
        .expect("namespace");
    let err = broker
        .subscribe("t1", "default", "missing", 0)
        .await
        .expect_err("stream");
    assert!(matches!(err, BrokerError::StreamNotFound { .. }));
}

#[tokio::test]
async fn cursor_methods() {
    let cursor = Cursor { next_seq: 42 };
    assert_eq!(cursor.next_seq(), 42);
}

/// A reader that stops at `live_offset` has everything, even when the log
/// ends in generation-start records a new leader wrote and no client write
/// followed. Those offsets carry no event, so a `live_offset` at the raw tail
/// left a caught-up reader waiting forever.
#[tokio::test]
async fn live_offset_stops_short_of_trailing_generation_starts() {
    let (dir, broker) = durable_broker().await;
    for value in ["a", "b"] {
        broker
            .publish("t1", "ns", "orders", Bytes::from(value))
            .await
            .expect("publish");
    }
    let broker = restart_after_starts(dir.path(), broker, &[3, 4]).await;

    let join = |start| {
        let broker = &broker;
        async move {
            broker
                .subscribe_from("t1", "ns", "orders", 0, start)
                .await
                .expect("subscribe")
                .join
                .expect("durable join")
        }
    };
    let earliest = join(StartPosition::Earliest).await;
    assert_eq!((earliest.start_offset, earliest.live_offset), (0, 2));
    // `Latest` joins just past the last event, so a client reading history
    // up to it is caught up at offset 1 instead of waiting for offset 3.
    let latest = join(StartPosition::Latest).await;
    assert_eq!((latest.start_offset, latest.live_offset), (2, 2));
    // Never below where the subscription starts.
    let mid = join(StartPosition::Offset(3)).await;
    assert_eq!((mid.start_offset, mid.live_offset), (3, 3));

    // The next event lands at the tail and counts as written after the join.
    broker
        .publish("t1", "ns", "orders", Bytes::from("c"))
        .await
        .expect("publish");
    let after = join(StartPosition::Earliest).await;
    assert_eq!(after.live_offset, 5);
}

/// A log whose only record is a generation start, as a new Quorum shard's is
/// before its first write: `Latest` reports nothing to catch up on.
#[tokio::test]
async fn latest_on_a_log_of_only_generation_starts_has_nothing_to_catch_up() {
    let (dir, broker) = durable_broker().await;
    let broker = restart_after_starts(dir.path(), broker, &[2]).await;
    let join = broker
        .subscribe_from("t1", "ns", "orders", 0, StartPosition::Latest)
        .await
        .expect("subscribe")
        .join
        .expect("durable join");
    assert_eq!((join.start_offset, join.live_offset), (0, 0));
}

/// Joined at `Latest` before trailing generation starts, the first event's
/// `skipped_before` accounts exactly for them, and a real drop after it is
/// still counted exactly: `offset - previous - 1 - skipped_before`.
#[tokio::test]
async fn latest_past_generation_starts_keeps_drops_exact() {
    let (dir, broker) = durable_broker().await;
    for value in ["a", "b"] {
        broker
            .publish("t1", "ns", "orders", Bytes::from(value))
            .await
            .expect("publish");
    }
    let broker = restart_after_starts(dir.path(), broker, &[3, 4]).await;
    // Room for one batch, so the default `DropNew` drops the next two.
    let mut resumed = broker
        .subscribe_from_sized("t1", "ns", "orders", 0, StartPosition::Latest, Some(1))
        .await
        .expect("subscribe");
    let join = resumed.join.expect("durable join");
    assert_eq!((join.start_offset, join.live_offset), (2, 2));
    for value in ["c", "d", "e"] {
        broker
            .publish("t1", "ns", "orders", Bytes::from(value))
            .await
            .expect("publish");
    }
    let first = resumed.subscription.drain_ready();
    assert_eq!(first.len(), 1, "the queue held one batch");
    broker
        .publish("t1", "ns", "orders", Bytes::from("f"))
        .await
        .expect("publish");
    let second = resumed.subscription.drain_ready();
    assert_eq!(second.len(), 1);

    let dropped = |previous: u64, envelope: &crate::DeliveryEnvelope| {
        let offset = envelope.base_offset().expect("durable offset");
        offset - previous - 1 - envelope.skipped_before()
    };
    assert_eq!(first[0].base_offset(), Some(4));
    assert_eq!(first[0].skipped_before(), 2);
    assert_eq!(
        dropped(join.start_offset - 1, &first[0]),
        0,
        "no drop at join"
    );
    assert_eq!(second[0].base_offset(), Some(7));
    assert_eq!(dropped(4, &second[0]), 2, "d and e were dropped");
}

async fn durable_broker() -> (tempfile::TempDir, Broker) {
    let dir = tempfile::tempdir().expect("dir");
    let broker = broker_on(dir.path()).await;
    (dir, broker)
}

fn storage_on(dir: &std::path::Path) -> DurableStorage {
    DurableStorage::open(
        dir,
        LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            ..LogConfig::default()
        },
    )
    .expect("storage")
}

async fn broker_on(dir: &std::path::Path) -> Broker {
    let broker = Broker::new(EphemeralCache::new().into()).with_durable_storage(storage_on(dir));
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "ns")
        .await
        .expect("namespace");
    broker
        .register_stream(
            "t1",
            "ns",
            "orders",
            StreamMetadata {
                durable: true,
                shards: 1,
                ..Default::default()
            },
        )
        .await
        .expect("stream");
    broker
}

/// Close `broker`, write a generation-start record for each of `generations`
/// at the log's tail, and open the stream again: what a new leader's blank
/// entries leave behind for the broker that restarts on them.
async fn restart_after_starts(
    dir: &std::path::Path,
    broker: Broker,
    generations: &[u64],
) -> Broker {
    drop(broker);
    let storage = storage_on(dir);
    let log = storage.open_stream("t1", "ns", "orders", 0).expect("log");
    for &generation in generations {
        log.append_generation_start_for_tests(generation)
            .await
            .expect("generation start");
    }
    drop(log);
    storage.shutdown().await.expect("shutdown");
    broker_on(dir).await
}

/// A broker with one in-memory stream, `t1/ns/feed`.
async fn in_memory_broker() -> Broker {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker.register_namespace("t1", "ns").await.expect("ns");
    broker
        .register_stream("t1", "ns", "feed", StreamMetadata::default())
        .await
        .expect("stream");
    broker
}

async fn publish_feed(broker: &Broker, values: &[&str]) {
    for value in values {
        broker
            .publish("t1", "ns", "feed", Bytes::copy_from_slice(value.as_bytes()))
            .await
            .expect("publish");
    }
}

async fn next_payload(receiver: &mut crate::SubscriptionReceiver) -> Bytes {
    let envelope = receiver.recv().await.expect("a batch");
    assert_eq!(envelope.len(), 1);
    envelope.payloads()[0].clone()
}

/// **An in-memory subscription that drops records ends instead of carrying
/// on with a hole in it.** It gets what was queued before the drop, then the
/// end, and says it ended on a loss. Before, the drop went unseen and the
/// subscriber's view of the stream was quietly incomplete.
#[tokio::test]
async fn an_in_memory_subscription_ends_at_its_first_drop() {
    let broker = in_memory_broker().await;
    let subscription = broker
        .subscribe_sized("t1", "ns", "feed", 0, Some(2))
        .await
        .expect("subscribe");
    let (mut receiver, guard) = subscription.into_parts();
    receiver.end_on_loss();
    publish_feed(&broker, &["a", "b", "c"]).await;

    assert_eq!(next_payload(&mut receiver).await, Bytes::from("a"));
    assert_eq!(next_payload(&mut receiver).await, Bytes::from("b"));
    assert!(receiver.recv().await.is_none(), "ended at the drop");
    assert!(receiver.loss_ended());
    assert!(guard.drop_account().expect("subscribed").lost());
}

/// **Nothing published after the drop gets through, even when the queue
/// has room again by then.** Delivering it would hide the hole below it.
#[tokio::test]
async fn an_in_memory_subscription_delivers_nothing_after_the_drop() {
    let broker = in_memory_broker().await;
    let subscription = broker
        .subscribe_sized("t1", "ns", "feed", 0, Some(2))
        .await
        .expect("subscribe");
    let (mut receiver, _guard) = subscription.into_parts();
    receiver.end_on_loss();
    publish_feed(&broker, &["a", "b", "c"]).await;
    assert_eq!(next_payload(&mut receiver).await, Bytes::from("a"));
    // There is room for this one now, but it comes after the lost "c".
    publish_feed(&broker, &["d"]).await;

    assert_eq!(next_payload(&mut receiver).await, Bytes::from("b"));
    assert!(receiver.recv().await.is_none(), "\"d\" came after the drop");
    assert!(receiver.loss_ended());
}

/// A subscription that did not ask to end on a loss keeps the old behavior,
/// for a client that cannot be told: it carries on past the drop.
#[tokio::test]
async fn an_in_memory_subscription_carries_on_unless_it_ends_on_loss() {
    let broker = in_memory_broker().await;
    let subscription = broker
        .subscribe_sized("t1", "ns", "feed", 0, Some(2))
        .await
        .expect("subscribe");
    let (mut receiver, _guard) = subscription.into_parts();
    publish_feed(&broker, &["a", "b", "c"]).await;
    assert_eq!(next_payload(&mut receiver).await, Bytes::from("a"));
    assert_eq!(next_payload(&mut receiver).await, Bytes::from("b"));
    publish_feed(&broker, &["d"]).await;

    assert_eq!(next_payload(&mut receiver).await, Bytes::from("d"));
    assert!(!receiver.loss_ended());
}

/// A drop by the connection's writer, after the queue, ends the subscription
/// too, waking a receiver that is waiting on an empty queue. Everything still
/// queued came after the dropped frame, so none of it is delivered.
#[tokio::test]
async fn a_writer_drop_ends_an_in_memory_subscription() {
    let broker = in_memory_broker().await;
    let subscription = broker
        .subscribe_sized("t1", "ns", "feed", 0, Some(4))
        .await
        .expect("subscribe");
    let (mut receiver, guard) = subscription.into_parts();
    receiver.end_on_loss();
    publish_feed(&broker, &["a"]).await;
    assert_eq!(next_payload(&mut receiver).await, Bytes::from("a"));
    let waiting = tokio::spawn(async move { (receiver.recv().await.is_none(), receiver) });
    tokio::task::yield_now().await;
    let drops = guard.drop_account().expect("subscribed");
    assert!(drops.ends_on_loss());
    drops.dropped(None, 1);

    let (ended, receiver) = tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
        .await
        .expect("woken by the drop")
        .expect("join");
    assert!(ended);
    assert!(receiver.loss_ended());
}
