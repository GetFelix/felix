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
    let dir = tempfile::tempdir().expect("dir");
    let storage = DurableStorage::open(
        dir.path(),
        LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            ..LogConfig::default()
        },
    )
    .expect("storage");
    let broker = Broker::new(EphemeralCache::new().into()).with_durable_storage(storage);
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
    for value in ["a", "b"] {
        broker
            .publish("t1", "ns", "orders", Bytes::from(value))
            .await
            .expect("publish");
    }
    for generation in [3, 4] {
        broker
            .append_generation_start("t1", "ns", "orders", 0, generation)
            .await
            .expect("generation start");
    }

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
    let (_dir, broker) = durable_broker().await;
    broker
        .append_generation_start("t1", "ns", "orders", 0, 2)
        .await
        .expect("generation start");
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
    let (_dir, broker) = durable_broker().await;
    for value in ["a", "b"] {
        broker
            .publish("t1", "ns", "orders", Bytes::from(value))
            .await
            .expect("publish");
    }
    for generation in [3, 4] {
        broker
            .append_generation_start("t1", "ns", "orders", 0, generation)
            .await
            .expect("generation start");
    }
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
    let storage = DurableStorage::open(
        dir.path(),
        LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            ..LogConfig::default()
        },
    )
    .expect("storage");
    let broker = Broker::new(EphemeralCache::new().into()).with_durable_storage(storage);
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
    (dir, broker)
}

/// A ring of small records keeps them up to its byte bound, not to a fixed
/// count, and a resume inside it is served whole from memory: the part the
/// subscribe does not copy under the log lock is paged from the ring, and
/// the pages meet the backlog with no gap and no duplicate.
#[tokio::test]
async fn a_resume_inside_a_ring_of_small_records_reads_no_disk() {
    const RECORDS: u64 = 20_000;
    let (_dir, broker) = durable_broker().await;
    let payloads: Vec<Bytes> = (0..RECORDS).map(|n| Bytes::from(format!("r{n}"))).collect();
    for chunk in payloads.chunks(500) {
        broker
            .publish_batch("t1", "ns", "orders", 0, chunk)
            .await
            .expect("publish");
    }
    let resumed = broker
        .subscribe_from("t1", "ns", "orders", 0, StartPosition::Offset(0))
        .await
        .expect("subscribe");
    // The whole ring is not copied under the lock.
    let history = resumed.history.expect("history below the copied backlog");
    assert_eq!(history.from_offset, 0);
    assert_eq!(history.until_offset, resumed.backlog_start);
    assert!(resumed.backlog_start > 0);

    let mut offsets = Vec::new();
    let mut next = 0;
    while next < history.until_offset {
        let page = broker
            .read_page(("t1", "ns", "orders", 0), next, 64 * 1024, true)
            .await
            .expect("read");
        let super::Page::Ring(records) = page else {
            panic!("offset {next} went to disk though the ring holds it");
        };
        for record in records {
            if record.offset >= history.until_offset {
                break;
            }
            assert_eq!(record.payload, payloads[record.offset as usize]);
            offsets.push(record.offset);
            next = record.offset + 1;
        }
    }
    offsets.extend(resumed.backlog.iter().map(|record| record.offset));
    assert_eq!(offsets, (0..RECORDS).collect::<Vec<_>>());
}

/// What the ring serves for a range is what the log serves for it.
#[tokio::test]
async fn a_page_from_the_ring_matches_the_log() {
    let (_dir, broker) = durable_broker().await;
    let payloads: Vec<Bytes> = (0..50u32).map(|n| Bytes::from(format!("p{n}"))).collect();
    broker
        .publish_batch("t1", "ns", "orders", 0, &payloads)
        .await
        .expect("publish");
    let ring = broker
        .read_replay("t1", "ns", "orders", 0, 10, 1 << 20)
        .await
        .expect("ring");
    let log = broker
        .read_committed("t1", "ns", "orders", 0, 10, 1 << 20)
        .await
        .expect("log");
    assert_eq!(ring.len(), 40);
    assert_eq!(ring.len(), log.len());
    for (ring, log) in ring.iter().zip(&log) {
        assert_eq!(ring.offset, log.offset);
        assert_eq!(ring.payload, log.payload);
        assert_eq!(ring.publisher, log.publisher);
        assert_eq!(ring.timestamp_micros, Some(log.timestamp_micros));
    }
}

/// An in-memory stream pages a resume from its ring too, and once the ring
/// has let go of where the page starts the answer is too old, never a page
/// from further on.
#[tokio::test]
async fn an_in_memory_page_the_ring_dropped_is_too_old() {
    let broker = Broker::new(EphemeralCache::new().into()).with_replay_ring_max_bytes(1 << 20, 0);
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "ns")
        .await
        .expect("namespace");
    broker
        .register_stream("t1", "ns", "orders", StreamMetadata::default())
        .await
        .expect("stream");
    let payload = Bytes::from(vec![7u8; 4096]);
    for _ in 0..200 {
        broker
            .publish("t1", "ns", "orders", payload.clone())
            .await
            .expect("publish");
    }
    let page = broker
        .read_replay("t1", "ns", "orders", 0, 0, 64 * 1024)
        .await
        .expect("in the ring");
    assert_eq!(page.first().map(|record| record.offset), Some(0));
    for _ in 0..400 {
        broker
            .publish("t1", "ns", "orders", payload.clone())
            .await
            .expect("publish");
    }
    match broker
        .read_replay("t1", "ns", "orders", 0, 16, 64 * 1024)
        .await
    {
        Err(BrokerError::CursorTooOld {
            oldest, requested, ..
        }) => {
            assert_eq!(requested, 16);
            assert!(oldest > 16);
        }
        other => panic!("expected too old, got {other:?}"),
    }
}
