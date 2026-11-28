//! Replay and the handover to live delivery.
//!
//! This is the seam a subscriber cannot see: history from disk, then whatever
//! queued while that was being written, then live. It has to be contiguous, and
//! it has to be contiguous even though the queue in the middle is allowed to
//! drop. The sink here records what a subscriber would have received, so the
//! offsets can be read back and checked.
use bytes::Bytes;
use felix_broker::{Broker, HistoryRange, StreamMetadata};
use felix_storage::EphemeralCache;
use felix_storage::log::{FsyncMode, LogConfig};
use tempfile::TempDir;

use super::*;

const TENANT: &str = "t1";
const NAMESPACE: &str = "ns";
const STREAM: &str = "orders";
const SUBSCRIPTION: u64 = 7;

/// Records the frames a subscriber would have received.
#[derive(Default)]
struct Recorder {
    frames: Vec<Bytes>,
}

impl EventSink for Recorder {
    async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        self.frames.push(Bytes::copy_from_slice(bytes));
        Ok(())
    }
}

impl Recorder {
    /// Every offset delivered, in the order it was written.
    fn offsets(&self) -> Vec<u64> {
        let mut offsets = Vec::new();
        for frame in &self.frames {
            let frame = felix_wire::Frame::decode(frame.clone()).expect("decode the frame");
            let batch = felix_wire::binary::decode_event_batch(&frame).expect("decode the batch");
            let base = batch.base_offset.expect("offsets were negotiated");
            for index in 0..batch.payloads.len() {
                offsets.push(base + index as u64);
            }
        }
        offsets
    }

    /// Every payload delivered, in order.
    fn payloads(&self) -> Vec<Bytes> {
        let mut payloads = Vec::new();
        for frame in &self.frames {
            let frame = felix_wire::Frame::decode(frame.clone()).expect("decode the frame");
            let batch = felix_wire::binary::decode_event_batch(&frame).expect("decode the batch");
            payloads.extend(batch.payloads);
        }
        payloads
    }

    fn batches(&self) -> usize {
        self.frames.len()
    }

    /// Every record's headers block delivered, in order.
    fn blocks(&self) -> Vec<Option<Bytes>> {
        let mut blocks = Vec::new();
        for frame in &self.frames {
            let frame = felix_wire::Frame::decode(frame.clone()).expect("decode the frame");
            let batch = felix_wire::binary::decode_event_batch(&frame).expect("decode the batch");
            match batch.record_headers {
                Some(headers) => blocks.extend(headers),
                None => blocks.extend(batch.payloads.iter().map(|_| None)),
            }
        }
        blocks
    }

    /// `(base_offset, skipped_before)` of every batch that reported a skip.
    fn skips(&self) -> Vec<(u64, u64)> {
        self.frames
            .iter()
            .map(|frame| {
                let frame = felix_wire::Frame::decode(frame.clone()).expect("decode the frame");
                felix_wire::binary::decode_event_batch(&frame).expect("decode the batch")
            })
            .filter(|batch| batch.skipped_before > 0)
            .map(|batch| (batch.base_offset.expect("offsets"), batch.skipped_before))
            .collect()
    }

    /// Whether any frame carries the skip flag.
    fn any_skip_flag(&self) -> bool {
        self.frames.iter().any(|frame| {
            let frame = felix_wire::Frame::decode(frame.clone()).expect("decode the frame");
            frame.header.flags & felix_wire::FLAG_EVENT_BATCH_SKIPPED != 0
        })
    }
}

/// A broker with a durable stream, so history can be paged from disk.
async fn durable_broker() -> (Arc<Broker>, TempDir) {
    durable_broker_with(|broker| broker).await
}

/// [`durable_broker`] with each subscriber's queue holding `capacity` batches.
async fn durable_broker_holding(capacity: usize) -> (Arc<Broker>, TempDir) {
    durable_broker_with(|broker| broker.with_topic_capacity(capacity).expect("capacity")).await
}

async fn durable_broker_with(configure: impl FnOnce(Broker) -> Broker) -> (Arc<Broker>, TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        LogConfig {
            segment_size_bytes: 4 * 1024,
            index_spacing_bytes: 256,
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            ..LogConfig::default()
        },
    )
    .expect("storage");
    let broker = configure(Broker::new(EphemeralCache::new().into()).with_durable_storage(storage));
    broker.register_tenant(TENANT).await.expect("tenant");
    broker
        .register_namespace(TENANT, NAMESPACE)
        .await
        .expect("namespace");
    broker
        .register_stream(
            TENANT,
            NAMESPACE,
            STREAM,
            StreamMetadata {
                durable: true,
                shards: 1,
                ..Default::default()
            },
        )
        .await
        .expect("stream");
    (Arc::new(broker), dir)
}

fn payload(value: &str) -> Bytes {
    Bytes::copy_from_slice(value.as_bytes())
}

async fn publish(broker: &Broker, values: &[&str]) {
    for value in values {
        broker
            .publish(TENANT, NAMESPACE, STREAM, payload(value))
            .await
            .expect("publish");
    }
}

/// A generation-start record at the tail, as a promoted leader writes it.
async fn generation_start(broker: &Broker) -> u64 {
    broker
        .append_generation_start(TENANT, NAMESPACE, STREAM, 0, 2)
        .await
        .expect("generation start")
}

const SKIPS: EventFormat = EventFormat {
    offsets: true,
    skips: true,
    publisher: false,
    headers: false,
    timestamps: false,
};

#[allow(clippy::too_many_arguments)]
async fn replay(
    sink: &mut Recorder,
    broker: &Arc<Broker>,
    history: Option<HistoryRange>,
    backlog: Vec<(u64, Bytes)>,
    backlog_start: u64,
    subscription: &mut felix_broker::Subscription,
    max_events: usize,
) -> Result<()> {
    replay_as(
        sink,
        broker,
        history,
        backlog,
        backlog_start,
        subscription,
        max_events,
        SKIPS,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn replay_as(
    sink: &mut Recorder,
    broker: &Arc<Broker>,
    history: Option<HistoryRange>,
    backlog: Vec<(u64, Bytes)>,
    backlog_start: u64,
    subscription: &mut felix_broker::Subscription,
    max_events: usize,
    format: EventFormat,
) -> Result<()> {
    write_replay(
        sink,
        broker,
        TENANT,
        NAMESPACE,
        STREAM,
        0,
        SUBSCRIPTION,
        history,
        backlog
            .into_iter()
            .map(|(offset, payload)| felix_broker::RingRecord {
                offset,
                payload,
                publisher: None,
                headers: None,
                timestamp_micros: None,
            })
            .collect(),
        backlog_start,
        subscription,
        max_events,
        1024 * 1024,
        format,
        None,
        None,
        false,
    )
    .await
    .map(|_| ())
}

/// History is paged from disk in order, and the offsets on the wire are the log
/// offsets — a subscriber uses them to tell a gap from a pause.
#[tokio::test]
async fn history_is_replayed_from_disk_in_order() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b", "c", "d"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 4,
        }),
        Vec::new(),
        4,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1, 2, 3]);
    assert_eq!(
        sink.payloads(),
        vec![payload("a"), payload("b"), payload("c"), payload("d")],
    );
}

/// The range is half-open: `until_offset` is where live delivery picks up, so
/// replaying it would deliver that record twice.
#[tokio::test]
async fn the_history_range_stops_before_its_end() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b", "c", "d"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 1,
            until_offset: 3,
        }),
        Vec::new(),
        3,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![1, 2]);
}

/// A generation-start record takes an offset but is never an event. History
/// across one delivers every event at its own offset and says the offset it
/// passed over held nothing, so the jump does not read as a drop.
#[tokio::test]
async fn history_across_a_generation_start_reports_the_skip() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b"]).await;
    assert_eq!(generation_start(&broker).await, 2);
    publish(&broker, &["c", "d"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 5,
        }),
        Vec::new(),
        5,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1, 3, 4]);
    assert_eq!(
        sink.payloads(),
        vec![payload("a"), payload("b"), payload("c"), payload("d")],
    );
    assert_eq!(sink.skips(), vec![(3, 1)]);
}

/// **Membership and counter records are skips, not drops.** Each takes an
/// offset and is never an event, so history across them delivers the next
/// event at its own offset and reports exactly the offsets passed over. A
/// consumer checking offsets sees a jump of 4 covered by a skip of 3, which
/// is no drop.
#[tokio::test]
async fn history_across_membership_and_counter_records_reports_the_skip() {
    use felix_storage::log::{AppendRecord, RecordMark};
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b"]).await;
    let log = broker
        .shard_log(felix_broker::LogKind::Stream, TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("log");
    let records: Vec<AppendRecord> = [
        (RecordMark::Membership, "set"),
        (RecordMark::CounterDelta, "add"),
        (RecordMark::CounterCheckpoint, "sums"),
        (RecordMark::None, "c"),
    ]
    .into_iter()
    .map(|(mark, value)| AppendRecord {
        payload: payload(value),
        timestamp_micros: 1,
        mark,
        publisher: None,
        headers: None,
    })
    .collect();
    let appended = log
        .append_v9_for_tests(&records, 1)
        .await
        .expect("v9 append");
    broker
        .adopt_replicated(TENANT, NAMESPACE, STREAM, 0, appended.last_offset + 1)
        .await
        .expect("adopt");
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 6,
        }),
        Vec::new(),
        6,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1, 5]);
    assert_eq!(
        sink.payloads(),
        vec![payload("a"), payload("b"), payload("c")]
    );
    assert_eq!(sink.skips(), vec![(5, 3)]);
}

/// Resuming exactly at a generation start's offset starts at the next event.
#[tokio::test]
async fn a_resume_at_a_generation_start_begins_with_the_next_event() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b"]).await;
    generation_start(&broker).await;
    publish(&broker, &["c", "d"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 2,
            until_offset: 5,
        }),
        Vec::new(),
        5,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![3, 4]);
    assert_eq!(sink.skips(), vec![(3, 1)]);
}

/// A history range whose last offset is a generation start must end. Reading
/// from it returns only the event after the range, and a replay that did not
/// step past it would read the same page forever.
#[tokio::test]
async fn a_history_range_ending_on_a_generation_start_finishes() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b"]).await;
    generation_start(&broker).await;
    publish(&broker, &["c"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        replay(
            &mut sink,
            &broker,
            Some(HistoryRange {
                from_offset: 0,
                until_offset: 3,
            }),
            vec![(3, payload("c"))],
            3,
            &mut subscription,
            64,
        ),
    )
    .await
    .expect("the replay finished")
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1, 3]);
    // The skip carries over from history to the backlog record after it.
    assert_eq!(sink.skips(), vec![(3, 1)]);
}

/// The ring never holds a generation start, so a backlog straddling one has a
/// hole. The hole is read from disk and becomes a skip.
#[tokio::test]
async fn a_backlog_across_a_generation_start_reports_the_skip() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b"]).await;
    generation_start(&broker).await;
    publish(&broker, &["c"]).await;
    let resumed = broker
        .subscribe_from(
            TENANT,
            NAMESPACE,
            STREAM,
            0,
            felix_wire::StartPosition::Offset(0),
        )
        .await
        .expect("subscribe");
    assert!(resumed.history.is_none(), "the ring holds all of it");
    let mut subscription = resumed.subscription;
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        None,
        resumed
            .backlog
            .into_iter()
            .map(|record| (record.offset, record.payload))
            .collect(),
        resumed.backlog_start,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1, 3]);
    assert_eq!(sink.skips(), vec![(3, 1)]);
}

/// A client that did not offer the skip bit gets exactly the frames it got
/// before: offsets, and a jump where the generation start is.
#[tokio::test]
async fn a_client_without_the_skip_bit_gets_offsets_only() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b"]).await;
    generation_start(&broker).await;
    publish(&broker, &["c"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay_as(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 4,
        }),
        Vec::new(),
        4,
        &mut subscription,
        64,
        EventFormat {
            offsets: true,
            skips: false,
            publisher: false,
            headers: false,
            timestamps: false,
        },
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1, 3]);
    assert!(!sink.any_skip_flag());
}

/// Live delivery after a generation start: the first publish after it carries
/// the skip on its envelope, the one every subscriber shares.
#[tokio::test]
async fn the_first_publish_after_a_generation_start_carries_the_skip() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    generation_start(&broker).await;
    publish(&broker, &["b", "c"]).await;

    let ready = subscription.drain_ready();
    let envelopes: Vec<_> = ready
        .iter()
        .map(|envelope| (envelope.base_offset(), envelope.skipped_before()))
        .collect();
    assert_eq!(envelopes, vec![(Some(2), 1), (Some(3), 0)]);
}

/// History runs before the backlog, and the two are contiguous.
#[tokio::test]
async fn history_is_followed_by_the_backlog() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 2,
        }),
        vec![(2, payload("c")), (3, payload("d"))],
        4,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1, 2, 3]);
    assert_eq!(sink.payloads().last(), Some(&payload("d")));
}

/// **A publish that lands during replay is delivered, not lost.** The live
/// subscription is registered before replay starts, so records queue on it the
/// whole time replay is writing; the catch-up pass is what carries them across.
#[tokio::test]
async fn a_publish_that_arrives_during_replay_is_carried_across() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");

    // Queued on the live subscription after it was registered, which is exactly
    // where a publish concurrent with replay ends up.
    publish(&broker, &["c", "d"]).await;

    let mut sink = Recorder::default();
    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 2,
        }),
        Vec::new(),
        2,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(
        sink.offsets(),
        vec![0, 1, 2, 3],
        "a publish concurrent with replay was dropped at the handover",
    );
}

/// **A gap the subscriber queue dropped is filled from disk.** The queue is a
/// shortcut; the log is the authority. Without this, a long replay silently
/// loses whatever the bounded queue evicted while it ran.
#[tokio::test]
async fn a_gap_left_by_the_queue_is_filled_from_disk() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b", "c", "d", "e"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");

    // Only the tail is queued: offsets 2 and 3 are on disk and nowhere else,
    // which is what an eviction looks like from here.
    publish(&broker, &["f"]).await;

    let mut sink = Recorder::default();
    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 2,
        }),
        Vec::new(),
        2,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(
        sink.offsets(),
        vec![0, 1, 2, 3, 4, 5],
        "the records the queue never held were not paged back in",
    );
}

/// A queued record that history already covered is not sent again. The two
/// sources overlap by construction, and a duplicate is as visible to a client
/// as a gap.
#[tokio::test]
async fn a_queued_record_already_covered_by_history_is_not_repeated() {
    let (broker, _dir) = durable_broker().await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    publish(&broker, &["a", "b", "c"]).await;

    let mut sink = Recorder::default();
    replay(
        &mut sink,
        &broker,
        // History covers everything already queued.
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 3,
        }),
        Vec::new(),
        3,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1, 2]);
}

/// Nothing to replay writes nothing, rather than an empty batch a subscriber
/// would have to interpret.
#[tokio::test]
async fn an_empty_replay_writes_nothing() {
    let (broker, _dir) = durable_broker().await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        None,
        Vec::new(),
        0,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.batches(), 0);
}

/// The batch limit is respected while the offsets stay contiguous across the
/// batches it produces.
#[tokio::test]
async fn replay_is_split_into_batches_without_losing_the_run() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b", "c", "d", "e", "f"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 6,
        }),
        Vec::new(),
        6,
        &mut subscription,
        2,
    )
    .await
    .expect("replay");

    assert_eq!(sink.batches(), 3, "the batch limit was not applied");
    assert_eq!(sink.offsets(), vec![0, 1, 2, 3, 4, 5]);
}

/// A backlog handed in without any history is delivered as it stands.
#[tokio::test]
async fn a_backlog_without_history_is_delivered() {
    let (broker, _dir) = durable_broker().await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        None,
        vec![(0, payload("a")), (1, payload("b"))],
        2,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1]);
}

/// A history range that starts past the end of the log stops rather than
/// spinning on empty reads.
#[tokio::test]
async fn a_history_range_past_the_end_of_the_log_stops() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 50,
            until_offset: 60,
        }),
        Vec::new(),
        60,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.batches(), 0);
}

/// The batch builder, on its own: a run is kept together, and a break in the
/// offsets closes the batch — a batch carries one base offset, so a gap inside
/// one would misplace everything after it.
mod batching {
    use super::*;

    #[test]
    fn a_break_in_the_offsets_closes_the_batch() {
        let mut batch = ReplayBatch::new(64, 1024);
        assert!(batch.push(0, payload("a"), 0, None, None, None).is_none());
        assert!(batch.push(1, payload("b"), 0, None, None, None).is_none());

        let closed = batch
            .push(9, payload("c"), 0, None, None, None)
            .expect("the run broke");

        assert_eq!(closed.offsets(), vec![0, 1]);
        assert_eq!(batch.take().expect("the new run").offsets(), vec![9]);
    }

    #[test]
    fn the_byte_limit_closes_a_batch() {
        let mut batch = ReplayBatch::new(64, 4);
        assert!(batch.push(0, payload("aaa"), 0, None, None, None).is_none());

        let closed = batch
            .push(1, payload("bbb"), 0, None, None, None)
            .expect("over the byte limit");

        assert_eq!(closed.payloads.len(), 1);
    }

    /// A single record larger than the limit still goes: the alternative is a
    /// record that can never be delivered.
    #[test]
    fn a_record_larger_than_the_limit_is_still_delivered() {
        let mut batch = ReplayBatch::new(64, 1);
        assert!(
            batch
                .push(0, payload("a much larger payload"), 0, None, None, None)
                .is_none()
        );
        assert_eq!(batch.take().expect("the record").payloads.len(), 1);
    }

    /// Records of different publishes share a frame, each with its own time,
    /// but a frame has a time for every record or for none.
    #[test]
    fn each_record_keeps_its_time() {
        let mut batch = ReplayBatch::new(64, 1024);
        assert!(
            batch
                .push(0, payload("a"), 0, None, Some(10), None)
                .is_none()
        );
        assert!(
            batch
                .push(1, payload("b"), 0, None, Some(20), None)
                .is_none()
        );
        let closed = batch
            .push(2, payload("c"), 0, None, None, None)
            .expect("a record without a time");
        assert_eq!(closed.timestamps, Some(vec![10, 20]));
        assert_eq!(batch.take().expect("the new run").timestamps, None);
    }

    #[test]
    fn an_empty_batch_has_nothing_to_take() {
        let mut batch = ReplayBatch::new(64, 1024);
        assert!(batch.take().is_none());
    }
}

/// **Drops the replay filled from disk do not end the subscription; a drop
/// after it does, without a gap.** The live queue holds one batch and drops 3
/// and 4 while history is written, but history covers them. Once caught up, 5
/// is queued and 6 dropped. The queue keeps only its first and latest drop, and
/// the first was covered, so it ends where the replay did, at 5: 5 comes again
/// on the resubscribe and nothing is skipped.
#[tokio::test]
async fn a_lag_after_catch_up_ends_where_the_replay_did() {
    let (broker, _dir) = durable_broker_holding(1).await;
    publish(&broker, &["a", "b"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    // 2 is queued; 3 and 4 find the queue full.
    publish(&broker, &["c", "d", "e"]).await;
    let mut sink = Recorder::default();

    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 5,
        }),
        Vec::new(),
        5,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");
    assert_eq!(sink.offsets(), vec![0, 1, 2, 3, 4]);

    let (mut live, _guard) = subscription.into_parts();
    live.end_on_lag();
    assert_eq!(live.lagged(), None, "every drop so far was replayed");
    // 5 is queued; 6 is dropped.
    publish(&broker, &["f", "g"]).await;
    let end = tokio::time::timeout(std::time::Duration::from_secs(2), live.recv())
        .await
        .expect("the drop ends the subscription");
    assert!(end.is_none());
    assert_eq!(live.lag_ended(), Some(5));
}

/// A batch that queued on the live subscription while replay ran is delivered
/// with its headers blocks, aligned with its records.
#[tokio::test]
async fn a_queued_batch_is_delivered_with_its_blocks() {
    let (broker, _dir) = durable_broker_with(|broker| {
        broker.record_headers_when(|| true);
        broker
    })
    .await;
    publish(&broker, &["a", "b"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");

    let (first, last) = (block("first"), block("last"));
    let handle = broker
        .resolve_stream_handle(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("handle");
    broker
        .publish_batch_with_outcome(
            &handle,
            &[payload("c"), payload("d"), payload("e")],
            None,
            Some(&[Some(first.clone()), None, Some(last.clone())]),
        )
        .await
        .expect("publish");

    let mut sink = Recorder::default();
    replay_as(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 2,
        }),
        Vec::new(),
        2,
        &mut subscription,
        64,
        EventFormat {
            headers: true,
            ..SKIPS
        },
    )
    .await
    .expect("replay");

    assert_eq!(sink.offsets(), vec![0, 1, 2, 3, 4]);
    assert_eq!(
        sink.blocks(),
        vec![None, None, Some(first), None, Some(last)]
    );
}

/// A subscriber that did not negotiate headers gets none of them.
#[tokio::test]
async fn a_queued_batch_loses_its_blocks_without_the_extension() {
    let (broker, _dir) = durable_broker_with(|broker| {
        broker.record_headers_when(|| true);
        broker
    })
    .await;
    publish(&broker, &["a"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let handle = broker
        .resolve_stream_handle(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("handle");
    broker
        .publish_batch_with_outcome(&handle, &[payload("b")], None, Some(&[Some(block("k"))]))
        .await
        .expect("publish");

    let mut sink = Recorder::default();
    replay(
        &mut sink,
        &broker,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 1,
        }),
        Vec::new(),
        1,
        &mut subscription,
        64,
    )
    .await
    .expect("replay");

    assert_eq!(sink.blocks(), vec![None, None]);
}

fn block(key: &str) -> Bytes {
    felix_wire::RecordHeaders {
        key: Some(payload(key)),
        headers: Vec::new(),
    }
    .encode()
    .expect("block")
}

/// A block counts toward a replay batch's byte limit like the payload.
#[test]
fn a_block_counts_toward_a_replay_batchs_byte_limit() {
    let mut batch = ReplayBatch::new(64, 20);
    let key = block("k");
    assert!(
        batch
            .push(0, payload("aaaaa"), 0, None, None, Some(key.clone()))
            .is_none()
    );
    let closed = batch
        .push(1, payload("bbbbb"), 0, None, None, Some(key))
        .expect("15 bytes each: the second is over 20");
    assert_eq!(closed.payloads.len(), 1);
}

/// With an end, a replay stops before it, whether it falls in the disk
/// history or the ring backlog, and says it got there.
#[tokio::test]
async fn a_replay_stops_before_its_end() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b", "c", "d", "e", "f"]).await;

    for (end, expected) in [(2, vec![0, 1]), (5, vec![0, 1, 2, 3, 4])] {
        let mut subscription = broker
            .subscribe(TENANT, NAMESPACE, STREAM, 0)
            .await
            .expect("subscribe");
        let mut sink = Recorder::default();
        let backlog = (3..6)
            .map(|offset| felix_broker::RingRecord {
                offset,
                payload: payload("x"),
                publisher: None,
                headers: None,
                timestamp_micros: None,
            })
            .collect();
        let reached = write_replay(
            &mut sink,
            &broker,
            TENANT,
            NAMESPACE,
            STREAM,
            0,
            SUBSCRIPTION,
            Some(HistoryRange {
                from_offset: 0,
                until_offset: 3,
            }),
            backlog,
            3,
            &mut subscription,
            64,
            1024 * 1024,
            SKIPS,
            Some(end),
            None,
            false,
        )
        .await
        .expect("replay");
        assert!(reached);
        assert_eq!(sink.offsets(), expected, "end {end}");
    }
}

/// A replay whose range does not reach the end leaves the rest to live
/// delivery.
#[tokio::test]
async fn a_replay_short_of_its_end_is_not_over() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();
    let reached = write_replay(
        &mut sink,
        &broker,
        TENANT,
        NAMESPACE,
        STREAM,
        0,
        SUBSCRIPTION,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 2,
        }),
        Vec::new(),
        2,
        &mut subscription,
        64,
        1024 * 1024,
        SKIPS,
        Some(10),
        None,
        false,
    )
    .await
    .expect("replay");
    assert!(!reached);
    assert_eq!(sink.offsets(), vec![0, 1]);
}

/// A bounded range below the tail is read from disk alone.
#[tokio::test]
async fn history_alone_stops_before_its_end() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b", "c", "d"]).await;
    let mut sink = Recorder::default();
    write_history(
        &mut sink,
        &broker,
        TENANT,
        NAMESPACE,
        STREAM,
        0,
        SUBSCRIPTION,
        1,
        3,
        64,
        1024 * 1024,
        SKIPS,
        None,
    )
    .await
    .expect("history");
    assert_eq!(sink.offsets(), vec![1, 2]);
}

/// A record past the end does not hide the records below it that the ring
/// or the queue dropped: the gap is paged from disk before the replay stops.
#[tokio::test]
async fn a_replay_fills_a_hole_below_its_end_before_stopping() {
    let (broker, _dir) = durable_broker().await;
    publish(&broker, &["a", "b", "c", "d", "e", "f", "g", "h"]).await;
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut sink = Recorder::default();
    // The ring holds only offset 7, so 3..7 is a hole below the end.
    let backlog = vec![felix_broker::RingRecord {
        offset: 7,
        payload: payload("h"),
        publisher: None,
        headers: None,
        timestamp_micros: None,
    }];
    let reached = write_replay(
        &mut sink,
        &broker,
        TENANT,
        NAMESPACE,
        STREAM,
        0,
        SUBSCRIPTION,
        Some(HistoryRange {
            from_offset: 0,
            until_offset: 3,
        }),
        backlog,
        7,
        &mut subscription,
        64,
        1024 * 1024,
        SKIPS,
        Some(6),
        None,
        false,
    )
    .await
    .expect("replay");
    assert!(reached);
    assert_eq!(sink.offsets(), vec![0, 1, 2, 3, 4, 5]);
}

/// Publishes enough to push the ring past what a replay has not written
/// yet, on its first write.
struct EvictingSink {
    broker: Arc<Broker>,
    evicted: bool,
    payloads: Vec<Bytes>,
}

impl EventSink for EvictingSink {
    async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        let frame = felix_wire::Frame::decode(Bytes::copy_from_slice(bytes)).expect("frame");
        let batch = felix_wire::binary::decode_event_batch(&frame).expect("batch");
        self.payloads.extend(batch.payloads);
        if !self.evicted {
            self.evicted = true;
            for n in 0..400 {
                self.broker
                    .publish(TENANT, NAMESPACE, STREAM, big(10_000 + n))
                    .await
                    .expect("publish");
            }
        }
        Ok(())
    }
}

fn big(n: usize) -> Bytes {
    let mut bytes = format!("r{n}:").into_bytes();
    bytes.resize(16 * 1024, 0);
    Bytes::from(bytes)
}

/// **An in-memory resume whose ring moves past what it has not written yet
/// ends as lagged, never skipping.** The resume copies only the newest part
/// of the ring and pages the rest from it; there is no disk behind an
/// in-memory ring, so records it let go of before they were written are
/// reported with where they start, and everything before that went out in
/// order.
#[tokio::test]
async fn an_in_memory_replay_the_ring_outruns_ends_as_lagged() {
    let broker = Broker::new(EphemeralCache::new().into())
        .with_replay_ring_max_bytes(4 * 1024 * 1024, 0)
        .with_topic_capacity(4096)
        .expect("capacity");
    broker.register_tenant(TENANT).await.expect("tenant");
    broker
        .register_namespace(TENANT, NAMESPACE)
        .await
        .expect("namespace");
    broker
        .register_stream(TENANT, NAMESPACE, STREAM, StreamMetadata::default())
        .await
        .expect("stream");
    let broker = Arc::new(broker);
    for n in 0..200 {
        broker
            .publish(TENANT, NAMESPACE, STREAM, big(n))
            .await
            .expect("publish");
    }
    let mut resumed = broker
        .subscribe_from(
            TENANT,
            NAMESPACE,
            STREAM,
            0,
            felix_wire::StartPosition::Offset(0),
        )
        .await
        .expect("subscribe");
    let history = resumed.history.expect("paged from the ring");
    assert_eq!(history.from_offset, 0);
    let mut sink = EvictingSink {
        broker: Arc::clone(&broker),
        evicted: false,
        payloads: Vec::new(),
    };
    let format = EventFormat {
        offsets: false,
        skips: false,
        publisher: false,
        headers: false,
        timestamps: false,
    };
    let err = write_replay(
        &mut sink,
        &broker,
        TENANT,
        NAMESPACE,
        STREAM,
        0,
        SUBSCRIPTION,
        Some(history),
        resumed.backlog,
        resumed.backlog_start,
        &mut resumed.subscription,
        16,
        1024 * 1024,
        format,
        None,
        None,
        true,
    )
    .await
    .expect_err("the ring outran the replay");
    assert!(
        err.downcast_ref::<ReplayLagged>().is_some(),
        "lagged: {err:#}"
    );
    let written = sink.payloads.len() as u64;
    assert!(written > 0 && written < history.until_offset);
    let expected: Vec<Bytes> = (0..written as usize).map(big).collect();
    assert_eq!(sink.payloads, expected, "a prefix, in order");
}
