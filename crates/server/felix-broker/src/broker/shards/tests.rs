//! Hydrating a durable stream's replay ring on restart.

use bytes::Bytes;
use felix_storage::EphemeralCache;
use felix_storage::log::{FsyncMode, LogConfig};

use crate::{Broker, DurableStorage, StreamMetadata};

fn config() -> LogConfig {
    LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        ..LogConfig::default()
    }
}

async fn broker(storage: &DurableStorage) -> Broker {
    let broker = Broker::new(EphemeralCache::new().into()).with_durable_storage(storage.clone());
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

/// A log ending in a generation-start record still hydrates the ring. The
/// window reaches the tail even though its last client record is one short
/// of it, so a cursor from before the restart replays from memory rather
/// than being told it is too old.
#[tokio::test]
async fn a_log_ending_in_a_generation_start_still_hydrates_the_ring() {
    let dir = tempfile::tempdir().expect("dir");
    let cursor;
    {
        let storage = DurableStorage::open(dir.path(), config()).expect("storage");
        let broker = broker(&storage).await;
        cursor = broker
            .cursor_tail("t1", "ns", "orders", 0)
            .await
            .expect("cursor");
        for value in ["a", "b"] {
            broker
                .publish("t1", "ns", "orders", Bytes::from(value))
                .await
                .expect("publish");
        }
        let log = storage.open_stream("t1", "ns", "orders", 0).expect("log");
        assert_eq!(
            log.append_generation_start_for_tests(2)
                .await
                .expect("marker"),
            2
        );
        storage.shutdown().await.expect("shutdown");
    }

    let storage = DurableStorage::open(dir.path(), config()).expect("storage");
    let broker = broker(&storage).await;
    let (backlog, _sub) = broker
        .subscribe_with_cursor("t1", "ns", "orders", 0, cursor)
        .await
        .expect("replay from the ring");
    assert_eq!(backlog, vec![Bytes::from("a"), Bytes::from("b")]);
    let tail = broker
        .cursor_tail("t1", "ns", "orders", 0)
        .await
        .expect("tail");
    assert_eq!(tail.next_seq(), 3);
}

/// Membership and counter records are not in the ring and do not cut its
/// window short: a cursor from before the restart replays the events around
/// them from memory, and the tail counts their offsets.
#[tokio::test]
async fn membership_and_counter_records_stay_out_of_the_ring() {
    use felix_storage::log::{AppendRecord, RecordMark};
    let dir = tempfile::tempdir().expect("dir");
    let cursor;
    {
        let storage = DurableStorage::open(dir.path(), config()).expect("storage");
        let broker = broker(&storage).await;
        cursor = broker
            .cursor_tail("t1", "ns", "orders", 0)
            .await
            .expect("cursor");
        for value in ["a", "b"] {
            broker
                .publish("t1", "ns", "orders", Bytes::from(value))
                .await
                .expect("publish");
        }
        let log = storage.open_stream("t1", "ns", "orders", 0).expect("log");
        let records: Vec<AppendRecord> = [
            (RecordMark::Membership, "set"),
            (RecordMark::CounterDelta, "add"),
            (RecordMark::None, "c"),
            (RecordMark::CounterCheckpoint, "sums"),
        ]
        .into_iter()
        .map(|(mark, payload)| AppendRecord {
            payload: Bytes::from(payload),
            timestamp_micros: 1,
            mark,
            publisher: None,
            headers: None,
        })
        .collect();
        log.append_at_generation_for_tests(&records, 1)
            .await
            .expect("v9 append");
        storage.shutdown().await.expect("shutdown");
    }

    let storage = DurableStorage::open(dir.path(), config()).expect("storage");
    let broker = broker(&storage).await;
    let (backlog, _sub) = broker
        .subscribe_with_cursor("t1", "ns", "orders", 0, cursor)
        .await
        .expect("replay from the ring");
    assert_eq!(
        backlog,
        vec![Bytes::from("a"), Bytes::from("b"), Bytes::from("c")]
    );
    let tail = broker
        .cursor_tail("t1", "ns", "orders", 0)
        .await
        .expect("tail");
    assert_eq!(tail.next_seq(), 6);
}

mod engine_log {
    //! A stream over its engine's log: a shard on Raft.

    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use felix_storage::disk_log::DiskLog;
    use felix_storage::{CommitSequencer, EphemeralCache};
    use parking_lot::Mutex;

    use super::config;
    use crate::durable::StreamLog;
    use crate::{
        Broker, BrokerError, LogDelivery, ProposalCommitted, ProposalFailed, ReadBound, ReadBounds,
        SequenceReuse, StartPosition, StreamHandle, StreamMetadata,
    };

    #[derive(Debug)]
    struct Bound(Mutex<ReadBound>);

    impl ReadBounds for Bound {
        fn stream_bound(&self, _: &str, _: &str, _: &str, _: u32) -> ReadBound {
            *self.0.lock()
        }
    }

    /// A broker that leaves durable streams to their engines, with one
    /// registered, and the bound its engine states.
    async fn broker(bound: ReadBound) -> (Broker, Arc<Bound>) {
        broker_with(bound, None).await
    }

    /// [`broker`], with a ring of `capacity` records.
    async fn broker_with(bound: ReadBound, capacity: Option<usize>) -> (Broker, Arc<Bound>) {
        broker_from(bound, |broker| match capacity {
            Some(capacity) => broker.with_log_capacity(capacity).expect("capacity"),
            None => broker,
        })
        .await
    }

    /// [`broker`], configured by `make`.
    async fn broker_from(
        bound: ReadBound,
        make: impl FnOnce(Broker) -> Broker,
    ) -> (Broker, Arc<Bound>) {
        let bounds = Arc::new(Bound(Mutex::new(bound)));
        let broker = make(Broker::new(EphemeralCache::new().into()));
        broker.leave_durable_streams_to_engines();
        broker.set_read_bounds(Arc::clone(&bounds) as Arc<dyn ReadBounds>);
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
        (broker, bounds)
    }

    /// Await `work`, which waits on the log's append thread, with a paused
    /// clock held still. Tokio cannot see that thread, so a runtime waiting
    /// on it looks idle and auto-advance fires whatever timer is next, such
    /// as a reader's 5 s deadline (#3604). A blocking task in flight stops
    /// auto-advance.
    async fn clock_held<T>(work: impl std::future::Future<Output = T>) -> T {
        let (done, wait) = std::sync::mpsc::channel::<()>();
        let held = tokio::task::spawn_blocking(move || {
            let _ = wait.recv();
        });
        let out = work.await;
        drop(done);
        held.await.expect("held");
        out
    }

    /// **A wait on a thread tokio cannot see does not run a paused clock
    /// past a deadline (#3604).** The reply comes after 20 ms of real time,
    /// before a 5 s timer that auto-advance alone would fire first.
    #[tokio::test(start_paused = true)]
    async fn a_held_clock_waits_for_an_untracked_thread() {
        let (reply, replied) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            let _ = reply.send(());
        });
        tokio::select! {
            biased;
            replied = clock_held(replied) => replied.expect("replied"),
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("the clock ran on"),
        }
    }

    /// The engine's log with `records` entries written, committed or not.
    async fn engine_log(dir: &std::path::Path, records: usize) -> StreamLog {
        let log = StreamLog::from_log(DiskLog::open(dir, "orders", config()).expect("log"));
        if records == 0 {
            return log;
        }
        let payloads: Vec<Bytes> = (0..records).map(|n| Bytes::from(n.to_string())).collect();
        let order = Arc::new(CommitSequencer::new(0));
        let (pending, _turn) = clock_held(log.begin_append(&payloads, &[], None, 1, &order))
            .await
            .expect("append");
        log.commit(&pending).await.expect("commit");
        log
    }

    async fn open(broker: &Broker, log: &StreamLog) -> StreamHandle {
        broker
            .open_stream_on_engine_log("t1", "ns", "orders", 0, log.clone())
            .await
            .expect("open")
    }

    /// **A stream on its engine's log starts at what the engine committed,
    /// not at the log's tail.** Entries past the commit index may be cut by
    /// a later leader. Counted, a reader asking for the latest would join
    /// above records that then never existed.
    #[tokio::test]
    async fn it_starts_at_the_committed_end_not_the_tail() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 5).await;
        let (broker, _) = broker(ReadBound::Committed(3)).await;
        let handle = open(&broker, &log).await;
        assert_eq!(handle.tail_seq(), 3);
        assert_eq!(log.tail_offset().await.expect("tail"), 5);
    }

    /// **Leading brings it up to the committed end, not the tail.** The
    /// hybrid's rule (the log's tail) would count a deposed leader's
    /// entries.
    #[tokio::test]
    async fn leading_moves_it_to_the_committed_end() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 5).await;
        let (broker, bound) = broker(ReadBound::Refused).await;
        let handle = open(&broker, &log).await;
        assert_eq!(handle.tail_seq(), 0, "nothing is known committed yet");

        // The engine cannot say yet: nothing moves, and the caller is told.
        let moved = broker
            .lead_from_tail("t1", "ns", "orders", 0)
            .await
            .expect("lead");
        assert!(!moved, "a stream with no bound was reported at its tail");
        assert_eq!(handle.tail_seq(), 0);
        let absent = broker
            .lead_from_tail("t1", "ns", "orders", 7)
            .await
            .expect("lead");
        assert!(!absent, "a shard not open here was reported at its tail");

        *bound.0.lock() = ReadBound::Committed(4);
        let moved = broker
            .lead_from_tail("t1", "ns", "orders", 0)
            .await
            .expect("lead");
        assert!(moved);
        assert_eq!(handle.tail_seq(), 4);
        let again = broker
            .lead_from_tail("t1", "ns", "orders", 0)
            .await
            .expect("lead");
        assert!(again, "a stream already at its tail was reported behind");
    }

    /// **Nothing but its engine writes its log.** A record the broker
    /// appended by itself would take an index the group never agreed on.
    #[tokio::test]
    async fn every_write_outside_its_engine_is_refused() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 2).await;
        let (broker, _) = broker(ReadBound::Committed(2)).await;
        broker.allow_head_trims_when(|| true);
        let handle = open(&broker, &log).await;
        let payloads = [Bytes::from_static(b"x")];
        let refused = |outcome: Result<(), BrokerError>, what: &str| match outcome {
            Err(BrokerError::NotOnEngineStream { what: got }) => assert_eq!(got, what),
            other => panic!("{what} not refused: {other:?}"),
        };

        refused(
            broker
                .publish_batch_to_handle(&handle, &payloads)
                .await
                .map(drop),
            "publishes outside its group",
        );
        refused(
            broker
                .publish_batch_at(&handle, &payloads, 2, None)
                .await
                .map(drop),
            "conditional publishes",
        );
        refused(
            broker
                .publish_batch_idempotent(&handle, 7, 0, &payloads, SequenceReuse::Refuse)
                .await
                .map(drop),
            "idempotent publishes",
        );
        assert_eq!(log.tail_offset().await.expect("tail"), 2, "nothing written");
    }

    /// **A head trim is refused too**, before the directory is marked as
    /// holding one.
    #[tokio::test]
    async fn a_head_trim_is_refused() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 2).await;
        let (broker, _) = broker(ReadBound::Committed(2)).await;
        broker.allow_head_trims_when(|| true);
        let handle = open(&broker, &log).await;
        let trimmed = broker.trim_before_at(&handle, 1, 2, Bytes::new()).await;
        assert!(
            matches!(
                trimmed,
                Err(BrokerError::NotOnEngineStream { what: "head trims" })
            ),
            "{trimmed:?}"
        );
        assert_eq!(log.tail_offset().await.expect("tail"), 2, "nothing written");
    }

    /// **A head trim on a Raft group's frame log is refused before it
    /// writes.** Its answer would otherwise wait on
    /// `StreamLog::advance_commit_offset`, which a frame log refuses: only
    /// the group's own `save_committed` moves its commit.
    #[cfg(feature = "raft")]
    #[tokio::test]
    async fn a_head_trim_on_a_frame_log_is_refused() {
        use felix_storage::log::{AppendRecord, RecordMark};
        use felix_storage::raft_log::frame_log::FrameLogConfig;
        use felix_storage::raft_log::{FrameStore, FrameStoreConfig};

        let dir = tempfile::tempdir().expect("dir");
        let config = FrameStoreConfig {
            frames: FrameLogConfig {
                segment_bytes: 1 << 20,
                index_spacing_bytes: 4096,
                preallocate: false,
                repair_checksum_tail: false,
                verify_all: false,
                keys: None,
            },
            fsync_mode: felix_storage::log::FsyncMode::None,
            max_records_per_read: 10_000,
            sealed_cache: felix_storage::log::SealedFileCache::new(256),
        };
        let frames = FrameStore::open(dir.path(), "t1/ns/orders/0", config).expect("open");
        let records = (0..2)
            .map(|_| AppendRecord {
                payload: Bytes::from_static(b"x"),
                timestamp_micros: 0,
                mark: RecordMark::None,
                publisher: None,
                headers: None,
            })
            .collect();
        frames
            .append_for_tests(felix_storage::log::Index::ZERO, records, 1)
            .await
            .expect("append");
        let log = StreamLog::from_frames(frames);
        let (broker, _) = broker(ReadBound::Committed(2)).await;
        broker.allow_head_trims_when(|| true);
        let handle = open(&broker, &log).await;
        let trimmed = broker.trim_before_at(&handle, 1, 2, Bytes::new()).await;
        assert!(
            matches!(
                trimmed,
                Err(BrokerError::NotOnEngineStream { what: "head trims" })
            ),
            "{trimmed:?}"
        );
        assert_eq!(log.tail_offset().await.expect("tail"), 2, "nothing written");
        assert_eq!(log.readable_base(), 0);
    }

    /// **On a shard bounded by its commit, a subscription's live offset is
    /// the committed tail, not the raw tail (#3129).** Records past the
    /// commit reach the subscriber live once they commit, so a `Latest`
    /// join reports `live_offset == start_offset`, and nothing below the
    /// live offset arrives as a live event.
    #[tokio::test]
    async fn live_offset_stops_at_the_commit_not_the_raw_tail() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 5).await;
        let (broker, bound) = broker(ReadBound::Committed(3)).await;
        let handle = open(&broker, &log).await;
        handle.deliver_from_log().await.expect("pass");

        let join = |start| {
            let broker = &broker;
            async move {
                let resumed = broker
                    .subscribe_from("t1", "ns", "orders", 0, start)
                    .await
                    .expect("subscribe");
                (resumed.join.expect("durable join"), resumed.subscription)
            }
        };
        let (latest, subscription) = join(StartPosition::Latest).await;
        assert_eq!((latest.start_offset, latest.live_offset), (3, 3));
        let (earliest, _) = join(StartPosition::Earliest).await;
        assert_eq!((earliest.start_offset, earliest.live_offset), (0, 3));
        // Past the commit but inside the log: never below the start.
        let (ahead, _) = join(StartPosition::Offset(4)).await;
        assert_eq!((ahead.start_offset, ahead.live_offset), (4, 4));
        // A bounded read reaches only as far as the commit without a subscriber.
        let to = |end| broker.history_to("t1", "ns", "orders", 0, StartPosition::Earliest, end);
        assert_eq!(
            to(3).await.expect("history").map(|j| j.live_offset),
            Some(3)
        );
        assert_eq!(to(5).await.expect("history"), None);

        let (mut receiver, _guard) = subscription.into_parts();
        *bound.0.lock() = ReadBound::Committed(5);
        handle.deliver_from_log().await.expect("pass");
        let (first, _, delivered) = batch(&mut receiver).await;
        assert!(
            first >= latest.live_offset,
            "{first} arrived live below {latest:?}"
        );
        assert_eq!((first, delivered), (3, payloads(&["3", "4"])));
    }

    /// **A shard still settling refuses every join, not only `Latest`.**
    /// It knows nothing committed yet, so a live offset at the raw tail
    /// would count uncommitted records as already written (#3129).
    #[tokio::test]
    async fn a_settling_shard_refuses_every_join() {
        use crate::error::{BrokerError, NotReadable};

        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 5).await;
        let (broker, _) = broker(ReadBound::Settling).await;
        let _handle = open(&broker, &log).await;
        for start in [
            StartPosition::Latest,
            StartPosition::Earliest,
            StartPosition::Offset(2),
        ] {
            match broker.subscribe_from("t1", "ns", "orders", 0, start).await {
                Err(BrokerError::NotReadable {
                    reason: NotReadable::Settling,
                    ..
                }) => {}
                Err(err) => panic!("{start:?}: {err}"),
                Ok(_) => panic!("{start:?} joined a settling shard"),
            }
        }
    }

    /// **What it holds survives this broker being deposed.** A batch joins
    /// the hold only after its engine committed it, so the hybrid's "drop
    /// what is held" would lose a committed record from live delivery.
    #[tokio::test]
    async fn a_deposed_leader_still_delivers_what_it_holds() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = broker
            .subscribe("t1", "ns", "orders", 0)
            .await
            .expect("subscribe")
            .into_parts();

        broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"a")],
                Duration::MAX,
                |_| async {
                    Ok::<_, ProposalFailed<()>>(ProposalCommitted {
                        first: 1 - 1,
                        end: 1,
                        skipped_before: 0,
                    })
                },
            )
            .expect("handed over")
            .complete()
            .await
            .expect("committed");

        // Committed by the group, not yet applied here, and deposed.
        assert_eq!(broker.discard_uncommitted("t1", "ns", "orders", 0).await, 0);
        *bound.0.lock() = ReadBound::Committed(1);
        handle.release_committed();
        let envelope = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .expect("delivered in time")
            .expect("subscription open");
        assert_eq!(envelope.base_offset(), Some(0));
    }

    /// **A broker that leaves durable streams to their engines opens no
    /// log of its own for one.** Opened on first use, as the hybrid does,
    /// the shard would be served from an empty log beside the group's.
    #[tokio::test]
    async fn a_shard_its_engine_has_not_opened_is_refused() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 1).await;
        let (broker, _) = broker(ReadBound::Committed(1)).await;
        let unopened = broker.resolve_stream_handle("t1", "ns", "orders", 0).await;
        assert!(
            matches!(unopened, Err(BrokerError::ShardNotOpen { shard: 0, .. })),
            "{:?}",
            unopened.err()
        );

        let handle = open(&broker, &log).await;
        let resolved = broker
            .resolve_stream_handle("t1", "ns", "orders", 0)
            .await
            .expect("open now");
        assert_eq!(resolved.id(), handle.id());
        let again = broker
            .open_stream_on_engine_log("t1", "ns", "orders", 0, log.clone())
            .await;
        assert!(again.is_err(), "opened twice");
    }

    /// Append `payloads` as one publish stamped `at`, as the engine would.
    async fn append(log: &StreamLog, payloads: &[&'static str], at: u64) {
        let payloads: Vec<Bytes> = payloads
            .iter()
            .map(|p| Bytes::from_static(p.as_bytes()))
            .collect();
        let tail = log.tail_offset().await.expect("tail");
        let order = Arc::new(CommitSequencer::new(tail));
        let (pending, _turn) = clock_held(log.begin_append(&payloads, &[], None, at, &order))
            .await
            .expect("append");
        log.commit(&pending).await.expect("commit");
    }

    /// The next batch a subscriber is handed: its first offset, how many
    /// offsets before it hold no record, and its payloads.
    async fn batch(receiver: &mut crate::SubscriptionReceiver) -> (u64, u64, Vec<Bytes>) {
        let envelope = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .expect("delivered in time")
            .expect("subscription open");
        (
            envelope.base_offset().expect("an offset"),
            envelope.skipped_before(),
            envelope.payloads().to_vec(),
        )
    }

    /// Nothing more reaches `receiver`, and it is still open.
    async fn quiet(receiver: &mut crate::SubscriptionReceiver) {
        let more = tokio::time::timeout(Duration::from_millis(200), receiver.recv()).await;
        assert!(
            more.is_err(),
            "delivered or ended: {:?}",
            more.map(|m| m.is_some())
        );
    }

    fn payloads(of: &[&'static str]) -> Vec<Bytes> {
        of.iter()
            .map(|p| Bytes::from_static(p.as_bytes()))
            .collect()
    }

    /// **A broker that does not lead delivers its log's records to its
    /// subscribers up to what the engine committed, and no further.** An
    /// entry above the bound may be cut by a later leader, and a record
    /// delivered cannot be taken back.
    #[tokio::test]
    async fn a_follower_delivers_what_is_committed_and_no_further() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 5).await;
        let (broker, bound) = broker(ReadBound::Refused).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };

        // The engine cannot say what is committed: nothing is read.
        let waiting = handle.deliver_from_log().await.expect("pass");
        assert_eq!(waiting, LogDelivery::Waiting);
        quiet(&mut receiver).await;

        *bound.0.lock() = ReadBound::Committed(3);
        let delivered = handle.deliver_from_log().await.expect("pass");
        assert_eq!(delivered, LogDelivery::CaughtUp);
        assert_eq!(
            batch(&mut receiver).await,
            (0, 0, payloads(&["0", "1", "2"]))
        );
        quiet(&mut receiver).await;
        assert_eq!(handle.tail_seq(), 3);

        *bound.0.lock() = ReadBound::Committed(5);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut receiver).await, (3, 0, payloads(&["3", "4"])));
        // A bound past the log (the member is still writing) reads to the tail.
        *bound.0.lock() = ReadBound::Committed(9);
        handle.deliver_from_log().await.expect("pass");
        quiet(&mut receiver).await;
        assert_eq!(handle.tail_seq(), 5);
    }

    /// **A follower's batches are the leader's**: records one publish wrote
    /// go out together, and an offset that holds no record is reported as
    /// skipped before the batch after it, so a subscriber sees no drop.
    #[tokio::test]
    async fn a_follower_reports_offsets_with_no_record_as_skipped() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        append(&log, &["a"], 1).await;
        assert_eq!(
            log.append_generation_start_for_tests(2)
                .await
                .expect("marker"),
            1
        );
        append(&log, &["b", "c"], 2).await;
        append(&log, &["d"], 3).await;

        *bound.0.lock() = ReadBound::Committed(5);
        handle.deliver_from_log().await.expect("pass");

        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["a"])));
        assert_eq!(batch(&mut receiver).await, (2, 1, payloads(&["b", "c"])));
        assert_eq!(batch(&mut receiver).await, (4, 0, payloads(&["d"])));
        assert_eq!(handle.tail_seq(), 5);
    }

    /// **A follower's batch names one publisher and keeps each record's
    /// headers.** Records of two publishes stamped at one time would read
    /// as one batch, and a subscriber would see the second publish as the
    /// first one's.
    #[tokio::test]
    async fn a_follower_starts_a_batch_where_the_publisher_changes() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        let (one, two) = (Bytes::from_static(b"one"), Bytes::from_static(b"two"));
        let headers = Bytes::from_static(b"\x00\x01k\x00\x01v");
        let order = Arc::new(CommitSequencer::new(0));
        for (records, publisher, headers) in [
            (
                &["a", "b"][..],
                &one,
                Some(vec![None, Some(headers.clone())]),
            ),
            (&["c"][..], &two, None),
        ] {
            let (pending, _turn) = clock_held(log.begin_append(
                &payloads(records),
                &vec![Some(publisher.clone()); records.len()],
                headers.as_deref(),
                1,
                &order,
            ))
            .await
            .expect("append");
            log.commit(&pending).await.expect("commit");
        }

        *bound.0.lock() = ReadBound::Committed(3);
        handle.deliver_from_log().await.expect("pass");
        let mut next = async || {
            tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .expect("delivered in time")
                .expect("subscription open")
        };
        let first = next().await;
        assert_eq!(first.payloads(), payloads(&["a", "b"]));
        assert_eq!(first.publisher(), Some(&one));
        assert_eq!(first.record_headers(), Some(&[None, Some(headers)][..]));
        let second = next().await;
        assert_eq!(second.base_offset(), Some(2));
        assert_eq!(second.publisher(), Some(&two));
        assert_eq!(second.record_headers(), None);
    }

    /// **No pass runs while a batch this broker was handed is unsettled.**
    /// The batch delivers its own records when it is released. Read from
    /// the log under it, they would reach a subscriber twice.
    #[tokio::test]
    async fn a_follower_waits_for_a_handed_over_batch_to_settle() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 1).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        let (commit, committed) = tokio::sync::oneshot::channel::<()>();
        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"0")],
                Duration::MAX,
                |_| async {
                    let _ = committed.await;
                    Ok::<_, ProposalFailed<()>>(ProposalCommitted {
                        first: 1 - 1,
                        end: 1,
                        skipped_before: 0,
                    })
                },
            )
            .expect("handed over");
        let completing = proposed.complete();
        tokio::pin!(completing);
        let pending = tokio::time::timeout(Duration::from_millis(50), &mut completing).await;
        assert!(pending.is_err(), "completed before its engine committed");

        // Deposed, and the member applied the record.
        *bound.0.lock() = ReadBound::Committed(1);
        let waiting = handle.deliver_from_log().await.expect("pass");
        assert_eq!(waiting, LogDelivery::Waiting);

        commit.send(()).expect("commit");
        completing.await.expect("committed");
        handle.release_committed();
        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["0"])));
        let caught_up = handle.deliver_from_log().await.expect("pass");
        assert_eq!(caught_up, LogDelivery::CaughtUp);
        quiet(&mut receiver).await;
    }

    /// **A broker that starts leading finishes the log first and keeps the
    /// subscribers it served as a follower**, then delivers from its
    /// publishers' batches only. The offsets it passes hold no record, so
    /// nobody is skipped.
    #[tokio::test]
    async fn leading_finishes_the_log_and_keeps_its_subscribers() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 2).await;
        assert_eq!(
            log.append_generation_start_for_tests(2)
                .await
                .expect("marker"),
            2
        );
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };

        *bound.0.lock() = ReadBound::Committed(3);
        let led = broker.lead_from_tail("t1", "ns", "orders", 0).await;
        assert!(led.expect("lead"));

        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["0", "1"])));
        assert_eq!(handle.tail_seq(), 3);
        // What commits from now on comes from this broker's own publishes.
        append(&log, &["x"], 9).await;
        *bound.0.lock() = ReadBound::Committed(4);
        let pass = handle.deliver_from_log().await.expect("pass");
        assert_eq!(pass, LogDelivery::CaughtUp);
        quiet(&mut receiver).await;
        assert_eq!(handle.tail_seq(), 3);
    }

    /// **A stream whose term ended while it moved to the tail is not marked
    /// as led.** Marked, it would wait for publishes that go to another
    /// broker, and its subscribers would get nothing.
    #[tokio::test]
    async fn a_term_that_ended_is_not_marked_as_led() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 2).await;
        let (broker, bound) = broker(ReadBound::Committed(1)).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };

        let led = broker
            .lead_from_tail_if("t1", "ns", "orders", 0, || false)
            .await;
        assert!(!led.expect("lead"));

        *bound.0.lock() = ReadBound::Committed(2);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut receiver).await, (1, 0, payloads(&["1"])));
    }

    /// **A follower far behind skips to the committed end only when nobody
    /// is subscribed.** The ring caches the tail, so a restart does not
    /// read the whole log through it. A subscriber gets every record.
    #[tokio::test]
    async fn a_follower_far_behind_skips_ahead_only_with_no_subscriber() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 12).await;
        let (broker, bound) = broker_with(ReadBound::Committed(0), Some(4)).await;
        let handle = open(&broker, &log).await;
        let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
        let (mut receiver, guard) = subscription.expect("subscribe").into_parts();

        *bound.0.lock() = ReadBound::Committed(6);
        handle.deliver_from_log().await.expect("pass");
        let (first, skipped, got) = batch(&mut receiver).await;
        assert_eq!((first, skipped, got.len()), (0, 0, 6));

        drop(guard);
        drop(receiver);
        *bound.0.lock() = ReadBound::Committed(12);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(handle.tail_seq(), 12);
        // Jumped, not read: the ring holds none of what was passed.
        assert!(
            handle.state.log_state.lock().log.is_empty(),
            "the ring was filled from the log"
        );
    }

    /// Wait until the batches `handle` was handed have settled and been
    /// released, so a pass can run.
    async fn settled(handle: &StreamHandle) {
        for _ in 0..200 {
            if handle.state.proposals.is_idle() && !handle.state.held.is_busy() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the handed-over batches never settled");
    }

    /// **A batch that reaches the ring after the log already delivered its
    /// offsets is not delivered again.** A deposed term's batch can settle
    /// just as a pass reads the same records from the log.
    #[tokio::test]
    async fn a_batch_the_log_delivered_is_not_delivered_again() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 1).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        *bound.0.lock() = ReadBound::Committed(1);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["0"])));

        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"0")],
                Duration::MAX,
                |_| async {
                    Ok::<_, ProposalFailed<()>>(ProposalCommitted {
                        first: 1 - 1,
                        end: 1,
                        skipped_before: 0,
                    })
                },
            )
            .expect("handed over");
        proposed.complete().await.expect("committed");
        settled(&handle).await;
        quiet(&mut receiver).await;
        assert_eq!(handle.tail_seq(), 1);
    }

    /// **A deposed leader's failed batch leaves its offsets to the next
    /// leader.** The engine wrote it but may cut it, and the next leader
    /// may commit another record at the same offset. Moving past it, a
    /// follower would never deliver that record.
    #[tokio::test]
    async fn a_deposed_leaders_failed_batch_leaves_its_offsets_to_the_next_leader() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        assert!(
            broker
                .lead_from_tail("t1", "ns", "orders", 0)
                .await
                .expect("lead")
        );
        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"cut")],
                Duration::MAX,
                |_| async {
                    Err::<ProposalCommitted, _>(ProposalFailed {
                        error: (),
                        written_end: Some(1),
                        refused: false,
                    })
                },
            )
            .expect("handed over");
        broker.follow_engine_log("t1", "ns", "orders", 0).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        assert!(proposed.complete().await.is_err());
        settled(&handle).await;

        // The next leader cut the entry and committed its own at offset 0.
        append(&log, &["r"], 7).await;
        *bound.0.lock() = ReadBound::Committed(1);
        let pass = handle.deliver_from_log().await.expect("pass");
        assert_eq!(pass, LogDelivery::CaughtUp);
        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["r"])));
    }

    /// **A deposed leader's batch behind a failed one waits for the log.**
    /// The failed batch may have committed all the same, and its offsets are
    /// left to the pass. The batch behind it, appended from the hold, would
    /// move the sequence past them, and a subscriber would never get them.
    #[tokio::test]
    async fn a_deposed_leaders_batch_behind_a_failed_one_is_left_to_the_log() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        assert!(
            broker
                .lead_from_tail("t1", "ns", "orders", 0)
                .await
                .expect("lead")
        );
        let unknown = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"a")],
                Duration::MAX,
                |_| async {
                    Err::<ProposalCommitted, _>(ProposalFailed {
                        error: (),
                        written_end: Some(1),
                        refused: false,
                    })
                },
            )
            .expect("handed over");
        let (commit, committed) = tokio::sync::oneshot::channel::<()>();
        let behind = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"b")],
                Duration::MAX,
                |_| async {
                    let _ = committed.await;
                    Ok::<_, ProposalFailed<()>>(ProposalCommitted {
                        first: 2 - 1,
                        end: 2,
                        skipped_before: 0,
                    })
                },
            )
            .expect("handed over");
        broker.follow_engine_log("t1", "ns", "orders", 0).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        assert!(unknown.complete().await.is_err());

        // Both entries reached the next leader, which committed them.
        append(&log, &["a"], 7).await;
        append(&log, &["b"], 8).await;
        *bound.0.lock() = ReadBound::Committed(2);
        commit.send(()).expect("commit");
        behind.complete().await.expect("committed");
        handle.release_committed();
        settled(&handle).await;

        let pass = handle.deliver_from_log().await.expect("pass");
        assert_eq!(pass, LogDelivery::CaughtUp);
        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["a"])));
        assert_eq!(batch(&mut receiver).await, (1, 0, payloads(&["b"])));
        quiet(&mut receiver).await;
    }

    /// **A publisher answered on a Raft leader can read its record from its
    /// offset at once.** The answer comes before the batch reaches the ring,
    /// so a reader starting there joins live and is handed the batch by its
    /// release; one starting after the release finds it in the ring.
    #[tokio::test]
    async fn a_publisher_reads_its_record_right_after_the_answer() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        assert!(
            broker
                .lead_from_tail("t1", "ns", "orders", 0)
                .await
                .expect("lead")
        );
        append(&log, &["a"], 7).await;
        *bound.0.lock() = ReadBound::Committed(1);
        // Holds the release before the ring, so the read lands in between.
        handle.state.stall_release.set(true);
        let proposed = broker
            .propose_publish(&handle, payloads(&["a"]), Duration::MAX, |_| async {
                Ok::<_, ProposalFailed<()>>(ProposalCommitted {
                    first: 1 - 1,
                    end: 1,
                    skipped_before: 0,
                })
            })
            .expect("handed over");
        let outcome = proposed.complete().await.expect("committed");
        assert_eq!(outcome.offsets, Some((0, 0)));
        assert_eq!(handle.tail_seq(), 0, "answered before the ring");

        let early = broker
            .subscribe_from("t1", "ns", "orders", 0, StartPosition::Offset(0))
            .await
            .expect("subscribe at the answered offset");
        assert!(early.history.is_none() && early.backlog.is_empty());
        assert_eq!(early.backlog_start, 0);
        let (mut receiver, _guard) = early.subscription.into_parts();
        handle.state.stall_release.set(false);
        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["a"])));
        settled(&handle).await;
        quiet(&mut receiver).await;

        let late = broker
            .subscribe_from("t1", "ns", "orders", 0, StartPosition::Offset(0))
            .await
            .expect("subscribe after the release");
        assert!(late.history.is_none());
        let backlog: Vec<_> = late
            .backlog
            .iter()
            .map(|record| (record.offset, record.payload.clone()))
            .collect();
        assert_eq!(backlog, vec![(0, Bytes::from_static(b"a"))]);
    }

    /// **A reader registered right after a `complete_then` answer, before
    /// the release that same task runs, gets the batch live.** The answer
    /// comes before the ring append, so the registration lands under it.
    #[tokio::test]
    async fn a_reader_registered_at_the_answer_gets_the_batch_live() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        assert!(
            broker
                .lead_from_tail("t1", "ns", "orders", 0)
                .await
                .expect("lead")
        );
        append(&log, &["a"], 7).await;
        *bound.0.lock() = ReadBound::Committed(1);
        let proposed = broker
            .propose_publish(&handle, payloads(&["a"]), Duration::MAX, |_| async {
                Ok::<_, ProposalFailed<()>>(ProposalCommitted {
                    first: 1 - 1,
                    end: 1,
                    skipped_before: 0,
                })
            })
            .expect("handed over");
        let mut joined = None;
        proposed
            .complete_then(|outcome| {
                assert_eq!(outcome.expect("committed").offsets, Some((0, 0)));
                assert_eq!(handle.tail_seq(), 0, "answered before the ring");
                // Where `subscribe_from` registers a reader of offset 0.
                joined = Some(handle.state.register_clamped(0, None));
            })
            .await;
        let (backlog, backlog_start, _, mut receiver) = joined.expect("answered");
        assert!(backlog.is_empty());
        assert_eq!(backlog_start, 0);
        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["a"])));
        quiet(&mut receiver).await;
    }

    /// **A pass over the log on a deposed leader waits while a batch it
    /// answered is still in the hold, and then delivers it once.** The batch
    /// left the order when it joined the hold. Read while the hold is busy,
    /// the pass would deliver the batch and its release would too.
    #[tokio::test]
    async fn a_pass_waits_for_a_busy_hold_then_delivers_once() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        assert!(
            broker
                .lead_from_tail("t1", "ns", "orders", 0)
                .await
                .expect("lead")
        );
        append(&log, &["a"], 7).await;
        *bound.0.lock() = ReadBound::Committed(1);
        handle.state.stall_release.set(true);
        let proposed = broker
            .propose_publish(&handle, payloads(&["a"]), Duration::MAX, |_| async {
                Ok::<_, ProposalFailed<()>>(ProposalCommitted {
                    first: 1 - 1,
                    end: 1,
                    skipped_before: 0,
                })
            })
            .expect("handed over");
        proposed.complete().await.expect("committed");
        for _ in 0..500 {
            if handle.state.stall_release.holds() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(handle.state.stall_release.holds(), "no release to hold");
        assert!(handle.state.proposals.is_idle());
        assert!(handle.state.held.is_busy());

        broker.follow_engine_log("t1", "ns", "orders", 0).await;
        let (mut receiver, _guard) = {
            let subscription = broker
                .subscribe_from("t1", "ns", "orders", 0, StartPosition::Offset(0))
                .await;
            subscription.expect("subscribe").subscription.into_parts()
        };
        let pass = handle.deliver_from_log().await.expect("pass");
        assert_eq!(pass, LogDelivery::Waiting, "read in under the hold");
        handle.state.stall_release.set(false);
        settled(&handle).await;
        let pass = handle.deliver_from_log().await.expect("pass");
        assert_eq!(pass, LogDelivery::CaughtUp);
        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["a"])));
        quiet(&mut receiver).await;
    }

    /// **A committed batch released as its term is deposed is not appended
    /// above offsets a reader who joined after the deposal still needs.**
    /// Whether the broker still leads is decided with the append, under the
    /// lock a reader registers under. Decided before it, the release appends
    /// above the failed batch's offset and that offset's record is never
    /// delivered. A plain reader joins at the committed tail, so the ring is
    /// what shows it.
    #[tokio::test]
    async fn a_batch_released_across_a_deposal_is_left_to_the_log() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let start = broker
            .cursor_tail("t1", "ns", "orders", 0)
            .await
            .expect("cursor");
        assert!(
            broker
                .lead_from_tail("t1", "ns", "orders", 0)
                .await
                .expect("lead")
        );
        // Fails while the term still leads, with nothing committed: the
        // sequence stays at its offset.
        let unknown = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"a")],
                Duration::MAX,
                |_| async {
                    Err::<ProposalCommitted, _>(ProposalFailed {
                        error: (),
                        written_end: Some(1),
                        refused: false,
                    })
                },
            )
            .expect("handed over");
        assert!(unknown.complete().await.is_err());
        settled(&handle).await;
        assert_eq!(handle.tail_seq(), 0);

        // Both entries committed after all. The second batch's release is
        // held just before its append, still led.
        append(&log, &["a"], 7).await;
        append(&log, &["b"], 8).await;
        *bound.0.lock() = ReadBound::Committed(2);
        handle.state.stall_release.set(true);
        let behind = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"b")],
                Duration::MAX,
                |_| async {
                    Ok::<_, ProposalFailed<()>>(ProposalCommitted {
                        first: 2 - 1,
                        end: 2,
                        skipped_before: 0,
                    })
                },
            )
            .expect("handed over");
        behind.complete().await.expect("committed");
        for _ in 0..500 {
            if handle.state.stall_release.holds() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(handle.state.stall_release.holds(), "no release to hold");

        // The deposal, and a reader that joins after it.
        broker.follow_engine_log("t1", "ns", "orders", 0).await;
        broker
            .end_subscriptions("t1", "ns", "orders", 0, None)
            .await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        handle.state.stall_release.set(false);
        settled(&handle).await;

        let pass = handle.deliver_from_log().await.expect("pass");
        assert_eq!(pass, LogDelivery::CaughtUp);
        quiet(&mut receiver).await;
        let (replayed, _replay) = broker
            .subscribe_with_cursor("t1", "ns", "orders", 0, start)
            .await
            .expect("replay");
        assert_eq!(replayed, payloads(&["a", "b"]));
    }

    /// **An earlier term's deposal cannot clear the mark of a term that is
    /// opening.** Its clear waits for the opening term to be answered. Let
    /// in between the mark and the answer, it would leave a led stream
    /// unmarked, delivering from the log beside the leader's own batches.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_earlier_terms_deposal_waits_for_an_opening_term() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 2).await;
        let (broker, _bound) = broker(ReadBound::Committed(2)).await;
        let broker = Arc::new(broker);
        let handle = open(&broker, &log).await;
        assert!(
            broker
                .lead_from_tail("t1", "ns", "orders", 0)
                .await
                .expect("lead")
        );

        // The first term's deposal runs just as the next term has marked the
        // stream. The next term opens once that deposal is done with.
        let ended = Arc::new(AtomicBool::new(false));
        let (deposal, deposed) = std::sync::mpsc::channel();
        let still_led = {
            let (broker, ended) = (Arc::clone(&broker), Arc::clone(&ended));
            move || {
                let done = Arc::clone(&ended);
                let _ = deposal.send(tokio::spawn(async move {
                    broker.follow_engine_log("t1", "ns", "orders", 0).await;
                    done.store(true, Ordering::Release);
                }));
                let patience = std::time::Instant::now() + Duration::from_millis(300);
                while !ended.load(Ordering::Acquire) && std::time::Instant::now() < patience {
                    std::thread::sleep(Duration::from_millis(5));
                }
                ended.load(Ordering::Acquire)
            }
        };
        let mut opened = broker
            .lead_from_tail_if("t1", "ns", "orders", 0, still_led)
            .await
            .expect("lead");
        deposed.recv().expect("spawned").await.expect("deposal");
        // Told no, the term asks again, as its caller does.
        if !opened {
            opened = broker
                .lead_from_tail_if("t1", "ns", "orders", 0, || true)
                .await
                .expect("lead");
        }
        assert!(opened);
        assert!(
            handle.state.leads_engine_log.load(Ordering::Acquire),
            "a term opened on a stream not marked as led"
        );
    }

    /// **A deposal that lands as the term opens leaves the stream followed.**
    /// The mark is set before the term is asked about, so a deposal after
    /// the answer clears it rather than being overwritten.
    #[tokio::test]
    async fn a_deposal_as_the_term_opens_leaves_the_stream_followed() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 2).await;
        let (broker, bound) = broker(ReadBound::Committed(1)).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };

        // The term holds when asked, and is deposed right after.
        let deposed = handle.clone();
        let led = broker
            .lead_from_tail_if("t1", "ns", "orders", 0, move || {
                deposed
                    .state
                    .leads_engine_log
                    .store(false, std::sync::atomic::Ordering::Release);
                true
            })
            .await;
        assert!(led.expect("lead"));

        *bound.0.lock() = ReadBound::Committed(2);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut receiver).await, (1, 0, payloads(&["1"])));
    }

    /// **A stale term's retry leaves a later term's mark alone.** A term
    /// that was superseded while it retried is told no, and must not clear
    /// the mark the later term set: the stream would then deliver from its
    /// log beside the leader's own batches.
    #[tokio::test]
    async fn a_stale_terms_retry_leaves_the_next_terms_mark() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 2).await;
        let (broker, _bound) = broker(ReadBound::Committed(2)).await;
        let handle = open(&broker, &log).await;
        assert!(
            broker
                .lead_from_tail("t1", "ns", "orders", 0)
                .await
                .expect("lead")
        );

        let stale = broker
            .lead_from_tail_if("t1", "ns", "orders", 0, || false)
            .await;
        assert!(!stale.expect("lead"));
        assert!(
            handle
                .state
                .leads_engine_log
                .load(std::sync::atomic::Ordering::Acquire),
            "the later term's mark was cleared"
        );
    }

    /// **A full `Block` subscriber does not hold up a new term.** The pass
    /// that waits on it is told a term wants to open, and ends it with the
    /// batch counted as its drop, so the subscriber knows where to resume.
    #[tokio::test]
    async fn a_full_block_subscriber_does_not_hold_up_a_new_term() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        append(&log, &["a"], 1).await;
        append(&log, &["b"], 2).await;
        append(&log, &["c"], 3).await;
        let (broker, bound) = broker_from(ReadBound::Committed(0), |broker| {
            broker.with_subscriber_queue_policy(crate::SubQueuePolicy::Block)
        })
        .await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker
                .subscribe_sized("t1", "ns", "orders", 0, Some(1))
                .await;
            subscription.expect("subscribe").into_parts()
        };
        *bound.0.lock() = ReadBound::Committed(3);
        let pass = tokio::spawn({
            let handle = handle.clone();
            async move { handle.deliver_from_log().await }
        });
        // The pass is now waiting on the full queue.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!pass.is_finished(), "the subscriber's queue was not full");

        let led = tokio::time::timeout(
            Duration::from_secs(5),
            broker.lead_from_tail("t1", "ns", "orders", 0),
        )
        .await
        .expect("the term opened while the subscriber was full");
        assert!(led.expect("lead"));
        pass.await.expect("pass task").expect("pass");

        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["a"])));
        let ended = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await;
        assert!(
            ended.expect("ended in time").is_none(),
            "kept the subscriber"
        );
        assert_eq!(receiver.lagged(), Some(1));
        assert_eq!(handle.tail_seq(), 3);
    }

    /// **A full `Block` subscriber does not hold up a deposal.** A term
    /// deposed before it opened never asked the pass for the lock, so the
    /// deposal has to: left waiting, no later term would open here.
    #[tokio::test]
    async fn a_full_block_subscriber_does_not_hold_up_a_deposal() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        append(&log, &["a"], 1).await;
        append(&log, &["b"], 2).await;
        append(&log, &["c"], 3).await;
        let (broker, bound) = broker_from(ReadBound::Committed(0), |broker| {
            broker.with_subscriber_queue_policy(crate::SubQueuePolicy::Block)
        })
        .await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker
                .subscribe_sized("t1", "ns", "orders", 0, Some(1))
                .await;
            subscription.expect("subscribe").into_parts()
        };
        *bound.0.lock() = ReadBound::Committed(3);
        let pass = tokio::spawn({
            let handle = handle.clone();
            async move { handle.deliver_from_log().await }
        });
        // The pass is now waiting on the full queue.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!pass.is_finished(), "the subscriber's queue was not full");

        // The term was reported and deposed before it asked to lead.
        tokio::time::timeout(
            Duration::from_secs(5),
            broker.follow_engine_log("t1", "ns", "orders", 0),
        )
        .await
        .expect("the deposal finished while the subscriber was full");
        pass.await.expect("pass task").expect("pass");
        assert_eq!(batch(&mut receiver).await, (0, 0, payloads(&["a"])));
        let ended = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await;
        assert!(
            ended.expect("ended in time").is_none(),
            "kept the subscriber"
        );
        assert_eq!(receiver.lagged(), Some(1));

        let led = tokio::time::timeout(
            Duration::from_secs(5),
            broker.lead_from_tail("t1", "ns", "orders", 0),
        )
        .await
        .expect("the later term opened");
        assert!(led.expect("lead"));
        assert_eq!(handle.tail_seq(), 3);
    }

    /// **A member sent a snapshot ends its readers where they stood.** The
    /// records below the log's new base are not here to deliver, so they
    /// resume on a broker that holds them; the pass goes on from the base.
    #[tokio::test]
    async fn a_snapshot_ends_readers_where_they_stood() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 2).await;
        let (broker, bound) = broker(ReadBound::Committed(2)).await;
        let handle = open(&broker, &log).await;
        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };

        log.rebuild_at(10).await.expect("snapshot");
        append(&log, &["s"], 5).await;
        *bound.0.lock() = ReadBound::Committed(11);
        let pass = handle.deliver_from_log().await.expect("pass");
        assert_eq!(pass, LogDelivery::CaughtUp);

        let ended = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await;
        assert!(
            ended.expect("ended in time").is_none(),
            "kept the subscriber"
        );
        let moved = receiver.moved().expect("ended as moved");
        assert_eq!(moved.resume_from, Some(2));
        assert_eq!(handle.tail_seq(), 11);
    }

    /// **A tail-only subscriber of a follower behind its engine joins at the
    /// committed end**, not at records committed long before it asked.
    #[tokio::test]
    async fn a_tail_only_subscriber_joins_at_the_committed_end() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 10).await;
        let (broker, bound) = broker_with(ReadBound::Committed(0), Some(4)).await;
        let handle = open(&broker, &log).await;
        *bound.0.lock() = ReadBound::Committed(10);

        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        assert_eq!(handle.tail_seq(), 10);
        append(&log, &["new"], 9).await;
        *bound.0.lock() = ReadBound::Committed(11);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut receiver).await, (10, 0, payloads(&["new"])));
    }

    /// **A plain subscriber on a follower starts where the read barrier left
    /// the member, even while another subscriber keeps the catch-up from
    /// running.** The next log pass delivers what was applied below the
    /// barrier, which can sit below a trim's floor, to the earlier
    /// subscriber only.
    #[tokio::test]
    async fn a_plain_subscriber_beside_another_starts_at_the_committed_tail() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 1).await;
        let (broker, bound) = broker(ReadBound::Committed(1)).await;
        let handle = open(&broker, &log).await;
        let (mut first, _first) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        append(&log, &["1", "2", "3"], 2).await;
        *bound.0.lock() = ReadBound::Committed(4);

        let (mut second, _second) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut first).await, (1, 0, payloads(&["1", "2", "3"])));
        quiet(&mut second).await;

        append(&log, &["4"], 3).await;
        *bound.0.lock() = ReadBound::Committed(5);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut second).await, (4, 0, payloads(&["4"])));
    }

    /// **A plain subscriber that registers while a log pass is running
    /// starts at the committed tail.** The catch-up does not wait for that
    /// pass, so the pass may hand it records applied before it subscribed.
    #[tokio::test]
    async fn a_plain_subscriber_during_a_pass_starts_at_the_committed_tail() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 1).await;
        let (broker, bound) = broker(ReadBound::Committed(1)).await;
        let handle = open(&broker, &log).await;
        append(&log, &["1", "2", "3"], 2).await;
        *bound.0.lock() = ReadBound::Committed(4);

        let pass = handle.state.log_pass.lock().await;
        let subscribed = tokio::time::timeout(
            Duration::from_secs(5),
            broker.subscribe("t1", "ns", "orders", 0),
        )
        .await
        .expect("a subscribe waited on a running pass");
        let (mut receiver, _guard) = subscribed.expect("subscribe").into_parts();
        drop(pass);
        handle.deliver_from_log().await.expect("pass");
        quiet(&mut receiver).await;

        append(&log, &["4"], 3).await;
        *bound.0.lock() = ReadBound::Committed(5);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut receiver).await, (4, 0, payloads(&["4"])));
    }

    /// **A plain subscriber starts at the committed tail when the catch-up
    /// could not run.** A batch from a term this broker led is still
    /// settling, so the pass waits, and what it and the batch deliver later
    /// lies below where the subscriber joined.
    #[tokio::test]
    async fn a_plain_subscriber_after_a_waiting_catch_up_starts_at_the_committed_tail() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 1).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let (commit, committed) = tokio::sync::oneshot::channel::<()>();
        let proposed = broker
            .propose_publish(
                &handle,
                vec![Bytes::from_static(b"0")],
                Duration::MAX,
                |_| async {
                    let _ = committed.await;
                    Ok::<_, ProposalFailed<()>>(ProposalCommitted {
                        first: 1 - 1,
                        end: 1,
                        skipped_before: 0,
                    })
                },
            )
            .expect("handed over");
        let completing = proposed.complete();
        tokio::pin!(completing);
        let pending = tokio::time::timeout(Duration::from_millis(50), &mut completing).await;
        assert!(pending.is_err(), "completed before its engine committed");
        append(&log, &["1", "2"], 2).await;
        *bound.0.lock() = ReadBound::Committed(3);
        assert_eq!(
            handle.deliver_from_log().await.expect("pass"),
            LogDelivery::Waiting
        );

        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        commit.send(()).expect("commit");
        completing.await.expect("committed");
        handle.release_committed();
        settled(&handle).await;
        handle.deliver_from_log().await.expect("pass");
        quiet(&mut receiver).await;

        append(&log, &["3"], 3).await;
        *bound.0.lock() = ReadBound::Committed(4);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut receiver).await, (3, 0, payloads(&["3"])));
    }

    /// Append record `n` (payload `n`) as a publish of its own, as the engine would.
    async fn append_numbered(log: &StreamLog, n: u64) {
        let order = Arc::new(CommitSequencer::new(n));
        let (pending, _turn) =
            clock_held(log.begin_append(&[Bytes::from(n.to_string())], &[], None, n + 1, &order))
                .await
                .expect("append");
        log.commit(&pending).await.expect("commit");
    }

    /// **A follower with no subscriber reads nothing back per commit
    /// (#3223).** The pass moves the sequence to the bound instead; with a
    /// subscriber it reads once per commit, as before.
    #[tokio::test]
    async fn a_follower_with_no_subscriber_reads_nothing_back() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let reads = || {
            handle
                .state
                .pass_reads
                .load(std::sync::atomic::Ordering::Relaxed)
        };

        for n in 0..5 {
            append_numbered(&log, n).await;
            *bound.0.lock() = ReadBound::Committed(n + 1);
            handle.deliver_from_log().await.expect("pass");
            assert_eq!(handle.tail_seq(), n + 1);
        }
        assert_eq!(reads(), 0, "log reads for five commits with no subscriber");

        let (mut receiver, _guard) = {
            let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
            subscription.expect("subscribe").into_parts()
        };
        for n in 5..8 {
            append_numbered(&log, n).await;
            *bound.0.lock() = ReadBound::Committed(n + 1);
            handle.deliver_from_log().await.expect("pass");
            assert_eq!(
                batch(&mut receiver).await,
                (n, 0, vec![Bytes::from(n.to_string())])
            );
        }
        assert_eq!(reads(), 3, "one read per commit with a subscriber");
    }

    /// **A subscriber joining a follower while commits keep advancing gets
    /// every offset once, in order (#3223).** Below where it joins is read
    /// from the log, above it arrives live; a jump of the unwatched ring must
    /// leave no offset between the two.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_subscriber_joining_mid_stream_gets_every_offset_once() {
        const RECORDS: u64 = 300;
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;

        let writer = {
            let (log, bound, handle) = (log.clone(), Arc::clone(&bound), handle.clone());
            tokio::spawn(async move {
                for n in 0..RECORDS {
                    append_numbered(&log, n).await;
                    *bound.0.lock() = ReadBound::Committed(n + 1);
                    handle.deliver_from_log().await.expect("pass");
                    tokio::task::yield_now().await;
                }
            })
        };
        while handle.tail_seq() < RECORDS / 3 {
            tokio::task::yield_now().await;
        }
        let resumed = broker
            .subscribe_from("t1", "ns", "orders", 0, StartPosition::Earliest)
            .await
            .expect("subscribe");

        let mut seen: Vec<(u64, Bytes)> = Vec::new();
        if let Some(history) = &resumed.history {
            let mut next = history.from_offset;
            while next < history.until_offset {
                let page = broker
                    .read_committed("t1", "ns", "orders", 0, next, 1 << 20)
                    .await
                    .expect("history");
                for record in page.into_iter().filter(|r| r.offset < history.until_offset) {
                    next = record.offset + 1;
                    seen.push((record.offset, record.payload));
                }
            }
        }
        seen.extend(
            resumed
                .backlog
                .iter()
                .map(|record| (record.offset, record.payload.clone())),
        );
        let (mut receiver, _guard) = resumed.subscription.into_parts();
        while seen.last().map_or(0, |(offset, _)| offset + 1) < RECORDS {
            let (first, _, delivered) = batch(&mut receiver).await;
            seen.extend((first..).zip(delivered));
        }
        writer.await.expect("writer");

        let expected: Vec<(u64, Bytes)> = (0..RECORDS)
            .map(|n| (n, Bytes::from(n.to_string())))
            .collect();
        assert_eq!(seen, expected);
        assert!(
            resumed.backlog_start > 0,
            "joined at the start, not mid-stream"
        );
    }

    /// **A follower that moved past a generation-start record with nobody
    /// subscribed still reports it as skipped (#3223).** A subscriber joins
    /// below the record, so the next event must say it skipped it, or the
    /// record reads as a drop. The same holds for the run a member that
    /// leads next reports.
    #[tokio::test]
    async fn a_jump_past_a_generation_start_still_reports_it_skipped() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        append(&log, &["a"], 1).await;
        assert_eq!(
            log.append_generation_start_for_tests(2)
                .await
                .expect("marker"),
            1
        );
        *bound.0.lock() = ReadBound::Committed(2);
        handle.deliver_from_log().await.expect("pass");

        let resumed = broker
            .subscribe_from("t1", "ns", "orders", 0, StartPosition::Latest)
            .await
            .expect("subscribe");
        assert_eq!(resumed.join.expect("durable join").start_offset, 1);
        let (mut receiver, _guard) = resumed.subscription.into_parts();
        append(&log, &["b"], 3).await;
        *bound.0.lock() = ReadBound::Committed(3);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut receiver).await, (2, 1, payloads(&["b"])));
    }

    /// **A pass after a jump that finds only entries holding no record still
    /// leaves the count to the next batch (#3412).** At a leader change the
    /// bound can cover the new term's blank before its first record. That
    /// pass delivers nothing, and the batch after it must count the offsets
    /// below the jump as well as the blank, or the reader sees a gap nobody
    /// told it of.
    #[tokio::test]
    async fn a_jump_counts_its_run_past_a_pass_that_delivered_nothing() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        append(&log, &["a"], 1).await;
        assert_eq!(
            log.append_generation_start_for_tests(2)
                .await
                .expect("marker"),
            1
        );
        *bound.0.lock() = ReadBound::Committed(2);
        handle.deliver_from_log().await.expect("pass");

        let resumed = broker
            .subscribe_from("t1", "ns", "orders", 0, StartPosition::Latest)
            .await
            .expect("subscribe");
        assert_eq!(resumed.join.expect("durable join").start_offset, 1);
        let (mut receiver, _guard) = resumed.subscription.into_parts();
        assert_eq!(
            log.append_generation_start_for_tests(3)
                .await
                .expect("marker"),
            2
        );
        *bound.0.lock() = ReadBound::Committed(3);
        handle.deliver_from_log().await.expect("pass");
        quiet(&mut receiver).await;

        append(&log, &["b"], 4).await;
        *bound.0.lock() = ReadBound::Committed(4);
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(batch(&mut receiver).await, (3, 2, payloads(&["b"])));
    }

    /// [`a_jump_past_a_generation_start_still_reports_it_skipped`] for the
    /// member that leads next: its first publish reports the run.
    #[tokio::test]
    async fn leading_after_a_jump_reports_the_generation_start_run() {
        let dir = tempfile::tempdir().expect("dir");
        let log = engine_log(dir.path(), 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        append(&log, &["a"], 1).await;
        assert_eq!(
            log.append_generation_start_for_tests(2)
                .await
                .expect("marker"),
            1
        );
        *bound.0.lock() = ReadBound::Committed(2);
        handle.deliver_from_log().await.expect("pass");

        let led = broker
            .lead_from_tail("t1", "ns", "orders", 0)
            .await
            .expect("lead");
        assert!(led);
        assert_eq!(handle.tail_seq(), 2);
        assert_eq!(
            handle.state.log_state.lock().generation_start_run,
            Some((2, 1))
        );
    }

    /// A follower holding `records` committed publishes of one record each,
    /// and a subscriber of it from offset 0 per entry of `queues`, holding
    /// that many batches.
    async fn backlog_for(
        dir: &std::path::Path,
        records: u64,
        queues: &[usize],
    ) -> (
        Broker,
        StreamHandle,
        StreamLog,
        Arc<Bound>,
        Vec<crate::Subscription>,
    ) {
        let log = engine_log(dir, 0).await;
        let (broker, bound) = broker(ReadBound::Committed(0)).await;
        let handle = open(&broker, &log).await;
        let mut subscriptions = Vec::new();
        for queue in queues {
            subscriptions.push(
                broker
                    .subscribe_sized("t1", "ns", "orders", 0, Some(*queue))
                    .await
                    .expect("subscribe"),
            );
        }
        for n in 0..records {
            append_numbered(&log, n).await;
        }
        *bound.0.lock() = ReadBound::Committed(records);
        (broker, handle, log, bound, subscriptions)
    }

    /// [`backlog_for`] with one subscriber.
    async fn backlog(
        dir: &std::path::Path,
        records: u64,
        queue: usize,
    ) -> (
        Broker,
        StreamHandle,
        StreamLog,
        Arc<Bound>,
        crate::Subscription,
    ) {
        let (broker, handle, log, bound, mut subscriptions) =
            backlog_for(dir, records, &[queue]).await;
        (broker, handle, log, bound, subscriptions.remove(0))
    }

    /// Read batches off `receiver` until offset `until`, taking `pause`
    /// between them, and return every offset seen with its payload.
    fn drain(
        mut receiver: crate::SubscriptionReceiver,
        until: u64,
        pause: Duration,
    ) -> tokio::task::JoinHandle<(crate::SubscriptionReceiver, Vec<(u64, Bytes)>)> {
        tokio::spawn(async move {
            let mut seen: Vec<(u64, Bytes)> = Vec::new();
            while seen.last().map_or(0, |(offset, _)| offset + 1) < until {
                let (first, _, delivered) = batch(&mut receiver).await;
                seen.extend((first..).zip(delivered));
                tokio::time::sleep(pause).await;
            }
            (receiver, seen)
        })
    }

    fn numbered(range: std::ops::Range<u64>) -> Vec<(u64, Bytes)> {
        range.map(|n| (n, Bytes::from(n.to_string()))).collect()
    }

    /// Whether every subscriber of `handle` is served by the pass.
    fn all_on_the_pass(handle: &StreamHandle) -> bool {
        handle
            .state
            .subscribers
            .lock()
            .senders
            .values()
            .all(|registered| !registered.catch_up.catching_up())
    }

    /// **A follower catching up gives a reader that keeps up every record
    /// (#2946).** The pass hands over everything the member applied at once.
    /// Dropped at the first full queue, a reader that drains faster than the
    /// stream grows would lose records to the follower's own lag. It reads
    /// them from the log instead, and the pass does not wait for it.
    #[tokio::test(start_paused = true)]
    async fn a_follower_catching_up_gives_a_reader_that_keeps_up_every_record() {
        const RECORDS: u64 = 40;
        let dir = tempfile::tempdir().expect("dir");
        let (_broker, handle, _log, _bound, subscription) = backlog(dir.path(), RECORDS, 4).await;
        let (receiver, guard) = subscription.into_parts();
        let started = tokio::time::Instant::now();
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(started.elapsed(), Duration::ZERO, "the pass waited");
        let reader = drain(receiver, RECORDS, Duration::from_millis(5));
        let (_receiver, seen) = reader.await.expect("reader");
        assert_eq!(seen, numbered(0..RECORDS));
        let drops = guard.drop_account().expect("subscribed");
        assert_eq!(drops.resume_from(), None);
        assert!(all_on_the_pass(&handle), "back on the pass at the tail");
    }

    /// **A stuck subscriber does not delay another subscriber of a follower
    /// at all (#2946).** The pass never waits on a full queue: the stuck
    /// one catches up from the log on its own task, and gets every record
    /// once it drains.
    #[tokio::test(start_paused = true)]
    async fn a_stuck_subscriber_does_not_delay_another() {
        const RECORDS: u64 = 10;
        let dir = tempfile::tempdir().expect("dir");
        let (_broker, handle, _log, _bound, mut subscriptions) =
            backlog_for(dir.path(), RECORDS, &[1, 64]).await;
        let live = subscriptions.pop().expect("live");
        let stuck = subscriptions.pop().expect("stuck");
        let (stuck, stuck_guard) = stuck.into_parts();
        let (mut live, _live_guard) = live.into_parts();

        let started = tokio::time::Instant::now();
        handle.deliver_from_log().await.expect("pass");
        assert_eq!(started.elapsed(), Duration::ZERO, "the pass waited");
        let mut queued = Vec::new();
        while let Ok(envelope) = live.try_recv() {
            let base = envelope.base_offset().expect("an offset");
            queued.extend(base..base + envelope.len() as u64);
        }
        assert_eq!(
            queued,
            (0..RECORDS).collect::<Vec<_>>(),
            "all queued at once"
        );

        let (_stuck, seen) = drain(stuck, RECORDS, Duration::ZERO).await.expect("reader");
        assert_eq!(seen, numbered(0..RECORDS));
        let drops = stuck_guard.drop_account().expect("subscribed");
        assert_eq!(drops.resume_from(), None);
    }

    /// **A subscriber rejoining the pass while a batch is between its ring
    /// append and its offer gets that batch once (#2946).** The catch-up
    /// reads the batch from the log and rejoins above it; the pass then
    /// skips it for that subscriber. Publishes before, during and after the
    /// switch all arrive once and in order.
    #[tokio::test(start_paused = true)]
    async fn a_subscriber_switching_back_to_the_pass_sees_each_offset_once() {
        let dir = tempfile::tempdir().expect("dir");
        let (_broker, handle, log, bound, subscription) = backlog(dir.path(), 10, 2).await;
        let (receiver, guard) = subscription.into_parts();
        let state = Arc::clone(&handle.state);

        // The pass queues 0 and 1, and the subscriber leaves it at 2.
        state.stall_catch_up.set(true);
        handle.deliver_from_log().await.expect("pass");
        assert!(!all_on_the_pass(&handle), "catching up");
        let reader = drain(receiver, 13, Duration::from_millis(1));

        // Record 10 reaches the ring; the pass stops before offering it.
        append_numbered(&log, 10).await;
        *bound.0.lock() = ReadBound::Committed(11);
        state.stall_pass_offer.set(true);
        let pass = tokio::spawn({
            let handle = handle.clone();
            async move { handle.deliver_from_log().await.expect("pass") }
        });
        while !state.stall_pass_offer.holds() {
            tokio::task::yield_now().await;
        }
        assert_eq!(handle.tail_seq(), 11);

        // The catch-up reads 2..=10 from the log and rejoins above 10.
        state.stall_catch_up.set(false);
        while !all_on_the_pass(&handle) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        state.stall_pass_offer.set(false);
        pass.await.expect("pass");

        // Live again.
        for n in 11..13 {
            append_numbered(&log, n).await;
            *bound.0.lock() = ReadBound::Committed(n + 1);
            handle.deliver_from_log().await.expect("pass");
        }
        let (mut receiver, seen) = reader.await.expect("reader");
        assert_eq!(seen, numbered(0..13));
        quiet(&mut receiver).await;
        let drops = guard.drop_account().expect("subscribed");
        assert_eq!(drops.resume_from(), None);
    }

    /// **A subscriber that takes nothing for the catch-up's bound ends where
    /// it stopped (#2946).** Not before: until then it is only behind. Its
    /// reader gets what was queued and is told to resume from the first
    /// offset it was not given.
    #[tokio::test(start_paused = true)]
    async fn a_subscriber_stuck_past_its_bound_ends_where_it_stopped() {
        // `CATCH_UP_STALL`.
        const BOUND: Duration = Duration::from_secs(5);
        let dir = tempfile::tempdir().expect("dir");
        let (_broker, handle, _log, _bound, subscription) = backlog(dir.path(), 10, 2).await;
        let (mut receiver, guard) = subscription.into_parts();
        receiver.end_on_lag();
        let drops = guard.drop_account().expect("subscribed");

        handle.deliver_from_log().await.expect("pass");
        tokio::time::sleep(BOUND - Duration::from_millis(1)).await;
        assert_eq!(drops.resume_from(), None, "lagged before its bound");
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(drops.resume_from(), Some(2));

        assert_eq!(batch(&mut receiver).await.0, 0);
        assert_eq!(batch(&mut receiver).await.0, 1);
        assert!(receiver.recv().await.is_none(), "ended at the drop");
        assert_eq!(receiver.lag_ended(), Some(2));
    }

    /// **A subscriber that moves while catching up resumes where its
    /// catch-up stood, not at the stream's tail (#2946).** It was queued
    /// nothing from there up, so resuming at the tail would skip it.
    #[tokio::test(start_paused = true)]
    async fn a_move_during_a_catch_up_resumes_where_it_stood() {
        let dir = tempfile::tempdir().expect("dir");
        let (_broker, handle, _log, _bound, subscription) = backlog(dir.path(), 10, 2).await;
        let (mut receiver, _guard) = subscription.into_parts();
        receiver.end_on_lag();
        handle.state.stall_catch_up.set(true);
        handle.deliver_from_log().await.expect("pass");

        handle
            .state
            .end_subscribers(Some(crate::handoff::Ending::Moved(Default::default())));
        handle.state.stall_catch_up.set(false);
        assert_eq!(batch(&mut receiver).await.0, 0);
        assert_eq!(batch(&mut receiver).await.0, 1);
        assert!(receiver.recv().await.is_none(), "ended");
        assert_eq!(receiver.lag_ended(), Some(2), "resumes where it stood");
    }

    /// **A leader's commit hold release gives a keeping-up reader every
    /// record without delaying another subscriber (#3585).** When a long hold
    /// releases all at once, a `DropNew` subscriber with a small queue leaves
    /// the release fanout, catches up from the log on its own task, and
    /// rejoins at the tail with no drops.
    #[tokio::test(start_paused = true)]
    async fn a_leader_hold_release_gives_a_reader_that_keeps_up_every_record() {
        const RECORDS: u64 = 40;
        let dir = tempfile::tempdir().expect("dir");
        let (_broker, handle, log, bound, mut subscriptions) =
            backlog_for(dir.path(), RECORDS, &[4, 64]).await;
        let live = subscriptions.pop().expect("live");
        let keeping_up = subscriptions.pop().expect("keeping_up");
        let (mut live, _live_guard) = live.into_parts();
        let (receiver, guard) = keeping_up.into_parts();

        // Act as a Raft leader whose committed batches waited in the hold.
        handle
            .state
            .leads_engine_log
            .store(true, std::sync::atomic::Ordering::Release);
        *bound.0.lock() = ReadBound::Committed(0);
        for n in 0..RECORDS {
            handle.state.held.push(crate::stream::HeldBatch {
                payloads: vec![Bytes::from(n.to_string())],
                publisher: None,
                record_headers: None,
                timestamp_micros: Some(1_700_000_000),
                first_offset: n,
                commit: None,
                trim: None,
                ring_applied: None,
                skipped_before: 0,
                skip_reason: felix_wire::SkipReason::Removed,
                gap: false,
                gap_end: None,
                blanks: 0,
                refused: false,
            });
        }
        *bound.0.lock() = ReadBound::Committed(RECORDS);
        crate::broker::publish::spawn_release(&handle);

        // Wait for the release task to empty the hold; it must not block on
        // the small-queue subscriber, so the large-queue subscriber gets all
        // records immediately.
        while handle.state.held.is_busy() {
            tokio::task::yield_now().await;
        }
        let mut queued = Vec::new();
        while let Ok(envelope) = live.try_recv() {
            let base = envelope.base_offset().expect("offset");
            queued.extend(base..base + envelope.len() as u64);
        }
        assert_eq!(queued, (0..RECORDS).collect::<Vec<_>>());
        assert!(!all_on_the_pass(&handle), "small-queue reader catching up");

        let reader = drain(receiver, RECORDS, Duration::from_millis(5));
        let (_receiver, seen) = reader.await.expect("reader");
        assert_eq!(seen, numbered(0..RECORDS));
        let drops = guard.drop_account().expect("subscribed");
        assert_eq!(drops.resume_from(), None);
        assert!(all_on_the_pass(&handle), "back on the live fanout");
        drop(log);
    }
}

/// **A shard still opening when its stream is created again is not installed
/// for the new one.** Its state belongs to the deleted stream.
#[tokio::test]
async fn a_shard_opened_across_a_re_creation_is_not_installed() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "ns")
        .await
        .expect("namespace");
    let at = |incarnation| StreamMetadata {
        shards: 2,
        incarnation,
        ..Default::default()
    };
    broker
        .register_stream("t1", "ns", "ticks", at(5))
        .await
        .expect("stream");
    let opening = broker.build_stream_state("t1", "ns", "ticks", 1, None, &at(5), false);
    broker
        .register_stream("t1", "ns", "ticks", at(6))
        .await
        .expect("created again");

    let installed = broker
        .install_stream_state("t1", "ns", "ticks", 1, opening, false)
        .await;
    assert!(installed.is_err());
    let handle = broker
        .resolve_stream_handle("t1", "ns", "ticks", 1)
        .await
        .expect("opened afresh");
    assert_eq!(handle.incarnation(), 6);
}
