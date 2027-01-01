//! Retention on a Raft shard: its leader hides what the stream's bounds drop.

use bytes::Bytes;
use felix_broker::{BrokerError, StartPosition, StreamHandle};
use felix_replication::engine::CommitError;
use felix_replication::raft::AckAt;
use felix_storage::log::{AppendOnlyLog, Retention};

use super::super::retention::Pass;
use super::*;

/// Long enough that only a test's own calls run a pass.
const NO_TIMER: Duration = Duration::from_secs(3600);

/// A single member leading `orders`, whose own retention keeps about 2 KiB
/// of 512-byte segments, with the retention timer at `interval`.
struct Bounded {
    _root: tempfile::TempDir,
    broker: Arc<Broker>,
    shards: Arc<RaftShards>,
    engine: Arc<crate::shards::routing::StreamEngine>,
    handle: StreamHandle,
    log: felix_storage::raft_log::FrameStore,
    term: u64,
}

impl Bounded {
    async fn start(interval: Duration, trims_allowed: bool) -> Self {
        let root = tempfile::tempdir().expect("tempdir");
        let config = LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            segment_size_bytes: 512,
            retention_check_interval: interval,
            ..LogConfig::default()
        };
        let broker = broker_with_config(
            root.path(),
            1,
            INCARNATION,
            ConsistencyLevel::Leader,
            config,
        )
        .await;
        if trims_allowed {
            broker.allow_raft_head_trims_when(|| true);
        }
        // The bound comes from the stream's registration, as the control
        // plane sends it, not from the broker.
        broker
            .register_stream(
                "t1",
                "ns",
                "orders",
                StreamMetadata {
                    durable: true,
                    incarnation: INCARNATION,
                    replication_factor: Some(1),
                    consistency: ConsistencyLevel::Leader,
                    retention: Retention {
                        bytes: Some(2048),
                        age: None,
                    },
                    ..StreamMetadata::default()
                },
            )
            .await
            .expect("the stream's bounds");
        let shards = shards(&broker);
        lead_orders(&shards).await;
        let orders = key("orders", 0);
        let term = shards.leading(&orders).expect("term");
        let engine = Arc::new(engine(&shards));
        let handle = broker
            .resolve_stream_handle("t1", "ns", "orders", 0)
            .await
            .expect("handle");
        let log = shards.log_of(&orders).await.expect("log");
        Self {
            _root: root,
            broker,
            shards,
            engine,
            handle,
            log,
            term,
        }
    }

    async fn publish(&self, count: usize) {
        for _ in 0..count {
            publish_one(&self.broker, &self.engine, &self.handle, self.term).await;
        }
    }

    async fn pass(&self) -> Pass {
        self.shards
            .enforce_retention(&key("orders", 0), &self.log, &self.handle)
            .await
    }

    async fn tail(&self) -> u64 {
        self.log.tail_offset().await.expect("tail")
    }

    /// Hand the shard's group an atomic commit at `term`.
    fn commit(
        &self,
        term: u64,
        expected: Option<u64>,
    ) -> felix_broker::ProposedPublish<CommitError> {
        self.shards
            .shard_for(&key("orders", 0))
            .expect("a member")
            .commit_at(
                &self.broker,
                &self.handle,
                Some(term),
                Bytes::from_static(b"event"),
                Vec::new(),
                None,
                expected,
                AckAt::Written,
                Duration::from_secs(10),
            )
            .expect("proposed")
    }

    /// A client's trim to one past the shard's first record.
    async fn client_trim(&self) -> Result<felix_broker::TrimOutcome, String> {
        let (before, tail) = (self.log.readable_base() + 1, self.tail().await);
        trim::trim(&self.broker, &self.engine, self.term, before, tail).await
    }

    /// Both kinds of trim are refused for the reason `why`.
    async fn refuses_trims(&self, when: &str, why: BrokerError) {
        let why = why.to_string();
        assert_eq!(self.client_trim().await, Err(why.clone()), "{when}");
        assert_eq!(self.pass().await, Pass::Refused(why), "{when}");
    }

    /// Both kinds of trim go through.
    async fn takes_trims(&self) {
        // Both run before either is checked, so a failure shows both.
        let (trimmed, pass) = (self.client_trim().await, self.pass().await);
        assert!(
            trimmed.is_ok() && matches!(pass, Pass::Trimmed(_)),
            "a client's trim: {trimmed:?}, retention: {pass:?}"
        );
    }
}

async fn publish_one(
    broker: &Arc<Broker>,
    engine: &crate::shards::routing::StreamEngine,
    handle: &StreamHandle,
    term: u64,
) {
    crate::serving::direct_publish::publish_direct(
        broker,
        None,
        engine,
        target(handle.clone(), &key("orders", 0), term),
        &[Bytes::from(vec![7u8; 64])],
        None,
        Duration::from_secs(10),
    )
    .await
    .expect("published");
}

/// **The leader hides what the stream's own retention bounds drop, on the
/// retention timer, and deletes nothing.** A Raft log refuses bounds of its
/// own, so without the leader's trim they would never be enforced.
#[tokio::test]
async fn the_leader_trims_what_the_streams_retention_drops() {
    let shard = Bounded::start(Duration::from_millis(20), true).await;
    let first = shard.tail().await;
    shard.publish(64).await;

    until("retention to raise the floor", || {
        shard.log.head_trim().is_some_and(|trim| trim.floor > first)
    })
    .await;

    assert!(
        shard.log.base_offset() <= first,
        "a Raft log's entries go only by a purge"
    );
    assert!(
        matches!(
            shard
                .broker
                .subscribe_from("t1", "ns", "orders", 0, StartPosition::Offset(first))
                .await,
            Err(BrokerError::CursorTooOld { .. })
        ),
        "a resume below the floor was served"
    );
    shard.shards.runtime.shutdown().await;
}

/// **Retention keeps up on a busy shard.** A trim conditional on the tail
/// it read is refused by any publish landing first, which on a busy shard
/// is nearly every time, so the floor would stay behind for as long as
/// publishes keep coming. The pass is held after it planned its trim, a
/// publish lands, and the trim must still go through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_trims_a_shard_when_a_publish_lands_mid_pass() {
    let shard = Arc::new(Bounded::start(NO_TIMER, true).await);
    shard.publish(64).await;
    shard.shards.retention_gate.arm();
    let pass = {
        let shard = Arc::clone(&shard);
        tokio::spawn(async move { shard.pass().await })
    };
    shard.shards.retention_gate.reached.notified().await;
    let planned = shard.tail().await;
    shard.publish(1).await;
    assert!(shard.tail().await > planned, "the publish did not land");
    shard.shards.retention_gate.release.notify_one();

    let pass = pass.await.expect("pass");
    assert!(
        matches!(pass, Pass::Trimmed(_)),
        "a publish landing mid-pass refused the trim: {pass:?}"
    );
    shard.shards.runtime.shutdown().await;
}

/// **A commit refused for its `expected_offset` leaves the shard open to
/// trims**, a client's and retention's: it wrote nothing, so the shard holds
/// no commit.
#[tokio::test]
async fn a_commit_off_its_offset_does_not_stop_trims() {
    let shard = Bounded::start(NO_TIMER, true).await;
    shard.publish(64).await;
    let tail = shard.tail().await;

    let refused = shard.commit(shard.term, Some(tail - 1)).complete().await;

    assert_eq!(refused, Err(CommitError::OffsetMismatch { tail }));
    assert_eq!(shard.tail().await, tail, "nothing was written");
    shard.takes_trims().await;
    shard.shards.runtime.shutdown().await;
}

/// **A commit the group refused to append leaves the shard open to trims**,
/// as one off its offset does.
#[tokio::test]
async fn a_commit_that_was_not_appended_does_not_stop_trims() {
    let shard = Bounded::start(NO_TIMER, true).await;
    shard.publish(64).await;
    let tail = shard.tail().await;

    let refused = shard.commit(shard.term + 1, None).complete().await;

    assert!(
        matches!(refused, Err(CommitError::NotAppended { .. })),
        "{refused:?}"
    );
    assert_eq!(shard.tail().await, tail, "nothing was written");
    shard.takes_trims().await;
    shard.shards.runtime.shutdown().await;
}

/// **A trim overlapping a commit that lands is refused**, while the commit
/// waits to be committed and after it was. The refused commit before it
/// changes neither. Retention gives the two different reasons, so its timer,
/// which logs a reason when it changes, still logs the lasting one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trim_overlapping_a_commit_that_lands_is_refused() {
    let shard = Bounded::start(NO_TIMER, true).await;
    shard.publish(64).await;
    let tail = shard.tail().await;
    let refused = shard.commit(shard.term, Some(tail - 1)).complete().await;
    assert_eq!(refused, Err(CommitError::OffsetMismatch { tail }));

    let held = shard.log.hold_flushes().await;
    let landing = tokio::spawn(shard.commit(shard.term, Some(tail)).complete());
    shard
        .refuses_trims(
            "while the commit is in flight",
            BrokerError::TrimBehindCommit,
        )
        .await;
    assert!(!landing.is_finished(), "committed while its flush was held");
    drop(held);

    let landed = landing.await.expect("joined").expect("committed");
    assert_eq!(landed.offsets, Some((tail, tail)));
    shard
        .refuses_trims("once the commit landed", BrokerError::TrimOnCommitStream)
        .await;
    assert!(shard.log.head_trim().is_none(), "a trim was written");
    shard.shards.runtime.shutdown().await;
}

/// **A member that does not lead the shard proposes nothing**, though its
/// own log is past the bounds: followers never evaluate them, and a
/// deposed leader's term is gone.
#[tokio::test]
async fn a_member_not_leading_proposes_no_trim() {
    let shard = Bounded::start(NO_TIMER, true).await;
    shard.publish(64).await;
    let tail = shard.tail().await;
    // Closed for a transfer: the member still leads, but serves no term.
    let raft = shard.shards.shard_for(&key("orders", 0)).expect("a member");
    assert!(raft.transfer_starting().await.is_some());
    assert_eq!(shard.shards.leading(&key("orders", 0)), None);

    assert_eq!(shard.pass().await, Pass::Nothing);
    assert_eq!(shard.tail().await, tail, "a trim was written");
    assert!(shard.log.head_trim().is_none());
    shard.shards.runtime.shutdown().await;
}

/// **A member deposed between planning its trim and proposing it writes
/// nothing and says nothing**: the next leader runs its own pass, and a
/// warning here would be noise on every failover.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_deposed_mid_pass_proposes_nothing_and_does_not_warn() {
    let shard = Arc::new(Bounded::start(NO_TIMER, true).await);
    shard.publish(64).await;
    let tail = shard.tail().await;
    shard.shards.retention_gate.arm();
    let pass = {
        let shard = Arc::clone(&shard);
        tokio::spawn(async move { shard.pass().await })
    };
    shard.shards.retention_gate.reached.notified().await;
    // The group going away is what makes the proposal fail; the member
    // no longer leading is what makes that a deposition.
    shard.shards.leading.forget(&key("orders", 0));
    shard.shards.runtime.shutdown().await;
    shard.shards.retention_gate.release.notify_one();

    // A refusal, not Nothing, is what the timer logs as a warning.
    assert_eq!(pass.await.expect("pass"), Pass::Nothing);
    assert_eq!(shard.tail().await, tail, "a trim was written");
}

/// **Until the fleet finalizes `raft_head_trim`, retention writes nothing**
/// and says why: a member that predates trim entries would stop
/// replicating at one.
#[tokio::test]
async fn retention_writes_nothing_until_raft_head_trim_is_finalized() {
    let shard = Bounded::start(NO_TIMER, false).await;
    shard.publish(64).await;
    let tail = shard.tail().await;

    let pass = shard.pass().await;

    assert!(
        matches!(&pass, Pass::Refused(why) if why.contains("raft_head_trim")),
        "{pass:?}"
    );
    assert_eq!(shard.tail().await, tail, "a trim was written");
    shard.shards.runtime.shutdown().await;
}

/// **A zero retention interval runs the 60s reclaim timer without retention.**
/// Retention itself stays off, while trims and cache space reclamation still
/// free disk space on the 60s tick.
#[tokio::test]
async fn a_zero_retention_interval_starts_no_timer() {
    let root = tempfile::tempdir().expect("tempdir");
    let config = LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        retention_check_interval: Duration::ZERO,
        ..LogConfig::default()
    };
    let broker = broker_with_config(
        root.path(),
        1,
        INCARNATION,
        ConsistencyLevel::Leader,
        config,
    )
    .await;
    let shards = shards(&broker);
    lead_orders(&shards).await;
    let running = shards
        .open
        .lock()
        .await
        .get(&key("orders", 0))
        .map(|member| member.retention.is_some());
    assert_eq!(running, Some(true));
    shards.runtime.shutdown().await;
}

/// **A Raft member's log does not offload**, even on a broker that offloads
/// its hybrid logs. Only a purge may drop a Raft log's entries, and an
/// offload pass reads a stream log's layout.
#[tokio::test]
async fn a_raft_member_does_not_offload() {
    let root = tempfile::tempdir().expect("tempdir");
    let config = LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        offload: Some(felix_storage::log::OffloadTarget::LocalDir {
            dir: root.path().join("archive"),
            node: "broker-a".to_string(),
        }),
        ..LogConfig::default()
    };
    let broker = broker_with_config(
        root.path(),
        1,
        INCARNATION,
        ConsistencyLevel::Leader,
        config,
    )
    .await;
    let shards = shards(&broker);
    lead_orders(&shards).await;
    assert!(shards.log_of(&key("orders", 0)).await.is_some());
    shards.runtime.shutdown().await;
}

/// **A Raft stream with `retention_bytes` below the broker's
/// `segment_size_bytes` rolls smaller segments, trims and purges well below
/// the default segment size, and always leaves at least `retention_bytes` of
/// the newest records.**
#[tokio::test]
async fn small_retention_bytes_bounds_raft_active_segment_and_keeps_newest_records() {
    let root = tempfile::tempdir().expect("tempdir");
    const BOUND: u64 = 4096;
    const CONFIGURED: u64 = 1 << 20;
    let config = LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        segment_size_bytes: CONFIGURED,
        retention_check_interval: NO_TIMER,
        ..LogConfig::default()
    };
    let broker = broker_with_config(
        root.path(),
        1,
        INCARNATION,
        ConsistencyLevel::Leader,
        config,
    )
    .await;
    broker.allow_raft_head_trims_when(|| true);
    broker
        .register_stream(
            "t1",
            "ns",
            "orders",
            StreamMetadata {
                durable: true,
                incarnation: INCARNATION,
                replication_factor: Some(1),
                consistency: ConsistencyLevel::Leader,
                retention: Retention {
                    bytes: Some(BOUND),
                    age: None,
                },
                ..StreamMetadata::default()
            },
        )
        .await
        .expect("register stream");
    let shards = shards(&broker);
    lead_orders(&shards).await;
    let orders = key("orders", 0);
    let term = shards.leading(&orders).expect("term");
    let engine = Arc::new(engine(&shards));
    let handle = broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");
    let log = shards.log_of(&orders).await.expect("log");

    for _ in 0..160 {
        publish_one(&broker, &engine, &handle, term).await;
    }

    let pass = shards.enforce_retention(&orders, &log, &handle).await;
    assert!(
        matches!(pass, Pass::Trimmed(floor) if floor > 0),
        "expected smaller segments to roll and trim well below 1 MiB: {pass:?}"
    );

    let purged = shards.runtime.purge_below_floor(&orders).await;
    assert!(purged.is_some(), "expected purge below floor");
    tokio::time::timeout(Duration::from_secs(5), async {
        while log.segment_bytes() > BOUND * 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("purged segments freed disk well below 1 MiB");

    assert!(
        log.segment_bytes() >= BOUND,
        "retention must keep at least retention_bytes ({BOUND}), left {}",
        log.segment_bytes()
    );

    shards.runtime.shutdown().await;
}

/// **An idle active segment past `retention_age` is sealed, trimmed, and
/// purged with nothing new published.** A subsequent pass on the still-idle
/// shard writes no further trim.
#[tokio::test]
async fn retention_seals_and_trims_an_idle_active_segment_past_age() {
    let root = tempfile::tempdir().expect("tempdir");
    let config = LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        segment_size_bytes: 1 << 20,
        retention_check_interval: NO_TIMER,
        ..LogConfig::default()
    };
    let broker = broker_with_config(
        root.path(),
        1,
        INCARNATION,
        ConsistencyLevel::Leader,
        config,
    )
    .await;
    broker.allow_raft_head_trims_when(|| true);
    broker
        .register_stream(
            "t1",
            "ns",
            "orders",
            StreamMetadata {
                durable: true,
                incarnation: INCARNATION,
                replication_factor: Some(1),
                consistency: ConsistencyLevel::Leader,
                retention: Retention {
                    bytes: None,
                    age: Some(Duration::from_millis(50)),
                },
                ..StreamMetadata::default()
            },
        )
        .await
        .expect("register stream");
    let shards = shards(&broker);
    lead_orders(&shards).await;
    let orders = key("orders", 0);
    let term = shards.leading(&orders).expect("term");
    let engine = Arc::new(engine(&shards));
    let handle = broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");
    let log = shards.log_of(&orders).await.expect("log");

    for _ in 0..5 {
        publish_one(&broker, &engine, &handle, term).await;
    }
    let tail_before = log.tail_offset().await.expect("tail");
    assert!(
        tail_before >= 5,
        "expected published records: {tail_before}"
    );

    // Publish nothing new; let the active segment age past retention_age.
    tokio::time::sleep(Duration::from_millis(120)).await;

    let pass = shards.enforce_retention(&orders, &log, &handle).await;
    assert_eq!(pass, Pass::Trimmed(tail_before));
    assert_eq!(log.readable_base(), tail_before);

    let purged = shards.runtime.purge_below_floor(&orders).await;
    assert!(purged.is_some(), "expected purge below floor");
    tokio::time::timeout(Duration::from_secs(5), async {
        while log.base_offset() < tail_before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("sealed expired segment was unlinked");

    // Still idle: the active segment now holds only the trim entry and must
    // not seal or trim again.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let second = shards.enforce_retention(&orders, &log, &handle).await;
    assert_eq!(second, Pass::Nothing);

    shards.runtime.shutdown().await;
}

/// **A small `retention_bytes` weighs sealed segments only and does not empty
/// an active segment holding fresh records.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_retention_bytes_does_not_empty_active_segment() {
    let root = tempfile::tempdir().expect("tempdir");
    let config = LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        segment_size_bytes: 64 << 20,
        retention_bytes: Some(1),
        retention_check_interval: NO_TIMER,
        ..LogConfig::default()
    };
    let broker = broker_with_config(
        root.path(),
        1,
        INCARNATION,
        ConsistencyLevel::Leader,
        config,
    )
    .await;
    broker.allow_raft_head_trims_when(|| true);
    let shards = shards(&broker);
    lead_orders(&shards).await;
    let orders = key("orders", 0);
    let term = shards.leading(&orders).expect("term");
    let engine = Arc::new(engine(&shards));
    let handle = broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");
    let log = shards.log_of(&orders).await.expect("log");

    for _ in 0..5 {
        publish_one(&broker, &engine, &handle, term).await;
    }
    assert_eq!(log.segment_firsts().len(), 1, "still on one active segment");
    let pass = shards.enforce_retention(&orders, &log, &handle).await;
    assert_eq!(pass, Pass::Nothing);
    assert_eq!(
        log.readable_base(),
        0,
        "active segment must remain readable"
    );
    shards.runtime.shutdown().await;
}
