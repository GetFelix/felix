//! Publishes to a Raft shard through the control-stream handlers and the
//! real scheduler, with a subscriber on the leader. Every record must reach
//! it whether or not the publisher asked for an answer.

use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::shards::raft::tests as fixture;
use crate::shards::routing::{EngineShards, StreamEngine};

use felix_storage::log::FsyncMode;

use super::*;
use crate::serving::quic::handlers::publish::route::DeclaredWidth;

struct Leader {
    broker: Arc<Broker>,
    shards: Arc<crate::shards::raft::RaftShards>,
    ctx: PublishContext,
    out_tx: mpsc::Sender<Outgoing>,
    out_rx: mpsc::Receiver<Outgoing>,
    cache: crate::serving::quic::handlers::publish::stream_cache::StreamHandleCache,
    _root: tempfile::TempDir,
}

/// A broker leading `orders` shard 0 on Raft, wired as a cluster member is:
/// routes that ask the Raft shards first, and executors behind the queue.
async fn leader(ack_durable_on_commit: bool) -> Leader {
    leader_of(
        ack_durable_on_commit,
        felix_broker::ConsistencyLevel::Leader,
        FsyncMode::None,
    )
    .await
}

/// [`leader`], with `orders` at `consistency` and the storage at `fsync`.
async fn leader_of(
    ack_durable_on_commit: bool,
    consistency: felix_broker::ConsistencyLevel,
    fsync: FsyncMode,
) -> Leader {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker_at(root.path(), 1, fixture::INCARNATION, consistency, fsync).await;
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let ingress = fixture::ingress(&shards);
    // The stream's width, which a declared one is checked against.
    let assignment = fixture::assigned(orders.clone(), fixture::INCARNATION);
    let nodes = HashMap::default();
    ingress.publish(
        crate::shards::routing::routing_table_from(&fixture::assignments([assignment]), &nodes),
        &nodes,
    );
    let engine = Arc::new(StreamEngine::new(Some(ingress)));
    engine.set_raft(Arc::clone(&shards));
    let config = BrokerConfig {
        pub_workers_per_conn: 1,
        pub_queue_depth: 64,
        ..BrokerConfig::default()
    };
    let cluster = ClusterContext {
        engine,
        ..ClusterContext::default()
    };
    let mut ctx = build_publish_context(Arc::clone(&broker), &config, cluster);
    ctx.ack_durable_on_commit = ack_durable_on_commit;
    let (out_tx, out_rx) = mpsc::channel(8);
    Leader {
        broker,
        shards,
        ctx,
        out_tx,
        out_rx,
        cache: HashMap::default(),
        _root: root,
    }
}

impl Leader {
    async fn publish_batch(&mut self, payloads: Vec<Bytes>, request_id: Option<u64>) {
        self.publish_routed(payloads, None, None, request_id).await;
    }

    async fn publish(&mut self, payload: &[u8], request_id: Option<u64>) {
        self.publish_batch(vec![Bytes::copy_from_slice(payload)], request_id)
            .await;
    }

    /// Publish with a routing key, by a client that declared a width.
    async fn publish_routed(
        &mut self,
        payloads: Vec<Bytes>,
        key: Option<Bytes>,
        declared: Option<&DeclaredWidth>,
        request_id: Option<u64>,
    ) {
        let ack = match request_id {
            Some(_) => felix_wire::AckMode::PerBatch,
            None => felix_wire::AckMode::None,
        };
        let commit_acks = CommitAcks::for_test(&self.out_tx, Arc::new(Semaphore::new(8)));
        handle_publish_batch_message(
            &self.broker,
            &self.ctx,
            declared,
            &mut self.cache,
            &mut String::new(),
            false,
            false,
            AckEncoding::Binary,
            &self.out_tx,
            &Arc::new(AtomicUsize::new(0)),
            &watch::channel(false).0,
            &Arc::new(parking_lot::Mutex::new(
                AckTimeoutState::new(Instant::now()),
            )),
            &watch::channel(false).0,
            &commit_acks,
            "t1".to_string(),
            "ns".to_string(),
            "orders".to_string(),
            payloads,
            None,
            key,
            None,
            request_id,
            Some(ack),
            false,
            String::new(),
            None,
        )
        .await
        .expect("batch handled");
    }

    /// Where `shard`'s committed records end.
    fn committed(&self, shard: &crate::shards::ShardKey) -> u64 {
        self.ctx
            .engine
            .read_bound(None, shard)
            .ok()
            .flatten()
            .expect("a commit bound")
    }

    async fn acknowledged(&mut self, request_id: u64) {
        let answer = tokio::time::timeout(Duration::from_secs(10), self.out_rx.recv()).await;
        match answer.expect("answered in time").expect("an answer") {
            Outgoing::PublishAck {
                request_id: id,
                error: None,
                ..
            } if id == request_id => {}
            other => panic!("publish {request_id} was not acknowledged: {other:?}"),
        }
    }
}

fn records(prefix: &str, count: usize) -> Vec<Bytes> {
    (0..count)
        .map(|i| Bytes::from(format!("{prefix}-{i}")))
        .collect()
}

/// The next `count` records the subscriber gets, with their offsets.
async fn delivered(
    receiver: &mut felix_broker::SubscriptionReceiver,
    count: usize,
) -> Vec<(u64, Bytes)> {
    let mut got = Vec::new();
    while got.len() < count {
        let next = tokio::time::timeout(Duration::from_secs(10), receiver.recv()).await;
        let envelope = next
            .unwrap_or_else(|_| panic!("{} of {count} records delivered", got.len()))
            .expect("subscription open");
        let base = envelope.base_offset().expect("an offset");
        got.extend((base..).zip(envelope.payloads().iter().cloned()));
    }
    got
}

/// **A publish nobody waits on reaches a Raft shard's subscribers like an
/// acknowledged one.** It has no place in the hybrid's write fence, which
/// never opens for the shard, so entering it at the queue refused the batch
/// with nobody to tell.
#[tokio::test]
async fn an_unacknowledged_publish_to_a_raft_shard_is_delivered() {
    let mut leader = leader(BrokerConfig::default().ack_durable_on_commit).await;
    let (mut receiver, _guard) = leader
        .broker
        .subscribe("t1", "ns", "orders", 0)
        .await
        .expect("subscribe")
        .into_parts();

    let unacked = records("unacked", 16);
    leader.publish_batch(unacked.clone(), None).await;
    let acked = records("acked", 16);
    leader.publish_batch(acked.clone(), Some(7)).await;
    leader.acknowledged(7).await;
    leader.publish(b"one-unacked", None).await;
    leader.publish(b"one-acked", Some(8)).await;
    leader.acknowledged(8).await;

    let sent: Vec<Bytes> = unacked
        .into_iter()
        .chain(acked)
        .chain([
            Bytes::from_static(b"one-unacked"),
            Bytes::from_static(b"one-acked"),
        ])
        .collect();
    let got = delivered(&mut receiver, sent.len()).await;
    let first = got[0].0;
    let expected: Vec<(u64, Bytes)> = (first..).zip(sent).collect();
    assert_eq!(got, expected, "a record was dropped or reordered");
    EngineShards::shutdown(&*leader.shards).await;
}

/// **A `Quorum` stream on Raft fsynced on commit answers at the commit even
/// with `FELIX_ACK_ON_COMMIT=0`.** An answer on enqueue would promise a write
/// the term may not live to make. A `Leader` stream may be answered on the
/// lease, which is after the write but before the commit.
#[tokio::test]
async fn a_quorum_stream_on_raft_answers_at_the_commit_with_ack_on_commit_off() {
    let mut leader = leader_of(
        false,
        felix_broker::ConsistencyLevel::Quorum,
        FsyncMode::OnCommit,
    )
    .await;
    let orders = fixture::key("orders", 0);
    let before = leader.committed(&orders);

    let batch = records("queued", 4);
    leader.publish_batch(batch.clone(), Some(3)).await;
    assert!(
        leader.out_rx.try_recv().is_err(),
        "answered when it was queued"
    );
    leader.acknowledged(3).await;
    let committed = leader.committed(&orders);
    assert!(
        committed >= before + batch.len() as u64,
        "answered at {committed}, before the batch committed"
    );

    leader.publish(b"one", Some(4)).await;
    assert!(
        leader.out_rx.try_recv().is_err(),
        "answered when it was queued"
    );
    leader.acknowledged(4).await;
    let after = leader.committed(&orders);
    assert!(after > committed, "answered before the record committed");
    EngineShards::shutdown(&*leader.shards).await;
}

/// **A `Quorum` stream on Raft not fsynced on commit is answered once a
/// majority has written the batch, even with `FELIX_ACK_ON_COMMIT=0`.** As
/// the only voter, this leader's own write is that majority, which can come
/// before the commit, but never the enqueue.
#[tokio::test]
async fn a_periodic_quorum_stream_on_raft_answers_after_its_write_with_ack_on_commit_off() {
    let mut leader = leader_of(
        false,
        felix_broker::ConsistencyLevel::Quorum,
        FsyncMode::None,
    )
    .await;
    let orders = fixture::key("orders", 0);
    let written = |leader: &Leader| fixture::written(&leader.shards, &orders);

    let before = written(&leader);
    leader.publish_batch(records("queued", 4), Some(3)).await;
    assert!(
        leader.out_rx.try_recv().is_err(),
        "answered when it was queued"
    );
    leader.acknowledged(3).await;
    let batch = written(&leader);
    assert!(batch > before, "answered before the batch was written");

    leader.publish(b"one", Some(4)).await;
    assert!(
        leader.out_rx.try_recv().is_err(),
        "answered when it was queued"
    );
    leader.acknowledged(4).await;
    assert!(
        written(&leader) > batch,
        "answered before the record was written"
    );
    EngineShards::shutdown(&*leader.shards).await;
}

/// **A `Leader` stream on Raft is answered after the leader's own write,
/// even with `FELIX_ACK_ON_COMMIT=0`.** The lease lets the answer come
/// before the commit, never before the batch is on the leader's log: an
/// answer on enqueue would promise a write the term may not live to make.
#[tokio::test]
async fn a_leader_stream_on_raft_answers_after_its_write_with_ack_on_commit_off() {
    let mut leader = leader_of(
        false,
        felix_broker::ConsistencyLevel::Leader,
        FsyncMode::None,
    )
    .await;
    let orders = fixture::key("orders", 0);
    let written = |leader: &Leader| fixture::written(&leader.shards, &orders);

    let before = written(&leader);
    leader.publish_batch(records("queued", 4), Some(3)).await;
    assert!(
        leader.out_rx.try_recv().is_err(),
        "answered when it was queued"
    );
    leader.acknowledged(3).await;
    let batch = written(&leader);
    assert!(batch > before, "answered before the batch was written");

    leader.publish(b"one", Some(4)).await;
    assert!(
        leader.out_rx.try_recv().is_err(),
        "answered when it was queued"
    );
    leader.acknowledged(4).await;
    assert!(
        written(&leader) > batch,
        "answered before the record was written"
    );
    EngineShards::shutdown(&*leader.shards).await;
}

/// **A keyed batch routed by a width the stream no longer has never reaches
/// the group's log.** One that asked for an answer is told `stale_width`, the
/// code a client drops its width on. The same batches by the stream's own
/// width are written.
#[tokio::test]
async fn a_batch_routed_by_a_stale_width_is_not_proposed() {
    let mut leader = leader(BrokerConfig::default().ack_durable_on_commit).await;
    let key = Some(Bytes::from_static(b"customer-7"));
    let current = DeclaredWidth {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shards: 1,
        routing: Default::default(),
    };
    let stale = DeclaredWidth {
        shards: 4,
        ..current.clone()
    };

    let batch = |name| records(name, 1);
    leader
        .publish_routed(batch("stale-unacked"), key.clone(), Some(&stale), None)
        .await;
    leader
        .publish_routed(batch("stale-acked"), key.clone(), Some(&stale), Some(7))
        .await;
    match leader.out_rx.recv().await.expect("an answer") {
        Outgoing::PublishAck {
            request_id, code, ..
        } => assert_eq!(
            (request_id, code.map(|(code, _)| code)),
            (7, Some(felix_wire::ErrorCode::StaleWidth))
        ),
        other => panic!("not refused: {other:?}"),
    }
    leader
        .publish_routed(batch("unacked"), key.clone(), Some(&current), None)
        .await;
    leader
        .publish_routed(batch("acked"), key, Some(&current), Some(8))
        .await;
    leader.acknowledged(8).await;

    // One lane writes them in order, so whatever was let through is here.
    let stored = leader
        .broker
        .read_durable("t1", "ns", "orders", 0, 0, 1 << 20)
        .await
        .expect("read");
    let stored: Vec<_> = stored.into_iter().map(|record| record.payload).collect();
    assert_eq!(stored, ["unacked-0", "acked-0"]);
    EngineShards::shutdown(&*leader.shards).await;
}
