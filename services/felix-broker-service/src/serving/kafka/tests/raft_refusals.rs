//! The error code a Kafka client gets when its shard's Raft group closes
//! around the request, or cannot take the batch at all.

use bytes::{Bytes, BytesMut};
use felix_broker::ConsistencyLevel;
use felix_storage::log::FsyncMode;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    FetchRequest, ListOffsetsRequest, ProduceRequest, RequestHeader, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::records::{
    Compression, NO_PARTITION_LEADER_EPOCH, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE, Record,
    RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use tokio::io::AsyncWriteExt;

use super::*;
use crate::shards::raft::RaftShards;
use crate::shards::raft::tests as fixture;
use crate::shards::routing::{EngineShards, StreamEngine};

/// One record, from nobody in particular or an idempotent producer's first.
fn batch(producer: Option<i64>) -> Bytes {
    let record = Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: NO_PARTITION_LEADER_EPOCH,
        producer_id: producer.unwrap_or(NO_PRODUCER_ID),
        producer_epoch: producer.map_or(NO_PRODUCER_EPOCH, |_| 0),
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: producer.map_or(NO_SEQUENCE, |_| 0),
        timestamp: 1_700_000_000_000,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: Default::default(),
    };
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::None,
    };
    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(&mut buf, [&record], &options).expect("encode");
    buf.freeze()
}

/// Send `request` and read its answer.
async fn call<R: Request>(socket: &mut TcpStream, request: &R, version: i16) -> R::Response {
    let header = RequestHeader::default()
        .with_request_api_key(R::KEY)
        .with_request_api_version(version);
    let mut body = BytesMut::new();
    header
        .encode(&mut body, R::header_version(version))
        .expect("header");
    request.encode(&mut body, version).expect("request");
    socket
        .write_all(&(body.len() as i32).to_be_bytes())
        .await
        .expect("size");
    socket.write_all(&body).await.expect("body");

    let size = socket.read_i32().await.expect("answered");
    let mut answer = vec![0u8; size as usize];
    socket.read_exact(&mut answer).await.expect("answer");
    // The correlation id, then an empty set of tagged fields in a flexible
    // version.
    let header = if R::Response::header_version(version) >= 1 {
        5
    } else {
        4
    };
    let mut answer = Bytes::from(answer).slice(header..);
    R::Response::decode(&mut answer, version).expect("response")
}

fn topic() -> TopicName {
    TopicName(StrBytes::from_static_str("ns.orders"))
}

/// Produce `records` to `ns.orders` partition 0 with `acks=all` and return
/// the partition's error code.
async fn produce(socket: &mut TcpStream, records: Bytes) -> i16 {
    let partition = PartitionProduceData::default().with_records(Some(records));
    let topic = TopicProduceData::default()
        .with_name(topic())
        .with_partition_data(vec![partition]);
    let request = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5_000)
        .with_topic_data(vec![topic]);
    let response = call(socket, &request, 9).await;
    response.responses[0].partition_responses[0].error_code
}

/// Fetch `ns.orders` partition 0 from `offset`: its error code, high
/// watermark and how many bytes of records it carries.
async fn fetch(socket: &mut TcpStream, offset: i64) -> (i16, i64, usize) {
    let partition = FetchPartition::default()
        .with_fetch_offset(offset)
        .with_partition_max_bytes(1 << 20);
    let request = FetchRequest::default()
        .with_max_bytes(1 << 20)
        .with_session_epoch(-1)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(topic())
                .with_partitions(vec![partition]),
        ]);
    let response = call(socket, &request, 12).await;
    let answer = &response.responses[0].partitions[0];
    let bytes = answer.records.as_ref().map_or(0, Bytes::len);
    (answer.error_code, answer.high_watermark, bytes)
}

/// The latest offset of `ns.orders` partition 0, as `(error code, offset)`.
async fn latest(socket: &mut TcpStream) -> (i16, i64) {
    let partition = ListOffsetsPartition::default().with_timestamp(-1);
    let request = ListOffsetsRequest::default().with_topics(vec![
        ListOffsetsTopic::default()
            .with_name(topic())
            .with_partitions(vec![partition]),
    ]);
    let response = call(socket, &request, 7).await;
    let answer = &response.topics[0].partitions[0];
    (answer.error_code, answer.offset)
}

/// What happens to a request once it is admitted.
#[derive(Clone)]
enum Then {
    /// It is served as it came.
    Write,
    /// The shard's group closes before the write or the read. Its stream is
    /// still open.
    CloseBefore,
    /// The group closes once the write is answered, before the listener asks
    /// whether it has what `acks=all` promises.
    CloseAfter,
    /// These records are written instead. A request that carries as many
    /// would take several hundred megabytes to build and decode.
    WriteInstead(Vec<Bytes>),
}

/// The broker's own [`Cluster`], with [`Then`] in the middle of a request.
struct Interrupted {
    cluster: BrokerCluster,
    shards: Arc<RaftShards>,
    key: ShardKey,
    then: std::sync::Mutex<Then>,
}

impl Interrupted {
    fn then(&self) -> Then {
        self.then.lock().expect("lock").clone()
    }
}

#[async_trait]
impl Cluster for Interrupted {
    async fn authenticate(&self, tenant_id: &str, token: &str) -> Result<Principal, String> {
        self.cluster.authenticate(tenant_id, token).await
    }

    fn anonymous(&self, tenant_id: &str, peer_certs: &[Vec<u8>]) -> Result<Principal, String> {
        self.cluster.anonymous(tenant_id, peer_certs)
    }

    fn brokers(&self) -> Vec<Endpoint> {
        self.cluster.brokers()
    }

    fn local_node_id(&self) -> String {
        self.cluster.local_node_id()
    }

    /// What a read is admitted by. It cannot wait, so closing the group here
    /// needs a multi-threaded test.
    fn placement(&self, shard: &ShardRef<'_>) -> Placement {
        let placement = self.cluster.placement(shard);
        if matches!(self.then(), Then::CloseBefore) {
            let close = fixture::close_group(&self.shards, &self.key);
            tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(close));
        }
        placement
    }

    fn committed_until(
        &self,
        shard: &ShardRef<'_>,
        handle: &StreamHandle,
    ) -> Result<Option<u64>, felix_kafka::Unreadable> {
        self.cluster.committed_until(shard, handle)
    }

    async fn admit_write(&self, shard: &ShardRef<'_>) -> Result<WritePermit, WriteError> {
        self.cluster.admit_write(shard).await
    }

    async fn produce(
        &self,
        broker: &Broker,
        shard: &ShardRef<'_>,
        handle: &StreamHandle,
        permit: &WritePermit,
        mut produce: Produce<'_>,
    ) -> Option<Result<Proposed, ProduceError>> {
        let then = self.then();
        match &then {
            Then::CloseBefore => fixture::close_group(&self.shards, &self.key).await,
            Then::WriteInstead(payloads) => produce.payloads = payloads,
            Then::Write | Then::CloseAfter => {}
        }
        self.cluster
            .produce(broker, shard, handle, permit, produce)
            .await
    }

    async fn await_consistency(
        &self,
        shard: &ShardRef<'_>,
        handle: &StreamHandle,
        outcome: &PublishOutcome,
        generation: u64,
    ) -> Result<(), WriteError> {
        if matches!(self.then(), Then::CloseAfter) {
            fixture::close_group(&self.shards, &self.key).await;
        }
        self.cluster
            .await_consistency(shard, handle, outcome, generation)
            .await
    }
}

/// A cluster member leading the stream `orders`, and a Kafka client connected
/// to it.
struct Leading {
    _root: tempfile::TempDir,
    cluster: Arc<Interrupted>,
    handle: StreamHandle,
    client: TcpStream,
    shutdown: CancellationToken,
    serving: tokio::task::JoinHandle<()>,
}

impl Leading {
    async fn start(consistency: ConsistencyLevel) -> Self {
        let root = tempfile::tempdir().expect("tempdir");
        let broker = fixture::broker_at(
            root.path(),
            1,
            fixture::INCARNATION,
            consistency,
            FsyncMode::None,
        )
        .await;
        let shards = fixture::batched_shards(&broker);
        let key = fixture::key("orders", 0);
        let assigned = fixture::assigned(key.clone(), fixture::INCARNATION);
        fixture::take_formed(&shards, assigned).await;
        fixture::until("the term is served", || shards.leading(&key).is_some()).await;
        let engine = StreamEngine::new(Some(fixture::ingress(&shards)));
        engine.set_raft(Arc::clone(&shards));
        let auth = Arc::new(BrokerAuth::new("http://127.0.0.1:1".to_string()));
        let engine = Arc::new(engine);
        let cluster = Arc::new(Interrupted {
            cluster: BrokerCluster::new(auth, engine, None, "broker-a", "127.0.0.1:9092")
                .expect("cluster"),
            shards,
            key,
            then: std::sync::Mutex::new(Then::Write),
        });
        let handle = broker
            .resolve_stream_handle("t1", "ns", "orders", 0)
            .await
            .expect("handle");
        let mut config = listener_config(16);
        config.anonymous_tenant = Some("t1".to_string());
        let listener = KafkaListener::bind(
            &config,
            None,
            broker,
            Arc::clone(&cluster) as Arc<dyn Cluster>,
            "felix-test".to_string(),
        )
        .await
        .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let shutdown = CancellationToken::new();
        let serving = tokio::spawn(listener.serve(shutdown.clone(), TaskTracker::new()));
        Self {
            _root: root,
            cluster,
            handle,
            client: TcpStream::connect(addr).await.expect("connect"),
            shutdown,
            serving,
        }
    }

    /// The error code of a one-record produce that `then` happens to.
    async fn produce(&mut self, producer: Option<i64>, then: Then) -> i16 {
        *self.cluster.then.lock().expect("lock") = then;
        produce(&mut self.client, batch(producer)).await
    }

    async fn tail(&self) -> u64 {
        let log = self.handle.log().expect("durable");
        log.tail_offset().await.expect("tail")
    }

    async fn stop(self) {
        self.shutdown.cancel();
        let _ = self.serving.await;
        EngineShards::shutdown(&*self.cluster.shards).await;
    }
}

/// **A produce whose group closed after it was admitted is
/// `NOT_LEADER_OR_FOLLOWER`**, so the producer sends it to the new leader.
/// The stream is still open, and nothing is written to it.
#[tokio::test]
async fn a_produce_during_a_shard_close_is_not_leader() {
    let mut answers = Vec::new();
    for producer in [None, Some(7)] {
        let mut leading = Leading::start(ConsistencyLevel::Quorum).await;
        assert_eq!(leading.produce(None, Then::Write).await, 0);
        let tail = leading.tail().await;
        answers.push(leading.produce(producer, Then::CloseBefore).await);
        assert_eq!(leading.tail().await, tail, "written");
        leading.stop().await;
    }

    let not_leader = ResponseError::NotLeaderOrFollower.code();
    assert_eq!(answers, [not_leader, not_leader], "plain, idempotent");
}

/// **A group that closes after the commit does not take the answer back.**
/// Told to try again, a producer without idempotence would write its records
/// twice.
#[tokio::test]
async fn a_committed_produce_is_acknowledged_though_its_group_closed() {
    let mut leading = Leading::start(ConsistencyLevel::Quorum).await;
    let tail = leading.tail().await;

    let answer = leading.produce(None, Then::CloseAfter).await;

    assert_eq!(answer, 0);
    assert_eq!(leading.tail().await, tail + 1);
    leading.stop().await;
}

/// **A batch the shard can never take in one write is `MESSAGE_TOO_LARGE`**,
/// not an error the producer retries, and nothing of it is written.
#[tokio::test]
async fn a_batch_past_the_raft_limits_is_too_large() {
    let mut leading = Leading::start(ConsistencyLevel::Quorum).await;
    let tail = leading.tail().await;
    let half = Bytes::from(vec![0u8; 17 << 20]);
    let bytes = vec![half.clone(), half];
    let records = vec![Bytes::new(); felix_replication::raft::MAX_BATCH_RECORDS + 1];

    let bytes = leading.produce(None, Then::WriteInstead(bytes)).await;
    let records = leading.produce(None, Then::WriteInstead(records)).await;

    let too_large = ResponseError::MessageTooLarge.code();
    assert_eq!((bytes, records), (too_large, too_large));
    assert_eq!(leading.tail().await, tail, "written");
    assert_eq!(leading.produce(None, Then::Write).await, 0);
    leading.stop().await;
}

/// **A read whose group closed after it was admitted is
/// `NOT_LEADER_OR_FOLLOWER`**, with no records and no offset, at either
/// consistency level. The log is still open, but nothing here can say which
/// of its records are committed.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_during_a_shard_close_is_not_leader() {
    let not_leader = ResponseError::NotLeaderOrFollower.code();
    for consistency in [ConsistencyLevel::Leader, ConsistencyLevel::Quorum] {
        let mut leading = Leading::start(consistency).await;
        assert_eq!(leading.produce(None, Then::Write).await, 0);
        let tail = leading.tail().await as i64;
        let (error, high_watermark, bytes) = fetch(&mut leading.client, tail - 1).await;
        assert_eq!((error, high_watermark), (0, tail), "before");
        assert!(bytes > 0, "before");

        *leading.cluster.then.lock().expect("lock") = Then::CloseBefore;
        let fetched = fetch(&mut leading.client, tail - 1).await;
        leading.stop().await;
        assert_eq!(fetched, (not_leader, -1, 0), "{consistency:?} fetch");

        let mut leading = Leading::start(consistency).await;
        *leading.cluster.then.lock().expect("lock") = Then::CloseBefore;
        let listed = latest(&mut leading.client).await;
        leading.stop().await;
        assert_eq!(listed, (not_leader, -1), "{consistency:?} list offsets");
    }
}

/// **A Kafka produce past the tenant storage quota answers `POLICY_VIOLATION`**
/// while fetches still succeed, and once space is available produces succeed again.
#[tokio::test(flavor = "multi_thread")]
async fn a_storage_quota_refusal_returns_policy_violation_and_still_serves_fetch() {
    use felix_broker::{
        LocalShardSample, MIN_SHARD_STORAGE_BYTES, ShardAnswerInput, ShardQuotaKey,
        StorageAnswerInput, TenantAnswerInput,
    };

    let mut leading = Leading::start(ConsistencyLevel::Quorum).await;
    assert_eq!(leading.produce(None, Then::Write).await, 0);
    let tail = leading.tail().await as i64;

    let qkey = ShardQuotaKey::new("t1", "ns", "orders", false, 0);
    let shards = Arc::clone(&leading.cluster.shards);
    let set_limit = |limit: u64| {
        shards.storage_guard().apply_storage_answer(
            StorageAnswerInput {
                control_plane_term: 1,
                full: true,
                tenants: vec![TenantAnswerInput {
                    tenant_id: "t1".into(),
                    limit_bytes: Some(limit),
                    used_bytes: MIN_SHARD_STORAGE_BYTES,
                    settled: true,
                }],
                namespaces: vec![],
                shards: vec![ShardAnswerInput {
                    key: qkey.clone(),
                    incarnation: fixture::INCARNATION,
                    bytes: MIN_SHARD_STORAGE_BYTES,
                    replicas: 1,
                }],
            },
            vec![LocalShardSample {
                key: qkey.clone(),
                incarnation: Some(fixture::INCARNATION),
                counted_bytes: MIN_SHARD_STORAGE_BYTES,
                leading: true,
                replicas: 1,
            }],
            std::time::Instant::now(),
        );
    };

    // At the 1 MiB limit, Kafka produce gets POLICY_VIOLATION and writes nothing.
    set_limit(MIN_SHARD_STORAGE_BYTES);
    assert_eq!(
        leading.produce(None, Then::Write).await,
        ResponseError::PolicyViolation.code()
    );
    assert_eq!(leading.tail().await as i64, tail);

    // Fetch still serves existing records while the tenant is full.
    let (error, high_watermark, bytes) = fetch(&mut leading.client, tail - 1).await;
    assert_eq!((error, high_watermark), (0, tail));
    assert!(bytes > 0);

    // Raising the limit allows produces again.
    set_limit(2 * MIN_SHARD_STORAGE_BYTES);
    assert_eq!(leading.produce(None, Then::Write).await, 0);
    assert_eq!(leading.tail().await as i64, tail + 1);
    leading.stop().await;
}
