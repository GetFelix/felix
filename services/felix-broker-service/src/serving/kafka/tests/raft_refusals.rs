//! The error code a Kafka producer gets when its shard's Raft group closes
//! around the write, or cannot take the batch at all.

use bytes::{Bytes, BytesMut};
use felix_broker::ConsistencyLevel;
use felix_storage::log::FsyncMode;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{ProduceRequest, ProduceResponse, RequestHeader, TopicName};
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

const PRODUCE_VERSION: i16 = 9;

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

/// Produce `records` to `ns.orders` partition 0 with `acks=all` and return
/// the partition's error code.
async fn produce(socket: &mut TcpStream, records: Bytes) -> i16 {
    let partition = PartitionProduceData::default().with_records(Some(records));
    let topic = TopicProduceData::default()
        .with_name(TopicName(StrBytes::from_static_str("ns.orders")))
        .with_partition_data(vec![partition]);
    let request = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5_000)
        .with_topic_data(vec![topic]);
    let header = RequestHeader::default()
        .with_request_api_key(ProduceRequest::KEY)
        .with_request_api_version(PRODUCE_VERSION);
    let mut body = BytesMut::new();
    header
        .encode(&mut body, ProduceRequest::header_version(PRODUCE_VERSION))
        .expect("header");
    request.encode(&mut body, PRODUCE_VERSION).expect("request");
    socket
        .write_all(&(body.len() as i32).to_be_bytes())
        .await
        .expect("size");
    socket.write_all(&body).await.expect("body");

    let size = socket.read_i32().await.expect("answered");
    let mut answer = vec![0u8; size as usize];
    socket.read_exact(&mut answer).await.expect("answer");
    // The correlation id and an empty set of tagged fields.
    let mut answer = Bytes::from(answer).slice(5..);
    let response = ProduceResponse::decode(&mut answer, PRODUCE_VERSION).expect("response");
    response.responses[0].partition_responses[0].error_code
}

/// What happens to a produce once it is admitted.
#[derive(Clone)]
enum Then {
    /// It is written as it came.
    Write,
    /// The shard's group closes before the write. Its stream is still open.
    CloseBefore,
    /// The group closes once the write is answered, before the listener asks
    /// whether it has what `acks=all` promises.
    CloseAfter,
    /// These records are written instead. A request that carries as many
    /// would take several hundred megabytes to build and decode.
    WriteInstead(Vec<Bytes>),
}

/// The broker's own [`Cluster`], with [`Then`] in the middle of a produce.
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

    fn placement(&self, shard: &ShardRef<'_>) -> Placement {
        self.cluster.placement(shard)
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

/// A cluster member leading the `Quorum` stream `orders`, and a Kafka client
/// connected to it.
struct Leading {
    _root: tempfile::TempDir,
    cluster: Arc<Interrupted>,
    handle: StreamHandle,
    client: TcpStream,
    shutdown: CancellationToken,
    serving: tokio::task::JoinHandle<()>,
}

impl Leading {
    async fn start() -> Self {
        let root = tempfile::tempdir().expect("tempdir");
        let broker = fixture::broker_at(
            root.path(),
            1,
            fixture::INCARNATION,
            ConsistencyLevel::Quorum,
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
        let mut leading = Leading::start().await;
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
    let mut leading = Leading::start().await;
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
    let mut leading = Leading::start().await;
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
