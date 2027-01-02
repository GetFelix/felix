//! The write path on a single broker: what lands in the log, and what is
//! refused before anything does.

use felix_broker::{DurableStorage, StreamMetadata};
use felix_mqtt::{MountedTopic, Record};
use felix_storage::EphemeralCache;
use felix_storage::log::{FsyncMode, LogConfig};
use felix_wire::RecordHeaders;

use super::*;

mod cluster;

async fn broker(durable: bool, dir: &std::path::Path) -> Arc<Broker> {
    broker_with(durable, felix_broker::ConsistencyLevel::Leader, dir).await
}

async fn broker_with(
    durable: bool,
    consistency: felix_broker::ConsistencyLevel,
    dir: &std::path::Path,
) -> Arc<Broker> {
    let storage = DurableStorage::open(
        dir,
        LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            ..LogConfig::default()
        },
    )
    .expect("storage");
    let broker = Broker::new(EphemeralCache::new().into()).with_durable_storage(storage);
    broker.register_tenant("acme").await.expect("tenant");
    broker
        .register_namespace("acme", "ns")
        .await
        .expect("namespace");
    broker
        .register_stream(
            "acme",
            "ns",
            "plant",
            StreamMetadata {
                durable,
                consistency,
                ..StreamMetadata::default()
            },
        )
        .await
        .expect("stream");
    Arc::new(broker)
}

fn writes(broker: &Arc<Broker>) -> BrokerWrites {
    BrokerWrites::new(
        Arc::clone(broker),
        Arc::new(crate::shards::routing::StreamEngine::default()),
        Duration::from_secs(1),
    )
}

fn batch(sequence: u64, producer_id: u64, topics: &[&str]) -> WriteBatch {
    WriteBatch {
        tenant_id: "acme".into(),
        credential: Some(felix_mqtt::Credential::new("token")),
        target: MountedTopic {
            namespace: "ns".into(),
            stream: "plant".into(),
            shard: 0,
        },
        producer_id,
        sequence,
        records: topics
            .iter()
            .map(|topic| Record {
                payload: Bytes::from(format!("payload of {topic}")),
                headers: RecordHeaders {
                    key: Some(Bytes::copy_from_slice(topic.as_bytes())),
                    headers: vec![("felix.mqtt.qos".to_string(), Bytes::from_static(b"1"))],
                }
                .encode()
                .expect("headers"),
            })
            .collect(),
        acknowledged: true,
    }
}

async fn stored(broker: &Broker) -> Vec<(Bytes, Option<RecordHeaders>)> {
    broker
        .read_durable("acme", "ns", "plant", 0, 0, 1 << 20)
        .await
        .expect("read")
        .into_iter()
        .map(|record| {
            (
                record.payload,
                record
                    .headers
                    .map(|block| RecordHeaders::decode((*block).clone()).expect("block")),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_batch_is_in_the_log_with_its_key_and_headers_when_write_returns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(true, dir.path()).await;
    broker.record_headers_when(|| true);
    let writes = writes(&broker);
    let producer = writes.new_producer_id();

    writes
        .write(batch(0, producer, &["plant/a", "plant/b"]))
        .await
        .expect("first batch");
    writes
        .write(batch(1, producer, &["plant/c"]))
        .await
        .expect("second batch");

    let records = stored(&broker).await;
    assert_eq!(records.len(), 3);
    let (payload, headers) = &records[2];
    assert_eq!(payload, &Bytes::from_static(b"payload of plant/c"));
    let headers = headers.as_ref().expect("headers kept");
    assert_eq!(headers.key, Some(Bytes::from_static(b"plant/c")));
    assert_eq!(headers.headers[0].0, "felix.mqtt.qos");
}

#[tokio::test]
async fn a_batch_sent_twice_is_written_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(true, dir.path()).await;
    broker.record_headers_when(|| true);
    let writes = writes(&broker);
    let producer = writes.new_producer_id();

    for _ in 0..2 {
        writes
            .write(batch(0, producer, &["plant/a"]))
            .await
            .expect("batch");
    }
    assert_eq!(stored(&broker).await.len(), 1);
}

#[tokio::test]
async fn a_broker_that_does_not_accept_headers_writes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(true, dir.path()).await;
    let writes = writes(&broker);

    let refused = writes
        .write(batch(0, writes.new_producer_id(), &["plant/a"]))
        .await;
    assert_eq!(refused, Err(WriteError::Refused(Refusal::HeadersDisabled)));
    assert!(stored(&broker).await.is_empty());
}

#[tokio::test]
async fn a_stream_without_a_log_or_a_name_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(false, dir.path()).await;
    broker.record_headers_when(|| true);
    let writes = writes(&broker);
    let producer = writes.new_producer_id();

    let refused = writes.write(batch(0, producer, &["plant/a"])).await;
    assert_eq!(
        refused,
        Err(WriteError::Refused(Refusal::StreamUnavailable))
    );

    let mut unknown = batch(0, producer, &["plant/a"]);
    unknown.target.stream = "gone".into();
    assert_eq!(
        writes.write(unknown).await,
        Err(WriteError::Refused(Refusal::StreamUnavailable))
    );
}

#[tokio::test]
async fn a_sequence_gap_is_not_told_to_the_client() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(true, dir.path()).await;
    broker.record_headers_when(|| true);
    let writes = writes(&broker);

    // The log never saw sequence 0 of this producer, so it cannot say what
    // happened: the connection is closed and the client sends it again.
    let result = writes
        .write(batch(5, writes.new_producer_id(), &["plant/a"]))
        .await;
    assert_eq!(result, Err(WriteError::OutcomeUnknown("write_failed")));
    assert!(stored(&broker).await.is_empty());
}

/// **An MQTT message for a shard on Raft is proposed to its group** as the
/// connection's idempotent batch, with its key and headers, and a re-send
/// of it lands once.
#[tokio::test]
async fn a_message_for_a_raft_shard_lands_once_with_its_headers() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    broker.record_headers_when(|| true);
    broker.read_record_headers_when(|| true);
    broker.allow_raft_record_headers_when(|| true);
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(fixture::engine(&shards)),
        Duration::from_secs(1),
    );
    let producer = writes.new_producer_id();
    let message = |sequence, topic| {
        let mut message = batch(sequence, producer, &[topic]);
        message.tenant_id = "t1".into();
        message.target.stream = "orders".into();
        message
    };

    assert!(writes.sequence_per_record());
    writes.write(message(0, "plant/a")).await.expect("written");
    writes
        .write(message(0, "plant/a"))
        .await
        .expect("answered from the log");
    writes.write(message(1, "plant/b")).await.expect("written");

    let stored: Vec<_> = broker
        .read_durable("t1", "ns", "orders", 0, 0, 1 << 20)
        .await
        .expect("read")
        .into_iter()
        .map(|record| {
            let block = record.headers.expect("headers stored");
            RecordHeaders::decode((*block).clone()).expect("block").key
        })
        .collect();
    assert_eq!(
        stored,
        vec![
            Some(Bytes::from_static(b"plant/a")),
            Some(Bytes::from_static(b"plant/b"))
        ]
    );
    EngineShards::shutdown(&*shards).await;
}

/// **A leader with a low disk refuses an MQTT batch, of one message or
/// several**, and the client is told so rather than left with an unknown
/// outcome. The sequence stays free for the next batch.
#[tokio::test]
async fn a_low_disk_refuses_a_batch_for_a_raft_shard() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    broker.record_headers_when(|| true);
    broker.allow_raft_record_headers_when(|| true);
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(fixture::engine(&shards)),
        Duration::from_secs(1),
    );
    let producer = writes.new_producer_id();
    let message = |topics: &[&str]| {
        let mut message = batch(0, producer, topics);
        message.tenant_id = "t1".into();
        message.target.stream = "orders".into();
        message
    };
    let refusals = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&refusals);
    let guard = broker.storage_guard();
    guard.observe_refusals(move |_, _| {
        counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    });
    guard.set_disk_room(felix_broker::DiskRoom::Low);
    for topics in [&["plant/a"][..], &["plant/a", "plant/b"]] {
        let refused = writes.write(message(topics)).await;
        assert_eq!(refused, Err(WriteError::Refused(Refusal::DiskLow)));
        assert_eq!(
            refusals.swap(0, std::sync::atomic::Ordering::Relaxed),
            1,
            "{topics:?} was offered again"
        );
    }
    guard.set_disk_room(felix_broker::DiskRoom::Enough);
    writes.write(message(&["plant/c"])).await.expect("written");
    EngineShards::shutdown(&*shards).await;
}

/// **A batch of several MQTT messages for a Raft shard is written whole in
/// one proposal**, each record at its own sequence, and sent again it
/// proposes nothing. The next batch starts at the sequence after its last
/// record. A proposal per record costs a turn on the log per record, which
/// is what kept a Raft shard's MQTT throughput well under the hybrid's.
#[tokio::test]
async fn a_batch_for_a_raft_shard_takes_a_sequence_per_record() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    broker.record_headers_when(|| true);
    broker.read_record_headers_when(|| true);
    broker.allow_raft_record_headers_when(|| true);
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(fixture::engine(&shards)),
        Duration::from_secs(1),
    );
    let producer = writes.new_producer_id();
    let message = |sequence, topics: &[&str]| {
        let mut message = batch(sequence, producer, topics);
        message.tenant_id = "t1".into();
        message.target.stream = "orders".into();
        message
    };

    let proposals = || {
        let engine = shards.shard_for(&orders).expect("a member here");
        engine.proposals()
    };

    let first = ["plant/a", "plant/b", "plant/c"];
    let before = proposals();
    writes.write(message(0, &first)).await.expect("written");
    assert_eq!(proposals() - before, 1, "three records, one proposal");
    writes
        .write(message(0, &first))
        .await
        .expect("answered from the log");
    assert_eq!(proposals() - before, 1, "a re-send proposes nothing");
    writes
        .write(message(3, &["plant/d", "plant/e"]))
        .await
        .expect("written");
    assert_eq!(proposals() - before, 2);
    // Another message under a sequence the log holds is not answered as
    // written.
    assert!(matches!(
        writes.write(message(3, &["plant/x", "plant/e"])).await,
        Err(WriteError::OutcomeUnknown(_))
    ));

    let stored: Vec<_> = broker
        .read_durable("t1", "ns", "orders", 0, 0, 1 << 20)
        .await
        .expect("read")
        .into_iter()
        .map(|record| {
            let block = record.headers.expect("headers stored");
            RecordHeaders::decode((*block).clone()).expect("block").key
        })
        .collect();
    let topics: Vec<_> = ["plant/a", "plant/b", "plant/c", "plant/d", "plant/e"]
        .into_iter()
        .map(|topic| Some(Bytes::from_static(topic.as_bytes())))
        .collect();
    assert_eq!(stored, topics);
    EngineShards::shutdown(&*shards).await;
}

/// **A batch the Raft group refuses once it has it is answered record by
/// record**: the group finds a record over its limit only at the producer's
/// turn. The records before it are written, it is refused as too large, and
/// nothing after it is. The listener's own limit keeps such a record out.
#[tokio::test]
async fn a_batch_refused_after_it_was_handed_over_writes_what_fits() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    broker.record_headers_when(|| true);
    broker.read_record_headers_when(|| true);
    broker.allow_raft_record_headers_when(|| true);
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(fixture::engine(&shards)),
        Duration::from_secs(1),
    );
    let producer = writes.new_producer_id();
    let sized = |sequence, topics: &[&str], large: Option<usize>| {
        let mut message = batch(sequence, producer, topics);
        message.tenant_id = "t1".into();
        message.target.stream = "orders".into();
        if let Some(at) = large {
            let over = writes.max_record_bytes() + 1024;
            message.records[at].payload = Bytes::from(vec![7; over]);
        }
        message
    };
    let topics = ["plant/a", "plant/b", "plant/c"];
    assert_eq!(
        writes.write(sized(0, &topics, Some(1))).await,
        Err(WriteError::Partly {
            written: 1,
            rest: Unwritten::Refused(Refusal::TooLarge),
        })
    );
    // One alone, and again under the same sequence, as a client that
    // reconnects sends it.
    for _ in 0..2 {
        assert_eq!(
            writes.write(sized(1, &["plant/b"], Some(0))).await,
            Err(WriteError::Refused(Refusal::TooLarge))
        );
    }
    writes
        .write(sized(1, &["plant/d"], None))
        .await
        .expect("the refusals took no sequence");

    let stored: Vec<_> = broker
        .read_durable("t1", "ns", "orders", 0, 0, 1 << 20)
        .await
        .expect("read")
        .into_iter()
        .map(|record| record.payload)
        .collect();
    assert_eq!(stored, ["payload of plant/a", "payload of plant/d"]);
    EngineShards::shutdown(&*shards).await;
}

/// Forwards nothing: a test whose writes all stay on this broker.
struct NoPeers;

impl felix_replication::peer::PeerRequester for NoPeers {
    async fn request(
        &self,
        node_id: &str,
        _addr: std::net::SocketAddr,
        _message: felix_wire::internal::InternalMessage,
    ) -> Result<felix_wire::internal::InternalMessage, felix_replication::peer::pool::PeerError>
    {
        panic!("forwarded to {node_id}");
    }
}

/// **An MQTT message for a Raft shard between leaders waits for the next
/// one** within the forward budget, as the hybrid's dispatch waits for a
/// shard that is not ready, rather than being refused `not_owner`. Written
/// as the group opens, before it has elected anyone.
#[tokio::test]
async fn a_message_for_a_raft_shard_between_leaders_waits_for_the_next() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    broker.record_headers_when(|| true);
    broker.allow_raft_record_headers_when(|| true);
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(fixture::engine(&shards)),
        Duration::from_secs(1),
    )
    .with_forwarding(Arc::new(NoPeers), Duration::from_secs(10));
    let mut message = batch(0, writes.new_producer_id(), &["plant/a"]);
    message.tenant_id = "t1".into();
    message.target.stream = "orders".into();

    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    shards
        .take(&mut fixture::assignments([assigned.clone()]))
        .await;
    let assigned = fixture::stored(assigned, &[&shards]);
    shards.take(&mut fixture::assignments([assigned])).await;
    let led_at_once = shards.leading(&orders).is_some();
    let written = writes.write(message).await;

    assert!(
        !led_at_once,
        "the group led before the write: nothing to wait out"
    );
    assert_eq!(written, Ok(()));
    EngineShards::shutdown(&*shards).await;
}

/// A record that fails after the ones before it were written is reported
/// with that count, so the client is answered for them; the first record's
/// failure is the batch's.
#[test]
fn a_failure_partway_names_the_records_written() {
    use felix_mqtt::Unwritten;

    let refused = WriteError::Refused(Refusal::NotOwner);
    assert_eq!(super::partly(0, refused), refused);
    assert_eq!(
        super::partly(2, refused),
        WriteError::Partly {
            written: 2,
            rest: Unwritten::Refused(Refusal::NotOwner)
        }
    );
    assert_eq!(
        super::partly(1, WriteError::OutcomeUnknown("quorum_timeout")),
        WriteError::Partly {
            written: 1,
            rest: Unwritten::OutcomeUnknown("quorum_timeout")
        }
    );
}

fn catalog_of(brokers: &[&str]) -> crate::cluster::node_catalog::NodeCatalog {
    crate::cluster::node_catalog::NodeCatalog {
        nodes: brokers
            .iter()
            .map(|id| {
                let node = felix_router::NodeRef {
                    node_id: id.to_string(),
                    advertise_addr: "127.0.0.1:5000".parse().unwrap(),
                    region: "local".into(),
                    live: true,
                };
                (id.to_string(), node)
            })
            .collect(),
        ..Default::default()
    }
}

/// A connection needs a credential to forward only where a publish can be
/// forwarded: this broker forwards and the catalog lists another broker. A
/// cluster that grows is seen at the next `CONNECT`.
#[tokio::test]
async fn a_publish_may_be_forwarded_only_on_a_cluster_of_more_than_one_broker() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(false, dir.path()).await;
    let endpoints = Arc::new(ClientEndpoints::new());

    assert!(!writes(&broker).may_forward(), "a broker outside a cluster");
    let writes = writes(&broker)
        .with_cluster(Arc::clone(&endpoints))
        .with_forwarding(Arc::new(NoPeers), Duration::from_secs(1));
    assert!(
        writes.may_forward(),
        "before the catalog is read the size is unknown"
    );

    endpoints.refresh(&catalog_of(&["broker-a"]));
    assert!(!writes.may_forward(), "a cluster of one broker");

    endpoints.refresh(&catalog_of(&["broker-a", "broker-b"]));
    assert!(writes.may_forward(), "a cluster that grew to two brokers");

    let unforwarding = super::BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(crate::shards::routing::StreamEngine::default()),
        Duration::from_secs(1),
    )
    .with_cluster(endpoints);
    assert!(
        !unforwarding.may_forward(),
        "a broker that does not forward refuses no one for it"
    );
}

/// A dead stale registration is not a second broker: a lone broker keeps
/// accepting credential-less clients.
#[tokio::test]
async fn a_dead_node_does_not_make_a_lone_broker_a_cluster() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(false, dir.path()).await;
    let endpoints = Arc::new(ClientEndpoints::new());
    let writes = writes(&broker)
        .with_cluster(Arc::clone(&endpoints))
        .with_forwarding(Arc::new(NoPeers), Duration::from_secs(1));

    let mut catalog = catalog_of(&["broker-a", "broker-b"]);
    catalog.nodes.get_mut("broker-b").unwrap().live = false;
    endpoints.refresh(&catalog);
    assert!(!writes.may_forward());

    catalog.nodes.get_mut("broker-b").unwrap().live = true;
    endpoints.refresh(&catalog);
    assert!(writes.may_forward());
}

/// **What a failed Raft write says about the batch.** Only one that cannot
/// have reached the log is refused or waited out. A lost leadership is sent
/// again under its sequence, and a timeout is reported as unknown.
#[test]
fn a_raft_failure_is_refused_only_when_nothing_was_written() {
    use crate::shards::write::NotLeading;

    let (what, detail) = ("batch", "a newer leader");
    let timeout = Duration::from_secs(1);
    for (failed, sent) in [
        (NotLeading { term: 2 }.into(), Sent::Leaderless),
        (
            BrokerError::ProposalsStalled { waited: timeout }.into(),
            Sent::Unknown("write_failed"),
        ),
        (
            CommitError::TimedOut { what, timeout }.into(),
            Sent::Unknown("quorum_timeout"),
        ),
        (
            CommitError::LeadershipLost { what, detail }.into(),
            Sent::Unanswered("leadership_lost"),
        ),
        (
            CommitError::NotAppended { what, detail }.into(),
            Sent::Leaderless,
        ),
        (
            CommitError::TooLarge { bytes: 3, max: 2 }.into(),
            Sent::Refused(Refusal::TooLarge),
        ),
        (
            BrokerError::StorageRefused {
                limit: StorageLimit::Tenant,
            }
            .into(),
            Sent::Refused(Refusal::StorageQuota),
        ),
        (
            BrokerError::StorageRefused {
                limit: StorageLimit::Namespace,
            }
            .into(),
            Sent::Refused(Refusal::StorageQuota),
        ),
        (
            BrokerError::StorageRefused {
                limit: StorageLimit::Disk,
            }
            .into(),
            Sent::Refused(Refusal::DiskLow),
        ),
    ] {
        let failed: WriteFailure = failed;
        let named = format!("{failed:?}");
        assert_eq!(raft_failure(failed), sent, "{named}");
    }
}

/// **A tenant storage quota refuses MQTT writes on a Raft shard with
/// `Refusal::StorageQuota`**, does not retry them, and accepts writes once
/// room returns.
#[tokio::test]
async fn a_storage_quota_refuses_mqtt_raft_writes_once_and_resumes_when_room_returns() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;
    use felix_broker::{
        LocalShardSample, MIN_SHARD_STORAGE_BYTES, ShardAnswerInput, ShardQuotaKey,
        StorageAnswerInput, TenantAnswerInput,
    };

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    broker.record_headers_when(|| true);
    broker.read_record_headers_when(|| true);
    broker.allow_raft_record_headers_when(|| true);
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(fixture::engine(&shards)),
        Duration::from_secs(1),
    );
    let producer = writes.new_producer_id();
    let message = |seq, topics: &[&str]| {
        let mut message = batch(seq, producer, topics);
        message.tenant_id = "t1".into();
        message.target.stream = "orders".into();
        message
    };

    let qkey = ShardQuotaKey::new("t1", "ns", "orders", false, 0);
    let guard = broker.storage_guard();
    let set_limit = |limit: u64| {
        guard.apply_storage_answer(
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

    set_limit(MIN_SHARD_STORAGE_BYTES);
    let refused = writes.write(message(0, &["plant/a"])).await;
    assert_eq!(refused, Err(WriteError::Refused(Refusal::StorageQuota)));

    set_limit(2 * MIN_SHARD_STORAGE_BYTES);
    writes
        .write(message(0, &["plant/b"]))
        .await
        .expect("refused sequence remains usable once room returns");
    EngineShards::shutdown(&*shards).await;
}
