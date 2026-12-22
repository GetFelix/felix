//! An MQTT publish through a broker that holds no copy of the stream: it is
//! forwarded as one through a follower is.

use std::collections::VecDeque;

use felix_mqtt::{MountedTopic, Record, Refusal, WriteBatch, WriteError, Writes};
use felix_replication::peer::{PeerError, PeerRequester};
use felix_wire::internal::{ForwardPublish, ForwardPublishOk};

use super::incarnation::{NEW, OLD, Owner, Sender, recreate};
use super::*;
use crate::serving::mqtt::BrokerWrites;
use crate::shards::raft::tests as fixture;

/// The listener's writes on `sender`, forwarding over `peers`.
fn writes<P: PeerRequester + Send + Sync + 'static>(
    sender: &Sender,
    peers: &Arc<P>,
    budget: Duration,
) -> BrokerWrites<P> {
    BrokerWrites::new(
        Arc::clone(&sender.broker),
        Arc::clone(&sender.engine),
        Duration::from_secs(10),
    )
    .with_forwarding(Arc::clone(peers), budget)
}

fn batch(sender: &Sender, sequence: u64, payloads: &[&'static str]) -> WriteBatch {
    WriteBatch {
        tenant_id: TENANT.into(),
        credential: Some(felix_mqtt::Credential::new(&sender.token)),
        target: MountedTopic {
            namespace: NAMESPACE.into(),
            stream: STREAM.into(),
            shard: 0,
        },
        producer_id: 41,
        sequence,
        records: payloads
            .iter()
            .map(|payload| Record {
                payload: Bytes::from_static(payload.as_bytes()),
                headers: Bytes::new(),
            })
            .collect(),
        acknowledged: true,
    }
}

/// An owner that answers forwards from a script, then loses every answer,
/// and keeps what it was sent.
struct Scripted {
    answers: std::sync::Mutex<VecDeque<Result<InternalMessage, PeerError>>>,
    sent: std::sync::Mutex<Vec<ForwardPublish>>,
}

impl Scripted {
    fn new(answers: impl IntoIterator<Item = Result<InternalMessage, PeerError>>) -> Arc<Self> {
        Arc::new(Self {
            answers: std::sync::Mutex::new(answers.into_iter().collect()),
            sent: Default::default(),
        })
    }

    fn sent(&self) -> Vec<ForwardPublish> {
        self.sent.lock().expect("lock").clone()
    }
}

impl PeerRequester for Scripted {
    async fn request(
        &self,
        node_id: &str,
        _addr: std::net::SocketAddr,
        message: InternalMessage,
    ) -> Result<InternalMessage, PeerError> {
        let InternalMessage::ForwardPublish(publish) = message else {
            panic!("an mqtt write sent a {:?}", message.kind());
        };
        self.sent.lock().expect("lock").push(publish);
        let next = self.answers.lock().expect("lock").pop_front();
        next.unwrap_or_else(|| {
            Err(PeerError::Disconnected {
                node_id: node_id.to_string(),
            })
        })
    }
}

/// **A publish through a broker with no copy reaches the stream**, one
/// message or many, and a message sent again under its sequence is stored
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_through_a_broker_with_no_copy_is_forwarded() {
    let credentials = Credentials::new();
    let owner = Owner::new(Arc::clone(&credentials.auth)).await;
    let sender = Sender::new(owner.addr, &credentials).await;
    let writes = writes(&sender, &sender.pool, Duration::from_secs(10));

    writes.write(batch(&sender, 0, &["a"])).await.expect("one");
    writes
        .write(batch(&sender, 1, &["b", "c", "d"]))
        .await
        .expect("many");
    writes
        .write(batch(&sender, 1, &["b", "c", "d"]))
        .await
        .expect("again");
    let mut unacknowledged = batch(&sender, 4, &["e"]);
    unacknowledged.acknowledged = false;
    writes.write(unacknowledged).await.expect("qos 0");

    assert_eq!(owner.stored().await, ["a", "b", "c", "d", "e"]);
    sender.stop().await;
    owner.stop().await;
}

/// **An in-memory stream, one that does not exist and a shard past the last
/// are refused as they are on a broker with a copy**, with nothing sent.
#[tokio::test]
async fn a_stream_with_no_log_to_write_is_refused_without_a_copy() {
    let credentials = Credentials::new();
    let sender = Sender::new(([127, 0, 0, 1], 1).into(), &credentials).await;
    let memory = StreamMetadata {
        durable: false,
        incarnation: OLD,
        ..Default::default()
    };
    sender
        .broker
        .register_stream(TENANT, NAMESPACE, "ticks", memory)
        .await
        .expect("stream");
    let owner = Scripted::new([]);
    let writes = writes(&sender, &owner, Duration::from_secs(1));

    for (stream, shard) in [("ticks", 0), ("nothing", 0), (STREAM, 7)] {
        let mut refused = batch(&sender, 0, &["a"]);
        refused.target.stream = stream.into();
        refused.target.shard = shard;
        assert_eq!(
            writes.write(refused).await,
            Err(WriteError::Refused(Refusal::StreamUnavailable)),
            "{stream} shard {shard}"
        );
    }
    assert_eq!(owner.sent().len(), 0);
    sender.stop().await;
}

/// A connection without a credential has nothing for the owner to check.
#[tokio::test]
async fn an_anonymous_publish_through_a_broker_with_no_copy_is_refused() {
    let credentials = Credentials::new();
    let sender = Sender::new(([127, 0, 0, 1], 1).into(), &credentials).await;
    let owner = Scripted::new([]);
    let writes = writes(&sender, &owner, Duration::from_secs(20));

    let mut anonymous = batch(&sender, 0, &["a", "b"]);
    anonymous.credential = None;
    let started = tokio::time::Instant::now();
    assert_eq!(
        writes.write(anonymous).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert!(started.elapsed() < Duration::from_secs(5), "waited");
    assert_eq!(owner.sent().len(), 0);
    sender.stop().await;
}

/// **An owner that cannot be reached is waited out within the budget**, as a
/// follower waits for its group's next leader. The message is then written by
/// the next owner, or refused once the budget is spent: nothing was sent.
#[tokio::test]
async fn a_publish_with_no_copy_here_waits_for_an_unreachable_owner() {
    let credentials = Credentials::new();
    let sender = Sender::new(([127, 0, 0, 1], 1).into(), &credentials).await;
    let unreachable = || {
        Err(PeerError::Handshake {
            node_id: LOCAL.to_string(),
            detail: "connection refused".to_string(),
        })
    };

    let written = InternalMessage::ForwardPublishOk(ForwardPublishOk::new(0, None));
    let owner = Scripted::new([unreachable(), Ok(written)]);
    let waits = writes(&sender, &owner, Duration::from_secs(5));
    assert_eq!(waits.write(batch(&sender, 0, &["a"])).await, Ok(()));
    let sent = owner.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1], "the re-send is the same batch");

    let owner = Scripted::new(std::iter::repeat_with(unreachable).take(64));
    let spent = writes(&sender, &owner, Duration::from_secs(2));
    assert_eq!(
        spent.write(batch(&sender, 1, &["b"])).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert!(owner.sent().len() > 1, "refused at once");
    sender.stop().await;
}

/// **A forward whose answers are lost is sent again under its sequence** and
/// ends as an unknown outcome, never as a refusal.
#[tokio::test]
async fn a_lost_answer_is_sent_again_under_the_same_sequence_without_a_copy() {
    let credentials = Credentials::new();
    let sender = Sender::new(([127, 0, 0, 1], 1).into(), &credentials).await;
    let owner = Scripted::new([]);
    let writes = writes(&sender, &owner, Duration::from_millis(600));

    assert_eq!(
        writes.write(batch(&sender, 9, &["a"])).await,
        Err(WriteError::OutcomeUnknown("forward_unanswered"))
    );
    let sent = owner.sent();
    assert!(sent.len() > 1, "sent once");
    for forward in &sent {
        let producer = forward.producer.as_ref().expect("a producer");
        assert_eq!((producer.producer_id, producer.sequence), (41, 9));
        assert_eq!(forward.shard.incarnation, Some(OLD));
    }
    sender.stop().await;
}

/// **A message goes to the stream it was accepted for.** It is accepted, then
/// the stream is created again here and at the owner while its first answer is
/// lost. The next send would name the new stream, so there is none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_with_no_copy_here_does_not_reach_a_stream_created_again() {
    let credentials = Credentials::new();
    let sender = Sender::new(([127, 0, 0, 1], 1).into(), &credentials).await;
    let owner = Scripted::new([]);
    let writes = writes(&sender, &owner, Duration::from_secs(5));

    let message = batch(&sender, 0, &["stale"]);
    let publish = writes.write(message);
    let meanwhile = async {
        fixture::until("the first forward", || !owner.sent().is_empty()).await;
        recreate(&sender.broker).await;
        sender.sees(NEW).await;
    };
    let (published, ()) = tokio::join!(publish, meanwhile);
    assert_eq!(
        published,
        Err(WriteError::OutcomeUnknown("forward_unanswered"))
    );
    for forward in owner.sent() {
        assert_eq!(forward.shard.incarnation, Some(OLD), "sent to the new one");
    }
    sender.stop().await;
}

/// **An owner in a region this broker cannot forward to is refused at once.**
/// Waiting for the budget cannot make the region reachable.
#[tokio::test]
async fn a_publish_with_no_copy_here_for_an_unroutable_region_is_refused_at_once() {
    let credentials = Credentials::new();
    let sender = Sender::new(([127, 0, 0, 1], 1).into(), &credentials).await;
    let router = Arc::new(ShardRouter::new(
        "broker-b",
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let node = NodeRef {
        node_id: LOCAL.to_string(),
        advertise_addr: ([127, 0, 0, 1], 1).into(),
        region: "eu-west-1".to_string(),
        live: true,
    };
    let nodes: HashMap<String, NodeRef> = [(LOCAL.to_string(), node)].into_iter().collect();
    router.publish(RoutingTable::default(), &nodes);
    let ingress = crate::shards::routing::IngressRouter::new(router);
    ingress.set_engine_shards(
        Arc::clone(&sender.shards) as Arc<dyn crate::shards::routing::EngineShards>
    );
    let engine = StreamEngine::new(Some(Arc::new(ingress)));
    engine.set_raft(Arc::clone(&sender.shards));
    let owner = Scripted::new([]);
    let writes = BrokerWrites::new(
        Arc::clone(&sender.broker),
        Arc::new(engine),
        Duration::from_secs(1),
    )
    .with_forwarding(Arc::clone(&owner), Duration::from_secs(10));

    let started = tokio::time::Instant::now();
    assert_eq!(
        writes.write(batch(&sender, 0, &["a"])).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert!(started.elapsed() < Duration::from_secs(5), "waited");
    assert_eq!(owner.sent().len(), 0);
    sender.stop().await;
}
