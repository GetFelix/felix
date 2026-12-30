//! The write path in a cluster: the refusals when nobody here may write, and
//! forwarding to the owner, against an owner that answers from a script.

use felix_common::random::HashMap;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Mutex;

use felix_replication::peer::pool::PeerError;
use felix_router::{NodeRef, RegionRouter, ShardRouter};
use felix_wire::internal::{
    ForwardPublish, ForwardPublishError, ForwardPublishOk, InternalMessage, Kind,
};

use super::*;
use crate::shards::routing::{IngressRouter, routing_table_from};
use crate::shards::watch::ShardAssignment;

const LOCAL: &str = "broker-a";
const OWNER: &str = "broker-b";
const GENERATION: u64 = 3;

fn shard() -> ShardKey {
    ShardKey {
        tenant_id: "acme".to_string(),
        namespace: "ns".to_string(),
        stream: "plant".to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    }
}

/// This broker's view: `leader` leads the shard with one follower.
fn ingress(leader: &str) -> Arc<IngressRouter> {
    let router = Arc::new(ShardRouter::new(
        LOCAL,
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let ingress = Arc::new(IngressRouter::new(router));
    show(&ingress, leader, GENERATION);
    ingress
}

/// Publish a view in which `leader` leads the shard at `generation`.
fn show(ingress: &IngressRouter, leader: &str, generation: u64) {
    show_at(ingress, leader, generation, 0);
}

/// [`show`], for `incarnation` of the stream.
fn show_at(ingress: &IngressRouter, leader: &str, generation: u64, incarnation: u64) {
    let nodes: HashMap<String, NodeRef> = [(LOCAL, 7001), (OWNER, 7002), ("broker-c", 7003)]
        .into_iter()
        .map(|(id, port)| {
            (
                id.to_string(),
                NodeRef {
                    node_id: id.to_string(),
                    advertise_addr: SocketAddr::from(([10, 0, 0, 4], port)),
                    region: "us-west-2".to_string(),
                    live: true,
                },
            )
        })
        .collect();
    let follower = if leader == LOCAL { OWNER } else { LOCAL };
    let assignments: HashMap<ShardKey, ShardAssignment> = [(
        shard(),
        ShardAssignment {
            key: shard(),
            leader: leader.to_string(),
            replicas: vec![follower.to_string()],
            generation,
            state: "active".to_string(),
            successor: None,
            routing: Default::default(),
            incarnation,
            fence_storage_ids: Default::default(),
            member_storage_ids: Default::default(),
            pending_set: None,
            previous_generation: None,
            readmitted: Default::default(),
            target: None,
            targets_withheld: false,
            raft_formed: None,
            raft_voters: None,
            raft_bases: None,
            raft_seed: None,
            raft_floor: None,
            move_reason: None,
            placed: None,
        },
    )]
    .into_iter()
    .collect();
    ingress.publish(routing_table_from(&assignments, &nodes), &nodes);
}

/// An owner that answers forwards from a script and keeps what it was sent.
struct ScriptedOwner {
    answers: Mutex<VecDeque<Result<InternalMessage, PeerError>>>,
    sent: Mutex<Vec<(Kind, ForwardPublish)>>,
}

impl ScriptedOwner {
    fn new(answers: impl IntoIterator<Item = Result<InternalMessage, PeerError>>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers.into_iter().collect()),
            sent: Mutex::new(Vec::new()),
        })
    }

    fn sent(&self) -> Vec<(Kind, ForwardPublish)> {
        self.sent.lock().expect("lock").clone()
    }
}

impl PeerRequester for ScriptedOwner {
    async fn request(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
        message: InternalMessage,
    ) -> Result<InternalMessage, PeerError> {
        let kind = message.kind();
        let InternalMessage::ForwardPublish(publish) = message else {
            panic!("an mqtt write sent a {kind:?}");
        };
        self.sent.lock().expect("lock").push((kind, publish));
        self.answers
            .lock()
            .expect("lock")
            .pop_front()
            .expect("the script ran out")
    }
}

fn ok() -> Result<InternalMessage, PeerError> {
    Ok(InternalMessage::ForwardPublishOk(ForwardPublishOk::new(
        0,
        Some((4, 4)),
    )))
}

fn refused(code: ErrorCode) -> Result<InternalMessage, PeerError> {
    Ok(InternalMessage::ForwardPublishError(ForwardPublishError {
        correlation_id: 0,
        code,
        detail: "no".to_string(),
    }))
}

fn lost() -> Result<InternalMessage, PeerError> {
    Err(PeerError::Disconnected {
        node_id: OWNER.to_string(),
    })
}

async fn forwarding(
    owner: &Arc<ScriptedOwner>,
    budget: Duration,
) -> (BrokerWrites<ScriptedOwner>, Arc<Broker>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(true, dir.path()).await;
    broker.record_headers_when(|| true);
    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(crate::shards::routing::StreamEngine::new(Some(ingress(
            OWNER,
        )))),
        Duration::from_secs(1),
    )
    .with_forwarding(Arc::clone(owner), budget);
    (writes, broker, dir)
}

/// A batch for a shard another broker owns goes to it as a sequenced forward
/// carrying the connection's producer id, sequence, token and the records'
/// header blocks, and nothing is written here.
#[tokio::test]
async fn a_batch_for_another_owner_is_forwarded_under_its_sequence() {
    let owner = ScriptedOwner::new([ok()]);
    let (writes, broker, _dir) = forwarding(&owner, Duration::from_secs(2)).await;

    writes
        .write(batch(6, 41, &["plant/a", "plant/b"]))
        .await
        .expect("forwarded");

    let sent = owner.sent();
    assert_eq!(sent.len(), 1);
    let (kind, publish) = &sent[0];
    assert_eq!(*kind, Kind::SequencedForwardPublish);
    assert_eq!(
        publish.producer,
        Some(ForwardProducer {
            producer_id: 41,
            sequence: 6,
            per_record: false,
        })
    );
    assert_eq!(publish.credential, "token");
    assert_eq!(publish.shard.generation, GENERATION);
    assert_eq!(publish.payloads.len(), 2);
    assert!(
        publish
            .headers
            .as_ref()
            .is_some_and(|blocks| blocks.iter().all(Option::is_some))
    );
    assert!(stored(&broker).await.is_empty());
}

/// **A forward whose answer was lost is sent again under the same sequence**,
/// and the client is answered from the second send. The owner answers a
/// batch it already holds with its offsets, so this cannot write it twice.
#[tokio::test]
async fn a_forward_whose_answer_was_lost_is_sent_again_under_the_same_sequence() {
    let owner = ScriptedOwner::new([lost(), ok()]);
    let (writes, _broker, _dir) = forwarding(&owner, Duration::from_secs(2)).await;

    writes
        .write(batch(2, 41, &["plant/a"]))
        .await
        .expect("answered by the re-send");

    let sent = owner.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].1, sent[1].1, "the re-send is the same batch");
}

/// Once an answer was lost, a later refusal says nothing about the first
/// send, so the client is not told the message was refused. An owner that is
/// moving is tried again; any other refusal ends the write there.
#[tokio::test]
async fn a_refusal_after_a_lost_answer_is_an_unknown_outcome() {
    let owner = ScriptedOwner::new([lost(), refused(ErrorCode::Unauthorized)]);
    let (writes, _broker, _dir) = forwarding(&owner, Duration::from_millis(400)).await;
    let result = writes.write(batch(0, 41, &["plant/a"])).await;
    assert_eq!(
        result,
        Err(WriteError::OutcomeUnknown("forward_unanswered"))
    );
    assert_eq!(owner.sent().len(), 2);

    let moving = Err(PeerError::Unsupported {
        node_id: OWNER.to_string(),
        kind: Kind::SequencedForwardPublish,
    });
    let owner = ScriptedOwner::new([lost(), moving, ok()]);
    let (writes, _broker, _dir) = forwarding(&owner, Duration::from_secs(2)).await;
    writes
        .write(batch(0, 41, &["plant/a"]))
        .await
        .expect("answered once an owner took it");
    assert_eq!(owner.sent().len(), 3);
}

/// Sends again stop at the budget, and the outcome stays unknown.
#[tokio::test]
async fn re_sends_stop_at_the_budget() {
    let owner = ScriptedOwner::new(std::iter::repeat_with(lost).take(64));
    let (writes, _broker, _dir) = forwarding(&owner, Duration::from_millis(300)).await;

    let started = Instant::now();
    let result = writes.write(batch(0, 41, &["plant/a"])).await;
    assert_eq!(
        result,
        Err(WriteError::OutcomeUnknown("forward_unanswered"))
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(owner.sent().len() > 1);
}

/// The owner's own answers: a failed write is unknown and not sent again, a
/// refused token is `not_authorized`, and an owner that cannot take the
/// sequenced kind is `not_owner`.
#[tokio::test]
async fn the_owners_refusals_reach_the_client() {
    for (answer, expected, sends) in [
        (
            refused(ErrorCode::StorageFailed),
            WriteError::OutcomeUnknown("write_failed"),
            1,
        ),
        (
            refused(ErrorCode::Unauthorized),
            WriteError::Refused(Refusal::NotAuthorized),
            1,
        ),
        (
            refused(ErrorCode::TooLarge),
            WriteError::Refused(Refusal::TooLarge),
            1,
        ),
        (
            Err(PeerError::Unsupported {
                node_id: OWNER.to_string(),
                kind: Kind::SequencedForwardPublish,
            }),
            WriteError::Refused(Refusal::NotOwner),
            1,
        ),
        (
            refused(ErrorCode::StorageQuota),
            WriteError::Refused(Refusal::StorageQuota),
            1,
        ),
        (
            refused(ErrorCode::DiskLow),
            WriteError::Refused(Refusal::DiskLow),
            1,
        ),
    ] {
        let owner = ScriptedOwner::new([answer]);
        let (writes, _broker, _dir) = forwarding(&owner, Duration::from_secs(2)).await;
        let result = writes.write(batch(0, 41, &["plant/a"])).await;
        assert_eq!(result, Err(expected));
        assert_eq!(owner.sent().len(), sends);
    }
}

/// **A refusal for lack of storage ends the write**, also for a batch whose
/// records are otherwise sent again one by one. One that follows a lost
/// answer says nothing about the send that was lost.
#[tokio::test]
async fn a_storage_refusal_of_a_whole_batch_is_not_sent_again_by_record() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let quota = || refused(ErrorCode::StorageQuota);
    for (answers, expected, sends) in [
        (vec![quota()], WriteError::Refused(Refusal::StorageQuota), 1),
        (
            vec![lost(), quota()],
            WriteError::OutcomeUnknown("forward_unanswered"),
            2,
        ),
    ] {
        let owner = ScriptedOwner::new(answers);
        let (writes, broker, _dir) = forwarding(&owner, Duration::from_secs(10)).await;
        let shards = fixture::shards(&broker);
        writes.engine().set_raft(Arc::clone(&shards));
        let result = writes.write(batch(0, 41, &["plant/a", "plant/b"])).await;
        assert_eq!(result, Err(expected));
        assert_eq!(owner.sent().len(), sends);
        EngineShards::shutdown(&*shards).await;
    }
}

/// Nothing to forward with: an anonymous connection has no token for the
/// owner to check, and a broker without peers has nobody to send to.
#[tokio::test]
async fn a_batch_that_cannot_be_forwarded_is_refused_as_not_owner() {
    let owner = ScriptedOwner::new([]);
    let (writes, _broker, _dir) = forwarding(&owner, Duration::from_secs(2)).await;
    let mut anonymous = batch(0, 41, &["plant/a"]);
    anonymous.credential = None;
    assert_eq!(
        writes.write(anonymous).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert!(owner.sent().is_empty());

    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(true, dir.path()).await;
    broker.record_headers_when(|| true);
    let alone = BrokerWrites::new(
        broker,
        Arc::new(crate::shards::routing::StreamEngine::new(Some(ingress(
            OWNER,
        )))),
        Duration::from_secs(1),
    );
    assert_eq!(
        alone.write(batch(0, 41, &["plant/a"])).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
}

/// **A refusal that waiting cannot change is answered at once on a broker
/// that runs Raft.** Only a Raft group here without a leader is waited out;
/// an anonymous forward or an owner's refusal of a shard on the default
/// engine is not.
#[tokio::test]
async fn a_lasting_refusal_is_answered_at_once_on_a_broker_that_runs_raft() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let owner = ScriptedOwner::new([Err(PeerError::Unsupported {
        node_id: OWNER.to_string(),
        kind: Kind::SequencedForwardPublish,
    })]);
    let (writes, broker, _dir) = forwarding(&owner, Duration::from_secs(10)).await;
    let shards = fixture::shards(&broker);
    writes.engine().set_raft(Arc::clone(&shards));
    assert!(writes.engine().runs_raft());

    let mut anonymous = batch(0, 41, &["plant/a"]);
    anonymous.credential = None;
    let started = Instant::now();
    assert_eq!(
        writes.write(anonymous).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert_eq!(
        writes.write(batch(1, 41, &["plant/a"])).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "waited {:?} on a refusal that cannot change",
        started.elapsed()
    );
    assert_eq!(owner.sent().len(), 1);
    EngineShards::shutdown(&*shards).await;
}

/// **A message a Raft follower cannot get to its leader waits for the next
/// one.** A follower still names a leader that has just died: the forward
/// fails before anything is sent, and the batch is sent again within the
/// budget instead of being refused `not_owner`, as a group here with no
/// leader is waited out. Once the budget is spent it is still a refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raft_followers_message_for_an_unreachable_leader_waits_for_the_next() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let (_net, members, leader) = fixture::trio().await;
    let orders = fixture::key("orders", 0);
    let follower = &members[(leader + 1) % 3];
    fixture::until("the follower knows its leader", || {
        matches!(
            EngineShards::dispatch(&*follower.shards, &orders, &fixture::node_of),
            Some(Dispatch::Forward { .. })
        )
    })
    .await;
    follower.broker.record_headers_when(|| true);
    let unreachable = || {
        Err(PeerError::Handshake {
            node_id: members[leader].name.to_string(),
            detail: "connection refused".to_string(),
        })
    };
    let writes_via = |owner: &Arc<ScriptedOwner>, budget| {
        let engine =
            crate::shards::routing::StreamEngine::new(Some(fixture::ingress(&follower.shards)));
        engine.set_raft(Arc::clone(&follower.shards));
        BrokerWrites::new(
            Arc::clone(&follower.broker),
            Arc::new(engine),
            Duration::from_secs(1),
        )
        .with_forwarding(Arc::clone(owner), budget)
    };
    let message = |sequence| {
        let mut message = batch(sequence, 41, &["plant/a"]);
        message.tenant_id = "t1".into();
        message.target.stream = "orders".into();
        message
    };

    let owner = ScriptedOwner::new([unreachable(), ok()]);
    let writes = writes_via(&owner, Duration::from_secs(5));
    assert_eq!(writes.write(message(0)).await, Ok(()));
    let sent = owner.sent();
    assert_eq!(sent.len(), 2, "sent again once the leader could be reached");
    assert_eq!(sent[0].1, sent[1].1, "the re-send is the same batch");

    let owner = ScriptedOwner::new(std::iter::repeat_with(unreachable).take(64));
    let writes = writes_via(&owner, Duration::from_millis(300));
    let started = Instant::now();
    assert_eq!(
        writes.write(message(1)).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(
        owner.sent().len() > 1,
        "waited for a leader before refusing"
    );
    fixture::stop(&members).await;
}

/// **A follower whose leader is in a region it cannot forward to refuses the
/// message at once.** Waiting for the budget cannot make the region
/// reachable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raft_followers_message_for_an_unroutable_region_is_refused_at_once() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let (_net, members, leader) = fixture::trio().await;
    let orders = fixture::key("orders", 0);
    let follower = &members[(leader + 1) % 3];
    fixture::until("the follower knows its leader", || {
        matches!(
            EngineShards::dispatch(&*follower.shards, &orders, &fixture::node_of),
            Some(Dispatch::Forward { .. })
        )
    })
    .await;
    follower.broker.record_headers_when(|| true);
    let (router, ingress) = fixture::routes(&follower.shards);
    let nodes: HashMap<String, NodeRef> = members
        .iter()
        .map(|member| {
            let node = NodeRef {
                node_id: member.name.to_string(),
                advertise_addr: fixture::addr_of(member.name).expect("addr"),
                region: "eu-west-1".to_string(),
                live: true,
            };
            (member.name.to_string(), node)
        })
        .collect();
    router.publish(felix_router::RoutingTable::default(), &nodes);
    let engine = crate::shards::routing::StreamEngine::new(Some(ingress));
    engine.set_raft(Arc::clone(&follower.shards));
    let owner = ScriptedOwner::new([]);
    let writes = BrokerWrites::new(
        Arc::clone(&follower.broker),
        Arc::new(engine),
        Duration::from_secs(1),
    )
    .with_forwarding(Arc::clone(&owner), Duration::from_secs(10));
    let mut message = batch(0, 41, &["plant/a"]);
    message.tenant_id = "t1".into();
    message.target.stream = "orders".into();

    let started = Instant::now();
    assert_eq!(
        writes.write(message).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert!(started.elapsed() < Duration::from_secs(5), "waited");
    assert_eq!(owner.sent().len(), 0);
    fixture::stop(&members).await;
}

/// A shard this broker is named for but has not opened is not written here.
#[tokio::test]
async fn a_shard_not_open_here_is_refused_as_not_owner() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(true, dir.path()).await;
    broker.record_headers_when(|| true);
    let ingress = ingress(LOCAL);
    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(crate::shards::routing::StreamEngine::new(Some(ingress))),
        Duration::from_secs(1),
    );

    assert_eq!(
        writes.write(batch(0, 41, &["plant/a"])).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert!(stored(&broker).await.is_empty());
}

/// An owner deposed while it waited for the majority says so, and the batch
/// is sent again like one whose answer was lost.
#[tokio::test]
async fn a_forward_whose_owner_was_deposed_is_sent_again() {
    let owner = ScriptedOwner::new([refused(ErrorCode::LeadershipLost), ok()]);
    let (writes, _broker, _dir) = forwarding(&owner, Duration::from_secs(2)).await;

    writes
        .write(batch(0, 41, &["plant/a"]))
        .await
        .expect("answered by the re-send");
    let sent = owner.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].1, sent[1].1);
}

/// **A batch for an in-memory shard this broker leads goes through the
/// shard's memory group**, so with Raft set and no group here nothing is
/// written and the batch is refused. `write` itself refuses a stream without
/// a log, so the batch is handed to the local write step directly.
#[tokio::test]
async fn a_batch_for_an_in_memory_shard_without_a_group_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(false, dir.path()).await;
    broker.record_headers_when(|| true);
    let engine = Arc::new(crate::shards::routing::StreamEngine::new(Some(ingress(
        LOCAL,
    ))));
    let _runtime = crate::test_support::memory_groups::set_raft_without_groups(&engine, &broker);
    let writes = BrokerWrites::new(Arc::clone(&broker), engine, Duration::from_secs(1));
    let handle = broker
        .resolve_stream_handle("acme", "ns", "plant", 0)
        .await
        .expect("handle");
    assert!(!handle.is_durable());
    let stream = super::super::Pinned { incarnation: 0 };

    let result = writes
        .write_batch(&batch(0, 41, &["plant/a"]), &shard(), stream, None, None)
        .await;
    assert_eq!(result, Err(WriteError::Refused(Refusal::NotOwner)));
}

/// A forwarding broker that registered the stream at incarnation 5 and
/// routes it to `owner` at `routed`.
async fn forwarding_at(
    owner: &Arc<ScriptedOwner>,
    routed: u64,
    budget: Duration,
) -> (
    BrokerWrites<ScriptedOwner>,
    Arc<Broker>,
    Arc<IngressRouter>,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = broker(true, dir.path()).await;
    broker.record_headers_when(|| true);
    recreate(&broker, 0, 5).await;
    let ingress = ingress(OWNER);
    show_at(&ingress, OWNER, GENERATION, routed);
    let engine = crate::shards::routing::StreamEngine::new(Some(Arc::clone(&ingress)));
    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::new(engine),
        Duration::from_secs(1),
    )
    .with_forwarding(Arc::clone(owner), budget);
    (writes, broker, ingress, dir)
}

/// Delete the stream, at incarnation `from`, and create it again at `to`.
async fn recreate(broker: &Broker, from: u64, to: u64) {
    let removed = broker
        .remove_stream_from_catalog("acme", "ns", "plant", Some(from))
        .await;
    assert!(removed.expect("delete"));
    let metadata = StreamMetadata {
        durable: true,
        incarnation: to,
        ..StreamMetadata::default()
    };
    broker
        .register_stream("acme", "ns", "plant", metadata)
        .await
        .expect("stream");
}

/// **A message whose answer was lost is never sent again under the
/// incarnation of a stream created since.** The route is resolved again for
/// each send, so the message keeps the stream it was first resolved to.
#[tokio::test]
async fn a_re_send_does_not_follow_the_route_to_a_stream_created_again() {
    let owner = ScriptedOwner::new(std::iter::repeat_with(lost).take(64));
    let (writes, broker, ingress, _dir) = forwarding_at(&owner, 5, Duration::from_secs(5)).await;

    let write = writes.write(batch(2, 41, &["plant/a"]));
    let meanwhile = async {
        while owner.sent().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        recreate(&broker, 5, 6).await;
        show_at(&ingress, OWNER, GENERATION, 6);
    };
    let (result, ()) = tokio::join!(write, meanwhile);

    // The first send may have been written, so the client is not told that
    // it was refused.
    assert_eq!(
        result,
        Err(WriteError::OutcomeUnknown("forward_unanswered"))
    );
    let named: Vec<_> = owner
        .sent()
        .iter()
        .map(|(_, publish)| publish.shard.incarnation)
        .collect();
    assert!(named.iter().all(|named| *named == Some(5)), "{named:?}");
}

/// **A route for another incarnation than the one registered here is not
/// sent on**: the message waits for the two to agree and is refused as not
/// written if they do not.
#[tokio::test]
async fn a_route_for_another_incarnation_is_waited_out() {
    let owner = ScriptedOwner::new([ok()]);
    let (writes, _broker, ingress, _dir) =
        forwarding_at(&owner, 6, Duration::from_millis(300)).await;
    assert_eq!(
        writes.write(batch(0, 41, &["plant/a"])).await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    assert!(owner.sent().is_empty());

    show_at(&ingress, OWNER, GENERATION, 5);
    writes
        .write(batch(0, 41, &["plant/a"]))
        .await
        .expect("written once the routes agree");
}

/// **An owner's `StaleRoute` is not final**: nothing was written, and the
/// message is sent again once a view has caught up.
#[tokio::test]
async fn a_stale_route_is_sent_again() {
    let stale = || std::iter::repeat_with(|| refused(ErrorCode::StaleRoute)).take(4);
    let owner = ScriptedOwner::new(stale().chain([ok()]));
    let (writes, _broker, _ingress, _dir) = forwarding_at(&owner, 5, Duration::from_secs(5)).await;
    writes
        .write(batch(0, 41, &["plant/a"]))
        .await
        .expect("written once the owner takes it");
    assert_eq!(owner.sent().len(), 5);
}

/// **A stream that waits here for its tenant's encryption key takes
/// publishes.** One another broker serves is forwarded to it. One served here
/// is waited for within the budget: written once the key opens the stream,
/// and otherwise refused as not owned, which a client sends again.
#[tokio::test]
async fn a_publish_waits_for_a_stream_that_waits_for_its_key() {
    let park = async |broker: &Broker| {
        let removed = broker
            .remove_stream_from_catalog("acme", "ns", "plant", Some(0))
            .await;
        assert!(removed.expect("delete"));
        let metadata = StreamMetadata {
            durable: true,
            incarnation: 1,
            ..StreamMetadata::default()
        };
        assert!(
            broker
                .park_stream("acme", "ns", "plant", metadata.clone())
                .await
        );
        metadata
    };

    let owner = ScriptedOwner::new([ok()]);
    let (writes, broker, _dir) = forwarding(&owner, Duration::from_secs(2)).await;
    park(&broker).await;
    writes
        .write(batch(0, 41, &["plant/a"]))
        .await
        .expect("forwarded");
    assert_eq!(owner.sent().len(), 1);

    let dir = tempfile::tempdir().expect("tempdir");
    let broker = super::broker(true, dir.path()).await;
    broker.record_headers_when(|| true);
    let metadata = park(&broker).await;
    let engine = Arc::new(crate::shards::routing::StreamEngine::default());
    let nobody = ScriptedOwner::new([]);
    let writes = |budget| {
        BrokerWrites::new(
            Arc::clone(&broker),
            Arc::clone(&engine),
            Duration::from_secs(1),
        )
        .with_forwarding(Arc::clone(&nobody), budget)
    };
    assert_eq!(
        writes(Duration::from_millis(200))
            .write(batch(0, 41, &["plant/a"]))
            .await,
        Err(WriteError::Refused(Refusal::NotOwner))
    );
    let waiting = writes(Duration::from_secs(10));
    let write = waiting.write(batch(0, 41, &["plant/a"]));
    let key_arrives = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        broker
            .register_stream("acme", "ns", "plant", metadata)
            .await
            .expect("stream");
    };
    let (result, ()) = tokio::join!(write, key_arrives);
    result.expect("written once the stream opened");
    assert_eq!(stored(&broker).await.len(), 1);
}

/// **An MQTT write on a local Raft leader answers through its callback before
/// fanout and releases an idle hold inline on the same task without spawning.**
#[tokio::test]
async fn an_mqtt_raft_write_answers_via_callback_and_releases_inline_when_idle() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    broker.record_headers_when(|| true);
    broker.allow_raft_record_headers_when(|| true);
    let shards = fixture::batched_shards(&broker);
    let key = fixture::key("orders", 0);
    let assigned = fixture::assigned(key.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&key).is_some()).await;

    let (_, ingress) = fixture::routes(&shards);
    let engine = Arc::new(crate::shards::routing::StreamEngine::new(Some(ingress)));
    engine.set_raft(Arc::clone(&shards));
    let writes = BrokerWrites::new(Arc::clone(&broker), engine, Duration::from_secs(10));

    let sub = Arc::new(parking_lot::Mutex::new(
        broker
            .subscribe("t1", "ns", "orders", 0)
            .await
            .expect("subscribe"),
    ));
    let sub_in_callback = Arc::clone(&sub);
    let outcome = Arc::new(parking_lot::Mutex::new(None));
    let outcome_in_callback = Arc::clone(&outcome);
    let fanout_ran_after_answer = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fanout_flag = Arc::clone(&fanout_ran_after_answer);

    let mut message = batch(0, writes.new_producer_id(), &["orders/inline"]);
    message.tenant_id = "t1".into();
    message.target.stream = "orders".into();

    writes
        .write_then(
            message,
            WriteAnswer::new(move |result| {
                fanout_flag.store(
                    sub_in_callback.lock().try_recv().is_err(),
                    std::sync::atomic::Ordering::SeqCst,
                );
                *outcome_in_callback.lock() = Some(result);
            }),
        )
        .await;

    assert!(
        fanout_ran_after_answer.load(std::sync::atomic::Ordering::SeqCst),
        "answer callback should fire before fanout delivers"
    );
    assert_eq!(outcome.lock().take(), Some(Ok(())));
    let delivered = sub
        .lock()
        .try_recv()
        .expect("delivered inline on the same task without spawning");
    assert_eq!(delivered, Bytes::from_static(b"payload of orders/inline"));
    EngineShards::shutdown(&*shards).await;
}
