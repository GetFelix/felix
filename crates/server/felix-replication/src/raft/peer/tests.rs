//! Raft over real peer listeners and pools on loopback.

use felix_storage::log::Index;
use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use felix_storage::log::{FsyncMode, LogConfig};
use felix_storage::raft_log::{FrameStore, FrameStoreConfig};
use felix_wire::internal::{InternalMessage, PeerCapabilities, RaftLayouts};
use openraft::raft::VoteRequest;
use openraft::type_config::alias::VoteOf;
use openraft::vote::{RaftLeaderId, RaftVote};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::peer::{PeerError, PeerPool, PeerServer, PeerTransportConfig, UnavailableHandler};
use crate::raft::network::Request;
use crate::raft::types::ShardTypes;
use crate::raft::{GroupId, MemberId, Role, RuntimeConfig};
use crate::{ShardKey, ShardKind};

const BROKERS: [&str; 3] = ["a", "b", "c"];
const PATIENCE: Duration = Duration::from_secs(120);

type Book = Arc<parking_lot::Mutex<HashMap<String, SocketAddr>>>;

fn config() -> PeerTransportConfig {
    PeerTransportConfig {
        bind: "127.0.0.1:0".parse().expect("addr"),
        ..Default::default()
    }
}

fn book(book: &Book) -> Arc<dyn PeerAddresses> {
    let book = Arc::clone(book);
    Arc::new(move |broker: &str| book.lock().get(broker).copied())
}

fn shard() -> ShardKey {
    ShardKey {
        tenant_id: "t".into(),
        namespace: "ns".into(),
        stream: "orders".into(),
        shard: 0,
        kind: ShardKind::Stream,
    }
}

fn vote_for(group: GroupId, to: MemberId) -> RaftRequest {
    let leader = openraft::impls::leader_id_std::LeaderId::new(1, MemberId::new("a", 1));
    RaftRequest {
        group,
        reform_epoch: 0,
        to,
        beat: crate::raft::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: std::time::Duration::from_secs(1),
        body: Request::Vote(VoteRequest::new(
            VoteOf::<ShardTypes>::from_leader_id(leader, false),
            None,
        )),
    }
}

/// One broker: a runtime whose transport is a peer pool, answering Raft on
/// its own listener.
struct Broker {
    runtime: GroupRuntime,
    pool: Arc<PeerPool>,
    stop: CancellationToken,
}

impl Broker {
    async fn start(name: &str, book: &Book, raft: bool) -> Self {
        Self::start_with(name, book, raft, RuntimeConfig::default()).await
    }

    async fn start_with(name: &str, book: &Book, raft: bool, timers: RuntimeConfig) -> Self {
        let stop = CancellationToken::new();
        let pool = PeerPool::new(name.into(), config(), stop.clone()).expect("pool");
        let transport = Arc::new(PeerTransport::new(Arc::clone(&pool), self::book(book)));
        let runtime = GroupRuntime::start(name, timers, transport).expect("timers");
        let mut server =
            PeerServer::bind(name.into(), &config(), Arc::new(UnavailableHandler)).expect("bind");
        if raft {
            server = server.with_raft(Arc::new(runtime.clone()));
        }
        book.lock()
            .insert(name.into(), server.local_addr().expect("addr"));
        tokio::spawn(server.serve(stop.clone()));
        Self {
            runtime,
            pool,
            stop,
        }
    }

    /// Admit brokers to the shard's copies here, as the broker's feed of
    /// the control plane would ([`GroupRuntime::admit`]).
    fn admit(&self, shard: &ShardKey, blank: &[&str], current: &[&str]) {
        let names = |names: &[&str]| names.iter().map(|b| b.to_string()).collect();
        self.runtime.admit(
            &GroupId::new(shard.clone(), 0),
            names(blank),
            names(current),
        );
        self.runtime
            .admit_until(Some(tokio::time::Instant::now() + PATIENCE));
    }

    async fn stop(self) {
        self.runtime.shutdown().await;
        self.pool.shutdown().await;
        self.stop.cancel();
    }
}

fn open_log(root: &TempDir, broker: &str) -> FrameStore {
    let dir = root.path().join(broker);
    std::fs::create_dir_all(&dir).expect("dir");
    let config = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        raft_log: true,
        ..LogConfig::default()
    };
    FrameStore::open(&dir, "t/ns/orders/0", FrameStoreConfig::from(&config)).expect("open")
}

/// Votes and appends, entries included, cross real listeners: three brokers
/// elect a leader and every member learns the first entries committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_forms_over_the_peer_transport() {
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let mut brokers = Vec::new();
    for name in BROKERS {
        brokers.push(Broker::start(name, &book, true).await);
    }
    for broker in &brokers {
        broker.admit(&shard(), &BROKERS, &BROKERS);
    }
    let members: BTreeSet<MemberId> = BROKERS.map(|b| MemberId::new(b, 1)).into();
    for (name, broker) in BROKERS.iter().zip(&brokers) {
        let group = GroupId::new(shard(), 0);
        broker
            .runtime
            .open(group, 1, open_log(&root, name))
            .await
            .expect("open");
    }
    for broker in &brokers {
        broker
            .runtime
            .initialize(&shard(), members.clone())
            .await
            .expect("initialize");
    }

    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        let statuses: Vec<_> = brokers
            .iter()
            .map(|broker| broker.runtime.status(&shard()).expect("open"))
            .collect();
        let leader = statuses.iter().find(|s| s.role == Role::Leader);
        let settled = leader.is_some_and(|leader| {
            statuses.iter().all(|s| {
                s.leader.as_ref() == Some(&leader.member)
                    && s.committed.is_some()
                    && s.committed == leader.last_index
            })
        });
        if settled {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the group did not form: {statuses:#?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for broker in brokers {
        broker.stop().await;
    }
}

/// A refusal travels back as itself: a member the peer does not hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_comes_back_from_the_peer() {
    let book = Book::default();
    let a = Broker::start("a", &book, true).await;
    let b = Broker::start("b", &book, true).await;
    let transport = PeerTransport::new(Arc::clone(&a.pool), self::book(&book));
    let refused = transport
        .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
        .await
        .err()
        .expect("refused");
    assert!(matches!(refused, Refused::NoSuchMember(_)), "{refused}");
    a.stop().await;
    b.stop().await;
}

/// A broker whose listener does not run Raft does not offer it, and the
/// transport says so without sending.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listener_without_raft_is_unreachable() {
    let book = Book::default();
    let a = Broker::start("a", &book, true).await;
    let b = Broker::start("b", &book, false).await;
    let transport = PeerTransport::new(Arc::clone(&a.pool), self::book(&book));
    let refused = transport
        .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
        .await
        .err()
        .expect("refused");
    assert!(
        matches!(&refused, Refused::Unreachable(why) if why.contains("not offered Raft")),
        "{refused}"
    );
    a.stop().await;
    b.stop().await;
}

/// A requester that counts what it is asked to send and says its peer
/// offers `offered`.
struct Counting {
    offered: PeerCapabilities,
    sent: AtomicUsize,
}

impl crate::peer::PeerRequester for Counting {
    async fn request(
        &self,
        node_id: &str,
        _addr: SocketAddr,
        _message: InternalMessage,
    ) -> Result<InternalMessage, PeerError> {
        self.sent.fetch_add(1, Ordering::SeqCst);
        Err(PeerError::Disconnected {
            node_id: node_id.into(),
        })
    }

    async fn capabilities(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> Result<PeerCapabilities, PeerError> {
        Ok(self.offered)
    }

    /// States this build's layouts, as every current listener does.
    async fn raft_offer(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> Result<crate::peer::RaftOffer, PeerError> {
        Ok(crate::peer::RaftOffer {
            capabilities: self.offered,
            layouts: Some(wire::LAYOUTS),
        })
    }
}

/// A requester whose peer offers Raft and whose every request ends as
/// `answer` says.
struct Answering(Answer);

type Answer = fn(&str) -> Result<InternalMessage, PeerError>;

impl crate::peer::PeerRequester for Answering {
    async fn request(
        &self,
        node_id: &str,
        _addr: SocketAddr,
        _message: InternalMessage,
    ) -> Result<InternalMessage, PeerError> {
        (self.0)(node_id)
    }

    async fn capabilities(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> Result<PeerCapabilities, PeerError> {
        Ok(PeerCapabilities::RAFT)
    }

    async fn raft_offer(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> Result<crate::peer::RaftOffer, PeerError> {
        Ok(crate::peer::RaftOffer {
            capabilities: PeerCapabilities::RAFT,
            layouts: Some(wire::LAYOUTS),
        })
    }
}

/// A full in-flight budget, on this broker or at the peer's listener, says
/// the peer is busy, not gone. Refused as unreachable, it would mark a
/// healthy follower down and back its leader off from it.
#[tokio::test]
async fn a_full_budget_is_shed_and_a_full_listener_slow() {
    let book = Book::default();
    book.lock()
        .insert("b".into(), "127.0.0.1:1".parse().expect("addr"));
    let busy: [(Answer, bool); 2] = [
        (
            |node_id| {
                Err(PeerError::Busy {
                    node_id: node_id.into(),
                    detail: "full".into(),
                })
            },
            true,
        ),
        (
            |_| {
                Ok(InternalMessage::ReplicateError(
                    felix_wire::internal::ReplicateError {
                        correlation_id: 0,
                        code: felix_wire::internal::ErrorCode::Overload,
                        expected_offset: 0,
                        detail: "full".into(),
                        reason: None,
                    },
                ))
            },
            false,
        ),
    ];
    for (answer, shed) in busy {
        let transport = PeerTransport::new(Arc::new(Answering(answer)), self::book(&book));
        let refused = transport
            .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
            .await
            .err()
            .expect("refused");
        if shed {
            assert!(matches!(refused, Refused::Shed(_)), "{refused}");
        } else {
            assert!(matches!(refused, Refused::Slow(_)), "{refused}");
        }
    }
}

#[tokio::test]
async fn a_peer_that_has_not_offered_raft_is_never_sent_one() {
    let book = Book::default();
    book.lock()
        .insert("b".into(), "127.0.0.1:1".parse().expect("addr"));
    let requester = Arc::new(Counting {
        offered: PeerCapabilities::PING,
        sent: AtomicUsize::new(0),
    });
    let transport = PeerTransport::new(Arc::clone(&requester), self::book(&book));
    let refused = transport
        .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
        .await
        .err()
        .expect("refused");
    assert!(matches!(refused, Refused::Unreachable(_)), "{refused}");
    assert_eq!(requester.sent.load(Ordering::SeqCst), 0);

    // The same peer once it offers Raft is sent the message.
    let requester = Arc::new(Counting {
        offered: PeerCapabilities::RAFT,
        sent: AtomicUsize::new(0),
    });
    let transport = PeerTransport::new(Arc::clone(&requester), self::book(&book));
    let _ = transport
        .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
        .await;
    assert_eq!(requester.sent.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_broker_with_no_address_is_unreachable() {
    let requester = Arc::new(Counting {
        offered: PeerCapabilities::RAFT,
        sent: AtomicUsize::new(0),
    });
    let transport = PeerTransport::new(Arc::clone(&requester), book(&Book::default()));
    let refused = transport
        .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
        .await
        .err()
        .expect("refused");
    assert!(matches!(refused, Refused::Unreachable(_)), "{refused}");
    assert_eq!(requester.sent.load(Ordering::SeqCst), 0);
}

/// A body this build cannot read is answered, not dropped: the sender learns
/// the member was not reached.
#[tokio::test]
async fn an_unreadable_message_is_answered_unreachable() {
    let runtime = GroupRuntime::start(
        "b",
        RuntimeConfig::default(),
        Arc::new(crate::raft::AgreeingPeers),
    )
    .expect("timers");
    let answer = crate::peer::RaftHandler::answer(
        &runtime,
        Some("b".into()),
        bytes::Bytes::from_static(b"\x09\x03"),
    )
    .await;
    let refused = crate::raft::wire::decode_reply(answer)
        .expect("an answer")
        .err()
        .expect("refused");
    assert!(matches!(refused, Refused::Unreachable(_)), "{refused}");
    runtime.shutdown().await;
}

/// A member that joins after its leader cut the log to a snapshot is sent
/// the snapshot over real listeners. It is past one piece's budget, so it
/// crosses as more than one `Request::Snapshot`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_crosses_the_peer_transport_in_pieces() {
    use openraft::async_runtime::watch::WatchReceiver;

    use crate::raft::cache::{CacheCommand, Condition, Request as Asked};
    use crate::raft::types::Command;

    const VALUE_BYTES: usize = 1 << 20;
    const WRITES: u64 = 48;
    let shard = ShardKey {
        kind: ShardKind::Cache,
        shard: 1,
        ..shard()
    };
    let timers = RuntimeConfig {
        cache_snapshot_every: 16,
        cache_log_keep: 1,
        ..RuntimeConfig::default()
    };
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let mut brokers = Vec::new();
    for name in BROKERS {
        brokers.push(Broker::start_with(name, &book, true, timers.clone()).await);
    }
    for broker in &brokers {
        broker.admit(&shard, &BROKERS, &BROKERS);
    }
    let members: BTreeSet<MemberId> = BROKERS.map(|b| MemberId::new(b, 1)).into();
    // "c" opens the group only once the others have purged its start.
    for (name, broker) in BROKERS.iter().zip(&brokers).take(2) {
        let group = GroupId::new(shard.clone(), 0);
        broker
            .runtime
            .open(group, 1, open_log(&root, name))
            .await
            .expect("open");
        broker
            .runtime
            .initialize(&shard, members.clone())
            .await
            .expect("initialize");
    }
    let deadline = tokio::time::Instant::now() + PATIENCE;
    let leader = loop {
        let leading = brokers[..2].iter().find(|broker| {
            let status = broker.runtime.status(&shard).expect("open");
            status.role == Role::Leader && status.committed.is_some()
        });
        if let Some(leading) = leading {
            break leading.runtime.group(&shard).expect("group");
        }
        assert!(tokio::time::Instant::now() < deadline, "no leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let mut last = 0;
    for sequence in 1..=WRITES {
        let put = CacheCommand::Put {
            key: format!("k{sequence}"),
            value: vec![sequence as u8; VALUE_BYTES].into(),
            expires_at: 0,
            cond: Condition::None,
            request: Asked {
                producer: 7,
                sequence,
                floor: 0,
            },
        };
        let command = Command {
            offset_rule: false,
            packed: 0,
            timestamp_micros: sequence,
            payload: put.encode(),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
        };
        let written = leader.raft().client_write(command).await.expect("write");
        last = written.log_id.index;
    }
    let deadline = tokio::time::Instant::now() + PATIENCE;
    let snapshot = loop {
        let snapshot = leader.raft().get_snapshot().await.expect("read");
        let taken = snapshot.filter(|snapshot| {
            let upto = snapshot.meta.last_log_id.map(|id| id.index);
            upto.is_some_and(|upto| upto + 16 > last)
        });
        let purged = leader.raft().metrics().borrow_watched().purged;
        if let Some(snapshot) = taken.filter(|_| purged.is_some()) {
            break snapshot;
        }
        assert!(tokio::time::Instant::now() < deadline, "no snapshot");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let piece = Duration::from_millis(crate::raft::runtime::SNAPSHOT_PIECE_MILLIS);
    let piece = crate::raft::wire::append_budget(piece);
    assert!(
        snapshot.snapshot.bytes.len() > piece,
        "one piece would carry it"
    );

    let group = GroupId::new(shard.clone(), 0);
    brokers[2]
        .runtime
        .open(group, 1, open_log(&root, "c"))
        .await
        .expect("open");
    let joined = brokers[2].runtime.group(&shard).expect("group");
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        let installed = joined.raft().metrics().borrow_watched().snapshot;
        if installed.is_some_and(|id| id.index >= snapshot.meta.last_log_id.expect("id").index) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "no snapshot sent");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let data = |group: &crate::raft::group::Group| group.cache().read().snapshot();
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while data(&joined) != data(&leader) {
        assert!(tokio::time::Instant::now() < deadline, "not caught up");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for broker in brokers {
        broker.stop().await;
    }
}

/// A vote names its candidate, and openraft grants it to that member. A
/// connection bound to one broker may not ask in another's name, nor ask at
/// all before it is bound.
#[tokio::test]
async fn a_raft_message_in_another_brokers_name_is_refused() {
    let runtime = GroupRuntime::start(
        "b",
        RuntimeConfig::default(),
        Arc::new(crate::raft::AgreeingPeers),
    )
    .expect("timers");
    let vote = vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1));
    let answer = |from: Option<&str>| {
        let bytes = wire::encode_request(&vote).expect("encode");
        let answer = runtime.answer(from.map(Arc::from), bytes);
        async { wire::decode_reply(answer.await).expect("reply") }
    };
    // Past the check, there is no member here to answer it.
    let passed = answer(Some("a")).await.err().expect("no member");
    assert!(matches!(passed, Refused::NoSuchMember(_)), "{passed}");
    for from in [Some("c"), None] {
        let refused = answer(from).await.err().expect("refused");
        assert!(matches!(refused, Refused::Unreachable(_)), "{refused}");
    }
    runtime.shutdown().await;
}

/// The answer path itself holds a connection to its bound broker: an append
/// or a written position sent in another member's name is refused before the
/// group sees it.
#[tokio::test]
async fn answering_refuses_an_append_or_written_in_another_brokers_name() {
    let book = Book::default();
    let broker = Broker::start("a", &book, true).await;
    let group = GroupId::new(shard(), 0);
    let to = MemberId::new("a", 1);
    let leader = openraft::impls::leader_id_std::LeaderId::new(1, MemberId::new("b", 1));
    let append = Request::Append(openraft::raft::AppendEntriesRequest {
        vote: VoteOf::<ShardTypes>::from_leader_id(leader, true),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    });
    let written = Request::Written {
        from: MemberId::new("b", 1),
        at: felix_storage::raft_log::LogPoint {
            term: 1,
            index: Index::new(1),
        },
    };
    for body in [append, written] {
        let mut request = vote_for(group.clone(), to.clone());
        request.body = body;
        let bytes = wire::encode_request(&request).expect("encode");
        let reply = broker.runtime.answer(Some("c".into()), bytes).await;
        let Err(Refused::Unreachable(why)) = wire::decode_reply(reply).expect("reply") else {
            panic!("expected a refusal");
        };
        assert!(why.contains("sent a message as"), "{why}");
    }
    broker.stop().await;
}

/// A broker outside the group's membership may not raise a member's term,
/// take its vote or append to it, even in its own name and at a higher
/// term. A member of the same message is answered.
#[tokio::test]
async fn an_outsider_at_a_higher_term_is_refused_and_changes_nothing() {
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let broker = Broker::start("a", &book, true).await;
    let group = GroupId::new(shard(), 0);
    let to = MemberId::new("a", 1);
    broker
        .runtime
        .open(group.clone(), 1, open_log(&root, "a"))
        .await
        .expect("open");
    let members: BTreeSet<MemberId> = ["a", "b"].map(|b| MemberId::new(b, 1)).into();
    broker
        .runtime
        .initialize(&shard(), members)
        .await
        .expect("initialize");
    let member = broker.runtime.group(&shard()).expect("group");
    // The member campaigns on its own meanwhile, so only the outsider's
    // term and name are looked for. Asked of the core, which has handled
    // every earlier message by then: its metrics may still be on the way.
    let vote = || async {
        let state = member
            .raft()
            .with_raft_state(|state| state.vote_ref().clone());
        state.await.expect("core")
    };
    let ask = |name: &str, append: bool| {
        let sender = MemberId::new(name, 1);
        let leader = openraft::impls::leader_id_std::LeaderId::new(100, sender);
        let mut request = vote_for(group.clone(), to.clone());
        request.body = if append {
            Request::Append(openraft::raft::AppendEntriesRequest {
                vote: VoteOf::<ShardTypes>::from_leader_id(leader, true),
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: None,
            })
        } else {
            Request::Vote(VoteRequest::new(
                VoteOf::<ShardTypes>::from_leader_id(leader, false),
                None,
            ))
        };
        wire::encode_request(&request).expect("encode")
    };
    for append in [true, false] {
        let reply = broker
            .runtime
            .answer(Some("c".into()), ask("c", append))
            .await;
        let Err(Refused::Unreachable(why)) = wire::decode_reply(reply).expect("reply") else {
            panic!("expected a refusal");
        };
        assert!(why.contains("not a member"), "{why}");
        let now = vote().await;
        assert!(term_of(&now) < 100, "an outsider raised the term: {now:?}");
        assert_ne!(now.leader_id().node_id().broker.as_ref(), "c", "{now:?}");
    }
    let reply = broker
        .runtime
        .answer(Some("b".into()), ask("b", true))
        .await;
    wire::decode_reply(reply)
        .expect("reply")
        .expect("a member's append is answered");
    assert_eq!(
        term_of(&vote().await),
        100,
        "a member's higher term is taken"
    );
    // A member that missed the change adding `c` hears from it once the
    // control plane places `c` in the group, and not from the epoch's
    // record alone.
    broker.admit(&shard(), &["a", "b", "c"], &["a", "b"]);
    let reply = broker
        .runtime
        .answer(Some("c".into()), ask("c", true))
        .await;
    assert!(wire::decode_reply(reply).expect("reply").is_err());
    broker.admit(&shard(), &["a", "b", "c"], &["a", "b", "c"]);
    let reply = broker
        .runtime
        .answer(Some("c".into()), ask("c", true))
        .await;
    wire::decode_reply(reply)
        .expect("reply")
        .expect("a broker placed now is answered");
    broker.stop().await;
}

/// A member takes a message only from its own re-form epoch (#3289). A
/// copy the group re-formed without still holds the old membership, in
/// which this member's broker votes; were its vote or append taken, it
/// could lead beside the new group or cut the new group's log.
#[tokio::test]
async fn a_message_from_another_reform_epoch_is_refused_and_changes_nothing() {
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let broker = Broker::start("a", &book, true).await;
    let group = GroupId::new(shard(), 0);
    let to = MemberId::new("a", 1);
    broker
        .runtime
        .open_in_epoch(group.clone(), 1, 1, open_log(&root, "a"))
        .await
        .expect("open");
    let members: BTreeSet<MemberId> = ["a", "b"].map(|b| MemberId::new(b, 1)).into();
    broker
        .runtime
        .initialize(&shard(), members)
        .await
        .expect("initialize");
    let member = broker.runtime.group(&shard()).expect("group");
    let vote = || async {
        let state = member
            .raft()
            .with_raft_state(|state| state.vote_ref().clone());
        state.await.expect("core")
    };
    let ask = |reform_epoch: u64, append: bool| {
        let leader = openraft::impls::leader_id_std::LeaderId::new(100, MemberId::new("b", 1));
        let mut request = vote_for(group.clone(), to.clone());
        request.reform_epoch = reform_epoch;
        request.body = if append {
            Request::Append(openraft::raft::AppendEntriesRequest {
                vote: VoteOf::<ShardTypes>::from_leader_id(leader, true),
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: None,
            })
        } else {
            Request::Vote(VoteRequest::new(
                VoteOf::<ShardTypes>::from_leader_id(leader, false),
                None,
            ))
        };
        wire::encode_request(&request).expect("encode")
    };
    for (epoch, append) in [(0, false), (0, true), (2, true)] {
        let reply = broker
            .runtime
            .answer(Some("b".into()), ask(epoch, append))
            .await;
        let Err(Refused::Unreachable(why)) = wire::decode_reply(reply).expect("reply") else {
            panic!("expected a refusal from epoch {epoch}");
        };
        assert!(why.contains("re-form epoch 1"), "{why}");
        let now = vote().await;
        assert!(
            term_of(&now) < 100,
            "epoch {epoch} raised the term: {now:?}"
        );
    }
    let reply = broker.runtime.answer(Some("b".into()), ask(1, true)).await;
    wire::decode_reply(reply)
        .expect("reply")
        .expect("an append from the member's own epoch is answered");
    assert_eq!(term_of(&vote().await), 100);
    broker.stop().await;
}

/// A message for another copy of a member is answered with that member's
/// copy id, which only a broker of the group is told. The answer path
/// refuses an outsider before that refusal is built.
#[tokio::test]
async fn an_outsider_is_not_told_a_members_copy() {
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let broker = Broker::start("a", &book, true).await;
    let group = GroupId::new(shard(), 0);
    broker
        .runtime
        .open(group.clone(), 1, open_log(&root, "a"))
        .await
        .expect("open");
    let members: BTreeSet<MemberId> = ["a", "b"].map(|b| MemberId::new(b, 1)).into();
    broker
        .runtime
        .initialize(&shard(), members)
        .await
        .expect("initialize");
    let ask = |name: &str| {
        let leader = openraft::impls::leader_id_std::LeaderId::new(1, MemberId::new(name, 1));
        let mut request = vote_for(group.clone(), MemberId::new("a", 2));
        request.body = Request::Vote(VoteRequest::new(
            VoteOf::<ShardTypes>::from_leader_id(leader, false),
            None,
        ));
        wire::encode_request(&request).expect("encode")
    };
    let reply = broker.runtime.answer(Some("c".into()), ask("c")).await;
    let Err(Refused::Unreachable(why)) = wire::decode_reply(reply).expect("reply") else {
        panic!("expected a refusal");
    };
    assert!(why.contains("not a member"), "{why}");
    let reply = broker.runtime.answer(Some("b".into()), ask("b")).await;
    assert!(
        matches!(
            wire::decode_reply(reply).expect("reply"),
            Err(Refused::OtherCopy(_, 1))
        ),
        "a member is told the copy"
    );
    broker.stop().await;
}

/// A copy with no membership cannot know its leader yet, so it takes a
/// first message only from a broker placed in the group's epoch. An
/// outsider racing the group's first form neither raises its term, takes
/// its vote nor writes the membership that would make it the leader.
#[tokio::test]
async fn a_blank_copy_refuses_a_broker_not_placed_in_its_group() {
    use openraft::async_runtime::watch::WatchReceiver;
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let broker = Broker::start("a", &book, true).await;
    let group = GroupId::new(shard(), 0);
    let to = MemberId::new("a", 1);
    broker.admit(&shard(), &["a", "b"], &["a", "b"]);
    broker
        .runtime
        .open(group.clone(), 1, open_log(&root, "a"))
        .await
        .expect("open");
    let member = broker.runtime.group(&shard()).expect("group");
    let ask = |name: &str, append: bool| {
        let sender = MemberId::new(name, 1);
        let leader = openraft::impls::leader_id_std::LeaderId::new(100, sender.clone());
        let mut request = vote_for(group.clone(), to.clone());
        request.body = if append {
            use openraft::entry::RaftEntry;
            use openraft::type_config::alias::{EntryOf, LogIdOf};
            let membership = crate::raft::types::Membership::new(
                vec![[sender.clone(), to.clone()].into()],
                BTreeSet::new(),
                crate::raft::TargetVersion::default(),
            );
            Request::Append(openraft::raft::AppendEntriesRequest {
                vote: VoteOf::<ShardTypes>::from_leader_id(leader, true),
                prev_log_id: None,
                entries: vec![EntryOf::<ShardTypes>::new_membership(
                    LogIdOf::<ShardTypes>::new(100.into(), 0),
                    membership,
                )],
                leader_commit: None,
            })
        } else {
            Request::Vote(VoteRequest::new(
                VoteOf::<ShardTypes>::from_leader_id(leader, false),
                None,
            ))
        };
        wire::encode_request(&request).expect("encode")
    };
    for append in [false, true] {
        let reply = broker
            .runtime
            .answer(Some("c".into()), ask("c", append))
            .await;
        let Err(Refused::Unreachable(why)) = wire::decode_reply(reply).expect("reply") else {
            panic!("expected a refusal");
        };
        assert!(why.contains("not a member"), "{why}");
        let metrics = member.raft().metrics().borrow_watched().clone();
        assert_eq!(term_of(&metrics.vote), 0, "{:?}", metrics.vote);
        assert!(metrics.last_log_index.is_none(), "{metrics:?}");
        assert_eq!(
            metrics.membership_config.membership().voter_ids().count(),
            0,
            "an outsider wrote the membership"
        );
    }
    let reply = broker
        .runtime
        .answer(Some("b".into()), ask("b", true))
        .await;
    wire::decode_reply(reply)
        .expect("reply")
        .expect("a placed broker's first append is answered");
    broker.stop().await;
}

/// An append at a high term from `sender`, naming it the leader, whose one
/// entry is a membership of `voters`.
fn forged_append(group: &GroupId, to: &MemberId, sender: &str, voters: &[&str]) -> bytes::Bytes {
    use openraft::entry::RaftEntry;
    use openraft::type_config::alias::{EntryOf, LogIdOf};
    let leader = openraft::impls::leader_id_std::LeaderId::new(100, MemberId::new(sender, 1));
    let membership = crate::raft::types::Membership::new(
        vec![voters.iter().map(|b| MemberId::new(*b, 1)).collect()],
        BTreeSet::new(),
        crate::raft::TargetVersion::default(),
    );
    let mut request = vote_for(group.clone(), to.clone());
    request.body = Request::Append(openraft::raft::AppendEntriesRequest {
        vote: VoteOf::<ShardTypes>::from_leader_id(leader, true),
        prev_log_id: None,
        entries: vec![EntryOf::<ShardTypes>::new_membership(
            LogIdOf::<ShardTypes>::new(100.into(), 0),
            membership,
        )],
        leader_commit: None,
    });
    wire::encode_request(&request).expect("encode")
}

/// A broker the control plane placed in the group earlier in its epoch and
/// then removed cannot take over a new copy. `x` was moved off the shard;
/// `d` is added, and its blank copy hears only from the brokers in the
/// group now (placement `a b d`, reported voters `a b`). `x` racing the
/// leader with a membership naming `a b d` neither writes it nor raises the
/// copy's term, so `d` cannot later win an election on a log `x` forged.
/// With no admission at all the blank copy hears from no one.
#[tokio::test]
async fn a_removed_broker_cannot_write_a_new_copys_first_membership() {
    use openraft::async_runtime::watch::WatchReceiver;
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let broker = Broker::start("d", &book, true).await;
    let group = GroupId::new(shard(), 0);
    let to = MemberId::new("d", 1);
    broker
        .runtime
        .open(group.clone(), 1, open_log(&root, "d"))
        .await
        .expect("open");
    let member = broker.runtime.group(&shard()).expect("group");
    let untouched = || {
        let metrics = member.raft().metrics().borrow_watched().clone();
        assert_eq!(term_of(&metrics.vote), 0, "{:?}", metrics.vote);
        assert!(metrics.last_log_index.is_none(), "{metrics:?}");
    };
    let refused = |reply: bytes::Bytes| {
        let Err(Refused::Unreachable(why)) = wire::decode_reply(reply).expect("reply") else {
            panic!("expected a refusal");
        };
        assert!(why.contains("not a member"), "{why}");
    };
    let ask = |sender: &str| forged_append(&group, &to, sender, &["a", "b", "d"]);
    refused(broker.runtime.answer(Some("a".into()), ask("a")).await);
    untouched();
    broker.admit(&shard(), &["a", "b", "d"], &["b", "d"]);
    refused(broker.runtime.answer(Some("x".into()), ask("x")).await);
    untouched();
    wire::decode_reply(broker.runtime.answer(Some("a".into()), ask("a")).await)
        .expect("reply")
        .expect("the reported leader's first append is answered");
    broker.stop().await;
}

/// Past [`GroupRuntime::admit_until`] a member hears only from its own
/// membership: a broker the feed placed may have been removed since the
/// feed last answered.
#[tokio::test]
async fn a_lapsed_admission_admits_only_the_membership() {
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let broker = Broker::start("a", &book, true).await;
    let group = GroupId::new(shard(), 0);
    let to = MemberId::new("a", 1);
    broker
        .runtime
        .open(group.clone(), 1, open_log(&root, "a"))
        .await
        .expect("open");
    let members: BTreeSet<MemberId> = ["a", "b"].map(|b| MemberId::new(b, 1)).into();
    broker
        .runtime
        .initialize(&shard(), members)
        .await
        .expect("initialize");
    broker.admit(&shard(), &["a", "b", "c"], &["a", "b", "c"]);
    broker
        .runtime
        .admit_until(Some(tokio::time::Instant::now()));
    let ask = |sender: &str| forged_append(&group, &to, sender, &["a", "b", "c"]);
    let reply = broker.runtime.answer(Some("c".into()), ask("c")).await;
    assert!(
        wire::decode_reply(reply).expect("reply").is_err(),
        "a lapsed placement admitted c"
    );
    let reply = broker.runtime.answer(Some("b".into()), ask("b")).await;
    wire::decode_reply(reply)
        .expect("reply")
        .expect("a member is answered whatever the feed");
    broker.stop().await;
}

fn term_of(vote: &VoteOf<ShardTypes>) -> u64 {
    vote.leader_id().term()
}

/// A broker being added is not refused anywhere on its way in: as a new
/// copy with no membership it takes the leader's appends, as a learner it
/// catches up, and once the joint change lands it is a voter every member
/// answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_added_through_joint_consensus_is_answered() {
    joint_add(false).await;
}

/// As [`a_member_added_through_joint_consensus_is_answered`], with the
/// placement moved off the leader: the new copy hears from it as a voter
/// the leader reported, and no broker as placed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_off_placement_still_adds_a_member() {
    joint_add(true).await;
}

async fn joint_add(off_placement: bool) {
    use crate::raft::{Target, TargetVersion};
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let mut brokers = Vec::new();
    for name in BROKERS {
        brokers.push(Broker::start(name, &book, true).await);
    }
    for broker in &brokers {
        broker.admit(&shard(), &BROKERS, &BROKERS);
    }
    let first: BTreeSet<MemberId> = ["a", "b"].map(|b| MemberId::new(b, 1)).into();
    for (name, broker) in BROKERS.iter().zip(&brokers) {
        broker
            .runtime
            .open(GroupId::new(shard(), 0), 1, open_log(&root, name))
            .await
            .expect("open");
    }
    for broker in &brokers[..2] {
        broker
            .runtime
            .initialize(&shard(), first.clone())
            .await
            .expect("initialize");
    }
    let deadline = tokio::time::Instant::now() + PATIENCE;
    let (leader, term) = loop {
        if let Some((leader, term)) = brokers[..2]
            .iter()
            .find_map(|b| b.runtime.led_term(&shard()).map(|term| (b, term)))
        {
            break (leader, term);
        }
        assert!(tokio::time::Instant::now() < deadline, "no leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    if off_placement {
        let led = leader.runtime.status(&shard()).expect("open").member.broker;
        let placed: Vec<&str> = BROKERS.into_iter().filter(|b| **b != *led).collect();
        for broker in &brokers {
            broker.admit(&shard(), &BROKERS, &placed);
        }
    }
    let all: BTreeSet<MemberId> = BROKERS.map(|b| MemberId::new(b, 1)).into();
    let target = Target {
        voters: all.clone(),
        version: TargetVersion {
            incarnation: 0,
            counter: 1,
        },
    };
    assert!(leader.runtime.retarget(&shard(), target, term));
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        let statuses: Vec<_> = brokers
            .iter()
            .map(|broker| broker.runtime.status(&shard()).expect("open"))
            .collect();
        let voters = |b: &Broker| b.runtime.group(&shard()).expect("group").voters();
        let joined = brokers.iter().all(|b| voters(b) == all)
            && statuses
                .iter()
                .all(|s| s.committed.is_some() && s.committed == statuses[0].committed);
        if joined {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the new member did not join: {statuses:#?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for broker in brokers {
        broker.stop().await;
    }
}

/// **A member removed from the group's voters holds its election timer and
/// never raises its term even after its old leader stops (#3195).**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_member_never_stands_for_election() {
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let mut brokers = Vec::new();
    for name in BROKERS {
        brokers.push(Broker::start(name, &book, true).await);
    }
    for broker in &brokers {
        broker.admit(&shard(), &BROKERS, &BROKERS);
    }
    let set: BTreeSet<MemberId> = BROKERS.map(|b| MemberId::new(b, 1)).into();
    for (name, broker) in BROKERS.iter().zip(&brokers) {
        broker
            .runtime
            .open(GroupId::new(shard(), 0), 1, open_log(&root, name))
            .await
            .expect("open");
    }
    for broker in &brokers {
        broker
            .runtime
            .initialize(&shard(), set.clone())
            .await
            .expect("initialize");
    }
    let deadline = tokio::time::Instant::now() + PATIENCE;
    let leader_idx = loop {
        if let Some(idx) = brokers
            .iter()
            .position(|b| b.runtime.led_term(&shard()).is_some())
        {
            break idx;
        }
        assert!(tokio::time::Instant::now() < deadline, "no leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let removed_idx = (leader_idx + 1) % brokers.len();
    let kept: BTreeSet<MemberId> = BROKERS
        .iter()
        .enumerate()
        .filter(|&(i, _)| i != removed_idx)
        .map(|(_, b)| MemberId::new(*b, 1))
        .collect();
    let leader_group = brokers[leader_idx].runtime.group(&shard()).expect("group");
    leader_group
        .raft()
        .change_membership(
            crate::raft::types::MembershipEdit::voters(
                kept,
                crate::raft::TargetVersion {
                    incarnation: 0,
                    counter: 1,
                },
            ),
            true,
        )
        .await
        .expect("change membership");
    let (leader_vote, committed_membership) = leader_group
        .raft()
        .with_raft_state(|state| {
            (
                state.vote_ref().clone(),
                state.membership_state.committed().membership().clone(),
            )
        })
        .await
        .expect("leader state");
    let removed_group = brokers[removed_idx].runtime.group(&shard()).expect("group");
    // Stop the remaining brokers so the removed member hears no more heartbeats
    // and cannot race with our delivery of the committed C_new entry.
    let mut kept_brokers = Vec::new();
    let mut removed_broker = None;
    for (idx, broker) in brokers.into_iter().enumerate() {
        if idx == removed_idx {
            removed_broker = Some(broker);
        } else {
            kept_brokers.push(broker);
        }
    }
    for broker in kept_brokers {
        broker.stop().await;
    }
    let removed_broker = removed_broker.expect("removed broker");
    // Because MembershipEdit::apply drops removed voters immediately rather
    // than retaining them as learners, openraft stops replicating to the
    // departed follower before C_new reaches it. Deliver the committed C_new
    // entry directly to verify that a member observing its own exclusion never
    // stands for election.
    let prev_log_id = removed_group
        .raft()
        .with_raft_state(|state| state.log_ids.last().cloned())
        .await
        .expect("removed state");
    let next_index = prev_log_id.as_ref().map_or(0, |id| id.index + 1);
    let next_log_id = openraft::type_config::alias::LogIdOf::<ShardTypes>::new(
        leader_vote.leader_id().to_committed(),
        next_index,
    );
    use openraft::entry::RaftEntry;
    let entry = openraft::type_config::alias::EntryOf::<ShardTypes>::new_membership(
        next_log_id,
        committed_membership,
    );
    let appended = removed_group
        .raft()
        .append_entries(openraft::raft::AppendEntriesRequest {
            vote: leader_vote,
            prev_log_id,
            entries: vec![entry],
            leader_commit: Some(next_log_id),
        })
        .await
        .expect("append C_new");
    assert!(appended.is_ok(), "C_new append rejected: {appended:?}");
    let wait_removed = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let basis = removed_group.removal_basis().await;
        if basis == Some((true, None)) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < wait_removed,
            "removed member never observed its removal from voters: basis={basis:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let term_before = removed_broker.runtime.status(&shard()).expect("open").term;
    assert!(
        !removed_group.may_stand(u64::MAX),
        "removed member must not be eligible to stand"
    );
    tokio::time::sleep(Duration::from_millis(600)).await;
    let status = removed_broker.runtime.status(&shard()).expect("open");
    assert_eq!(
        status.term, term_before,
        "removed member must not raise its term"
    );
    assert!(
        !removed_group.elections_on(),
        "removed member must keep election timer off"
    );
    removed_broker.stop().await;
}

/// **A catching-up newcomer replaying pre-addition membership entries is not
/// declared locally removed until after it has appeared in membership.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_catching_up_newcomer_is_not_locally_removed_on_pre_addition_membership() {
    let root = tempfile::tempdir().expect("dir");
    let book = Book::default();
    let broker = Broker::start("c", &book, true).await;
    broker.admit(&shard(), &BROKERS, &BROKERS);
    broker
        .runtime
        .open(GroupId::new(shard(), 0), 1, open_log(&root, "c"))
        .await
        .expect("open blank member");
    let group = broker.runtime.group(&shard()).expect("group");
    assert_eq!(group.removal_basis().await, Some((false, None)));

    use openraft::entry::RaftEntry;
    let leader = openraft::impls::leader_id_std::LeaderId::new(1, MemberId::new("a", 1));
    let vote = VoteOf::<ShardTypes>::from_leader_id(leader.clone(), true);
    let log_id = |index: u64| {
        openraft::type_config::alias::LogIdOf::<ShardTypes>::new(leader.to_committed(), index)
    };
    let foreign = crate::raft::types::Membership::new(
        vec![BTreeSet::from([
            MemberId::new("a", 1),
            MemberId::new("b", 1),
        ])],
        std::collections::BTreeSet::new(),
        crate::raft::TargetVersion::default(),
    );
    // Entry 0: pre-addition committed membership omitting `c`.
    let e0 = openraft::type_config::alias::EntryOf::<ShardTypes>::new_membership(
        log_id(0),
        foreign.clone(),
    );
    let r0 = group
        .raft()
        .append_entries(openraft::raft::AppendEntriesRequest {
            vote: vote.clone(),
            prev_log_id: None,
            entries: vec![e0],
            leader_commit: Some(log_id(0)),
        })
        .await
        .expect("append e0");
    assert!(r0.is_ok(), "e0 rejected: {r0:?}");
    assert_eq!(
        group.removal_basis().await,
        Some((false, None)),
        "pre-addition membership must not mark a catching-up newcomer removed"
    );

    // Entry 1: joint membership adding `c` as a voter.
    let joint = crate::raft::types::Membership::new(
        vec![
            BTreeSet::from([MemberId::new("a", 1), MemberId::new("b", 1)]),
            BTreeSet::from([MemberId::new("a", 1), MemberId::new("c", 1)]),
        ],
        std::collections::BTreeSet::new(),
        crate::raft::TargetVersion {
            incarnation: 0,
            counter: 1,
        },
    );
    let e1 = openraft::type_config::alias::EntryOf::<ShardTypes>::new_membership(log_id(1), joint);
    let r1 = group
        .raft()
        .append_entries(openraft::raft::AppendEntriesRequest {
            vote: vote.clone(),
            prev_log_id: Some(log_id(0)),
            entries: vec![e1],
            leader_commit: Some(log_id(1)),
        })
        .await
        .expect("append e1");
    assert!(r1.is_ok(), "e1 rejected: {r1:?}");
    assert_eq!(
        group.removal_basis().await,
        Some((false, Some(1))),
        "member in joint config reports its voter membership index"
    );

    // Entry 2: committed membership removing `c` again.
    let e2 =
        openraft::type_config::alias::EntryOf::<ShardTypes>::new_membership(log_id(2), foreign);
    let r2 = group
        .raft()
        .append_entries(openraft::raft::AppendEntriesRequest {
            vote,
            prev_log_id: Some(log_id(1)),
            entries: vec![e2],
            leader_commit: Some(log_id(2)),
        })
        .await
        .expect("append e2");
    assert!(r2.is_ok(), "e2 rejected: {r2:?}");
    assert_eq!(
        group.removal_basis().await,
        Some((true, None)),
        "once previously seen in membership, subsequent removal is reported"
    );
    broker.stop().await;
}

fn heartbeat_for(shard: u32, to: &str) -> RaftRequest {
    let leader = openraft::impls::leader_id_std::LeaderId::new(1, MemberId::new("a", 1));
    let mut key = self::shard();
    key.shard = shard;
    RaftRequest {
        group: GroupId::new(key, 0),
        reform_epoch: 0,
        to: MemberId::new(to, 1),
        beat: crate::raft::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: Request::Append(openraft::raft::AppendEntriesRequest {
            vote: VoteOf::<ShardTypes>::from_leader_id(leader, true),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        }),
    }
}

/// A requester that keeps every Raft body it is asked to send, and answers
/// each heartbeat as a member the peer does not hold.
struct Recording {
    offered: PeerCapabilities,
    bodies: parking_lot::Mutex<Vec<bytes::Bytes>>,
}

impl crate::peer::PeerRequester for Recording {
    async fn request(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
        message: InternalMessage,
    ) -> Result<InternalMessage, PeerError> {
        let InternalMessage::Raft(call) = message else {
            panic!("not a Raft message");
        };
        self.bodies.lock().push(call.body.clone());
        let refuse = |beat: RaftRequest| {
            Err(Refused::NoSuchMember(Box::new(
                crate::raft::network::Addressee {
                    group: beat.group,
                    to: beat.to,
                },
            )))
        };
        let body = match wire::is_beats(&call.body) {
            true => {
                let (beats, ..) = wire::decode_beats(call.body).expect("decode");
                let answers: Vec<_> = beats.into_iter().map(refuse).collect();
                wire::encode_beats_reply(&answers)
            }
            false => wire::encode_reply(&refuse(wire::decode_request(call.body).expect("decode"))),
        };
        Ok(InternalMessage::RaftAnswer(
            felix_wire::internal::RaftAnswer {
                correlation_id: 0,
                body,
            },
        ))
    }

    async fn capabilities(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> Result<PeerCapabilities, PeerError> {
        Ok(self.offered)
    }

    /// States this build's layouts, as every current listener does.
    async fn raft_offer(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> Result<crate::peer::RaftOffer, PeerError> {
        Ok(crate::peer::RaftOffer {
            capabilities: self.offered,
            layouts: Some(wire::LAYOUTS),
        })
    }
}

fn refused_shards(answers: &[Result<RaftReply, Refused>]) -> Vec<u32> {
    answers
        .iter()
        .map(|answer| match answer {
            Err(Refused::NoSuchMember(to)) => to.group.shard.shard,
            _ => panic!("not this member's refusal"),
        })
        .collect()
}

/// A peer that has not offered `RAFT_BEATS` is sent each heartbeat on its
/// own, byte for byte what it was always sent; one that has gets them in
/// one message, and each answer goes back to its own group.
#[tokio::test]
async fn heartbeats_go_together_only_to_a_peer_that_offered_it() {
    let book = Book::default();
    book.lock()
        .insert("b".into(), "127.0.0.1:1".parse().expect("addr"));
    let beats = || (0..3).map(|n| heartbeat_for(n, "b")).collect::<Vec<_>>();
    let wait = Duration::from_millis(1);

    let older = Arc::new(Recording {
        offered: PeerCapabilities::RAFT,
        bodies: Default::default(),
    });
    let transport = PeerTransport::new(Arc::clone(&older), self::book(&book));
    let answers = transport.send_beats(beats(), wait).await;
    assert_eq!(refused_shards(&answers), vec![0, 1, 2]);
    let alone: Vec<_> = beats()
        .iter()
        .map(|beat| wire::encode_request(beat).expect("encode"))
        .collect();
    let mut sent = older.bodies.lock().clone();
    sent.sort();
    let mut alone_sorted = alone.clone();
    alone_sorted.sort();
    assert_eq!(sent, alone_sorted);

    let newer = Arc::new(Recording {
        offered: PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_BEATS),
        bodies: Default::default(),
    });
    let transport = PeerTransport::new(Arc::clone(&newer), self::book(&book));
    let answers = transport.send_beats(beats(), wait).await;
    assert_eq!(refused_shards(&answers), vec![0, 1, 2]);
    let sent = newer.bodies.lock().clone();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0], wire::encode_beats(&beats(), wait).expect("encode"));

    // One heartbeat goes as it always did, to either.
    let answers = transport
        .send_beats(vec![heartbeat_for(7, "b")], wait)
        .await;
    assert_eq!(refused_shards(&answers), vec![7]);
    assert_eq!(
        newer.bodies.lock()[1],
        wire::encode_request(&heartbeat_for(7, "b")).expect("encode")
    );
}

/// A learner's base pull goes only to a voter that offered
/// `RAFT_BASE_PULL`. One that has not is never asked.
#[tokio::test]
async fn a_base_pull_goes_only_to_a_peer_that_offered_it() {
    let book = Book::default();
    book.lock()
        .insert("b".into(), "127.0.0.1:1".parse().expect("addr"));
    let pull = || {
        let mut request = heartbeat_for(0, "b");
        request.body = Request::BasePull {
            from: MemberId::new("c", 1),
            start: 0,
            max_bytes: 1024,
            max_count: 8,
        };
        request
    };

    let older = Arc::new(Recording {
        offered: PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_BEATS),
        bodies: Default::default(),
    });
    let transport = PeerTransport::new(Arc::clone(&older), self::book(&book));
    match transport.send(pull()).await {
        Err(Refused::Unreachable(why)) => assert!(why.contains("base pulls"), "{why}"),
        Err(other) => panic!("refused otherwise: {other:?}"),
        Ok(_) => panic!("sent"),
    }
    assert!(older.bodies.lock().is_empty());

    let newer = Arc::new(Recording {
        offered: PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_BASE_PULL),
        bodies: Default::default(),
    });
    let transport = PeerTransport::new(Arc::clone(&newer), self::book(&book));
    assert!(matches!(
        transport.send(pull()).await,
        Err(Refused::NoSuchMember(_))
    ));
    assert_eq!(newer.bodies.lock().len(), 1);
}

/// A follower's read point goes only to a leader that offered
/// `RAFT_READ_POINT`. One that has not is never asked, and the refusal says
/// so, so the read goes to the leader.
#[tokio::test]
async fn a_read_point_goes_only_to_a_peer_that_offered_it() {
    let book = Book::default();
    book.lock()
        .insert("b".into(), "127.0.0.1:1".parse().expect("addr"));
    let ask = || {
        let mut request = heartbeat_for(0, "b");
        request.body = Request::ReadPoint;
        request
    };

    let older = Arc::new(Recording {
        offered: PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_BASE_PULL),
        bodies: Default::default(),
    });
    let transport = PeerTransport::new(Arc::clone(&older), self::book(&book));
    assert!(matches!(
        transport.send(ask()).await,
        Err(Refused::Predates(_))
    ));
    assert!(older.bodies.lock().is_empty());

    let newer = Arc::new(Recording {
        offered: PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_READ_POINT),
        bodies: Default::default(),
    });
    let transport = PeerTransport::new(Arc::clone(&newer), self::book(&book));
    assert!(matches!(
        transport.send(ask()).await,
        Err(Refused::NoSuchMember(_))
    ));
    assert_eq!(newer.bodies.lock().len(), 1);
}

/// Heartbeats together cross a real listener, which offers `RAFT_BEATS`
/// with `RAFT` and answers each for its own group.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heartbeats_together_cross_a_real_listener() {
    let book = Book::default();
    let a = Broker::start("a", &book, true).await;
    let b = Broker::start("b", &book, true).await;
    let addr = book.lock()["b"];
    let offered = crate::peer::PeerRequester::capabilities(&*a.pool, "b", addr)
        .await
        .expect("handshake");
    assert!(offered.contains(PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_BEATS)));
    let transport = PeerTransport::new(Arc::clone(&a.pool), self::book(&book));
    let beats = (0..4).map(|n| heartbeat_for(n, "b")).collect();
    let answers = transport.send_beats(beats, Duration::from_millis(1)).await;
    assert_eq!(refused_shards(&answers), vec![0, 1, 2, 3]);
    a.stop().await;
    b.stop().await;
}

/// A requester whose peer offers `RAFT` and states `layouts`, counting what
/// it is asked to send.
struct Stating {
    layouts: Option<RaftLayouts>,
    sent: AtomicUsize,
}

impl Stating {
    fn new(layouts: Option<RaftLayouts>) -> Arc<Self> {
        Arc::new(Self {
            layouts,
            sent: AtomicUsize::new(0),
        })
    }
}

impl crate::peer::PeerRequester for Stating {
    async fn request(
        &self,
        node_id: &str,
        _addr: SocketAddr,
        _message: InternalMessage,
    ) -> Result<InternalMessage, PeerError> {
        self.sent.fetch_add(1, Ordering::SeqCst);
        Err(PeerError::Disconnected {
            node_id: node_id.into(),
        })
    }

    async fn raft_offer(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> Result<crate::peer::RaftOffer, PeerError> {
        Ok(crate::peer::RaftOffer {
            capabilities: PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_BEATS),
            layouts: self.layouts,
        })
    }
}

fn layouts(lowest: u8, highest: u8) -> RaftLayouts {
    RaftLayouts::new(lowest, highest).expect("layouts")
}

/// **A peer whose stated layouts include this build's is sent to.** One
/// that states none is read as layout 6, which this build no longer
/// writes, so it is refused.
#[tokio::test]
async fn a_peer_that_reads_this_layout_is_sent_one() {
    let book = Book::default();
    book.lock()
        .insert("b".into(), "127.0.0.1:1".parse().expect("addr"));
    for stated in [Some(wire::LAYOUTS), Some(layouts(4, 9))] {
        let requester = Stating::new(stated);
        let transport = PeerTransport::new(Arc::clone(&requester), self::book(&book));
        let _ = transport
            .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
            .await;
        assert_eq!(
            requester.sent.load(Ordering::SeqCst),
            1,
            "a peer stating {stated:?} was not sent the vote"
        );
    }
    let requester = Stating::new(None);
    let transport = PeerTransport::new(Arc::clone(&requester), self::book(&book));
    let refused = transport
        .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
        .await
        .err()
        .expect("refused");
    assert!(matches!(refused, Refused::Unreachable(_)), "{refused}");
    assert_eq!(requester.sent.load(Ordering::SeqCst), 0);
}

/// **A peer that reads no layout this build writes is never sent a Raft
/// message**, and the refusal says why rather than reading as a peer that
/// is down.
#[tokio::test]
async fn a_peer_on_other_layouts_is_refused_with_the_reason() {
    let book = Book::default();
    book.lock()
        .insert("b".into(), "127.0.0.1:1".parse().expect("addr"));
    for stated in [layouts(8, 9), layouts(1, 6)] {
        let requester = Stating::new(Some(stated));
        let transport = PeerTransport::new(Arc::clone(&requester), self::book(&book));
        let refused = transport
            .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
            .await
            .err()
            .expect("refused");
        let expected = format!(
            "states Raft layouts {stated} and this build writes {}",
            wire::LAYOUTS
        );
        assert!(
            matches!(&refused, Refused::Unreachable(why) if why.contains(&expected)),
            "{refused}"
        );
        let beats = (0..3).map(|n| heartbeat_for(n, "b")).collect::<Vec<_>>();
        let answers = transport.send_beats(beats, Duration::from_millis(1)).await;
        assert_eq!(answers.len(), 3);
        for answer in &answers {
            assert!(
                matches!(answer, Err(Refused::Unreachable(why)) if why.contains(&expected)),
                "{:?}",
                answer.as_ref().err()
            );
        }
        assert_eq!(requester.sent.load(Ordering::SeqCst), 0, "{stated}");
    }
}

/// **The layouts a real listener states reach the dialling pool**, so two
/// brokers on this build agree before either sends a Raft message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listener_states_its_layouts_to_the_pool() {
    let book = Book::default();
    let a = Broker::start("a", &book, true).await;
    let b = Broker::start("b", &book, true).await;
    let addr = book.lock()["b"];
    let offer = a.pool.raft_offer("b", addr).await.expect("offer");
    assert!(offer.capabilities.contains(PeerCapabilities::RAFT));
    assert!(offer.capabilities.contains(PeerCapabilities::RAFT_LAYOUTS));
    assert_eq!(offer.layouts, Some(wire::LAYOUTS));
    a.stop().await;
    b.stop().await;
}

/// Only a shed is spared. A connection that fails is still `Unreachable`,
/// and the broker counts down for it.
#[tokio::test]
async fn a_lost_connection_is_still_unreachable() {
    let book = Book::default();
    book.lock()
        .insert("b".into(), "127.0.0.1:1".parse().expect("addr"));
    let requester = Arc::new(Counting {
        offered: PeerCapabilities::RAFT,
        sent: AtomicUsize::new(0),
    });
    let transport = PeerTransport::new(Arc::clone(&requester), self::book(&book));
    let refused = transport
        .send(vote_for(GroupId::new(shard(), 0), MemberId::new("b", 1)))
        .await
        .err()
        .expect("refused");
    assert!(matches!(refused, Refused::Unreachable(_)), "{refused}");
    assert_eq!(requester.sent.load(Ordering::SeqCst), 1);
}

/// A requester whose peer offers Raft and batched heartbeats, and which
/// notes whether each message was handed to `request_control`.
#[derive(Default)]
struct Routed(parking_lot::Mutex<Vec<bool>>);

impl crate::peer::PeerRequester for Routed {
    async fn request(
        &self,
        node_id: &str,
        _addr: SocketAddr,
        _message: InternalMessage,
    ) -> Result<InternalMessage, PeerError> {
        self.0.lock().push(false);
        Err(PeerError::Disconnected {
            node_id: node_id.into(),
        })
    }

    async fn request_control(
        &self,
        node_id: &str,
        _addr: SocketAddr,
        _message: InternalMessage,
    ) -> Result<InternalMessage, PeerError> {
        self.0.lock().push(true);
        Err(PeerError::Disconnected {
            node_id: node_id.into(),
        })
    }

    async fn raft_offer(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
    ) -> Result<crate::peer::RaftOffer, PeerError> {
        Ok(crate::peer::RaftOffer {
            capabilities: PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_BEATS),
            layouts: Some(wire::LAYOUTS),
        })
    }
}

/// **Only a cache group's heartbeats, votes and read indexes may take a Raft
/// control connection; a stream group's, and every append with entries, go
/// as before.** Stream groups' tasks run on the broker runtime, so moving
/// their messages off it only sends more of them through, faster (#3808).
#[tokio::test]
async fn only_a_cache_groups_control_messages_ask_for_the_control_connection() {
    let book = Book::default();
    book.lock()
        .insert("b".into(), "127.0.0.1:1".parse().expect("addr"));
    let requester = Arc::new(Routed::default());
    let transport = PeerTransport::new(Arc::clone(&requester), self::book(&book));
    let cache = GroupId::new(
        ShardKey {
            kind: ShardKind::Cache,
            ..shard()
        },
        0,
    );
    let stream = GroupId::new(shard(), 0);
    let to = || MemberId::new("b", 1);
    let beat = |group: &GroupId| {
        let mut beat = vote_for(group.clone(), to());
        let Request::Vote(vote) = &beat.body else {
            unreachable!()
        };
        beat.body = Request::Append(openraft::raft::AppendEntriesRequest {
            vote: vote.vote.clone(),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        });
        beat
    };

    let _ = transport.send(vote_for(cache.clone(), to())).await;
    let _ = transport.send(vote_for(stream.clone(), to())).await;
    let _ = transport.send(beat(&cache)).await;
    let _ = transport.send(beat(&stream)).await;
    let wait = Duration::from_millis(10);
    let _ = transport
        .send_beats(vec![beat(&cache), beat(&cache)], wait)
        .await;
    let _ = transport
        .send_beats(vec![beat(&stream), beat(&stream)], wait)
        .await;
    assert_eq!(
        *requester.0.lock(),
        vec![true, false, true, false, true, false]
    );
}
