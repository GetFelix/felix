//! Group requests use streams again, against a broker that records which
//! stream and token each request came on.

use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::Duration;

use felix_transport::{QuicConnection, QuicServer, TransportConfig};
use quinn::{RecvStream, SendStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

use super::*;
use crate::auth::{TokenFuture, TokenProvider};
use crate::frame_io::write_message;
use crate::test_support::{build_client_config_with_overrides, build_server_config};

const MAX_FRAME: usize = 1024 * 1024;

/// Long enough for a loaded machine, and well short of the idle timeout, so a
/// wait that only ends with that fails.
const SOON: Duration = Duration::from_secs(20);

/// A group whose requests are answered one per permit of [`Seen::release`].
const HELD: &str = "held";
/// A group no one may use: the broker answers `forbidden` and ends the stream.
const FORBIDDEN: &str = "forbidden";
/// A group on a shard this broker does not lead.
const MOVED: &str = "moved";
/// A group whose answers carry another request's id.
const CROSSED: &str = "crossed";
/// A group whose answers carry no request id.
const UNNUMBERED: &str = "unnumbered";

/// One stream that carried a group request.
#[derive(Debug, Clone)]
struct SeenStream {
    token: String,
    groups: Vec<String>,
    open: bool,
}

struct Seen {
    streams: Mutex<Vec<SeenStream>>,
    /// Connections that carried a group request.
    connections: Mutex<Vec<QuicConnection>>,
    accepted: Mutex<usize>,
    /// Requests of [`HELD`] waiting for a permit.
    held: watch::Sender<usize>,
    release: Semaphore,
    /// Changing it ends every stream with an error, as a revocation does.
    revoke: watch::Sender<()>,
}

impl Seen {
    fn streams(&self) -> Vec<SeenStream> {
        self.streams.lock().unwrap().clone()
    }

    fn open_streams(&self, token: &str) -> usize {
        self.streams()
            .iter()
            .filter(|stream| stream.open && stream.token == token)
            .count()
    }
}

struct GroupBroker {
    addr: SocketAddr,
    seen: Arc<Seen>,
    task: tokio::task::JoinHandle<()>,
}

impl GroupBroker {
    fn start(max_streams: u16) -> Result<(Self, rustls::pki_types::CertificateDer<'static>)> {
        let (server_config, cert) = build_server_config()?;
        let transport = TransportConfig {
            max_streams,
            ..TransportConfig::default()
        };
        let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport)?;
        let addr = server.local_addr()?;
        let seen = Arc::new(Seen {
            streams: Mutex::default(),
            connections: Mutex::default(),
            accepted: Mutex::default(),
            held: watch::Sender::new(0),
            release: Semaphore::new(0),
            revoke: watch::Sender::new(()),
        });
        let task = tokio::spawn({
            let seen = Arc::clone(&seen);
            async move {
                while let Ok(connection) = server.accept().await {
                    *seen.accepted.lock().unwrap() += 1;
                    let seen = Arc::clone(&seen);
                    tokio::spawn(async move {
                        while let Ok((send, recv)) = connection.accept_bi().await {
                            let (connection, seen) = (connection.clone(), Arc::clone(&seen));
                            tokio::spawn(serve(connection, send, recv, seen));
                        }
                    });
                }
            }
        });
        Ok((Self { addr, seen, task }, cert))
    }

    async fn connect(max_streams: u16, event_pool: usize) -> Result<(Self, Arc<Connection>)> {
        let (broker, cert) = Self::start(max_streams)?;
        let config = build_client_config_with_overrides(cert, event_pool)?;
        let connection = Connection::connect(broker.addr, "localhost", config).await?;
        Ok((broker, Arc::new(connection)))
    }

    /// Wait until `count` requests of [`HELD`] are waiting.
    async fn holding(&self, count: usize) {
        let mut held = self.seen.held.subscribe();
        tokio::time::timeout(SOON, held.wait_for(|held| *held >= count))
            .await
            .unwrap_or_else(|_| panic!("the broker never held {count} requests"))
            .expect("the broker is gone");
    }

    /// Wait until `done` holds of what the broker has seen.
    async fn until(&self, what: &str, done: impl Fn(&Seen) -> bool) {
        tokio::time::timeout(SOON, async {
            while !done(&self.seen) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{what}: {:?}", self.seen.streams()));
    }
}

impl Drop for GroupBroker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(
    connection: QuicConnection,
    mut send: SendStream,
    mut recv: RecvStream,
    seen: Arc<Seen>,
) -> Result<()> {
    let mut stream = None;
    let ended = serve_requests(&connection, &mut send, &mut recv, &seen, &mut stream).await;
    if let Some(index) = stream {
        seen.streams.lock().unwrap()[index].open = false;
    }
    send.finish()?;
    ended
}

async fn serve_requests(
    connection: &QuicConnection,
    send: &mut SendStream,
    recv: &mut RecvStream,
    seen: &Seen,
    stream: &mut Option<usize>,
) -> Result<()> {
    let mut scratch = BytesMut::new();
    let mut token = String::new();
    let mut revoked = seen.revoke.subscribe();
    loop {
        let message = tokio::select! {
            message = read_message_with_limit(recv, &mut scratch, MAX_FRAME) => message?,
            _ = revoked.changed() => {
                return write_message(send, refusal(felix_wire::ErrorCode::Unauthenticated)).await;
            }
        };
        let Some(message) = message else {
            return Ok(());
        };
        let (group, answer) = match message {
            Message::Auth {
                token: presented, ..
            } => {
                token = presented;
                let mut answer = felix_wire::baseline_auth_ok();
                if let Message::AuthOk {
                    server_features: Some(features),
                    ..
                } = &mut answer
                {
                    *features |= felix_wire::FEATURE_CONSUMER_GROUP;
                }
                write_message(send, answer).await?;
                continue;
            }
            Message::GroupAck {
                group, request_id, ..
            } => (group, Message::CacheOk { request_id }),
            Message::GroupPoll {
                group, request_id, ..
            } => (
                group,
                Message::GroupRecords {
                    records: Vec::new(),
                    request_id,
                },
            ),
            Message::GroupConfigure {
                group,
                claims,
                request_id,
                ..
            } => (group, Message::GroupConfigured { claims, request_id }),
            _ => {
                write_message(send, Message::Ok).await?;
                continue;
            }
        };
        let index = *stream.get_or_insert_with(|| {
            seen.connections.lock().unwrap().push(connection.clone());
            let mut streams = seen.streams.lock().unwrap();
            streams.push(SeenStream {
                token: token.clone(),
                groups: Vec::new(),
                open: true,
            });
            streams.len() - 1
        });
        seen.streams.lock().unwrap()[index]
            .groups
            .push(group.clone());
        let answer = match group.as_str() {
            FORBIDDEN => {
                return write_message(send, refusal(felix_wire::ErrorCode::Forbidden)).await;
            }
            MOVED => Message::NotLeader {
                node_id: "other".to_string(),
                addr: None,
                generation: 1,
            },
            CROSSED => Message::CacheOk {
                request_id: u64::MAX,
            },
            UNNUMBERED => Message::Ok,
            HELD => {
                seen.held.send_modify(|held| *held += 1);
                seen.release.acquire().await?.forget();
                answer
            }
            _ => answer,
        };
        write_message(send, answer).await?;
    }
}

fn refusal(code: felix_wire::ErrorCode) -> Message {
    Message::Error {
        message: "refused".to_string(),
        code: Some(code),
        retry: None,
        detail: None,
    }
}

async fn ack(connection: &Connection, group: &str) -> Result<()> {
    connection.group_ack("t1", "ns", "jobs", 0, group, 7).await
}

async fn poll(connection: &Connection, group: &str) -> Result<Vec<felix_wire::GroupRecord>> {
    connection.group_poll("t1", "ns", "jobs", 0, group, 1).await
}

/// `count` acks of [`HELD`], all of them waiting at the broker on return.
async fn held_acks(
    broker: &GroupBroker,
    connection: &Arc<Connection>,
    count: usize,
) -> JoinSet<Result<()>> {
    let before = *broker.seen.held.borrow();
    let mut acks = JoinSet::new();
    for _ in 0..count {
        let connection = Arc::clone(connection);
        acks.spawn(async move { ack(&connection, HELD).await });
    }
    broker.holding(before + count).await;
    acks
}

async fn finish(mut acks: JoinSet<Result<()>>) -> Result<()> {
    while let Some(answered) = acks.join_next().await {
        answered??;
    }
    Ok(())
}

/// Leave `count` idle streams behind.
async fn leave_idle(
    broker: &GroupBroker,
    connection: &Arc<Connection>,
    count: usize,
) -> Result<()> {
    let acks = held_acks(broker, connection, count).await;
    broker.seen.release.add_permits(count);
    finish(acks).await
}

/// A token whose `exp` is `secs` from now.
fn token_for(secs: i64) -> String {
    use base64::Engine;
    let claims = format!("{{\"exp\":{}}}", crate::auth::now_secs() + secs);
    let claims = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(claims);
    format!("header.{claims}.signature")
}

struct Swappable(Mutex<String>);

impl TokenProvider for Swappable {
    fn token(&self) -> TokenFuture<'_> {
        let token = self.0.lock().unwrap().clone();
        Box::pin(async move { Ok(token) })
    }
}

#[tokio::test]
async fn requests_made_one_after_another_share_a_stream() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    for _ in 0..3 {
        ack(&connection, "g").await?;
        poll(&connection, "g").await?;
    }
    connection
        .group_configure("t1", "ns", "jobs", 0, "g", GroupClaims::Leader)
        .await?;
    ack(&connection, "g").await?;

    let streams = broker.seen.streams();
    assert_eq!(streams.len(), 1, "{streams:?}");
    assert_eq!(streams[0].groups.len(), 8);
    Ok(())
}

/// The poll's late answer goes nowhere: its stream is closed with it.
#[tokio::test]
async fn a_dropped_request_does_not_leak_its_answer() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    ack(&connection, "g").await?;
    tokio::select! {
        answered = poll(&connection, HELD) => panic!("answered early: {answered:?}"),
        () = broker.holding(1) => {}
    }
    broker.seen.release.add_permits(1);

    ack(&connection, "g").await?;
    let streams = broker.seen.streams();
    assert_eq!(streams.len(), 2, "{streams:?}");
    assert_eq!(streams[0].groups, ["g", HELD]);
    assert_eq!(streams[1].groups, ["g"]);
    Ok(())
}

#[tokio::test]
async fn a_settle_waits_for_no_other_request() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    let waiting = tokio::spawn({
        let connection = Arc::clone(&connection);
        async move { poll(&connection, HELD).await }
    });
    broker.holding(1).await;
    // Behind the poll it would never be answered.
    tokio::time::timeout(SOON, ack(&connection, "g")).await??;

    // All at the broker at once, which one stream could not have done.
    let acks = held_acks(&broker, &connection, 16).await;
    broker.seen.release.add_permits(17);
    finish(acks).await?;
    waiting.await??;
    Ok(())
}

/// The broker ends the stream after the refusal. Nobody else was on it.
#[tokio::test]
async fn a_forbidden_request_fails_alone() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    leave_idle(&broker, &connection, 3).await?;
    let acks = held_acks(&broker, &connection, 2).await;

    let refused = ack(&connection, FORBIDDEN).await.unwrap_err();
    let refused = refused
        .downcast_ref::<crate::BrokerError>()
        .expect("a coded refusal");
    assert_eq!(refused.code, felix_wire::ErrorCode::Forbidden);

    broker.seen.release.add_permits(2);
    finish(acks).await?;
    for _ in 0..4 {
        ack(&connection, "g").await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_not_leader_answer_leaves_the_stream_usable() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    let moved = ack(&connection, MOVED).await.unwrap_err();
    assert!(moved.is::<NotLeaderError>(), "{moved:#}");
    ack(&connection, "g").await?;
    assert_eq!(broker.seen.streams().len(), 1);
    Ok(())
}

/// After an error, or an answer that is not shown to be the request's own,
/// whatever comes next on the stream could be taken for the next answer.
#[tokio::test]
async fn a_stream_with_a_failed_or_strange_answer_is_not_kept() -> Result<()> {
    let (_broker, connection) = GroupBroker::connect(1024, 1).await?;
    for group in [FORBIDDEN, CROSSED, UNNUMBERED] {
        assert!(ack(&connection, group).await.is_err(), "{group}");
        assert_eq!(connection.event_node.idle_streams(), 0, "{group}");
    }
    ack(&connection, "g").await?;
    assert_eq!(connection.event_node.idle_streams(), 1);
    Ok(())
}

/// Every idle stream dies with the connection, and no settle is spent on one.
#[tokio::test]
async fn settles_succeed_after_the_event_connection_drops() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    leave_idle(&broker, &connection, 8).await?;
    let lost = broker.seen.connections.lock().unwrap()[0].clone();
    lost.close(7u32.into(), b"killed");
    tokio::time::timeout(SOON, async {
        while connection.event_node.connection_count() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;

    let acks = held_acks(&broker, &connection, 8).await;
    broker.seen.release.add_permits(8);
    finish(acks).await
}

/// The error the broker ended the stream with would otherwise be read as the
/// next request's answer.
#[tokio::test]
async fn a_stream_revoked_while_idle_reaches_no_request() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    leave_idle(&broker, &connection, 4).await?;
    broker.seen.revoke.send_replace(());
    broker
        .until("the idle streams did not end", |seen| {
            seen.open_streams("demo-token") == 0
        })
        .await;
    // The broker has written the errors; let them arrive.
    tokio::time::sleep(Duration::from_millis(200)).await;

    for _ in 0..4 {
        ack(&connection, "g").await?;
    }
    let streams = broker.seen.streams();
    assert_eq!(streams.len(), 5, "{streams:?}");
    Ok(())
}

#[tokio::test]
async fn identities_keep_their_own_streams_within_one_bound() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    let alice = Arc::new(connection.with_identity_token("t1", "alice").await?);
    let bob = Arc::new(connection.with_identity_token("t1", "bob").await?);
    // The group names who is asking, so the broker's record pairs it with the
    // token of the stream it came on.
    for _ in 0..3 {
        ack(&alice, "alice").await?;
        ack(&bob, "bob").await?;
    }
    let streams = broker.seen.streams();
    assert_eq!(streams.len(), 2, "{streams:?}");
    for stream in &streams {
        assert!(
            stream.groups.iter().all(|group| *group == stream.token),
            "{stream:?}"
        );
    }

    let mut acks = held_acks(&broker, &alice, 40).await;
    let bobs = held_acks(&broker, &bob, 40).await;
    assert_eq!(broker.seen.open_streams("alice"), 40);
    assert_eq!(broker.seen.open_streams("bob"), 40);
    // Alice's are answered first, so hers have been idle the longest.
    broker.seen.release.add_permits(40);
    while let Some(answered) = acks.join_next().await {
        answered??;
    }
    broker.seen.release.add_permits(40);
    finish(bobs).await?;
    broker
        .until("the bound was not kept", |seen| {
            seen.open_streams("alice") == 24 && seen.open_streams("bob") == 40
        })
        .await;
    assert_eq!(connection.event_node.idle_streams(), 64);

    // Dropping one closes its streams and no one else's.
    drop(alice);
    broker
        .until("a dropped identity left streams open", |seen| {
            seen.open_streams("alice") == 0
        })
        .await;
    assert_eq!(broker.seen.open_streams("bob"), 40);
    ack(&bob, "bob").await
}

/// The idle streams hold all the credit there is. A subscription gets it as
/// soon as they have closed.
#[tokio::test]
async fn a_new_stream_takes_the_credit_of_idle_ones() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(4, 1).await?;
    leave_idle(&broker, &connection, 4).await?;
    let stream = tokio::time::timeout(SOON, connection.open_event_stream()).await??;
    assert_eq!(connection.event_node.connection_count(), 1);
    drop(stream);
    Ok(())
}

/// Nothing is idle when the wait for credit starts. The streams answered
/// during it must not be kept.
#[tokio::test]
async fn streams_answered_while_one_waits_for_credit_are_closed() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(4, 1).await?;
    let acks = held_acks(&broker, &connection, 4).await;
    let waiting = tokio::spawn({
        let connection = Arc::clone(&connection);
        async move { connection.open_event_stream().await.map(drop) }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished(), "there was credit left");

    broker.seen.release.add_permits(4);
    finish(acks).await?;
    tokio::time::timeout(SOON, waiting).await???;
    // Streams are kept again once nothing waits.
    ack(&connection, "g").await?;
    assert_eq!(connection.event_node.idle_streams(), 1);
    Ok(())
}

/// A pooled client opens a connection when every one carries a stream. An
/// idle stream is not one.
#[tokio::test]
async fn an_idle_stream_does_not_cost_a_connection() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 4).await?;
    ack(&connection, "g").await?;
    let _subscription = connection.open_event_stream().await?;
    assert_eq!(connection.event_node.connection_count(), 1);
    drop(broker);
    Ok(())
}

#[tokio::test]
async fn a_new_token_is_taken_up() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    let tokens = Arc::new(Swappable(Mutex::new("old".to_string())));
    let provider: Arc<dyn TokenProvider> = tokens.clone();
    let alice = connection.with_identity("t1", provider).await?;
    ack(&alice, "g").await?;
    ack(&alice, "g").await?;
    *tokens.0.lock().unwrap() = "new".to_string();
    ack(&alice, "g").await?;
    ack(&alice, "g").await?;

    let streams = broker.seen.streams();
    let tokens: Vec<_> = streams
        .iter()
        .map(|stream| (stream.token.as_str(), stream.groups.len()))
        .collect();
    assert_eq!(tokens, [("old", 2), ("new", 2)]);
    broker
        .until("the old token's stream stayed open", |seen| {
            seen.open_streams("old") == 0
        })
        .await;
    Ok(())
}

/// The broker ends a stream at its token's expiry, so one close to it is not
/// kept for a request it could cut off.
#[tokio::test]
async fn a_stream_near_its_expiry_is_not_used_again() -> Result<()> {
    let (broker, connection) = GroupBroker::connect(1024, 1).await?;
    let lasting = connection.with_identity_token("t1", token_for(600)).await?;
    let expiring = connection.with_identity_token("t1", token_for(10)).await?;
    for _ in 0..2 {
        ack(&lasting, "lasting").await?;
        ack(&expiring, "expiring").await?;
    }
    let streams = broker.seen.streams();
    let carried = |group: &str| {
        streams
            .iter()
            .filter(|stream| stream.groups[0] == group)
            .count()
    };
    assert_eq!((carried("lasting"), carried("expiring")), (1, 2));
    Ok(())
}
