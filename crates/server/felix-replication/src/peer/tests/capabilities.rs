//! Capability negotiation in both directions, and retired kinds refused as
//! they were before they were retired.

use std::sync::atomic::AtomicUsize;

use bytes::{Bytes, BytesMut};
use felix_storage::StorageId;
use felix_transport::{QuicClient, QuicServer, TransportConfig};
use felix_wire::internal::{
    FrameEnvelope, Hello, HelloOk, InternalHeader, Kind, PeerCapabilities, correlation_id_in,
};

use super::*;
use crate::peer::codec::{Incoming, read_frame, write_frame};
use crate::peer::{Incarnation, PeerIdentity};

/// A listener as a build from before capabilities: it knows kinds up to 26
/// and refuses the rest as unknown, which is all an older broker can do with
/// them.
struct OldBroker {
    addr: SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl OldBroker {
    const LAST_KNOWN_KIND: u16 = 26;

    async fn start(node_id: &'static str) -> Self {
        let server = QuicServer::bind(
            "127.0.0.1:0".parse().expect("addr"),
            crate::peer::tls::server_config(None, false).expect("server config"),
            config().quic_transport(),
        )
        .expect("bind");
        let addr = server.local_addr().expect("addr");
        let refused = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&refused);
        let task = tokio::spawn(async move {
            while let Ok(connection) = server.accept().await {
                let counted = Arc::clone(&counted);
                tokio::spawn(async move {
                    while let Ok((mut send, mut recv)) = connection.accept_bi().await {
                        let counted = Arc::clone(&counted);
                        tokio::spawn(async move {
                            while let Some((kind, frame)) = read_raw(&mut recv).await {
                                let answer = Self::answer(node_id, kind, frame, &counted);
                                if write_frame(&mut send, &answer).await.is_err() {
                                    return;
                                }
                            }
                        });
                    }
                });
            }
        });
        Self { addr, task }
    }

    fn answer(node_id: &str, kind: u16, frame: Bytes, refused: &AtomicUsize) -> InternalMessage {
        let correlation_id = correlation_id_in(&frame[InternalHeader::LEN..]).unwrap_or_default();
        if kind > Self::LAST_KNOWN_KIND {
            refused.fetch_add(1, Ordering::SeqCst);
            return InternalMessage::ForwardPublishError(
                felix_wire::internal::ForwardPublishError {
                    correlation_id,
                    code: ErrorCode::UnsupportedKind,
                    detail: format!("this broker does not know frame kind {kind}"),
                },
            );
        }
        match InternalMessage::decode(frame).expect("an old kind decodes") {
            InternalMessage::Hello(hello) => {
                assert!(hello.capabilities.is_none());
                InternalMessage::HelloOk(HelloOk {
                    correlation_id,
                    node_id: node_id.to_string(),
                    capabilities: None,
                    identity: None,
                    incarnation: None,
                    raft_layouts: None,
                    raft_control: None,
                })
            }
            _ => InternalMessage::ForwardPublishOk(ForwardPublishOk {
                correlation_id,
                first_offset: 1,
                last_offset: 1,
            }),
        }
    }

    fn stop(self) {
        self.task.abort();
    }
}

/// One frame, whatever its kind, or `None` once the stream ends.
async fn read_raw(recv: &mut quinn::RecvStream) -> Option<(u16, Bytes)> {
    let mut head = [0u8; InternalHeader::LEN];
    recv.read_exact(&mut head).await.ok()?;
    let envelope = FrameEnvelope::decode(&Bytes::copy_from_slice(&head)).ok()?;
    let mut frame = BytesMut::from(&head[..]);
    frame.resize(InternalHeader::LEN + envelope.length as usize, 0);
    recv.read_exact(&mut frame[InternalHeader::LEN..])
        .await
        .ok()?;
    Some((envelope.kind, frame.freeze()))
}

/// A listener that notes what its callers offer.
async fn listener_noting() -> (Listener, KnownCapabilities) {
    let known = KnownCapabilities::default();
    let server = Listener::bind_with_retry(PEER, Arc::new(CountingHandler::default()), &config())
        .await
        .with_known_capabilities(known.clone());
    let addr = server.local_addr().expect("addr");
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(server.serve(shutdown.clone()));
    (
        Listener {
            addr,
            shutdown,
            task,
        },
        known,
    )
}

/// **Two current brokers each learn what the other offers**, and neither
/// offers a retired bit. The dialler from the answer, the listener from the
/// offer.
#[tokio::test]
async fn two_current_brokers_learn_each_others_capabilities() {
    let (listener, noted) = listener_noting().await;
    let pool = pool(config());

    let theirs = pool
        .capabilities(PEER, listener.addr)
        .await
        .expect("handshake");

    let offered = PeerCapabilities::FORWARD_OFFSETS
        .union(PeerCapabilities::FORWARD_INCARNATION)
        .union(PeerCapabilities::PING)
        .union(PeerCapabilities::RECORD_HEADERS)
        .union(PeerCapabilities::SEQUENCED_FORWARDS)
        .union(PeerCapabilities::PLAIN_SEQUENCED_FORWARDS)
        .union(PeerCapabilities::RECORD_SEQUENCED_FORWARDS)
        .union(PeerCapabilities::RAFT_FORWARD_INCARNATION);
    assert_eq!(theirs, offered);
    assert_eq!(pool.known_capabilities().get(PEER), Some(offered));
    // A caller reads an identity whether or not it gives one, replaces
    // streams it gets no answer on, and reads a refusal's reason and a Raft
    // listener's layouts.
    assert_eq!(
        noted.get("broker-a"),
        Some(
            offered
                .union(PeerCapabilities::STORAGE_IDENTITY)
                .union(PeerCapabilities::NODE_INCARNATION)
                .union(PeerCapabilities::LANE_RENEWAL)
                .union(PeerCapabilities::REFUSAL_REASONS)
                .union(PeerCapabilities::RAFT_LAYOUTS)
        )
    );
    for retired in felix_wire::internal::RETIRED_CAPABILITY_BITS {
        let bit = PeerCapabilities::from_bits(1 << retired.bit);
        assert!(!theirs.contains(bit), "{} is offered", retired.name);
        assert!(
            !noted.get("broker-a").expect("noted").contains(bit),
            "{} is offered",
            retired.name
        );
    }

    pool.shutdown().await;
    listener.stop().await;
}

fn storage_id() -> StorageId {
    StorageId::from_bytes([0xab; 16])
}

/// A current listener that answers with `storage_id()`.
async fn listener_with_identity() -> Listener {
    let server = Listener::bind_with_retry(PEER, Arc::new(CountingHandler::default()), &config())
        .await
        .with_storage_identity(storage_id());
    let addr = server.local_addr().expect("addr");
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(server.serve(shutdown.clone()));
    Listener {
        addr,
        shutdown,
        task,
    }
}

/// **Two current brokers: the dialler learns the other's storage identity.**
#[tokio::test]
async fn a_current_broker_learns_the_storage_identity_it_dialled() {
    let listener = listener_with_identity().await;
    let pool = pool(config());

    assert_eq!(
        pool.identity(PEER, listener.addr).await.expect("handshake"),
        PeerIdentity::storage(storage_id()),
    );
    assert!(
        pool.capabilities(PEER, listener.addr)
            .await
            .expect("handshake")
            .contains(PeerCapabilities::STORAGE_IDENTITY)
    );

    pool.shutdown().await;
    listener.stop().await;
}

/// **A caller that does not offer the bit gets today's answer, byte for
/// byte**: neither the bit nor the 16 bytes, whatever the listener has.
#[tokio::test]
async fn a_caller_without_the_bit_gets_neither_the_bit_nor_the_identity() {
    let listener = listener_with_identity().await;
    let client = QuicClient::bind(
        "127.0.0.1:0".parse().expect("addr"),
        crate::peer::tls::client_config(None, false).expect("client config"),
        TransportConfig::default(),
    )
    .expect("bind");
    let connection = client
        .connect(listener.addr, crate::peer::tls::INTERNAL_SERVER_NAME)
        .await
        .expect("connect");
    let (mut send, mut recv) = connection.open_bi().await.expect("open");

    let offered = config().capabilities();
    write_frame(
        &mut send,
        &InternalMessage::Hello(Hello {
            correlation_id: 5,
            node_id: "broker-old".to_string(),
            capabilities: Some(offered),
        }),
    )
    .await
    .expect("write");
    let (kind, frame) = read_raw(&mut recv).await.expect("an answer");
    assert_eq!(kind, Kind::HelloCapableOk as u16);
    let today = InternalMessage::HelloOk(HelloOk {
        correlation_id: 5,
        node_id: PEER.to_string(),
        capabilities: Some(offered),
        identity: None,
        incarnation: None,
        raft_layouts: None,
        raft_control: None,
    });
    assert_eq!(frame, today.encode().expect("encode"));

    connection.close(0u32.into(), b"done");
    listener.stop().await;
}

/// Answers nothing; states layouts 6 to 8.
struct Layouts;

#[async_trait::async_trait]
impl crate::peer::RaftHandler for Layouts {
    async fn answer(&self, _from: Option<Arc<str>>, body: Bytes) -> Bytes {
        body
    }

    fn layouts(&self) -> felix_wire::internal::RaftLayouts {
        felix_wire::internal::RaftLayouts::new(6, 8).expect("layouts")
    }
}

/// **A Raft listener states its layouts only to a caller that offered
/// `RAFT_LAYOUTS`.** A caller from before the bit gets the answer it always
/// had, byte for byte; a listener without Raft states none to anyone.
#[tokio::test]
async fn raft_layouts_travel_only_to_a_caller_that_offered_them() {
    let server = Listener::bind_with_retry(PEER, Arc::new(CountingHandler::default()), &config())
        .await
        .with_raft(Arc::new(Layouts));
    let addr = server.local_addr().expect("addr");
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(server.serve(shutdown.clone()));
    let listener = Listener {
        addr,
        shutdown,
        task,
    };
    let raft = config()
        .capabilities()
        .union(PeerCapabilities::RAFT)
        .union(PeerCapabilities::RAFT_BEATS)
        .union(PeerCapabilities::RAFT_BASE_PULL)
        .union(PeerCapabilities::RAFT_READ_POINT);

    let pool = pool(config());
    let offer = pool
        .raft_offer(PEER, listener.addr)
        .await
        .expect("handshake");
    assert_eq!(
        offer.capabilities,
        raft.union(PeerCapabilities::RAFT_LAYOUTS)
    );
    assert_eq!(offer.layouts, felix_wire::internal::RaftLayouts::new(6, 8));
    pool.shutdown().await;

    let client = QuicClient::bind(
        "127.0.0.1:0".parse().expect("addr"),
        crate::peer::tls::client_config(None, false).expect("client config"),
        TransportConfig::default(),
    )
    .expect("bind");
    let connection = client
        .connect(listener.addr, crate::peer::tls::INTERNAL_SERVER_NAME)
        .await
        .expect("connect");
    let (mut send, mut recv) = connection.open_bi().await.expect("open");
    let offered = config().capabilities();
    write_frame(
        &mut send,
        &InternalMessage::Hello(Hello {
            correlation_id: 5,
            node_id: "broker-old".to_string(),
            capabilities: Some(offered),
        }),
    )
    .await
    .expect("write");
    let (_, frame) = read_raw(&mut recv).await.expect("an answer");
    let before = InternalMessage::HelloOk(HelloOk {
        correlation_id: 5,
        node_id: PEER.to_string(),
        capabilities: Some(raft),
        identity: None,
        incarnation: None,
        raft_layouts: None,
        raft_control: None,
    });
    assert_eq!(frame, before.encode().expect("encode"));
    connection.close(0u32.into(), b"done");
    listener.stop().await;

    // Without Raft there are no layouts to state, whatever the caller offers.
    let plain = Listener::start(PEER, Arc::new(CountingHandler::default())).await;
    let pool = super::pool(config());
    let offer = pool.raft_offer(PEER, plain.addr).await.expect("handshake");
    assert!(!offer.capabilities.contains(PeerCapabilities::RAFT_LAYOUTS));
    assert_eq!(offer.layouts, None);
    pool.shutdown().await;
    plain.stop().await;
}

/// A current listener that answers with `storage_id()` and the incarnation
/// the returned sender holds.
async fn listener_with_incarnation(
    incarnation: Option<u64>,
) -> (Listener, tokio::sync::watch::Sender<Option<u64>>) {
    let (registered, watched) = tokio::sync::watch::channel(incarnation);
    let server = Listener::bind_with_retry(PEER, Arc::new(CountingHandler::default()), &config())
        .await
        .with_storage_identity(storage_id())
        .with_node_incarnation(watched);
    let addr = server.local_addr().expect("addr");
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(server.serve(shutdown.clone()));
    let listener = Listener {
        addr,
        shutdown,
        task,
    };
    (listener, registered)
}

/// **The incarnation travels only to a caller that offered the bit.** A
/// current caller reads it beside the storage identity; one that predates
/// the bit gets the answer it always had, byte for byte.
#[tokio::test]
async fn the_incarnation_travels_only_to_a_caller_that_offered_it() {
    let (listener, _registered) = listener_with_incarnation(Some(7)).await;
    let pool = pool(config());
    assert_eq!(
        pool.identity(PEER, listener.addr).await.expect("handshake"),
        PeerIdentity {
            storage: Some(storage_id()),
            incarnation: Incarnation::At(7),
        },
    );
    pool.shutdown().await;

    let client = QuicClient::bind(
        "127.0.0.1:0".parse().expect("addr"),
        crate::peer::tls::client_config(None, false).expect("client config"),
        TransportConfig::default(),
    )
    .expect("bind");
    let connection = client
        .connect(listener.addr, crate::peer::tls::INTERNAL_SERVER_NAME)
        .await
        .expect("connect");
    let (mut send, mut recv) = connection.open_bi().await.expect("open");
    let offered = config()
        .capabilities()
        .union(PeerCapabilities::STORAGE_IDENTITY);
    write_frame(
        &mut send,
        &InternalMessage::Hello(Hello {
            correlation_id: 5,
            node_id: "broker-old".to_string(),
            capabilities: Some(offered),
        }),
    )
    .await
    .expect("write");
    let (_, frame) = read_raw(&mut recv).await.expect("an answer");
    let today = InternalMessage::HelloOk(HelloOk {
        correlation_id: 5,
        node_id: PEER.to_string(),
        capabilities: Some(offered),
        identity: Some(storage_id().to_bytes()),
        incarnation: None,
        raft_layouts: None,
        raft_control: None,
    });
    assert_eq!(frame, today.encode().expect("encode"));

    connection.close(0u32.into(), b"done");
    listener.stop().await;
}

/// **A registration closes the connections answered before it**, so a
/// caller that learned "not registered yet" learns the incarnation by
/// dialling again rather than keeping the old answer for good.
#[tokio::test]
async fn a_registration_closes_the_connections_answered_before_it() {
    let (listener, registered) = listener_with_incarnation(None).await;
    let pool = pool(config());
    assert_eq!(
        pool.identity(PEER, listener.addr)
            .await
            .expect("handshake")
            .incarnation,
        Incarnation::Unregistered,
    );

    registered.send_replace(Some(3));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let seen = pool
            .identity(PEER, listener.addr)
            .await
            .map(|identity| identity.incarnation);
        if seen.as_ref().ok() == Some(&Incarnation::At(3)) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "still on the connection from before the registration: {seen:?}",
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    pool.shutdown().await;
    listener.stop().await;
}

/// **A broker from before 0.8 is refused at the handshake.** It refuses the
/// capable `Hello`, and greeting it the old way would leave a peer without
/// the baseline every forward now assumes.
#[tokio::test]
async fn a_broker_from_before_the_baseline_is_refused() {
    let old = OldBroker::start(PEER).await;
    let pool = pool(config());
    let err = pool
        .identity(PEER, old.addr)
        .await
        .expect_err("an old broker is no peer");
    assert!(err.to_string().contains("predates 0.8"), "{err}");
    pool.shutdown().await;
    old.stop();
}

/// **A 0.8 preview owner, which offers the baseline and no more, is still a
/// peer**, so a roll from a preview is not cut off by
/// `RAFT_FORWARD_INCARNATION`. A forward that names an incarnation reaches
/// it too.
#[tokio::test]
async fn an_owner_without_the_raft_incarnation_check_is_still_forwarded_to() {
    let server = QuicServer::bind(
        "127.0.0.1:0".parse().expect("addr"),
        crate::peer::tls::server_config(None, false).expect("server config"),
        config().quic_transport(),
    )
    .expect("bind");
    let addr = server.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let connection = server.accept().await.expect("accept");
        while let Ok((mut send, mut recv)) = connection.accept_bi().await {
            tokio::spawn(async move {
                while let Some((_, frame)) = read_raw(&mut recv).await {
                    let message = InternalMessage::decode(frame).expect("decodes");
                    let correlation_id = message.correlation_id();
                    let answer = match message {
                        InternalMessage::Hello(_) => InternalMessage::HelloOk(HelloOk {
                            correlation_id,
                            node_id: PEER.to_string(),
                            capabilities: Some(PeerCapabilities::BASELINE),
                            identity: None,
                            incarnation: None,
                            raft_layouts: None,
                            raft_control: None,
                        }),
                        _ => InternalMessage::ForwardPublishOk(ForwardPublishOk {
                            correlation_id,
                            first_offset: 1,
                            last_offset: 1,
                        }),
                    };
                    if write_frame(&mut send, &answer).await.is_err() {
                        return;
                    }
                }
            });
        }
    });

    let pool = pool(config());
    let theirs = pool.capabilities(PEER, addr).await.expect("handshake");
    assert!(!theirs.contains(PeerCapabilities::RAFT_FORWARD_INCARNATION));
    let mut named = forward();
    let InternalMessage::ForwardPublish(publish) = &mut named else {
        panic!("not a publish");
    };
    publish.shard.incarnation = Some(7);
    let answer = pool.request(PEER, addr, named).await.expect("answered");
    assert!(matches!(answer, InternalMessage::ForwardPublishOk(_)));
    pool.shutdown().await;
    task.abort();
}

/// **A listener answers a caller that offers a bit it does not know**, as a
/// 0.8 preview must for a bit added since.
#[tokio::test]
async fn an_unknown_capability_bit_does_not_fail_the_handshake() {
    let (listener, noted) = listener_noting().await;
    let client = QuicClient::bind(
        "127.0.0.1:0".parse().expect("addr"),
        crate::peer::tls::client_config(None, false).expect("client config"),
        TransportConfig::default(),
    )
    .expect("bind");
    let connection = client
        .connect(listener.addr, crate::peer::tls::INTERNAL_SERVER_NAME)
        .await
        .expect("connect");
    let (mut send, mut recv) = connection.open_bi().await.expect("open");
    let offered = PeerCapabilities::BASELINE.union(PeerCapabilities::from_bits(1 << 63));
    let hello = InternalMessage::Hello(Hello {
        correlation_id: 5,
        node_id: "broker-new".to_string(),
        capabilities: Some(offered),
    });
    write_frame(&mut send, &hello).await.expect("write");
    let (kind, _) = read_raw(&mut recv).await.expect("an answer");
    assert_eq!(kind, Kind::HelloCapableOk as u16);
    assert_eq!(noted.get("broker-new"), Some(offered));

    connection.close(0u32.into(), b"done");
    listener.stop().await;
}

/// **A responder that gives no identity reads as `None`.**
#[tokio::test]
async fn a_responder_without_an_identity_gives_none() {
    let (listener, _noted) = listener_noting().await;
    let pool = super::pool(config());
    assert_eq!(
        pool.identity(PEER, listener.addr).await.expect("handshake"),
        PeerIdentity::default()
    );
    pool.shutdown().await;
    listener.stop().await;
}

/// **An older broker dialling this one is answered as it expects** -- the
/// original `HelloOk`, which is all it can read -- and noted as having none
/// of the capabilities.
#[tokio::test]
async fn an_older_broker_dialling_in_is_answered_the_old_way() {
    let (listener, noted) = listener_noting().await;
    let client = QuicClient::bind(
        "127.0.0.1:0".parse().expect("addr"),
        crate::peer::tls::client_config(None, false).expect("client config"),
        TransportConfig::default(),
    )
    .expect("bind");
    let connection = client
        .connect(listener.addr, crate::peer::tls::INTERNAL_SERVER_NAME)
        .await
        .expect("connect");
    let (mut send, mut recv) = connection.open_bi().await.expect("open");

    write_frame(
        &mut send,
        &InternalMessage::Hello(Hello {
            correlation_id: 5,
            node_id: "broker-old".to_string(),
            capabilities: None,
        }),
    )
    .await
    .expect("write");
    let (kind, _) = read_raw(&mut recv).await.expect("an answer");

    assert_eq!(
        kind,
        Kind::HelloOk as u16,
        "an older broker cannot read any other answer",
    );
    assert_eq!(noted.get("broker-old"), Some(PeerCapabilities::NONE));

    connection.close(0u32.into(), b"done");
    listener.stop().await;
}

/// **A broker offers `CLIENT_CERTS` only when it binds token subjects to
/// client certificates**, so a forwarder wraps a forward in the client's
/// chain only for an owner that checks it, and every other owner gets frames
/// as before.
#[test]
fn client_certs_are_offered_only_by_a_broker_that_binds_subjects() {
    for client_certs in [true, false] {
        let config = PeerTransportConfig {
            client_certs,
            ..PeerTransportConfig::default()
        };
        assert_eq!(
            config
                .capabilities()
                .contains(PeerCapabilities::CLIENT_CERTS),
            client_certs
        );
        assert_eq!(
            config
                .outgoing_capabilities()
                .contains(PeerCapabilities::CLIENT_CERTS),
            client_certs
        );
    }
    assert!(
        !PeerTransportConfig::default()
            .capabilities()
            .contains(PeerCapabilities::CLIENT_CERTS)
    );
}

/// A frame of `kind` whose body is `correlation_id` and then `rest`, built by
/// hand because this build has no type for a retired kind.
pub(super) fn raw_frame(kind: u16, correlation_id: u64, rest: &[u8]) -> Bytes {
    let mut body = BytesMut::new();
    body.extend_from_slice(&correlation_id.to_be_bytes());
    body.extend_from_slice(rest);
    let mut frame = BytesMut::new();
    frame.extend_from_slice(&felix_wire::internal::INTERNAL_MAGIC.to_be_bytes());
    frame.extend_from_slice(&felix_wire::internal::INTERNAL_VERSION.to_be_bytes());
    frame.extend_from_slice(&kind.to_be_bytes());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    frame.freeze()
}

/// **A retired kind is refused as it was before it was retired, and the
/// stream reads on.** A replication request as `Unavailable`, an answer sent
/// as a request as `Malformed`, an election kind as `UnsupportedKind`, each
/// against its own correlation id, bare or inside an incarnation envelope.
/// The handler never sees one.
#[tokio::test]
async fn a_retired_kind_is_refused_as_before_and_the_stream_reads_on() {
    use quinn::SendStream;

    let (listener, _noted) = listener_noting().await;
    let client = QuicClient::bind(
        "127.0.0.1:0".parse().expect("addr"),
        crate::peer::tls::client_config(None, false).expect("client config"),
        TransportConfig::default(),
    )
    .expect("bind");
    let connection = client
        .connect(listener.addr, crate::peer::tls::INTERNAL_SERVER_NAME)
        .await
        .expect("connect");
    super::lanes::greet(&connection, None).await;
    let (mut send, mut recv): (SendStream, _) = connection.open_bi().await.expect("open");

    // The incarnation envelope: correlation id, incarnation, inner kind, then
    // the inner body, which starts with the same correlation id.
    let mut enveloped = Vec::new();
    enveloped.extend_from_slice(&3u64.to_be_bytes());
    enveloped.extend_from_slice(&29u16.to_be_bytes());
    enveloped.extend_from_slice(&4u64.to_be_bytes());
    enveloped.extend_from_slice(b"rest of a fence");
    let cases = [
        (raw_frame(7, 1, b"records"), 1, ErrorCode::Unavailable),
        (raw_frame(30, 2, b"answer"), 2, ErrorCode::Malformed),
        (raw_frame(43, 3, b"pre-vote"), 3, ErrorCode::UnsupportedKind),
        (
            raw_frame(Kind::Incarnated as u16, 4, &enveloped),
            4,
            ErrorCode::Unavailable,
        ),
    ];
    for (frame, id, code) in cases {
        send.write_all(&frame).await.expect("write");
        let Incoming::Message(InternalMessage::ForwardPublishError(refusal)) =
            read_frame(&mut recv).await.expect("read")
        else {
            panic!("expected kind {} to be refused", frame[7]);
        };
        assert_eq!((refusal.correlation_id, refusal.code), (id, code));
        let expected =
            felix_wire::internal::retired_kind(if frame[7] == 40 { 29 } else { frame[7].into() })
                .expect("retired")
                .refuse(id);
        assert_eq!(InternalMessage::ForwardPublishError(refusal), expected);
    }
    write_frame(
        &mut send,
        &InternalMessage::Ping(felix_wire::internal::Ping { correlation_id: 9 }),
    )
    .await
    .expect("write");
    let Incoming::Message(InternalMessage::Pong(pong)) = read_frame(&mut recv).await.expect("read")
    else {
        panic!("the stream did not read on");
    };
    assert_eq!(pong.correlation_id, 9);

    connection.close(0u32.into(), b"done");
    listener.stop().await;
}

/// **A listener with a Raft control listener names it only to a caller that
/// offered `RAFT_CONTROL_PORT`.** A caller from before the bit gets the
/// answer it always had, byte for byte (#3808).
#[tokio::test]
async fn the_control_port_travels_only_to_a_caller_that_offered_it() {
    let control = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("control runtime");
    let server = Listener::bind_with_retry(PEER, Arc::new(CountingHandler::default()), &config())
        .await
        .with_raft(Arc::new(Layouts))
        .with_control_listener(control.handle().clone())
        .expect("control listener");
    let addr = server.local_addr().expect("addr");
    let control_port = server
        .control_addr()
        .expect("control")
        .expect("addr")
        .port();
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(server.serve(shutdown.clone()));
    let listener = Listener {
        addr,
        shutdown,
        task,
    };
    let raft = config()
        .capabilities()
        .union(PeerCapabilities::RAFT)
        .union(PeerCapabilities::RAFT_BEATS)
        .union(PeerCapabilities::RAFT_BASE_PULL)
        .union(PeerCapabilities::RAFT_READ_POINT);

    let client = QuicClient::bind(
        "127.0.0.1:0".parse().expect("addr"),
        crate::peer::tls::client_config(None, false).expect("client config"),
        TransportConfig::default(),
    )
    .expect("bind");
    for (correlation_id, asks) in [(5, false), (6, true)] {
        let connection = client
            .connect(listener.addr, crate::peer::tls::INTERNAL_SERVER_NAME)
            .await
            .expect("connect");
        let (mut send, mut recv) = connection.open_bi().await.expect("open");
        let offered = match asks {
            true => config()
                .capabilities()
                .union(PeerCapabilities::RAFT_CONTROL_PORT),
            false => config().capabilities(),
        };
        write_frame(
            &mut send,
            &InternalMessage::Hello(Hello {
                correlation_id,
                node_id: "broker-a".to_string(),
                capabilities: Some(offered),
            }),
        )
        .await
        .expect("write");
        let (_, frame) = read_raw(&mut recv).await.expect("an answer");
        let expected = InternalMessage::HelloOk(HelloOk {
            correlation_id,
            node_id: PEER.to_string(),
            capabilities: Some(match asks {
                true => raft.union(PeerCapabilities::RAFT_CONTROL_PORT),
                false => raft,
            }),
            identity: None,
            incarnation: None,
            raft_layouts: None,
            raft_control: asks.then_some(felix_wire::internal::RaftControl {
                listener: addr.port(),
                port: control_port,
            }),
        });
        assert_eq!(frame, expected.encode().expect("encode"), "asks {asks}");
        connection.close(0u32.into(), b"done");
    }
    listener.stop().await;
    control.shutdown_background();
}
