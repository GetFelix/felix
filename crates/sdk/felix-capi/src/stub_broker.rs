//! A broker that speaks just enough of the wire protocol to fail on cue, so
//! the exported functions can be tested against faults a real broker only
//! produces by accident.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use bytes::Bytes;
use felix_transport::{QuicConnection, QuicServer, TransportConfig};
use felix_wire::{CursorErrorReason, Frame, FrameHeader, Message, StartPosition};
use rustls::pki_types::PrivatePkcs8KeyDer;

/// What to do with an acknowledged publish.
#[derive(Clone)]
pub(crate) enum OnPublish {
    /// Answer with this, under the request's own id.
    Answer(Message),
    /// Take the batch, drop every connection and accept no more.
    Vanish,
}

/// What follows a subscription's hello on its event stream. The function gets
/// the subscription id.
pub(crate) enum OnSubscribe {
    Send(fn(u64) -> Message),
    /// Drop every connection, still accepting new ones.
    Disconnect,
    /// The stream has [`TRIMMED_SHARDS`] shards. This one was trimmed below
    /// `oldest`, so it refuses an earlier start. Nothing is delivered.
    Trimmed {
        shard: u32,
        oldest: u64,
    },
}

/// What to do with a group request or head trim.
#[derive(Clone, Copy)]
pub(crate) enum OnGroup {
    /// Leave the request unanswered.
    Ignore,
    /// Take the request, drop every connection and accept no more.
    Vanish,
}

pub(crate) const TRIMMED_SHARDS: u32 = 3;

pub(crate) struct Script {
    pub(crate) publish: OnPublish,
    pub(crate) subscribe: OnSubscribe,
    pub(crate) group: OnGroup,
    /// Whether the stream has a log, so a subscription has offsets.
    pub(crate) durable: bool,
}

pub(crate) struct StubBroker {
    pub(crate) addr: SocketAddr,
    /// The certificate to trust, as a file for `ca_file`.
    pub(crate) ca_file: PathBuf,
    state: Arc<State>,
    _dir: tempfile::TempDir,
    _runtime: tokio::runtime::Runtime,
}

struct State {
    script: Script,
    records: AtomicUsize,
    subscriptions: AtomicU64,
    connections: Mutex<Vec<QuicConnection>>,
    gone: std::sync::atomic::AtomicBool,
}

impl StubBroker {
    pub(crate) fn start(script: Script) -> Self {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let ca_file = dir.path().join("ca.pem");
        std::fs::write(&ca_file, cert.cert.pem()).unwrap();
        let key = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
        let config =
            quinn::ServerConfig::with_single_cert(vec![cert.cert.der().clone()], key.into())
                .unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let state = Arc::new(State {
            script,
            records: AtomicUsize::new(0),
            subscriptions: AtomicU64::new(1),
            connections: Mutex::new(Vec::new()),
            gone: false.into(),
        });
        let server = {
            let _enter = runtime.enter();
            QuicServer::bind(
                "127.0.0.1:0".parse().unwrap(),
                config,
                TransportConfig::default(),
            )
            .unwrap()
        };
        let addr = server.local_addr().unwrap();
        let serving = Arc::clone(&state);
        runtime.spawn(async move {
            while let Some(incoming) = server.accept_incoming().await {
                if serving.gone.load(Ordering::SeqCst) {
                    incoming.refuse();
                    continue;
                }
                let Ok(connection) = incoming.accept().await else {
                    continue;
                };
                serving.connections.lock().unwrap().push(connection.clone());
                let state = Arc::clone(&serving);
                tokio::spawn(async move {
                    while let Ok((send, recv)) = connection.accept_bi().await {
                        tokio::spawn(serve(Arc::clone(&state), connection.clone(), send, recv));
                    }
                });
            }
        });
        Self {
            addr,
            ca_file,
            state,
            _dir: dir,
            _runtime: runtime,
        }
    }

    /// Records received, whatever they were answered with.
    pub(crate) fn records(&self) -> usize {
        self.state.records.load(Ordering::SeqCst)
    }
}

impl State {
    fn disconnect(&self) {
        for connection in self.connections.lock().unwrap().drain(..) {
            connection.close(9u32.into(), b"dropped");
        }
    }
}

async fn serve(
    state: Arc<State>,
    connection: QuicConnection,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
) -> Result<()> {
    while let Some(frame) = read_frame(&mut recv).await? {
        let flags = frame.header.flags;
        if flags & felix_wire::FLAG_BINARY_PUBLISH_ACKED != 0 {
            let batch = felix_wire::binary::decode_acked_publish_batch(&frame)?;
            state
                .records
                .fetch_add(batch.batch.payloads.len(), Ordering::SeqCst);
            match &state.script.publish {
                OnPublish::Answer(answer) => {
                    send.write_all(&ack(batch.request_id, answer)?).await?;
                }
                OnPublish::Vanish => {
                    state.gone.store(true, Ordering::SeqCst);
                    state.disconnect();
                }
            }
            continue;
        }
        if flags & felix_wire::FLAG_BINARY_PUBLISH_BATCH != 0 {
            let batch = felix_wire::binary::decode_publish_batch(&frame)?;
            state
                .records
                .fetch_add(batch.payloads.len(), Ordering::SeqCst);
            continue;
        }
        let answer = match Message::decode(frame)? {
            Message::Auth { client_flags, .. } => {
                let (server_flags, server_flags_ext) = felix_wire::answer_flags(
                    felix_wire::KNOWN_FLAGS,
                    felix_wire::BROKER_BASELINE_FLAGS_EXT,
                    client_flags.unwrap_or(0),
                );
                let (group_features, group_features_hi) = match state.script.group {
                    OnGroup::Ignore => (0, 0),
                    OnGroup::Vanish => (
                        felix_wire::FEATURE_CONSUMER_GROUP | felix_wire::FEATURE_GROUP_ADMIN,
                        felix_wire::FEATURE_HEAD_TRIM,
                    ),
                };
                Message::AuthOk {
                    server_flags: server_flags | felix_wire::BROKER_BASELINE_FLAGS,
                    server_features: Some(
                        felix_wire::BROKER_BASELINE_FEATURES
                            | felix_wire::FEATURE_ERROR_CODES
                            | felix_wire::FEATURE_STREAM_SHARDS
                            | felix_wire::FEATURE_SHARD_OWNERS
                            | felix_wire::FEATURE_EXTENDED
                            | group_features,
                    ),
                    server_features_hi: Some(
                        felix_wire::BROKER_BASELINE_FEATURES_HI | group_features_hi,
                    ),
                    server_flags_ext,
                    listener_ports: None,
                    publish_window: None,
                }
            }
            Message::ProducerInit { request_id } => Message::ProducerInitOk {
                request_id,
                producer_id: 1,
            },
            Message::StreamShards { request_id, .. } => Message::StreamShardsView {
                shards: match state.script.subscribe {
                    OnSubscribe::Trimmed { .. } => TRIMMED_SHARDS,
                    _ => 1,
                },
                request_id,
                routing: None,
                ack_durability: None,
            },
            Message::ShardOwners { request_id, .. } => Message::ShardOwnersView {
                owners: Vec::new(),
                request_id,
            },
            Message::Subscribe { start, shard, .. } => {
                let from = match start {
                    Some(StartPosition::Offset(from)) => from,
                    _ => 0,
                };
                if let OnSubscribe::Trimmed { shard: at, oldest } = state.script.subscribe
                    && shard.unwrap_or(0) == at
                    && from < oldest
                {
                    let refusal = Message::SubscribeCursorError {
                        reason: CursorErrorReason::TooOld,
                        requested: from,
                        available: oldest,
                        trim_headers: None,
                    };
                    write(&mut send, refusal).await?;
                    continue;
                }
                let id = state.subscriptions.fetch_add(1, Ordering::SeqCst);
                let offset = state.script.durable.then_some(from);
                let subscribed = Message::Subscribed {
                    subscription_id: id,
                    start_offset: offset,
                    live_offset: offset,
                    queue_capacity: None,
                };
                write(&mut send, subscribed).await?;
                let mut events = connection.open_uni().await?;
                let hello = Message::EventStreamHello {
                    subscription_id: id,
                };
                write(&mut events, hello).await?;
                match state.script.subscribe {
                    OnSubscribe::Send(message) => {
                        write(&mut events, message(id)).await?;
                        events.finish()?;
                    }
                    OnSubscribe::Disconnect => {
                        // Long enough for the subscribe to complete first.
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        state.disconnect();
                    }
                    OnSubscribe::Trimmed { .. } => {
                        // Dropping the stream would end the subscription.
                        let connection = connection.clone();
                        tokio::spawn(async move {
                            connection.closed().await;
                            drop(events);
                        });
                    }
                }
                continue;
            }
            Message::GroupAck { .. } | Message::GroupPoll { .. } | Message::TrimBefore { .. } => {
                if matches!(state.script.group, OnGroup::Vanish) {
                    state.gone.store(true, Ordering::SeqCst);
                    state.disconnect();
                }
                continue;
            }
            _ => continue,
        };
        write(&mut send, answer).await?;
    }
    // The client finished its side; finishing ours is what lets it know
    // everything it sent was read.
    send.finish()?;
    Ok(())
}

async fn read_frame(recv: &mut quinn::RecvStream) -> Result<Option<Frame>> {
    let mut header = [0u8; FrameHeader::LEN];
    if recv.read_exact(&mut header).await.is_err() {
        return Ok(None);
    }
    let header = FrameHeader::decode(Bytes::copy_from_slice(&header))?;
    let mut payload = vec![0u8; header.length as usize];
    recv.read_exact(&mut payload).await?;
    Ok(Some(Frame {
        header,
        payload: payload.into(),
    }))
}

async fn write(send: &mut quinn::SendStream, message: Message) -> Result<()> {
    Ok(send.write_all(&message.encode()?.encode()).await?)
}

fn ack(request_id: u64, answer: &Message) -> Result<Bytes> {
    Ok(match answer {
        Message::PublishError {
            message,
            code: Some(code),
            retry,
            detail,
            ..
        } => felix_wire::binary::encode_publish_ack_bytes_detailed(
            request_id,
            Some(message),
            Some((code, retry.unwrap_or_else(|| code.default_retry()))),
            detail.as_ref(),
            None,
        )?,
        _ => felix_wire::binary::encode_publish_ack_bytes(request_id, None)?,
    })
}

mod tests;
