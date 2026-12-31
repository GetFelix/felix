//! A broker that answers every publish and subscribe with one scripted
//! message, and counts what it was sent.
//!
//! It advertises every frame flag and only `FEATURE_ERROR_CODES`,
//! `FEATURE_IDEMPOTENT_PRODUCER`, `FEATURE_STREAM_SHARDS` (every stream has
//! [`STREAM_SHARDS`]), `FEATURE_ATOMIC_COMMIT`, `FEATURE_COUNTERS`,
//! `FEATURE_CONSUMER_GROUP` and `FEATURE_SHARD_OWNERS`
//! (answered from [`StubBroker::set_cache_owners`]), so a
//! [`Client`](crate::Client) skips discovery and sends its
//! publishes as acked binary batches, answered here with coded binary acks.
//! A subscribe the script answers with `Subscribed` gets an event stream,
//! held open for the life of the connection unless
//! [`StubBroker::set_events`] ends it with a lag or a move.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use bytes::BytesMut;
use felix_transport::{QuicConnection, QuicServer, TransportConfig};
use felix_wire::{Message, StartPosition};
use rustls::pki_types::CertificateDer;

use crate::frame_io::{read_frame_into_with_limit, write_message};
use crate::test_support::build_server_config;

/// The answer to one request, given its request id (0 for a subscribe).
type Script = Arc<dyn Fn(u64) -> Message + Send + Sync>;

/// What a subscription's event stream carries, given the shard and start it
/// asked for. A stream that ends with `subscription_lagged` is finished after
/// it, as a broker does.
type EventScript = Arc<dyn Fn(Option<u32>, Option<StartPosition>) -> Vec<Message> + Send + Sync>;

/// Optional per-subscribe answer overriding the stub's default script.
type SubscribeReply =
    Arc<dyn Fn(Option<u32>, Option<StartPosition>) -> Option<Message> + Send + Sync>;

/// The shard and start position a subscribe asked for.
pub(super) type SubscribeStart = (Option<u32>, Option<StartPosition>);

/// An idempotent batch's routing key and sequence.
pub(super) type Sequenced = (Option<bytes::Bytes>, u64);

/// An acked batch as the broker received it: its routing key and payloads.
pub(super) type Received = (Option<bytes::Bytes>, Vec<bytes::Bytes>);

/// One acked batch that named its shard, or had a key, as it arrived at one
/// of several stubs keeping the same log.
#[derive(Clone, Debug)]
pub(super) struct Arrival {
    pub(super) listener: SocketAddr,
    /// The connection and QUIC stream it came on: one per writer.
    pub(super) writer: (u64, u64),
    pub(super) shard: Option<u32>,
    pub(super) key: Option<bytes::Bytes>,
    pub(super) payload: bytes::Bytes,
    /// How many shards the stream had when it was accepted.
    pub(super) width: u32,
}

/// What several stubs were sent, in one order.
pub(super) type Arrivals = Arc<Mutex<Vec<Arrival>>>;

/// The `client_flags` and `client_flags_ext` an `Auth` offered.
pub(super) type Offered = (Option<u16>, Option<u32>);

/// A JSON publish or commit naming its shard, as the broker received it.
pub(super) type Named = (&'static str, Option<u32>, Vec<Vec<u8>>);

/// How many shards every stream has here, by modulo.
pub(super) const STREAM_SHARDS: u32 = 4;

pub(super) struct StubBroker {
    pub(super) addr: SocketAddr,
    seen: Seen,
    connections: Arc<Mutex<Vec<QuicConnection>>>,
    accepted: Arc<tokio::sync::watch::Sender<usize>>,
    /// Refuse every new connection, as an address nothing listens on does.
    refusing: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl StubBroker {
    /// A stub with its own certificate, returned for the client to trust.
    pub(super) fn start(
        script: impl Fn(u64) -> Message + Send + Sync + 'static,
    ) -> Result<(Self, CertificateDer<'static>)> {
        let (server_config, cert) = build_server_config()?;
        Ok((Self::start_with(server_config, script)?, cert))
    }

    /// A stub sharing a certificate with another, so one client trusts both.
    pub(super) fn start_with(
        server_config: quinn::ServerConfig,
        script: impl Fn(u64) -> Message + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::start_limited(
            server_config,
            TransportConfig::default().max_streams,
            script,
        )
    }

    /// A stub granting each connection `max_streams` concurrent streams.
    pub(super) fn start_limited(
        server_config: quinn::ServerConfig,
        max_streams: u16,
        script: impl Fn(u64) -> Message + Send + Sync + 'static,
    ) -> Result<Self> {
        let transport = TransportConfig {
            max_streams,
            ..TransportConfig::default()
        };
        Self::start_transport(server_config, transport, script)
    }

    /// A stub with transport settings of its own.
    pub(super) fn start_transport(
        server_config: quinn::ServerConfig,
        transport: TransportConfig,
        script: impl Fn(u64) -> Message + Send + Sync + 'static,
    ) -> Result<Self> {
        let server = QuicServer::bind("127.0.0.1:0".parse()?, server_config, transport)?;
        let addr = server.local_addr()?;
        let seen = Seen::default();
        let script: Script = Arc::new(script);
        let connections = Arc::new(Mutex::new(Vec::new()));
        let counts = seen.clone();
        let kept = Arc::clone(&connections);
        let accepted = Arc::new(tokio::sync::watch::channel(0).0);
        let count = Arc::clone(&accepted);
        let refusing = Arc::new(AtomicBool::new(false));
        let refuse = Arc::clone(&refusing);
        let task = tokio::spawn(async move {
            while let Some(incoming) = server.accept_incoming().await {
                if refuse.load(Ordering::SeqCst) {
                    counts.refused.fetch_add(1, Ordering::SeqCst);
                    incoming.refuse();
                    continue;
                }
                let Ok(connection) = incoming.accept().await else {
                    continue;
                };
                kept.lock().unwrap().push(connection.clone());
                count.send_modify(|count| *count += 1);
                let script = Arc::clone(&script);
                let counts = counts.clone();
                tokio::spawn(async move {
                    while let Ok((send, recv)) = connection.accept_bi().await {
                        let script = Arc::clone(&script);
                        let counts = counts.clone();
                        tokio::spawn(serve_stream(connection.clone(), send, recv, script, counts));
                    }
                });
            }
        });
        Ok(Self {
            addr,
            seen,
            connections,
            accepted,
            refusing,
            task,
        })
    }

    /// Every acked batch it was sent, refused or not, in arrival order.
    pub(super) fn batches(&self) -> Vec<Received> {
        self.seen.batches.lock().unwrap().clone()
    }

    /// Every JSON `publish_batch`, `commit`, `publish_if` and `state_get` it was sent, with the shard
    /// each named, in arrival order.
    pub(super) fn named(&self) -> Vec<Named> {
        self.seen.named.lock().unwrap().clone()
    }

    /// Advertise `FEATURE_HEAD_TRIM` to streams authenticated from now on.
    pub(super) fn honour_head_trim(&self) {
        self.seen.head_trim.store(true, Ordering::SeqCst);
    }

    /// Answer `EXT_RECORD_HEADERS` to streams authenticated from now on.
    pub(super) fn honour_record_headers(&self) {
        self.seen.record_headers.store(true, Ordering::SeqCst);
    }

    /// The record headers blocks of every acked batch, in arrival order. A
    /// batch that carried none is an empty list.
    pub(super) fn blocks(&self) -> Vec<Vec<Option<bytes::Bytes>>> {
        self.seen.blocks.lock().unwrap().clone()
    }

    /// What every `Auth` offered, in arrival order.
    pub(super) fn offers(&self) -> Vec<Offered> {
        self.seen.offers.lock().unwrap().clone()
    }

    pub(super) fn publishes(&self) -> usize {
        self.seen.publishes.load(Ordering::SeqCst)
    }

    /// Script what each subscription's event stream sends after its hello.
    pub(super) fn set_events(
        &self,
        events: impl Fn(Option<u32>, Option<StartPosition>) -> Vec<Message> + Send + Sync + 'static,
    ) {
        *self.seen.events.lock().unwrap() = Some(Arc::new(events));
    }

    /// Override the answer to each subscribe based on its shard and start.
    /// Returning `None` falls back to the stub's default script.
    pub(super) fn set_subscribe_reply(
        &self,
        reply: impl Fn(Option<u32>, Option<StartPosition>) -> Option<Message> + Send + Sync + 'static,
    ) {
        *self.seen.subscribe_reply.lock().unwrap() = Some(Arc::new(reply));
    }

    /// The shard and start position of each subscribe, in arrival order.
    pub(super) fn subscribe_starts(&self) -> Vec<SubscribeStart> {
        self.seen.starts.lock().unwrap().clone()
    }

    pub(super) fn subscribes(&self) -> usize {
        self.seen.subscribes.load(Ordering::SeqCst)
    }

    /// The shard each subscribe asked for, in order; `None` is unset.
    pub(super) fn subscribed_shards(&self) -> Vec<Option<u32>> {
        self.seen.shards.lock().unwrap().clone()
    }

    /// The routing key of each idempotent batch and the id of the QUIC stream
    /// it arrived on, in order.
    pub(super) fn batch_streams(&self) -> Vec<Sequenced> {
        self.seen.batch_streams.lock().unwrap().clone()
    }

    /// The routing key and sequence of each idempotent batch, in order.
    pub(super) fn sequences(&self) -> Vec<Sequenced> {
        self.seen.sequences.lock().unwrap().clone()
    }

    /// How many streams authenticated with `token`.
    pub(super) fn streams_for(&self, token: &str) -> usize {
        self.seen
            .tokens
            .lock()
            .unwrap()
            .iter()
            .filter(|presented| *presented == token)
            .count()
    }

    /// Take each cache request from now on and drop its stream without an
    /// answer.
    pub(super) fn leave_cache_unanswered(&self) {
        self.seen.cache_unanswered.store(true, Ordering::SeqCst);
    }

    /// Undo [`Self::leave_cache_unanswered`].
    pub(super) fn answer_cache(&self) {
        self.seen.cache_unanswered.store(false, Ordering::SeqCst);
    }

    /// Take each group request and head trim from now on and drop its stream
    /// without an answer.
    pub(super) fn leave_group_unanswered(&self) {
        self.seen.group_unanswered.store(true, Ordering::SeqCst);
    }

    /// While this is set, keep a stream that is to be dropped by
    /// [`Self::leave_cache_unanswered`].
    pub(super) fn hold_cache(&self, held: bool) {
        self.seen.cache_held.send_replace(held);
    }

    /// Hold the answer to every `Auth` while this is set.
    pub(super) fn hold_auth(&self, held: bool) {
        self.seen.auth_held.send_replace(held);
    }

    /// Close each publish stream in place of its next answer, leaving the
    /// connection up.
    pub(super) fn end_publish_streams(&self, ended: bool) {
        self.seen.publishes_ended.store(ended, Ordering::SeqCst);
    }

    /// Wait until it has accepted `count` connections.
    pub(super) async fn until_accepted(&self, count: usize) {
        let mut accepted = self.accepted.subscribe();
        let reached = accepted.wait_for(|accepted| *accepted >= count);
        reached.await.expect("the stub stopped");
    }

    /// Refuse a larger frame from now on without reading it, and stop reading
    /// its stream.
    pub(super) fn limit_frames(&self, bytes: usize) {
        self.seen.frame_limit.store(bytes, Ordering::SeqCst);
    }

    /// Cache requests it was sent.
    pub(super) fn cache_requests(&self) -> usize {
        self.seen.cache_requests.load(Ordering::SeqCst)
    }

    /// Group acks it was sent.
    pub(super) fn group_requests(&self) -> usize {
        self.seen.group_requests.load(Ordering::SeqCst)
    }

    /// What it answers `shard_owners` with, for any cache.
    pub(super) fn set_cache_owners(&self, owners: Vec<felix_wire::ShardOwner>) {
        *self.seen.cache_owners.lock().unwrap() = owners;
    }

    /// Client connections still open, however many clients hold them.
    pub(super) fn live_connections(&self) -> usize {
        self.connections
            .lock()
            .unwrap()
            .iter()
            .filter(|connection| connection.close_reason().is_none())
            .count()
    }

    /// Client connections ever accepted.
    pub(super) fn accepted_connections(&self) -> usize {
        self.connections.lock().unwrap().len()
    }

    /// Client connections refused while [`Self::shut_down`] is in effect.
    pub(super) fn refused_connections(&self) -> usize {
        self.seen.refused.load(Ordering::SeqCst)
    }

    /// Hold every publish answer until [`Self::release_acks`], so a client
    /// is left waiting with its batch already received.
    pub(super) fn hold_acks(&self) {
        self.seen.acks_held.send_replace(true);
    }

    pub(super) fn release_acks(&self) {
        self.seen.acks_held.send_replace(false);
    }

    /// Stop reading at the next publish that asks for no ack, so its stream
    /// is not closed either, until [`Self::release_unacked`].
    pub(super) fn hold_unacked(&self) {
        self.seen.unacked_held.send_replace(true);
    }

    pub(super) fn release_unacked(&self) {
        self.seen.unacked_held.send_replace(false);
    }

    /// Answer `stream_shards` with `shards` from now on: the stream was
    /// created again at that width. At 0 the stream is gone, and every
    /// publish to it is refused with `not_found`.
    pub(super) fn set_width(&self, shards: u32) {
        self.seen.width.store(shards, Ordering::SeqCst);
    }

    /// Answer `stream_shards` with 0 while still taking publishes, so no
    /// client can learn the width. Hidden at width 0, the stream is one the
    /// broker has not heard of yet: publishes get `shard_unavailable`.
    pub(super) fn hide_width(&self, hidden: bool) {
        self.seen.width_hidden.store(hidden, Ordering::SeqCst);
    }

    /// Answer only the first `count` `stream_shards` questions, holding the
    /// rest until this is raised.
    pub(super) fn answer_widths(&self, count: usize) {
        self.seen.widths_answered.send_replace(count);
    }

    /// Advertise `FEATURE_PUBLISH_WIDTH` to streams authenticated from now on.
    pub(super) fn check_widths(&self) {
        self.seen.checks_width.store(true, Ordering::SeqCst);
    }

    /// Advertise `FEATURE_ACK_DURABILITY` and put `said` on every
    /// `stream_shards_view`, as a broker does for a client that offered it.
    pub(super) fn say_ack_durability(&self, said: felix_wire::AckDurability) {
        *self.seen.ack_durability.lock().unwrap() = Some(said);
    }

    /// Delay every `stream_shards` answer by `millis`.
    pub(super) fn delay_widths(&self, millis: u64) {
        self.seen.width_latency.store(millis, Ordering::SeqCst);
    }

    /// Reset the next `count` event streams with nothing written, which is
    /// what a client sees of a stream reset before it read the hello.
    pub(super) fn lose_hellos(&self, count: usize) {
        self.seen.lost_hellos.store(count, Ordering::SeqCst);
    }

    /// The producer id and sequence of each idempotent batch it took.
    pub(super) fn producer_sequences(&self) -> Vec<(u64, u64)> {
        self.seen.producers.lock().unwrap().clone()
    }

    /// `stream_shards` requests it answered.
    pub(super) fn width_asks(&self) -> usize {
        self.seen.width_asks.load(Ordering::SeqCst)
    }

    /// `publish_width` messages it was sent.
    pub(super) fn widths_declared(&self) -> usize {
        self.seen.widths_declared.load(Ordering::SeqCst)
    }

    /// Close every client connection and refuse new ones, as a broker that
    /// has gone away for good would.
    pub(super) fn shut_down(&self) {
        self.refusing.store(true, Ordering::SeqCst);
        self.drop_connections();
    }

    /// Name `ports` as this broker's listeners from now on. Several stubs
    /// sharing a certificate stand in for one broker's listeners.
    pub(super) fn name_listeners(&self, ports: Vec<u16>) {
        *self.seen.listener_ports.lock().unwrap() = Some(ports);
    }

    /// Note every acked batch in `arrivals` from now on.
    pub(super) fn log_to(&self, arrivals: &Arrivals) {
        *self.seen.arrivals.lock().unwrap() = Some((self.addr, Arc::clone(arrivals)));
    }

    /// Close every client connection, as a broker that lost its network
    /// would, while still accepting new ones.
    pub(super) fn drop_connections(&self) {
        for connection in self.connections.lock().unwrap().iter() {
            connection.close(9u32.into(), b"dropped");
        }
    }
}

impl Drop for StubBroker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// What the stub was sent, shared by every stream it serves.
#[derive(Clone)]
struct Seen {
    publishes: Arc<AtomicUsize>,
    subscribes: Arc<AtomicUsize>,
    /// The shard each subscribe asked for.
    shards: Arc<Mutex<Vec<Option<u32>>>>,
    /// The shard and start of each subscribe.
    starts: Arc<Mutex<Vec<SubscribeStart>>>,
    events: Arc<Mutex<Option<EventScript>>>,
    subscribe_reply: Arc<Mutex<Option<SubscribeReply>>>,
    /// The routing key of each idempotent batch and the QUIC stream it came on.
    batch_streams: Arc<Mutex<Vec<Sequenced>>>,
    sequences: Arc<Mutex<Vec<Sequenced>>>,
    cache_requests: Arc<AtomicUsize>,
    group_requests: Arc<AtomicUsize>,
    cache_owners: Arc<Mutex<Vec<felix_wire::ShardOwner>>>,
    /// The token each stream authenticated with.
    tokens: Arc<Mutex<Vec<String>>>,
    /// True while publish answers are held back.
    acks_held: Arc<tokio::sync::watch::Sender<bool>>,
    /// True while publishes that ask for no ack are not taken.
    unacked_held: Arc<tokio::sync::watch::Sender<bool>>,
    /// The width `stream_shards` answers with.
    width: Arc<AtomicU32>,
    width_hidden: Arc<AtomicBool>,
    /// Advertise `FEATURE_PUBLISH_WIDTH` and refuse a keyed batch whose
    /// declared width is not `width`, as a broker does.
    checks_width: Arc<AtomicBool>,
    width_asks: Arc<AtomicUsize>,
    widths_declared: Arc<AtomicUsize>,
    /// Milliseconds each `stream_shards` answer waits before it is sent.
    width_latency: Arc<AtomicU64>,
    /// How many `stream_shards` questions may be answered.
    widths_answered: Arc<tokio::sync::watch::Sender<usize>>,
    /// The producer id `producer_init` hands out next.
    next_producer: Arc<AtomicU64>,
    /// The producer id and sequence of each idempotent batch, in order.
    producers: Arc<Mutex<Vec<(u64, u64)>>>,
    /// The routing key and payloads of each acked batch it received.
    batches: Arc<Mutex<Vec<Received>>>,
    /// Advertise `FEATURE_HEAD_TRIM`.
    head_trim: Arc<AtomicBool>,
    ack_durability: Arc<Mutex<Option<felix_wire::AckDurability>>>,
    /// Answer `EXT_RECORD_HEADERS` to a client that offered it.
    record_headers: Arc<AtomicBool>,
    /// Take each cache request, then drop its stream without an answer.
    cache_unanswered: Arc<AtomicBool>,
    /// Take each group request or head trim, then drop its stream without an answer.
    group_unanswered: Arc<AtomicBool>,
    cache_held: Arc<tokio::sync::watch::Sender<bool>>,
    /// True while `Auth` answers are held back.
    auth_held: Arc<tokio::sync::watch::Sender<bool>>,
    publishes_ended: Arc<AtomicBool>,
    /// The largest frame it reads.
    frame_limit: Arc<AtomicUsize>,
    /// The record headers blocks of each acked batch, in arrival order.
    blocks: Arc<Mutex<Vec<Vec<Option<bytes::Bytes>>>>>,
    /// What each `Auth` offered.
    offers: Arc<Mutex<Vec<Offered>>>,
    named: Arc<Mutex<Vec<Named>>>,
    /// How many more event streams to reset before their hello is written.
    lost_hellos: Arc<AtomicUsize>,
    /// The ports `AuthOk` names.
    listener_ports: Arc<Mutex<Option<Vec<u16>>>>,
    arrivals: Arc<Mutex<Option<(SocketAddr, Arrivals)>>>,
    /// Incoming connections refused while shutting down.
    refused: Arc<AtomicUsize>,
}

impl Default for Seen {
    fn default() -> Self {
        Self {
            publishes: Arc::default(),
            subscribes: Arc::default(),
            shards: Arc::default(),
            starts: Arc::default(),
            events: Arc::default(),
            subscribe_reply: Arc::default(),
            batch_streams: Arc::default(),
            sequences: Arc::default(),
            cache_requests: Arc::default(),
            group_requests: Arc::default(),
            cache_owners: Arc::default(),
            tokens: Arc::default(),
            acks_held: Arc::new(tokio::sync::watch::channel(false).0),
            unacked_held: Arc::new(tokio::sync::watch::channel(false).0),
            width: Arc::new(AtomicU32::new(STREAM_SHARDS)),
            width_hidden: Arc::default(),
            checks_width: Arc::default(),
            width_asks: Arc::default(),
            widths_declared: Arc::default(),
            width_latency: Arc::default(),
            widths_answered: Arc::new(tokio::sync::watch::channel(usize::MAX).0),
            next_producer: Arc::new(AtomicU64::new(1)),
            producers: Arc::default(),
            batches: Arc::default(),
            head_trim: Arc::default(),
            ack_durability: Arc::default(),
            record_headers: Arc::default(),
            cache_unanswered: Arc::default(),
            group_unanswered: Arc::default(),
            cache_held: Arc::new(tokio::sync::watch::channel(false).0),
            auth_held: Arc::new(tokio::sync::watch::channel(false).0),
            publishes_ended: Arc::default(),
            frame_limit: Arc::new(AtomicUsize::new(crate::config::DEFAULT_MAX_FRAME_BYTES)),
            blocks: Arc::default(),
            offers: Arc::default(),
            named: Arc::default(),
            lost_hellos: Arc::default(),
            listener_ports: Arc::default(),
            arrivals: Arc::default(),
            refused: Arc::default(),
        }
    }
}

fn frame_too_large(limit: usize) -> Message {
    Message::Error {
        message: "frame too large".to_string(),
        code: Some(felix_wire::ErrorCode::LimitExceeded),
        retry: Some(felix_wire::RetryClass::Fatal),
        detail: Some(felix_wire::ErrorDetail {
            reason: Some(felix_wire::limit_reason::FRAME_TOO_LARGE.to_string()),
            limit_bytes: Some(limit as u64),
            ..Default::default()
        }),
    }
}

async fn serve_stream(
    connection: QuicConnection,
    send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    script: Script,
    seen: Seen,
) -> Result<()> {
    // Shared, so a delayed width answer can be written from a task of its
    // own while later requests are read and answered.
    let send = Arc::new(tokio::sync::Mutex::new(send));
    let mut scratch = BytesMut::with_capacity(64 * 1024);
    // This stream's last `publish_width`, checked only if it advertised the
    // bit when the stream authenticated.
    let mut declared: Option<u32> = None;
    let mut checks_width = false;
    loop {
        let limit = seen.frame_limit.load(Ordering::SeqCst);
        let frame = match read_frame_into_with_limit(&mut recv, &mut scratch, false, limit).await {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(err) => {
                if err.to_string().starts_with("frame too large") {
                    write_message(&mut *send.lock().await, frame_too_large(limit)).await?;
                }
                return Err(err);
            }
        };
        if frame.header.flags & felix_wire::FLAG_BINARY_PUBLISH_ACKED != 0 {
            let batch = felix_wire::binary::decode_acked_publish_batch(&frame)?;
            let id = batch.request_id;
            let width = seen.width.load(Ordering::SeqCst);
            let refused = if width == 0 && seen.width_hidden.load(Ordering::SeqCst) {
                let code = felix_wire::ErrorCode::ShardUnavailable;
                Some((code, "not routed here yet"))
            } else if width == 0 {
                Some((felix_wire::ErrorCode::NotFound, "no such stream"))
            } else if checks_width
                && batch.batch.key.is_some()
                && declared.is_some_and(|declared| declared != width)
            {
                Some((felix_wire::ErrorCode::StaleWidth, "routed by a stale width"))
            } else {
                None
            };
            if let Some((code, message)) = refused {
                let refusal = Message::PublishError {
                    request_id: id,
                    message: message.to_string(),
                    code: Some(code),
                    retry: None,
                    detail: None,
                };
                send.lock()
                    .await
                    .write_all(&binary_ack(id, refusal)?)
                    .await?;
                continue;
            }
            seen.publishes.fetch_add(1, Ordering::SeqCst);
            if let Some((listener, arrivals)) = &*seen.arrivals.lock().unwrap() {
                arrivals.lock().unwrap().push(Arrival {
                    listener: *listener,
                    writer: (connection.info().id.0, u64::from(recv.id())),
                    shard: batch.batch.shard,
                    key: batch.batch.key.clone(),
                    payload: batch.batch.payloads[0].clone(),
                    width,
                });
            }
            seen.blocks
                .lock()
                .unwrap()
                .push(batch.batch.record_headers.clone().unwrap_or_default());
            if batch.batch.shard.is_some() {
                seen.named.lock().unwrap().push((
                    "publish_batch",
                    batch.batch.shard,
                    batch.batch.payloads.iter().map(|p| p.to_vec()).collect(),
                ));
            } else {
                seen.batches
                    .lock()
                    .unwrap()
                    .push((batch.batch.key.clone(), batch.batch.payloads.clone()));
            }
            if let Some(producer) = batch.producer {
                seen.batch_streams
                    .lock()
                    .unwrap()
                    .push((batch.batch.key.clone(), u64::from(recv.id())));
                seen.sequences
                    .lock()
                    .unwrap()
                    .push((batch.batch.key, producer.sequence));
                seen.producers
                    .lock()
                    .unwrap()
                    .push((producer.producer_id, producer.sequence));
            }
            let mut held = seen.acks_held.subscribe();
            held.wait_for(|held| !held).await?;
            if seen.publishes_ended.load(Ordering::SeqCst) {
                return Ok(());
            }
            let mut send = send.lock().await;
            match script(id) {
                refusal @ Message::PublishRefused { .. } => {
                    write_message(&mut send, refusal).await?
                }
                answer => send.write_all(&binary_ack(id, answer)?).await?,
            }
            continue;
        }
        if frame.header.flags & felix_wire::FLAG_BINARY_PUBLISH_BATCH != 0 {
            // A publish that asks for no answer.
            let batch = felix_wire::binary::decode_publish_batch(&frame)?;
            seen.unacked_held.subscribe().wait_for(|held| !held).await?;
            seen.batches
                .lock()
                .unwrap()
                .push((batch.key.clone(), batch.payloads.clone()));
            continue;
        }
        match Message::decode(frame)? {
            Message::Auth {
                token,
                client_flags,
                client_flags_ext,
                ..
            } => {
                seen.tokens.lock().unwrap().push(token);
                let mut held = seen.auth_held.subscribe();
                held.wait_for(|held| !held).await?;
                seen.offers
                    .lock()
                    .unwrap()
                    .push((client_flags, client_flags_ext));
                let (server_flags, server_flags_ext) = felix_wire::answer_flags(
                    felix_wire::KNOWN_FLAGS,
                    if seen.record_headers.load(Ordering::SeqCst) {
                        felix_wire::EXT_RECORD_HEADERS
                    } else {
                        0
                    } | felix_wire::BROKER_BASELINE_FLAGS_EXT,
                    client_flags.unwrap_or(0),
                );
                checks_width = seen.checks_width.load(Ordering::SeqCst);
                let features_hi = if checks_width {
                    felix_wire::FEATURE_PUBLISH_WIDTH
                } else {
                    0
                } | if seen.head_trim.load(Ordering::SeqCst) {
                    felix_wire::FEATURE_HEAD_TRIM
                } else {
                    0
                } | if seen.ack_durability.lock().unwrap().is_some() {
                    felix_wire::FEATURE_ACK_DURABILITY
                } else {
                    0
                };
                let extended = if features_hi != 0 {
                    felix_wire::FEATURE_EXTENDED
                } else {
                    0
                };
                let features_hi = features_hi | felix_wire::BROKER_BASELINE_FEATURES_HI;
                let extended = extended | felix_wire::FEATURE_EXTENDED;
                let answer = Message::AuthOk {
                    server_flags: server_flags | felix_wire::BROKER_BASELINE_FLAGS,
                    server_features: Some(
                        felix_wire::BROKER_BASELINE_FEATURES
                            | felix_wire::FEATURE_ERROR_CODES
                            | felix_wire::FEATURE_IDEMPOTENT_PRODUCER
                            | felix_wire::FEATURE_STREAM_SHARDS
                            | felix_wire::FEATURE_SHARD_OWNERS
                            | felix_wire::FEATURE_RECORD_TIMESTAMPS
                            | felix_wire::FEATURE_ATOMIC_COMMIT
                            | felix_wire::FEATURE_COUNTERS
                            | felix_wire::FEATURE_CONSUMER_GROUP
                            | felix_wire::FEATURE_GROUP_ADMIN
                            | felix_wire::FEATURE_PUBLISH_CONDITIONAL
                            | extended,
                    ),
                    server_features_hi: (features_hi != 0).then_some(features_hi),
                    server_flags_ext,
                    listener_ports: seen.listener_ports.lock().unwrap().clone(),
                    publish_window: None,
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            // The script answers a read as it is.
            Message::StreamRead { request_id, .. } => {
                write_message(&mut *send.lock().await, script(request_id)).await?;
            }
            Message::ProducerInit { request_id } => {
                let answer = Message::ProducerInitOk {
                    request_id,
                    producer_id: seen.next_producer.fetch_add(1, Ordering::SeqCst),
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            // The script's `not_leader` or error is the answer; anything else
            // commits at offset 7.
            Message::Commit {
                event,
                shard,
                request_id,
                ..
            } => {
                seen.named
                    .lock()
                    .unwrap()
                    .push(("commit", shard, vec![event.to_vec()]));
                let answer = match script(request_id) {
                    refusal @ (Message::NotLeader { .. } | Message::Error { .. }) => refusal,
                    _ => Message::CommitOk {
                        request_id,
                        offset: 7,
                    },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            // The script's `not_leader` or error is the answer; anything else
            // writes at offset 7.
            Message::PublishIf {
                payloads,
                shard,
                request_id,
                ..
            } => {
                seen.named
                    .lock()
                    .unwrap()
                    .push(("publish_if", shard, payloads));
                let answer = match script(request_id) {
                    refusal @ (Message::NotLeader { .. } | Message::Error { .. }) => refusal,
                    // An answer that is not a publish's.
                    stray @ Message::CacheOk { .. } => stray,
                    // The stream goes away with the request taken and no answer.
                    Message::Ok => return Err(anyhow::anyhow!("stub drops the stream")),
                    _ => Message::PublishOk {
                        request_id,
                        offset: Some(7),
                    },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::TrimBefore { .. }
            | Message::GroupPoll { .. }
            | Message::GroupAck { .. }
            | Message::GroupNack { .. }
            | Message::GroupDeadLetter { .. }
            | Message::GroupExtend { .. }
            | Message::GroupDiscard { .. }
            | Message::GroupRedrive { .. }
            | Message::GroupSeek { .. }
            | Message::GroupConfigure { .. }
            | Message::GroupDelete { .. }
            | Message::GroupDescribe { .. }
            | Message::GroupDeadLetters { .. }
                if seen.group_unanswered.load(Ordering::SeqCst) =>
            {
                seen.group_requests.fetch_add(1, Ordering::SeqCst);
                return Err(anyhow::anyhow!("stub drops the group stream"));
            }
            // The script's `not_leader`, error or refusal is the answer;
            // anything else trims to the floor asked for.
            Message::TrimBefore {
                shard,
                before,
                request_id,
                ..
            } => {
                seen.named
                    .lock()
                    .unwrap()
                    .push(("trim_before", Some(shard), vec![]));
                let answer = match script(request_id) {
                    refusal @ (Message::NotLeader { .. }
                    | Message::Error { .. }
                    | Message::PublishError { .. }
                    | Message::PublishRefused { .. }
                    | Message::OffsetValue { .. }) => refusal,
                    _ => Message::TrimOk {
                        request_id,
                        offset: Some(7),
                        oldest: before,
                    },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            // The script's `not_leader`, error or publish error is the answer;
            // anything else is an empty value.
            Message::StateGet {
                shard, request_id, ..
            } => {
                seen.named
                    .lock()
                    .unwrap()
                    .push(("state_get", shard, vec![]));
                let answer = match script(request_id) {
                    refusal @ (Message::NotLeader { .. }
                    | Message::Error { .. }
                    | Message::PublishError { .. }) => refusal,
                    _ => Message::StateValue {
                        value: None,
                        version: None,
                        as_of: Some(7),
                        request_id,
                    },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::PublishWidth { shards, .. } => {
                seen.widths_declared.fetch_add(1, Ordering::SeqCst);
                declared = Some(shards);
            }
            Message::StreamShards { request_id, .. } => {
                let asked = seen.width_asks.fetch_add(1, Ordering::SeqCst);
                let mut answered = seen.widths_answered.subscribe();
                let answer = Message::StreamShardsView {
                    shards: match seen.width_hidden.load(Ordering::SeqCst) {
                        true => 0,
                        false => seen.width.load(Ordering::SeqCst),
                    },
                    request_id,
                    routing: None,
                    ack_durability: *seen.ack_durability.lock().unwrap(),
                };
                // Each answer delayed on its own, as a network round trip is,
                // so pipelined questions overlap their waits.
                let latency = seen.width_latency.load(Ordering::SeqCst);
                let send = Arc::clone(&send);
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(latency)).await;
                    let _ = answered.wait_for(|allowed| asked < *allowed).await;
                    let _ = write_message(&mut *send.lock().await, answer).await;
                });
            }
            // The script's NotLeader or error is the answer; anything else
            // is the offset 42.
            Message::OffsetForTime { request_id, .. } => {
                let answer = match script(request_id) {
                    refusal @ (Message::NotLeader { .. } | Message::Error { .. }) => refusal,
                    _ => Message::OffsetValue {
                        offset: Some(42),
                        request_id,
                    },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::ShardOwners { request_id, .. } => {
                let owners = seen.cache_owners.lock().unwrap().clone();
                write_message(
                    &mut *send.lock().await,
                    Message::ShardOwnersView { owners, request_id },
                )
                .await?;
            }
            Message::CachePut { .. }
            | Message::CachePutIf { .. }
            | Message::CacheDelete { .. }
            | Message::CounterAdd { .. }
            | Message::CacheGet { .. }
                if seen.cache_unanswered.load(Ordering::SeqCst) =>
            {
                seen.cache_requests.fetch_add(1, Ordering::SeqCst);
                let mut held = seen.cache_held.subscribe();
                held.wait_for(|held| !held).await?;
                return Err(anyhow::anyhow!("stub drops the stream"));
            }
            // The script's error is the answer; anything else is success.
            Message::CachePut { request_id, .. } => {
                let id = request_id.unwrap_or_default();
                seen.cache_requests.fetch_add(1, Ordering::SeqCst);
                let answer = match script(id) {
                    error @ Message::Error { .. } => error,
                    _ => Message::CacheOk { request_id: id },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::GroupAck { request_id, .. }
            | Message::GroupNack { request_id, .. }
            | Message::GroupDeadLetter { request_id, .. }
            | Message::GroupDiscard { request_id, .. }
            | Message::GroupRedrive { request_id, .. } => {
                seen.group_requests.fetch_add(1, Ordering::SeqCst);
                let answer = match script(request_id) {
                    refusal @ (Message::Error { .. }
                    | Message::NotLeader { .. }
                    | Message::OffsetValue { .. }) => refusal,
                    _ => Message::CacheOk { request_id },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::GroupExtend { request_id, .. } => {
                seen.group_requests.fetch_add(1, Ordering::SeqCst);
                let answer = match script(request_id) {
                    refusal @ (Message::Error { .. }
                    | Message::NotLeader { .. }
                    | Message::OffsetValue { .. }) => refusal,
                    _ => Message::GroupExtended {
                        visible_ms: 1000,
                        request_id,
                    },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::GroupSeek { request_id, .. } => {
                seen.group_requests.fetch_add(1, Ordering::SeqCst);
                let answer = match script(request_id) {
                    refusal @ (Message::Error { .. }
                    | Message::NotLeader { .. }
                    | Message::OffsetValue { .. }) => refusal,
                    _ => Message::GroupPosition {
                        offset: 0,
                        moved: true,
                        request_id,
                    },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::GroupConfigure {
                claims, request_id, ..
            } => {
                seen.group_requests.fetch_add(1, Ordering::SeqCst);
                let answer = match script(request_id) {
                    refusal @ (Message::Error { .. }
                    | Message::NotLeader { .. }
                    | Message::OffsetValue { .. }) => refusal,
                    _ => Message::GroupConfigured { claims, request_id },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::GroupDelete { request_id, .. } => {
                seen.group_requests.fetch_add(1, Ordering::SeqCst);
                let answer = match script(request_id) {
                    refusal @ (Message::Error { .. }
                    | Message::NotLeader { .. }
                    | Message::OffsetValue { .. }) => refusal,
                    _ => Message::GroupDeleted {
                        existed: false,
                        request_id,
                    },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::CacheGet {
                tenant_id,
                namespace,
                cache,
                key,
                request_id,
            } => {
                seen.cache_requests.fetch_add(1, Ordering::SeqCst);
                let answer = match script(request_id.unwrap_or_default()) {
                    error @ Message::Error { .. } => error,
                    _ => Message::CacheValue {
                        tenant_id,
                        namespace,
                        cache,
                        key,
                        value: Some(bytes::Bytes::from_static(b"stub")),
                        request_id,
                        version: None,
                    },
                };
                write_message(&mut *send.lock().await, answer).await?;
            }
            Message::Subscribe { shard, start, .. } => {
                seen.subscribes.fetch_add(1, Ordering::SeqCst);
                seen.shards.lock().unwrap().push(shard);
                seen.starts.lock().unwrap().push((shard, start));
                let scripted = seen
                    .events
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|events| events(shard, start));
                let override_reply = seen
                    .subscribe_reply
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(|reply| reply(shard, start));
                let answer = match override_reply.unwrap_or_else(|| script(0)) {
                    Message::Subscribed {
                        start_offset,
                        live_offset,
                        ..
                    } => Message::Subscribed {
                        subscription_id: next_subscription_id(),
                        start_offset,
                        live_offset,
                        queue_capacity: None,
                    },
                    other => other,
                };
                let opened = match &answer {
                    Message::Subscribed {
                        subscription_id, ..
                    } => Some(*subscription_id),
                    _ => None,
                };
                write_message(&mut *send.lock().await, answer).await?;
                let lose = opened.is_some()
                    && seen
                        .lost_hellos
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                            left.checked_sub(1)
                        })
                        .is_ok();
                if lose {
                    let mut events = connection.open_uni().await?;
                    events.reset(quinn::VarInt::from_u32(1))?;
                    continue;
                }
                if let Some(subscription_id) = opened {
                    let mut events = connection.open_uni().await?;
                    write_message(&mut events, Message::EventStreamHello { subscription_id })
                        .await?;
                    let mut ended = false;
                    for message in scripted.unwrap_or_default() {
                        ended = matches!(
                            message,
                            Message::SubscriptionLagged { .. }
                                | Message::StreamDeleted { .. }
                                | Message::ShardMoved { .. }
                        );
                        write_message(&mut events, message).await?;
                    }
                    if ended {
                        events.finish()?;
                        continue;
                    }
                    // Never finished: the subscription stays open until the
                    // connection goes.
                    let held = connection.clone();
                    tokio::spawn(async move {
                        let _events = events;
                        held.closed().await;
                    });
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn next_subscription_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::SeqCst)
}

/// A scripted publish answer as the binary ack the client expects.
fn binary_ack(request_id: u64, answer: Message) -> Result<bytes::Bytes> {
    let bytes = match answer {
        Message::PublishError {
            message,
            code,
            retry,
            detail,
            ..
        } => {
            let code = code.map(|code| {
                let retry = retry.unwrap_or_else(|| code.default_retry());
                (code, retry)
            });
            felix_wire::binary::encode_publish_ack_bytes_detailed(
                request_id,
                Some(&message),
                code.as_ref().map(|(code, retry)| (code, *retry)),
                detail.as_ref(),
                None,
            )?
        }
        Message::PublishOk { offset, .. } => felix_wire::binary::encode_publish_ack_bytes_at(
            request_id, None, None, None, offset, None,
        )?,
        // Only a JSON frame can say it, as from a real broker.
        Message::PublishRefused {
            reason, message, ..
        } => Message::PublishRefused {
            request_id,
            reason,
            message,
        }
        .encode()?
        .encode(),
        _ => felix_wire::binary::encode_publish_ack_bytes(request_id, None)?,
    };
    Ok(bytes)
}
