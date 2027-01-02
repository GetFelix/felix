use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use felix_mqtt_wire::{
    Connect, Disconnect, Limits, Packet, Properties, Publish, QoS, ReasonCode, Subscribe,
    SubscribeFilter, Unsubscribe, Utf8, Version, Will,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::MqttService;
use crate::auth::{AuthError, Authenticator, Principal};
use crate::mount::{MountedTopic, Mounts};
use crate::settings::Settings;
use crate::write::{WriteBatch, WriteError, Writes};

mod publish;
mod subscribe;

/// Tenant `acme` has one mount, `plant/`, on stream `ns/plant`. Another
/// tenant would have its own, so the tenant is checked.
struct FakeMounts;

impl Mounts for FakeMounts {
    fn resolve(&self, tenant_id: &str, topic: &str) -> Option<MountedTopic> {
        (tenant_id == "acme" && topic.starts_with("plant/")).then(|| MountedTopic {
            namespace: "ns".into(),
            stream: "plant".into(),
            shard: 0,
        })
    }
}

/// Records every batch, then holds it until the test lets it go, and answers
/// with `outcome`. Batches run freely until `hold` is called.
struct FakeWrites {
    batches: std::sync::Mutex<Vec<WriteBatch>>,
    outcome: std::sync::Mutex<Result<(), WriteError>>,
    gate: tokio::sync::Semaphore,
    quota_hold: std::sync::Mutex<Duration>,
    producers: std::sync::atomic::AtomicU64,
    sequence_per_record: AtomicBool,
    may_forward: AtomicBool,
    max_record: std::sync::atomic::AtomicUsize,
}

impl FakeWrites {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            batches: Default::default(),
            outcome: std::sync::Mutex::new(Ok(())),
            gate: tokio::sync::Semaphore::new(tokio::sync::Semaphore::MAX_PERMITS),
            quota_hold: std::sync::Mutex::new(Duration::ZERO),
            producers: std::sync::atomic::AtomicU64::new(1),
            sequence_per_record: AtomicBool::new(false),
            may_forward: AtomicBool::new(false),
            max_record: std::sync::atomic::AtomicUsize::new(usize::MAX),
        })
    }

    /// Hold every batch until `release`.
    fn hold(&self) {
        self.gate
            .forget_permits(tokio::sync::Semaphore::MAX_PERMITS);
    }

    fn release(&self, batches: usize) {
        self.gate.add_permits(batches);
    }

    fn fail_with(&self, outcome: Result<(), WriteError>) {
        *self.outcome.lock().unwrap() = outcome;
    }

    fn batches(&self) -> Vec<WriteBatch> {
        self.batches.lock().unwrap().clone()
    }
}

#[async_trait]
impl Writes for FakeWrites {
    fn new_producer_id(&self) -> u64 {
        self.producers.fetch_add(1, Ordering::SeqCst)
    }

    fn admit_produce(&self, _tenant_id: &str, _records: u64, _bytes: u64) -> Duration {
        *self.quota_hold.lock().unwrap()
    }

    fn sequence_per_record(&self) -> bool {
        self.sequence_per_record.load(Ordering::SeqCst)
    }

    fn may_forward(&self) -> bool {
        self.may_forward.load(Ordering::SeqCst)
    }

    fn max_record_bytes(&self) -> usize {
        self.max_record.load(Ordering::SeqCst)
    }

    async fn write(&self, batch: WriteBatch) -> Result<(), WriteError> {
        self.batches.lock().unwrap().push(batch);
        self.gate.acquire().await.unwrap().forget();
        *self.outcome.lock().unwrap()
    }
}

/// A credential's end that a test sets. Unlike a bare `Notify`, setting it
/// before anyone waits is not lost.
#[derive(Default)]
struct Ending {
    ended: AtomicBool,
    notify: Notify,
}

impl Ending {
    fn end(&self) {
        self.ended.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.ended.load(Ordering::SeqCst) {
            notified.await;
        }
    }

    fn revocation(
        self: &Arc<Self>,
    ) -> impl Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static {
        let ending = Arc::clone(self);
        move || {
            let ending = Arc::clone(&ending);
            Box::pin(async move { ending.wait().await })
        }
    }
}

/// Accepts the token `good` for tenant `acme`, says `down` is unavailable, and
/// rejects everything else.
///
/// On the anonymous switch, a client that presented `bad-cert` is refused,
/// and any other certificate ends with `revoke`.
struct FakeAuth {
    expires_at: Option<i64>,
    revoke: Arc<Ending>,
}

#[async_trait]
impl Authenticator for FakeAuth {
    async fn authenticate(
        &self,
        tenant_id: &str,
        token: &str,
        _peer_certs: &[Vec<u8>],
    ) -> Result<Principal, AuthError> {
        match (tenant_id, token) {
            ("acme", "good") => {
                let mut principal = Principal::anonymous("acme")
                    .with_credential(crate::Credential::new(token))
                    .with_revocation(self.revoke.revocation());
                if let Some(at) = self.expires_at {
                    principal = principal.with_expiry(at);
                }
                Ok(principal)
            }
            // May connect, but holds no permission to publish.
            ("acme", "reader") => Ok(Principal::new("acme").with_permissions(
                felix_authz::PermissionMatcher::from_strings(&[
                    "stream.subscribe:stream:acme/ns/plant".to_string(),
                ])
                .unwrap(),
            )),
            ("acme", "nogrant") => Ok(Principal::new("acme")),
            (_, "down") => Err(AuthError::Unavailable),
            (_, "slow") => std::future::pending().await,
            _ => Err(AuthError::Rejected("no".into())),
        }
    }

    fn anonymous(&self, tenant_id: &str, peer_certs: &[Vec<u8>]) -> Result<Principal, AuthError> {
        let principal = Principal::anonymous(tenant_id);
        match peer_certs.first().map(Vec::as_slice) {
            None => Ok(principal),
            Some(b"bad-cert") => Err(AuthError::Rejected("certificate".into())),
            Some(_) => Ok(principal.with_revocation(self.revoke.revocation())),
        }
    }
}

struct Client {
    io: DuplexStream,
    buf: BytesMut,
    version: Option<Version>,
    ended: Arc<AtomicBool>,
}

impl Client {
    async fn send(&mut self, packet: Packet, version: Version) {
        let mut out = BytesMut::new();
        packet.encode(version, &mut out).unwrap();
        self.io.write_all(&out).await.unwrap();
    }

    async fn raw(&mut self, bytes: &[u8]) {
        let _ = self.io.write_all(bytes).await;
    }

    /// The next packet, or `None` once the server has closed the connection.
    async fn recv(&mut self) -> Option<Packet> {
        loop {
            if let Some(packet) = Packet::decode(
                &mut self.buf,
                self.version.or(Some(Version::V311)),
                &Limits::default(),
            )
            .unwrap()
            {
                return Some(packet);
            }
            let mut chunk = [0u8; 4096];
            match self.io.read(&mut chunk).await {
                Ok(0) | Err(_) => return None,
                Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
            }
        }
    }

    async fn closed(&mut self) -> bool {
        self.recv().await.is_none()
    }

    /// Closed without waiting on any timer, which time paused would hide.
    async fn closed_at_once(&mut self) -> bool {
        let start = tokio::time::Instant::now();
        let closed = self.closed().await;
        closed && start.elapsed() < Duration::from_secs(1)
    }
}

struct Harness {
    client: Client,
    shutdown: CancellationToken,
    revoke: Arc<Ending>,
    writes: Arc<FakeWrites>,
}

fn start(settings: Settings, expires_at: Option<i64>) -> Harness {
    start_with(settings, expires_at, FakeWrites::new())
}

fn start_with(settings: Settings, expires_at: Option<i64>, writes: Arc<FakeWrites>) -> Harness {
    start_full(settings, expires_at, writes, None)
}

fn start_full(
    settings: Settings,
    expires_at: Option<i64>,
    writes: Arc<FakeWrites>,
    reads: Option<Arc<dyn crate::read::Reads>>,
) -> Harness {
    start_presenting(settings, expires_at, writes, reads, Vec::new())
}

/// [`start_full`], for a client that presented `peer_certs` over TLS.
fn start_presenting(
    settings: Settings,
    expires_at: Option<i64>,
    writes: Arc<FakeWrites>,
    reads: Option<Arc<dyn crate::read::Reads>>,
    peer_certs: Vec<Vec<u8>>,
) -> Harness {
    let (client_io, server_io) = duplex(64 * 1024);
    let revoke = Arc::new(Ending::default());
    let service = MqttService::new(
        Arc::new(FakeAuth {
            expires_at,
            revoke: Arc::clone(&revoke),
        }),
        Arc::new(FakeMounts),
        Arc::clone(&writes) as Arc<dyn Writes>,
        settings,
    );
    let service = match reads {
        Some(reads) => service.with_reads(reads),
        None => service,
    };
    let shutdown = CancellationToken::new();
    let ended = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ended);
    let token = shutdown.clone();
    tokio::spawn(async move {
        service.serve_connection(server_io, peer_certs, token).await;
        flag.store(true, Ordering::SeqCst);
    });
    Harness {
        client: Client {
            io: client_io,
            buf: BytesMut::new(),
            version: None,
            ended,
        },
        shutdown,
        revoke,
        writes,
    }
}

fn connect(version: Version) -> Connect {
    Connect {
        version,
        clean_start: true,
        keep_alive: 30,
        client_id: Utf8::new("dev-1").unwrap(),
        will: None,
        username: Some(Utf8::new("acme").unwrap()),
        password: Some(Bytes::from_static(b"good")),
        properties: Properties::default(),
    }
}

fn connack(packet: Option<Packet>) -> felix_mqtt_wire::ConnAck {
    match packet {
        Some(Packet::ConnAck(ack)) => ack,
        other => panic!("expected CONNACK, got {other:?}"),
    }
}

async fn connected(version: Version) -> Harness {
    connected_with(version, Settings::default(), FakeWrites::new()).await
}

async fn connected_with(version: Version, settings: Settings, writes: Arc<FakeWrites>) -> Harness {
    let mut harness = start_with(settings, None, writes);
    harness.client.version = Some(version);
    harness
        .client
        .send(Packet::Connect(connect(version)), version)
        .await;
    let ack = connack(harness.client.recv().await);
    assert_eq!(ack.reason, ReasonCode::Success);
    harness
}

fn publish(qos: QoS, packet_id: Option<u16>) -> Publish {
    publish_to("plant/line1", qos, packet_id)
}

fn publish_to(topic: &str, qos: QoS, packet_id: Option<u16>) -> Publish {
    Publish {
        dup: false,
        qos,
        retain: false,
        topic: Utf8::new(topic.to_string()).unwrap(),
        packet_id,
        properties: Properties::default(),
        payload: Bytes::from_static(b"x"),
    }
}

#[tokio::test(start_paused = true)]
async fn valid_token_connects_and_pings() {
    for version in [Version::V311, Version::V5] {
        let mut h = connected(version).await;
        h.client.send(Packet::PingReq, version).await;
        assert_eq!(h.client.recv().await, Some(Packet::PingResp));
        h.client
            .send(
                Packet::Disconnect(Disconnect::new(ReasonCode::Success)),
                version,
            )
            .await;
        assert!(h.client.closed().await);
    }
}

#[tokio::test(start_paused = true)]
async fn auth_is_required_by_default() {
    let mut h = start(Settings::default(), None);
    let mut c = connect(Version::V5);
    c.username = None;
    c.password = None;
    h.client.version = Some(Version::V5);
    h.client.send(Packet::Connect(c), Version::V5).await;
    let ack = connack(h.client.recv().await);
    assert_eq!(ack.reason, ReasonCode::NotAuthorized);
    assert!(h.client.closed().await);
}

#[tokio::test(start_paused = true)]
async fn bad_token_and_unreachable_control_plane_are_told_apart() {
    for (token, want) in [
        (&b"wrong"[..], ReasonCode::BadUserNameOrPassword),
        (&b"down"[..], ReasonCode::ServerUnavailable),
    ] {
        let mut h = start(Settings::default(), None);
        let mut c = connect(Version::V311);
        c.password = Some(Bytes::copy_from_slice(token));
        h.client.send(Packet::Connect(c), Version::V311).await;
        assert_eq!(connack(h.client.recv().await).reason, want);
        assert!(h.client.closed().await);
    }
}

#[tokio::test(start_paused = true)]
async fn anonymous_tenant_admits_only_connections_without_credentials() {
    let settings = Settings {
        anonymous_tenant: Some("dev".into()),
        ..Settings::default()
    };
    let mut h = start(settings.clone(), None);
    let mut c = connect(Version::V311);
    c.username = None;
    c.password = None;
    h.client.send(Packet::Connect(c), Version::V311).await;
    assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);

    // A password with no username is credentials too (5.0 allows it).
    let mut h = start(settings.clone(), None);
    h.client.version = Some(Version::V5);
    let mut c = connect(Version::V5);
    c.username = None;
    h.client.send(Packet::Connect(c), Version::V5).await;
    assert_eq!(
        connack(h.client.recv().await).reason,
        ReasonCode::BadUserNameOrPassword
    );

    // A wrong token is not quietly downgraded to anonymous.
    let mut h = start(settings, None);
    let mut c = connect(Version::V311);
    c.password = Some(Bytes::from_static(b"wrong"));
    h.client.send(Packet::Connect(c), Version::V311).await;
    assert_eq!(
        connack(h.client.recv().await).reason,
        ReasonCode::BadUserNameOrPassword
    );
}

/// On the anonymous switch, a connection whose client presented a
/// certificate is closed when the certificate ends. A certificate the broker
/// refuses is refused at `CONNECT`, and a connection with none stays open.
#[tokio::test(start_paused = true)]
async fn an_anonymous_connection_ends_with_its_client_certificate() {
    let mut bare = anonymous_connected(None, None).await;
    let mut idle = anonymous_connected(Some(b"leaf"), None).await;

    idle.revoke.end();
    assert!(
        matches!(
            idle.client.recv().await,
            Some(Packet::Disconnect(d)) if d.reason == ReasonCode::NotAuthorized
        ),
        "an idle connection outlived its certificate"
    );

    bare.client.send(Packet::PingReq, Version::V5).await;
    assert!(
        matches!(bare.client.recv().await, Some(Packet::PingResp)),
        "no certificate: still served"
    );

    let mut refused = start_presenting(
        anonymous_settings(),
        None,
        FakeWrites::new(),
        None,
        vec![b"bad-cert".to_vec()],
    );
    refused.client.version = Some(Version::V5);
    refused
        .client
        .send(Packet::Connect(anonymous_connect()), Version::V5)
        .await;
    assert_eq!(
        connack(refused.client.recv().await).reason,
        ReasonCode::NotAuthorized
    );
    assert!(refused.client.closed().await);
}

/// Packets already read are served without the close being looked at, so a
/// packet behind one that was still being handled when the certificate ended
/// is refused, not served.
#[tokio::test(start_paused = true)]
async fn a_packet_read_before_the_end_is_not_served_after_it() {
    let reads = Arc::new(GatedReads::default());
    let mut h = anonymous_connected(Some(b"leaf"), Some(Arc::clone(&reads) as _)).await;

    // One write: a SUBSCRIBE that waits on its shard's tail, then a ping.
    let mut both = BytesMut::new();
    Packet::Subscribe(Subscribe {
        packet_id: 1,
        filters: vec![SubscribeFilter::new(
            Utf8::new("plant/a").unwrap(),
            QoS::AtMostOnce,
        )],
        properties: Properties::default(),
    })
    .encode(Version::V5, &mut both)
    .unwrap();
    Packet::PingReq.encode(Version::V5, &mut both).unwrap();
    h.client.raw(&both).await;
    reads.entered.notified().await;

    h.revoke.end();
    // Let the end be seen before the SUBSCRIBE finishes.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    reads.go.add_permits(1);

    let mut served_ping = false;
    while let Some(packet) = h.client.recv().await {
        served_ping |= matches!(packet, Packet::PingResp);
    }
    assert!(!served_ping, "served a packet after the certificate ended");
}

fn anonymous_settings() -> Settings {
    Settings {
        anonymous_tenant: Some("acme".into()),
        ..Settings::default()
    }
}

fn anonymous_connect() -> Connect {
    Connect {
        username: None,
        password: None,
        ..connect(Version::V5)
    }
}

/// A 5.0 client connected on the anonymous switch, presenting `cert`.
async fn anonymous_connected(
    cert: Option<&[u8]>,
    reads: Option<Arc<dyn crate::read::Reads>>,
) -> Harness {
    let certs = cert.map(|cert| vec![cert.to_vec()]).unwrap_or_default();
    let mut h = start_presenting(anonymous_settings(), None, FakeWrites::new(), reads, certs);
    h.client.version = Some(Version::V5);
    h.client
        .send(Packet::Connect(anonymous_connect()), Version::V5)
        .await;
    assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);
    h
}

/// Holds every `tail` until `go` has a permit, and serves no records.
struct GatedReads {
    entered: Notify,
    go: tokio::sync::Semaphore,
}

impl Default for GatedReads {
    fn default() -> Self {
        Self {
            entered: Notify::new(),
            go: tokio::sync::Semaphore::new(0),
        }
    }
}

#[async_trait]
impl crate::read::Reads for GatedReads {
    fn shard_count(&self, _: &str, _: &str, _: &str) -> u32 {
        1
    }

    async fn tail(&self, _: &str, _: &str, _: &str, _: u32) -> Result<u64, crate::read::ReadError> {
        self.entered.notify_one();
        self.go.acquire().await.unwrap().forget();
        Err(crate::read::ReadError::Unavailable)
    }

    async fn read(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: u32,
        _: u64,
        _: usize,
        _: Duration,
    ) -> Result<crate::read::ReadPage, crate::read::ReadError> {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn a_connection_without_a_credential_to_forward_is_refused_on_a_cluster() {
    let settings = Settings {
        anonymous_tenant: Some("acme".into()),
        ..Settings::default()
    };
    let anonymous = |version| Connect {
        username: None,
        password: None,
        ..connect(version)
    };
    let clustered = || {
        let writes = FakeWrites::new();
        writes.may_forward.store(true, Ordering::SeqCst);
        writes
    };

    // 3.1.1 has no reason string: 0x05, not authorized.
    let mut h = start_with(settings.clone(), None, clustered());
    h.client
        .send(Packet::Connect(anonymous(Version::V311)), Version::V311)
        .await;
    let ack = connack(h.client.recv().await);
    assert_eq!(ack.reason, ReasonCode::NotAuthorized);
    assert!(h.client.closed().await);

    let mut h = start_with(settings.clone(), None, clustered());
    h.client.version = Some(Version::V5);
    h.client
        .send(Packet::Connect(anonymous(Version::V5)), Version::V5)
        .await;
    let ack = connack(h.client.recv().await);
    assert_eq!(ack.reason, ReasonCode::NotAuthorized);
    let text = ack.properties.reason_string.expect("a reason string");
    assert!(text.as_str().contains("tenant token"), "{text:?}");
    assert!(h.client.closed().await);

    // A token is forwardable, so the same cluster accepts it.
    let mut h = start_with(settings.clone(), None, clustered());
    h.client
        .send(Packet::Connect(connect(Version::V311)), Version::V311)
        .await;
    assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);

    // A single broker never forwards, so it still accepts anonymous clients.
    let mut h = start_with(settings, None, FakeWrites::new());
    h.client
        .send(Packet::Connect(anonymous(Version::V311)), Version::V311)
        .await;
    assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);
}

#[tokio::test(start_paused = true)]
async fn silent_connection_is_closed_at_the_auth_timeout() {
    let mut h = start(Settings::default(), None);
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert!(h.client.closed().await);
}

#[tokio::test(start_paused = true)]
async fn a_slow_auth_check_gets_a_connack_not_a_disconnect() {
    let settings = Settings {
        auth_timeout: Duration::from_millis(50),
        ..Settings::default()
    };
    let mut h = start(settings, None);
    h.client.version = Some(Version::V5);
    let mut c = connect(Version::V5);
    c.password = Some(Bytes::from_static(b"slow"));
    h.client.send(Packet::Connect(c), Version::V5).await;
    assert_eq!(
        connack(h.client.recv().await).reason,
        ReasonCode::ServerUnavailable
    );
    assert!(h.client.closed().await);
}

#[tokio::test(start_paused = true)]
async fn shutdown_cuts_a_slow_auth_check_short() {
    let mut h = start(Settings::default(), None);
    let mut c = connect(Version::V311);
    c.password = Some(Bytes::from_static(b"slow"));
    h.client.send(Packet::Connect(c), Version::V311).await;
    tokio::task::yield_now().await;
    h.shutdown.cancel();
    assert!(h.client.closed_at_once().await);
}

#[tokio::test(start_paused = true)]
async fn oversized_packet_before_connect_closes_the_connection() {
    let mut h = start(Settings::default(), None);
    // A CONNECT whose remaining length is 70,000 bytes, announced and never sent.
    h.client.raw(&[0x10, 0xF0, 0xA2, 0x04]).await;
    assert!(h.client.closed_at_once().await);
}

#[tokio::test(start_paused = true)]
async fn first_packet_must_be_connect() {
    let mut h = start(Settings::default(), None);
    h.client.send(Packet::PingReq, Version::V311).await;
    assert!(h.client.closed_at_once().await);
}

#[tokio::test(start_paused = true)]
async fn unsupported_protocol_level_is_answered_then_closed() {
    let mut h = start(Settings::default(), None);
    h.client
        .raw(b"\x10\x0C\x00\x04MQTT\x03\x02\x00\x1e\x00\x00")
        .await;
    assert_eq!(
        connack(h.client.recv().await).reason,
        ReasonCode::UnsupportedProtocolVersion
    );
    assert!(h.client.closed().await);
}

fn will(topic: &str, payload: &'static [u8], qos: QoS) -> Will {
    Will {
        topic: Utf8::new(topic.to_string()).unwrap(),
        payload: Bytes::from_static(payload),
        qos,
        retain: false,
        properties: Properties::default(),
    }
}

async fn wait_for_end(ended: &Arc<AtomicBool>) {
    for _ in 0..64 {
        if ended.load(Ordering::SeqCst) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("connection task did not finish");
}

#[tokio::test(start_paused = true)]
async fn will_is_published_on_abnormal_eof_with_topic_payload_and_headers() {
    for (version, qos) in [
        (Version::V311, QoS::AtMostOnce),
        (Version::V5, QoS::AtLeastOnce),
    ] {
        let writes = FakeWrites::new();
        let mut h = start_with(Settings::default(), None, Arc::clone(&writes));
        h.client.version = Some(version);
        let mut c = connect(version);
        let mut w = will("plant/dev-1/status", b"offline", qos);
        if version == Version::V5 {
            w.properties.content_type = Some(Utf8::new("text/plain").unwrap());
            w.properties.response_topic = Some(Utf8::new("plant/dev-1/resp").unwrap());
            w.properties.correlation_data = Some(Bytes::from_static(b"cid-1"));
            w.properties.payload_format_indicator = Some(true);
            w.properties.message_expiry_interval = Some(60);
            w.properties.will_delay_interval = Some(300);
            w.properties.user_properties = vec![(
                Utf8::new("reason").unwrap(),
                Utf8::new("power_loss").unwrap(),
            )];
        }
        c.will = Some(w);
        h.client.send(Packet::Connect(c), version).await;
        assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);

        // Drop the socket without DISCONNECT. Because sessions are clean
        // (session_expiry_interval == 0), even a non-zero will_delay_interval
        // publishes immediately on abnormal close (MQTT 5.0 §3.1.3.2.2).
        let ended = Arc::clone(&h.client.ended);
        drop(h.client);
        wait_for_end(&ended).await;

        let batches = writes.batches();
        assert_eq!(batches.len(), 1, "version={version:?}");
        let batch = &batches[0];
        assert_eq!(batch.target.namespace.as_ref(), "ns");
        assert_eq!(batch.target.stream.as_ref(), "plant");
        assert_eq!(batch.acknowledged, qos == QoS::AtLeastOnce);
        assert_eq!(batch.records.len(), 1);
        assert_eq!(batch.records[0].payload.as_ref(), b"offline");

        let headers = felix_wire::RecordHeaders::decode(batch.records[0].headers.clone()).unwrap();
        assert_eq!(
            headers.key.as_deref(),
            Some(b"plant/dev-1/status".as_slice())
        );
        let want_qos = if qos == QoS::AtMostOnce {
            &b"0"[..]
        } else {
            &b"1"[..]
        };
        assert!(
            headers
                .headers
                .iter()
                .any(|(k, v)| k == "felix.mqtt.qos" && v.as_ref() == want_qos)
        );
        if version == Version::V5 {
            assert!(
                headers
                    .headers
                    .iter()
                    .any(|(k, v)| k == "felix.mqtt.content_type" && v.as_ref() == b"text/plain")
            );
            assert!(headers.headers.iter().any(
                |(k, v)| k == "felix.mqtt.response_topic" && v.as_ref() == b"plant/dev-1/resp"
            ));
            assert!(
                headers
                    .headers
                    .iter()
                    .any(|(k, v)| k == "felix.mqtt.correlation_data" && v.as_ref() == b"cid-1")
            );
            assert!(
                headers
                    .headers
                    .iter()
                    .any(|(k, v)| k == "felix.mqtt.payload_format" && v.as_ref() == b"1")
            );
            assert!(
                headers
                    .headers
                    .iter()
                    .any(|(k, _)| k == "felix.mqtt.expiry")
            );
            assert!(
                headers
                    .headers
                    .iter()
                    .any(|(k, v)| k == "reason" && v.as_ref() == b"power_loss")
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn will_is_published_on_keepalive_timeout_and_revocation() {
    // Keepalive timeout
    let writes = FakeWrites::new();
    let mut h = start_with(Settings::default(), None, Arc::clone(&writes));
    h.client.version = Some(Version::V5);
    let mut c = connect(Version::V5);
    c.keep_alive = 10;
    c.will = Some(will("plant/dev-1/status", b"timeout", QoS::AtLeastOnce));
    h.client.send(Packet::Connect(c), Version::V5).await;
    assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);
    tokio::time::sleep(Duration::from_secs(16)).await;
    assert!(matches!(
        h.client.recv().await,
        Some(Packet::Disconnect(d)) if d.reason == ReasonCode::KeepAliveTimeout
    ));
    assert!(h.client.closed().await);
    assert_eq!(writes.batches().len(), 1);
    assert_eq!(writes.batches()[0].records[0].payload.as_ref(), b"timeout");

    // Token revocation
    let writes = FakeWrites::new();
    let mut h = start_with(Settings::default(), None, Arc::clone(&writes));
    h.client.version = Some(Version::V5);
    let mut c = connect(Version::V5);
    c.will = Some(will("plant/dev-1/status", b"revoked", QoS::AtMostOnce));
    h.client.send(Packet::Connect(c), Version::V5).await;
    assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);
    h.revoke.end();
    assert!(matches!(
        h.client.recv().await,
        Some(Packet::Disconnect(d)) if d.reason == ReasonCode::NotAuthorized
    ));
    assert!(h.client.closed().await);
    assert_eq!(writes.batches().len(), 1);
    assert_eq!(writes.batches()[0].records[0].payload.as_ref(), b"revoked");
}

#[tokio::test(start_paused = true)]
async fn normal_disconnect_suppresses_will_and_disconnect_with_will_publishes_it() {
    // 3.1.1 DISCONNECT and 5.0 DISCONNECT 0x00 suppress the will.
    for version in [Version::V311, Version::V5] {
        let writes = FakeWrites::new();
        let mut h = start_with(Settings::default(), None, Arc::clone(&writes));
        h.client.version = Some(version);
        let mut c = connect(version);
        c.will = Some(will("plant/dev-1/status", b"bye", QoS::AtLeastOnce));
        h.client.send(Packet::Connect(c), version).await;
        assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);
        h.client
            .send(
                Packet::Disconnect(Disconnect::new(ReasonCode::Success)),
                version,
            )
            .await;
        assert!(h.client.closed().await);
        assert!(
            writes.batches().is_empty(),
            "normal DISCONNECT must suppress will for {version:?}"
        );
    }

    // 5.0 DISCONNECT with DisconnectWithWillMessage (0x04) publishes the will.
    let writes = FakeWrites::new();
    let mut h = start_with(Settings::default(), None, Arc::clone(&writes));
    h.client.version = Some(Version::V5);
    let mut c = connect(Version::V5);
    c.will = Some(will(
        "plant/dev-1/status",
        b"explicit-lwt",
        QoS::AtLeastOnce,
    ));
    h.client.send(Packet::Connect(c), Version::V5).await;
    assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);
    h.client
        .send(
            Packet::Disconnect(Disconnect::new(ReasonCode::DisconnectWithWillMessage)),
            Version::V5,
        )
        .await;
    assert!(h.client.closed().await);
    let batches = writes.batches();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].records[0].payload.as_ref(), b"explicit-lwt");
}

#[tokio::test(start_paused = true)]
async fn graceful_server_shutdown_does_not_publish_will() {
    let writes = FakeWrites::new();
    let mut h = start_with(Settings::default(), None, Arc::clone(&writes));
    h.client.version = Some(Version::V5);
    let mut c = connect(Version::V5);
    c.will = Some(will("plant/dev-1/status", b"offline", QoS::AtLeastOnce));
    h.client.send(Packet::Connect(c), Version::V5).await;
    assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);
    h.shutdown.cancel();
    assert!(matches!(
        h.client.recv().await,
        Some(Packet::Disconnect(d)) if d.reason == ReasonCode::ServerShuttingDown
    ));
    assert!(h.client.closed().await);
    assert!(writes.batches().is_empty());
}

#[test]
fn invalid_or_unsupported_wills_are_rejected_at_connect() {
    let refusals = counting(async {
        // 1. Unmounted topic: 5.0 gets CONNACK TopicNameInvalid; 3.1.1 closes.
        let mut h = start(Settings::default(), None);
        h.client.version = Some(Version::V5);
        let mut c = connect(Version::V5);
        c.will = Some(will("last/words", b"bye", QoS::AtMostOnce));
        h.client.send(Packet::Connect(c), Version::V5).await;
        assert_eq!(
            connack(h.client.recv().await).reason,
            ReasonCode::TopicNameInvalid
        );
        assert!(h.client.closed().await);

        let mut h = start(Settings::default(), None);
        let mut c = connect(Version::V311);
        c.will = Some(will("last/words", b"bye", QoS::AtMostOnce));
        h.client.send(Packet::Connect(c), Version::V311).await;
        assert!(h.client.closed().await);

        // 2. Unauthorized principal: both 5.0 and 3.1.1 get CONNACK NotAuthorized.
        for version in [Version::V311, Version::V5] {
            let mut h = start(Settings::default(), None);
            h.client.version = Some(version);
            let mut c = connect(version);
            c.password = Some(Bytes::from_static(b"reader"));
            c.will = Some(will("plant/dev-1/status", b"bye", QoS::AtLeastOnce));
            h.client.send(Packet::Connect(c), version).await;
            assert_eq!(
                connack(h.client.recv().await).reason,
                ReasonCode::NotAuthorized
            );
            assert!(h.client.closed().await);
        }

        // 3. Retained will: 5.0 gets CONNACK RetainNotSupported; 3.1.1 closes.
        let mut h = start(Settings::default(), None);
        h.client.version = Some(Version::V5);
        let mut c = connect(Version::V5);
        let mut w = will("plant/dev-1/status", b"bye", QoS::AtMostOnce);
        w.retain = true;
        c.will = Some(w.clone());
        h.client.send(Packet::Connect(c), Version::V5).await;
        assert_eq!(
            connack(h.client.recv().await).reason,
            ReasonCode::RetainNotSupported
        );
        assert!(h.client.closed().await);

        let mut h = start(Settings::default(), None);
        let mut c = connect(Version::V311);
        c.will = Some(w);
        h.client.send(Packet::Connect(c), Version::V311).await;
        assert!(h.client.closed().await);

        // 4. QoS 2 will: 5.0 gets CONNACK QosNotSupported; 3.1.1 closes.
        let mut h = start(Settings::default(), None);
        h.client.version = Some(Version::V5);
        let mut c = connect(Version::V5);
        c.will = Some(will("plant/dev-1/status", b"bye", QoS::ExactlyOnce));
        h.client.send(Packet::Connect(c), Version::V5).await;
        assert_eq!(
            connack(h.client.recv().await).reason,
            ReasonCode::QosNotSupported
        );
        assert!(h.client.closed().await);

        let mut h = start(Settings::default(), None);
        let mut c = connect(Version::V311);
        c.will = Some(will("plant/dev-1/status", b"bye", QoS::ExactlyOnce));
        h.client.send(Packet::Connect(c), Version::V311).await;
        assert!(h.client.closed().await);

        // 5. Reserved `felix.` user property on will (5.0).
        let mut h = start(Settings::default(), None);
        h.client.version = Some(Version::V5);
        let mut c = connect(Version::V5);
        let mut w = will("plant/dev-1/status", b"bye", QoS::AtLeastOnce);
        w.properties.user_properties = vec![(
            Utf8::new("felix.mqtt.qos").unwrap(),
            Utf8::new("0").unwrap(),
        )];
        c.will = Some(w);
        h.client.send(Packet::Connect(c), Version::V5).await;
        assert_eq!(
            connack(h.client.recv().await).reason,
            ReasonCode::ImplementationSpecificError
        );
        assert!(h.client.closed().await);

        // 6. Oversized will (> max_record_bytes): 5.0 gets PacketTooLarge.
        let writes = FakeWrites::new();
        writes.max_record.store(16, Ordering::SeqCst);
        let mut h = start_with(Settings::default(), None, writes);
        h.client.version = Some(Version::V5);
        let mut c = connect(Version::V5);
        c.will = Some(will(
            "plant/dev-1/status",
            b"too-big-payload",
            QoS::AtMostOnce,
        ));
        h.client.send(Packet::Connect(c), Version::V5).await;
        assert_eq!(
            connack(h.client.recv().await).reason,
            ReasonCode::PacketTooLarge
        );
        assert!(h.client.closed().await);
    });

    assert_eq!(refusals.get("unmounted"), 2);
    assert_eq!(refusals.get("not_authorized"), 2);
    assert_eq!(refusals.get("retain_unsupported"), 2);
    assert_eq!(refusals.get("qos2_unsupported"), 2);
    assert_eq!(refusals.get("reserved_header"), 1);
    assert_eq!(refusals.get("record_too_large"), 1);
}

#[tokio::test(start_paused = true)]
async fn empty_client_id_is_assigned_under_5_and_clean_sessions_only_under_3_1_1() {
    let mut h = start(Settings::default(), None);
    h.client.version = Some(Version::V5);
    let mut c = connect(Version::V5);
    c.client_id = Utf8::new("").unwrap();
    h.client.send(Packet::Connect(c), Version::V5).await;
    let ack = connack(h.client.recv().await);
    assert_eq!(ack.reason, ReasonCode::Success);
    assert!(ack.properties.assigned_client_identifier.is_some());

    let mut h = start(Settings::default(), None);
    let mut c = connect(Version::V311);
    c.client_id = Utf8::new("").unwrap();
    c.clean_start = false;
    h.client.send(Packet::Connect(c), Version::V311).await;
    assert_eq!(
        connack(h.client.recv().await).reason,
        ReasonCode::ClientIdentifierNotValid
    );
}

#[tokio::test(start_paused = true)]
async fn keepalive_is_capped_and_a_missing_one_is_replaced() {
    let settings = Settings {
        keepalive_max_secs: 60,
        ..Settings::default()
    };
    for (asked, want) in [(0u16, Some(60u16)), (3600, Some(60)), (30, None)] {
        let mut h = start(settings.clone(), None);
        h.client.version = Some(Version::V5);
        let mut c = connect(Version::V5);
        c.keep_alive = asked;
        h.client.send(Packet::Connect(c), Version::V5).await;
        let ack = connack(h.client.recv().await);
        assert_eq!(ack.properties.server_keep_alive, want, "asked for {asked}");
    }
}

#[tokio::test(start_paused = true)]
async fn silence_past_one_and_a_half_keepalives_closes_the_connection() {
    let mut h = connected(Version::V311).await;
    // Keepalive 30 s: still open at 44 s, closed by 46 s.
    tokio::time::sleep(Duration::from_secs(44)).await;
    h.client.send(Packet::PingReq, Version::V311).await;
    assert_eq!(h.client.recv().await, Some(Packet::PingResp));
    tokio::time::sleep(Duration::from_secs(44)).await;
    assert!(!h.client.ended.load(Ordering::SeqCst));
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(h.client.closed_at_once().await);
}

#[tokio::test(start_paused = true)]
async fn subscribe_is_refused_and_unsubscribe_finds_nothing() {
    for (version, want) in [
        (Version::V5, ReasonCode::NotAuthorized),
        (Version::V311, ReasonCode::UnspecifiedError),
    ] {
        let mut h = connected(version).await;
        let filters = vec![
            SubscribeFilter::new(Utf8::new("a/#").unwrap(), QoS::AtLeastOnce),
            SubscribeFilter::new(Utf8::new("b/+").unwrap(), QoS::AtMostOnce),
        ];
        h.client
            .send(
                Packet::Subscribe(Subscribe {
                    packet_id: 3,
                    filters,
                    properties: Properties::default(),
                }),
                version,
            )
            .await;
        match h.client.recv().await {
            Some(Packet::SubAck(ack)) => {
                assert_eq!(ack.packet_id, 3);
                assert_eq!(ack.reasons, vec![want, want]);
            }
            other => panic!("expected SUBACK, got {other:?}"),
        }
        h.client
            .send(
                Packet::Unsubscribe(Unsubscribe {
                    packet_id: 4,
                    filters: vec![Utf8::new("a/#").unwrap()],
                    properties: Properties::default(),
                }),
                version,
            )
            .await;
        match h.client.recv().await {
            Some(Packet::UnsubAck(ack)) => assert_eq!(ack.packet_id, 4),
            other => panic!("expected UNSUBACK, got {other:?}"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_second_connect_is_a_protocol_error() {
    let mut h = connected(Version::V5).await;
    h.client
        .send(Packet::Connect(connect(Version::V5)), Version::V5)
        .await;
    assert!(matches!(
        h.client.recv().await,
        Some(Packet::Disconnect(d)) if d.reason == ReasonCode::ProtocolError
    ));
    assert!(h.client.closed().await);
}

// Real time: the end is read from the wall clock, which a paused runtime does
// not move.
#[tokio::test]
async fn connection_ends_when_the_token_expires() {
    let soon = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        + 3;
    let mut h = start(Settings::default(), Some(soon));
    h.client.version = Some(Version::V5);
    let mut c = connect(Version::V5);
    c.keep_alive = 600;
    h.client.send(Packet::Connect(c), Version::V5).await;
    assert_eq!(connack(h.client.recv().await).reason, ReasonCode::Success);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!h.client.ended.load(Ordering::SeqCst));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(30), h.client.recv()).await,
        Ok(Some(Packet::Disconnect(d))) if d.reason == ReasonCode::NotAuthorized
    ));
}

#[tokio::test(start_paused = true)]
async fn connection_ends_when_the_credential_is_revoked() {
    let mut h = connected(Version::V5).await;
    h.revoke.end();
    assert!(matches!(
        h.client.recv().await,
        Some(Packet::Disconnect(d)) if d.reason == ReasonCode::NotAuthorized
    ));
}

#[tokio::test(start_paused = true)]
async fn shutdown_tells_a_5_client_and_closes() {
    let mut h = connected(Version::V5).await;
    h.shutdown.cancel();
    assert!(matches!(
        h.client.recv().await,
        Some(Packet::Disconnect(d)) if d.reason == ReasonCode::ServerShuttingDown
    ));
    assert!(h.client.closed().await);
}

/// Sums `felix_mqtt_refused_total` by reason.
#[derive(Default)]
struct Refusals {
    counts: Arc<std::sync::Mutex<std::collections::HashMap<String, u64>>>,
}

impl Refusals {
    fn get(&self, reason: &str) -> u64 {
        self.counts
            .lock()
            .unwrap()
            .get(reason)
            .copied()
            .unwrap_or(0)
    }
}

struct Tally {
    reason: String,
    counts: Arc<std::sync::Mutex<std::collections::HashMap<String, u64>>>,
}

impl metrics::CounterFn for Tally {
    fn increment(&self, value: u64) {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(self.reason.clone())
            .or_default() += value;
    }

    fn absolute(&self, _: u64) {}
}

impl metrics::Recorder for Refusals {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        if key.name() != "felix_mqtt_refused_total" {
            return metrics::Counter::noop();
        }
        let reason = key
            .labels()
            .find(|label| label.key() == "reason")
            .map(|label| label.value().to_string())
            .unwrap_or_default();
        metrics::Counter::from_arc(Arc::new(Tally {
            reason,
            counts: Arc::clone(&self.counts),
        }))
    }

    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

/// Run `test` on a paused single-thread runtime with the refusal counter
/// recorded. The connection tasks run on this thread, so the thread-local
/// recorder sees what they count.
fn counting<F: std::future::Future<Output = ()>>(test: F) -> Refusals {
    let refusals = Refusals::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    metrics::with_local_recorder(&refusals, || runtime.block_on(test));
    refusals
}

#[test]
fn a_publish_to_an_unmounted_topic_closes_a_3_1_1_connection() {
    let refusals = counting(async {
        let mut h = connected(Version::V311).await;
        h.client
            .send(
                Packet::Publish(publish_to("yard/gate", QoS::AtLeastOnce, Some(1))),
                Version::V311,
            )
            .await;
        assert!(h.client.closed().await);
    });
    assert_eq!(refusals.get("unmounted"), 1);
}

#[test]
fn a_5_client_is_told_per_message_that_a_topic_is_unmounted() {
    let refusals = counting(async {
        let mut h = connected(Version::V5).await;
        h.client
            .send(
                Packet::Publish(publish_to("yard/gate", QoS::AtLeastOnce, Some(7))),
                Version::V5,
            )
            .await;
        match h.client.recv().await {
            Some(Packet::PubAck(ack)) => {
                assert_eq!(ack.packet_id, 7);
                assert_eq!(ack.reason, ReasonCode::TopicNameInvalid);
            }
            other => panic!("expected PUBACK, got {other:?}"),
        }
        h.client
            .send(
                Packet::Publish(publish_to("yard/gate", QoS::AtLeastOnce, Some(8))),
                Version::V5,
            )
            .await;
        assert!(matches!(
            h.client.recv().await,
            Some(Packet::PubAck(ack)) if ack.packet_id == 8 && ack.reason == ReasonCode::TopicNameInvalid
        ));
        // The connection is still good.
        h.client.send(Packet::PingReq, Version::V5).await;
        assert!(matches!(h.client.recv().await, Some(Packet::PingResp)));
    });
    assert_eq!(refusals.get("unmounted"), 2);
}

#[test]
fn an_unmounted_qos_0_publish_disconnects_a_5_client() {
    let refusals = counting(async {
        let mut h = connected(Version::V5).await;
        h.client
            .send(
                Packet::Publish(publish_to("yard/gate", QoS::AtMostOnce, None)),
                Version::V5,
            )
            .await;
        assert!(matches!(
            h.client.recv().await,
            Some(Packet::Disconnect(d)) if d.reason == ReasonCode::TopicNameInvalid
        ));
        assert!(h.client.closed().await);
    });
    assert_eq!(refusals.get("unmounted"), 1);
}

#[test]
fn a_topic_that_is_only_a_prefix_of_a_mount_is_unmounted() {
    let refusals = counting(async {
        let mut h = connected(Version::V5).await;
        for topic in ["plant", "plan", "Plant/x"] {
            h.client
                .send(
                    Packet::Publish(publish_to(topic, QoS::AtLeastOnce, Some(1))),
                    Version::V5,
                )
                .await;
            assert!(
                matches!(
                    h.client.recv().await,
                    Some(Packet::PubAck(ack)) if ack.reason == ReasonCode::TopicNameInvalid
                ),
                "{topic}"
            );
        }
    });
    assert_eq!(refusals.get("unmounted"), 3);
}

/// What the decoder already refuses, and the one thing it lets through: an
/// empty name under a topic alias, which this listener never offered.
#[test]
fn an_invalid_topic_name_is_a_protocol_error_counted_apart() {
    let refusals = counting(async {
        let mut h = connected(Version::V311).await;
        // PUBLISH QoS 0 to "a/+", written by hand because the encoder
        // would not.
        h.client
            .raw(&[0x30, 7, 0, 3, b'a', b'/', b'+', b'x', b'y'])
            .await;
        assert!(h.client.closed().await);

        let mut h = connected(Version::V5).await;
        h.client
            .raw(&[0x30, 7, 0, 3, b'a', b'/', b'#', 0, b'x'])
            .await;
        assert!(matches!(
            h.client.recv().await,
            Some(Packet::Disconnect(d)) if d.reason == ReasonCode::TopicNameInvalid
        ));
        assert!(h.client.closed().await);

        let mut h = connected(Version::V5).await;
        let mut aliased = publish_to("", QoS::AtLeastOnce, Some(1));
        aliased.properties.topic_alias = Some(1);
        h.client.send(Packet::Publish(aliased), Version::V5).await;
        assert!(matches!(
            h.client.recv().await,
            Some(Packet::Disconnect(d)) if d.reason == ReasonCode::TopicNameInvalid
        ));
        assert!(h.client.closed().await);
    });
    assert_eq!(refusals.get("invalid_topic_name"), 3);
    assert_eq!(refusals.get("unmounted"), 0);
}
