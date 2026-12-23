//! A forward routed to a stream or cache that was deleted and created again,
//! from the sending broker's own routes, over the peer transport, into the
//! Raft group the owner leads.

use super::*;
use crate::serving::cache_routing::{apply_cache_op, apply_counter_op, put_request};
use crate::serving::forward::{
    CacheRequest, ForwardError, ForwardKey, ForwardTarget, forward_lease_put_if, forward_publish,
};
use crate::shards::raft::RaftShards;
use crate::shards::raft::tests as fixture;
use crate::shards::routing::{Dispatch, EngineShards, IngressRouter, dispatch_write};
use felix_replication::peer::{PeerPool, PeerServer, PeerTransportConfig};
use tokio_util::sync::CancellationToken;

pub(super) const OLD: u64 = fixture::INCARNATION;
pub(super) const NEW: u64 = OLD + 1;
const SENDER: &str = "broker-b";

fn cache_shard() -> crate::shards::ShardKey {
    crate::shards::ShardKey {
        kind: crate::shards::ShardKind::Cache,
        ..fixture::key(CACHE, 0)
    }
}

pub(super) fn transport() -> PeerTransportConfig {
    PeerTransportConfig {
        bind: "127.0.0.1:0".parse().expect("addr"),
        ..Default::default()
    }
}

/// The routes a broker holding `shards` sends by, with the owner at `owner`.
fn routes_to(shards: &Arc<RaftShards>, owner: std::net::SocketAddr) -> Arc<IngressRouter> {
    let router = Arc::new(ShardRouter::new(
        SENDER,
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let node = NodeRef {
        node_id: LOCAL.to_string(),
        advertise_addr: owner,
        region: "us-west-2".to_string(),
        live: true,
    };
    let nodes: HashMap<String, NodeRef> = [(LOCAL.to_string(), node)].into_iter().collect();
    router.publish(RoutingTable::default(), &nodes);
    let ingress = IngressRouter::new(router);
    ingress.set_engine_shards(Arc::clone(shards) as Arc<dyn EngineShards>);
    Arc::new(ingress)
}

/// Which of the two gates on storing record headers are open.
#[derive(Clone, Copy)]
pub(super) struct Headers {
    /// This broker may store them at all.
    pub(super) broker: bool,
    /// Every member of a Raft group reads them.
    pub(super) raft: bool,
}

async fn broker_on(root: &TempDir, headers: Headers) -> Arc<Broker> {
    let broker = fixture::cache_broker(root.path(), CACHE).await;
    broker.record_headers_when(move || headers.broker);
    broker.read_record_headers_when(|| true);
    broker.allow_raft_record_headers_when(move || headers.raft);
    broker
}

const TAKES_HEADERS: Headers = Headers {
    broker: true,
    raft: true,
};

/// Delete the stream and the cache on `broker` and create both again.
pub(super) async fn recreate(broker: &Broker) {
    let removed = broker
        .remove_stream_from_catalog(TENANT, NAMESPACE, STREAM, Some(OLD))
        .await;
    assert!(removed.expect("delete"));
    let removed = broker.unregister_cache(TENANT, NAMESPACE, CACHE).await;
    assert!(removed.expect("delete"));
    let stream = StreamMetadata {
        durable: true,
        incarnation: NEW,
        replication_factor: Some(1),
        consistency: ConsistencyLevel::Quorum,
        ..Default::default()
    };
    broker
        .register_stream(TENANT, NAMESPACE, STREAM, stream)
        .await
        .expect("stream");
    let cache = felix_broker::CacheMetadata {
        consistency: ConsistencyLevel::Quorum,
        incarnation: NEW,
        replication_factor: Some(1),
    };
    broker
        .register_cache(TENANT, NAMESPACE, CACHE, cache)
        .await
        .expect("cache");
}

/// `broker-a`, which leads `orders` and `sessions` on Raft and listens for
/// forwards.
pub(super) struct Owner {
    /// What the listener hands each forward to.
    pub(super) handler: Arc<ForwardingHandler>,
    pub(super) broker: Arc<Broker>,
    pub(super) shards: Arc<RaftShards>,
    pub(super) addr: std::net::SocketAddr,
    stop: CancellationToken,
    _root: TempDir,
}

impl Owner {
    pub(super) async fn new(auth: Arc<BrokerAuth>) -> Self {
        Self::with_headers(auth, TAKES_HEADERS).await
    }

    pub(super) async fn with_headers(auth: Arc<BrokerAuth>, headers: Headers) -> Self {
        let root = tempfile::tempdir().expect("tempdir");
        let broker = broker_on(&root, headers).await;
        let shards = fixture::batched_shards(&broker);
        let (router, ingress) = fixture::routes(&shards);
        let engine = Arc::new(StreamEngine::new(Some(ingress)));
        engine.set_raft(Arc::clone(&shards));
        let handler = Arc::new(ForwardingHandler::new(
            Arc::clone(&broker),
            engine,
            router,
            "10.0.0.1:7001".to_string(),
            Duration::from_secs(10),
            auth,
        ));
        let served = Arc::clone(&handler) as Arc<dyn PeerRequestHandler>;
        let server = PeerServer::bind(LOCAL.to_string(), &transport(), served).expect("bind");
        let addr = server.local_addr().expect("addr");
        let stop = CancellationToken::new();
        tokio::spawn(server.serve(stop.clone()));
        let owner = Self {
            handler,
            broker,
            shards,
            addr,
            stop,
            _root: root,
        };
        owner.serve(OLD).await;
        owner
    }

    /// Lead both shards at `incarnation`.
    pub(super) async fn serve(&self, incarnation: u64) {
        let both = [fixture::key(STREAM, 0), cache_shard()];
        // Each pass is the whole feed, so both are fed until both are led.
        let assigned = both.clone().map(|key| fixture::assigned(key, incarnation));
        self.shards
            .take(&mut fixture::assignments(assigned.clone()))
            .await;
        let stored = assigned.map(|one| fixture::stored(one, &[&self.shards]));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while both.iter().any(|key| self.shards.leading(key).is_none()) {
            assert!(tokio::time::Instant::now() < deadline, "not led");
            self.shards
                .take(&mut fixture::assignments(stored.clone()))
                .await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub(super) async fn recreate(&self) {
        recreate(&self.broker).await;
        self.serve(NEW).await;
    }

    pub(super) async fn stored(&self) -> Vec<Bytes> {
        self.broker
            .read_durable(TENANT, NAMESPACE, STREAM, 0, 0, 1 << 20)
            .await
            .expect("read")
            .into_iter()
            .map(|record| record.payload)
            .collect()
    }

    pub(super) async fn cached(&self, key: &str) -> Option<Bytes> {
        let raft = self.shards.shard_for(&cache_shard()).expect("a member");
        let read = raft.cache_read(key, Duration::from_secs(5)).await;
        read.expect("read").map(|(value, _)| value)
    }

    pub(super) async fn counted(&self, key: &str) -> Option<i64> {
        let raft = self.shards.shard_for(&cache_shard()).expect("a member");
        let read = raft.counter_read(key, Duration::from_secs(5)).await;
        read.expect("read")
    }

    pub(super) async fn stop(self) {
        self.stop.cancel();
        EngineShards::shutdown(&*self.shards).await;
    }
}

/// `broker-b`, which holds no member of either shard and forwards by
/// placement.
pub(super) struct Sender {
    pub(super) broker: Arc<Broker>,
    pub(super) shards: Arc<RaftShards>,
    pub(super) ingress: Arc<IngressRouter>,
    pub(super) engine: Arc<StreamEngine>,
    pub(super) pool: Arc<PeerPool>,
    pub(super) token: String,
    _root: TempDir,
}

impl Sender {
    pub(super) async fn new(owner: std::net::SocketAddr, credentials: &Credentials) -> Self {
        let root = tempfile::tempdir().expect("tempdir");
        let broker = broker_on(&root, TAKES_HEADERS).await;
        let runtime = felix_replication::raft::GroupRuntime::start(
            SENDER,
            Default::default(),
            Arc::new(crate::shards::raft::standalone::NoPeers),
        )
        .expect("runtime");
        let shards = RaftShards::new(
            Arc::clone(&broker),
            runtime,
            SENDER.to_string(),
            fixture::no_fleet(),
        );
        let ingress = routes_to(&shards, owner);
        let engine = Arc::new(StreamEngine::new(Some(Arc::clone(&ingress))));
        engine.set_raft(Arc::clone(&shards));
        let pool = PeerPool::new(SENDER.to_string(), transport(), CancellationToken::new());
        let cache = format!("cache:{TENANT}/{NAMESPACE}/{CACHE}");
        let sender = Self {
            broker,
            shards,
            ingress,
            engine,
            pool: pool.expect("pool"),
            token: credentials.token(&[
                &format!("stream.publish:stream:{TENANT}/{NAMESPACE}/{STREAM}"),
                &format!("cache.write:{cache}"),
                &format!("cache.read:{cache}"),
            ]),
            _root: root,
        };
        sender.sees(OLD).await;
        sender
    }

    /// The assignment feed brings both shards at `incarnation`.
    pub(super) async fn sees(&self, incarnation: u64) {
        let both = [fixture::key(STREAM, 0), cache_shard()];
        let assigned = both.map(|key| fixture::assigned(key, incarnation));
        self.shards.take(&mut fixture::assignments(assigned)).await;
    }

    /// Where this broker's routes send `shard` now.
    pub(super) async fn resolve(&self, shard: &crate::shards::ShardKey) -> ForwardTarget {
        match dispatch_write(Some(&self.ingress), &self.engine, shard).await {
            Dispatch::Forward {
                node_id,
                advertise_addr,
                generation,
                incarnation,
            } => ForwardTarget {
                node_id,
                advertise_addr,
                generation,
                incarnation,
            },
            other => panic!("not forwarded: {other:?}"),
        }
    }

    pub(super) async fn publish_to(
        &self,
        target: &ForwardTarget,
        payload: &'static [u8],
        producer: Option<ForwardProducer>,
    ) -> Result<Option<(u64, u64)>, ForwardError> {
        forward_publish(
            &*self.pool,
            target,
            &forward_key(STREAM),
            AckMode::OnCommit,
            &self.token,
            vec![Bytes::from_static(payload)],
            None,
            producer,
            Duration::from_secs(10),
        )
        .await
    }

    pub(super) async fn publish(
        &self,
        payload: &'static [u8],
    ) -> Result<Option<(u64, u64)>, ForwardError> {
        let target = self.resolve(&fixture::key(STREAM, 0)).await;
        self.publish_to(&target, payload, None).await
    }

    pub(super) async fn cache(
        &self,
        key: &str,
        request: CacheRequest,
    ) -> anyhow::Result<Option<Bytes>> {
        apply_cache_op(
            (&self.engine, Duration::from_secs(10)),
            Some(&self.ingress),
            Some(&self.pool),
            &(&self.token).into(),
            TENANT,
            NAMESPACE,
            CACHE,
            key,
            request,
        )
        .await
    }

    pub(super) async fn count(&self, key: &str, delta: Option<i64>) -> anyhow::Result<Option<i64>> {
        let request = delta.map_or(CacheRequest::CounterGet, |delta| CacheRequest::CounterAdd {
            delta,
        });
        apply_counter_op(
            &self.broker,
            (&self.engine, Duration::from_secs(10)),
            Some(&self.ingress),
            Some(&self.pool),
            &(&self.token).into(),
            TENANT,
            NAMESPACE,
            CACHE,
            key,
            request,
        )
        .await
    }

    pub(super) async fn stop(self) {
        self.pool.shutdown().await;
        EngineShards::shutdown(&*self.shards).await;
    }
}

fn forward_key(name: &str) -> ForwardKey {
    ForwardKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: name.to_string(),
        shard: 0,
    }
}

/// Refused as routed by another incarnation, and so with nothing written.
#[track_caller]
fn stale<T: std::fmt::Debug>(answer: Result<T, ForwardError>) {
    match answer {
        Err(ForwardError::Refused {
            code: Some(ErrorCode::StaleRoute),
            detail,
            ..
        }) => assert!(detail.contains("incarnation"), "{detail}"),
        other => panic!("not refused as a stale route: {other:?}"),
    }
}

/// [`stale`], as the client is told: the shard is unavailable, retry.
#[track_caller]
fn stale_to_client<T: std::fmt::Debug>(answer: anyhow::Result<T>) {
    use crate::serving::quic::client_error::ClientError;
    let err = answer.expect_err("served by the re-created cache");
    match ClientError::from_anyhow(&err).into_message() {
        felix_wire::Message::Error {
            code,
            retry,
            detail,
            ..
        } => {
            assert_eq!(code, Some(felix_wire::ErrorCode::ShardUnavailable), "{err}");
            assert_ne!(retry, Some(felix_wire::RetryClass::Fatal), "{err}");
            assert_eq!(
                detail.and_then(|detail| detail.reason).as_deref(),
                Some(felix_wire::shard_unavailable_reason::STALE),
                "{err}"
            );
        }
        other => panic!("not an error: {other:?}"),
    }
}

/// **A publish a broker routed to a deleted stream is not written to the one
/// created again under its name.** The sender has not seen the re-creation;
/// the owner leads the new stream's group already. Once the sender's routes
/// catch up, its publishes are taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_routed_to_the_deleted_stream_does_not_reach_the_new_one() {
    let credentials = Credentials::new();
    let owner = Owner::new(Arc::clone(&credentials.auth)).await;
    let sender = Sender::new(owner.addr, &credentials).await;
    sender.publish(b"before").await.expect("the old stream");
    // Resolved before the re-creation, sent after it.
    let resolved = sender.resolve(&fixture::key(STREAM, 0)).await;
    owner.recreate().await;

    let plain = sender.publish(b"stale").await;
    assert_eq!(owner.stored().await, [""; 0], "written to the new stream");
    stale(plain);
    for per_record in [false, true] {
        let producer = ForwardProducer {
            producer_id: 77,
            sequence: 0,
            per_record,
        };
        stale(sender.publish_to(&resolved, b"stale", Some(producer)).await);
    }
    assert_eq!(owner.stored().await, [""; 0], "written to the new stream");

    sender.sees(NEW).await;
    // The route a request was resolved by goes with it, whatever this broker
    // learned since.
    stale(sender.publish_to(&resolved, b"stale", None).await);
    sender.publish(b"after").await.expect("the new stream");
    assert_eq!(owner.stored().await, ["after"]);
    sender.stop().await;
    owner.stop().await;
}

/// **A handle resolved before the stream was deleted does not write to the
/// one created again under its name**, though its shard is led here at the
/// new stream's term. A connection caches handles, so one can outlive its
/// stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handle_to_the_deleted_stream_does_not_write_to_the_new_one() {
    use crate::serving::direct_publish::{DirectPublishError, LocalTarget, publish_direct};

    let owner = Owner::new(Credentials::new().auth).await;
    let engine = fixture::engine(&owner.shards);
    let orders = fixture::key(STREAM, 0);
    let resolve = || async {
        let resolved = owner
            .broker
            .resolve_stream_handle(TENANT, NAMESPACE, STREAM, 0)
            .await;
        resolved.expect("handle")
    };
    let publish = async |handle: felix_broker::StreamHandle, payload: &'static [u8]| {
        let target = LocalTarget {
            handle,
            shard: Some(orders.clone()),
            generation: owner.shards.leading(&orders).expect("a term"),
        };
        let payloads = [Bytes::from_static(payload)];
        let patience = Duration::from_secs(10);
        publish_direct(
            &owner.broker,
            None,
            &engine,
            target,
            &payloads,
            None,
            patience,
        )
        .await
    };

    let old = resolve().await;
    publish(old.clone(), b"before")
        .await
        .expect("the old stream");
    owner.recreate().await;

    match publish(old.clone(), b"stale").await {
        Err(DirectPublishError::NotWritten(err)) => assert!(
            matches!(
                err.downcast_ref(),
                Some(felix_broker::BrokerError::StreamHandleInactive(id)) if *id == old.id()
            ),
            "{err:#}"
        ),
        other => panic!("not refused: {other:?}"),
    }
    publish(resolve().await, b"after")
        .await
        .expect("the new stream");
    assert_eq!(owner.stored().await, ["after"]);
    owner.stop().await;
}

/// **No cache or counter operation routed to a deleted cache is applied to
/// the one created again under its name**, and no read is answered from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_op_routed_to_the_deleted_cache_does_not_reach_the_new_one() {
    let credentials = Credentials::new();
    let owner = Owner::new(Arc::clone(&credentials.auth)).await;
    let sender = Sender::new(owner.addr, &credentials).await;
    let put = |value| put_request(Bytes::from_static(value), None);
    sender.cache("k", put(b"before")).await.expect("put");
    owner.recreate().await;

    let written = sender.cache("k", put(b"stale")).await;
    assert_eq!(owner.cached("k").await, None, "written to the new cache");
    stale_to_client(written);
    let absent = CacheRequest::PutIf {
        value: Bytes::from_static(b"stale"),
        ttl_ms: 0,
        condition: felix_storage::CacheCondition::Absent,
    };
    stale_to_client(sender.cache("k", absent.clone()).await);
    let target = sender.resolve(&cache_shard()).await;
    let key = forward_key(CACHE);
    let lease = forward_lease_put_if(&*sender.pool, &target, &key, "k", &sender.token, &absent);
    stale(lease.await);
    stale_to_client(sender.count("n", Some(5)).await);
    assert_eq!(owner.cached("k").await, None, "written to the new cache");
    assert_eq!(owner.counted("n").await, None, "counted in the new cache");

    sender.sees(NEW).await;
    sender.cache("k", put(b"after")).await.expect("put");
    assert_eq!(sender.count("n", Some(2)).await.expect("add"), Some(2));
    // A sender behind again neither reads nor deletes what the new one holds.
    sender.sees(OLD).await;
    for request in [
        CacheRequest::Get,
        CacheRequest::GetVersioned,
        CacheRequest::Delete,
        CacheRequest::DeleteIf { version: 1 },
    ] {
        stale_to_client(sender.cache("k", request).await);
    }
    stale_to_client(sender.count("n", None).await);
    assert_eq!(owner.cached("k").await.as_deref(), Some(&b"after"[..]));
    sender.stop().await;
    owner.stop().await;
}

/// What waits at the owner while the stream and the cache are created again.
#[derive(Debug, Clone, Copy)]
enum Waiting {
    /// Guarded twice. The handle, resolved after the wait, is the new
    /// stream's and refuses first, so this fails only without both that check
    /// and the group being held from the check on.
    Publish,
    Put,
}

/// **A re-creation after the owner's check does not let the write through.**
/// The owner waits for the tenant's keys with the check passed; the stream
/// and the cache are created again meanwhile. The write was checked against
/// the deleted one's group and is proposed to no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recreation_between_the_check_and_the_proposal_is_not_written_to() {
    for waiting in [Waiting::Publish, Waiting::Put] {
        let mut in_time = false;
        for _ in 0..5 {
            in_time = recreated_after_the_check(waiting).await;
            if in_time {
                break;
            }
        }
        assert!(
            in_time,
            "{waiting:?}: never led again while the owner waited"
        );
    }
}

/// Whether the re-creation was over before the owner stopped waiting for the
/// keys, which a loaded machine can miss. One write at a time: the owner asks
/// for a tenant's keys once however many requests wait, so its request says
/// that this write has passed the check.
async fn recreated_after_the_check(waiting: Waiting) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let credentials = Credentials::new();
    let keys = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let store = crate::serving::auth::ControlPlaneKeyStore::new(
        format!("http://{}", keys.local_addr().expect("addr")),
        Arc::new(TenantKeyCache::default()),
    );
    let auth = Arc::new(BrokerAuth::with_key_store(Arc::new(store)));
    let owner = Owner::new(auth).await;
    let sender = Sender::new(owner.addr, &credentials).await;

    let meanwhile = async {
        let (mut asked, _) = keys.accept().await.expect("the keys are asked for");
        let started = tokio::time::Instant::now();
        owner.recreate().await;
        let took = started.elapsed();
        let body = serde_json::to_string(&jwks()).expect("json");
        let _ = asked.read(&mut [0; 4096]).await.expect("request");
        let answer = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        // The owner may have given up on the answer by now.
        let _ = asked.write_all(answer.as_bytes()).await;
        (asked, took)
    };
    // The owner waits 5 s for the keys. Within that, the write is sent again
    // by the sender and meets the check.
    let in_time = |took: Duration| took < Duration::from_secs(4);
    let in_time = match waiting {
        Waiting::Publish => {
            let (published, (_asked, took)) = tokio::join!(sender.publish(b"stale"), meanwhile);
            assert_eq!(owner.stored().await, [""; 0], "written to the new stream");
            if in_time(took) {
                stale(published);
            }
            in_time(took)
        }
        Waiting::Put => {
            let request = put_request(Bytes::from_static(b"stale"), None);
            let (put, (_asked, took)) = tokio::join!(sender.cache("k", request), meanwhile);
            assert_eq!(owner.cached("k").await, None, "written to the new cache");
            if in_time(took) {
                stale_to_client(put);
            }
            in_time(took)
        }
    };
    sender.stop().await;
    owner.stop().await;
    in_time
}

/// **A route from before incarnations names none, and is served as before.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forward_that_names_no_incarnation_is_served() {
    let credentials = Credentials::new();
    let owner = Owner::new(Arc::clone(&credentials.auth)).await;
    let sender = Sender::new(owner.addr, &credentials).await;
    sender.sees(0).await;
    let target = sender.resolve(&fixture::key(STREAM, 0)).await;
    assert_eq!(target.incarnation, 0);

    sender.publish(b"plain").await.expect("publish");
    let put = put_request(Bytes::from_static(b"plain"), None);
    sender.cache("k", put).await.expect("put");
    assert_eq!(sender.count("n", Some(2)).await.expect("add"), Some(2));

    assert_eq!(owner.stored().await, ["plain"]);
    assert_eq!(owner.cached("k").await.as_deref(), Some(&b"plain"[..]));
    sender.stop().await;
    owner.stop().await;
}
