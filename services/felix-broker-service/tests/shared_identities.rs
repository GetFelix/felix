//! Several principals over one client's connections (`Connection::with_identity`).
//!
//! A gateway holds one `Connection` and acts for each of its users through a
//! handle that shares the connections. What has to hold is that the broker
//! still checks every request against the token of the user it is for: one
//! user's grants never cover another's publish, subscribe, cache or group
//! request, even though their streams sit on the same connections, and one
//! user's token expiring or being cut off leaves the others alone. Each user
//! also has its own subscription cap and publish byte budget on the
//! connection, under a ceiling they all share.
//!
//! Run with `cargo test -p felix-broker-service --test shared_identities`.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::SigningKey as Ed25519SigningKey;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use felix_authz::{
    FelixClaims, FelixTokenIssuer, Jwks, TenantId, TenantKeyCache, TenantKeyMaterial,
};
use felix_broker::{Broker, CacheMetadata, StreamMetadata};
use felix_broker_service::serving::{auth::BrokerAuth, quic};
use felix_client::{ClientConfig, Connection, Subscription, TokenFuture, TokenProvider};
use felix_storage::LogCache;
use felix_storage::log::{FsyncMode, LogConfig};
use felix_transport::{QuicServer, TransportConfig};
use felix_wire::AckMode;
use quinn::ClientConfig as QuinnClientConfig;
use rcgen::generate_simple_self_signed;
use rustls::RootCertStore;
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const PRIVATE_KEY: [u8; 32] = [11u8; 32];
const KID: &str = "k1";
const TENANT: &str = "t1";
const NS: &str = "default";
const CACHE: &str = "sessions";
const QUEUE: &str = "jobs";

#[path = "support/standalone.rs"]
mod standalone;

/// What each user may do: its own feed, its own keys in the shared cache, and
/// its own group on the shared queue.
fn user_perms(user: &str) -> Vec<String> {
    vec![
        format!("stream.publish:stream:{TENANT}/{NS}/{user}-feed"),
        format!("stream.subscribe:stream:{TENANT}/{NS}/{user}-feed"),
        format!("cache.read:cache:{TENANT}/{NS}/{CACHE}/{user}:*"),
        format!("cache.write:cache:{TENANT}/{NS}/{CACHE}/{user}:*"),
        format!("stream.publish:stream:{TENANT}/{NS}/{QUEUE}"),
        format!("group.consume:group:{TENANT}/{NS}/{QUEUE}/{user}"),
    ]
}

struct Running {
    addr: std::net::SocketAddr,
    cert: CertificateDer<'static>,
    issuer: FelixTokenIssuer,
    task: tokio::task::JoinHandle<Result<()>>,
    _groups: standalone::Standalone,
    _dir: tempfile::TempDir,
}

impl Running {
    async fn start() -> Result<Self> {
        Self::start_with(felix_broker_service::config::BrokerConfig::from_env()?).await
    }

    async fn start_with(config: felix_broker_service::config::BrokerConfig) -> Result<Self> {
        Self::start_tuned(config, |broker| broker).await
    }

    async fn start_tuned(
        config: felix_broker_service::config::BrokerConfig,
        tune: impl FnOnce(Broker) -> Broker,
    ) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let log = || LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            ..LogConfig::default()
        };
        let cache = LogCache::open(root, log()).context("open the cache log")?;
        let dead_letters = felix_broker::DeadLetters::open(root.join("dead-letters"), log())?;
        let groups = felix_broker::ConsumerGroups::open(root.join("groups"), log())?;
        let storage = felix_broker::DurableStorage::open(root.join("streams"), log())?;
        let broker = Arc::new(tune(
            Broker::new(Box::new(cache))
                .with_durable_storage(storage)
                .with_consumer_groups(
                    Arc::new(groups),
                    Arc::new(dead_letters),
                    Duration::from_secs(30),
                    3,
                ),
        ));
        // Every shard runs as a Raft group of one, as a standalone broker
        // runs them.
        let groups = standalone::Standalone::start(&broker)?;
        broker.register_tenant(TENANT).await?;
        broker.register_namespace(TENANT, NS).await?;
        broker
            .register_cache(
                TENANT,
                NS,
                CACHE,
                CacheMetadata {
                    replication_factor: Some(1),
                    ..CacheMetadata::default()
                },
            )
            .await?;
        for stream in ["alice-feed", "bob-feed", "carol-feed", QUEUE] {
            broker
                .register_stream(
                    TENANT,
                    NS,
                    stream,
                    StreamMetadata {
                        durable: true,
                        shards: 1,
                        replication_factor: Some(1),
                        ..Default::default()
                    },
                )
                .await?;
        }

        let signing_key = Ed25519SigningKey::from_bytes(&PRIVATE_KEY);
        let public_key = signing_key.verifying_key().to_bytes();
        let jwks = Jwks {
            keys: vec![felix_authz::Jwk {
                kty: "OKP".to_string(),
                kid: KID.to_string(),
                alg: "EdDSA".to_string(),
                use_field: felix_authz::KeyUse::Sig,
                crv: Some("Ed25519".to_string()),
                x: Some(URL_SAFE_NO_PAD.encode(public_key)),
            }],
        };
        let mut materials = HashMap::new();
        materials.insert(
            TENANT.to_string(),
            TenantKeyMaterial {
                kid: KID.to_string(),
                alg: jsonwebtoken::Algorithm::EdDSA,
                private_key: PRIVATE_KEY,
                public_key,
                jwks: jwks.clone(),
            },
        );
        let issuer = FelixTokenIssuer::new(
            "felix-auth",
            "felix-broker",
            Duration::from_secs(900),
            Arc::new(materials),
        );
        let key_store = Arc::new(
            felix_broker_service::serving::auth::ControlPlaneKeyStore::new(
                "http://127.0.0.1".to_string(),
                Arc::new(TenantKeyCache::default()),
            ),
        );
        key_store.insert_jwks(&TenantId::new(TENANT), jwks);
        let auth = Arc::new(BrokerAuth::with_key_store(key_store));

        let cert = generate_simple_self_signed(vec!["localhost".into()])?;
        let cert_der = cert.cert.der().clone();
        let key_der = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
        let server_config =
            quinn::ServerConfig::with_single_cert(vec![cert_der.clone()], key_der.into())?;
        let server = Arc::new(QuicServer::bind(
            "127.0.0.1:0".parse()?,
            server_config,
            TransportConfig::default(),
        )?);
        let addr = server.local_addr()?;
        let limit = quic::ConnectionLimit::new(config.max_client_connections);
        let limits = felix_broker_service::serving::limits::ListenerLimits::from_config(&config);
        let task = tokio::spawn(quic::serve_with_shutdown(
            server,
            broker,
            config,
            auth,
            CancellationToken::new(),
            TaskTracker::new(),
            groups.cluster(),
            limit,
            limits,
        ));
        let running = Self {
            addr,
            cert: cert_der,
            issuer,
            task,
            _groups: groups,
            _dir: dir,
        };
        running.until_the_groups_serve().await?;
        Ok(running)
    }

    /// Until the cache and every stream have a leader: before that the broker
    /// refuses their operations as retryable, as it does at startup.
    async fn until_the_groups_serve(&self) -> Result<()> {
        let probe = self.issuer.mint(
            &TenantId::new(TENANT),
            "probe",
            vec![
                format!("stream.subscribe:stream:{TENANT}/{NS}/*"),
                format!("cache.read:cache:{TENANT}/{NS}/{CACHE}/*"),
            ],
        )?;
        let gateway = self.gateway().await?;
        let probe = gateway.with_identity_token(TENANT, probe).await?;
        let wait = Duration::from_secs(30);
        standalone::until("the cache's Raft group", wait, || async {
            probe
                .cache_get(TENANT, NS, CACHE, "probe")
                .await
                .map(|_| ())
        })
        .await?;
        for stream in ["alice-feed", "bob-feed", "carol-feed", QUEUE] {
            standalone::until("a stream's Raft group", wait, || async {
                probe
                    .read(TENANT, NS, stream, 0, 0, None, 1)
                    .await
                    .map(|_| ())
            })
            .await?;
        }
        Ok(())
    }

    fn token(&self, user: &str) -> Result<String> {
        Ok(self
            .issuer
            .mint(&TenantId::new(TENANT), user, user_perms(user))?)
    }

    /// The gateway's own client, on a connection-only token: no permissions,
    /// as the control plane mints for a gateway that delegates.
    async fn gateway(&self) -> Result<Connection> {
        self.gateway_with(|_| {}).await
    }

    async fn gateway_with(&self, tune: impl FnOnce(&mut ClientConfig)) -> Result<Connection> {
        let mut roots = RootCertStore::empty();
        roots.add(self.cert.clone())?;
        let mut config = ClientConfig::from_env_or_yaml(
            QuinnClientConfig::with_root_certificates(Arc::new(roots))?,
            None,
        )?;
        config.auth_tenant_id = Some(TENANT.to_string());
        config.auth_token = Some(self.issuer.mint(
            &TenantId::new(TENANT),
            "gateway",
            Vec::new(),
        )?);
        // A poll right after an acked publish must see it.
        config.ack_on_commit = true;
        tune(&mut config);
        Connection::connect(self.addr, "localhost", config).await
    }

    async fn user(&self, gateway: &Connection, user: &str) -> Result<Connection> {
        gateway.with_identity_token(TENANT, self.token(user)?).await
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// A token the broker accepts in every way except that it expired an hour ago.
fn expired_token(user: &str) -> Result<String> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = FelixClaims {
        iss: "felix-auth".to_string(),
        aud: "felix-broker".to_string(),
        sub: user.to_string(),
        tid: TENANT.to_string(),
        exp: now - 3600,
        iat: now - 4500,
        jti: None,
        perms: user_perms(user),
        act: None,
        lease: None,
    };
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
    header.kid = Some(KID.to_string());
    let der = Ed25519SigningKey::from_bytes(&PRIVATE_KEY).to_pkcs8_der()?;
    Ok(jsonwebtoken::encode(
        &header,
        &claims,
        &jsonwebtoken::EncodingKey::from_ed_der(der.as_bytes()),
    )?)
}

/// A user's token source, which the test can expire or cut off.
struct UserTokens(Mutex<Result<String, String>>);

impl UserTokens {
    fn set(&self, next: Result<String, String>) {
        *self.0.lock().unwrap() = next;
    }
}

impl TokenProvider for UserTokens {
    fn token(&self) -> TokenFuture<'_> {
        let current = self.0.lock().unwrap().clone();
        Box::pin(async move { current.map_err(anyhow::Error::msg) })
    }
}

async fn publish(client: &Connection, stream: &str, payload: &str) -> Result<()> {
    client
        .publisher()
        .await?
        .publish(
            TENANT,
            NS,
            stream,
            payload.as_bytes().to_vec(),
            AckMode::PerMessage,
        )
        .await
        .map(|_| ())
}

async fn next_payload(sub: &mut Subscription) -> Result<String> {
    let event = tokio::time::timeout(Duration::from_secs(5), sub.next_event())
        .await
        .context("no event in time")??
        .context("subscription ended")?;
    Ok(String::from_utf8(event.payload.to_vec())?)
}

#[tokio::test]
async fn a_user_publishes_only_where_its_own_token_allows() -> Result<()> {
    let running = Running::start().await?;
    let gateway = running.gateway().await?;
    let held = gateway.connection_count();
    let alice = running.user(&gateway, "alice").await?;
    let bob = running.user(&gateway, "bob").await?;
    assert_eq!(
        gateway.connection_count(),
        held,
        "a user added a connection"
    );

    publish(&alice, "alice-feed", "a").await?;
    publish(&bob, "bob-feed", "b").await?;
    assert!(
        publish(&alice, "bob-feed", "from alice").await.is_err(),
        "alice published to bob's stream"
    );
    assert!(
        publish(&gateway, "alice-feed", "from the gateway")
            .await
            .is_err(),
        "the gateway's own token published to alice's stream"
    );
    // Alice's refusal is hers alone.
    publish(&bob, "bob-feed", "b2").await?;
    Ok(())
}

#[tokio::test]
async fn a_user_subscribes_only_to_its_own_streams_and_gets_only_its_events() -> Result<()> {
    let running = Running::start().await?;
    let gateway = running.gateway().await?;
    let alice = running.user(&gateway, "alice").await?;
    let bob = running.user(&gateway, "bob").await?;

    assert!(
        alice.subscribe(TENANT, NS, "bob-feed").await.is_err(),
        "alice subscribed to bob's stream"
    );
    assert!(
        gateway.subscribe(TENANT, NS, "bob-feed").await.is_err(),
        "the gateway's own token subscribed to bob's stream"
    );

    let mut alice_sub = alice.subscribe(TENANT, NS, "alice-feed").await?;
    let mut bob_sub = bob.subscribe(TENANT, NS, "bob-feed").await?;
    publish(&bob, "bob-feed", "b1").await?;
    publish(&alice, "alice-feed", "a1").await?;
    publish(&bob, "bob-feed", "b2").await?;

    assert_eq!(next_payload(&mut alice_sub).await?, "a1");
    assert_eq!(next_payload(&mut bob_sub).await?, "b1");
    assert_eq!(next_payload(&mut bob_sub).await?, "b2");
    assert!(
        tokio::time::timeout(Duration::from_millis(300), alice_sub.next_event())
            .await
            .is_err(),
        "alice's subscription delivered something that was not hers"
    );
    Ok(())
}

#[tokio::test]
async fn a_user_reads_and_writes_only_its_own_cache_keys() -> Result<()> {
    let running = Running::start().await?;
    let gateway = running.gateway().await?;
    let alice = running.user(&gateway, "alice").await?;
    let bob = running.user(&gateway, "bob").await?;

    alice
        .cache_put(TENANT, NS, CACHE, "alice:1", "a".into(), None)
        .await?;
    bob.cache_put(TENANT, NS, CACHE, "bob:1", "b".into(), None)
        .await?;

    // A refused request ends the stream it came on, as on any client, so
    // each refusal below is the last request on its handle.
    assert!(
        alice
            .cache_put(TENANT, NS, CACHE, "bob:1", "x".into(), None)
            .await
            .is_err(),
        "alice wrote bob's key"
    );
    assert!(
        gateway
            .cache_get(TENANT, NS, CACHE, "alice:1")
            .await
            .is_err(),
        "the gateway's own token read alice's key"
    );
    assert_eq!(
        bob.cache_get(TENANT, NS, CACHE, "bob:1").await?.as_deref(),
        Some(&b"b"[..]),
        "bob's value changed, or alice's refusal reached bob's stream"
    );
    assert!(
        bob.cache_get(TENANT, NS, CACHE, "alice:1").await.is_err(),
        "bob read alice's key"
    );

    let alice = running.user(&gateway, "alice").await?;
    assert_eq!(
        alice
            .cache_get(TENANT, NS, CACHE, "alice:1")
            .await?
            .as_deref(),
        Some(&b"a"[..])
    );
    Ok(())
}

#[tokio::test]
async fn a_user_works_only_its_own_consumer_group() -> Result<()> {
    let running = Running::start().await?;
    let gateway = running.gateway().await?;
    let alice = running.user(&gateway, "alice").await?;
    let bob = running.user(&gateway, "bob").await?;
    publish(&alice, QUEUE, "job").await?;

    assert!(
        alice
            .group_poll(TENANT, NS, QUEUE, 0, "bob", 10)
            .await
            .is_err(),
        "alice polled bob's group"
    );
    assert!(
        bob.group_poll(TENANT, NS, QUEUE, 0, "alice", 10)
            .await
            .is_err(),
        "bob polled alice's group"
    );
    let alice_jobs = alice.group_poll(TENANT, NS, QUEUE, 0, "alice", 10).await?;
    assert_eq!(alice_jobs.len(), 1);
    assert!(
        bob.group_ack(TENANT, NS, QUEUE, 0, "alice", alice_jobs[0].offset)
            .await
            .is_err(),
        "bob acknowledged alice's record"
    );
    // Bob's own group reads the same queue from the start.
    assert_eq!(
        bob.group_poll(TENANT, NS, QUEUE, 0, "bob", 10).await?.len(),
        1
    );
    alice
        .group_ack(TENANT, NS, QUEUE, 0, "alice", alice_jobs[0].offset)
        .await?;
    Ok(())
}

#[tokio::test]
async fn one_users_token_expiring_leaves_the_others_alone() -> Result<()> {
    let running = Running::start().await?;
    let gateway = running.gateway().await?;
    let carol_tokens = Arc::new(UserTokens(Mutex::new(Ok(running.token("carol")?))));
    let carol = gateway
        .with_identity(TENANT, Arc::clone(&carol_tokens) as Arc<dyn TokenProvider>)
        .await?;
    let bob = running.user(&gateway, "bob").await?;
    let mut bob_sub = bob.subscribe(TENANT, NS, "bob-feed").await?;
    let held = gateway.connection_count();

    carol_tokens.set(Ok(expired_token("carol")?));
    assert!(
        carol.subscribe(TENANT, NS, "carol-feed").await.is_err(),
        "a stream opened on an expired token"
    );
    assert!(
        gateway
            .with_identity(TENANT, Arc::clone(&carol_tokens) as Arc<dyn TokenProvider>)
            .await
            .is_err(),
        "an identity was built on an expired token"
    );

    assert_eq!(
        gateway.connection_count(),
        held,
        "a refusal cost a connection"
    );
    publish(&bob, "bob-feed", "still here").await?;
    assert_eq!(next_payload(&mut bob_sub).await?, "still here");
    let mut fresh = bob.subscribe(TENANT, NS, "bob-feed").await?;
    publish(&bob, "bob-feed", "again").await?;
    assert_eq!(next_payload(&mut fresh).await?, "again");
    Ok(())
}

#[tokio::test]
async fn one_user_cut_off_leaves_the_others_alone() -> Result<()> {
    let running = Running::start().await?;
    let gateway = running.gateway().await?;
    let carol_tokens = Arc::new(UserTokens(Mutex::new(Ok(running.token("carol")?))));
    let carol = gateway
        .with_identity(TENANT, Arc::clone(&carol_tokens) as Arc<dyn TokenProvider>)
        .await?;
    let alice = running.user(&gateway, "alice").await?;

    // What a refresh returns once the control plane has revoked the chain.
    carol_tokens.set(Err("refresh token revoked".to_string()));
    assert!(
        carol.subscribe(TENANT, NS, "carol-feed").await.is_err(),
        "a stream opened without a token"
    );

    alice
        .cache_put(TENANT, NS, CACHE, "alice:after", "ok".into(), None)
        .await?;
    let mut alice_sub = alice.subscribe(TENANT, NS, "alice-feed").await?;
    publish(&alice, "alice-feed", "a").await?;
    assert_eq!(next_payload(&mut alice_sub).await?, "a");
    Ok(())
}

/// The subscription cap is per user on a shared connection: alice at her cap
/// is refused, and bob, on the same connection, still subscribes.
#[tokio::test]
async fn one_user_at_the_subscription_cap_leaves_the_others_room() -> Result<()> {
    let mut config = felix_broker_service::config::BrokerConfig::from_env()?;
    config.max_subscriptions_per_conn = 2;
    let running = Running::start_with(config).await?;
    // One event connection, so every subscription shares it.
    let gateway = running
        .gateway_with(|config| config.event_conn_pool = 1)
        .await?;
    let alice = running.user(&gateway, "alice").await?;
    let bob = running.user(&gateway, "bob").await?;

    let _a1 = alice.subscribe(TENANT, NS, "alice-feed").await?;
    let a2 = alice.subscribe(TENANT, NS, "alice-feed").await?;
    let refused = alice
        .subscribe(TENANT, NS, "alice-feed")
        .await
        .err()
        .context("alice went past her cap")?;
    assert!(
        format!("{refused:#}").contains("max subscriptions per connection exceeded"),
        "{refused:#}"
    );

    let mut b1 = bob.subscribe(TENANT, NS, "bob-feed").await?;
    let _b2 = bob.subscribe(TENANT, NS, "bob-feed").await?;
    publish(&bob, "bob-feed", "b").await?;
    assert_eq!(next_payload(&mut b1).await?, "b");

    // A subscription alice drops gives her slot back. The broker notices a
    // dropped subscription when it next writes to it, hence the publishes.
    drop(a2);
    let mut freed = None;
    for _ in 0..50 {
        publish(&alice, "alice-feed", "a").await?;
        if let Ok(sub) = alice.subscribe(TENANT, NS, "alice-feed").await {
            freed = Some(sub);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    freed.context("alice's dropped subscription never freed its slot")?;
    Ok(())
}

const KIB: usize = 1024;
/// Each identity's publish byte budget in the budget tests.
const IDENTITY_BUDGET: usize = 64 * KIB;
/// The connection's ceiling across identities: one full budget plus a
/// quarter of another.
const CONN_CEILING: usize = 80 * KIB;
const CHUNK: usize = 16 * KIB;
/// What a publish over a budget is answered with: it waits for room, and gives
/// up after the queue wait. The answer does not say which budget it was over,
/// so the tests tell them apart by what else on the connection still gets
/// through, and by how long it takes.
const OVER_BUDGET: &str = "publish admission timed out";
/// The queue wait the budget tests set. A publish with room is answered in far
/// less; one without waits all of it.
const QUEUE_WAIT: Duration = Duration::from_millis(300);

/// A broker and one gateway connection on which alice holds her whole
/// publish byte budget and keeps holding it.
///
/// Bytes count against a budget until the broker takes the publish off its
/// queue. Alice's subscriber never reads and every queue on the way to it
/// blocks when full, so her stream's flushes stall in fanout, its flush
/// slots run out, and her later publishes stay queued with their bytes held.
/// Raft acknowledges a publish at commit, so one over budget waits for room
/// and is refused when the short queue wait set here runs out.
async fn alice_at_her_byte_budget()
-> Result<(Running, Connection, Connection, Connection, Subscription)> {
    let mut config = felix_broker_service::config::BrokerConfig::from_env()?;
    config.pub_conn_inflight_bytes = IDENTITY_BUDGET;
    config.pub_conn_total_inflight_bytes = Some(CONN_CEILING);
    config.publish_queue_wait_timeout_ms = QUEUE_WAIT.as_millis() as u64;
    config.subscriber_lane_queue_depth = 1;
    config.subscriber_lane_queue_policy = felix_broker::SubQueuePolicy::Block;
    let running = Running::start_tuned(config, |broker| {
        broker.with_subscriber_queue_policy(felix_broker::SubQueuePolicy::Block)
    })
    .await?;
    let gateway = running
        .gateway_with(|config| {
            // One publish connection, so alice and bob share its budgets.
            config.publish_conn_pool = 1;
            config.event_conn_pool = 1;
            config.broker_sub_queue_capacity = Some(1);
            config.client_sub_queue_capacity = 1;
            config.client_sub_queue_policy = felix_client::ClientSubQueuePolicy::Block;
            config.event_stream_recv_window = 64 * KIB as u64;
        })
        .await?;
    let alice = running.user(&gateway, "alice").await?;
    let bob = running.user(&gateway, "bob").await?;
    let stalled = alice.subscribe(TENANT, NS, "alice-feed").await?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut refused_in_a_row = 0;
    while refused_in_a_row < 3 {
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "alice never reached her byte budget"
        );
        match publish_bytes(&alice, "alice-feed", CHUNK).await {
            Ok(()) => refused_in_a_row = 0,
            Err(err) => {
                let err = format!("{err:#}");
                anyhow::ensure!(
                    err.contains(OVER_BUDGET),
                    "alice was refused by something other than her own budget: {err}"
                );
                // Refused for a moment while her queue drained is not the
                // same as holding the budget; ask again.
                refused_in_a_row += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    Ok((running, gateway, alice, bob, stalled))
}

async fn publish_bytes(client: &Connection, stream: &str, len: usize) -> Result<()> {
    client
        .publisher()
        .await?
        .publish(TENANT, NS, stream, vec![7u8; len], AckMode::PerMessage)
        .await
        .map(|_| ())
}

/// The publish byte budget is per user on a shared connection: alice holding
/// all of hers is refused, and bob, on the same connection, still publishes.
#[tokio::test]
async fn one_user_at_the_publish_byte_budget_leaves_the_others_room() -> Result<()> {
    let (_running, gateway, _alice, bob, _stalled) = alice_at_her_byte_budget().await?;
    let held = gateway.connection_count();
    // Alice is stuck behind her own budget, not the ceiling: the ceiling
    // still has room for bob, and he is answered without waiting.
    let started = tokio::time::Instant::now();
    publish_bytes(&bob, "bob-feed", CHUNK).await?;
    assert!(
        started.elapsed() < QUEUE_WAIT / 3,
        "bob waited {:?} for room his budget has",
        started.elapsed()
    );
    assert_eq!(gateway.connection_count(), held, "bob published elsewhere");
    Ok(())
}

/// The connection's ceiling bounds every identity on it together: with alice
/// holding her whole budget, bob is refused a publish his own budget has
/// room for once the two would pass the ceiling.
#[tokio::test]
async fn the_connection_ceiling_bounds_the_users_together() -> Result<()> {
    let (_running, _gateway, _alice, bob, _stalled) = alice_at_her_byte_budget().await?;
    // Alice's 64 KiB plus 32 KiB passes the 80 KiB ceiling, and is half of
    // bob's own budget.
    // His own budget has room for it, so only the ceiling can have held it:
    // it waited out the whole queue wait before it was refused.
    let started = tokio::time::Instant::now();
    let refused = publish_bytes(&bob, "bob-feed", 2 * CHUNK)
        .await
        .err()
        .context("bob went past the connection's ceiling")?;
    assert!(format!("{refused:#}").contains(OVER_BUDGET), "{refused:#}");
    assert!(started.elapsed() >= QUEUE_WAIT, "{:?}", started.elapsed());
    // What is left under the ceiling is still his, and is answered at once.
    let started = tokio::time::Instant::now();
    publish_bytes(&bob, "bob-feed", CHUNK).await?;
    assert!(
        started.elapsed() < QUEUE_WAIT / 3,
        "bob waited {:?} for room under the ceiling",
        started.elapsed()
    );
    Ok(())
}
