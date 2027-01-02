//! QUIC subscribe integration tests for broker control/event streams.
//!
//! Validate subscription lifecycle and error handling over QUIC, including:
//! - auth enforcement and missing stream errors
//! - event delivery + cancel cleanup
//! - fanout behavior with multiple subscribers
//! - malformed control frames on the subscribe path
//!
//! These tests use ephemeral QUIC servers and in-memory broker state.
//!
//! - Felix tokens are EdDSA and verified via JWKS.
//! - Subscription ordering is preserved per stream.
//!
//! - Test keys are fixtures only and must not be logged in production.
//! - No database or token secrets are written to logs.
//!
//! - Tests are serialized to avoid port collisions and shared state races.
//!
//! Run with `cargo test -p felix-broker-service quic_subscribe`.
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::SigningKey as Ed25519SigningKey;
use felix_authz::{
    FelixTokenIssuer, Jwk, Jwks, KeyUse, TenantId, TenantKeyCache, TenantKeyMaterial,
};
use felix_broker::{Broker, StreamMetadata};
use felix_broker_service::serving::auth::{BrokerAuth, ControlPlaneKeyStore};
use felix_client::{ClientConfig, Connection};
use felix_storage::EphemeralCache;
use felix_transport::{QuicServer, TransportConfig};
use felix_wire::{FrameHeader, Message};
use jsonwebtoken::Algorithm;
use quinn::ClientConfig as QuinnClientConfig;
use rcgen::generate_simple_self_signed;
use rustls::RootCertStore;
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use serial_test::serial;
use tokio::io::AsyncWriteExt;
use tokio::time::timeout;

#[path = "support/standalone.rs"]
mod standalone;

const TEST_PRIVATE_KEY: [u8; 32] = [9u8; 32];

struct AuthFixture {
    tenant_id: String,
    token: String,
    auth: Arc<BrokerAuth>,
    issuer: FelixTokenIssuer,
}

fn auth_fixture(tenant_id: &str, perms: Vec<String>) -> AuthFixture {
    // Build a deterministic Ed25519 keypair and JWKS for repeatable auth tests.
    let signing_key = Ed25519SigningKey::from_bytes(&TEST_PRIVATE_KEY);
    let public_key = signing_key.verifying_key().to_bytes();
    let jwks = jwks_from_public_key(&public_key, "k1");
    let mut key_materials = std::collections::HashMap::new();
    key_materials.insert(
        tenant_id.to_string(),
        TenantKeyMaterial {
            kid: "k1".to_string(),
            alg: Algorithm::EdDSA,
            private_key: TEST_PRIVATE_KEY,
            public_key,
            jwks: jwks.clone(),
        },
    );
    let issuer = FelixTokenIssuer::new(
        "felix-auth",
        "felix-broker",
        Duration::from_secs(900),
        Arc::new(key_materials),
    );
    // Mint a Felix token to authenticate the QUIC client.
    let token = issuer
        .mint(&TenantId::new(tenant_id), "p:test", perms)
        .expect("mint token");

    let key_store = Arc::new(ControlPlaneKeyStore::new(
        "http://localhost".to_string(),
        Arc::new(TenantKeyCache::default()),
    ));
    // Inject JWKS directly to avoid network dependencies in tests.
    key_store.insert_jwks(&TenantId::new(tenant_id), jwks);
    let auth = Arc::new(BrokerAuth::with_key_store(key_store));
    AuthFixture {
        tenant_id: tenant_id.to_string(),
        token,
        auth,
        issuer,
    }
}

fn jwks_from_public_key(public_key: &[u8], kid: &str) -> Jwks {
    // Encode Ed25519 public key into JWK `x` using base64url.
    let x = URL_SAFE_NO_PAD.encode(public_key);
    Jwks {
        keys: vec![Jwk {
            kty: "OKP".to_string(),
            kid: kid.to_string(),
            alg: "EdDSA".to_string(),
            use_field: KeyUse::Sig,
            crv: Some("Ed25519".to_string()),
            x: Some(x),
        }],
    }
}

fn build_server_config() -> Result<(quinn::ServerConfig, CertificateDer<'static>)> {
    // Self-signed cert is sufficient for loopback QUIC tests.
    let cert = generate_simple_self_signed(vec!["localhost".into()])?;
    let cert_der = cert.cert.der().clone();
    let key_der = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    let server_config =
        quinn::ServerConfig::with_single_cert(vec![cert_der.clone()], key_der.into())?;
    Ok((server_config, cert_der))
}

fn build_quinn_client_config(cert: CertificateDer<'static>) -> Result<QuinnClientConfig> {
    // Trust the test server certificate to avoid TLS validation failures.
    let mut roots = RootCertStore::empty();
    roots.add(cert)?;
    Ok(QuinnClientConfig::with_root_certificates(Arc::new(roots))?)
}

fn build_client_config(cert: CertificateDer<'static>, auth: &AuthFixture) -> Result<ClientConfig> {
    // Embed auth token in client config for automated auth handshake.
    let quinn = build_quinn_client_config(cert)?;
    let mut config = ClientConfig::from_env_or_yaml(quinn, None)?;
    config.auth_tenant_id = Some(auth.tenant_id.clone());
    config.auth_token = Some(auth.token.clone());
    Ok(config)
}

/// Serve `broker` with `groups` as its shard engine, and wait until each of
/// `streams` has a leader. Returns the server task, which owns the groups, and
/// where the first stream's log stands: a Raft log opens with entries that
/// hold no record, so its first record does not land at offset 0.
async fn serve_raft(
    server: &Arc<QuicServer>,
    broker: &Arc<Broker>,
    config: felix_broker_service::config::BrokerConfig,
    auth: &AuthFixture,
    groups: standalone::Standalone,
    cert: &CertificateDer<'static>,
    streams: &[&str],
) -> Result<(tokio::task::JoinHandle<Result<()>>, u64)> {
    serve_raft_shared(
        server,
        broker,
        config,
        auth,
        Arc::new(groups),
        cert,
        streams,
    )
    .await
}

/// [`serve_raft`] for a test that keeps a handle on the groups, so it can stop
/// them and open the directory again.
async fn serve_raft_shared(
    server: &Arc<QuicServer>,
    broker: &Arc<Broker>,
    config: felix_broker_service::config::BrokerConfig,
    auth: &AuthFixture,
    groups: Arc<standalone::Standalone>,
    cert: &CertificateDer<'static>,
    streams: &[&str],
) -> Result<(tokio::task::JoinHandle<Result<()>>, u64)> {
    let addr = server.local_addr()?;
    let limit =
        felix_broker_service::serving::quic::ConnectionLimit::new(config.max_client_connections);
    let limits = felix_broker_service::serving::limits::ListenerLimits::from_config(&config);
    let cluster = groups.cluster();
    let serve = felix_broker_service::serving::quic::serve_with_shutdown(
        Arc::clone(server),
        Arc::clone(broker),
        config,
        Arc::clone(&auth.auth),
        tokio_util::sync::CancellationToken::new(),
        tokio_util::task::TaskTracker::new(),
        cluster,
        limit,
        limits,
    );
    let task = tokio::spawn(async move {
        let _groups = groups;
        serve.await
    });
    let token = auth.issuer.mint(
        &TenantId::new(&auth.tenant_id),
        "p:probe",
        vec![format!("stream.subscribe:stream:{}/*/*", auth.tenant_id)],
    )?;
    let mut probe_config = build_client_config(cert.clone(), auth)?;
    probe_config.auth_token = Some(token);
    let probe = Connection::connect(addr, "localhost", probe_config).await?;
    let mut base = 0;
    for (index, stream) in streams.iter().enumerate() {
        let tail = standalone::until(
            "the stream's Raft group",
            Duration::from_secs(30),
            || async {
                Ok(probe
                    .read(&auth.tenant_id, "default", stream, 0, 0, None, 1)
                    .await?
                    .next_offset)
            },
        )
        .await?;
        if index == 0 {
            base = tail;
        }
    }
    Ok((task, base))
}

/// Waits until shard 0 of `t1/default/<stream>` holds `tail` records.
///
/// These tests run with `FELIX_ACK_ON_COMMIT=false`, where a publish is acked
/// once queued and may not be written yet, so the ack alone does not make a
/// record readable (#3371).
async fn wait_for_tail(client: &Connection, stream: &str, tail: u64) -> Result<()> {
    timeout(Duration::from_secs(10), async {
        loop {
            match client.read("t1", "default", stream, 0, tail, None, 0).await {
                Ok(_) => return Ok(()),
                Err(err)
                    if err
                        .downcast_ref::<felix_client::SubscribeCursorError>()
                        .is_some_and(|cursor| {
                            cursor.reason == felix_wire::CursorErrorReason::InFuture
                        }) =>
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(err) => return Err(err),
            }
        }
    })
    .await?
}

#[tokio::test]
#[serial]
async fn quic_subscribe_unauthorized_and_stream_missing() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;

    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture("t1", vec!["stream.publish:stream:t1/*/*".to_string()]);
    let server_task = tokio::spawn(felix_broker_service::serving::quic::serve(
        Arc::clone(&server),
        Arc::clone(&broker),
        config,
        Arc::clone(&auth.auth),
    ));

    let client =
        Connection::connect(addr, "localhost", build_client_config(cert.clone(), &auth)?).await?;
    let err = match client.subscribe("t1", "default", "orders").await {
        Ok(_) => anyhow::bail!("expected unauthorized subscribe"),
        Err(err) => err,
    };
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("forbidden")
            || err_msg.contains("unauthorized")
            || err_msg.contains("auth failed")
            || err_msg.contains("subscribe failed: None"),
        "unexpected subscribe auth error: {err_msg}"
    );

    let auth = auth_fixture("t1", vec!["stream.subscribe:stream:t1/*/*".to_string()]);
    let client = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let err = match client.subscribe("t1", "default", "missing").await {
        Ok(_) => anyhow::bail!("expected missing stream"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("stream not found"));

    server_task.abort();
    Ok(())
}

#[tokio::test]
#[serial]
async fn quic_subscribe_batch_receive_and_cancel() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_EVENT_BATCH_MAX_EVENTS", "2");
        std::env::set_var("FELIX_EVENT_BATCH_MAX_BYTES", "1024");
        std::env::set_var("FELIX_EVENT_BATCH_MAX_DELAY_US", "200");
        std::env::set_var("FELIX_FANOUT_BATCH", "4");
    }
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;

    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let server_task = tokio::spawn(felix_broker_service::serving::quic::serve(
        Arc::clone(&server),
        Arc::clone(&broker),
        config,
        Arc::clone(&auth.auth),
    ));

    let client = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let mut sub = client.subscribe("t1", "default", "orders").await?;
    let publisher = client.publisher().await?;

    // Use AckMode::None to avoid control-stream ack timing affecting subscription delivery.
    publisher
        .publish_batch(
            "t1",
            "default",
            "orders",
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
            felix_wire::AckMode::None,
        )
        .await?;

    let mut received = Vec::new();
    while received.len() < 3 {
        let next = timeout(Duration::from_secs(2), sub.next_event()).await??;
        if let Some(event) = next {
            received.push(event.payload.to_vec());
        }
    }
    assert_eq!(received.len(), 3);
    drop(sub);

    server_task.abort();
    Ok(())
}

#[tokio::test]
#[serial]
async fn quic_subscribe_fanout_and_drop_cleanup() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_EVENT_BATCH_MAX_EVENTS", "2");
        std::env::set_var("FELIX_EVENT_BATCH_MAX_BYTES", "1024");
        std::env::set_var("FELIX_EVENT_BATCH_MAX_DELAY_US", "200");
        std::env::set_var("FELIX_FANOUT_BATCH", "4");
    }
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;

    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let server_task = tokio::spawn(felix_broker_service::serving::quic::serve(
        Arc::clone(&server),
        Arc::clone(&broker),
        config,
        Arc::clone(&auth.auth),
    ));

    let client = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let mut sub_a = client.subscribe("t1", "default", "orders").await?;
    let mut sub_b = client.subscribe("t1", "default", "orders").await?;
    let publisher = client.publisher().await?;

    // Use AckMode::None to reduce flakiness in coverage runs.
    publisher
        .publish_batch(
            "t1",
            "default",
            "orders",
            vec![b"a".to_vec(), b"b".to_vec()],
            felix_wire::AckMode::None,
        )
        .await?;

    let first_a = timeout(Duration::from_secs(2), sub_a.next_event()).await??;
    let first_b = timeout(Duration::from_secs(2), sub_b.next_event()).await??;
    assert!(first_a.is_some());
    assert!(first_b.is_some());

    // Drop one subscriber and ensure the other keeps receiving events.
    drop(sub_a);

    publisher
        .publish(
            "t1",
            "default",
            "orders",
            b"c".to_vec(),
            felix_wire::AckMode::None,
        )
        .await?;
    let remaining = timeout(Duration::from_secs(2), sub_b.next_event()).await??;
    assert!(remaining.is_some());

    server_task.abort();
    Ok(())
}

#[tokio::test]
#[serial]
async fn quic_subscribe_invalid_frame_closes_stream() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;

    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture("t1", vec!["stream.subscribe:stream:t1/*/*".to_string()]);
    let server_task = tokio::spawn(felix_broker_service::serving::quic::serve(
        Arc::clone(&server),
        Arc::clone(&broker),
        config.clone(),
        Arc::clone(&auth.auth),
    ));

    let client = felix_transport::QuicClient::bind(
        "0.0.0.0:0".parse()?,
        build_quinn_client_config(cert)?,
        TransportConfig::default(),
    )?;
    let connection = client.connect(addr, "localhost").await?;
    let (mut send, mut recv) = connection.open_bi().await?;
    felix_broker_service::serving::quic::write_message(
        &mut send,
        felix_wire::baseline_auth(auth.tenant_id.clone(), auth.token.clone()),
    )
    .await?;
    let mut frame_scratch = felix_broker_service::serving::quic::FrameScratch::new();
    let response = felix_broker_service::serving::quic::read_message_limited(
        &mut recv,
        config.max_frame_bytes,
        &mut frame_scratch,
    )
    .await?;
    assert!(matches!(response, Some(Message::AuthOk { .. })));

    // Send an invalid JSON frame to trigger decode error handling on the control stream.
    let header = FrameHeader::new(0, 2);
    let mut header_bytes = [0u8; FrameHeader::LEN];
    header.encode_into(&mut header_bytes);
    send.write_all(&header_bytes).await?;
    send.write_all(&[0, 5]).await?;
    send.flush().await?;

    let close = timeout(
        Duration::from_millis(200),
        felix_broker_service::serving::quic::read_message_limited(
            &mut recv,
            config.max_frame_bytes,
            &mut frame_scratch,
        ),
    )
    .await;
    assert!(close.is_ok());

    server_task.abort();
    Ok(())
}

/// The acceptance criterion of #177, end to end over QUIC: a client that
/// disconnects, reconnects with the offset it last handled, and resumes must
/// receive every record published in between, exactly once, in order.
///
/// Everything before this test exercised the broker API directly. This is the
/// only one that proves the *wire* carries it: the start position out, the
/// offsets back, and the join between disk history and live delivery.
#[tokio::test]
#[serial]
async fn quic_subscribe_resumes_from_a_checkpointed_offset() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            // Small enough that the run rolls segments, so history is read
            // across a boundary rather than out of one file.
            segment_size_bytes: 4 * 1024,
            index_spacing_bytes: 256,
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker = Arc::new(
        Broker::new(standalone::log_cache(dir.path())?)
            .with_durable_storage(storage)
            // A replay ring far smaller than the record count, so the resume
            // has to come off disk instead of out of memory.
            .with_log_capacity(4)?,
    );
    let groups = standalone::Standalone::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            StreamMetadata {
                durable: true,
                shards: 1,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let groups = Arc::new(groups);
    let (server_task, base) = serve_raft_shared(
        &server,
        &broker,
        config,
        &auth,
        Arc::clone(&groups),
        &cert,
        &["orders"],
    )
    .await?;

    const TOTAL: usize = 40;
    let client =
        Connection::connect(addr, "localhost", build_client_config(cert.clone(), &auth)?).await?;
    let publisher = client.publisher().await?;

    // Phase 1: subscribe live, take the first few, then "crash".
    let mut sub = client.subscribe("t1", "default", "orders").await?;
    // A plain tail subscribe from a client that reads offsets is `latest`:
    // it says where live delivery began, which on an empty stream is 0.
    assert_eq!((sub.start_offset(), sub.live_offset()), (Some(0), Some(0)));
    for i in 0..5usize {
        publisher
            .publish(
                "t1",
                "default",
                "orders",
                format!("v{i:03}").into_bytes(),
                felix_wire::AckMode::None,
            )
            .await?;
    }
    let mut seen = Vec::new();
    let mut checkpoint = None;
    while seen.len() < 5 {
        let Some(event) = timeout(Duration::from_secs(5), sub.next_event()).await?? else {
            continue;
        };
        checkpoint = Some(
            event
                .offset
                .expect("a durable stream must report offsets on live delivery"),
        );
        seen.push(String::from_utf8(event.payload.to_vec())?);
    }
    drop(sub);
    let checkpoint = checkpoint.expect("checkpoint");
    assert_eq!(checkpoint, base + 4, "five records occupy five offsets");

    // Phase 2: publish while nobody is subscribed. These are exactly the records
    // a tail-only reconnect loses, and there are far more than the ring holds.
    for i in 5..TOTAL {
        publisher
            .publish(
                "t1",
                "default",
                "orders",
                format!("v{i:03}").into_bytes(),
                felix_wire::AckMode::None,
            )
            .await?;
    }

    // Phase 3: reconnect and resume from the offset after the last one handled.
    let client2 = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    wait_for_tail(&client2, "orders", base + TOTAL as u64).await?;
    let mut resumed = client2
        .subscribe_from(
            "t1",
            "default",
            "orders",
            Some(felix_client::StartPosition::Offset(checkpoint + 1)),
        )
        .await?;
    // Catch-up is exactly what was published while away; everything from the
    // tail at join is live.
    assert_eq!(resumed.start_offset(), Some(checkpoint + 1));
    assert_eq!(resumed.live_offset(), Some(base + TOTAL as u64));

    while seen.len() < TOTAL {
        let Some(event) = timeout(Duration::from_secs(10), resumed.next_event()).await?? else {
            continue;
        };
        let offset = event.offset.expect("resumed events carry offsets");
        assert_eq!(
            offset as usize,
            base as usize + seen.len(),
            "offsets must be contiguous and match position",
        );
        seen.push(String::from_utf8(event.payload.to_vec())?);
    }

    let expected: Vec<String> = (0..TOTAL).map(|i| format!("v{i:03}")).collect();
    assert_eq!(
        seen, expected,
        "resume must lose nothing and duplicate nothing"
    );

    // `Latest` joins at the current position: nothing to catch up on.
    let latest = client2
        .subscribe_from(
            "t1",
            "default",
            "orders",
            Some(felix_client::StartPosition::Latest),
        )
        .await?;
    assert_eq!(latest.start_offset(), Some(base + TOTAL as u64));
    assert_eq!(latest.live_offset(), Some(base + TOTAL as u64));
    drop(latest);

    // A restarted broker's new Raft term opens with an entry that holds no
    // record, at the end of the log. It is never delivered, so `Latest` joins
    // before it: a client reading history up to `live_offset - 1` stops at the
    // last event instead of waiting. Before the offset-rule marker commits,
    // that entry takes an offset; after it, none. The marker is proposed on a
    // leader's tick, so which rule the restart sees depends on timing.
    let last_record_tail = base + TOTAL as u64;
    drop(resumed);
    drop(client2);
    drop(publisher);
    drop(client);
    server_task.abort();
    let _ = server_task.await;
    drop(server);
    groups.shutdown().await;
    drop(groups);
    broker.shutdown_storage().await?;
    drop(broker);

    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            segment_size_bytes: 4 * 1024,
            index_spacing_bytes: 256,
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker = Arc::new(
        Broker::new(standalone::log_cache(dir.path())?)
            .with_durable_storage(storage)
            .with_log_capacity(4)?,
    );
    let groups = Arc::new(standalone::Standalone::start(&broker)?);
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            StreamMetadata {
                durable: true,
                shards: 1,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await?;
    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let (server_task, _) = serve_raft_shared(
        &server,
        &broker,
        config,
        &auth,
        Arc::clone(&groups),
        &cert,
        &["orders"],
    )
    .await?;
    let client2 = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let publisher = client2.publisher().await?;
    let mut latest = client2
        .subscribe_from(
            "t1",
            "default",
            "orders",
            Some(felix_client::StartPosition::Latest),
        )
        .await?;
    assert_eq!(latest.start_offset(), Some(last_record_tail));
    assert_eq!(latest.live_offset(), Some(last_record_tail));
    publisher
        .publish(
            "t1",
            "default",
            "orders",
            b"after".to_vec(),
            felix_wire::AckMode::None,
        )
        .await?;
    let event = timeout(Duration::from_secs(5), latest.next_event())
        .await??
        .expect("the next event");
    let offset = event.offset.expect("offset");
    // Whatever the rule, the skip count covers exactly the gap.
    let blanks = offset - last_record_tail;
    assert_eq!(event.skipped_before, blanks);
    // The reason crossed the wire: generation starts are removals, not a loss.
    assert_eq!(event.skip_reason, felix_client::SkipReason::Removed);
    let previous = latest.start_offset().expect("start") - 1;
    assert_eq!(
        offset - previous - 1 - event.skipped_before,
        0,
        "the generation starts are not a drop"
    );

    drop(latest);
    server_task.abort();
    Ok(())
}

/// Asking for an offset the log has already passed the end of is a typed
/// protocol error, not a silent restart at the tail.
#[tokio::test]
#[serial]
async fn quic_subscribe_rejects_a_cursor_past_the_tail() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker =
        Arc::new(Broker::new(standalone::log_cache(dir.path())?).with_durable_storage(storage));
    let groups = standalone::Standalone::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            StreamMetadata {
                durable: true,
                shards: 1,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let (server_task, base) =
        serve_raft(&server, &broker, config, &auth, groups, &cert, &["orders"]).await?;

    let client = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let err = client
        .subscribe_from(
            "t1",
            "default",
            "orders",
            Some(felix_client::StartPosition::Offset(9_999)),
        )
        .await
        .err()
        .expect("9999 is far past the tail");
    let typed = err
        .downcast_ref::<felix_client::SubscribeCursorError>()
        .expect("a typed cursor error, not a formatted string");
    assert_eq!(typed.reason, felix_client::CursorErrorReason::InFuture);
    assert_eq!(typed.requested, 9_999);
    assert_eq!(typed.available, base);

    server_task.abort();
    Ok(())
}

/// A long replay reaches the reader whole. History is read off disk for a
/// subscriber that asked for it, so it must arrive paced by that reader rather
/// than faster than it can take it and then dropped.
#[tokio::test]
#[serial]
async fn quic_subscribe_replays_a_long_history_without_loss() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker =
        Arc::new(Broker::new(standalone::log_cache(dir.path())?).with_durable_storage(storage));
    let groups = standalone::Standalone::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "orders",
            StreamMetadata {
                durable: true,
                shards: 1,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let (server_task, base) =
        serve_raft(&server, &broker, config, &auth, groups, &cert, &["orders"]).await?;

    // Far past both the replay ring and every queue between the log and the
    // reader, so most of it comes off disk and none of it fits in a buffer.
    const TOTAL: usize = 5_000;
    let client =
        Connection::connect(addr, "localhost", build_client_config(cert.clone(), &auth)?).await?;
    let publisher = client.publisher().await?;
    for chunk in 0..TOTAL / 250 {
        let payloads = (chunk * 250..(chunk + 1) * 250)
            .map(|i| format!("r{i:05}").into_bytes())
            .collect();
        publisher
            .publish_batch(
                "t1",
                "default",
                "orders",
                payloads,
                felix_wire::AckMode::PerBatch,
            )
            .await?;
    }
    wait_for_tail(&client, "orders", base + TOTAL as u64).await?;

    let reader = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let mut sub = reader
        .subscribe_from(
            "t1",
            "default",
            "orders",
            Some(felix_client::StartPosition::Offset(0)),
        )
        .await?;
    assert_eq!(sub.live_offset(), Some(base + TOTAL as u64));

    // The reader takes each event as soon as it is there, and yields between
    // them the way an application doing any work at all does.
    let mut next = 0u64;
    while next < TOTAL as u64 {
        let event = match timeout(Duration::from_secs(5), sub.next_event()).await {
            Ok(event) => event?,
            Err(_) => panic!("replay stalled after {next} of {TOTAL} records"),
        };
        let Some(event) = event else {
            panic!("replay ended after {next} of {TOTAL} records");
        };
        let offset = event.offset.expect("durable events carry offsets");
        assert_eq!(
            offset,
            base + next,
            "replay skipped from {next} to {offset}"
        );
        assert_eq!(event.payload.as_ref(), format!("r{next:05}").as_bytes());
        next += 1;
        tokio::task::yield_now().await;
    }

    drop(sub);
    server_task.abort();
    Ok(())
}

/// A subscriber that asked is told who published each event, live and on a
/// resume from disk; one that did not is told nothing, and its events are
/// the ones it always got.
#[tokio::test]
#[serial]
async fn quic_subscribe_reports_the_publisher_to_a_client_that_asked() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker = Arc::new(
        Broker::new(standalone::log_cache(dir.path())?)
            .with_durable_storage(storage)
            // Smaller than the record count, so the resume reads disk too.
            .with_log_capacity(2)?,
    );
    broker.record_publishers_when(|| true);
    let groups = standalone::Standalone::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "inputs",
            StreamMetadata {
                durable: true,
                shards: 1,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let (server_task, base) =
        serve_raft(&server, &broker, config, &auth, groups, &cert, &["inputs"]).await?;

    let mut asking = build_client_config(cert.clone(), &auth)?;
    asking.publishers = true;
    let asking = Connection::connect(addr, "localhost", asking).await?;
    let plain = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let mut told = asking.subscribe("t1", "default", "inputs").await?;
    let mut untold = plain.subscribe("t1", "default", "inputs").await?;

    const TOTAL: usize = 5;
    let publisher = plain.publisher().await?;
    for i in 0..TOTAL {
        publisher
            .publish(
                "t1",
                "default",
                "inputs",
                format!("move-{i}").into_bytes(),
                felix_wire::AckMode::PerMessage,
            )
            .await?;
    }
    for _ in 0..TOTAL {
        let event = timeout(Duration::from_secs(5), told.next_event())
            .await??
            .expect("event");
        assert_eq!(event.publisher.as_deref(), Some("p:test"));
        let event = timeout(Duration::from_secs(5), untold.next_event())
            .await??
            .expect("event");
        assert_eq!(event.publisher, None);
    }

    let mut resumed = asking
        .subscribe_from(
            "t1",
            "default",
            "inputs",
            Some(felix_client::StartPosition::Offset(0)),
        )
        .await?;
    for offset in 0..TOTAL as u64 {
        let event = timeout(Duration::from_secs(5), resumed.next_event())
            .await??
            .expect("event");
        assert_eq!(
            (event.offset, event.publisher.as_deref()),
            (Some(base + offset), Some("p:test"))
        );
    }

    drop((told, untold, resumed));
    server_task.abort();
    Ok(())
}

/// A subscriber that asked gets each record's append time, the same live and
/// on a resume from disk, and can find an offset by time. One that did not
/// gets the events it always got.
#[tokio::test]
#[serial]
async fn quic_subscribe_reports_record_times_to_a_client_that_asked() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker = Arc::new(
        Broker::new(standalone::log_cache(dir.path())?)
            .with_durable_storage(storage)
            // Smaller than the record count, so the resume reads disk too.
            .with_log_capacity(2)?,
    );
    let groups = standalone::Standalone::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "inputs",
            StreamMetadata {
                durable: true,
                shards: 1,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let (server_task, base) =
        serve_raft(&server, &broker, config, &auth, groups, &cert, &["inputs"]).await?;

    let mut asking = build_client_config(cert.clone(), &auth)?;
    asking.timestamps = true;
    let asking = Connection::connect(addr, "localhost", asking).await?;
    let plain = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let mut told = asking.subscribe("t1", "default", "inputs").await?;
    let mut untold = plain.subscribe("t1", "default", "inputs").await?;

    const TOTAL: usize = 5;
    let before = felix_broker::append_time_now();
    let publisher = plain.publisher().await?;
    for i in 0..TOTAL {
        publisher
            .publish(
                "t1",
                "default",
                "inputs",
                format!("tick-{i}").into_bytes(),
                felix_wire::AckMode::PerMessage,
            )
            .await?;
        // Apart enough that each publish gets a time of its own.
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    let mut times = Vec::new();
    for _ in 0..TOTAL {
        let event = timeout(Duration::from_secs(5), told.next_event())
            .await??
            .expect("event");
        times.push(event.timestamp_micros.expect("a time"));
        let event = timeout(Duration::from_secs(5), untold.next_event())
            .await??
            .expect("event");
        assert_eq!(event.timestamp_micros, None);
    }
    // Read once every event is in: a plain client is acked at enqueue, so the
    // appends can land after the publish calls return.
    let after = felix_broker::append_time_now();
    for time in &times {
        assert!((before..=after).contains(time), "{time} outside the run");
    }
    assert!(times.windows(2).all(|pair| pair[0] < pair[1]), "{times:?}");

    let mut resumed = asking
        .subscribe_from(
            "t1",
            "default",
            "inputs",
            Some(felix_client::StartPosition::Offset(0)),
        )
        .await?;
    for (offset, time) in times.iter().enumerate() {
        let event = timeout(Duration::from_secs(5), resumed.next_event())
            .await??
            .expect("event");
        assert_eq!(
            (event.offset, event.timestamp_micros),
            (Some(base + offset as u64), Some(*time))
        );
    }

    let lookup = |at| plain.offset_for_time("t1", "default", "inputs", 0, at);
    assert_eq!(lookup(0).await?, Some(base));
    assert_eq!(lookup(times[2]).await?, Some(base + 2));
    assert_eq!(lookup(times[2] + 1).await?, Some(base + 3));
    assert_eq!(lookup(after + 1_000_000).await?, None);

    drop((told, untold, resumed));
    server_task.abort();
    Ok(())
}

/// A subscriber's requested queue capacity is clamped to the broker's range
/// and echoed back; one that asks for nothing hears nothing about it.
#[tokio::test]
#[serial]
async fn quic_subscribe_grants_a_clamped_queue_capacity() -> Result<()> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream("t1", "default", "orders", StreamMetadata::default())
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;

    let mut config = felix_broker_service::config::BrokerConfig::from_env()?;
    config.subscriber_queue_capacity_max = 64;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let server_task = tokio::spawn(felix_broker_service::serving::quic::serve(
        Arc::clone(&server),
        Arc::clone(&broker),
        config,
        Arc::clone(&auth.auth),
    ));

    let subscribe_asking = |capacity: Option<u32>| {
        let cert = cert.clone();
        let auth = &auth;
        async move {
            let mut client_config = build_client_config(cert, auth)?;
            client_config.broker_sub_queue_capacity = capacity;
            let client = Connection::connect(addr, "localhost", client_config).await?;
            let sub = client.subscribe("t1", "default", "orders").await?;
            Result::<_>::Ok((client, sub))
        }
    };
    let (_big_client, mut big) = subscribe_asking(Some(10_000)).await?;
    let (_tiny_client, tiny) = subscribe_asking(Some(0)).await?;
    let (_mid_client, mid) = subscribe_asking(Some(48)).await?;
    let (plain_client, plain) = subscribe_asking(None).await?;
    assert_eq!(big.queue_capacity(), Some(64), "clamped to the maximum");
    assert_eq!(tiny.queue_capacity(), Some(1), "clamped to one");
    assert_eq!(mid.queue_capacity(), Some(48), "granted as asked");
    assert_eq!(
        plain.queue_capacity(),
        None,
        "nothing asked, nothing echoed"
    );

    plain_client
        .publisher()
        .await?
        .publish(
            "t1",
            "default",
            "orders",
            b"hello".to_vec(),
            felix_wire::AckMode::PerMessage,
        )
        .await?;
    let event = timeout(Duration::from_secs(2), big.next_event())
        .await??
        .expect("event");
    assert_eq!(event.payload.as_ref(), b"hello");

    server_task.abort();
    Ok(())
}

#[tokio::test]
#[serial]
async fn quic_stream_read_pages_a_range_without_subscribing() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker =
        Arc::new(Broker::new(standalone::log_cache(dir.path())?).with_durable_storage(storage));
    let groups = standalone::Standalone::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    for (stream, durable) in [("matches", true), ("chatter", false)] {
        broker
            .register_stream(
                "t1",
                "default",
                stream,
                StreamMetadata {
                    durable,
                    shards: 1,
                    replication_factor: Some(1),
                    ..Default::default()
                },
            )
            .await?;
    }

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let (server_task, base) =
        serve_raft(&server, &broker, config, &auth, groups, &cert, &["matches"]).await?;

    let client =
        Connection::connect(addr, "localhost", build_client_config(cert.clone(), &auth)?).await?;
    let publisher = client.publisher().await?;
    for i in 0..10 {
        publisher
            .publish(
                "t1",
                "default",
                "matches",
                format!("move-{i}").into_bytes(),
                felix_wire::AckMode::PerMessage,
            )
            .await?;
    }
    wait_for_tail(&client, "matches", base + 10).await?;

    let mut seen = Vec::new();
    let mut from = base + 2;
    while from < base + 8 {
        let page = client
            .read("t1", "default", "matches", 0, from, Some(base + 8), 4)
            .await?;
        assert!(page.records.len() <= 4);
        assert!(page.next_offset > from);
        for record in &page.records {
            assert_eq!(
                record.payload.as_ref(),
                format!("move-{}", record.offset - base).as_bytes()
            );
            assert!(record.timestamp_micros > 0);
        }
        seen.extend(page.records.iter().map(|record| record.offset));
        from = page.next_offset;
    }
    assert_eq!(from, base + 8);
    assert_eq!(seen, (base + 2..base + 8).collect::<Vec<_>>());
    assert_eq!(
        broker
            .registered_subscribers("t1", "default", "matches", 0)
            .await?,
        0,
        "a read registered a subscriber"
    );

    let tail = client
        .read("t1", "default", "matches", 0, base + 10, None, 0)
        .await?;
    assert!(tail.records.is_empty());
    assert_eq!(tail.next_offset, base + 10);
    let past = client
        .read("t1", "default", "matches", 0, base + 11, None, 0)
        .await
        .expect_err("past the tail");
    let cursor = past
        .downcast_ref::<felix_client::SubscribeCursorError>()
        .expect("a cursor error");
    assert_eq!(cursor.reason, felix_wire::CursorErrorReason::InFuture);
    assert_eq!(cursor.available, base + 10);
    assert!(
        client
            .read("t1", "default", "chatter", 0, 0, None, 0)
            .await
            .is_err(),
        "an in-memory stream has no log to read"
    );

    // A grant on another stream, as a narrowed token would carry, is not one
    // on this stream; nor is publishing to it.
    for perms in [
        vec!["stream.subscribe:stream:t1/default/other".to_string()],
        vec!["stream.publish:stream:t1/*/*".to_string()],
    ] {
        let narrow = auth_fixture("t1", perms);
        let narrow = Connection::connect(
            addr,
            "localhost",
            build_client_config(cert.clone(), &narrow)?,
        )
        .await?;
        let refused = narrow
            .read("t1", "default", "matches", 0, 0, None, 0)
            .await
            .expect_err("no subscribe grant on the stream");
        assert!(refused.to_string().contains("forbidden"), "{refused:#}");
    }

    server_task.abort();
    Ok(())
}

#[tokio::test]
#[serial]
async fn quic_stream_read_carries_record_headers_when_negotiated() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker =
        Arc::new(Broker::new(standalone::log_cache(dir.path())?).with_durable_storage(storage));
    broker.record_headers_when(|| true);
    broker.read_record_headers_when(|| true);
    let groups = standalone::Standalone::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream(
            "t1",
            "default",
            "telemetry",
            StreamMetadata {
                durable: true,
                shards: 1,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await?;

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let (server_task, base) = serve_raft(
        &server,
        &broker,
        config,
        &auth,
        groups,
        &cert,
        &["telemetry"],
    )
    .await?;

    let with_headers_client =
        Connection::connect(addr, "localhost", build_client_config(cert.clone(), &auth)?).await?;
    let publisher = with_headers_client.publisher().await?;
    let expected_headers = felix_wire::RecordHeaders {
        key: Some(bytes::Bytes::from_static(b"plant/7/temp")),
        headers: vec![("unit".to_string(), bytes::Bytes::from_static(b"C"))],
    };
    publisher
        .publish_with_headers(
            "t1",
            "default",
            "telemetry",
            expected_headers.clone(),
            b"21.5".to_vec(),
            felix_wire::AckMode::PerMessage,
        )
        .await?;
    publisher
        .publish(
            "t1",
            "default",
            "telemetry",
            b"plain".to_vec(),
            felix_wire::AckMode::PerMessage,
        )
        .await?;
    wait_for_tail(&with_headers_client, "telemetry", base + 2).await?;

    // A client that negotiated EXT_RECORD_HEADERS (the default) sees the
    // stored key and headers, and `None` on plain records.
    let page = with_headers_client
        .read("t1", "default", "telemetry", 0, base, None, 10)
        .await?;
    assert_eq!(page.records.len(), 2);
    assert_eq!(page.records[0].payload.as_ref(), b"21.5");
    assert_eq!(page.records[0].record_headers()?, Some(expected_headers));
    assert_eq!(page.records[1].payload.as_ref(), b"plain");
    assert_eq!(page.records[1].headers, None);
    assert_eq!(page.records[1].record_headers()?, None);

    // A client that did not negotiate EXT_RECORD_HEADERS gets no headers.
    let mut no_headers_cfg = build_client_config(cert.clone(), &auth)?;
    no_headers_cfg.record_headers = false;
    let without_headers_client = Connection::connect(addr, "localhost", no_headers_cfg).await?;
    let legacy_page = without_headers_client
        .read("t1", "default", "telemetry", 0, base, None, 10)
        .await?;
    assert_eq!(legacy_page.records.len(), 2);
    assert_eq!(legacy_page.records[0].payload.as_ref(), b"21.5");
    assert_eq!(legacy_page.records[0].headers, None);
    assert_eq!(legacy_page.records[1].headers, None);

    server_task.abort();
    Ok(())
}

/// A subscription with an end delivers `[start, end)` and stops: from disk
/// alone when the range is below the tail, through live delivery when it
/// reaches past it. Either way it ends with `reached_end` rather than a lost
/// stream, and an end it cannot bound is refused.
#[tokio::test]
#[serial]
async fn quic_subscribe_range_stops_at_its_end() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker =
        Arc::new(Broker::new(standalone::log_cache(dir.path())?).with_durable_storage(storage));
    let groups = standalone::Standalone::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    for (stream, durable) in [("matches", true), ("chatter", false)] {
        broker
            .register_stream(
                "t1",
                "default",
                stream,
                StreamMetadata {
                    durable,
                    shards: 1,
                    replication_factor: Some(1),
                    ..Default::default()
                },
            )
            .await?;
    }

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let (server_task, base) =
        serve_raft(&server, &broker, config, &auth, groups, &cert, &["matches"]).await?;

    let client = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let publisher = client.publisher().await?;
    let publish = |from: usize, to: usize| {
        let publisher = &publisher;
        async move {
            for i in from..to {
                publisher
                    .publish(
                        "t1",
                        "default",
                        "matches",
                        format!("move-{i}").into_bytes(),
                        felix_wire::AckMode::PerMessage,
                    )
                    .await?;
            }
            Result::<()>::Ok(())
        }
    };
    publish(0, 10).await?;
    wait_for_tail(&client, "matches", base + 10).await?;

    // Below the tail: read from disk, never joined to fanout.
    let mut range = client
        .subscribe_range(
            "t1",
            "default",
            "matches",
            0,
            felix_client::StartPosition::Offset(base + 2),
            base + 8,
        )
        .await?;
    let mut offsets = Vec::new();
    while let Some(event) = timeout(Duration::from_secs(10), range.next_event()).await?? {
        assert_eq!(
            event.payload.as_ref(),
            format!("move-{}", event.offset.expect("offset") - base).as_bytes()
        );
        offsets.push(event.offset.expect("offset"));
    }
    assert_eq!(offsets, (base + 2..base + 8).collect::<Vec<_>>());
    assert!(range.reached_end());
    assert_eq!(
        broker
            .registered_subscribers("t1", "default", "matches", 0)
            .await?,
        0,
        "a range below the tail joined fanout"
    );

    // An empty range ends at once.
    let mut empty = client
        .subscribe_range(
            "t1",
            "default",
            "matches",
            0,
            felix_client::StartPosition::Offset(base + 5),
            base + 5,
        )
        .await?;
    assert!(
        timeout(Duration::from_secs(10), empty.next_event())
            .await??
            .is_none()
    );
    assert!(empty.reached_end());

    // Past the tail: history, then live records, cut at the end.
    let mut live = client
        .subscribe_range(
            "t1",
            "default",
            "matches",
            0,
            felix_client::StartPosition::Offset(base + 7),
            base + 14,
        )
        .await?;
    publish(10, 20).await?;
    wait_for_tail(&client, "matches", base + 20).await?;
    let mut offsets = Vec::new();
    while let Some(event) = timeout(Duration::from_secs(10), live.next_event()).await?? {
        offsets.push(event.offset.expect("offset"));
    }
    assert_eq!(offsets, (base + 7..base + 14).collect::<Vec<_>>());
    assert!(live.reached_end());

    // A subscription that is simply closed has not reached its end.
    let mut open = client
        .subscribe_from(
            "t1",
            "default",
            "matches",
            Some(felix_client::StartPosition::Offset(base + 18)),
        )
        .await?;
    assert!(
        timeout(Duration::from_secs(10), open.next_event())
            .await??
            .is_some()
    );
    assert!(!open.reached_end());
    drop(open);

    // A replay of an in-memory stream comes from its ring, whose positions
    // are not offsets: the events carry none (#3136).
    publisher
        .publish(
            "t1",
            "default",
            "chatter",
            b"hello".to_vec(),
            felix_wire::AckMode::PerMessage,
        )
        .await?;
    let mut replay = client
        .subscribe_from(
            "t1",
            "default",
            "chatter",
            Some(felix_client::StartPosition::Earliest),
        )
        .await?;
    let event = timeout(Duration::from_secs(10), replay.next_event())
        .await??
        .expect("the replayed record");
    assert_eq!(event.payload.as_ref(), b"hello");
    assert_eq!(event.offset, None, "an in-memory stream has no offsets");
    drop(replay);

    let refused = client
        .subscribe_range(
            "t1",
            "default",
            "chatter",
            0,
            felix_client::StartPosition::Earliest,
            4,
        )
        .await;
    assert!(
        refused.is_err(),
        "an in-memory stream has no offsets to bound"
    );

    server_task.abort();
    Ok(())
}

/// Records published while a bounded subscription is being set up never leak
/// past `end` or open a hole below it, whether `end` is the tail it saw, or
/// beyond it. The subscriber leaves fanout when the range finishes.
#[tokio::test]
#[serial]
async fn quic_subscribe_range_is_exact_while_publishing() -> Result<()> {
    unsafe {
        std::env::set_var("FELIX_ACK_ON_COMMIT", "false");
    }
    let dir = tempfile::tempdir()?;
    let storage = felix_broker::DurableStorage::open(
        dir.path(),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    let broker =
        Arc::new(Broker::new(standalone::log_cache(dir.path())?).with_durable_storage(storage));
    let groups = standalone::Standalone::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    for (stream, durable) in [("matches", true), ("chatter", false)] {
        broker
            .register_stream(
                "t1",
                "default",
                stream,
                StreamMetadata {
                    durable,
                    shards: 1,
                    replication_factor: Some(1),
                    ..Default::default()
                },
            )
            .await?;
    }

    let (server_config, cert) = build_server_config()?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let auth = auth_fixture(
        "t1",
        vec![
            "stream.publish:stream:t1/*/*".to_string(),
            "stream.subscribe:stream:t1/*/*".to_string(),
        ],
    );
    let (server_task, base) =
        serve_raft(&server, &broker, config, &auth, groups, &cert, &["matches"]).await?;

    let client = Connection::connect(addr, "localhost", build_client_config(cert, &auth)?).await?;
    let publisher = client.publisher().await?;
    let publish = |from: usize, to: usize| {
        let publisher = &publisher;
        async move {
            for i in from..to {
                publisher
                    .publish(
                        "t1",
                        "default",
                        "matches",
                        format!("move-{i}").into_bytes(),
                        felix_wire::AckMode::PerMessage,
                    )
                    .await?;
            }
            Result::<()>::Ok(())
        }
    };
    publish(0, 10).await?;

    // `end` at the tail the subscriber saw, then five records beyond it.
    let mut tail = base as usize + 10;
    for ahead in [0usize, 5, 0, 5] {
        wait_for_tail(&client, "matches", tail as u64).await?;
        let end = tail + ahead;
        let racing = publish(tail, tail + 12);
        let mut range = client
            .subscribe_range(
                "t1",
                "default",
                "matches",
                0,
                felix_client::StartPosition::Offset(tail as u64 - 3),
                end as u64,
            )
            .await?;
        let (published, offsets) = tokio::join!(racing, async {
            let mut offsets = Vec::new();
            while let Some(event) = timeout(Duration::from_secs(10), range.next_event()).await?? {
                offsets.push(event.offset.expect("offset"));
            }
            Result::<Vec<u64>>::Ok(offsets)
        });
        published?;
        assert_eq!(offsets?, (tail as u64 - 3..end as u64).collect::<Vec<_>>());
        assert!(range.reached_end());
        tail += 12;
    }
    let released = || {
        timeout(Duration::from_secs(10), async {
            while broker
                .registered_subscribers("t1", "default", "matches", 0)
                .await?
                != 0
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Result::<()>::Ok(())
        })
    };
    // The finished ranges must release their fanout slots.
    released().await??;
    // So must a subscription the client drops, though nothing is published
    // that would fail to reach it.
    let dropped = client.subscribe("t1", "default", "matches").await?;
    let registered = broker.registered_subscribers("t1", "default", "matches", 0);
    assert_eq!(registered.await?, 1);
    drop(dropped);
    released().await??;

    server_task.abort();
    Ok(())
}
