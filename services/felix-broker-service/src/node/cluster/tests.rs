//! Every user of the broker's engine holds the one the node built.
use std::time::Duration;

use super::*;
use crate::config::MembershipConfig;
use crate::serving::auth::BrokerAuth;
use crate::serving::kafka::BrokerCluster;
use crate::serving::mqtt::BrokerWrites;
use crate::serving::quic::ClusterContext;
use felix_broker::Broker;
use felix_storage::EphemeralCache;

/// **The client listeners, the Kafka and MQTT writes, forwarded writes, the
/// peer handler and the read bounds share one engine.** A second engine would
/// answer from different routing state.
#[tokio::test]
async fn every_component_holds_the_one_engine() {
    let config = BrokerConfig {
        membership: Some(MembershipConfig {
            node_id: "broker-a".to_string(),
            advertise_addr: "127.0.0.1:7001".to_string(),
            client_advertise_addr: None,
            kafka_advertise_addr: None,
            region: "local".to_string(),
            zone: None,
            internal: false,
            durable_storage: true,
            region_bridges: Vec::new(),
            features: Default::default(),
        }),
        ..BrokerConfig::default()
    };
    let cluster = shard_state(&config);
    let (router, ingress, _) = cluster.as_ref().expect("shard state");
    let engine = Arc::new(shard_routing::StreamEngine::new(Some(Arc::clone(ingress))));
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    let auth = Arc::new(BrokerAuth::new("http://localhost".to_string()));

    let handler = peer_handler(&config, router, &engine, &broker, &auth);
    assert!(
        Arc::ptr_eq(handler.forwarding().engine(), &engine),
        "forwarding handler"
    );

    let context = ClusterContext {
        engine: Arc::clone(&engine),
        ..ClusterContext::default()
    };
    assert!(Arc::ptr_eq(&context.engine, &engine), "cluster context");

    let writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::clone(&engine),
        Duration::from_secs(1),
    );
    assert!(Arc::ptr_eq(writes.engine(), &engine), "mqtt writes");

    let kafka = BrokerCluster::new(
        auth,
        Arc::clone(&engine),
        None,
        "broker-a",
        "127.0.0.1:9092",
    )
    .expect("kafka cluster");
    assert!(Arc::ptr_eq(kafka.engine(), &engine), "kafka");

    // The same shard routing as the one the engine was built from.
    assert!(Arc::ptr_eq(engine.serving().expect("ingress"), ingress));
}

/// **The restore gate runs only after the start's restore check has
/// answered, and its result reaches the members, the heartbeat and the
/// feed.** That check may rotate the storage id, which removes the mark log,
/// so the gate must not have it open before. Once the root passes, the
/// heartbeat reports it, the routing feed is woken and the member opens.
#[tokio::test]
async fn the_raft_root_opens_after_the_restore_check_and_reaches_the_heartbeat() {
    use crate::cluster::membership::RootSequenceSlot;
    use crate::shards::raft::tests as raft;
    use crate::shards::routing::EngineShards;
    use crate::test_support::fake_link::FakeLink;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = raft::broker(root.path()).await;
    let (storage_id, _) =
        felix_storage::storage_identity::load_or_create(root.path(), || [7; 16]).expect("id");
    let members = raft::held_shards(&broker);
    let wake = Arc::new(tokio::sync::Notify::new());
    members.wake_with(Arc::clone(&wake));
    let shards = RaftShards {
        engine_shards: None,
        handler: None,
        members: Some(Arc::clone(&members)),
    };
    let (restore_checked, stop) = (CancellationToken::new(), CancellationToken::new());
    let slot = RootSequenceSlot::default();
    open_raft_root(
        &shards,
        RaftRoot {
            root: root.path().to_path_buf(),
            witness: None,
            restore_checked: restore_checked.clone(),
            votes_unchecked: None,
            from_view: false,
            // Answers 503: the control plane has no copy to give.
            link: Some(FakeLink::default()),
            node_id: "broker-a".to_string(),
            storage_id,
            credential: Some(NodeCredential::new("token".to_string())),
            slot: slot.clone(),
            stop: stop.clone(),
            rotated: CancellationToken::new(),
        },
        &tokio_util::task::TaskTracker::new(),
    );
    let orders = raft::key("orders", 0);
    let fed = || raft::assignments([raft::assigned(orders.clone(), raft::INCARNATION)]);

    tokio::time::sleep(Duration::from_millis(200)).await;
    members.take(&mut fed()).await;
    assert_eq!(slot.read(), None, "the gate ran before the restore check");
    assert!(members.shard_for(&orders).is_none());
    assert!(
        !root.path().join("raft-marks").exists(),
        "the mark log was opened before the restore check"
    );

    restore_checked.cancel();
    tokio::time::timeout(Duration::from_secs(10), wake.notified())
        .await
        .expect("the feed was not woken");
    assert_eq!(slot.read(), Some((storage_id, 0)));
    members.take(&mut fed()).await;
    assert!(members.shard_for(&orders).is_some());
    raft::until("the heartbeat to report the member's marks", || {
        slot.read().is_some_and(|(_, sequence)| sequence > 0)
    })
    .await;
    stop.cancel();
    members.shutdown().await;
}

/// **A start from the view under the pin rule opens its Raft members before
/// the restore check.** The control plane is down, so the check has not
/// answered: the run witness stands in for it, and the member votes so that
/// the copies still up can elect (#3102). It leads nothing before the
/// broker registers (`raft::tests::a_member_of_an_unregistered_broker_votes_but_does_not_lead`).
#[tokio::test]
async fn a_view_start_under_the_pin_rule_opens_its_raft_root_before_the_restore_check() {
    use crate::cluster::membership::RootSequenceSlot;
    use crate::shards::raft::tests as raft;
    use crate::shards::routing::EngineShards;
    use crate::test_support::fake_link::FakeLink;

    let root = tempfile::tempdir().expect("tempdir");
    let witness = tempfile::tempdir().expect("witness");
    let broker = raft::broker(root.path()).await;
    let (storage_id, _) =
        felix_storage::storage_identity::load_or_create(root.path(), || [7; 16]).expect("id");
    let members = raft::held_shards(&broker);
    let wake = Arc::new(tokio::sync::Notify::new());
    members.wake_with(Arc::clone(&wake));
    let shards = RaftShards {
        engine_shards: None,
        handler: None,
        members: Some(Arc::clone(&members)),
    };
    let (restore_checked, registered, stop) = (
        CancellationToken::new(),
        CancellationToken::new(),
        CancellationToken::new(),
    );
    let slot = RootSequenceSlot::default();
    open_raft_root(
        &shards,
        RaftRoot {
            root: root.path().to_path_buf(),
            witness: Some(witness.path().to_path_buf()),
            restore_checked: restore_checked.clone(),
            votes_unchecked: Some(registered.clone()),
            from_view: false,
            // Answers 503, as a control plane that is down.
            link: Some(FakeLink::default()),
            node_id: "broker-a".to_string(),
            storage_id,
            credential: Some(NodeCredential::new("token".to_string())),
            slot: slot.clone(),
            stop: stop.clone(),
            rotated: CancellationToken::new(),
        },
        &tokio_util::task::TaskTracker::new(),
    );
    let orders = raft::key("orders", 0);
    let fed = || raft::assignments([raft::assigned(orders.clone(), raft::INCARNATION)]);

    tokio::time::timeout(Duration::from_secs(10), wake.notified())
        .await
        .expect("the root did not open while the restore check was unanswered");
    assert!(!restore_checked.is_cancelled());
    assert_eq!(slot.read(), Some((storage_id, 0)));
    members.take(&mut fed()).await;
    assert!(members.shard_for(&orders).is_some());

    // Once the broker registers the member may lead, so its group forms.
    registered.cancel();
    raft::take_formed(&members, raft::assigned(orders.clone(), raft::INCARNATION)).await;
    stop.cancel();
    members.shutdown().await;
}

/// **A root found behind the control plane's copy at open is given a new
/// storage id and the broker stops.** This run registered under the old id,
/// so nothing opens on the new one until the restart registers it.
#[tokio::test]
async fn a_raft_root_behind_the_control_plane_rotates_and_stops_the_broker() {
    use crate::cluster::membership::RootSequenceSlot;
    use crate::shards::raft::tests as raft;
    use crate::shards::routing::EngineShards;
    use crate::test_support::fake_link::FakeLink;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = raft::broker(root.path()).await;
    let (storage_id, _) =
        felix_storage::storage_identity::load_or_create(root.path(), || [7; 16]).expect("id");
    let members = raft::held_shards(&broker);
    let shards = RaftShards {
        engine_shards: None,
        handler: None,
        members: Some(Arc::clone(&members)),
    };
    // The control plane heard sequence 5 under this id; the root has none.
    let link = FakeLink::default().reply(
        "node",
        serde_json::json!({
            "node": {
                "node_id": "broker-a",
                "status": {
                    "incarnation": 1,
                    "lifecycle": "live",
                    "storage_id": storage_id.to_string(),
                },
            },
            "placement": { "eligible": true },
            "root_sequence": { "storage_id": storage_id.to_string(), "sequence": 5 },
        }),
    );
    let (restore_checked, stop, rotated) = (
        CancellationToken::new(),
        CancellationToken::new(),
        CancellationToken::new(),
    );
    restore_checked.cancel();
    let slot = RootSequenceSlot::default();
    open_raft_root(
        &shards,
        RaftRoot {
            root: root.path().to_path_buf(),
            witness: None,
            restore_checked,
            votes_unchecked: None,
            from_view: false,
            link: Some(link),
            node_id: "broker-a".to_string(),
            storage_id,
            credential: Some(NodeCredential::new("token".to_string())),
            slot: slot.clone(),
            stop: stop.clone(),
            rotated: rotated.clone(),
        },
        &tokio_util::task::TaskTracker::new(),
    );
    tokio::time::timeout(Duration::from_secs(10), rotated.cancelled())
        .await
        .expect("the broker was not told to stop");
    let now = felix_storage::storage_identity::load(root.path())
        .expect("id")
        .expect("an id");
    assert_ne!(now, storage_id, "the root kept its storage id");
    assert_eq!(slot.read(), None, "the rotated root reached the heartbeat");
    let orders = raft::key("orders", 0);
    members
        .take(&mut raft::assignments([raft::assigned(
            orders.clone(),
            raft::INCARNATION,
        )]))
        .await;
    assert!(members.shard_for(&orders).is_none(), "a member opened");
    stop.cancel();
    members.shutdown().await;
}

/// **A root under a storage id this run did not register under stops the
/// broker instead of opening.** That is the root a rotation leaves when it
/// fails after writing the new id: the gate passes it at sequence 0, and the
/// retry must not open members the control plane never heard of.
#[tokio::test]
async fn a_raft_root_under_an_unregistered_storage_id_stops_the_broker() {
    use crate::cluster::membership::RootSequenceSlot;
    use crate::shards::raft::tests as raft;
    use crate::shards::routing::EngineShards;
    use crate::test_support::fake_link::FakeLink;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = raft::broker(root.path()).await;
    let (registered, _) =
        felix_storage::storage_identity::load_or_create(root.path(), || [7; 16]).expect("id");
    // The rotation's id write, with nothing after it.
    let on_disk =
        felix_storage::run_state::rotate_storage_id(root.path(), [8; 16]).expect("rotate");
    let members = raft::held_shards(&broker);
    let shards = RaftShards {
        engine_shards: None,
        handler: None,
        members: Some(Arc::clone(&members)),
    };
    let (restore_checked, stop, rotated) = (
        CancellationToken::new(),
        CancellationToken::new(),
        CancellationToken::new(),
    );
    restore_checked.cancel();
    let slot = RootSequenceSlot::default();
    open_raft_root(
        &shards,
        RaftRoot {
            root: root.path().to_path_buf(),
            witness: None,
            restore_checked,
            votes_unchecked: None,
            from_view: false,
            // Answers 503: no copy, so the gate alone would pass the root.
            link: Some(FakeLink::default()),
            node_id: "broker-a".to_string(),
            storage_id: registered,
            credential: Some(NodeCredential::new("token".to_string())),
            slot: slot.clone(),
            stop: stop.clone(),
            rotated: rotated.clone(),
        },
        &tokio_util::task::TaskTracker::new(),
    );
    tokio::time::timeout(Duration::from_secs(10), rotated.cancelled())
        .await
        .expect("the broker was not told to stop");
    assert_eq!(
        felix_storage::storage_identity::load(root.path()).expect("id"),
        Some(on_disk)
    );
    assert_eq!(slot.read(), None, "the root reached the heartbeat");
    let orders = raft::key("orders", 0);
    members
        .take(&mut raft::assignments([raft::assigned(
            orders.clone(),
            raft::INCARNATION,
        )]))
        .await;
    assert!(members.shard_for(&orders).is_none(), "a member opened");
    stop.cancel();
    members.shutdown().await;
}

/// **Raft heartbeats get a runtime of their own only where stream groups
/// share the broker runtime and the cache group has a thread of its own, and
/// only on a broker with peers.** Elsewhere the runtime would cost threads
/// and help no read (#3808).
#[test]
fn the_peer_transport_gets_its_own_runtime_only_where_it_helps() {
    let threads = |groups, caches| replication::raft::RuntimeConfig {
        group_threads: groups,
        cache_threads: caches,
        ..Default::default()
    };
    assert!(needs_raft_control_runtime(&threads(0, 1)));
    assert!(
        !needs_raft_control_runtime(&threads(0, 0)),
        "no cache thread"
    );
    assert!(
        !needs_raft_control_runtime(&threads(2, 1)),
        "stream group threads"
    );

    // The test setting sets both, so it never asks for one.
    let set = |n| {
        timers(crate::config::RaftSettings {
            group_threads: Some(n),
            ..Default::default()
        })
    };
    assert!(!needs_raft_control_runtime(&set(0)));
    assert!(!needs_raft_control_runtime(&set(4)));

    // A broker with no peers has no transport to move.
    let standalone = crate::config::RaftSettings::default();
    assert!(raft_control_runtime(&BrokerConfig::default(), standalone).is_none());
}

/// **A shard of a tenant known to have no key is refused, then sealed, once
/// the assignment feed names the tenant.** Through the node's own wiring:
/// the shard tasks, the broker's hooks and the tenant key store. No refresh
/// has brought the key when the assignment arrives.
#[tokio::test]
async fn a_shard_assigned_after_a_tenants_first_key_is_refused_until_it_can_be_sealed() {
    use std::sync::atomic::{AtomicU8, Ordering};

    use axum::Json;
    use axum::http::StatusCode;
    use axum::routing::get;
    use base64::Engine as _;
    use felix_storage::encryption::{TenantKeys, TenantStatus};

    use crate::cluster::client_endpoints::ClientEndpoints;
    use crate::node::encryption;
    use crate::shards::raft::tests as raft;
    use crate::shards::routing::EngineShards;
    use crate::test_support::fake_link::FakeLink;

    let root = tempfile::tempdir().expect("tempdir");
    let secrets = tempfile::tempdir().expect("secrets");
    let custody = felix_keys::LocalCustody::generate().expect("root key");
    custody
        .save(&secrets.path().join("root.key"))
        .expect("save");
    crate::cluster::controlplane_group::write(root.path(), "group-a").expect("group");
    let sealed = felix_keys::SealedTenantKey::seal(
        &felix_keys::HybridPrivateKey::generate().expect("tenant key"),
        &custody,
        &felix_keys::SealedTenantKey::context("group-a", "t1"),
    )
    .expect("sealed");
    let kid = sealed.id().to_string();
    let key = serde_json::json!({
        "current": kid,
        "keys": [{
            "kid": kid,
            "sealed": base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
            "created_at_secs": 1,
        }],
    });

    // The control plane's key routes: no key, then unreachable, then the key.
    const NO_KEY: u8 = 0;
    const DOWN: u8 = 1;
    const KEY: u8 = 2;
    let phase = Arc::new(AtomicU8::new(NO_KEY));
    let all = {
        let (phase, key) = (Arc::clone(&phase), key.clone());
        move || {
            let tenants = match phase.load(Ordering::SeqCst) {
                NO_KEY => Ok(serde_json::json!({})),
                KEY => Ok(serde_json::json!({ "t1": key.clone() })),
                _ => Err(StatusCode::SERVICE_UNAVAILABLE),
            };
            async move { tenants.map(|tenants| Json(serde_json::json!({ "tenants": tenants }))) }
        }
    };
    let one = {
        let phase = Arc::clone(&phase);
        move || {
            let answer = match phase.load(Ordering::SeqCst) {
                NO_KEY => Err(StatusCode::NOT_FOUND),
                KEY => Ok(Json(key.clone())),
                _ => Err(StatusCode::SERVICE_UNAVAILABLE),
            };
            async move { answer }
        }
    };
    let routes = axum::Router::new()
        .route("/v1/encryption-keys", get(all))
        .route("/v1/tenants/{tenant}/encryption-keys", get(one));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let controlplane_url = format!("http://{}", listener.local_addr().expect("addr"));
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });

    let config = BrokerConfig {
        controlplane_url: Some(controlplane_url),
        controlplane_sync_interval_ms: 20,
        encryption_root_key_file: Some(secrets.path().join("root.key")),
        membership: Some(MembershipConfig {
            node_id: "broker-a".to_string(),
            advertise_addr: "127.0.0.1:7001".to_string(),
            client_advertise_addr: None,
            kafka_advertise_addr: None,
            region: "local".to_string(),
            zone: None,
            internal: false,
            durable_storage: true,
            region_bridges: Vec::new(),
            features: Default::default(),
        }),
        ..BrokerConfig::default()
    };
    let (status, stop) = (Arc::default(), CancellationToken::new());
    let keys = encryption::keyrings(&config, Some(root.path()), &None, &stop, &status)
        .await
        .expect("keyrings")
        .expect("durable storage");
    let store = keys.keys.as_ref().expect("a root key");
    store.seal_when(|| true);
    let broker = raft::registered(
        Broker::new(EphemeralCache::new().into()),
        root.path(),
        1,
        raft::INCARNATION,
        felix_broker::ConsistencyLevel::Leader,
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            keyrings: Some(keys.keyrings.clone()),
            ..Default::default()
        },
    )
    .await;
    encryption::follow_tenants(&broker, &status);
    raft::until("the broker hears that the tenant has no key", || {
        matches!(store.status("t1"), TenantStatus::Plaintext)
            && status.report().unresolved_tenants == 0
    })
    .await;

    // The key is added and a shard placed, before a refresh can list the key.
    phase.store(DOWN, Ordering::SeqCst);
    let members = raft::shards(&broker);
    let orders = raft::key("orders", 0);
    let link = FakeLink::default().reply(
        "assignment_snapshot",
        serde_json::json!({
            "items": [{
                "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
                "leader": "broker-a", "replicas": ["broker-a"], "generation": 1,
                "state": "active", "incarnation": raft::INCARNATION,
            }],
            "next_seq": 1,
            "encrypting_tenants": ["t1"],
        }),
    );
    let tasks = spawn_shard_tasks(ShardTaskDeps {
        config: &config,
        cluster: &shard_state(&config),
        link: &Some(link),
        credential: &None,
        client_endpoints: &Arc::new(ClientEndpoints::new()),
        broker: &broker,
        fleet: &raft::no_fleet(),
        nodes: Default::default(),
        engine_shards: Some(Arc::clone(&members) as Arc<dyn EngineShards>),
        raft_members: Some(Arc::clone(&members)),
        tenant_key_status: Some(&status),
        sync_shutdown: &stop,
    })
    .expect("shard tasks");
    raft::until("the shard to be asked for", || {
        status.report().unresolved_tenants > 0 || members.shard_for(&orders).is_some()
    })
    .await;
    assert!(
        members.shard_for(&orders).is_none(),
        "a shard placed after the tenant's first key opened in the clear"
    );

    phase.store(KEY, Ordering::SeqCst);
    raft::until("the shard to open once the key arrives", || {
        members.shard_for(&orders).is_some()
    })
    .await;
    assert!(
        has_keyring(root.path()),
        "the shard opened without a keyring"
    );

    stop.cancel();
    let _ = tokio::join!(tasks.watch, tasks.feed);
    members.shutdown().await;
    server.abort();
}

/// **Every feed says at which key count it named a tenant**, and the broker
/// keeps it: a key answer read at an earlier count leaves the name standing,
/// and one at the same count without the tenant takes it back. Through the
/// node's own wiring, with one tenant for each page that can name one: a
/// snapshot and a change page of the caches, the streams and the assignments.
#[tokio::test]
async fn a_tenant_named_by_a_feed_is_taken_back_only_by_an_answer_as_new() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    use axum::Json;
    use axum::extract::Query;
    use axum::http::StatusCode;
    use axum::routing::get;
    use felix_storage::encryption::{TenantKeys, TenantStatus};

    use crate::cluster::client_endpoints::ClientEndpoints;
    use crate::node::encryption;
    use crate::shards::raft::tests as raft;
    use crate::test_support::fake_link::FakeLink;

    /// The key counter each page names its tenant at.
    const NAMED_AT: u64 = 2;
    const TENANTS: [&str; 6] = [
        "cache-snapshot",
        "stream-snapshot",
        "cache-change",
        "stream-change",
        "shard-snapshot",
        "shard-change",
    ];
    let page = |items: serde_json::Value, next_seq: u64, tenant: &str| {
        serde_json::json!({
            "items": items, "next_seq": next_seq,
            "encrypting_tenants": [tenant], "encrypting_tenants_seq": NAMED_AT,
        })
    };
    let cache = |tenant: &str| {
        serde_json::json!({
            "tenant_id": tenant, "namespace": "ns", "cache": "c", "display_name": "c",
        })
    };
    let stream = |tenant: &str| {
        serde_json::json!({
            "tenant_id": tenant, "namespace": "ns", "stream": "s", "shards": 1, "durable": false,
        })
    };
    let created = |tenant: &str, what: &str, name: &str, item: serde_json::Value| {
        let mut change = serde_json::json!({
            "op": "created", "seq": 0, "key": { "tenant_id": tenant, "namespace": "ns" },
        });
        change["key"][what] = name.into();
        change[what] = item;
        serde_json::json!([change])
    };
    let shard = |tenant: &str| {
        serde_json::json!({
            "tenant_id": tenant, "namespace": "ns", "stream": "s", "shard": 0,
            "leader": "broker-b", "replicas": ["broker-b"], "generation": 1,
            "state": "active", "incarnation": 1,
        })
    };

    // No tenant has a key, by an answer read at `answered_at`.
    let answered_at = Arc::new(AtomicU64::new(NAMED_AT - 1));
    let keys = {
        let answered_at = Arc::clone(&answered_at);
        move || {
            let seq = answered_at.load(Ordering::SeqCst);
            async move { Json(serde_json::json!({ "tenants": {}, "seq": seq })) }
        }
    };
    let empty = |next_seq: u64| serde_json::json!({ "items": [], "next_seq": next_seq });
    let mut routes = axum::Router::new()
        .route("/v1/encryption-keys", get(keys))
        .route(
            "/v1/tenants/{tenant}/encryption-keys",
            get(|| async { StatusCode::NOT_FOUND }),
        );
    // Each path's page for a reader at 0, and for one past it.
    for (path, first, rest) in [
        ("/v1/tenants/snapshot", empty(0), empty(0)),
        ("/v1/namespaces/snapshot", empty(0), empty(0)),
        ("/v1/tenants/changes", empty(0), empty(0)),
        ("/v1/namespaces/changes", empty(0), empty(0)),
        (
            "/v1/caches/snapshot",
            page(serde_json::json!([cache(TENANTS[0])]), 0, TENANTS[0]),
            empty(0),
        ),
        (
            "/v1/streams/snapshot",
            page(serde_json::json!([stream(TENANTS[1])]), 0, TENANTS[1]),
            empty(0),
        ),
        (
            "/v1/caches/changes",
            page(
                created(TENANTS[2], "cache", "c", cache(TENANTS[2])),
                1,
                TENANTS[2],
            ),
            empty(1),
        ),
        (
            "/v1/streams/changes",
            page(
                created(TENANTS[3], "stream", "s", stream(TENANTS[3])),
                1,
                TENANTS[3],
            ),
            empty(1),
        ),
    ] {
        routes = routes.route(
            path,
            get(move |Query(query): Query<HashMap<String, String>>| {
                let past = query.get("since").is_some_and(|since| since != "0");
                let body = if past { rest.clone() } else { first.clone() };
                async move { Json(body) }
            }),
        );
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base_url = format!("http://{}", listener.local_addr().expect("addr"));
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });

    let (root, secrets) = (
        tempfile::tempdir().expect("tempdir"),
        tempfile::tempdir().expect("tempdir"),
    );
    felix_keys::LocalCustody::generate()
        .expect("root key")
        .save(&secrets.path().join("root.key"))
        .expect("save");
    crate::cluster::controlplane_group::write(root.path(), "group-a").expect("group");
    let config = BrokerConfig {
        controlplane_url: Some(base_url.clone()),
        controlplane_sync_interval_ms: 20,
        encryption_root_key_file: Some(secrets.path().join("root.key")),
        membership: Some(MembershipConfig {
            node_id: "broker-a".to_string(),
            advertise_addr: "127.0.0.1:7001".to_string(),
            client_advertise_addr: None,
            kafka_advertise_addr: None,
            region: "local".to_string(),
            zone: None,
            internal: false,
            durable_storage: true,
            region_bridges: Vec::new(),
            features: Default::default(),
        }),
        ..BrokerConfig::default()
    };
    let (status, stop) = (Arc::default(), CancellationToken::new());
    let source = encryption::keyrings(&config, Some(root.path()), &None, &stop, &status)
        .await
        .expect("keyrings")
        .expect("durable storage");
    let store = source.keys.as_ref().expect("a root key");
    store.seal_when(|| true);
    let all = |wanted: TenantStatus| TENANTS.iter().all(|tenant| store.status(tenant) == wanted);
    raft::until("every tenant to be known as plaintext", || {
        all(TenantStatus::Plaintext)
    })
    .await;

    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    encryption::follow_tenants(&broker, &status);
    let link = FakeLink::default()
        .reply(
            "assignment_snapshot",
            page(serde_json::json!([shard(TENANTS[4])]), 0, TENANTS[4]),
        )
        .reply(
            "assignment_changes",
            page(
                serde_json::json!([{
                    "op": "updated", "seq": 0, "assignment": shard(TENANTS[5]),
                    "key": {
                        "tenant_id": TENANTS[5], "namespace": "ns", "stream": "s", "shard": 0,
                    },
                }]),
                1,
                TENANTS[5],
            ),
        );
    let catalog = tokio::spawn(crate::cluster::catalog_sync::start_sync_with_signal(
        Arc::clone(&broker),
        base_url,
        Duration::from_millis(20),
        None,
        None,
        Default::default(),
        None,
    ));
    let tasks = spawn_shard_tasks(ShardTaskDeps {
        config: &config,
        cluster: &shard_state(&config),
        link: &Some(link.clone()),
        credential: &None,
        client_endpoints: &Arc::new(ClientEndpoints::new()),
        broker: &broker,
        fleet: &raft::no_fleet(),
        nodes: Default::default(),
        engine_shards: None,
        raft_members: None,
        tenant_key_status: Some(&status),
        sync_shutdown: &stop,
    })
    .expect("shard tasks");
    for tenant in TENANTS {
        raft::until(&format!("{tenant} to be named"), || {
            store.status(tenant) == TenantStatus::Unknown
        })
        .await;
    }
    // Named once: the fake feed would answer the same page again.
    let _ = link.fail("assignment_changes").fail("assignment_snapshot");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        all(TenantStatus::Unknown),
        "an answer older than the pages took a name back"
    );

    answered_at.store(NAMED_AT, Ordering::SeqCst);
    for tenant in TENANTS {
        raft::until(&format!("{tenant} to be taken back"), || {
            store.status(tenant) == TenantStatus::Plaintext
        })
        .await;
    }

    stop.cancel();
    catalog.abort();
    let _ = tokio::join!(tasks.watch, tasks.feed);
    server.abort();
}

/// **A broker without a root key opens no shard of a tenant that encrypts.**
/// Through the node's own wiring. Its shards of a tenant without a key open
/// in the clear, also while the control plane has no key routes. When the
/// tenant gets its first key the open shard stays open. The next start refuses
/// it and one placed since, leaves the first as it is and makes no log for the
/// second, and so does a start that is told of no key.
#[tokio::test]
async fn a_broker_without_a_root_key_opens_no_shard_of_a_tenant_with_one() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::Json;
    use axum::http::StatusCode;

    use crate::cluster::client_endpoints::ClientEndpoints;
    use crate::node::encryption;
    use crate::shards::raft::tests as raft;
    use crate::shards::routing::EngineShards;
    use crate::test_support::fake_link::FakeLink;

    let root = tempfile::tempdir().expect("tempdir");
    let has_key = Arc::new(AtomicBool::new(false));
    let all = {
        let has_key = Arc::clone(&has_key);
        move || {
            let answer = has_key.load(Ordering::SeqCst).then(|| {
                Json(serde_json::json!({
                    "tenants": { "t1": { "current": "k", "keys": [] } }, "seq": 2,
                }))
            });
            async move { answer.ok_or(StatusCode::NOT_FOUND) }
        }
    };
    let routes = axum::Router::new().route("/v1/encryption-keys", axum::routing::get(all));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let controlplane_url = format!("http://{}", listener.local_addr().expect("addr"));
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });
    let config = BrokerConfig {
        controlplane_url: Some(controlplane_url),
        controlplane_sync_interval_ms: 20,
        membership: Some(MembershipConfig {
            node_id: "broker-a".to_string(),
            advertise_addr: "127.0.0.1:7001".to_string(),
            client_advertise_addr: None,
            kafka_advertise_addr: None,
            region: "local".to_string(),
            zone: None,
            internal: false,
            durable_storage: true,
            region_bridges: Vec::new(),
            features: Default::default(),
        }),
        ..BrokerConfig::default()
    };
    let assigned = |shards: &[u32], encrypting: &[&str]| {
        let items: Vec<_> = shards
            .iter()
            .map(|shard| {
                serde_json::json!({
                    "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": shard,
                    "leader": "broker-a", "replicas": ["broker-a"], "generation": 1,
                    "state": "active", "incarnation": raft::INCARNATION,
                })
            })
            .collect();
        serde_json::json!({
            "items": items, "next_seq": 1, "encrypting_tenants": encrypting,
            "encrypting_tenants_seq": 2,
        })
    };
    let (first, second) = (raft::key("orders", 0), raft::key("orders", 1));

    for (start, page) in [
        ("no key", assigned(&[0], &[])),
        ("a first key", assigned(&[0, 1], &["t1"])),
        ("a restart", assigned(&[0, 1], &[])),
    ] {
        has_key.store(start == "a first key", Ordering::SeqCst);
        let (status, stop) = (Arc::default(), CancellationToken::new());
        let source = encryption::keyrings(&config, Some(root.path()), &None, &stop, &status)
            .await
            .expect("keyrings")
            .expect("durable storage");
        assert!(source.keys.is_none(), "{start}");
        let broker = raft::registered(
            Broker::new(EphemeralCache::new().into()),
            root.path(),
            1,
            raft::INCARNATION,
            felix_broker::ConsistencyLevel::Leader,
            felix_storage::log::LogConfig {
                fsync_mode: felix_storage::log::FsyncMode::None,
                preallocate_segments: false,
                keyrings: Some(source.keyrings.clone()),
                ..Default::default()
            },
        )
        .await;
        encryption::follow_tenants(&broker, &status);
        let members = raft::shards(&broker);
        let link = FakeLink::default().reply("assignment_snapshot", page);
        let before = shard_files(root.path());
        let tasks = spawn_shard_tasks(ShardTaskDeps {
            config: &config,
            cluster: &shard_state(&config),
            link: &Some(link),
            credential: &None,
            client_endpoints: &Arc::new(ClientEndpoints::new()),
            broker: &broker,
            fleet: &raft::no_fleet(),
            nodes: Default::default(),
            engine_shards: Some(Arc::clone(&members) as Arc<dyn EngineShards>),
            raft_members: Some(Arc::clone(&members)),
            tenant_key_status: Some(&status),
            sync_shutdown: &stop,
        })
        .expect("shard tasks");
        if start == "no key" {
            raft::until("a plaintext tenant's shard to open", || {
                members.shard_for(&first).is_some()
            })
            .await;
            broker.tenant_encrypts("t1", Some(2));
            raft::until(
                "the open plaintext shard to close without a root key",
                || members.shard_for(&first).is_none(),
            )
            .await;
        } else {
            raft::until("the tenant to be refused", || {
                status.report().tenants_without_root_key == Some(1)
            })
            .await;
            // Several passes of the feed.
            tokio::time::sleep(Duration::from_millis(500)).await;
            for shard in [&first, &second] {
                assert!(members.shard_for(shard).is_none(), "{start}: {shard:?}");
            }
            // A shard placed since has its group's markers and no log.
            let mut after = shard_files(root.path());
            after.retain(|path, _| {
                let marker = path.ends_with("engine") || path.ends_with("raft-copy");
                before.contains_key(path) || !marker
            });
            assert_eq!(after, before, "{start}");
        }
        stop.cancel();
        let _ = tokio::join!(tasks.watch, tasks.feed);
        members.shutdown().await;
    }
    server.abort();
}

/// Each file of a stream's shards under `dir`, with its size.
fn shard_files(dir: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, u64> {
    let mut out = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(dir).expect("dir") {
        let entry = entry.expect("entry");
        let path = entry.path();
        if path.is_dir() {
            out.extend(shard_files(&path));
        } else if path.to_string_lossy().contains("orders") {
            out.insert(path, entry.metadata().expect("metadata").len());
        }
    }
    out
}

/// Whether any directory under `dir` holds a shard's keyring.
fn has_keyring(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir).expect("dir").any(|entry| {
        let entry = entry.expect("entry");
        entry.file_name() == "keyring"
            || (entry.file_type().expect("type").is_dir() && has_keyring(&entry.path()))
    })
}
