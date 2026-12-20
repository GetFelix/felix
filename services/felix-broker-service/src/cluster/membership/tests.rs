//! Membership client behaviour against a stub control plane.
use std::sync::Mutex;

use axum::Json;
use axum::extract::{Path, State};
use axum::routing::post;
use serde_json::json;

use super::*;
use crate::cluster::controlplane_view::ViewFile;
use crate::test_support::{build_test_client, spawn_axum_with_shutdown, wait_for_listen};

/// Records what the broker sent, so a test can assert on the calls rather than
/// on the client's own bookkeeping.
#[derive(Default)]
struct Calls {
    registrations: Vec<serde_json::Value>,
    heartbeats: Vec<u64>,
    drained: Vec<String>,
    deregistered: Vec<String>,
    /// Heartbeats to reject before succeeding, so backoff can be exercised.
    fail_heartbeats: usize,
    /// Answer heartbeats from this incarnation or older with `down`, the way
    /// the control plane answers a node its sweep has expired.
    down_through_incarnation: Option<u64>,
    /// The enabled fleet features every answer carries.
    fleet_features: Vec<String>,
    /// The cadence every answer asks for; 20 ms when unset.
    heartbeat_interval_ms: Option<u64>,
    /// Each heartbeat's body, in order.
    heartbeat_bodies: Vec<serde_json::Value>,
    /// What `GET /v1/nodes/{id}` answers: the incarnation and storage id the
    /// node last registered with. 404 when unset.
    lookup: Option<(u64, String)>,
    /// The placement incarnation every answer carries, left out when unset.
    placement_incarnation: Option<u64>,
    /// The feed head an answer carries when the beat asks for it.
    assignment_seq: Option<u64>,
    /// When set, registrations carry this `registered_at_millis`, and a beat
    /// that sends it back from an incarnation in `ahead_of_record` is told
    /// to register again, as one from above a restored record is.
    registered_at_millis: Option<u64>,
    ahead_of_record: BTreeSet<u64>,
    /// The stream and cache fences every answer carries.
    stream_fences: Vec<serde_json::Value>,
    cache_fences: Vec<serde_json::Value>,
}

type Shared = Arc<Mutex<Calls>>;

/// The `registered_at_millis` the last heartbeat sent.
fn body_at(calls: &Calls) -> Option<u64> {
    calls.heartbeat_bodies.last()?["registered_at_millis"].as_u64()
}

fn stub_control_plane(state: Shared) -> axum::Router {
    axum::Router::new()
        .route(
            "/v1/nodes",
            post(
                |State(state): State<Shared>, Json(body): Json<serde_json::Value>| async move {
                    let (incarnation, fleet, interval, at) = {
                        let mut calls = state.lock().expect("lock");
                        calls.registrations.push(body);
                        (
                            calls.registrations.len() as u64 - 1,
                            calls.fleet_features.clone(),
                            calls.heartbeat_interval_ms.unwrap_or(20),
                            calls.registered_at_millis,
                        )
                    };
                    let mut status = json!({ "incarnation": incarnation, "lifecycle": "live" });
                    if let Some(at) = at {
                        status["registered_at_millis"] = at.into();
                    }
                    Json(json!({
                        "node": { "status": status },
                        "heartbeat_interval_ms": interval,
                        "expiry_timeout_ms": 60,
                        "fleet_features": fleet,
                    }))
                },
            ),
        )
        .route(
            "/v1/nodes/{node_id}",
            axum::routing::get(
                |State(state): State<Shared>, Path(id): Path<String>| async move {
                    let lookup = state.lock().expect("lock").lookup.clone();
                    match lookup {
                        Some((incarnation, storage_id)) => Ok(Json(json!({
                            "node": {
                                "node_id": id,
                                "status": {
                                    "incarnation": incarnation,
                                    "lifecycle": "down",
                                    "storage_id": storage_id,
                                },
                            },
                            "placement": { "eligible": false },
                        }))),
                        None => Err(axum::http::StatusCode::NOT_FOUND),
                    }
                },
            ),
        )
        .route(
            "/v1/nodes/{node_id}/heartbeat",
            post(
                |State(state): State<Shared>,
                 Path(_): Path<String>,
                 Json(body): Json<serde_json::Value>| async move {
                    let mut calls = state.lock().expect("lock");
                    if calls.fail_heartbeats > 0 {
                        calls.fail_heartbeats -= 1;
                        return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE);
                    }
                    let incarnation = body["incarnation"].as_u64().unwrap_or_default();
                    calls.heartbeats.push(incarnation);
                    calls.heartbeat_bodies.push(body);
                    let lifecycle = match calls.down_through_incarnation {
                        Some(down) if incarnation <= down => "down",
                        _ => "live",
                    };
                    let mut answer = json!({
                        "lifecycle": lifecycle,
                        "heartbeat_interval_ms": calls.heartbeat_interval_ms.unwrap_or(20),
                        "fleet_features": calls.fleet_features,
                    });
                    if let Some(told) = calls.placement_incarnation {
                        answer["placement_incarnation"] = told.into();
                    }
                    if !calls.stream_fences.is_empty() {
                        answer["stream_fences"] = calls.stream_fences.clone().into();
                    }
                    if !calls.cache_fences.is_empty() {
                        answer["cache_fences"] = calls.cache_fences.clone().into();
                    }
                    if calls.registered_at_millis.is_some()
                        && body_at(&calls) == calls.registered_at_millis
                        && calls.ahead_of_record.contains(&incarnation)
                    {
                        answer["register_again"] = true.into();
                    }
                    if let Some(seq) = calls.assignment_seq
                        && calls.heartbeat_bodies.last().expect("pushed")["want_assignment_seq"]
                            == true
                    {
                        answer["assignment_seq"] = seq.into();
                    }
                    Ok(Json(answer))
                },
            ),
        )
        .route(
            "/v1/nodes/{node_id}/drain",
            post(
                |State(state): State<Shared>, Path(id): Path<String>| async move {
                    state.lock().expect("lock").drained.push(id);
                    Json(json!({}))
                },
            ),
        )
        .route(
            "/v1/nodes/{node_id}/deregister",
            post(
                |State(state): State<Shared>, Path(id): Path<String>| async move {
                    state.lock().expect("lock").deregistered.push(id);
                    Json(json!({}))
                },
            ),
        )
        .with_state(state)
}

async fn serve(
    state: Shared,
) -> (
    String,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, handle) = spawn_axum_with_shutdown(listener, stub_control_plane(state));
    wait_for_listen(addr).await.expect("listen");
    (format!("http://{addr}"), stop, handle)
}

fn link(
    client: &reqwest::Client,
    base_url: &str,
) -> felix_replication::controlplane_link::HttpControlPlaneLink {
    felix_replication::controlplane_link::HttpControlPlaneLink::new(client.clone(), base_url)
}

fn config() -> MembershipConfig {
    MembershipConfig {
        node_id: "broker-a".to_string(),
        advertise_addr: "10.0.0.4:7000".to_string(),
        client_advertise_addr: None,
        kafka_advertise_addr: None,
        region: "us-west-2".to_string(),
        zone: None,
        internal: false,
        durable_storage: true,
        region_bridges: Vec::new(),
        features: Default::default(),
    }
}

#[tokio::test]
async fn registration_sends_the_identity_and_returns_the_incarnation() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");

    let registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    assert_eq!(registration.node_id, "broker-a");
    assert_eq!(registration.incarnation, 0);
    assert_eq!(registration.heartbeat_interval_ms, 20);

    let sent = calls.lock().expect("lock").registrations[0].clone();
    assert_eq!(sent["node_id"], "broker-a");
    assert_eq!(sent["advertise_addr"], "10.0.0.4:7000");
    assert_eq!(sent["region"], "us-west-2");
    // Observed status is the control plane's to set.
    assert!(sent.get("status").is_none());
    // Omitted, not null, so an older control plane sees the body it expects.
    assert!(sent.get("kafka_addr").is_none());
    assert!(sent.get("zone").is_none());

    let _ = stop.send(());
    let _ = handle.await;
}

#[tokio::test]
async fn registration_sends_the_kafka_address_when_the_listener_is_on() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let config = MembershipConfig {
        kafka_advertise_addr: Some("host.docker.internal:9092".to_string()),
        ..config()
    };

    register(
        &link(&client, &base_url),
        &config,
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");

    let sent = calls.lock().expect("lock").registrations[0].clone();
    assert_eq!(sent["kafka_addr"], "host.docker.internal:9092");

    let _ = stop.send(());
    let _ = handle.await;
}

#[tokio::test]
async fn registration_sends_the_zone_when_one_is_set() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let config = MembershipConfig {
        zone: Some("us-west-2b".to_string()),
        ..config()
    };

    register(
        &link(&client, &base_url),
        &config,
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");

    let sent = calls.lock().expect("lock").registrations[0].clone();
    assert_eq!(sent["zone"], "us-west-2b");

    let _ = stop.send(());
    let _ = handle.await;
}

/// The role rides the registration that creates the node, so placement never
/// sees an internal node without it.
#[tokio::test]
async fn registration_sends_the_internal_role_label() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let credential = crate::cluster::credential::NodeCredential::new("a-node-token");
    let internal = MembershipConfig {
        internal: true,
        ..config()
    };

    register(&link(&client, &base_url), &internal, &credential, None)
        .await
        .expect("register");
    register(&link(&client, &base_url), &config(), &credential, None)
        .await
        .expect("register");

    let sent = calls.lock().expect("lock").registrations.clone();
    assert_eq!(sent[0]["labels"]["felix.dev/node-role"], "internal");
    // Omitted for an ordinary node, so its body is the one it always sent.
    assert!(sent[1].get("labels").is_none());

    let _ = stop.send(());
    let _ = handle.await;
}

/// A broker without durable storage says so with a label.
#[tokio::test]
async fn a_diskless_broker_registers_its_label() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let credential = crate::cluster::credential::NodeCredential::new("a-node-token");
    let diskless = MembershipConfig {
        durable_storage: false,
        ..config()
    };

    register(&link(&client, &base_url), &diskless, &credential, None)
        .await
        .expect("register");
    let sent = calls.lock().expect("lock").registrations.clone();
    assert_eq!(sent[0]["labels"]["felix.dev/node-storage"], "none");

    let _ = stop.send(());
    let _ = handle.await;
}

#[tokio::test]
async fn registration_sends_the_storage_id_as_hex_when_one_is_set() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let credential = crate::cluster::credential::NodeCredential::new("a-node-token");

    let mut bytes = [0u8; 16];
    bytes[0] = 0xab;
    register(
        &link(&client, &base_url),
        &config(),
        &credential,
        Some(StorageId::from_bytes(bytes)),
    )
    .await
    .expect("register");
    register(&link(&client, &base_url), &config(), &credential, None)
        .await
        .expect("register");

    let sent = calls.lock().expect("lock").registrations.clone();
    assert_eq!(sent[0]["storage_id"], "ab000000000000000000000000000000");
    // Omitted, not null, so an older control plane sees the body it expects.
    assert!(sent[1].get("storage_id").is_none());

    let _ = stop.send(());
    let _ = handle.await;
}

/// A broker that cannot register is not a cluster member, so this must not be
/// swallowed into "carry on and hope".
#[tokio::test]
async fn a_rejected_registration_is_an_error() {
    let app = axum::Router::new().route(
        "/v1/nodes",
        post(|| async { (axum::http::StatusCode::CONFLICT, "address in use") }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.expect("listen");

    let client = build_test_client().expect("client");
    let err = register(
        &link(&client, &format!("http://{addr}")),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect_err("should fail");
    assert!(err.to_string().contains("rejected registration"), "{err}");

    let _ = stop.send(());
    let _ = handle.await;
}

/// Every heartbeat carries this process's incarnation, so one delayed past a
/// restart is rejected rather than counted for its successor.
#[tokio::test]
async fn heartbeats_carry_the_registered_incarnation() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");

    let mut registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    registration.incarnation = 7;

    let shutdown = CancellationToken::new();
    let failures = Arc::new(AtomicU64::new(0));
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::clone(&failures),
        Arc::new(crate::cluster::lease::LeaseState::new(
            std::time::Duration::from_secs(30),
        )),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));

    // Wait for a few beats rather than a fixed sleep.
    for _ in 0..200 {
        if calls.lock().expect("lock").heartbeats.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    beating.await.expect("heartbeat task");

    let sent = calls.lock().expect("lock").heartbeats.clone();
    assert!(
        sent.len() >= 2,
        "expected repeated heartbeats, got {sent:?}"
    );
    assert!(sent.iter().all(|i| *i == 7), "{sent:?}");
    assert_eq!(failures.load(Ordering::Acquire), 0);

    let _ = stop.send(());
    let _ = handle.await;
}

/// **The first beat goes out at startup, not an interval later.** The lease is
/// invalid until a beat is answered, so waiting an interval would have the
/// broker refuse every publish for that long.
#[tokio::test]
async fn the_first_heartbeat_does_not_wait_an_interval() {
    let calls: Shared = Arc::new(Mutex::new(Calls {
        heartbeat_interval_ms: Some(60_000),
        ..Calls::default()
    }));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let mut registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    registration.heartbeat_interval_ms = 60_000;

    let lease = Arc::new(crate::cluster::lease::LeaseState::new(
        std::time::Duration::from_secs(30),
    ));
    let shutdown = CancellationToken::new();
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::new(AtomicU64::new(0)),
        Arc::clone(&lease),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));

    for _ in 0..300 {
        if lease.is_valid_now() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let valid = lease.is_valid_now();
    shutdown.cancel();
    beating.await.expect("heartbeat task");
    assert!(valid, "the lease stayed invalid well before one interval");

    let _ = stop.send(());
    let _ = handle.await;
}

/// The heartbeat carries the open Raft root's storage id and synced root
/// sequence once the root opens, read fresh on every beat, and leaves the
/// field out before, so an older control plane reads the body it always did.
#[tokio::test]
async fn the_heartbeat_carries_the_root_sequence_once_the_root_opens() {
    let calls: Shared = Arc::new(Mutex::new(Calls {
        heartbeat_interval_ms: Some(300),
        ..Calls::default()
    }));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let mut registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    registration.heartbeat_interval_ms = 300;
    let root = registration.root.clone();

    let shutdown = CancellationToken::new();
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::new(AtomicU64::new(0)),
        Arc::new(crate::cluster::lease::LeaseState::new(
            std::time::Duration::from_secs(30),
        )),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));
    let beats = |n: usize| {
        let calls = Arc::clone(&calls);
        async move {
            for _ in 0..200 {
                if calls.lock().expect("lock").heartbeat_bodies.len() >= n {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            calls.lock().expect("lock").heartbeat_bodies.clone()
        }
    };
    let bodies = beats(1).await;
    assert!(bodies[0].get("root").is_none(), "{bodies:?}");

    let id = StorageId::from_bytes([0xcd; 16]);
    let sequence = Arc::new(AtomicU64::new(4));
    assert!(root.set({
        let sequence = Arc::clone(&sequence);
        move || (id, sequence.load(Ordering::Acquire))
    }));
    sequence.store(6, Ordering::Release);
    let bodies = beats(2).await;
    assert_eq!(
        bodies[1]["root"],
        json!({ "storage_id": id.to_hex(), "sequence": 6 }),
        "{bodies:?}"
    );

    shutdown.cancel();
    beating.await.expect("heartbeat task");
    let _ = stop.send(());
    let _ = handle.await;
}

/// A broker acknowledges the placement incarnation it is told on disk, and
/// only a later beat reports it: the control plane must never count an
/// acknowledgement a crash could take back. Before a Raft root is open
/// nothing is acknowledged or reported.
#[tokio::test]
async fn the_heartbeat_reports_a_placement_incarnation_only_once_it_is_on_disk() {
    let calls: Shared = Arc::new(Mutex::new(Calls {
        placement_incarnation: Some(3),
        ..Calls::default()
    }));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    let slot = registration.root.clone();
    let shutdown = CancellationToken::new();
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::new(AtomicU64::new(0)),
        Arc::new(crate::cluster::lease::LeaseState::new(
            std::time::Duration::from_secs(30),
        )),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));
    let reported = |want: u64| {
        let calls = Arc::clone(&calls);
        async move {
            for _ in 0..400 {
                if calls
                    .lock()
                    .expect("lock")
                    .heartbeat_bodies
                    .iter()
                    .any(|body| body["placement_incarnation"] == want)
                {
                    return calls.lock().expect("lock").heartbeat_bodies.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("never reported {want}");
        }
    };
    for _ in 0..400 {
        if calls.lock().expect("lock").heartbeat_bodies.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let before = calls.lock().expect("lock").heartbeat_bodies.clone();
    assert!(
        before
            .iter()
            .all(|body| body.get("placement_incarnation").is_none()),
        "{before:?}"
    );

    let root = tempfile::tempdir().expect("tempdir");
    assert!(slot.set_placement_root(root.path().to_path_buf(), 0));
    let bodies = reported(3).await;
    let first = bodies
        .iter()
        .position(|body| body["placement_incarnation"] == 3)
        .expect("reported");
    // The beat that heard 3 reported what was on disk then.
    assert!(
        bodies[before.len()..first]
            .iter()
            .any(|body| body["placement_incarnation"] == 0),
        "{bodies:?}"
    );
    assert_eq!(
        felix_storage::raft_copy::acked_placement_incarnation(root.path()).expect("read"),
        3
    );

    // A control plane told less, as a lagging follower answers, lowers nothing.
    calls.lock().expect("lock").placement_incarnation = Some(1);
    let len = calls.lock().expect("lock").heartbeat_bodies.len();
    for _ in 0..400 {
        if calls.lock().expect("lock").heartbeat_bodies.len() >= len + 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let after = calls.lock().expect("lock").heartbeat_bodies.clone();
    assert!(
        after[len..]
            .iter()
            .all(|body| body["placement_incarnation"] == 3),
        "{after:?}"
    );
    assert_eq!(
        felix_storage::raft_copy::acked_placement_incarnation(root.path()).expect("read"),
        3
    );

    shutdown.cancel();
    beating.await.expect("heartbeat task");
    let _ = stop.send(());
    let _ = handle.await;
}

/// While a led Raft shard waits for the feed's head, every beat asks for
/// it, and the head and placement incarnation an answer brings reach the
/// lease. Once nothing waits, beats stop asking.
#[tokio::test]
async fn the_heartbeat_asks_for_the_head_while_a_led_shard_wants_it() {
    let calls: Shared = Arc::new(Mutex::new(Calls {
        placement_incarnation: Some(2),
        assignment_seq: Some(17),
        ..Calls::default()
    }));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    let lease = Arc::new(crate::cluster::lease::LeaseState::new(
        std::time::Duration::from_secs(30),
    ));
    lease.want_head(true);
    let shutdown = CancellationToken::new();
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::new(AtomicU64::new(0)),
        Arc::clone(&lease),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));
    let beats = || calls.lock().expect("lock").heartbeat_bodies.clone();
    for _ in 0..400 {
        if lease.head().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(lease.head().map(|head| head.seq), Some(17), "{:?}", beats());
    assert_eq!(lease.placement(), 2);
    assert_eq!(beats()[0]["want_assignment_seq"], true);

    lease.want_head(false);
    let len = beats().len();
    for _ in 0..400 {
        if beats().len() >= len + 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let after = beats();
    assert!(
        after[len + 1..]
            .iter()
            .all(|body| body.get("want_assignment_seq").is_none()),
        "{after:?}"
    );

    shutdown.cancel();
    beating.await.expect("heartbeat task");
    let _ = stop.send(());
    let _ = handle.await;
}

/// The control plane being briefly unreachable must not stop a broker that is
/// otherwise serving. The failure has to be visible, not fatal.
#[tokio::test]
async fn heartbeat_failures_are_counted_and_then_recovered_from() {
    let calls: Shared = Arc::new(Mutex::new(Calls {
        fail_heartbeats: 3,
        ..Calls::default()
    }));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");

    let registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    let shutdown = CancellationToken::new();
    let failures = Arc::new(AtomicU64::new(0));
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::clone(&failures),
        Arc::new(crate::cluster::lease::LeaseState::new(
            std::time::Duration::from_secs(30),
        )),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));

    for _ in 0..400 {
        if !calls.lock().expect("lock").heartbeats.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    beating.await.expect("heartbeat task");

    assert!(
        !calls.lock().expect("lock").heartbeats.is_empty(),
        "the loop should recover once the control plane does",
    );
    // Reset on success, so the counter reads "currently failing", not "ever failed".
    assert_eq!(failures.load(Ordering::Acquire), 0);

    let _ = stop.send(());
    let _ = handle.await;
}

#[tokio::test]
async fn draining_and_deregistering_hit_the_right_endpoints() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");

    drain(&link(&client, &base_url), "broker-a", "test-token")
        .await
        .expect("drain");
    deregister(&link(&client, &base_url), "broker-a", "test-token")
        .await
        .expect("deregister");

    {
        let calls = calls.lock().expect("lock");
        assert_eq!(calls.drained, vec!["broker-a".to_string()]);
        assert_eq!(calls.deregistered, vec!["broker-a".to_string()]);
    }

    let _ = stop.send(());
    let _ = handle.await;
}

#[test]
fn backoff_grows_and_then_stops_growing() {
    let interval = Duration::from_millis(100);
    assert_eq!(backoff(interval, 1), interval);
    assert_eq!(backoff(interval, 2), interval * 2);
    assert_eq!(backoff(interval, 3), interval * 4);
    // Capped, so a long outage does not turn into an hours-long retry gap.
    assert_eq!(backoff(interval, 60), MAX_RETRY_BACKOFF);
    assert_eq!(backoff(Duration::from_secs(120), 1), MAX_RETRY_BACKOFF);
}

/// Jitter only ever delays, and only within the documented fraction: a
/// heartbeat pulled earlier would tighten the cadence the control plane sized
/// its expiry window against.
#[test]
fn jitter_delays_within_its_bound() {
    let delay = Duration::from_millis(1000);
    for _ in 0..50 {
        let jittered = jittered(delay);
        assert!(
            jittered >= delay,
            "{jittered:?} moved earlier than {delay:?}"
        );
        assert!(
            jittered <= delay.mul_f64(1.0 + JITTER_FRACTION),
            "{jittered:?} exceeded the jitter bound",
        );
    }
}

/// The acceptance criterion: a refusal and an outage must be tellable apart. A
/// misconfigured broker retrying forever looks exactly like a flaky network if
/// both increment one counter.
#[tokio::test]
async fn a_refusal_and_an_outage_are_different_kinds() {
    // 409 from a live control plane: the server answered and said no.
    let app = axum::Router::new().route(
        "/v1/nodes",
        post(|| async { (axum::http::StatusCode::CONFLICT, "address in use") }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.expect("listen");

    let client = build_test_client().expect("client");
    let refused = register(
        &link(&client, &format!("http://{addr}")),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect_err("should be refused");
    assert_eq!(
        refused.kind(),
        crate::cluster::membership::metrics::KIND_REJECTED
    );

    let _ = stop.send(());
    let _ = handle.await;

    // Nothing listening: no answer at all.
    let outage = register(
        &link(&client, &format!("http://{addr}")),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect_err("should be unavailable");
    assert_eq!(
        outage.kind(),
        crate::cluster::membership::metrics::KIND_UNAVAILABLE
    );
}

/// A 5xx is the control plane failing, not refusing, so it is retryable like an
/// outage rather than terminal like a rejection.
#[tokio::test]
async fn a_server_error_counts_as_an_outage_not_a_refusal() {
    let app = axum::Router::new().route(
        "/v1/nodes",
        post(|| async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.expect("listen");

    let client = build_test_client().expect("client");
    let err = register(
        &link(&client, &format!("http://{addr}")),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect_err("should fail");
    assert_eq!(
        err.kind(),
        crate::cluster::membership::metrics::KIND_UNAVAILABLE
    );
    assert!(
        matches!(err, MembershipError::Unavailable(_)),
        "a 5xx must stay retryable",
    );

    let _ = stop.send(());
    let _ = handle.await;
}

/// A control plane that answers down at once must not be re-registered with
/// at round-trip speed: re-registrations stay about one interval apart.
#[tokio::test]
async fn a_control_plane_answering_down_is_not_hammered() {
    let calls: Shared = Arc::new(Mutex::new(Calls {
        down_through_incarnation: Some(u64::MAX),
        heartbeat_interval_ms: Some(300),
        ..Calls::default()
    }));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let serving = CancellationToken::new();
    serving.cancel();
    let shutdown = CancellationToken::new();
    let data = tempfile::tempdir().expect("tempdir");

    let task = spawn(
        link(&client, &base_url),
        config(),
        crate::cluster::credential::NodeCredential::new("a-node-token"),
        serving,
        shutdown.clone(),
        Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            30,
        ))),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
        tokio::sync::watch::channel(None).0,
        None,
        Some(data.path().to_path_buf()),
        None,
        Default::default(),
    );
    tokio::time::sleep(Duration::from_millis(1500)).await;
    shutdown.cancel();
    task.handle.await.expect("membership task");

    let registrations = calls.lock().expect("lock").registrations.len();
    assert!(
        registrations <= 7,
        "re-registered {registrations} times in 1.5 s with a 300 ms interval",
    );

    let _ = stop.send(());
    let _ = handle.await;
}

/// The sweep marks a node down once it has been silent a full window, and a
/// heartbeat never revives it. The broker has to register again, or it keeps
/// running with no lease and no shards for the rest of its life.
#[tokio::test]
async fn a_broker_marked_down_registers_again_and_resumes_heartbeating() {
    let calls: Shared = Arc::new(Mutex::new(Calls {
        down_through_incarnation: Some(0),
        ..Calls::default()
    }));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let serving = CancellationToken::new();
    serving.cancel();
    let shutdown = CancellationToken::new();
    let lease = Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
        30,
    )));
    let data = tempfile::tempdir().expect("tempdir");

    let task = spawn(
        link(&client, &base_url),
        config(),
        crate::cluster::credential::NodeCredential::new("a-node-token"),
        serving,
        shutdown.clone(),
        Arc::clone(&lease),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
        tokio::sync::watch::channel(None).0,
        None,
        Some(data.path().to_path_buf()),
        None,
        Default::default(),
    );

    for _ in 0..300 {
        if calls.lock().expect("lock").heartbeats.contains(&1) && lease.is_valid_now() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    task.handle.await.expect("membership task");

    {
        let calls = calls.lock().expect("lock");
        assert_eq!(
            calls.registrations.len(),
            2,
            "expected exactly one registration after being marked down",
        );
        assert!(
            calls.heartbeats.contains(&1),
            "heartbeats should carry the new incarnation: {:?}",
            calls.heartbeats,
        );
    }
    assert!(
        lease.is_valid_now(),
        "the new registration renews the lease"
    );
    assert!(!task.fatal.is_cancelled());
    assert_eq!(
        felix_storage::run_state::read_registration(data.path()).expect("read"),
        felix_storage::run_state::Recorded::At(1),
        "each registration is recorded in the data directory",
    );

    let _ = stop.send(());
    let _ = handle.await;
}

/// A control plane restored from a backup older than this broker's last
/// registration holds a lower incarnation, and asks the broker to register
/// again. It does, and keeps its lease the whole time: the answer that asked
/// renewed it, and a registration never surrenders it.
#[tokio::test]
async fn a_broker_ahead_of_a_restored_record_registers_again_holding_its_lease() {
    let calls: Shared = Arc::new(Mutex::new(Calls {
        registered_at_millis: Some(1_700_000_000_000),
        ahead_of_record: BTreeSet::from([0]),
        ..Calls::default()
    }));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let serving = CancellationToken::new();
    serving.cancel();
    let shutdown = CancellationToken::new();
    let lease = Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
        30,
    )));
    let data = tempfile::tempdir().expect("tempdir");

    let task = spawn(
        link(&client, &base_url),
        config(),
        crate::cluster::credential::NodeCredential::new("a-node-token"),
        serving,
        shutdown.clone(),
        Arc::clone(&lease),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
        tokio::sync::watch::channel(None).0,
        None,
        Some(data.path().to_path_buf()),
        None,
        Default::default(),
    );

    // Valid from the first answer on, and never invalid after it.
    let mut held_since_first = false;
    for _ in 0..500 {
        let valid = lease.is_valid_now();
        assert!(
            !held_since_first || valid,
            "the lease lapsed during the re-registration",
        );
        held_since_first |= valid;
        let beats_at_new = calls
            .lock()
            .expect("lock")
            .heartbeats
            .iter()
            .filter(|at| **at == 1)
            .count();
        if beats_at_new >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    shutdown.cancel();
    task.handle.await.expect("membership task");

    {
        let calls = calls.lock().expect("lock");
        assert_eq!(
            calls.registrations.len(),
            2,
            "expected one registration after being asked: {:?}",
            calls.heartbeats,
        );
        assert!(
            calls.heartbeats.iter().filter(|at| **at == 1).count() >= 3,
            "heartbeats should carry the new incarnation: {:?}",
            calls.heartbeats,
        );
        assert!(
            calls
                .heartbeat_bodies
                .iter()
                .all(|body| body["registered_at_millis"] == 1_700_000_000_000u64),
            "every beat offers the field",
        );
    }
    assert!(lease.is_valid_now(), "the lease is still held");
    assert!(!task.fatal.is_cancelled());
    assert_eq!(
        felix_storage::run_state::read_registration(data.path()).expect("read"),
        felix_storage::run_state::Recorded::At(1),
    );

    let _ = stop.send(());
    let _ = handle.await;
}

/// A control plane that gave no registration time hears no
/// `registered_at_millis`, so the beat is the body it always was.
#[tokio::test]
async fn a_beat_offers_register_again_only_with_a_registration_time() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let serving = CancellationToken::new();
    serving.cancel();
    let shutdown = CancellationToken::new();
    let task = spawn(
        link(&client, &base_url),
        config(),
        crate::cluster::credential::NodeCredential::new("a-node-token"),
        serving,
        shutdown.clone(),
        Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            30,
        ))),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
        tokio::sync::watch::channel(None).0,
        None,
        None,
        None,
        Default::default(),
    );
    for _ in 0..300 {
        if !calls.lock().expect("lock").heartbeats.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    task.handle.await.expect("membership task");
    let first = calls.lock().expect("lock").heartbeat_bodies[0].clone();
    assert_eq!(first, json!({ "incarnation": 0 }));

    let _ = stop.send(());
    let _ = handle.await;
}

/// A control plane that accepts the heartbeat and never answers must not hold
/// the loop: the lease runs out while it waits, and no retry is ever sent.
#[tokio::test]
async fn a_stalled_heartbeat_is_abandoned_within_the_lease() {
    let app = axum::Router::new().route(
        "/v1/nodes/{node_id}/heartbeat",
        post(|| async {
            std::future::pending::<()>().await;
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.expect("listen");

    // The broker's own client: its default deadline is seconds, so a bound
    // seen here can only come from the lease.
    let client = crate::cluster::controlplane_client::build().expect("client");
    let registration = Registration {
        registered_at_millis: None,
        node_id: "broker-a".to_string(),
        token: crate::cluster::credential::NodeCredential::new("a-node-token"),
        incarnation: 0,
        heartbeat_interval_ms: 20,
        fleet_features: Default::default(),
        root: Default::default(),
    };
    let shutdown = CancellationToken::new();
    let failures = Arc::new(AtomicU64::new(0));
    // Usable for 300 ms, so each attempt gets 75 ms.
    let lease = Arc::new(crate::cluster::lease::LeaseState::new(
        Duration::from_millis(400),
    ));
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &format!("http://{addr}")),
        registration,
        shutdown.clone(),
        Arc::clone(&failures),
        lease,
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));

    let started = std::time::Instant::now();
    while failures.load(Ordering::Acquire) < 3 && started.elapsed() < Duration::from_secs(4) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    assert_eq!(
        beating.await.expect("heartbeat task"),
        HeartbeatEnd::Shutdown
    );
    assert!(
        failures.load(Ordering::Acquire) >= 3,
        "a stalled heartbeat should time out and be retried; waited {:?}",
        started.elapsed(),
    );

    // The handler never returns, so graceful shutdown would wait on it.
    drop(stop);
    handle.abort();
}

/// The default cadence is a 5 s interval against an 11.25 s lease. Uncapped,
/// the backoff reaches 30 s, which outlives the whole expiry window: a control
/// plane back after a short outage would expire the broker before its next
/// retry.
#[test]
fn retries_stay_under_a_quarter_of_the_lease() {
    let usable = Duration::from_millis(11_250);
    let interval = Duration::from_secs(5);
    for failures in 1..20 {
        let delay = backoff(interval, failures).min(retry_cap(usable));
        let worst = delay.mul_f64(1.0 + JITTER_FRACTION);
        assert!(
            worst < usable / 4,
            "retry {failures} may wait {worst:?}, lease is {usable:?}",
        );
    }
    // A long lease is still bounded by the absolute ceiling.
    assert_eq!(retry_cap(Duration::from_secs(3_600)), MAX_RETRY_BACKOFF);
    // And a degenerate one does not spin.
    assert!(retry_cap(Duration::ZERO) > Duration::ZERO);
}

/// A build that implements no fleet features registers the body it always
/// did; one that does sends them.
#[tokio::test]
async fn registration_reports_features_only_when_there_are_some() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let credential = crate::cluster::credential::NodeCredential::new("a-node-token");

    register(&link(&client, &base_url), &config(), &credential, None)
        .await
        .expect("register");
    let with_features = MembershipConfig {
        features: ["jump".to_string()].into(),
        ..config()
    };
    register(&link(&client, &base_url), &with_features, &credential, None)
        .await
        .expect("register");

    let sent = calls.lock().expect("lock").registrations.clone();
    assert!(sent[0].get("features").is_none(), "{}", sent[0]);
    assert_eq!(sent[1]["features"], json!(["jump"]));

    let _ = stop.send(());
    let _ = handle.await;
}

/// The heartbeat is what opens the gate once an operator finalizes, and a
/// later answer without the feature does not close it again.
#[tokio::test]
async fn heartbeats_open_the_fleet_gate_and_never_close_it() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let jump = felix_common::fleet::FleetFeature::new("jump");
    let fleet = Arc::new(felix_common::fleet::FleetGate::new(["jump"]));

    let registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    let shutdown = CancellationToken::new();
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::new(AtomicU64::new(0)),
        Arc::new(crate::cluster::lease::LeaseState::new(
            std::time::Duration::from_secs(30),
        )),
        Arc::clone(&fleet),
    ));

    let beats = || calls.lock().expect("lock").heartbeats.len();
    let wait_for_beats = |n: usize| async move {
        for _ in 0..500 {
            if beats() >= n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no heartbeats");
    };
    wait_for_beats(2).await;
    assert!(!fleet.supports(jump), "enabled before a finalize");

    calls.lock().expect("lock").fleet_features = vec!["jump".to_string()];
    let seen = beats();
    wait_for_beats(seen + 2).await;
    assert!(fleet.supports(jump));

    // A lagging control-plane instance answers with less.
    calls.lock().expect("lock").fleet_features.clear();
    let seen = beats();
    wait_for_beats(seen + 2).await;
    assert!(fleet.supports(jump), "a stale answer withdrew the feature");

    shutdown.cancel();
    beating.await.expect("heartbeat task");
    let _ = stop.send(());
    let _ = handle.await;
}

/// A control plane that answers `GET /v1/nodes/{id}` with `status` until
/// `failures` run out, then with the node at `incarnation` (404 when `None`),
/// registered under [`LOOKUP_STORAGE_ID`].
async fn serve_lookup(
    failures: usize,
    status: axum::http::StatusCode,
    incarnation: Option<u64>,
) -> (
    String,
    Arc<Mutex<usize>>,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let asked = Arc::new(Mutex::new(0usize));
    let app = axum::Router::new()
        .route(
            "/v1/nodes/{node_id}",
            axum::routing::get(
                move |State(asked): State<Arc<Mutex<usize>>>, Path(id): Path<String>| async move {
                    let mut asked = asked.lock().expect("lock");
                    *asked += 1;
                    if *asked <= failures {
                        return Err(status);
                    }
                    match incarnation {
                        Some(incarnation) if id == "broker-a" => Ok(Json(json!({
                            "node": {
                                "node_id": id,
                                "status": {
                                    "incarnation": incarnation,
                                    "lifecycle": "live",
                                    "storage_id": LOOKUP_STORAGE_ID,
                                },
                            },
                            "placement": { "eligible": true },
                            "root_sequence": { "storage_id": LOOKUP_STORAGE_ID, "sequence": 9 },
                        }))),
                        _ => Err(axum::http::StatusCode::NOT_FOUND),
                    }
                },
            ),
        )
        .with_state(Arc::clone(&asked));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.expect("listen");
    (format!("http://{addr}"), asked, stop, handle)
}

const LOOKUP_STORAGE_ID: &str = "0123456789abcdef0123456789abcdef";

/// The root sequence [`serve_lookup`] holds for the node.
fn lookup_root() -> Option<(StorageId, u64)> {
    Some((StorageId::from_hex(LOOKUP_STORAGE_ID).expect("hex"), 9))
}

/// The startup check reads the node's current incarnation and the storage id
/// it registered with, and a node the control plane has never registered is
/// no evidence either way.
#[tokio::test]
async fn the_lookup_reads_the_registration() {
    let ok = axum::http::StatusCode::OK;
    let (base_url, _, stop, handle) = serve_lookup(0, ok, Some(7)).await;
    let client = build_test_client().expect("client");
    let credential = crate::cluster::credential::NodeCredential::new("a-node-token");
    assert_eq!(
        registered(&link(&client, &base_url), "broker-a", &credential)
            .await
            .expect("lookup"),
        Some(Registered {
            registered_at_millis: None,
            root_sequence: lookup_root(),
            incarnation: 7,
            storage_id: Some(LOOKUP_STORAGE_ID.to_string()),
        })
    );
    assert_eq!(
        registered(&link(&client, &base_url), "broker-z", &credential)
            .await
            .expect("lookup"),
        None
    );
    let _ = stop.send(());
    let _ = handle.await;
}

/// **An unreachable control plane holds startup (#1334).** The broker keeps
/// asking rather than starting without an answer, since starting would
/// announce an id the answer might have rotated. A credential not yet
/// accepted is waited out the same way.
#[tokio::test]
async fn the_startup_lookup_waits_for_an_answer() {
    for status in [
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        axum::http::StatusCode::UNAUTHORIZED,
    ] {
        let (base_url, asked, stop, handle) = serve_lookup(2, status, Some(3)).await;
        let client = build_test_client().expect("client");
        let credential = crate::cluster::credential::NodeCredential::new("a-node-token");
        let answer = tokio::time::timeout(
            Duration::from_secs(20),
            await_registered(&link(&client, &base_url), "broker-a", &credential),
        )
        .await
        .expect("answered once the control plane did")
        .expect("lookup");
        assert_eq!(answer.map(|r| r.incarnation), Some(3), "{status}");
        assert_eq!(*asked.lock().expect("lock"), 3, "{status}");
        let _ = stop.send(());
        let _ = handle.await;
    }

    // Nothing listening at all: still waiting when the test gives up. The
    // port stays bound, never listening, so no other test can take it and
    // answer.
    let held = tokio::net::TcpSocket::new_v4().expect("socket");
    held.bind("127.0.0.1:0".parse().expect("addr"))
        .expect("bind");
    let addr = held.local_addr().expect("addr");
    let client = build_test_client().expect("client");
    let credential = crate::cluster::credential::NodeCredential::new("a-node-token");
    let waiting = tokio::time::timeout(
        Duration::from_millis(1500),
        await_registered(
            &link(&client, &format!("http://{addr}")),
            "broker-a",
            &credential,
        ),
    )
    .await;
    assert!(waiting.is_err(), "returned without an answer: {waiting:?}");
    drop(held);
}

/// A refusal does not change by asking again, so the start fails with it.
#[tokio::test]
async fn a_refused_startup_lookup_fails_the_start() {
    let (base_url, _, stop, handle) =
        serve_lookup(usize::MAX, axum::http::StatusCode::FORBIDDEN, Some(3)).await;
    let client = build_test_client().expect("client");
    let credential = crate::cluster::credential::NodeCredential::new("a-node-token");
    let refused = tokio::time::timeout(
        Duration::from_secs(5),
        await_registered(&link(&client, &base_url), "broker-a", &credential),
    )
    .await
    .expect("a refusal is final");
    assert!(refused.is_err());
    let _ = stop.send(());
    let _ = handle.await;
}

/// Spawn membership for a data directory and wait until it either heartbeats
/// or gives up on joining.
async fn join_with(calls: &Shared, data: &std::path::Path) -> MembershipTask {
    let (base_url, stop, handle) = serve(Arc::clone(calls)).await;
    let serving = CancellationToken::new();
    serving.cancel();
    let shutdown = CancellationToken::new();
    let task = spawn(
        link(&build_test_client().expect("client"), &base_url),
        config(),
        crate::cluster::credential::NodeCredential::new("a-node-token"),
        serving,
        shutdown.clone(),
        Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            30,
        ))),
        Arc::new(felix_common::fleet::FleetGate::for_this_build()),
        tokio::sync::watch::channel(None).0,
        None,
        Some(data.to_path_buf()),
        None,
        Default::default(),
    );
    for _ in 0..300 {
        if task.fatal.is_cancelled() || !calls.lock().expect("lock").heartbeats.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    let _ = stop.send(());
    let _ = handle.await;
    task
}

/// **A directory that took a head trim does not join a fleet without
/// `head_trim`.** An older leader promoted over its logs could not read them.
/// The broker leaves and stops instead of serving.
#[tokio::test]
async fn a_trimmed_directory_refuses_a_fleet_without_head_trim() {
    let data = tempfile::tempdir().expect("tempdir");
    felix_storage::run_state::record_head_trimmed(data.path()).expect("mark");
    felix_storage::controlplane_view::record(data.path(), b"{}").expect("a view");
    let calls: Shared = Arc::default();

    let task = join_with(&calls, data.path()).await;
    assert!(task.fatal.is_cancelled(), "the broker stops");
    assert!(
        felix_storage::controlplane_view::read(data.path()).is_none(),
        "a refused broker keeps no view to start from"
    );
    let calls = calls.lock().expect("lock");
    assert!(calls.heartbeats.is_empty(), "never heartbeats as a member");
    assert_eq!(calls.deregistered, vec!["broker-a".to_string()]);
    assert_eq!(
        felix_storage::run_state::read_registration(data.path()).expect("read"),
        felix_storage::run_state::Recorded::Unrecorded,
    );
}

/// The same directory joins once the fleet has finalized `head_trim`, and a
/// directory that never trimmed joins either way.
#[tokio::test]
async fn a_trimmed_directory_joins_a_fleet_with_head_trim() {
    let data = tempfile::tempdir().expect("tempdir");
    felix_storage::run_state::record_head_trimmed(data.path()).expect("mark");
    let calls: Shared = Arc::new(Mutex::new(Calls {
        fleet_features: vec![felix_common::fleet::HEAD_TRIM.name().to_string()],
        ..Calls::default()
    }));
    let task = join_with(&calls, data.path()).await;
    assert!(!task.fatal.is_cancelled());
    assert!(!calls.lock().expect("lock").heartbeats.is_empty());

    let untrimmed = tempfile::tempdir().expect("tempdir");
    let calls: Shared = Arc::default();
    let task = join_with(&calls, untrimmed.path()).await;
    assert!(!task.fatal.is_cancelled());
    assert!(!calls.lock().expect("lock").heartbeats.is_empty());
}

/// Only a deregistration that never reached the control plane leaves the
/// node's control-plane view in place, so this must not read an answer, even
/// an error, as "never sent".
#[tokio::test]
async fn a_deregistration_counts_as_sent_unless_nothing_answered() {
    let client = build_test_client().expect("client");
    // A port nothing listens on.
    let closed = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.local_addr().expect("addr")
    };
    assert!(
        !shutdown_membership(&link(&client, &format!("http://{closed}")), "node-a", "t").await,
        "refused at connect, yet counted as sent",
    );

    let app = axum::Router::new().route(
        "/v1/nodes/{node_id}/{action}",
        post(|| async { axum::http::StatusCode::SERVICE_UNAVAILABLE }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.expect("listen");
    assert!(
        shutdown_membership(&link(&client, &format!("http://{addr}")), "node-a", "t").await,
        "a 503 may follow a deregistration the control plane applied",
    );
    let _ = stop.send(());
    let _ = handle.await;
}

/// **A start from the view needs the control plane down, not refusing.** A
/// 5xx or no answer at all is down; a 401 or another 4xx is a control plane
/// that is up and has not accepted this node, which a start from the view
/// must not paper over.
#[tokio::test]
async fn the_bounded_lookup_tells_down_from_refusing() {
    let client = build_test_client().expect("client");
    let credential = crate::cluster::credential::NodeCredential::new("a-node-token");
    let wait = Duration::from_millis(400);
    for (status, expected) in [
        (axum::http::StatusCode::SERVICE_UNAVAILABLE, Bounded::Down),
        (axum::http::StatusCode::INTERNAL_SERVER_ERROR, Bounded::Down),
        (axum::http::StatusCode::UNAUTHORIZED, Bounded::Refusing),
        (axum::http::StatusCode::FORBIDDEN, Bounded::Refusing),
    ] {
        let (base_url, _, stop, handle) = serve_lookup(usize::MAX, status, Some(3)).await;
        let bounded = tokio::time::timeout(
            Duration::from_secs(10),
            registered_within(&link(&client, &base_url), "broker-a", &credential, wait),
        )
        .await
        .expect("the wait is bounded");
        assert_eq!(bounded, expected, "{status}");
        let _ = stop.send(());
        let _ = handle.await;
    }

    // Nothing listening is down.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    let bounded = tokio::time::timeout(
        Duration::from_secs(10),
        registered_within(
            &link(&client, &format!("http://{addr}")),
            "broker-a",
            &credential,
            wait,
        ),
    )
    .await
    .expect("the wait is bounded");
    assert_eq!(bounded, Bounded::Down);

    // An answer within the wait, after an outage, is taken.
    let (base_url, _, stop, handle) =
        serve_lookup(1, axum::http::StatusCode::SERVICE_UNAVAILABLE, Some(3)).await;
    let bounded = registered_within(
        &link(&client, &base_url),
        "broker-a",
        &credential,
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        bounded,
        Bounded::Answered(Some(Registered {
            registered_at_millis: None,
            root_sequence: lookup_root(),
            incarnation: 3,
            storage_id: Some(LOOKUP_STORAGE_ID.to_string()),
        }))
    );
    let _ = stop.send(());
    let _ = handle.await;
}

const DIRECTORY_ID: [u8; 16] = [0xab; 16];

/// A data directory under `root` that recorded registration `recorded`
/// under [`DIRECTORY_ID`].
fn directory(root: &std::path::Path, recorded: u64) -> StorageId {
    let (id, _) =
        felix_storage::storage_identity::load_or_create(root, || DIRECTORY_ID).expect("id");
    felix_storage::run_state::record_registration(root, recorded).expect("record");
    id
}

/// **The deferred restore check (#1334).** A control plane that registered
/// the node at an incarnation the directory never recorded finds a restored
/// copy: the directory is marked replaced and gets a new storage id, as a
/// start that asked first would have done.
#[test]
fn a_directory_behind_the_control_plane_is_a_restore() {
    let dir = tempfile::tempdir().expect("dir");
    let id = directory(dir.path(), 2);
    let registered = Registered {
        registered_at_millis: None,
        root_sequence: None,
        incarnation: 5,
        storage_id: Some(id.to_hex()),
    };
    let judged = judge_directory(dir.path(), id, Some(&registered), None).expect("judge");
    let Directory::Restored { rotated } = judged else {
        panic!("not a restore: {judged:?}");
    };
    assert_ne!(rotated, id);
    assert_eq!(
        felix_storage::storage_identity::load(dir.path()).expect("load"),
        Some(rotated)
    );
    // Only a view from a registration of the new id may start it again.
    assert_eq!(
        felix_storage::run_state::read_replaced(dir.path()).expect("marker"),
        Some(felix_storage::run_state::ReplacedMark::Under {
            storage_id: rotated.to_hex(),
            after: 5,
        })
    );
}

#[test]
fn a_directory_the_control_plane_registered_is_current() {
    let dir = tempfile::tempdir().expect("dir");
    let id = directory(dir.path(), 5);
    let registered = Registered {
        registered_at_millis: None,
        root_sequence: None,
        incarnation: 5,
        storage_id: Some(id.to_hex()),
    };
    assert_eq!(
        judge_directory(dir.path(), id, Some(&registered), None).expect("judge"),
        Directory::Current
    );
    assert_eq!(
        felix_storage::storage_identity::load(dir.path()).expect("load"),
        Some(id)
    );
    assert!(!felix_storage::run_state::replaced(dir.path()).expect("marker"));
}

#[test]
fn a_node_registered_under_another_id_is_replaced() {
    let dir = tempfile::tempdir().expect("dir");
    let id = directory(dir.path(), 5);
    let registered = Registered {
        registered_at_millis: None,
        root_sequence: None,
        incarnation: 5,
        storage_id: Some(LOOKUP_STORAGE_ID.to_string()),
    };
    assert_eq!(
        judge_directory(dir.path(), id, Some(&registered), None).expect("judge"),
        Directory::Replaced
    );
    assert_eq!(
        felix_storage::run_state::read_replaced(dir.path()).expect("marker"),
        Some(felix_storage::run_state::ReplacedMark::Under {
            storage_id: id.to_hex(),
            after: 5,
        })
    );
}

/// **Marking the directory replaced goes through the view file the writer
/// shares**, so the writer cannot record the view after it.
#[tokio::test]
async fn a_replacement_judged_through_the_view_file_stops_its_writer() {
    let dir = tempfile::tempdir().expect("dir");
    let id = directory(dir.path(), 5);
    let view = ViewFile::new(dir.path().to_path_buf());
    let registered = Registered {
        registered_at_millis: None,
        root_sequence: None,
        incarnation: 5,
        storage_id: Some(LOOKUP_STORAGE_ID.to_string()),
    };
    assert_eq!(
        judge_directory(dir.path(), id, Some(&registered), Some(&view)).expect("judge"),
        Directory::Replaced
    );
    let mut writer = crate::cluster::controlplane_view::Writer::new(view);
    writer
        .write(Some(crate::cluster::controlplane_view::View {
            node_id: "broker-a".to_owned(),
            storage_id: id.to_hex(),
            incarnation: 9,
            fleet: Vec::new(),
            routes: Vec::new(),
            nodes: Vec::new(),
            catalog: Default::default(),
        }))
        .await;
    assert!(felix_storage::controlplane_view::read(dir.path()).is_none());
}

/// Spawn membership as a start from the view does, with the restore check
/// deferred, and wait until it registers or gives up.
async fn join_from_view(
    calls: &Shared,
    data: &std::path::Path,
    id: StorageId,
) -> (
    MembershipTask,
    CancellationToken,
    ViewFile,
    Arc<Mutex<Vec<Option<Registered>>>>,
) {
    let (base_url, stop, handle) = serve(Arc::clone(calls)).await;
    let view = ViewFile::new(data.to_path_buf());
    let serving = CancellationToken::new();
    serving.cancel();
    let shutdown = CancellationToken::new();
    let checked = CancellationToken::new();
    let passed = Arc::new(Mutex::new(Vec::new()));
    let check = DeferredCheck {
        checked: checked.clone(),
        passed: Box::new({
            let passed = Arc::clone(&passed);
            move |registered| passed.lock().expect("lock").push(registered.cloned())
        }),
    };
    let task = spawn_with(
        link(&build_test_client().expect("client"), &base_url),
        config(),
        crate::cluster::credential::NodeCredential::new("a-node-token"),
        serving,
        shutdown.clone(),
        Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            30,
        ))),
        Arc::new(felix_common::fleet::FleetGate::for_this_build()),
        tokio::sync::watch::channel(None).0,
        Some(id),
        Some(data.to_path_buf()),
        Some(view.clone()),
        Some(check),
        Default::default(),
        true,
    );
    for _ in 0..500 {
        if task.fatal.is_cancelled() || !calls.lock().expect("lock").heartbeats.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    let _ = stop.send(());
    let _ = handle.await;
    (task, checked, view, passed)
}

/// **A restored directory that started from its view stops before it
/// registers.** It never registers under the old id, the catalog sync never
/// starts (the check token stays uncancelled), and the next start comes back
/// under a new id as a copy peers rebuild.
#[tokio::test]
async fn a_restore_found_after_a_start_from_the_view_stops_before_registering() {
    let dir = tempfile::tempdir().expect("dir");
    let id = directory(dir.path(), 2);
    felix_storage::controlplane_view::record(dir.path(), b"{}").expect("a view");
    let calls = Shared::default();
    calls.lock().expect("lock").lookup = Some((5, id.to_hex()));

    let (task, checked, _, passed) = join_from_view(&calls, dir.path(), id).await;

    assert!(task.fatal.is_cancelled(), "the broker stops");
    assert!(
        passed.lock().expect("lock").is_empty(),
        "a restored copy never attests"
    );
    assert!(felix_storage::controlplane_view::read(dir.path()).is_none());
    assert!(
        !checked.is_cancelled(),
        "nothing waiting on the check is released"
    );
    assert!(
        calls.lock().expect("lock").registrations.is_empty(),
        "it never registers the restored directory"
    );
    assert_ne!(
        felix_storage::storage_identity::load(dir.path()).expect("load"),
        Some(id)
    );
    assert!(felix_storage::run_state::replaced(dir.path()).expect("marker"));
}

#[tokio::test]
async fn a_current_directory_registers_once_the_check_passes() {
    let dir = tempfile::tempdir().expect("dir");
    let id = directory(dir.path(), 5);
    let calls = Shared::default();
    calls.lock().expect("lock").lookup = Some((5, id.to_hex()));

    let (task, checked, _, passed) = join_from_view(&calls, dir.path(), id).await;

    assert!(!task.fatal.is_cancelled());
    assert!(checked.is_cancelled());
    assert_eq!(
        *passed.lock().expect("lock"),
        vec![Some(Registered {
            registered_at_millis: None,
            root_sequence: None,
            incarnation: 5,
            storage_id: Some(id.to_hex()),
        })],
        "the pass hands on the record it judged, once"
    );
    let calls = calls.lock().expect("lock");
    assert_eq!(calls.registrations.len(), 1);
    assert_eq!(calls.registrations[0]["storage_id"], json!(id.to_hex()));
}

/// **A directory the control plane last registered under another id stops
/// before registering, and keeps no view**, so a restart during a later
/// outage waits for the control plane instead of voting from it.
#[tokio::test]
async fn a_replaced_directory_found_after_a_start_from_the_view_forgets_its_view() {
    let dir = tempfile::tempdir().expect("dir");
    let id = directory(dir.path(), 5);
    felix_storage::controlplane_view::record(dir.path(), b"{}").expect("a view");
    let calls = Shared::default();
    calls.lock().expect("lock").lookup = Some((5, LOOKUP_STORAGE_ID.to_string()));

    let (task, checked, view, passed) = join_from_view(&calls, dir.path(), id).await;

    assert!(task.fatal.is_cancelled(), "the broker stops");
    assert!(
        passed.lock().expect("lock").is_empty(),
        "a replaced copy never attests"
    );
    assert!(!checked.is_cancelled());
    assert!(calls.lock().expect("lock").registrations.is_empty());
    assert!(felix_storage::run_state::replaced(dir.path()).expect("marker"));
    assert!(
        felix_storage::controlplane_view::read(dir.path()).is_none(),
        "the view is gone"
    );
    // The writer, still running until the stop, shares the file and must not
    // bring it back.
    let mut writer = crate::cluster::controlplane_view::Writer::new(view);
    writer
        .write(Some(crate::cluster::controlplane_view::View {
            node_id: "broker-a".to_owned(),
            storage_id: id.to_hex(),
            incarnation: 5,
            fleet: Vec::new(),
            routes: Vec::new(),
            nodes: Vec::new(),
            catalog: Default::default(),
        }))
        .await;
    assert!(
        felix_storage::controlplane_view::read(dir.path()).is_none(),
        "the writer put the view back"
    );
}

/// A control plane that answers 200 with a body this build cannot read is up,
/// so it is not down.
#[tokio::test]
async fn an_answer_that_does_not_decode_is_not_down() {
    let app = axum::Router::new().route(
        "/v1/nodes/{node_id}",
        axum::routing::get(|| async { "not a node" }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.expect("listen");
    let bounded = registered_within(
        &link(
            &build_test_client().expect("client"),
            &format!("http://{addr}"),
        ),
        "broker-a",
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        Duration::from_millis(300),
    )
    .await;
    assert_eq!(bounded, Bounded::Refusing);
    let _ = stop.send(());
    let _ = handle.await;
}

/// Captures what the current thread logs.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("lock").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// **A control plane that is up but refuses the restore check's lookup is
/// reported as a warning**, not folded into "still down" at debug, where a
/// broker could wait on a bad credential forever unseen.
#[tokio::test(flavor = "current_thread")]
async fn a_restore_check_refused_by_a_live_control_plane_warns() {
    let app = axum::Router::new().route(
        "/v1/nodes/{node_id}",
        axum::routing::get(|| async { axum::http::StatusCode::UNAUTHORIZED }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.expect("listen");
    let captured = Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer({
            let captured = captured.clone();
            move || captured.clone()
        })
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let shutdown = CancellationToken::new();
    let stopper = {
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            shutdown.cancel();
        })
    };
    let checked = deferred_restore_check(
        &link(
            &build_test_client().expect("client"),
            &format!("http://{addr}"),
        ),
        "broker-a",
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
        None,
        None,
        &shutdown,
    )
    .await;
    assert_eq!(checked, None, "it waits until the stop");
    let _ = stopper.await;
    let logged = String::from_utf8(captured.0.lock().expect("lock").clone()).expect("utf8");
    assert!(
        logged
            .lines()
            .any(|line| line.contains("WARN") && line.contains("credential")),
        "no warning for the refused lookup: {logged}"
    );
    let _ = stop.send(());
    let _ = handle.await;
}

/// **A directory that stored a record with headers does not join a fleet
/// without `record_headers`.** An older follower would be held at the record
/// and an older promoted leader could not serve it.
#[tokio::test]
async fn a_directory_with_headers_refuses_a_fleet_without_record_headers() {
    let data = tempfile::tempdir().expect("tempdir");
    felix_storage::run_state::record_headers_stored(data.path()).expect("mark");
    let calls: Shared = Arc::default();

    let task = join_with(&calls, data.path()).await;
    assert!(task.fatal.is_cancelled(), "the broker stops");
    let calls = calls.lock().expect("lock");
    assert!(calls.heartbeats.is_empty(), "never heartbeats as a member");
    assert_eq!(calls.deregistered, vec!["broker-a".to_string()]);
}

/// The same directory joins once the fleet has finalized `record_headers`.
#[tokio::test]
async fn a_directory_with_headers_joins_a_fleet_with_record_headers() {
    let data = tempfile::tempdir().expect("tempdir");
    felix_storage::run_state::record_headers_stored(data.path()).expect("mark");
    let calls: Shared = Arc::new(Mutex::new(Calls {
        fleet_features: vec![felix_common::fleet::RECORD_HEADERS.name().to_string()],
        ..Calls::default()
    }));
    let task = join_with(&calls, data.path()).await;
    assert!(!task.fatal.is_cancelled());
    assert!(!calls.lock().expect("lock").heartbeats.is_empty());
}

/// The refusal names the feature it is waiting on.
#[tokio::test]
async fn the_refusal_names_the_missing_feature() {
    let data = tempfile::tempdir().expect("tempdir");
    felix_storage::run_state::record_headers_stored(data.path()).expect("mark");
    let reason = join_refusal(Some(data.path()), &std::collections::BTreeSet::new())
        .await
        .expect("refused");
    assert!(reason.contains("record_headers"), "{reason}");
    assert!(!reason.contains("head_trim"), "{reason}");
}

/// A directory that may hold sealed segments is refused by a fleet without
/// `encrypted_storage`, and joins one with it.
#[tokio::test]
async fn an_encrypted_directory_needs_encrypted_storage() {
    let data = tempfile::tempdir().expect("tempdir");
    felix_storage::run_state::record_encrypted_storage(data.path()).expect("mark");
    let reason = join_refusal(Some(data.path()), &std::collections::BTreeSet::new())
        .await
        .expect("refused");
    assert!(reason.contains("encrypted_storage"), "{reason}");
    assert!(reason.contains("encrypted segment"), "{reason}");
    let enabled = [felix_common::fleet::ENCRYPTED_STORAGE.name().to_string()].into();
    assert_eq!(join_refusal(Some(data.path()), &enabled).await, None);
}

/// Registration, the lookup and a lifecycle call each go through the link
/// alone; an unset reply reads as an outage, not a refusal.
#[tokio::test]
async fn a_fake_link_drives_membership() {
    use crate::test_support::fake_link::FakeLink;

    let credential = crate::cluster::credential::NodeCredential::new("a-node-token");
    let link = FakeLink::default().reply(
        "register",
        json!({
            "node": { "status": { "incarnation": 4, "lifecycle": "ready" } },
            "heartbeat_interval_ms": 20,
        }),
    );
    let registration = register(&link, &config(), &credential, None)
        .await
        .expect("register");
    assert_eq!(registration.incarnation, 4);

    let outage = registered(&link, "broker-a", &credential).await;
    assert!(matches!(outage, Err(MembershipError::Unavailable(_))));
    drain(&link, "broker-a", "t").await.expect_err("no reply");
    assert_eq!(link.calls(), ["register", "node", "lifecycle"]);
}

/// Serve the stub control plane from a thread and runtime of its own, so a
/// test can block every worker of its own runtime and still be answered.
fn serve_on_own_thread(state: Shared) -> (String, tokio::sync::oneshot::Sender<()>) {
    let (addr_tx, addr_rx) = std::sync::mpsc::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            addr_tx
                .send(listener.local_addr().expect("addr"))
                .expect("send addr");
            let _ = axum::serve(listener, stub_control_plane(state))
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await;
        });
    });
    let addr = addr_rx.recv().expect("stub address");
    (format!("http://{addr}"), stop)
}

/// **Heartbeats keep going while every broker runtime worker is blocked.**
/// A filesystem journal stall can park every worker in a blocking write or
/// fsync at once. The heartbeat is the lease renewal, so if it ran on those
/// workers the broker would lose its lease and every shard it leads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heartbeats_continue_while_every_runtime_worker_is_blocked() {
    let calls: Shared = Arc::default();
    let (base_url, stop) = serve_on_own_thread(Arc::clone(&calls));
    let serving = CancellationToken::new();
    serving.cancel();
    let shutdown = CancellationToken::new();
    let task = spawn(
        link(&build_test_client().expect("client"), &base_url),
        config(),
        crate::cluster::credential::NodeCredential::new("a-node-token"),
        serving,
        shutdown.clone(),
        Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            30,
        ))),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
        tokio::sync::watch::channel(None).0,
        None,
        None,
        None,
        Default::default(),
    );
    for _ in 0..300 {
        if !calls.lock().expect("lock").heartbeats.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !calls.lock().expect("lock").heartbeats.is_empty(),
        "membership never heartbeat"
    );

    // Park both workers. The test body runs on neither, so it can wait them out.
    let parked = Arc::new(std::sync::Barrier::new(3));
    let blockers: Vec<_> = (0..2)
        .map(|_| {
            let parked = Arc::clone(&parked);
            tokio::spawn(async move {
                parked.wait();
                std::thread::sleep(Duration::from_millis(1500));
            })
        })
        .collect();
    parked.wait();
    let before = calls.lock().expect("lock").heartbeats.len();
    std::thread::sleep(Duration::from_millis(1000));
    let during = calls.lock().expect("lock").heartbeats.len() - before;
    for blocker in blockers {
        blocker.await.expect("blocker");
    }

    shutdown.cancel();
    task.handle.await.expect("membership task");
    let _ = stop.send(());
    // 20 ms cadence: a second holds about fifty. A handful proves the loop ran.
    assert!(
        during >= 10,
        "only {during} heartbeats while the runtime's workers were blocked"
    );
}

/// **A broker whose runtime stops for good stops renewing its lease.** The
/// heartbeat has a thread of its own, so it would otherwise keep a deadlocked
/// broker's shards on it forever. Here the pulse is never ticked, as if the
/// main runtime had stopped as soon as the heartbeat started.
#[tokio::test]
async fn a_stopped_runtime_stops_the_heartbeat() {
    let calls: Shared = Arc::default();
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");

    let shutdown = CancellationToken::new();
    let pulse = Arc::new(RuntimePulse::new(Duration::from_millis(200)));
    let beating = tokio::spawn(run_heartbeat_checked(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::default(),
        Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            30,
        ))),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
        Some(pulse),
    ));

    tokio::time::sleep(Duration::from_millis(400)).await;
    let before = calls.lock().expect("lock").heartbeats.len();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let after = calls.lock().expect("lock").heartbeats.len();
    shutdown.cancel();
    beating.await.expect("heartbeat task");
    let _ = stop.send(());
    let _ = handle.await;

    assert!(
        before > 0,
        "the heartbeat never ran while the runtime was live"
    );
    assert_eq!(
        after, before,
        "heartbeats went out after the runtime stopped"
    );
}

/// **A broker reports a deleted stream's members stopped only as its check
/// confirms them**: nothing before the check is set, and only the fences the
/// check returns after (#3433).
#[tokio::test]
async fn the_heartbeat_answers_stream_fences_the_check_confirms() {
    let fence = |stream: &str| json!({ "tenant_id": "t1", "namespace": "ns", "stream": stream, "incarnation": 2 });
    let cache =
        json!({ "tenant_id": "t1", "namespace": "ns", "cache": "sessions", "incarnation": 4 });
    let calls: Shared = Arc::new(Mutex::new(Calls {
        stream_fences: vec![fence("gone"), fence("still-open")],
        cache_fences: vec![cache.clone()],
        ..Calls::default()
    }));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    let slot = registration.root.clone();
    let shutdown = CancellationToken::new();
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::new(AtomicU64::new(0)),
        Arc::new(crate::cluster::lease::LeaseState::new(
            std::time::Duration::from_secs(30),
        )),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));
    let beats = |at_least: usize| {
        let calls = Arc::clone(&calls);
        async move {
            for _ in 0..400 {
                let bodies = calls.lock().expect("lock").heartbeat_bodies.clone();
                if bodies.len() >= at_least {
                    return bodies;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("fewer than {at_least} beats");
        }
    };
    let before = beats(3).await;
    assert!(
        before
            .iter()
            .all(|body| body.get("stopped_streams").is_none()),
        "{before:?}"
    );

    assert!(slot.set_stop_check(Arc::new(|asked: Vec<Fence>| {
        Box::pin(async move {
            asked
                .into_iter()
                .filter(|fence| match fence {
                    Fence::Stream(fence) => fence.stream == "gone",
                    Fence::Cache(_) => true,
                })
                .collect::<Vec<_>>()
        })
    })));
    let after = beats(before.len() + 3).await;
    let last = after.last().expect("a beat");
    assert_eq!(last["stopped_streams"], json!([fence("gone")]), "{last}");
    assert_eq!(last["stopped_caches"], json!([cache]), "{last}");

    shutdown.cancel();
    beating.await.expect("heartbeat task");
    let _ = stop.send(());
    let _ = handle.await;
}

/// **A broker reports the in-memory shards released from it that it has
/// closed**, nothing while it has none, in a body the control plane reads.
#[tokio::test]
async fn the_heartbeat_reports_released_in_memory_shards() {
    let calls: Shared = Arc::new(Mutex::new(Calls::default()));
    let (base_url, stop, handle) = serve(Arc::clone(&calls)).await;
    let client = build_test_client().expect("client");
    let registration = register(
        &link(&client, &base_url),
        &config(),
        &crate::cluster::credential::NodeCredential::new("a-node-token"),
        None,
    )
    .await
    .expect("register");
    let slot = registration.root.clone();
    let shutdown = CancellationToken::new();
    let beating = tokio::spawn(run_heartbeat(
        link(&client, &base_url),
        registration,
        shutdown.clone(),
        Arc::new(AtomicU64::new(0)),
        Arc::new(crate::cluster::lease::LeaseState::new(
            std::time::Duration::from_secs(30),
        )),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));
    let beats = |at_least: usize| {
        let calls = Arc::clone(&calls);
        async move {
            for _ in 0..400 {
                let bodies = calls.lock().expect("lock").heartbeat_bodies.clone();
                if bodies.len() >= at_least {
                    return bodies;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("fewer than {at_least} beats");
        }
    };
    let before = beats(3).await;
    assert!(
        before
            .iter()
            .all(|body| body.get("released_shards").is_none()),
        "{before:?}"
    );

    let released = ReleasedShard {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "ticks".to_string(),
        shard: 2,
        generation: 9,
    };
    let listed = released.clone();
    assert!(slot.set_released(Arc::new(move || vec![listed.clone()])));
    let after = beats(before.len() + 3).await;
    let last = after.last().expect("a beat").clone();
    let read: felix_controlplane_service::api::types::NodeHeartbeatRequest =
        serde_json::from_value(last.clone()).expect("the control plane reads the beat");
    assert_eq!(
        read.released_shards,
        vec![felix_controlplane_service::api::types::ReleasedShard {
            tenant_id: released.tenant_id,
            namespace: released.namespace,
            stream: released.stream,
            shard: released.shard,
            generation: released.generation,
        }],
        "{last}"
    );

    shutdown.cancel();
    beating.await.expect("heartbeat task");
    let _ = stop.send(());
    let _ = handle.await;
}

/// A directory that rotated its storage id names the old one when it
/// registers under the new, so a control plane refuses a disk declared dead
/// under the old id. A record of another rotation names nothing.
#[test]
fn a_registration_names_the_storage_id_it_rotated_from() {
    let dir = tempfile::tempdir().unwrap();
    let (before, _) =
        felix_storage::storage_identity::load_or_create(dir.path(), || [7; 16]).unwrap();
    assert_eq!(super::rotated_from(Some(dir.path()), Some(before)), None);
    let after = felix_storage::run_state::rotate_storage_id(dir.path(), [9; 16]).unwrap();
    assert_eq!(
        super::rotated_from(Some(dir.path()), Some(after)),
        Some(before)
    );
    assert_eq!(super::rotated_from(Some(dir.path()), Some(before)), None);
    assert_eq!(super::rotated_from(None, Some(after)), None);
}
