//! Ingress dispatch: what a broker does with a request for each ownership state.
use felix_common::random::HashMap;

use felix_replication::controlplane_link::HttpControlPlaneLink;
use felix_router::{NodeRef, RegionRouter};

use super::*;
use crate::shards::watch::ShardAssignment;

fn no_catalog() -> Option<CatalogSource<HttpControlPlaneLink>> {
    None
}

fn key(shard: u32) -> ShardKey {
    ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard,
        kind: crate::shards::ShardKind::Stream,
    }
}

fn assignment(shard: u32, leader: &str, generation: u64) -> ShardAssignment {
    ShardAssignment {
        key: key(shard),
        leader: leader.to_string(),
        replicas: Vec::new(),
        generation,
        state: "active".to_string(),
        successor: None,
        routing: Default::default(),
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        target: None,
        targets_withheld: false,
        raft_formed: None,
        raft_voters: None,
        raft_bases: None,
        raft_seed: None,
        raft_floor: None,
        move_reason: None,
        placed: None,
    }
}

fn node(id: &str, port: u16, live: bool) -> NodeRef {
    NodeRef {
        node_id: id.to_string(),
        advertise_addr: SocketAddr::from(([10, 0, 0, 4], port)),
        region: "us-west-2".to_string(),
        live,
    }
}

fn catalog() -> HashMap<String, NodeRef> {
    [node("broker-a", 7001, true), node("broker-b", 7002, true)]
        .into_iter()
        .map(|n| (n.node_id.clone(), n))
        .collect()
}

/// Build an ingress router whose view is `assignments`. No engine runs any
/// of them, so none is served locally.
fn ingress(assignments: &[ShardAssignment]) -> IngressRouter {
    let nodes = catalog();
    let router = Arc::new(ShardRouter::new(
        "broker-a",
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let owned: HashMap<ShardKey, ShardAssignment> = assignments
        .iter()
        .map(|a| (a.key.clone(), a.clone()))
        .collect();
    router.publish(routing_table_from(&owned, &nodes), &nodes);
    IngressRouter::new(router)
}

/// The property that must not regress: a broker with no cluster identity
/// behaves exactly as it did before clustering existed.
#[tokio::test]
async fn a_single_node_broker_always_serves_locally() {
    assert_eq!(
        dispatch(None, &StreamEngine::default(), &key(0)),
        Dispatch::Local { generation: 0 }
    );
    assert_eq!(
        dispatch(None, &StreamEngine::default(), &key(41)),
        Dispatch::Local { generation: 0 }
    );
}

/// The cluster says this shard is ours, but no engine has opened it, and
/// acknowledging a write now would promise durability that is not set up.
#[tokio::test]
async fn an_owned_shard_still_opening_is_not_served() {
    let ingress = ingress(&[assignment(0, "broker-a", 3)]);
    assert_eq!(
        ingress.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::NotReady),
    );
}

/// Remote must be its own outcome, not an error, or forwarding has nothing to
/// act on.
#[tokio::test]
async fn a_shard_owned_elsewhere_is_forwardable() {
    let ingress = ingress(&[assignment(0, "broker-b", 2)]);
    assert_eq!(
        ingress.dispatch(&key(0)),
        Dispatch::Forward {
            node_id: "broker-b".to_string(),
            advertise_addr: SocketAddr::from(([10, 0, 0, 4], 7002)),
            // Carried through so the owner can compare it with its own.
            generation: 2,
            incarnation: 0,
        },
    );
}

/// **A write to a released in-memory shard is refused as moving at once.**
/// Its owner has stopped admitting, so a forward would only be refused there,
/// and nothing waits for the successor: the client's retry finds it.
#[tokio::test]
async fn a_write_to_a_released_shard_is_refused_as_moving_without_waiting() {
    let mut released = assignment(0, "broker-b", 2);
    released.state = "draining".to_string();
    released.successor = Some("broker-a".to_string());
    let ingress = ingress(&[released]);
    let started = std::time::Instant::now();
    assert_eq!(
        ingress.dispatch_write(&key(0)),
        Dispatch::Unavailable(Reason::Moving)
    );
    assert_eq!(
        ingress.dispatch_write_engine(&key(0)),
        (Dispatch::Unavailable(Reason::Moving), false)
    );
    assert!(started.elapsed() < std::time::Duration::from_millis(100));
}

/// The acceptance criterion: an unassigned shard must never be accepted
/// locally, or a broker writes data nobody asked it to hold.
#[tokio::test]
async fn an_unassigned_shard_is_refused() {
    let ingress = ingress(&[]);
    assert_eq!(
        ingress.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::NotAssigned),
    );
}

#[tokio::test]
async fn an_unavailable_owner_is_reported_with_its_reason() {
    let nodes: HashMap<String, NodeRef> = [
        node("broker-a", 7001, true),
        node("broker-dead", 7009, false),
    ]
    .into_iter()
    .map(|n| (n.node_id.clone(), n))
    .collect();
    let router = Arc::new(ShardRouter::new(
        "broker-a",
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let owned: HashMap<ShardKey, ShardAssignment> = [(key(0), assignment(0, "broker-dead", 1))]
        .into_iter()
        .collect();
    router.publish(routing_table_from(&owned, &nodes), &nodes);

    let ingress = IngressRouter::new(router);
    match ingress.dispatch(&key(0)) {
        Dispatch::Unavailable(Reason::OwnerUnavailable(detail)) => {
            assert!(detail.contains("broker-dead"), "{detail}");
        }
        other => panic!("expected an unavailable owner, got {other:?}"),
    }
}

/// A shard reassigned to another broker is forwarded there as soon as the
/// routes say so.
#[tokio::test]
async fn a_reassigned_shard_is_forwarded() {
    let nodes = catalog();
    let router = Arc::new(ShardRouter::new(
        "broker-a",
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let mine: HashMap<ShardKey, ShardAssignment> = [(key(0), assignment(0, "broker-a", 1))]
        .into_iter()
        .collect();
    router.publish(routing_table_from(&mine, &nodes), &nodes);
    let ingress = IngressRouter::new(Arc::clone(&router));
    assert_eq!(
        ingress.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::NotReady)
    );

    let moved: HashMap<ShardKey, ShardAssignment> = [(key(0), assignment(0, "broker-b", 2))]
        .into_iter()
        .collect();
    ingress.publish(routing_table_from(&moved, &nodes), &nodes);

    assert!(
        matches!(ingress.dispatch(&key(0)), Dispatch::Forward { .. }),
        "a reassigned shard must stop being served here",
    );
}

#[tokio::test]
async fn a_multi_shard_stream_dispatches_per_shard() {
    let ingress = ingress(&[
        assignment(0, "broker-a", 1),
        assignment(1, "broker-b", 1),
        assignment(2, "broker-a", 1),
    ]);

    assert_eq!(
        ingress.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::NotReady)
    );
    assert!(matches!(
        ingress.dispatch(&key(1)),
        Dispatch::Forward { .. }
    ));
    assert_eq!(
        ingress.dispatch(&key(2)),
        Dispatch::Unavailable(Reason::NotReady)
    );
}

/// Without a routing key on the wire there is only one shard to choose, and
/// choosing it must be stable.
#[test]
fn shard_selection_is_deterministic() {
    assert_eq!(shard_for(1, None), 0);
    assert_eq!(shard_for(4, None), 0, "no key on the wire yet");

    // The mapping a negotiated key would use, pinned so it cannot drift.
    for shards in [2u32, 4, 8, 16] {
        let first = shard_for(shards, Some(b"customer-42"));
        assert!(first < shards);
        for _ in 0..10 {
            assert_eq!(shard_for(shards, Some(b"customer-42")), first);
        }
    }
}

#[test]
fn keys_spread_across_shards() {
    let mut seen = felix_common::random::HashSet::default();
    for i in 0..200u32 {
        seen.insert(shard_for(8, Some(format!("key-{i}").as_bytes())));
    }
    assert_eq!(seen.len(), 8, "every shard should be reachable: {seen:?}");
}

#[test]
fn a_single_shard_stream_always_maps_to_zero() {
    assert_eq!(shard_for(0, Some(b"anything")), 0);
    assert_eq!(shard_for(1, Some(b"anything")), 0);
}

/// **A failover's storage identities reach the route its fence reads**, and
/// an assignment that carries none, as from an older control plane, has none.
#[test]
fn a_failovers_storage_ids_reach_the_route() {
    let promoted: ShardAssignment = serde_json::from_value(serde_json::json!({
        "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0, "kind": "stream",
        "leader": "broker-a", "replicas": ["broker-b"], "generation": 5, "state": "active",
        "fence_storage_ids": {"broker-b": "00112233445566778899aabbccddeeff"},
    }))
    .expect("assignment");
    let older = assignment(1, "broker-a", 5);
    let assignments: HashMap<ShardKey, ShardAssignment> = [promoted, older]
        .into_iter()
        .map(|a| (a.key.clone(), a))
        .collect();

    let table = routing_table_from(&assignments, &catalog());

    let ids = table
        .get(&to_router_key(&key(0)))
        .and_then(|route| route.fence_storage_ids.clone())
        .expect("ids");
    assert_eq!(
        ids.get("broker-b").map(String::as_str),
        Some("00112233445566778899aabbccddeeff")
    );
    assert_eq!(
        table
            .get(&to_router_key(&key(1)))
            .map(|route| route.fence_storage_ids.clone()),
        Some(None)
    );
}

/// The feed task: it keeps the routing table current, and it is the only thing that refreshes the address book.
mod feed {
    use super::*;
    use crate::shards::watch::ShardOwnership;
    use axum::Router;
    use axum::routing::get;
    use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    /// A `/v1/nodes` endpoint that can be told to start failing, so the
    /// refresh-failure path is exercised without stopping a server.
    async fn nodes_endpoint(failing: Arc<AtomicBool>) -> (String, tokio::task::JoinHandle<()>) {
        nodes_endpoint_at(
            failing,
            Arc::new(AtomicU16::new(7002)),
            Arc::new(AtomicBool::new(false)),
        )
        .await
    }

    /// As [`nodes_endpoint`], with broker-b's port settable, as a restart that
    /// re-registers on new ports would change it, and an endpoint that can be
    /// told to take requests and never answer, as a paused control plane does.
    async fn nodes_endpoint_at(
        failing: Arc<AtomicBool>,
        port: Arc<AtomicU16>,
        hanging: Arc<AtomicBool>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let app = Router::new().route(
            "/v1/nodes",
            get(move || {
                let failing = Arc::clone(&failing);
                let hanging = hanging.load(Ordering::Acquire);
                let port = port.load(Ordering::Acquire);
                async move {
                    if hanging {
                        std::future::pending::<()>().await;
                    }
                    if failing.load(Ordering::Acquire) {
                        return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE);
                    }
                    Ok(axum::Json(serde_json::json!({
                        "items": [{
                            "node": {
                                "node_id": "broker-b",
                                "spec": {
                                    "advertise_addr": format!("10.0.0.4:{port}"),
                                    "region": "us-west-2",
                                },
                            },
                            "placement": { "eligible": true },
                        }],
                    })))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        (format!("http://{addr}"), task)
    }

    fn state(assignments: &[ShardAssignment]) -> (FeedState, Arc<ShardRouter>) {
        let router = Arc::new(ShardRouter::new(
            "broker-a",
            "us-west-2",
            RegionRouter::new("us-west-2".to_string()),
        ));
        let ingress = Arc::new(IngressRouter::new(Arc::clone(&router)));
        (
            FeedState {
                client_endpoints: None,
                ownership: Arc::new(tokio::sync::RwLock::new({
                    let mut ownership = ShardOwnership::default();
                    ownership.reset(assignments.to_vec());
                    ownership
                })),
                ingress,
                assignments_changed: Arc::default(),
                routes_changed: Arc::default(),
                joint_fence: None,
                nodes: HashMap::default(),
                engine_shards: None,
            },
            router,
        )
    }

    /// Whether the routes name this broker the leader of shard 0 at `generation`.
    fn routed_here_at(ingress: &IngressRouter, generation: u64) -> bool {
        ingress.route(&key(0)).is_some_and(|route| {
            route.leader.node_id == "broker-a" && route.generation == generation
        })
    }

    /// Poll rather than sleep a fixed amount: the feed ticks on its own clock.
    async fn until<F: Fn() -> bool>(what: &str, condition: F) {
        for _ in 0..200 {
            if condition() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out waiting for {what}");
    }

    /// Takes shard 1 and records that it did, and what the feed handed it
    /// to serve in memory.
    #[derive(Default)]
    struct TakesShardOne {
        taken: std::sync::Mutex<Vec<ShardAssignment>>,
        in_memory: std::sync::Mutex<Vec<ShardKey>>,
    }

    impl EngineShards for TakesShardOne {
        fn take<'a>(
            &'a self,
            assignments: &'a mut HashMap<ShardKey, ShardAssignment>,
        ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>> {
            Box::pin(async move {
                let Some(assignment) = assignments.remove(&key(1)) else {
                    return Taken::new();
                };
                let taken = vec![(assignment.key.clone(), assignment.routing)];
                *self.taken.lock().expect("lock") = vec![assignment];
                taken
            })
        }

        fn serve_memory<'a>(
            &'a self,
            assignments: &'a HashMap<ShardKey, ShardAssignment>,
        ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            let mut keys: Vec<ShardKey> = assignments.keys().cloned().collect();
            keys.sort();
            *self.in_memory.lock().expect("lock") = keys;
            Box::pin(std::future::ready(()))
        }
    }

    /// **The feed opens nothing itself.** A cache shard no engine took is
    /// routed, but this broker does not serve it: nothing else is left to open
    /// it.
    #[tokio::test]
    async fn a_shard_no_engine_took_is_routed_but_never_opened() {
        let cache = ShardKey {
            kind: crate::shards::ShardKind::Cache,
            ..key(0)
        };
        let (mut state, _router) = state(&[
            ShardAssignment {
                key: cache.clone(),
                ..assignment(0, "broker-a", 1)
            },
            assignment(1, "broker-a", 1),
        ]);
        let engine = Arc::new(TakesShardOne::default());
        state.engine_shards = Some(Arc::clone(&engine) as Arc<dyn EngineShards>);
        let ingress = Arc::clone(&state.ingress);
        let shutdown = CancellationToken::new();

        let feed = spawn_feed(
            state,
            no_catalog(),
            Duration::from_millis(20),
            shutdown.clone(),
        );
        until("the cache shard to be routed", || {
            ingress.route(&cache).is_some()
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let route = ingress.route(&cache).expect("routed");
        assert_eq!(route.leader.node_id, "broker-a");
        let taken: Vec<ShardKey> = engine
            .taken
            .lock()
            .expect("lock")
            .iter()
            .map(|assignment| assignment.key.clone())
            .collect();
        assert_eq!(taken, vec![key(1)], "the engine took shard 1");
        assert!(
            ingress.route(&key(1)).is_none(),
            "a taken shard is not routed"
        );
        assert_eq!(
            ingress.dispatch(&cache),
            Dispatch::Unavailable(Reason::NotReady),
            "the feed served a shard no engine runs"
        );

        shutdown.cancel();
        let _ = feed.await;
    }

    /// **A stream another engine runs keeps its width and key mapping in
    /// the routes, and gets no route.** Every broker answers a client's
    /// width question and maps keys from the table, so a stream missing
    /// from it has width 0 to clients and all its keys on shard 0. Shard 0
    /// is left to the memory groups, and routed like any shard.
    #[tokio::test]
    async fn a_stream_another_engine_runs_keeps_its_width_and_key_mapping() {
        let (mut state, _router) =
            state(&[assignment(0, "broker-a", 1), assignment(1, "broker-a", 1)]);
        let engine = Arc::new(TakesShardOne::default());
        state.engine_shards = Some(Arc::clone(&engine) as Arc<dyn EngineShards>);
        let ingress = Arc::clone(&state.ingress);
        let shutdown = CancellationToken::new();

        let feed = spawn_feed(
            state,
            no_catalog(),
            Duration::from_millis(20),
            shutdown.clone(),
        );
        until("the in-memory shard to be routed", || {
            ingress.route(&key(0)).is_some()
        })
        .await;
        assert_eq!(*engine.in_memory.lock().expect("lock"), vec![key(0)]);

        let stream = crate::shards::ShardKind::Stream;
        let placement = ingress.placement_for(stream, "t1", "ns", "orders");
        assert_eq!(placement.map(|placement| placement.shards), Some(2));
        let mapped: std::collections::BTreeSet<u32> = (0..64u8)
            .map(|k| ingress.shard_for_key(stream, "t1", "ns", "orders", Some(&[k])))
            .collect();
        assert_eq!(mapped, [0, 1].into());
        assert!(ingress.route(&key(1)).is_none());

        shutdown.cancel();
        let _ = feed.await;
    }

    /// A shard led elsewhere is only forwardable once the catalog supplies an
    /// address. Before that it is known and unreachable, which is the state the
    /// address book exists to leave.
    #[tokio::test]
    async fn the_feed_makes_a_remote_shard_forwardable_once_the_catalog_arrives() {
        let failing = Arc::new(AtomicBool::new(false));
        let (base_url, server) = nodes_endpoint(Arc::clone(&failing)).await;
        let (state, _router) = state(&[assignment(0, "broker-b", 1)]);
        let ingress = Arc::clone(&state.ingress);
        let shutdown = CancellationToken::new();

        let feed = spawn_feed(
            state,
            Some(CatalogSource {
                link: HttpControlPlaneLink::new(
                    reqwest::Client::builder()
                        .no_proxy()
                        .build()
                        .expect("client"),
                    &base_url,
                ),
                token: Some(crate::cluster::credential::NodeCredential::new("a-token")),
            }),
            Duration::from_millis(20),
            shutdown.clone(),
        );

        until("the remote shard to become forwardable", || {
            matches!(ingress.dispatch(&key(0)), Dispatch::Forward { .. })
        })
        .await;

        shutdown.cancel();
        let _ = feed.await;
        server.abort();
    }

    /// The feed reads the catalog through the link alone.
    #[tokio::test]
    async fn a_fake_link_supplies_the_catalog() {
        let link = crate::test_support::fake_link::FakeLink::default().reply(
            "node_catalog_page",
            serde_json::json!({
                "items": [{
                    "node": {
                        "node_id": "broker-b",
                        "spec": { "advertise_addr": "10.0.0.4:7002", "region": "us-west-2" },
                    },
                    "placement": { "eligible": true },
                }],
            }),
        );
        let (state, _router) = state(&[assignment(0, "broker-b", 1)]);
        let ingress = Arc::clone(&state.ingress);
        let shutdown = CancellationToken::new();

        let feed = spawn_feed(
            state,
            Some(CatalogSource { link, token: None }),
            Duration::from_millis(20),
            shutdown.clone(),
        );
        until("the remote shard to become forwardable", || {
            matches!(ingress.dispatch(&key(0)), Dispatch::Forward { .. })
        })
        .await;

        shutdown.cancel();
        let _ = feed.await;
    }

    /// **A control-plane blip must not erase the address book.** Dropping it
    /// would turn every remote publish into a refusal, which looks exactly like
    /// a cluster with no brokers in it.
    #[tokio::test]
    async fn a_failed_catalog_refresh_keeps_the_previous_one() {
        let failing = Arc::new(AtomicBool::new(false));
        let (base_url, server) = nodes_endpoint(Arc::clone(&failing)).await;
        let (state, _router) = state(&[assignment(0, "broker-b", 1)]);
        let ingress = Arc::clone(&state.ingress);
        let shutdown = CancellationToken::new();

        let feed = spawn_feed(
            state,
            Some(CatalogSource {
                link: HttpControlPlaneLink::new(
                    reqwest::Client::builder()
                        .no_proxy()
                        .build()
                        .expect("client"),
                    &base_url,
                ),
                token: None,
            }),
            Duration::from_millis(20),
            shutdown.clone(),
        );

        until("the catalog to arrive", || {
            matches!(ingress.dispatch(&key(0)), Dispatch::Forward { .. })
        })
        .await;

        // The control plane starts refusing. Several ticks pass.
        failing.store(true, Ordering::Release);
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(
            matches!(ingress.dispatch(&key(0)), Dispatch::Forward { .. }),
            "the route was dropped when the catalog refresh failed",
        );

        shutdown.cancel();
        let _ = feed.await;
        server.abort();
    }

    /// **A change the watch reports is acted on at once.** The tick is a
    /// minute here, so only the wake can make the shard servable in time, and
    /// replication is told the routes changed.
    #[tokio::test]
    async fn a_woken_feed_acts_before_its_next_tick() {
        let (state, _router) = state(&[assignment(0, "broker-b", 1)]);
        let ingress = Arc::clone(&state.ingress);
        let ownership = Arc::clone(&state.ownership);
        let assignments_changed = Arc::clone(&state.assignments_changed);
        let routes_changed = Arc::clone(&state.routes_changed);
        let shutdown = CancellationToken::new();
        let feed = spawn_feed(
            state,
            no_catalog(),
            Duration::from_secs(60),
            shutdown.clone(),
        );

        // The first tick fires at once; let it pass.
        until("the first tick to publish", || {
            !matches!(
                ingress.dispatch(&key(0)),
                Dispatch::Unavailable(Reason::NotAssigned)
            )
        })
        .await;

        // The shard moves here, as a cut-over would.
        ownership
            .write()
            .await
            .apply(&key(0), Some(assignment(0, "broker-a", 2)));
        let replication_woken = routes_changed.notified();
        assignments_changed.notify_one();

        until("the woken feed to route the shard here", || {
            routed_here_at(&ingress, 2)
        })
        .await;
        tokio::time::timeout(Duration::from_secs(1), replication_woken)
            .await
            .expect("the feed should wake replication after acting on a change");

        shutdown.cancel();
        let _ = feed.await;
    }

    /// **A wake picks up a known node's new address.** broker-b restarts and
    /// re-registers under the same id on a new port. It is not an unknown node,
    /// so only refreshing on the wake itself gets the new address in before the
    /// next tick, a minute away here.
    #[tokio::test]
    async fn a_wake_refreshes_the_address_of_a_node_that_moved() {
        let port = Arc::new(AtomicU16::new(7002));
        let (base_url, server) = nodes_endpoint_at(
            Arc::new(AtomicBool::new(false)),
            Arc::clone(&port),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (state, _router) = state(&[assignment(0, "broker-b", 1)]);
        let ingress = Arc::clone(&state.ingress);
        let ownership = Arc::clone(&state.ownership);
        let assignments_changed = Arc::clone(&state.assignments_changed);
        let shutdown = CancellationToken::new();
        let feed = spawn_feed(
            state,
            Some(CatalogSource {
                link: HttpControlPlaneLink::new(
                    reqwest::Client::builder()
                        .no_proxy()
                        .build()
                        .expect("client"),
                    &base_url,
                ),
                token: None,
            }),
            Duration::from_secs(60),
            shutdown.clone(),
        );
        let forwards_to = |port: u16| {
            matches!(
                ingress.dispatch(&key(0)),
                Dispatch::Forward { advertise_addr, .. } if advertise_addr.port() == port
            )
        };
        until("the first tick to learn broker-b's address", || {
            forwards_to(7002)
        })
        .await;

        port.store(7102, Ordering::Release);
        ownership
            .write()
            .await
            .apply(&key(0), Some(assignment(0, "broker-b", 2)));
        assignments_changed.notify_one();

        until("the wake to forward to broker-b's new address", || {
            forwards_to(7102)
        })
        .await;

        shutdown.cancel();
        let _ = feed.await;
        server.abort();
    }

    /// **A control plane that never answers does not hold up a route.** An
    /// election's leader has to be published within seconds, and the catalog
    /// read waits up to `CATALOG_FETCH_TIMEOUT` on a paused control plane. The
    /// woken pass publishes from what it already has.
    #[tokio::test]
    async fn a_hung_catalog_read_does_not_delay_the_routes() {
        let hanging = Arc::new(AtomicBool::new(false));
        let (base_url, server) = nodes_endpoint_at(
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU16::new(7002)),
            Arc::clone(&hanging),
        )
        .await;
        let (state, _router) = state(&[assignment(0, "broker-b", 1)]);
        let ingress = Arc::clone(&state.ingress);
        let ownership = Arc::clone(&state.ownership);
        let assignments_changed = Arc::clone(&state.assignments_changed);
        let shutdown = CancellationToken::new();
        let feed = spawn_feed(
            state,
            Some(CatalogSource {
                link: HttpControlPlaneLink::new(
                    reqwest::Client::builder()
                        .no_proxy()
                        .build()
                        .expect("client"),
                    &base_url,
                ),
                token: None,
            }),
            Duration::from_secs(60),
            shutdown.clone(),
        );
        until("the first tick to learn broker-b's address", || {
            matches!(ingress.dispatch(&key(0)), Dispatch::Forward { .. })
        })
        .await;

        hanging.store(true, Ordering::Release);
        ownership
            .write()
            .await
            .apply(&key(0), Some(assignment(0, "broker-a", 2)));
        assignments_changed.notify_one();

        let served = tokio::time::timeout(Duration::from_secs(1), async {
            while !routed_here_at(&ingress, 2) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            served.is_ok(),
            "the route waited on the catalog read: {:?}",
            ingress.route(&key(0))
        );
        // The address book survives the hung read.
        ownership
            .write()
            .await
            .apply(&key(0), Some(assignment(0, "broker-b", 3)));
        assignments_changed.notify_one();
        until("the shard to forward to broker-b again", || {
            matches!(
                ingress.dispatch(&key(0)),
                Dispatch::Forward { generation: 3, .. }
            )
        })
        .await;

        shutdown.cancel();
        let _ = feed.await;
        server.abort();
    }

    /// After a surrender the lease serves again only once the feed has
    /// published routes from a watch answer that reaches the head the renewal
    /// was accepted at (#1955). The feed's publish is what confirms it.
    #[tokio::test]
    async fn a_published_watch_answer_at_the_renewals_head_confirms_the_lease() {
        let (state, _router) = state(&[assignment(0, "broker-a", 1)]);
        let lease = Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            60,
        )));
        state.ingress.bind_lease(Arc::clone(&lease));
        lease.follow_routes();
        let ownership = Arc::clone(&state.ownership);
        let changed = Arc::clone(&state.assignments_changed);
        let shutdown = CancellationToken::new();
        let feed = spawn_feed(
            state,
            no_catalog(),
            Duration::from_millis(20),
            shutdown.clone(),
        );

        lease.renew();
        lease.surrender();
        lease.renew_at(lease.now(), Some(5));
        ownership
            .write()
            .await
            .answered(tokio::time::Instant::now(), 4);
        changed.notify_one();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !lease.is_valid_now(),
            "routes short of the renewal's head confirmed it"
        );

        ownership
            .write()
            .await
            .answered(tokio::time::Instant::now(), 5);
        changed.notify_one();
        until("the lease to be confirmed", || lease.is_valid_now()).await;

        shutdown.cancel();
        let _ = feed.await;
    }

    /// Even on a skipped quiet timer tick with no wake and no new `Routes`
    /// publish, `routes_current` still confirms a held lease renewal once the
    /// ownership watch reaches the renewal's head (#4065).
    #[tokio::test]
    async fn a_quiet_feed_tick_at_the_renewals_head_confirms_the_lease() {
        #[derive(Default)]
        struct QuietAfterFirst {
            takes: std::sync::atomic::AtomicU64,
        }

        impl EngineShards for QuietAfterFirst {
            fn take<'a>(
                &'a self,
                _assignments: &'a mut HashMap<ShardKey, ShardAssignment>,
            ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>> {
                self.takes
                    .fetch_add(1, std::sync::atomic::Ordering::Release);
                Box::pin(std::future::ready(Taken::new()))
            }

            fn unchanged(
                &self,
                _ownership_changes: u64,
                _catalog: &Arc<crate::cluster::node_catalog::NodeCatalog>,
            ) -> bool {
                self.takes.load(std::sync::atomic::Ordering::Acquire) > 0
            }
        }

        let (mut state, router) = state(&[assignment(0, "broker-a", 1)]);
        let engine = Arc::new(QuietAfterFirst::default());
        state.engine_shards = Some(Arc::clone(&engine) as Arc<dyn EngineShards>);
        let lease = Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            60,
        )));
        state.ingress.bind_lease(Arc::clone(&lease));
        lease.follow_routes();
        let ownership = Arc::clone(&state.ownership);
        let shutdown = CancellationToken::new();
        let feed = spawn_feed(
            state,
            no_catalog(),
            Duration::from_millis(20),
            shutdown.clone(),
        );

        until("the initial feed pass", || {
            engine.takes.load(std::sync::atomic::Ordering::Acquire) == 1
        })
        .await;
        let first_routes = router.routes();

        lease.renew();
        lease.surrender();
        lease.renew_at(lease.now(), Some(5));
        ownership
            .write()
            .await
            .answered(tokio::time::Instant::now(), 5);
        // No `assignments_changed.notify_one()`: only a quiet timer tick fires.
        until("the lease to be confirmed on a quiet tick", || {
            lease.is_valid_now()
        })
        .await;
        assert_eq!(engine.takes.load(std::sync::atomic::Ordering::Acquire), 1);
        assert!(Arc::ptr_eq(&router.routes(), &first_routes));

        shutdown.cancel();
        let _ = feed.await;
    }

    /// Cancellation ends the task rather than leaving it ticking.
    #[tokio::test]
    async fn the_feed_stops_when_cancelled() {
        let (state, _router) = state(&[assignment(0, "broker-a", 1)]);
        let shutdown = CancellationToken::new();
        let feed = spawn_feed(
            state,
            no_catalog(),
            Duration::from_millis(20),
            shutdown.clone(),
        );

        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), feed)
            .await
            .expect("the feed should stop when cancelled")
            .expect("join");
    }

    /// Admissions refresh at the start of a pass before `take()` runs, and a
    /// fresher admission recorded while `take()` is blocked is never rewound
    /// when `answered()` runs at the end of the pass (#2927).
    #[tokio::test]
    async fn admission_refreshes_before_take_and_does_not_rewind() {
        use tokio::sync::Notify;

        struct SlowTake {
            in_take: Arc<Notify>,
            release_take: Arc<Notify>,
            admitted_before_take: Arc<std::sync::Mutex<Option<tokio::time::Instant>>>,
            admitted: Arc<std::sync::Mutex<Option<tokio::time::Instant>>>,
            answered_done: Arc<Notify>,
        }

        impl EngineShards for SlowTake {
            fn take<'a>(
                &'a self,
                _assignments: &'a mut HashMap<ShardKey, ShardAssignment>,
            ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>> {
                Box::pin(async move {
                    *self.admitted_before_take.lock().unwrap() = *self.admitted.lock().unwrap();
                    self.in_take.notify_one();
                    self.release_take.notified().await;
                    Taken::new()
                })
            }

            fn admit_as_of(&self, as_of: Option<tokio::time::Instant>) {
                if let Some(t) = as_of {
                    let mut guard = self.admitted.lock().unwrap();
                    *guard = Some(guard.map_or(t, |was| was.max(t)));
                }
            }

            fn answered(&self, as_of: Option<tokio::time::Instant>, _checkpoint: Option<u64>) {
                if let Some(t) = as_of {
                    let mut guard = self.admitted.lock().unwrap();
                    *guard = Some(guard.map_or(t, |was| was.max(t)));
                }
                self.answered_done.notify_one();
            }
        }

        let (mut state, _router) = state(&[assignment(0, "broker-a", 1)]);
        let initial = tokio::time::Instant::now();
        state.ownership.write().await.answered(initial, 1);

        let engine = Arc::new(SlowTake {
            in_take: Arc::new(Notify::new()),
            release_take: Arc::new(Notify::new()),
            admitted_before_take: Arc::new(std::sync::Mutex::new(None)),
            admitted: Arc::new(std::sync::Mutex::new(None)),
            answered_done: Arc::new(Notify::new()),
        });
        let admitted_handle = Arc::clone(&engine.admitted);
        state
            .ownership
            .write()
            .await
            .set_admit_refresh(Arc::new(move |started| {
                let mut guard = admitted_handle.lock().unwrap();
                *guard = Some(guard.map_or(started, |was| was.max(started)));
            }));
        let ownership = Arc::clone(&state.ownership);
        state.engine_shards = Some(Arc::clone(&engine) as Arc<dyn EngineShards>);

        let shutdown = CancellationToken::new();
        let feed = spawn_feed(
            state,
            no_catalog(),
            Duration::from_secs(60),
            shutdown.clone(),
        );

        tokio::time::timeout(Duration::from_secs(5), engine.in_take.notified())
            .await
            .expect("feed entered take");
        assert_eq!(
            *engine.admitted_before_take.lock().unwrap(),
            Some(initial),
            "admit_as_of must run before take() blocks"
        );

        // Simulate a watch poll arriving while take() is still blocked.
        let fresher = initial + Duration::from_secs(45);
        ownership.write().await.reached(fresher);
        assert_eq!(
            *engine.admitted.lock().unwrap(),
            Some(fresher),
            "watch poll during slow take() must extend admissions immediately"
        );

        engine.release_take.notify_one();
        tokio::time::timeout(Duration::from_secs(5), engine.answered_done.notified())
            .await
            .expect("answered after take");
        assert_eq!(
            *engine.admitted.lock().unwrap(),
            Some(fresher),
            "answered() with the pass's older as_of must not rewind the fresher admission"
        );

        shutdown.cancel();
        let _ = feed.await;
    }
}

/// A leader in a region this broker has no bridge to is refused with its own
/// reason, one a client can tell apart from a leader that is down; a bridge
/// to that region lets the request through.
#[tokio::test]
async fn a_leader_in_an_unbridged_region_is_refused_by_name() {
    let mut nodes = catalog();
    nodes.get_mut("broker-b").expect("broker-b").region = "eu-west-1".to_string();
    let owned: HashMap<ShardKey, ShardAssignment> = [(key(0), assignment(0, "broker-b", 3))]
        .into_iter()
        .collect();
    let dispatch_with = |regions: RegionRouter<String>| {
        let router = Arc::new(ShardRouter::new("broker-a", "us-west-2", regions));
        router.publish(routing_table_from(&owned, &nodes), &nodes);
        let ingress = IngressRouter::new(router);
        ingress.dispatch(&key(0))
    };

    let refused = dispatch_with(RegionRouter::new("us-west-2".to_string()));
    assert_eq!(
        refused,
        Dispatch::Unavailable(Reason::RegionNotRoutable {
            region: "eu-west-1".to_string()
        })
    );
    let Dispatch::Unavailable(reason) = refused else {
        unreachable!()
    };
    assert_eq!(reason.wire_name(), "region_not_routable");

    let bridged = dispatch_with(RegionRouter::with_bridges(
        "us-west-2".to_string(),
        [("us-west-2".to_string(), "eu-west-1".to_string())],
    ));
    assert!(matches!(bridged, Dispatch::Forward { .. }), "{bridged:?}");
}

/// **A pending set change is routed as the new set, with the control plane's
/// set kept beside it.** The leader ships to and fences the new followers, and
/// counts the set being left (the assignment's own, the leader included) for
/// its acknowledgements.
#[test]
fn a_pending_set_change_routes_the_new_set_and_keeps_the_one_being_left() {
    use crate::shards::watch::PendingSet;

    let mut pending = assignment(0, "broker-a", 6);
    pending.replicas = vec!["broker-b".to_string(), "broker-c".to_string()];
    pending.pending_set = Some(PendingSet {
        replicas: vec!["broker-b".to_string(), "broker-d".to_string()],
        generation: 6,
    });
    let owned: HashMap<ShardKey, ShardAssignment> =
        HashMap::from_iter([(pending.key.clone(), pending)]);
    let nodes: HashMap<String, NodeRef> = ["a", "b", "c", "d"]
        .into_iter()
        .map(|id| node(&format!("broker-{id}"), 7001, true))
        .map(|n| (n.node_id.clone(), n))
        .collect();

    let table = routing_table_from(&owned, &nodes);

    let route = table
        .get(&to_router_key(&key(0)))
        .expect("the shard is routed");
    let followers: Vec<&str> = route.replicas.iter().map(|n| n.node_id.as_str()).collect();
    assert_eq!(followers, ["broker-b", "broker-d"]);
    let change = route.pending.as_deref().expect("pending");
    assert_eq!(change.generation, 6);
    assert_eq!(change.leaving, ["broker-a", "broker-b", "broker-c"]);
}

/// **A shard is replicated whatever the node catalog says (#1845).** The
/// feed publishes routes before its first catalog read has succeeded. A
/// shard read as unreplicated acknowledges a `Quorum` write on its leader
/// alone, so a follower with no address must still count.
#[tokio::test]
async fn a_shard_whose_followers_have_no_address_is_still_replicated() {
    let mut led = assignment(0, "broker-a", 3);
    led.replicas = vec!["broker-b".to_string(), "broker-c".to_string()];
    let owned: HashMap<ShardKey, ShardAssignment> =
        HashMap::from_iter([(led.key.clone(), led.clone())]);
    let router = Arc::new(ShardRouter::new(
        "broker-a",
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let empty = HashMap::default();
    router.publish(routing_table_from(&owned, &empty), &empty);
    let ingress = IngressRouter::new(router);

    assert!(ingress.replicated(&key(0)));
    let route = ingress.route(&key(0)).expect("routed");
    let followers: Vec<&str> = route.replicas.iter().map(|n| n.node_id.as_str()).collect();
    assert_eq!(followers, ["broker-b", "broker-c"]);
}

/// Another engine running `key(0)`, which places its leader on `leader` and
/// holds a member here when `member` is set. Forwards like the Raft engine.
struct PlacedOn {
    leader: &'static str,
    member: bool,
}

impl EngineShards for PlacedOn {
    fn take<'a>(
        &'a self,
        _assignments: &'a mut HashMap<ShardKey, ShardAssignment>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>> {
        Box::pin(async { Taken::new() })
    }

    fn dispatch(
        &self,
        _key: &ShardKey,
        nodes: &dyn Fn(&str) -> Option<NodeAt>,
    ) -> Option<Dispatch> {
        Some(Dispatch::Forward {
            node_id: self.leader.to_string(),
            advertise_addr: nodes(self.leader)?.addr,
            generation: 0,
            incarnation: 0,
        })
    }

    fn holds(&self, _key: &ShardKey) -> bool {
        self.member
    }
}

/// An ingress router on `broker-a` (us-west-2) whose shard 0 another engine
/// runs as `engine` says, with `broker-b` in `b_region` and `b_live`.
fn engine_ingress(
    engine: impl EngineShards + 'static,
    b_region: &str,
    b_live: bool,
) -> IngressRouter {
    let mut nodes = catalog();
    let b = nodes.get_mut("broker-b").expect("broker-b");
    b.region = b_region.to_string();
    b.live = b_live;
    let router = Arc::new(ShardRouter::new(
        "broker-a",
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    router.publish(routing_table_from(&HashMap::default(), &nodes), &nodes);
    let ingress = IngressRouter::new(router);
    ingress.set_engine_shards(Arc::new(engine));
    ingress
}

fn subscribe_answer(ingress: &IngressRouter) -> Option<felix_wire::Message> {
    crate::serving::quic::handlers::redirect::redirect_for(
        Some(ingress),
        None,
        "t1",
        "ns",
        "orders",
        0,
        crate::shards::ShardKind::Stream,
        felix_wire::FEATURE_REDIRECT,
    )
}

/// **Another engine's leader in an unbridged region is refused as the
/// hybrid's is**, for a publish and a subscribe alike, instead of forwarded.
#[test]
fn another_engines_leader_in_an_unbridged_region_is_refused() {
    let engine = || PlacedOn {
        leader: "broker-b",
        member: false,
    };
    let refused = engine_ingress(engine(), "eu-west-1", true);
    assert_eq!(
        dispatch(Some(&refused), &StreamEngine::default(), &key(0)),
        Dispatch::Unavailable(Reason::RegionNotRoutable {
            region: "eu-west-1".to_string()
        })
    );
    let answer = subscribe_answer(&refused);
    assert!(
        matches!(&answer, Some(felix_wire::Message::Error { message, .. }) if message.contains("eu-west-1")),
        "{answer:?}"
    );

    let same_region = engine_ingress(engine(), "us-west-2", true);
    assert!(matches!(
        dispatch(Some(&same_region), &StreamEngine::default(), &key(0)),
        Dispatch::Forward { .. }
    ));
}

/// **A subscribe to a broker with no member of another engine's shard is
/// redirected to the placed leader**, as the hybrid redirects to the owner.
/// A member that has not heard its leader still refuses retryably, and a
/// placed leader the cluster reports down is refused rather than named.
#[test]
fn a_subscribe_without_a_member_is_redirected_to_the_placed_leader() {
    let redirected = engine_ingress(
        PlacedOn {
            leader: "broker-b",
            member: false,
        },
        "us-west-2",
        true,
    );
    let answer = subscribe_answer(&redirected);
    assert!(
        matches!(&answer, Some(felix_wire::Message::NotLeader { node_id, .. }) if node_id == "broker-b"),
        "{answer:?}"
    );

    let member = engine_ingress(
        PlacedOn {
            leader: "broker-b",
            member: true,
        },
        "us-west-2",
        true,
    );
    let answer = subscribe_answer(&member);
    assert!(
        matches!(&answer, Some(felix_wire::Message::Error { message, .. }) if message.contains("still opening")),
        "{answer:?}"
    );

    let down = engine_ingress(
        PlacedOn {
            leader: "broker-b",
            member: false,
        },
        "us-west-2",
        false,
    );
    let answer = subscribe_answer(&down);
    assert!(
        matches!(&answer, Some(felix_wire::Message::Error { message, .. }) if message.contains("not live")),
        "{answer:?}"
    );
}

/// A member left open on a broker placement moved `key(0)` off, hearing no
/// leader: what a member removed from its group sees. Routes to the placed
/// leader, `broker-b`, as the Raft engine does.
struct RemovedMember;

impl EngineShards for RemovedMember {
    fn take<'a>(
        &'a self,
        _assignments: &'a mut HashMap<ShardKey, ShardAssignment>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>> {
        Box::pin(async { Taken::new() })
    }

    fn dispatch(
        &self,
        _key: &ShardKey,
        nodes: &dyn Fn(&str) -> Option<NodeAt>,
    ) -> Option<Dispatch> {
        Some(Dispatch::Forward {
            node_id: "broker-b".to_string(),
            advertise_addr: nodes("broker-b")?.addr,
            generation: 0,
            incarnation: 0,
        })
    }
}

/// **A subscribe to a broker whose member placement moved off is redirected
/// to the placed leader.** The member hears no leader and may never again:
/// answering "not ready" would keep a client that enters here retrying here.
#[test]
fn a_subscribe_to_a_member_placed_elsewhere_is_redirected() {
    let ingress = engine_ingress(RemovedMember, "us-west-2", true);
    let answer = subscribe_answer(&ingress);
    assert!(
        matches!(&answer, Some(felix_wire::Message::NotLeader { node_id, .. }) if node_id == "broker-b"),
        "{answer:?}"
    );
}

/// A member of `key(0)` on this broker that follows `leader`, its group's
/// elected leader, and forwards to it when it may, as the Raft engine does.
struct FollowsElected {
    leader: &'static str,
}

impl EngineShards for FollowsElected {
    fn take<'a>(
        &'a self,
        _assignments: &'a mut HashMap<ShardKey, ShardAssignment>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>> {
        Box::pin(async { Taken::new() })
    }

    fn dispatch(
        &self,
        _key: &ShardKey,
        nodes: &dyn Fn(&str) -> Option<NodeAt>,
    ) -> Option<Dispatch> {
        Some(match nodes(self.leader) {
            Some(node) => Dispatch::Forward {
                node_id: self.leader.to_string(),
                advertise_addr: node.addr,
                generation: 3,
                incarnation: 0,
            },
            None => Dispatch::Unavailable(Reason::OwnerUnavailable(self.leader.to_string())),
        })
    }

    fn elected_leader(&self, _key: &ShardKey) -> Option<String> {
        Some(self.leader.to_string())
    }
}

/// Who Kafka `Metadata` names as `key(0)`'s leader on `ingress`.
fn kafka_placement(ingress: IngressRouter) -> felix_kafka::Placement {
    use felix_kafka::Cluster;
    let cluster = crate::serving::kafka::BrokerCluster::new(
        Arc::new(crate::serving::auth::BrokerAuth::new(
            "http://127.0.0.1:1".to_string(),
        )),
        Arc::new(StreamEngine::new(Some(Arc::new(ingress)))),
        None,
        "broker-a",
        "127.0.0.1:9092",
    )
    .expect("kafka cluster");
    cluster.placement(&felix_kafka::ShardRef {
        tenant_id: "t1",
        namespace: "ns",
        stream: "orders",
        shard: 0,
    })
}

/// **Kafka `Metadata` names the leader a member here follows, even where a
/// forward could not go (#3105).** Only the elected leader takes a Kafka
/// produce or fetch, and a Kafka client connects to it itself. A leader in a
/// region this broker does not forward to, or one this broker has no peer
/// address for, used to be answered `LEADER_NOT_AVAILABLE` for good. With no
/// member here, placement's leader is still named.
#[test]
fn kafka_metadata_names_the_elected_leader_a_forward_cannot_reach() {
    let remote = |leader: &str| felix_kafka::Placement::Remote {
        leader: leader.to_string(),
        replicas: Vec::new(),
    };
    let unbridged = engine_ingress(FollowsElected { leader: "broker-b" }, "eu-west-1", true);
    assert!(matches!(
        unbridged.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::RegionNotRoutable { .. })
    ));
    assert_eq!(kafka_placement(unbridged), remote("broker-b"));

    // The catalog has no peer address for broker-c.
    let unaddressed = engine_ingress(FollowsElected { leader: "broker-c" }, "us-west-2", true);
    assert!(matches!(
        unaddressed.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::OwnerUnavailable(_))
    ));
    assert_eq!(kafka_placement(unaddressed), remote("broker-c"));

    let reachable = engine_ingress(FollowsElected { leader: "broker-b" }, "us-west-2", true);
    assert_eq!(kafka_placement(reachable), remote("broker-b"));

    let no_member = engine_ingress(
        PlacedOn {
            leader: "broker-b",
            member: false,
        },
        "us-west-2",
        true,
    );
    assert_eq!(kafka_placement(no_member), remote("broker-b"));
}

/// The publish path's one dispatch gives what `dispatch_write` and then
/// `engine_dispatch` gave it as two: the same answer, and "another engine
/// runs it" exactly when the engine answers.
#[tokio::test]
async fn a_write_dispatch_names_the_engine_exactly_when_it_answers() {
    let routers = [
        ingress(&[assignment(0, "broker-a", 3)]),
        ingress(&[assignment(0, "broker-b", 2)]),
        ingress(&[]),
        engine_ingress(
            PlacedOn {
                leader: "broker-b",
                member: true,
            },
            "us-west-2",
            true,
        ),
        engine_ingress(
            PlacedOn {
                leader: "broker-b",
                member: true,
            },
            "eu-west-1",
            true,
        ),
    ];
    for (n, ingress) in routers.iter().enumerate() {
        let expected = ingress.dispatch_write(&key(0));
        let expected_engine = ingress.engine_dispatch(&key(0)).is_some();
        let (dispatch, other_engine) = ingress.dispatch_write_engine(&key(0));
        assert_eq!(dispatch, expected, "router {n}");
        assert_eq!(other_engine, expected_engine, "router {n}");
    }
    assert!(routers[3].engine_dispatch(&key(0)).is_some());
}

/// **Only stream shards are taken for the memory groups.** A cache shard is
/// left in the feed for the engine that runs it.
#[test]
fn taking_in_memory_shards_leaves_cache_shards_in_the_feed() {
    let assignment = |kind| {
        let mut assignment = crate::test_support::memory_groups::ticks_on("broker-a", 5);
        assignment.key.kind = kind;
        assignment
    };
    let stream = assignment(ShardKind::Stream);
    let cache = assignment(ShardKind::Cache);
    let mut fed: HashMap<ShardKey, _> = [stream.clone(), cache.clone()]
        .into_iter()
        .map(|a| (a.key.clone(), a))
        .collect();
    let taken = super::take_stream_shards(&mut fed);
    assert_eq!(taken.keys().collect::<Vec<_>>(), vec![&stream.key]);
    assert_eq!(fed.keys().collect::<Vec<_>>(), vec![&cache.key]);
}

/// **Before the routing feed publishes its first snapshot, an unknown shard is
/// `not_ready`, not `not_assigned` (#4135).** A client waits out `not_ready`
/// across a broker restart instead of giving up after a few `not_assigned`
/// attempts. Once the first publish lands, a truly unassigned shard answers
/// `not_assigned`.
#[test]
fn a_router_awaiting_its_first_publish_answers_not_ready_not_not_assigned() {
    let router = Arc::new(felix_router::ShardRouter::new(
        "broker-a",
        "us-west-2",
        felix_router::RegionRouter::new("us-west-2".to_string()),
    ));
    let ingress = IngressRouter::new_awaiting_feed(router);
    assert!(!ingress.routes_published());
    assert_eq!(
        ingress.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::NotReady)
    );
    assert_eq!(
        ingress.dispatch_write(&key(0)),
        Dispatch::Unavailable(Reason::NotReady)
    );

    // First publish lands with an empty table: genuinely unassigned shards now
    // answer `not_assigned`.
    ingress.publish(felix_router::RoutingTable::default(), &HashMap::default());
    assert!(ingress.routes_published());
    assert_eq!(
        ingress.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::NotAssigned)
    );
}

/// **Kafka `Metadata` and `replicated()` read Raft engine placement (#4004).**
/// A broker with no member of a Raft shard still names placement's leader when
/// that leader sits in an unbridged region, reports the shard's replica set,
/// and reports `replicated() == true` when placement has replicas besides the
/// leader.
#[test]
fn kafka_metadata_and_replicated_read_raft_engine_placement() {
    struct PlacedWithReplicas {
        placement: EnginePlacement,
        elected: Option<&'static str>,
    }

    impl EngineShards for PlacedWithReplicas {
        fn take<'a>(
            &'a self,
            _assignments: &'a mut HashMap<ShardKey, ShardAssignment>,
        ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>> {
            Box::pin(async { Taken::new() })
        }

        fn dispatch(
            &self,
            _key: &ShardKey,
            nodes: &dyn Fn(&str) -> Option<NodeAt>,
        ) -> Option<Dispatch> {
            let target = self.elected.unwrap_or(self.placement.leader.as_str());
            Some(match nodes(target) {
                Some(node) => Dispatch::Forward {
                    node_id: target.to_string(),
                    advertise_addr: node.addr,
                    generation: self.placement.generation,
                    incarnation: 0,
                },
                None => Dispatch::Unavailable(Reason::OwnerUnavailable(target.to_string())),
            })
        }

        fn placement(&self, _key: &ShardKey) -> Option<EnginePlacement> {
            Some(self.placement.clone())
        }

        fn elected_leader(&self, _key: &ShardKey) -> Option<String> {
            self.elected.map(str::to_string)
        }
    }

    // No local member, placement leader in an unbridged region: dispatch says
    // RegionNotRoutable, yet Kafka Metadata still names the leader and replicas.
    let unbridged = engine_ingress(
        PlacedWithReplicas {
            placement: EnginePlacement {
                generation: 4,
                leader: "broker-b".to_string(),
                replicas: vec!["broker-c".to_string(), "broker-d".to_string()],
                draining: false,
                successor: None,
            },
            elected: None,
        },
        "eu-west-1",
        true,
    );
    assert!(unbridged.route(&key(0)).is_none());
    assert!(unbridged.replicated(&key(0)));
    assert!(matches!(
        unbridged.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::RegionNotRoutable { .. })
    ));
    assert_eq!(
        kafka_placement(unbridged),
        felix_kafka::Placement::Remote {
            leader: "broker-b".to_string(),
            replicas: vec!["broker-c".to_string(), "broker-d".to_string()],
        }
    );

    // When Raft elects a broker other than placement's leader, replicas still
    // carry placement's leader and omit the elected leader.
    let failover = engine_ingress(
        PlacedWithReplicas {
            placement: EnginePlacement {
                generation: 4,
                leader: "broker-a".to_string(),
                replicas: vec!["broker-b".to_string(), "broker-c".to_string()],
                draining: false,
                successor: None,
            },
            elected: Some("broker-b"),
        },
        "us-west-2",
        true,
    );
    assert_eq!(
        kafka_placement(failover),
        felix_kafka::Placement::Remote {
            leader: "broker-b".to_string(),
            replicas: vec!["broker-a".to_string(), "broker-c".to_string()],
        }
    );

    // Single-replica Raft shard is not reported as replicated.
    let rf1 = engine_ingress(
        PlacedWithReplicas {
            placement: EnginePlacement {
                generation: 1,
                leader: "broker-b".to_string(),
                replicas: Vec::new(),
                draining: false,
                successor: None,
            },
            elected: None,
        },
        "us-west-2",
        true,
    );
    assert!(!rf1.replicated(&key(0)));
}
