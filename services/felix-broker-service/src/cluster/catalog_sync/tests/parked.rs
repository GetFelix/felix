//! A stream whose tenant's key is unavailable does not hold up the rest.

use super::*;
use felix_keys::{HybridPrivateKey, KeyId};
use felix_storage::encryption::{KeyringSource, Keyrings, TenantKeys, TenantStatus, Wait, WrapKey};
use std::sync::atomic::AtomicBool;

/// Tenant `a` is unknown until `resolved`, then encrypts; the rest are
/// plaintext.
struct Resolves {
    key: StdArc<HybridPrivateKey>,
    resolved: StdArc<AtomicBool>,
    /// How many times tenant `a`'s status was read.
    reads: StdArc<AtomicUsize>,
}

impl TenantKeys for Resolves {
    fn status(&self, tenant: &str) -> TenantStatus {
        if tenant == "a" {
            self.reads.fetch_add(1, Ordering::SeqCst);
        }
        if tenant != "a" {
            TenantStatus::Plaintext
        } else if self.resolved.load(Ordering::SeqCst) {
            TenantStatus::Encrypts
        } else {
            TenantStatus::Unknown
        }
    }

    fn open_plaintext_action(
        &self,
        tenant: &str,
    ) -> felix_storage::encryption::OpenPlaintextAction {
        if tenant == "a" && self.resolved.load(Ordering::SeqCst) {
            felix_storage::encryption::OpenPlaintextAction::Seal
        } else {
            felix_storage::encryption::OpenPlaintextAction::Keep
        }
    }

    fn wrap_key(&self, tenant: &str, from: Option<KeyId>) -> WrapKey {
        if tenant != "a" {
            WrapKey::Never
        } else if !self.resolved.load(Ordering::SeqCst) {
            WrapKey::NotYet(Wait::Status)
        } else if from == Some(self.key.public_key().id()) {
            WrapKey::Already
        } else {
            WrapKey::This(StdArc::clone(&self.key))
        }
    }

    fn by_id(&self, tenant: &str, _: KeyId) -> Option<StdArc<HybridPrivateKey>> {
        (tenant == "a").then(|| StdArc::clone(&self.key))
    }

    fn tenant_of(&self, id: KeyId) -> Option<String> {
        (id == self.key.public_key().id()).then(|| "a".to_owned())
    }

    fn rewrap_failed(&self, _: &str) {}
}

fn durable(tenant: &str) -> Stream {
    Stream::of(
        tenant,
        "ns",
        "orders",
        &StreamMetadata {
            durable: true,
            shards: 1,
            ..Default::default()
        },
    )
}

/// A broker whose tenant `a` is unknown until `resolved`, a control plane
/// listing `a` and `b` streams, and the flag that makes it delete `a`'s
/// namespace.
struct Fixture {
    broker: Arc<Broker>,
    resolved: StdArc<AtomicBool>,
    reads: StdArc<AtomicUsize>,
    delete_namespace: StdArc<AtomicBool>,
    source: HttpSource,
    stop: tokio::sync::oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

async fn fixture() -> Result<Fixture> {
    let dir = tempfile::tempdir()?;
    let resolved = StdArc::new(AtomicBool::new(false));
    let reads = StdArc::new(AtomicUsize::new(0));
    let tenants = Resolves {
        key: StdArc::new(HybridPrivateKey::generate()?),
        resolved: StdArc::clone(&resolved),
        reads: StdArc::clone(&reads),
    };
    let config = felix_storage::log::LogConfig {
        fsync_mode: felix_storage::log::FsyncMode::None,
        preallocate_segments: false,
        keyrings: Some(Keyrings::new(KeyringSource::new(
            "cluster",
            StdArc::new(tenants),
        ))),
        ..Default::default()
    };
    let storage = felix_broker::DurableStorage::open(dir.path().join("streams"), config)?;
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()).with_durable_storage(storage));

    let empty = || async { Json(serde_json::json!({ "items": [], "next_seq": 1 })) };
    let streams = serde_json::json!({
        "items": [durable("a"), durable("b")],
        "next_seq": 1,
    });
    let delete_namespace = StdArc::new(AtomicBool::new(false));
    let deleting = StdArc::clone(&delete_namespace);
    let router = Router::new()
        .route("/v1/tenants/snapshot", get(empty))
        .route("/v1/namespaces/snapshot", get(empty))
        .route("/v1/caches/snapshot", get(empty))
        .route(
            "/v1/streams/snapshot",
            get(move || {
                let streams = streams.clone();
                async move { Json(streams) }
            }),
        )
        .route("/v1/tenants/changes", get(empty))
        .route(
            "/v1/namespaces/changes",
            get(move || {
                let deleting = StdArc::clone(&deleting);
                async move {
                    let items = if deleting.load(Ordering::SeqCst) {
                        serde_json::json!([{
                            "op": "deleted",
                            "key": { "tenant_id": "a", "namespace": "ns" },
                            "namespace": null,
                            "seq": null,
                        }])
                    } else {
                        serde_json::json!([])
                    };
                    Json(serde_json::json!({ "items": items, "next_seq": 1 }))
                }
            }),
        )
        .route("/v1/caches/changes", get(empty))
        .route("/v1/streams/changes", get(empty));
    let (addr, stop, handle) = serve_router(router).await?;
    Ok(Fixture {
        broker,
        resolved,
        reads,
        delete_namespace,
        source: HttpSource::new(build_test_client()?, format!("http://{addr}")),
        stop,
        handle,
        _dir: dir,
    })
}

impl Fixture {
    async fn finish(self) {
        let _ = self.stop.send(());
        let _ = self.handle.await;
    }
}

#[tokio::test]
async fn a_stream_with_an_unavailable_key_does_not_block_others_and_is_applied_later() -> Result<()>
{
    let fixture = fixture().await?;
    let mut state = SyncState::new();
    sync_into(&fixture.broker, &fixture.source, None, &mut state).await?;
    assert!(
        state.is_seeded(),
        "one tenant's key must not hold readiness"
    );
    assert!(fixture.broker.stream_exists("b", "ns", "orders").await);
    assert!(!fixture.broker.stream_exists("a", "ns", "orders").await);
    let lookup = fixture.broker.resolve_stream_handle("a", "ns", "orders", 0);
    assert!(
        matches!(
            lookup.await,
            Err(felix_broker::BrokerError::TenantKeyUnavailable(_))
        ),
        "a listed stream reads as one that does not exist"
    );

    fixture.resolved.store(true, Ordering::SeqCst);
    sync_into(&fixture.broker, &fixture.source, None, &mut state).await?;
    assert!(fixture.broker.stream_exists("a", "ns", "orders").await);
    assert!(fixture.broker.parked_streams().is_empty());
    fixture.finish().await;
    Ok(())
}

#[tokio::test]
async fn a_namespace_delete_drops_the_streams_parked_under_it() -> Result<()> {
    let fixture = fixture().await?;
    let mut state = SyncState::new();
    sync_into(&fixture.broker, &fixture.source, None, &mut state).await?;
    assert_eq!(fixture.broker.parked_streams().len(), 1);

    fixture.delete_namespace.store(true, Ordering::SeqCst);
    fixture.resolved.store(true, Ordering::SeqCst);
    sync_into(&fixture.broker, &fixture.source, None, &mut state).await?;
    assert!(fixture.broker.parked_streams().is_empty());
    assert!(
        !fixture.broker.stream_exists("a", "ns", "orders").await,
        "a stream opened under a namespace the control plane deleted"
    );
    fixture.finish().await;
    Ok(())
}

#[tokio::test]
async fn streams_parked_by_a_reseed_are_not_retried_in_the_same_pass() -> Result<()> {
    let fixture = fixture().await?;
    let mut state = SyncState::new();
    sync_into(&fixture.broker, &fixture.source, None, &mut state).await?;
    let seeding = fixture.reads.swap(0, Ordering::SeqCst);
    // A pass with nothing new retries the parked stream once.
    sync_into(&fixture.broker, &fixture.source, None, &mut state).await?;
    let retrying = fixture.reads.load(Ordering::SeqCst);
    assert_eq!(seeding, retrying, "the seeding pass retried what it parked");
    fixture.finish().await;
    Ok(())
}

/// The broker hears that a tenant encrypts before the stream or cache listed
/// beside it is registered, from a snapshot and from a change page.
#[tokio::test]
async fn a_tenant_named_as_encrypting_is_told_before_its_items_are_registered() -> Result<()> {
    let page = |item: serde_json::Value, tenant: &str| serde_json::json!({ "items": [item], "next_seq": 1, "encrypting_tenants": [tenant] });
    let cache = |tenant: &str| {
        serde_json::json!({
            "tenant_id": tenant, "namespace": "ns", "cache": "c", "display_name": "c",
        })
    };
    let change = |tenant: &str, name: &str, what: &str, item: serde_json::Value| {
        let mut change = serde_json::json!({
            "op": "created", "seq": 0,
            "key": { "tenant_id": tenant, "namespace": "ns" },
        });
        change["key"][what] = name.into();
        change[what] = item;
        change
    };
    let bodies = [
        ("/v1/caches/snapshot", page(cache("a"), "a")),
        (
            "/v1/streams/snapshot",
            page(serde_json::to_value(durable("b"))?, "b"),
        ),
        (
            "/v1/caches/changes",
            page(change("c", "c", "cache", cache("c")), "c"),
        ),
        (
            "/v1/streams/changes",
            page(
                change("d", "orders", "stream", serde_json::to_value(durable("d"))?),
                "d",
            ),
        ),
    ];
    let empty = || async { Json(serde_json::json!({ "items": [], "next_seq": 0 })) };
    let mut router = Router::new()
        .route("/v1/tenants/snapshot", get(empty))
        .route("/v1/namespaces/snapshot", get(empty))
        .route("/v1/tenants/changes", get(empty))
        .route("/v1/namespaces/changes", get(empty));
    for (path, body) in bodies {
        router = router.route(
            path,
            get(move || {
                let body = body.clone();
                async move { Json(body) }
            }),
        );
    }
    let (addr, stop, handle) = serve_router(router).await?;
    // A scope is registered with its first item, so a tenant already
    // registered when it is named was named too late.
    let events: StdArc<std::sync::Mutex<Vec<String>>> = StdArc::default();
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.on_tenant_added({
        let events = StdArc::clone(&events);
        move |tenant| events.lock().unwrap().push(format!("added {tenant}"))
    });
    broker.on_tenant_encrypts({
        let events = StdArc::clone(&events);
        move |tenant, _| events.lock().unwrap().push(format!("encrypts {tenant}"))
    });
    let source = HttpSource::new(build_test_client()?, format!("http://{addr}"));
    let mut state = SyncState::new();
    sync_into(&broker, &source, None, &mut state).await?;
    let events = events.lock().unwrap().clone();
    for tenant in ["a", "b", "c", "d"] {
        let at = |what: &str| {
            events
                .iter()
                .position(|event| *event == format!("{what} {tenant}"))
        };
        let (named, added) = (at("encrypts"), at("added"));
        assert!(named.is_some() && added.is_some(), "{tenant}: {events:?}");
        assert!(named < added, "{tenant}: {events:?}");
    }
    let _ = stop.send(());
    let _ = handle.await;
    Ok(())
}

/// A broker that starts from its saved view with the control plane down
/// parks a stream whose tenant's key is unavailable, and the first snapshot
/// forgets one it does not list.
#[tokio::test]
async fn a_stream_from_the_saved_view_is_parked_until_the_snapshot_settles_it() -> Result<()> {
    let fixture = fixture().await?;
    let mut dropped = durable("a");
    dropped.stream = "dropped".to_string();
    let catalog = crate::cluster::controlplane_view::Catalog {
        streams: vec![durable("a"), dropped],
        ..Default::default()
    };
    let mut state = SyncState::new();
    state.provisional = seed_provisional(&fixture.broker, &catalog).await;
    for stream in ["orders", "dropped"] {
        let lookup = fixture.broker.resolve_stream_handle("a", "ns", stream, 0);
        assert!(
            matches!(
                lookup.await,
                Err(felix_broker::BrokerError::TenantKeyUnavailable(_))
            ),
            "{stream}"
        );
    }

    sync_into(&fixture.broker, &fixture.source, None, &mut state).await?;
    let parked = fixture.broker.parked_streams();
    let names: Vec<_> = parked.iter().map(|(_, _, stream, _)| stream).collect();
    assert_eq!(names, ["orders"]);
    fixture.finish().await;
    Ok(())
}
