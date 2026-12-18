//! A stream whose tenant's key is unavailable does not hold up the rest.

use super::*;
use felix_keys::{HybridPrivateKey, KeyId};
use felix_storage::encryption::{KeyringSource, Keyrings, TenantKeys, TenantStatus};
use std::sync::atomic::AtomicBool;

/// Tenant `a` is unknown until `resolved`, then encrypts; the rest are
/// plaintext.
struct Resolves {
    key: StdArc<HybridPrivateKey>,
    resolved: StdArc<AtomicBool>,
}

impl TenantKeys for Resolves {
    fn status(&self, tenant: &str) -> TenantStatus {
        if tenant != "a" {
            TenantStatus::Plaintext
        } else if self.resolved.load(Ordering::SeqCst) {
            TenantStatus::Encrypts(StdArc::clone(&self.key))
        } else {
            TenantStatus::Unknown
        }
    }

    fn current(&self, tenant: &str) -> Option<StdArc<HybridPrivateKey>> {
        (tenant == "a").then(|| StdArc::clone(&self.key))
    }

    fn by_id(&self, tenant: &str, _: KeyId) -> Option<StdArc<HybridPrivateKey>> {
        (tenant == "a").then(|| StdArc::clone(&self.key))
    }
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

#[tokio::test]
async fn a_stream_with_an_unavailable_key_does_not_block_others_and_is_applied_later() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let resolved = StdArc::new(AtomicBool::new(false));
    let tenants = Resolves {
        key: StdArc::new(HybridPrivateKey::generate()?),
        resolved: StdArc::clone(&resolved),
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
        .route("/v1/namespaces/changes", get(empty))
        .route("/v1/caches/changes", get(empty))
        .route("/v1/streams/changes", get(empty));
    let (addr, shutdown_tx, handle) = serve_router(router).await?;
    let source = HttpSource::new(build_test_client()?, format!("http://{addr}"));

    let mut state = SyncState::new();
    sync_into(&broker, &source, None, &mut state).await?;
    assert!(
        state.is_seeded(),
        "one tenant's key must not hold readiness"
    );
    assert!(
        broker.stream_exists("b", "ns", "orders").await,
        "the other tenant's stream"
    );
    assert!(!broker.stream_exists("a", "ns", "orders").await);

    resolved.store(true, Ordering::SeqCst);
    sync_into(&broker, &source, None, &mut state).await?;
    assert!(
        broker.stream_exists("a", "ns", "orders").await,
        "applied once its key arrived"
    );
    assert!(state.parked.is_empty());

    let _ = shutdown_tx.send(());
    let _ = handle.await;
    Ok(())
}
