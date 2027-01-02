//! A tenant key retire end to end, against the real control-plane router:
//! rotate, rewrap, report the census, retire, drop, and restart.
use std::time::Duration;

use felix_controlplane_service::api::types::{FeatureFlags, Region};
use felix_controlplane_service::api::{AppState, build_router};
use felix_controlplane_service::auth::felix_token;
use felix_controlplane_service::config::NodeLivenessConfig;
use felix_controlplane_service::model::{Node, NodeLifecycle, NodeSpec, NodeStatus};
use felix_controlplane_service::store::{MetadataStore, StoreConfig};
use felix_storage::encryption::KeyringSource;

use super::*;
use crate::cluster::credential::NodeCredential;
use crate::cluster::tenant_keys::census_report::{Reporter, body};

pub(super) const TENANT: &str = "t1";
const NODE: &str = "broker-e";

pub(super) struct ControlPlane {
    pub(super) store: Arc<MetadataStore>,
    pub(super) base_url: String,
    pub(super) client: reqwest::Client,
    pub(super) liveness: NodeLivenessConfig,
    pub(super) wakes: Arc<felix_controlplane_service::cluster::placement::PlacementWakes>,
    keys: felix_token::TenantSigningKeys,
}

impl ControlPlane {
    pub(super) async fn start(root: &LocalCustody) -> Self {
        let store = Arc::new(MetadataStore::in_memory(StoreConfig {
            changes_limit: 1000,
            change_retention_max_rows: Some(1000),
        }));
        store
            .create_tenant(felix_controlplane_service::model::Tenant {
                tenant_id: TENANT.to_string(),
                display_name: "T1".to_string(),
            })
            .await
            .expect("tenant");
        let keys = felix_controlplane_service::auth::keys::generate_signing_keys().expect("keys");
        store
            .set_tenant_signing_keys(TENANT, keys.clone())
            .await
            .expect("keys");
        // The control plane holds only the root's public half.
        let public: Arc<dyn KeyCustody> =
            Arc::new(LocalCustody::from_public_file_bytes(&root.public_file_bytes()).unwrap());
        let liveness = NodeLivenessConfig {
            heartbeat_interval_ms: 1_000,
            expiry_timeout_ms: 60_000,
            regrant_margin_ms: None,
            sweep_interval_ms: 60_000,
            shard_reconcile_interval_ms: 60_000,
        };
        let wakes = Arc::default();
        let state = AppState {
            region: Region {
                region_id: "us-west-2".to_string(),
                display_name: "Test".to_string(),
            },
            api_version: "v1".to_string(),
            features: FeatureFlags {
                durable_storage: store.is_durable(),
                tiered_storage: false,
                bridges: false,
            },
            store: Arc::clone(&store),
            oidc_validator: felix_controlplane_service::auth::oidc::UpstreamOidcValidator::default(
            ),
            bootstrap_enabled: false,
            bootstrap_tokens: Vec::new(),
            operator_token_digests: Vec::new(),
            node_liveness: liveness.clone(),
            readiness: Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
                Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
            )),
            in_flight: Default::default(),
            placement_wakes: Arc::clone(&wakes),
            move_policy: Default::default(),
            new_cluster: Default::default(),
            audit: Default::default(),
            encryption_root: Some(public),
            stream_limits: Default::default(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let router = build_router(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, router.into_make_service()).await;
        });
        Self {
            store,
            base_url: format!("http://{addr}"),
            liveness,
            wakes,
            client: crate::cluster::controlplane_client::build().unwrap(),
            keys,
        }
    }

    pub(super) fn token(&self, scopes: &[&str]) -> String {
        felix_token::mint_token_for(
            &self.keys,
            TENANT,
            "p:test",
            scopes.iter().map(|scope| (*scope).to_string()).collect(),
            Duration::from_secs(900),
            felix_token::CONTROLPLANE_AUDIENCE,
        )
        .expect("token")
    }

    async fn call(&self, method: reqwest::Method, path: &str, token: &str) -> reqwest::Response {
        self.client
            .request(method, format!("{}{path}", self.base_url))
            .bearer_auth(token)
            .send()
            .await
            .expect("request")
    }

    pub(super) async fn rotate(&self) {
        let manager = self.token(&["tenant.manage:tenant:t1"]);
        let response = self
            .call(
                reqwest::Method::POST,
                "/v1/tenants/t1/encryption-keys",
                &manager,
            )
            .await;
        assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    }
}

/// Rotate, rewrap every keyring at rest and open, report the census,
/// retire the old version, and restart: every shard still opens, the
/// broker no longer holds the retired version, and neither the control
/// plane nor the broker's copy keeps its sealed form.
#[tokio::test]
async fn a_version_retired_after_rotation_and_rewrap_leaves_every_shard_opening() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let root_bytes = root.file_bytes().unwrap();
    let cp = ControlPlane::start(&root).await;
    cp.rotate().await;
    let old = cp.store.get_tenant_encryption_keys(TENANT).await.unwrap();
    let old_kid = old.current.clone();
    let old_sealed = old.keys[0].sealed.clone();

    let mut node = Node {
        node_id: NODE.to_string(),
        spec: NodeSpec {
            advertise_addr: "10.0.0.9:7901".to_string(),
            client_addr: None,
            kafka_addr: None,
            region: "us-west-2".to_string(),
            zone: None,
            labels: Default::default(),
            capacity: Default::default(),
        },
        status: NodeStatus {
            lifecycle: NodeLifecycle::Live,
            last_heartbeat_at_millis: 1,
            registered_at_millis: 1,
            incarnation: 0,
            features: crate::config::reported_features(),
            storage_id: Some("e".repeat(32)),
        },
    };
    assert!(
        node.status
            .features
            .contains(felix_common::fleet::TENANT_KEY_RETIRE.name())
    );
    node = cp.store.register_node(node).await.unwrap();

    // The broker: no seal context binds a cluster for a store with no group.
    let broker_token = cp.token(&["node.view:cluster:*", "node.manage:node:broker-e"]);
    let source = Source {
        client: cp.client.clone(),
        base_url: cp.base_url.clone(),
        credential: Some(NodeCredential::new(broker_token)),
        root: dir.path().to_owned(),
    };
    let custody =
        || -> Arc<dyn KeyCustody> { Arc::new(LocalCustody::from_file_bytes(&root_bytes).unwrap()) };
    let broker = Arc::new({
        let store = TenantKeyStore::new(custody(), "");
        store.seal_when(|| true);
        store
    });
    let mut answers = load(&broker, &source).await.unwrap();
    let shards = Arc::new(KeyringSource::new("", Arc::clone(&broker) as _));
    broker.rewrap(Arc::clone(&shards));
    let names = ["a", "b", "c"];
    let mut open = Vec::new();
    for name in names {
        open.push(
            shards
                .open(&dir.path().join(name), TENANT)
                .unwrap()
                .unwrap(),
        );
    }
    let old_id = open[0].wrapped_to().unwrap();
    assert_eq!(old_id.to_string(), old_kid);
    // `a` and `b` close; `c` stays open.
    let kept_open = open.pop().unwrap();
    drop(open);

    cp.rotate().await;
    refresh(&mut answers, &source).await.unwrap();
    broker.rewrap_open_shards();
    broker.rewrap_at_rest(&[dir.path().to_path_buf()], &|| false);
    let new_kid = cp
        .store
        .get_tenant_encryption_keys(TENANT)
        .await
        .unwrap()
        .current;
    assert_eq!(
        kept_open.wrapped_to().map(|id| id.to_string()),
        Some(new_kid.clone())
    );

    let operator = cp.token(&["tenant.manage:cluster:*"]);
    let retire = format!("/v1/tenants/t1/encryption-keys/{old_kid}");
    let response = cp.call(reqwest::Method::DELETE, &retire, &operator).await;
    assert_eq!(
        response.status(),
        reqwest::StatusCode::CONFLICT,
        "no census yet"
    );

    // The census, as the reporter sends it.
    take_census(&broker, &[dir.path().to_path_buf()]).await;
    let report = broker.status.report().census.expect("a census");
    assert!(report.complete, "{report:?}");
    let reporter = Reporter {
        client: cp.client.clone(),
        base_url: cp.base_url.clone(),
        credential: None,
        node_id: NODE.to_string(),
        registration: Box::new(|| None),
        storage_id: node.status.storage_id.clone(),
    };
    let sent = body(
        &report,
        (node.status.incarnation, node.status.registered_at_millis),
        &reporter,
    )
    .expect("a keys_seq");
    let response = cp
        .client
        .put(format!("{}/v1/nodes/{NODE}/tenant-key-census", cp.base_url))
        .bearer_auth(cp.token(&["node.manage:node:broker-e"]))
        .json(&sent)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success(), "{}", response.status());

    let response = cp.call(reqwest::Method::DELETE, &retire, &operator).await;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let after = cp.store.get_tenant_encryption_keys(TENANT).await.unwrap();
    assert_eq!(after.retired[0].kid, old_kid);
    let exported = felix_controlplane_service::store::export::export_state_from(&cp.store)
        .await
        .unwrap();
    let everything = serde_json::to_string(&exported).unwrap();
    assert!(
        !everything.contains(&old_sealed),
        "the control plane keeps no sealed form"
    );

    // The broker hears of it, and its next census drops the version.
    refresh(&mut answers, &source).await.unwrap();
    assert!(
        broker.by_id(TENANT, old_id).is_some(),
        "kept until a census"
    );
    take_census(&broker, &[dir.path().to_path_buf()]).await;
    assert!(
        broker.by_id(TENANT, old_id).is_none(),
        "the retired version is dropped"
    );
    refresh(&mut answers, &source).await.unwrap();
    let copy = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
    assert!(!copy.contains(&old_kid), "the copy leaves it out");
    drop(kept_open);

    // A restart with the control plane down opens every shard from the copy.
    let restarted = Arc::new({
        let store = TenantKeyStore::new(custody(), "");
        store.seal_when(|| true);
        store
    });
    let down = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = format!("http://{}", down.local_addr().unwrap());
    drop(down);
    load(&restarted, &super::source(dead, dir.path()))
        .await
        .unwrap();
    let shards = KeyringSource::new("", Arc::clone(&restarted) as _);
    for name in names {
        let shard = shards
            .open(&dir.path().join(name), TENANT)
            .unwrap()
            .unwrap();
        assert_eq!(
            shard.wrapped_to().map(|id| id.to_string()),
            Some(new_kid.clone()),
            "{name}"
        );
    }
}
