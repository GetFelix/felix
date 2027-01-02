//! The control plane the harness runs.
//!
//! In process, on a real TCP port, so the brokers it starts reach it over HTTP
//! exactly as they would in a deployment. It is in process for one reason: a
//! broker needs a credential, and the only way to obtain one today is an OIDC
//! token exchange against a real identity provider. Holding the store here lets
//! the harness mint node and client tokens directly with the tenant's signing
//! keys — the same thing `services/felix-broker-service/tests/membership_lifecycle.rs` does,
//! and the same reason.
//!
//! The consequence is worth stating plainly: **the control plane is not under
//! test as a process.** Its router, store, placement, and HTTP contract all are.
//! What is not exercised is its `main`, its own configuration, and its shutdown.
//!
//! It runs on its own multi-thread runtime rather than the test's. Broker
//! leases are renewed only by heartbeats answered within a few hundred
//! milliseconds, and a test's runtime (often single-threaded) also drives every
//! client the test opens, so sharing it lets test load lapse a lease.
pub(crate) mod group;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use felix_controlplane_service::api::types::{FeatureFlags, Region};
use felix_controlplane_service::api::{AppState, build_router};
use felix_controlplane_service::auth::felix_token::TenantSigningKeys;
use felix_controlplane_service::config::NodeLivenessConfig;
use felix_controlplane_service::store::memory::InMemoryStore;
use felix_controlplane_service::store::{MetadataStore, StoreConfig};
use tokio_util::sync::CancellationToken;

use crate::credentials::{Credentials, TOKEN_TTL};
use crate::ports;

/// `policy` without the settle window. A test starts the brokers it wants
/// before it places, so a wall-clock wait for more would only make a test
/// that places on fewer than a stream's factor slower and timing-dependent.
fn unsettled(
    policy: felix_controlplane_service::cluster::placement::MovePolicy,
) -> felix_controlplane_service::cluster::placement::MovePolicy {
    felix_controlplane_service::cluster::placement::MovePolicy {
        settle_millis: None,
        ..policy
    }
}

/// Liveness tuned for a harness: brokers are local, so a lapsed heartbeat means
/// a broker that actually stopped rather than a slow network. Short windows make
/// a stopped broker observable in seconds instead of tens of seconds, which is
/// what failure tests wait on.
/// [`ClusterConfig::node_expiry`](crate::ClusterConfig::node_expiry) replaces
/// the expiry.
pub(crate) const LIVENESS: NodeLivenessConfig = NodeLivenessConfig {
    heartbeat_interval_ms: 200,
    expiry_timeout_ms: 1_000,
    regrant_margin_ms: None,
    sweep_interval_ms: 100,
    // Placement is driven explicitly by the harness, so this only matters as a
    // backstop for anything the harness does not step itself.
    shard_reconcile_interval_ms: 500,
};

/// How long [`Runtime::stop`] waits for the runtime's threads to exit.
const RUNTIME_STOP: Duration = Duration::from_secs(5);

/// The control plane runtime's worker threads. [`ControlPlane::pause`] holds
/// every one of them.
const WORKERS: usize = 2;

/// A running control plane, and the keys to mint credentials against it.
pub struct ControlPlane {
    pub base_url: String,
    /// The store the harness reads and writes through. In metadata group
    /// mode it is an empty placeholder, not the group: go through
    /// `live_store`, which follows the members as they are killed and restarted.
    pub store: Arc<felix_controlplane_service::store::MetadataStore>,
    /// The in-memory store behind `store`, kept for [`Self::stop`]. `None`
    /// when the control plane is a metadata group.
    memory: Option<Arc<MetadataStore>>,
    group: Option<Arc<group::Group>>,
    keys: TenantSigningKeys,
    placement_wakes: Arc<felix_controlplane_service::cluster::placement::PlacementWakes>,
    liveness: NodeLivenessConfig,
    /// The interval [`Self::run_placement`] was given, so a restart runs
    /// placement again: the reconciler stops with the instance it ran on.
    placement: std::sync::Mutex<Option<Duration>>,
    shutdown: CancellationToken,
    task: tokio::task::JoinHandle<()>,
    runtime: Runtime,
    pause: PauseHandle,
}

/// Lets a paused runtime go when the control plane is dropped, as after a
/// test panics: a held worker would otherwise never exit.
#[derive(Default)]
struct PauseHandle(Arc<Pause>);

impl Drop for PauseHandle {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// Whether the runtime is paused, and how many workers are held.
#[derive(Default)]
struct Pause {
    state: std::sync::Mutex<(bool, usize)>,
    changed: std::sync::Condvar,
}

impl Pause {
    fn release(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.0 = false;
        self.changed.notify_all();
    }
}

impl ControlPlane {
    /// Start the control plane, holding the signing keys it will issue against.
    pub async fn start(tenant_id: &str) -> Result<Self> {
        Self::start_with(tenant_id, LIVENESS, None).await
    }

    /// [`Self::start`] with its own liveness timings, as the shard engine
    /// `engine` when one is given.
    pub(crate) async fn start_with(
        tenant_id: &str,
        liveness: NodeLivenessConfig,
        engine: Option<&str>,
    ) -> Result<Self> {
        crate::cluster::capture_control_plane();
        let mut state = InMemoryStore::new(StoreConfig {
            changes_limit: felix_controlplane_service::config::DEFAULT_CHANGES_LIMIT,
            change_retention_max_rows: Some(10_000),
        });
        if let Some(engine) = engine {
            state = state.with_shard_engine(engine);
        }
        let store = Arc::new(MetadataStore::standalone(state));
        let keys = felix_controlplane_service::auth::keys::generate_signing_keys()
            .context("generate tenant signing keys")?;
        store
            .create_tenant(felix_controlplane_service::model::Tenant {
                tenant_id: tenant_id.to_string(),
                display_name: tenant_id.to_string(),
            })
            .await
            .context("seed tenant")?;
        store
            .set_tenant_signing_keys(tenant_id, keys.clone())
            .await
            .context("seed tenant signing keys")?;

        let addr = ports::free_tcp()?;
        Self::serve(store, keys, addr, liveness).await
    }

    /// Start the control plane as a real three-member metadata Raft group,
    /// each member on its own data directory, behind one address. Members
    /// are killed, partitioned and restarted through [`Self::group`]. The
    /// group records `engine` as its shard engine, Raft when `None`.
    pub(crate) async fn start_group(
        tenant_id: &str,
        liveness: NodeLivenessConfig,
        engine: Option<&str>,
    ) -> Result<Self> {
        crate::cluster::capture_control_plane();
        let keys = felix_controlplane_service::auth::keys::generate_signing_keys()
            .context("generate tenant signing keys")?;
        let held = ports::bound_tcp()?;
        let front = held.local_addr().context("front address")?;
        let runtime = Runtime::new()?;
        let group = runtime
            .handle()
            .spawn(group::Group::start(
                runtime.handle().clone(),
                liveness.clone(),
                held,
                engine
                    .unwrap_or(crate::config::default_engine())
                    .to_string(),
            ))
            .await
            .context("start metadata group")??;
        // Not a member's store: a clone of one would keep its database open
        // after the member is killed, and a restart could not take the lock.
        let store = Arc::new(MetadataStore::in_memory(StoreConfig {
            changes_limit: felix_controlplane_service::config::DEFAULT_CHANGES_LIMIT,
            change_retention_max_rows: None,
        }));
        let group = Arc::new(group);
        let control_plane = Self {
            base_url: format!("http://{front}"),
            store,
            memory: None,
            group: Some(group),
            keys,
            placement_wakes: Default::default(),
            liveness,
            placement: std::sync::Mutex::new(None),
            shutdown: CancellationToken::new(),
            task: tokio::spawn(async {}),
            runtime,
            pause: PauseHandle::default(),
        };
        control_plane.seed_tenant(tenant_id).await?;
        Ok(control_plane)
    }

    /// The store to read and write through now. In group mode that is a
    /// running member's, and which one changes as members are killed.
    pub fn live_store(&self) -> Arc<felix_controlplane_service::store::MetadataStore> {
        match self.group.as_ref().and_then(|group| group.live_store()) {
            Some(store) => store,
            None => Arc::clone(&self.store),
        }
    }

    /// The metadata group, when the control plane is one.
    pub(crate) fn group(&self) -> Option<&Arc<group::Group>> {
        self.group.as_ref()
    }

    /// How long placement believes a report: twice the expiry plus a heartbeat
    /// (`report_ttl_millis` in the control plane's placement).
    pub(crate) fn report_ttl_millis(&self) -> u64 {
        self.liveness.expiry_timeout_ms * 2 + self.liveness.heartbeat_interval_ms
    }

    /// Where this control plane listens.
    pub(crate) fn addr(&self) -> Result<std::net::SocketAddr> {
        self.base_url
            .trim_start_matches("http://")
            .parse()
            .context("parse control plane address")
    }

    /// Stop this control plane, stay down for `downtime`, and start a new one
    /// on the same address over the same store.
    ///
    /// The new instance is a restart in every sense brokers can see: their
    /// connections are cut, requests fail while it is down, and its expiry
    /// sweep starts fresh against heartbeat stamps as old as the outage.
    pub async fn restart(self, downtime: Duration) -> Result<Self> {
        let stopped = self.stop().await?;
        tokio::time::sleep(downtime).await;
        stopped.start().await
    }

    /// Stop serving, keeping what a restart needs.
    pub(crate) async fn stop(self) -> Result<StoppedControlPlane> {
        let stopped = StoppedControlPlane {
            store: self
                .memory
                .clone()
                .context("a metadata group control plane cannot be stopped as a whole")?,
            keys: self.keys.clone(),
            addr: self.addr()?,
            liveness: self.liveness.clone(),
            placement: *self.placement.lock().expect("placement lock"),
        };
        self.shutdown().await;
        Ok(stopped)
    }

    /// Serve `store` on `addr`, with the expiry sweep running.
    async fn serve(
        store: Arc<MetadataStore>,
        keys: TenantSigningKeys,
        addr: std::net::SocketAddr,
        liveness: NodeLivenessConfig,
    ) -> Result<Self> {
        let state = AppState {
            region: Region {
                region_id: "local".to_string(),
                display_name: "Local".to_string(),
            },
            api_version: "v1".to_string(),
            features: FeatureFlags {
                durable_storage: false,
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
            readiness: std::sync::Arc::new(
                felix_controlplane_service::api::readiness::Readiness::new(std::sync::Arc::new(
                    felix_controlplane_service::api::readiness::AlwaysReady,
                )),
            ),
            in_flight: Default::default(),
            placement_wakes: Default::default(),
            move_policy: Default::default(),
            new_cluster: Default::default(),
            audit: Default::default(),
            encryption_root: None,
            stream_limits: Default::default(),
        };
        let placement_wakes = Arc::clone(&state.placement_wakes);

        let runtime = Runtime::new()?;
        let shutdown = CancellationToken::new();
        let serve_shutdown = shutdown.clone();
        let sweep_store = Arc::clone(&store);
        let sweep_liveness = liveness.clone();
        let (task, addr) = runtime
            .handle()
            .spawn(async move {
                let listener = tokio::net::TcpListener::bind(addr)
                    .await
                    .with_context(|| format!("bind control plane on {addr}"))?;
                let addr = listener
                    .local_addr()
                    .context("read control plane address")?;
                let sweep_shutdown = serve_shutdown.clone();
                let task = tokio::spawn(async move {
                    let _ = axum::serve(listener, build_router(state).into_make_service())
                        .with_graceful_shutdown(async move { serve_shutdown.cancelled().await })
                        .await;
                });

                // Expiry has to run, or a stopped broker stays `live` forever
                // and no failure test can observe it leaving.
                let expiry = felix_controlplane_service::cluster::membership::spawn_expiry_sweep(
                    sweep_store as Arc<felix_controlplane_service::store::MetadataStore>,
                    sweep_liveness,
                    felix_controlplane_service::raft::LeadershipGate::Always,
                    sweep_shutdown,
                );
                // Owned by the same token; nothing waits on it separately.
                drop(expiry);
                anyhow::Ok((task, addr))
            })
            .await
            .context("start control plane")??;

        Ok(Self {
            base_url: format!("http://{addr}"),
            store: Arc::clone(&store),
            memory: Some(store),
            group: None,
            keys,
            placement_wakes,
            liveness,
            placement: std::sync::Mutex::new(None),
            shutdown,
            task,
            runtime,
            pause: PauseHandle::default(),
        })
    }

    /// Stop the control plane in place, the way `SIGSTOP` would: its port
    /// still takes connections and requests, and nothing answers them. No
    /// sweep, placement or heartbeat runs until [`Self::resume`], and then all
    /// of it runs against a clock that moved on.
    ///
    /// Every worker thread of its runtime is held, so no task can run. A crash
    /// fails a request at once; this makes it wait out its own timeout.
    pub fn pause(&self) -> Result<()> {
        let pause = &self.pause.0;
        {
            let mut state = pause.state.lock().expect("pause lock");
            anyhow::ensure!(!state.0, "the control plane is already paused");
            state.0 = true;
        }
        for _ in 0..WORKERS {
            let pause = Arc::clone(pause);
            // Blocking on purpose: a worker that blocks runs nothing else, and
            // with all of them blocked nothing in the runtime runs.
            self.runtime.handle().spawn(async move {
                let mut state = pause.state.lock().expect("pause lock");
                state.1 += 1;
                pause.changed.notify_all();
                while state.0 {
                    state = pause.changed.wait(state).expect("pause lock");
                }
                state.1 -= 1;
            });
        }
        let state = pause.state.lock().expect("pause lock");
        let (state, waited) = pause
            .changed
            .wait_timeout_while(state, Duration::from_secs(5), |state| state.1 < WORKERS)
            .expect("pause lock");
        let held = state.1;
        drop(state);
        if waited.timed_out() {
            pause.release();
            anyhow::bail!("only {held} of {WORKERS} control plane workers stopped");
        }
        Ok(())
    }

    /// Let a [`Self::pause`]d control plane run again. Does nothing if it is
    /// not paused.
    pub fn resume(&self) {
        self.pause.0.release();
    }

    /// Create `tenant_id` and bind this control plane's signing keys to it.
    ///
    /// Straight into the store rather than through the API: creating a tenant
    /// over HTTP takes an operator credential, and an operator is minted from
    /// a tenant -- the one this creates. Keys go on after the row, because
    /// creation resets them, and every token minted here verifies against
    /// whatever the store holds when the request arrives.
    pub async fn seed_tenant(&self, tenant_id: &str) -> Result<()> {
        match self
            .live_store()
            .create_tenant(felix_controlplane_service::model::Tenant {
                tenant_id: tenant_id.to_string(),
                display_name: tenant_id.to_string(),
            })
            .await
        {
            Ok(_) | Err(felix_controlplane_service::store::StoreError::Conflict(_)) => {}
            Err(err) => return Err(err).context("seed tenant"),
        }
        self.live_store()
            .set_tenant_signing_keys(tenant_id, self.keys.clone())
            .await
            .context("seed tenant signing keys")
    }

    /// Credentials for `tenant_id`, signed with this control plane's keys.
    ///
    /// They stay valid across [`Self::restart`], which keeps the keys.
    /// Make an encryption root key under `dir` and give `tenant_id` a key
    /// sealed under it, as `POST /v1/tenants/{t}/encryption-keys` does.
    /// Answers the root key file, for the brokers. Only on the in-memory
    /// store, which has no metadata group: the cluster the key is sealed for
    /// is empty.
    pub(crate) async fn seal_tenant_key(
        &self,
        tenant_id: &str,
        dir: &std::path::Path,
    ) -> Result<std::path::PathBuf> {
        anyhow::ensure!(
            self.memory.is_some(),
            "an encrypted cluster needs the in-memory control plane"
        );
        let root = felix_keys::LocalCustody::generate().context("generate the root key")?;
        let path = dir.join("encryption-root.key");
        root.save(&path).context("save the root key")?;
        self.seal_with_root(tenant_id, &root).await?;
        Ok(path)
    }

    /// Give `tenant_id` a key sealed under the existing root key file at
    /// `root_key_path`, as `POST /v1/tenants/{t}/encryption-keys` does.
    pub(crate) async fn enable_tenant_encryption(
        &self,
        tenant_id: &str,
        root_key_path: &std::path::Path,
    ) -> Result<()> {
        anyhow::ensure!(
            self.memory.is_some(),
            "an encrypted cluster needs the in-memory control plane"
        );
        let root = felix_keys::LocalCustody::load(root_key_path).context("load the root key")?;
        self.seal_with_root(tenant_id, &root).await
    }

    async fn seal_with_root(&self, tenant_id: &str, root: &felix_keys::LocalCustody) -> Result<()> {
        let private = felix_keys::HybridPrivateKey::generate().context("generate a tenant key")?;
        let sealed = felix_keys::SealedTenantKey::seal(
            &private,
            root,
            &felix_keys::SealedTenantKey::context("", tenant_id),
        )
        .context("seal the tenant key")?;
        use base64::Engine as _;
        self.store
            .add_tenant_encryption_key(
                tenant_id,
                felix_controlplane_service::model::TenantEncryptionKey {
                    kid: sealed.id().to_string(),
                    sealed: base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
                    created_at_secs: 0,
                    superseded_seq: 0,
                },
            )
            .await
            .context("store the tenant key")?;
        Ok(())
    }

    /// Give `tenant_id` a key sealed under the existing root key at `root_key_path`.
    pub(crate) async fn seal_tenant_key_under(
        &self,
        tenant_id: &str,
        root_key_path: &std::path::Path,
    ) -> Result<()> {
        anyhow::ensure!(
            self.memory.is_some(),
            "an encrypted cluster needs the in-memory control plane"
        );
        let root = felix_keys::LocalCustody::load(root_key_path).context("load the root key")?;
        let private = felix_keys::HybridPrivateKey::generate().context("generate a tenant key")?;
        let sealed = felix_keys::SealedTenantKey::seal(
            &private,
            &root,
            &felix_keys::SealedTenantKey::context("", tenant_id),
        )
        .context("seal the tenant key")?;
        use base64::Engine as _;
        self.store
            .add_tenant_encryption_key(
                tenant_id,
                felix_controlplane_service::model::TenantEncryptionKey {
                    kid: sealed.id().to_string(),
                    sealed: base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
                    created_at_secs: 0,
                    superseded_seq: 0,
                },
            )
            .await
            .context("store the tenant key")?;
        Ok(())
    }

    pub fn credentials(&self, tenant_id: &str) -> Credentials {
        Credentials::new(self.keys.clone(), tenant_id, TOKEN_TTL)
    }

    /// Place any unassigned shard onto a live broker.
    ///
    /// Driven explicitly rather than waited for: the reconciler runs on a timer,
    /// and a harness that slept for one would be timing-dependent in exactly the
    /// way the acceptance criteria rule out.
    ///
    /// Reads the reports leaders sent to the API from the same store, judged
    /// by this harness's own liveness settings: the report TTL is derived from
    /// them, and the defaults would give a report a 20-second life against a
    /// cluster tuned to notice a dead broker in one.
    pub async fn place_shards(
        &self,
    ) -> felix_controlplane_service::cluster::placement::ReconcileOutcome {
        self.place_shards_with(
            felix_controlplane_service::cluster::placement::MovePolicy::default(),
        )
        .await
    }

    /// What a placement pass would decide if `down` had stopped heartbeating,
    /// from the reports held now. Nothing is written.
    pub async fn plan_if_down(
        &self,
        down: &str,
    ) -> Result<felix_controlplane_service::cluster::placement::Plan> {
        use felix_controlplane_service::cluster::placement::{MovePolicy, PlacementRead};
        use felix_controlplane_service::model::NodeLifecycle;

        let store = self.live_store();
        let mut read = PlacementRead::load(store.as_ref(), &self.liveness)
            .await
            .context("read placement")?;
        for node in read.nodes.iter_mut().filter(|node| node.node_id == down) {
            node.status.lifecycle = NodeLifecycle::Down;
        }
        Ok(read.plan(unsettled(MovePolicy::default())))
    }

    /// What the next placement pass has to say about each shard it does not
    /// place or that waits, for a failure message.
    pub async fn placement_waits(&self) -> Result<Vec<String>> {
        use felix_controlplane_service::cluster::placement::{MovePolicy, PlacementRead};

        let read = PlacementRead::load(self.live_store().as_ref(), &self.liveness)
            .await
            .context("read placement")?;
        let plan = read.plan(unsettled(MovePolicy::default()));
        let unplaced = plan
            .unplaceable()
            .map(|(key, why)| format!("{}/{} not placed: {why}", key.stream, key.shard));
        let waiting = plan
            .waiting()
            .map(|(key, why)| format!("{}/{} waits: {why}", key.stream, key.shard));
        Ok(unplaced.chain(waiting).collect())
    }

    /// Step placement once under an explicit move policy.
    pub async fn place_shards_with(
        &self,
        policy: felix_controlplane_service::cluster::placement::MovePolicy,
    ) -> felix_controlplane_service::cluster::placement::ReconcileOutcome {
        felix_controlplane_service::cluster::placement::reconcile_once(
            self.live_store().as_ref(),
            &self.liveness,
            unsettled(policy),
        )
        .await
    }

    /// The node record the store holds for `node_id`.
    pub async fn registered_node(
        &self,
        node_id: &str,
    ) -> Result<felix_controlplane_service::model::Node> {
        Ok(self.live_store().get_node(node_id).await?)
    }

    /// The record the control plane holds for `key`, Raft target included.
    pub async fn shard_record(
        &self,
        key: &felix_controlplane_service::model::ShardKey,
    ) -> Result<felix_controlplane_service::model::ShardAssignment> {
        Ok(self.live_store().get_shard_assignment(key).await?)
    }

    /// The store's clock.
    pub async fn now_millis(&self) -> Result<u64> {
        Ok(self.live_store().now_millis().await?)
    }

    /// Run placement the way a deployment does: on `interval`, and whenever a
    /// report a move waits on arrives. Off unless a test asks, because most
    /// tests step placement themselves. Runs again after a
    /// [`Self::restart`].
    pub fn run_placement(&self, interval: Duration) {
        *self.placement.lock().expect("placement lock") = Some(interval);
        if let Some(group) = &self.group {
            let group = Arc::clone(group);
            self.runtime
                .handle()
                .spawn(async move { group.run_placement(interval).await });
            return;
        }
        let _runtime = self.runtime.handle().enter();
        drop(
            felix_controlplane_service::cluster::placement::spawn_reconciler(
                Arc::clone(&self.store),
                self.liveness.clone(),
                unsettled(felix_controlplane_service::cluster::placement::MovePolicy::default()),
                interval,
                "felix-cluster".to_string(),
                felix_controlplane_service::raft::LeadershipGate::Always,
                Arc::clone(&self.placement_wakes),
                self.shutdown.clone(),
            ),
        );
    }

    /// Stop serving and cut every connection brokers hold to it.
    pub async fn shutdown(self) {
        // A held worker never sees the runtime stop.
        self.resume();
        if let Some(group) = &self.group {
            group.shutdown().await;
        }
        self.shutdown.cancel();
        // Aborted, not drained. A graceful shutdown keeps serving the keep-alive
        // connections brokers already hold, so their heartbeats would go on
        // succeeding and the control plane would not be gone in any sense a
        // broker could detect -- which is the whole point when this is used as a
        // fault rather than a teardown.
        self.task.abort();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.task).await;
        // Stopping the runtime also drops the connection tasks `axum::serve`
        // spawned, which aborting the serve task alone leaves running.
        self.runtime.stop().await;
    }
}

/// The control plane's runtime, stopped without blocking when dropped.
///
/// Dropping a `tokio::runtime::Runtime` blocks, and panics inside async code,
/// which is where a `Cluster` is usually dropped.
struct Runtime(Option<tokio::runtime::Runtime>);

impl Runtime {
    fn new() -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(WORKERS)
            .thread_name("felix-cluster-controlplane")
            .enable_all()
            .build()
            .context("build control plane runtime")?;
        Ok(Self(Some(runtime)))
    }

    fn handle(&self) -> &tokio::runtime::Handle {
        self.0.as_ref().expect("runtime is running").handle()
    }

    /// Shut down every task and wait for the worker threads to exit.
    async fn stop(mut self) {
        if let Some(runtime) = self.0.take() {
            let _ =
                tokio::task::spawn_blocking(move || runtime.shutdown_timeout(RUNTIME_STOP)).await;
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// A control plane that has been stopped with its state kept, as a crashed
/// one whose database survives: [`Self::start`] brings it back on the same
/// address over the same store and keys.
pub(crate) struct StoppedControlPlane {
    store: Arc<MetadataStore>,
    keys: TenantSigningKeys,
    addr: std::net::SocketAddr,
    liveness: NodeLivenessConfig,
    placement: Option<Duration>,
}

impl StoppedControlPlane {
    /// The address [`Self::start`] serves on again.
    pub(crate) fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Serve again, and run placement again if it was running.
    pub(crate) async fn start(self) -> Result<ControlPlane> {
        let control_plane =
            ControlPlane::serve(self.store, self.keys, self.addr, self.liveness).await?;
        if let Some(interval) = self.placement {
            control_plane.run_placement(interval);
        }
        Ok(control_plane)
    }
}

#[cfg(test)]
mod tests;
