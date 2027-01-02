//! Running a broker node: startup order, readiness gating and the shutdown drain.
//!
//! ## Process lifecycle
//! - The broker starts long-running background tasks (QUIC accept loop, the
//!   optional Kafka listener, metrics server, and optional control-plane sync).
//! - The process remains alive until the provided shutdown future completes. In
//!   production that is SIGTERM or SIGINT: SIGTERM is what Kubernetes, systemd, and
//!   `docker stop` send, so handling only SIGINT would abort in-flight work on every
//!   rolling update.
//! - Shutdown then runs a bounded drain, in order: readiness goes false so load
//!   balancers stop routing here, a clustered broker hands its shards to others
//!   for up to `FELIX_SHUTDOWN_HANDOFF_TIMEOUT_MS` while it keeps serving, the
//!   listener keeps admitting for
//!   `FELIX_SHUTDOWN_PREDRAIN_MS` (off by default) while they notice, then stops,
//!   in-flight connections finish, and finally the metrics server stops. Anything
//!   still running when `FELIX_SHUTDOWN_DRAIN_TIMEOUT_MS` expires is force-cancelled
//!   and named in a warning. See `felix_common::lifecycle`.
//!
//! Startup is a sequence of steps in `run_with_shutdown`, each in its own
//! submodule. Their order is load-bearing, and the comments at each step say
//! why.

mod cluster;
mod disk_guard;
pub(crate) mod encryption;
mod from_view;
mod handoff;
mod identity;
mod listeners;
mod membership;
mod open_files;
pub(crate) mod peer_dispatch;
mod run_guard;
mod shutdown;
mod standalone;
mod startup;
pub(crate) mod storage;
mod sync;

pub use standalone::StandaloneGroups;

use std::future::Future;
use std::sync::Arc;

use anyhow::{Context, Result};
use felix_authz::TenantKeyCache;
use felix_common::lifecycle::Readiness;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::cluster::{controlplane_http, credential};
use crate::config::{self, DurableStorageConfig};
use crate::serving::auth::{BrokerAuth, ControlPlaneKeyStore, TenantCatalog};
use crate::serving::mqtt::{BrokerMounts, BrokerReads, BrokerWrites};
use crate::serving::tls::ClientTls;
use crate::shards::routing as shard_routing;
use felix_replication as replication;

/// Start the broker and run until the provided `shutdown` future resolves.
///
/// This indirection makes the process lifecycle explicit and testable:
/// - In production, `shutdown` is SIGTERM or SIGINT.
/// - In tests, callers can pass a bounded timer or a oneshot receiver.
///
/// The function is responsible for spawning background tasks and ensuring they are
/// cancelled when shutdown is requested.
pub async fn run_with_shutdown<F>(shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    // Observability is initialized first so any subsequent startup logs/metrics are captured.
    let metrics_handle = crate::observability::init_observability("felix-broker");
    // A `FELIX_*` name nothing reads is a typo, and a typo is a default quietly
    // taking effect. Reported after logging is up so the warning is actually
    // seen, and as a warning rather than a refusal: an orchestrator may inject
    // variables meant for something else, and refusing to start over one is
    // worse than the mistake it guards against.
    for warning in felix_common::env_registry::unrecognised_warnings() {
        tracing::warn!("{warning}");
    }
    for warning in config::ignored_settings() {
        tracing::warn!("{warning}");
    }

    // Configuration is resolved from environment variables (and optionally a YAML file).
    // Keep this early so the remainder of startup is entirely driven by `config`.
    let config = config::BrokerConfig::from_env_or_yaml()?;
    // Before any control-plane client exists: they are all built trusting it.
    controlplane_http::trust_ca(config.controlplane_ca.as_deref())?;
    controlplane_http::present_cert(config.controlplane_client_cert.as_ref())?;
    // Size the QUIC I/O runtime pool before ANY endpoint is built: the pool is
    // created on the first one and a tokio runtime cannot be resized after.
    // This has to sit above the peer pool below, which binds a client endpoint
    // long before the client listeners are bound -- placing it next to those
    // listeners is too late, and the symptom is silent: every driver lands on
    // one thread and throughput simply does not improve.
    felix_transport::plan_server_endpoints(config.server_endpoints());
    // Lifecycle coordination. `readiness` gates `/ready`; the two tokens separate
    // "stop admitting connections" from "stop serving probes", because the metrics
    // endpoint has to outlive the drain — that is how an operator watches the drain
    // happen. `connections` tracks per-connection tasks so the drain can wait for
    // in-flight work instead of aborting it.
    // Durable brokers start *not* ready. Their streams do not exist until the
    // control plane has been applied and each durable log recovered, and an
    // instance that reports ready before then invites an orchestrator to route
    // traffic at streams that are, from any client's point of view, missing.
    // An in-memory broker has nothing to recover and keeps the old behaviour.
    // Parsed once: what readiness gates on is what storage opens.
    let durable_config = DurableStorageConfig::from_env()?;
    config.validate_encryption_has_a_node_id(durable_config.is_some())?;
    // First, before anything reads or writes the data directory. Let go only
    // once everything that writes there has stopped and storage has closed,
    // however the run ends; see `run_guard`.
    let root_lock = durable_config
        .as_ref()
        .map(|durable| storage::lock_root(&durable.root))
        .transpose()?;
    let mut run = run_guard::RunGuard::new(
        root_lock,
        std::time::Duration::from_millis(config.shutdown_drain_timeout_ms),
    );
    let served = serve(&mut run, config, durable_config, metrics_handle, shutdown).await;
    run.close().await;
    served
}

/// For tests: what [`start_standalone_engine`] started.
#[doc(hidden)]
pub struct StandaloneEngine {
    /// The engine to serve the shards with, as
    /// [`ClusterContext::engine`](crate::serving::quic::ClusterContext).
    pub engine: Arc<shard_routing::StreamEngine>,
    shards: Arc<dyn shard_routing::EngineShards>,
}

impl StandaloneEngine {
    /// Close every member's log, so the data directory can be opened again.
    /// Call it once the groups' feed is stopped. False if a member did not
    /// close cleanly.
    pub async fn shutdown(&self) -> bool {
        self.shards.shutdown().await
    }
}

/// For tests: run `broker`'s durable shards as a standalone broker does, each
/// a Raft group of one; call before anything registers. With `serving`, it
/// routes by shard as a cluster member does, which a bare standalone broker
/// does not: it treats every stream as one shard wide.
#[doc(hidden)]
pub fn start_standalone_engine(
    broker: &Arc<felix_broker::Broker>,
    serving: Option<Arc<shard_routing::IngressRouter>>,
    cache_snapshot_every: Option<u64>,
    stop: &CancellationToken,
    writers: &TaskTracker,
) -> Result<StandaloneEngine> {
    startup::refuse_logless_cache(crate::config::ShardEngine::Raft, broker)?;
    shard_routing::leave_stores_to_engines(broker);
    let fleet = Arc::new(crate::shards::raft::standalone::fleet_of_one());
    let engine =
        Arc::new(shard_routing::StreamEngine::new(serving.clone()).with_fleet(Arc::clone(&fleet)));
    let root = broker
        .durable_storage()
        .context("a standalone broker runs Raft shards only on durable storage")?
        .root()
        .to_path_buf();
    let storage_id = storage::storage_id(Some(&root))?;
    let mut settings = crate::config::shard_raft_settings()?;
    if cache_snapshot_every.is_some() {
        settings.cache_snapshot_every = cache_snapshot_every;
    }
    let started = cluster::start_standalone_raft_shards(
        settings, broker, &engine, &fleet, storage_id, stop, writers,
    )?;
    let shards = started
        .engine_shards
        .context("a standalone start has engine shards")?;
    if let Some(serving) = &serving {
        serving.set_engine_shards(Arc::clone(&shards));
    }
    Ok(StandaloneEngine { engine, shards })
}

/// For tests and demos: run `broker`'s in-memory streams as a standalone
/// broker without durable storage does, each shard a memory group of one.
#[doc(hidden)]
pub fn start_memory_only_engine(
    broker: &Arc<felix_broker::Broker>,
    stop: &CancellationToken,
    writers: &TaskTracker,
) -> Result<StandaloneEngine> {
    let fleet = Arc::new(crate::shards::raft::standalone::fleet_of_one());
    let engine = Arc::new(shard_routing::StreamEngine::new(None).with_fleet(Arc::clone(&fleet)));
    let settings = crate::config::shard_raft_settings()?;
    let started =
        cluster::start_memory_only_shards(settings, broker, &engine, &fleet, stop, writers)?;
    let shards = started
        .engine_shards
        .context("a memory-only start has engine shards")?;
    Ok(StandaloneEngine { engine, shards })
}

/// The rest of [`run_with_shutdown`], under the lock `run` holds. Whatever
/// it starts that writes under the root is handed to `run`, so an early
/// return here stops it before the lock goes.
async fn serve<F>(
    run: &mut run_guard::RunGuard,
    config: config::BrokerConfig,
    durable_config: Option<DurableStorageConfig>,
    metrics_handle: metrics_exporter_prometheus::PrometheusHandle,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    // Before storage opens: every held shard keeps files open.
    open_files::raise_limit(
        durable_config
            .as_ref()
            .map_or(0, |durable| durable.log.max_open_sealed_segments),
        durable_config
            .as_ref()
            .and_then(|durable| durable.log.sealed_cache.as_ref()),
    );
    let mut config = config;
    offer_client_certs(&mut config);
    hybrid_peer_key_exchange(&mut config, durable_config.is_some());
    if let Some(membership) = config.membership.as_mut() {
        membership.durable_storage = durable_config.is_some();
    }
    // Before anything opens: there is no engine but Raft to fall back on.
    crate::config::refuse_retired_shard_engine()?;
    let raft_prerequisites = crate::config::RaftPrerequisites {
        compiled: true,
        membership: config.membership.is_some(),
        peer_transport: config.peer_transport.is_some(),
        durable_storage: durable_config.is_some(),
    };
    let shard_engine = raft_prerequisites.resolve()?;
    let shard_raft = crate::config::shard_raft_settings()?;
    // Before storage opens, so nothing is claimed on a root Raft cannot use.
    startup::refuse_unservable_root(
        durable_config
            .as_ref()
            .map(|durable| durable.root.as_path()),
        shard_engine,
    )?;
    log_shard_engine(shard_engine, durable_config.is_some());
    // Only a broker that registers shares shards, so only its engine has to
    // be the cluster's.
    let cluster_engine = config.membership.is_some().then_some(shard_engine);
    let durable_root = durable_config.as_ref().map(|durable| durable.root.clone());
    let durable_storage_configured = durable_root.is_some();
    let gate_readiness_on_sync = durable_storage_configured && config.controlplane_url.is_some();
    let readiness = if gate_readiness_on_sync {
        Readiness::starting()
    } else {
        Readiness::ready()
    };
    let accept_shutdown = CancellationToken::new();
    // Cancelled the moment shutdown begins, so startup work in flight can tell
    // "not ready yet" from "no longer ready".
    let draining = CancellationToken::new();
    // Cancelled once the catalog is applied and every durable log recovered.
    // Both readiness and the accept loop wait on it, so a durable broker
    // neither advertises itself nor answers a direct client before its streams
    // exist.
    let seeded = CancellationToken::new();
    // Cancelled once the catalog is applied, whether or not readiness waits on
    // it. Until then auth cannot tell an unknown tenant from one not yet
    // synced, so it lets both through to the JWKS fetch.
    let catalog_seeded = CancellationToken::new();
    // Cancelled once every listener is bound. Readiness waits on it too: a
    // bind that fails after `/ready` said yes looks like a crash, not a
    // start-up to retry.
    let listening = CancellationToken::new();

    let cluster = cluster::shard_state(&config);
    let ingress_router = cluster.as_ref().map(|(_, ingress, _)| Arc::clone(ingress));

    // This broker's authority to serve the shards it leads. Created here rather
    // than inside the membership task because the accept loop is built first and
    // the publish path reads it. Starts conservative and invalid: authority
    // arrives with the first accepted heartbeat, never before.
    let lease = config
        .membership
        .as_ref()
        .map(|_| Arc::new(membership::initial_lease()));
    // Every write path asks the ingress router, so that is where the lease is
    // enforced; see `IngressRouter::require_lease`.
    if let (Some(ingress), Some(lease)) = (&ingress_router, &lease) {
        ingress.bind_lease(Arc::clone(lease));
    }
    // What replication has stopped for. Read by the admin listing, because the
    // metric is a bare count: a label per shard is a label per stream per
    // tenant, and a halt is useless to act on without knowing which replica.
    let halted_replicas = Arc::new(replication::halted::HaltedReplicas::new());
    // Empty until the first catalog refresh fills it, which is the honest
    // answer in the meantime: this broker has not yet been told where any
    // client may connect.
    let client_endpoints = Arc::new(crate::cluster::client_endpoints::ClientEndpoints::new());
    let peer_shutdown = CancellationToken::new();
    let raft_control_runtime = (shard_engine == crate::config::ShardEngine::Raft)
        .then(|| cluster::raft_control_runtime(&config, shard_raft))
        .flatten();
    let cluster::Peers {
        tls: peer_tls,
        pool: peers,
    } = cluster::connect_peers(
        &config,
        &peer_shutdown,
        raft_control_runtime
            .clone()
            .map(|runtime| cluster::control_endpoint(runtime, shard_raft)),
    )?;
    let sync_shutdown = CancellationToken::new();
    let metrics_shutdown = CancellationToken::new();
    for token in [
        &accept_shutdown,
        &peer_shutdown,
        &sync_shutdown,
        &metrics_shutdown,
    ] {
        run.stop_with(token);
    }
    let connections = TaskTracker::new();
    run.connections(&connections);
    tracing::info!(
        lanes = config.subscriber_writer_lanes.max(1),
        queue_bound = config.subscriber_lane_queue_depth.max(1),
        queue_mode = ?config.subscriber_lane_queue_policy,
        shard = ?config.subscriber_lane_shard,
        single_writer_per_conn = config.subscriber_single_writer_per_conn,
        "sub egress lanes ENABLED"
    );

    // Bound before the wait below so a taken port fails startup at once, and
    // so `/live` answers while the broker waits on the control plane or on
    // recovery: a liveness probe would otherwise restart it in a loop. The
    // full server takes this socket over once the broker is built.
    let metrics_listener = std::net::TcpListener::bind(config.metrics_bind)
        .and_then(|listener| listener.set_nonblocking(true).map(|()| listener))
        .with_context(|| format!("bind metrics listener on {}", config.metrics_bind))?;
    let starting_probes =
        crate::observability::serve_starting(&metrics_listener, metrics_handle.clone())
            .context("answer probes on the metrics listener")?;
    // One holder, shared by every control-plane caller: the startup lookup
    // and the metadata sync here, and membership below. A refresh swaps what
    // is inside it, so a caller handed it at startup keeps presenting a
    // current token for the life of the process rather than the one token it
    // was given.
    let credential = (!config.controlplane_token.is_empty())
        .then(|| credential::NodeCredential::new(config.controlplane_token.clone()));
    let membership_client = crate::cluster::controlplane_client::build()?;
    let credential_refresh = membership::keep_credential_current(
        &config,
        &membership_client,
        &credential,
        &sync_shutdown,
    );
    // Before any store opens: a data directory restored from a snapshot is
    // older than the node's last registration and must not keep its id
    // (#1334). Nothing is open yet, so a stop while waiting leaves the
    // directory as it was. A start from the view defers that check to when
    // the control plane answers, and serves no client before it.
    let link = config.controlplane_url.as_deref().map(|base_url| {
        replication::controlplane_link::HttpControlPlaneLink::new(
            membership_client.clone(),
            base_url,
        )
    });
    let mut shutdown = Box::pin(shutdown);
    let witnesses = storage::witness_dir();
    let start = tokio::select! {
        start = membership::start(
            &config,
            durable_root.as_deref(),
            witnesses.as_deref(),
            &link,
            &credential,
        ) => start?,
        () = shutdown.as_mut() => {
            tracing::info!("stopped before the control plane answered; nothing was opened");
            sync_shutdown.cancel();
            peer_shutdown.cancel();
            return Ok(());
        }
    };
    let (registered, view) = match start {
        membership::Start::Asked(registered) => (registered, None),
        membership::Start::FromView(view) => (None, Some(*view)),
    };
    // Before storage opens, and before anything is written under a group:
    // the directory is refused, or recorded, on what the control plane says.
    // A start from the view could not ask; `qualify` required a record, or
    // one saying the control plane had no group, and the catalog sync
    // compares a record with the snapshots.
    let group_refused = CancellationToken::new();
    let group = match (&durable_root, &config.controlplane_url, &view) {
        // Judged once the control plane answers (`sync::GroupCheck`).
        (Some(_), _, Some(_)) => None,
        (Some(root), Some(base_url), None) => tokio::select! {
            group = identity::admit(&membership_client, base_url, &credential, root, cluster_engine) => group?,
            () = shutdown.as_mut() => {
                tracing::info!("stopped before the control plane answered; nothing was opened");
                sync_shutdown.cancel();
                peer_shutdown.cancel();
                return Ok(());
            }
        },
        // No directory to judge, but a registering broker's engine still
        // has to be the cluster's.
        (None, Some(base_url), _) => {
            if let Some(engine) = cluster_engine {
                tokio::select! {
                    checked = identity::check_engine(&membership_client, base_url, &credential, engine) => checked?,
                    () = shutdown.as_mut() => {
                        tracing::info!("stopped before the control plane answered; nothing was opened");
                        sync_shutdown.cancel();
                        peer_shutdown.cancel();
                        return Ok(());
                    }
                }
            }
            None
        }
        _ => None,
    };
    let group = sync::GroupCheck::for_start(
        durable_root.as_deref(),
        view.is_some(),
        group,
        cluster_engine,
        &membership_client,
        &group_refused,
    );
    // After the group is recorded (each tenant key is sealed for it), and
    // before any shard opens: a shard of a tenant with a key makes its
    // keyring when it opens.
    let tenant_key_status = Arc::new(crate::cluster::tenant_keys::Status::default());
    let mut durable_config = durable_config;
    let mut tenant_keys = None;
    let mut reports_tenant_keys = config.encrypts();
    if let Some(durable) = durable_config.as_mut() {
        let encryption = tokio::select! {
            encryption = encryption::keyrings(&config, durable_root.as_deref(), &credential, &sync_shutdown, &tenant_key_status) => encryption?,
            () = shutdown.as_mut() => {
                tracing::info!("stopped before the tenant keys were read; nothing was opened");
                sync_shutdown.cancel();
                peer_shutdown.cancel();
                return Ok(());
            }
        };
        if let Some(encryption) = encryption {
            durable.log.keyrings = Some(encryption.keyrings);
            tenant_keys = encryption.keys;
            reports_tenant_keys = true;
        }
    }
    let stored =
        startup::open_storage(&config, durable_config.zip(run.lock()), registered.as_ref())?;
    run.opened(
        &stored.broker,
        durable_root.clone().map(|root| (root, stored.storage_id)),
    );
    let storage_id = stored.storage_id;
    // Beginning the run may have rotated the id the view was registered
    // under, and a new id registers before it acts: wait for the control
    // plane after all, before anything is bound or seeded.
    let view = match (view, &durable_root) {
        (Some(view), Some(root)) => tokio::select! {
            kept = membership::keep_view_if_opened_under(
                view,
                root,
                storage_id,
                &config,
                &link,
                &credential,
            ) => {
                let (view, _) = kept?;
                view
            }
            () = shutdown.as_mut() => {
                // Nothing was acknowledged under the new id, so a stop here
                // is as safe as a crash.
                tracing::info!("stopped before the control plane answered");
                sync_shutdown.cancel();
                peer_shutdown.cancel();
                return Ok(());
            }
        },
        (view, _) => view,
    };
    // Which cross-broker features the whole fleet has, held by anything that
    // changes how brokers treat each other; membership keeps it current. A
    // broker outside a cluster has no fleet and enables nothing. A start
    // from the view begins with the view's features enabled but not adopted,
    // so a feature it lacks stays undecided until registration answers.
    let reported = config
        .membership
        .as_ref()
        .map(|membership| membership.features.clone())
        .unwrap_or_default();
    // A standalone broker on Raft is its whole fleet.
    let standalone_raft =
        config.membership.is_none() && shard_engine == crate::config::ShardEngine::Raft;
    let fleet = Arc::new(match &view {
        Some(view) => felix_common::fleet::FleetGate::seeded(reported, &view.fleet),
        None if standalone_raft => crate::shards::raft::standalone::fleet_of_one(),
        None => felix_common::fleet::FleetGate::new(reported),
    });
    // A sealed segment is one an older build takes for damage, so a cluster
    // member makes new keyrings once its fleet has finalized
    // `encrypted_storage`; a lone broker has no older peer. The fleet is
    // known only after storage opens, so until this is set every tenant
    // answers unknown and a shard that opens first is refused, not written
    // in the clear. Nothing opens a tenant's shard before then: the stores
    // open their shards on first use, and Raft shards start below.
    if let Some(keys) = &tenant_keys {
        if config.membership.is_some() {
            let fleet = Arc::clone(&fleet);
            keys.seal_when(move || fleet.supports(felix_common::fleet::ENCRYPTED_STORAGE));
        } else {
            keys.seal_when(|| true);
        }
    }
    // One engine for every user: client listeners, the Kafka and MQTT writes,
    // forwarded writes, the read bounds and the peer handler.
    let engine = Arc::new(
        shard_routing::StreamEngine::new(ingress_router.clone()).with_fleet(Arc::clone(&fleet)),
    );
    let startup::Opened {
        broker,
        durable_storage,
        storage_id,
    } = startup::wire_broker(&config, stored, &cluster, &fleet, &engine).await?;
    // Before any shard opens, so a start on a low disk takes no write first.
    disk_guard::start(&broker, config.limits.disk_reserve_bytes, &sync_shutdown)?;
    // Before the catalog, the view or a peer registers a stream: one
    // registered earlier would have its shard 0 opened by the broker itself,
    // beside the log its Raft member opens.
    startup::refuse_logless_cache(shard_engine, &broker)?;
    if shard_engine == crate::config::ShardEngine::Raft {
        crate::shards::routing::leave_stores_to_engines(&broker);
    }
    let raft_shards = if standalone_raft {
        cluster::start_standalone_raft_shards(
            shard_raft,
            &broker,
            &engine,
            &fleet,
            storage_id,
            &sync_shutdown,
            run.writers(),
        )?
    } else if shard_engine == crate::config::ShardEngine::Raft {
        cluster::start_raft_shards(
            &config,
            shard_raft,
            &cluster,
            &peers,
            &broker,
            &engine,
            &fleet,
            raft_control_runtime.clone(),
        )?
    } else {
        // A standalone broker without a disk: its in-memory streams run as
        // memory groups, the same as on any other broker.
        cluster::start_memory_only_shards(
            shard_raft,
            &broker,
            &engine,
            &fleet,
            &sync_shutdown,
            run.writers(),
        )?
    };
    cluster::route_engine_shards(&engine, &raft_shards);
    run.engine_shards(raft_shards.engine_shards.clone());
    tracing::info!("broker started");
    let controlplane_url = config
        .controlplane_url
        .clone()
        .context("FELIX_CONTROLPLANE_URL must be set for auth")?;

    // Start the Prometheus metrics HTTP server. This is separate from QUIC traffic and
    // intentionally lightweight so metrics remain available even under load.
    // A start from the view registers its streams and caches at the
    // incarnations they had, so their logs open, and takes its routes, before
    // any shard task or peer listener runs. Neither cancels `catalog_seeded`
    // or `seeded`: auth and readiness wait for the control plane's own sync,
    // whose snapshots then replace all of it.
    let provisional = match (&view, &cluster) {
        (Some(view), Some((_, _, ownership))) => {
            let provisional =
                crate::cluster::catalog_sync::seed_provisional(&broker, &view.catalog).await;
            // Read by the routing feed's first tick, which comes at once.
            ownership.write().await.reset(view.routes.clone());
            provisional
        }
        _ => crate::cluster::catalog_sync::Provisional::default(),
    };
    // Client listeners and forwarded client requests wait on this. Without a
    // view it is `seeded`; after a start from the view it is cancelled only
    // once this process has registered too.
    // The restore check a start from the view deferred: the catalog sync and
    // the replica reports wait for it; membership runs it.
    let membership::Gates {
        clients,
        restore_checked,
    } = membership::Gates::new(view.is_some(), &seeded);
    // A broker started from its saved view may open Raft members once the
    // routing feed answers, before it finishes registering and serving clients.
    // Hold candidacy until `clients` opens so it does not win a group it
    // cannot yet serve (#3436).
    if view.is_some()
        && let Some(members) = &raft_shards.members
    {
        members.stand_after(clients.clone());
    }
    let root_sequence = crate::cluster::membership::RootSequenceSlot::default();
    {
        let broker = Arc::clone(&broker);
        root_sequence.set_wake_catalog(Arc::new(move || broker.request_catalog_refresh()));
    }
    if let Some(ingress) = &ingress_router {
        let ingress = Arc::clone(ingress);
        root_sequence.set_released(Arc::new(move || {
            ingress
                .released_memory_shards()
                .into_iter()
                .map(
                    |(key, generation)| crate::cluster::membership::ReleasedShard {
                        tenant_id: key.tenant_id,
                        namespace: key.namespace,
                        stream: key.stream,
                        shard: key.shard,
                        generation,
                    },
                )
                .collect()
        }));
    }
    let root_rotated = CancellationToken::new();
    if let (Some(root), Some(membership)) = (&durable_root, &config.membership) {
        cluster::open_raft_root(
            &raft_shards,
            cluster::RaftRoot {
                root: root.clone(),
                witness: witnesses.clone(),
                restore_checked: restore_checked.clone(),
                // Only a broker without durable storage could vote before
                // its restore check, and it has no Raft root to open.
                votes_unchecked: None,
                from_view: view.is_some(),
                link: link.clone(),
                node_id: membership.node_id.clone(),
                storage_id,
                credential: credential.clone(),
                slot: root_sequence.clone(),
                stop: sync_shutdown.clone(),
                rotated: root_rotated.clone(),
            },
            run.writers(),
        );
        cluster::report_raft_floors(
            &raft_shards,
            link.clone(),
            membership.node_id.clone(),
            credential.clone(),
            sync_shutdown.clone(),
            run.writers(),
        );
        cluster::report_raft_copy_ids(
            &raft_shards,
            link.clone(),
            membership.node_id.clone(),
            credential.clone(),
            root_sequence.clone(),
            sync_shutdown.clone(),
            run.writers(),
        );
        cluster::report_storage_usage(
            &raft_shards,
            link.clone(),
            membership.node_id.clone(),
            storage_id,
            credential.clone(),
            root_sequence.clone(),
            sync_shutdown.clone(),
            run.writers(),
        );
        cluster::answer_stream_fences(&raft_shards, &root_sequence);
        cluster::answer_reform_surveys(
            &raft_shards,
            link.clone(),
            membership.node_id.clone(),
            credential.clone(),
            sync_shutdown.clone(),
            run.writers(),
        );
        cluster::write_alone_reforms(
            &raft_shards,
            link.clone(),
            membership.node_id.clone(),
            credential.clone(),
        );
    }
    starting_probes.stop().await;
    let metrics_listener = tokio::net::TcpListener::from_std(metrics_listener)
        .context("serve the metrics listener")?;
    let metrics_task = {
        let metrics_shutdown = metrics_shutdown.clone();
        tokio::spawn(crate::observability::serve_metrics(
            metrics_handle,
            metrics_listener,
            readiness.clone(),
            Arc::clone(&halted_replicas),
            crate::observability::backup::BackupOffsets {
                node_id: config.membership.as_ref().map(|m| m.node_id.clone()),
                ingress: ingress_router.clone(),
            },
            reports_tenant_keys.then(|| Arc::clone(&tenant_key_status)),
            async move { metrics_shutdown.cancelled().await },
        ))
    };

    // Loaded before anything binds, so unreadable key material fails startup.
    let client_tls = ClientTls::from_config(&config.client_tls)?;
    client_tls.spawn_reload(&accept_shutdown);
    let quic_servers = listeners::bind(&config, &client_tls)?;
    let key_store = Arc::new(
        ControlPlaneKeyStore::new(controlplane_url, Arc::new(TenantKeyCache::default()))
            .with_tenant_catalog(TenantCatalog::new(
                Arc::clone(&broker),
                catalog_seeded.clone(),
            )),
    );
    // Keeps cached keys current so no request waits on the control plane.
    tokio::spawn(Arc::clone(&key_store).renew_until(sync_shutdown.clone()));
    let auth = Arc::new(
        BrokerAuth::with_key_store(Arc::clone(&key_store))
            .with_subject_binding(config.client_tls.bind_subject)
            .with_client_verifier(client_tls.client_verifier()?)
            .with_client_roots(client_tls.client_roots())
            .with_lease_tokens(crate::serving::lease::LeaseTokens::from_env()?.map(Arc::new)),
    );
    // One set for every client listener, so the per-address cap and each
    // tenant's quota are per broker rather than per socket.
    let limits = crate::serving::limits::ListenerLimits::from_config(&config);
    crate::observability::tenants::set_max_tenants(config.limits.tenant_metrics_max);
    let kafka = listeners::bind_kafka(
        &config,
        &client_tls,
        &broker,
        &auth,
        listeners::KafkaClusterView {
            engine: &engine,
            client_endpoints: &client_endpoints,
            quotas: &limits.tenant_rates,
        },
    )
    .await?;
    let mqtt_writes = BrokerWrites::new(
        Arc::clone(&broker),
        Arc::clone(&engine),
        std::time::Duration::from_millis(config.publish_quorum_timeout_ms.max(1)),
    )
    .with_quotas(Arc::clone(&limits.tenant_rates))
    .with_cluster(Arc::clone(&client_endpoints));
    let mqtt_writes = match &peers {
        Some(pool) => mqtt_writes.with_forwarding(Arc::clone(pool), config.forward_budget()),
        None => mqtt_writes,
    };
    let mqtt = listeners::bind_mqtt(
        &client_tls,
        &auth,
        BrokerMounts::new(Arc::clone(&broker), ingress_router.clone()),
        BrokerReads::new(Arc::clone(&broker), ingress_router.clone()),
        mqtt_writes,
    )?;
    let mut accept_tasks = listeners::spawn_accept_loops(
        &quic_servers,
        listeners::AcceptLoops {
            broker: &broker,
            config: &config,
            auth: &auth,
            accept_shutdown: &accept_shutdown,
            connections: &connections,
            seeded: &clients,
            gate_readiness_on_sync,
            engine: &engine,
            peers: &peers,
            lease: &lease,
            client_endpoints: &client_endpoints,
            limits: &limits,
        },
    );
    if let Some(kafka) = kafka {
        accept_tasks.push(listeners::spawn_kafka(
            kafka,
            &accept_shutdown,
            &connections,
            &clients,
            gate_readiness_on_sync,
        ));
    }
    if let Some(mqtt) = mqtt {
        accept_tasks.push(listeners::spawn_mqtt(
            mqtt,
            &accept_shutdown,
            &connections,
            &clients,
            gate_readiness_on_sync,
        ));
    }

    // Set at each registration. The peer listener's handshake must tell "not
    // registered yet" from incarnation 0 and learn when it changes.
    let (registered, registered_watch) = tokio::sync::watch::channel(None);
    let (seeded_tx, seeded_rx) = tokio::sync::oneshot::channel();
    encryption::follow_tenants(&broker, &tenant_key_status);
    let controlplane_task = sync::spawn_catalog_sync(
        &config,
        &broker,
        &credential,
        &sync_shutdown,
        gate_readiness_on_sync,
        seeded_tx,
        &catalog_seeded,
        &key_store,
        &restore_checked,
        provisional,
        group,
    );
    sync::spawn_readiness_flip(
        gate_readiness_on_sync,
        &readiness,
        &draining,
        &seeded,
        seeded_rx,
        &listening,
        view.as_ref()
            .map(|_| (clients.clone(), registered_watch.clone())),
    );

    // Its own client: the heartbeat runs on a runtime of its own, and a pooled
    // connection belongs to the runtime that opened it.
    let heartbeat_link = config
        .membership
        .as_ref()
        .and(config.controlplane_url.as_deref())
        .map(|base_url| {
            replication::controlplane_link::HttpControlPlaneLink::new(
                crate::cluster::controlplane_client::build()
                    .expect("the control-plane client built once already"),
                base_url,
            )
        });
    let view_registered = registered_watch.clone();
    // Shared by membership and the view's writer, so a view membership forgets
    // is not written back.
    let view_file = durable_storage.as_ref().map(|storage| {
        crate::cluster::controlplane_view::ViewFile::new(storage.root().to_path_buf())
    });
    report_tenant_key_censuses(
        &config,
        tenant_keys.as_ref(),
        &credential,
        &root_sequence,
        storage_id,
        &sync_shutdown,
    )?;
    let membership = membership::spawn(
        &config,
        heartbeat_link,
        true,
        gate_readiness_on_sync,
        &seeded,
        &lease,
        &fleet,
        &credential,
        registered,
        storage_id,
        durable_storage.as_ref().map(|storage| storage.root()),
        view_file.clone(),
        view.as_ref()
            .map(|_| crate::cluster::membership::DeferredCheck::releasing(restore_checked.clone())),
        // Set once the Raft data root opens through the restore gate.
        root_sequence,
        &sync_shutdown,
    );
    // Its own token, so a stopping broker can stop taking forwarded writes
    // while it still sends over the pool.
    let peer_listener_shutdown = peer_shutdown.child_token();
    let peer_listener = cluster::bind_peer_listener(
        &config,
        &cluster,
        &engine,
        &broker,
        &auth,
        &peer_tls,
        peers.as_ref().map(|pool| pool.known_capabilities().clone()),
        storage_id,
        registered_watch,
        view.as_ref().map(|_| clients.clone()),
        // Peers suspect a broker that cannot serve clients yet, so they stand
        // for the shards it leads instead of waiting on it. After a start from
        // the view that lasts until it has registered.
        gate_readiness_on_sync.then_some(&clients),
        raft_shards.handler,
        &peer_listener_shutdown,
        raft_control_runtime,
    );
    // The last bind, with the client listeners, membership and the catalog
    // sync already running: they stop before storage closes.
    let peer_listener = match peer_listener {
        Ok(peer_listener) => peer_listener,
        Err(err) => {
            run.track(metrics_task);
            if let Some(task) = controlplane_task {
                run.track(task);
            }
            if let Some(membership) = membership {
                run.track(membership.handle);
            }
            for task in accept_tasks {
                run.track(task);
            }
            return Err(err);
        }
    };
    let shard_tasks = cluster::spawn_shard_tasks(cluster::ShardTaskDeps {
        config: &config,
        cluster: &cluster,
        link: &link,
        credential: &credential,
        client_endpoints: &client_endpoints,
        broker: &broker,
        fleet: &fleet,
        nodes: view.as_ref().map(from_view::nodes).unwrap_or_default(),
        engine_shards: raft_shards.engine_shards.clone(),
        raft_members: raft_shards.members.clone(),
        tenant_key_status: Some(&tenant_key_status),
        sync_shutdown: &sync_shutdown,
    });

    // Only where a restart could start from it: a cluster member with a data
    // directory whose routes come from the shard watch.
    let controlplane_view = match (&config.membership, &cluster, &view_file, &shard_tasks) {
        (Some(membership), Some((router, _, ownership)), Some(view_file), Some(_)) => {
            Some(crate::cluster::controlplane_view::spawn(
                crate::cluster::controlplane_view::Sources {
                    node_id: membership.node_id.clone(),
                    storage_id,
                    registered: view_registered,
                    fleet: Arc::clone(&fleet),
                    catalog_seeded: catalog_seeded.clone(),
                    ownership: Arc::clone(ownership),
                    ownership_changes: ownership.read().await.changes(),
                    router: Arc::clone(router),
                    broker: Arc::clone(&broker),
                },
                view_file.clone(),
            ))
        }
        _ => None,
    };

    // After the last bind: anything bound below here could fail after ready.
    listening.cancel();

    // Only while the shard watch runs is there anything to hand off, and
    // anything to tell this broker when it is done.
    let ownership = shard_tasks
        .as_ref()
        .and(cluster.as_ref())
        .map(|(_, _, ownership)| Arc::clone(ownership));
    let running = shutdown::Running {
        config,
        ownership,
        readiness,
        draining,
        accept_shutdown,
        connections,
        peers,
        peer_task: peer_listener.task,
        peer_shutdown,
        peer_listener_shutdown,
        accept_tasks,
        membership_client,
        credential,
        membership,
        credential_refresh,
        shard_tasks,
        sync_shutdown,
        group_refused,
        root_rotated,
        controlplane_task,
        controlplane_view,
        storage: shutdown::Storage {
            engine_shards: raft_shards.engine_shards,
            writers: run.writers().clone(),
            verdict: run.verdict(),
            broker: Arc::clone(&broker),
            run: durable_storage
                .as_ref()
                .map(|storage| (storage.root().to_path_buf(), storage_id)),
        },
        metrics_task,
        metrics_shutdown,
    };
    let stopped = running.wait(shutdown).await;
    running.drain(stopped).await
}

/// Offer `CLIENT_CERTS` to peers only when this broker binds token subjects
/// to client certificates: only then does it check a forwarded client chain.
/// A client CA alone is not enough, and a binding broker that did not offer
/// it would be sent no chains and refuse every forward from a certified
/// client.
fn offer_client_certs(config: &mut crate::config::BrokerConfig) {
    if let Some(peer) = config.peer_transport.as_mut() {
        peer.client_certs = config.client_tls.bind_subject;
    }
}

/// Send each tenant key census to the control plane, for a cluster member
/// that encrypts. Its registration comes from `registration`, filled by
/// membership.
fn report_tenant_key_censuses(
    config: &crate::config::BrokerConfig,
    keys: Option<&Arc<crate::cluster::tenant_keys::TenantKeyStore>>,
    credential: &Option<crate::cluster::credential::NodeCredential>,
    registration: &crate::cluster::membership::RootSequenceSlot,
    storage_id: felix_storage::StorageId,
    shutdown: &CancellationToken,
) -> Result<()> {
    use crate::cluster::tenant_keys::census_report;
    let (Some(keys), Some(membership), Some(base_url)) =
        (keys, &config.membership, &config.controlplane_url)
    else {
        return Ok(());
    };
    let registration = registration.clone();
    let reporter = census_report::Reporter {
        client: crate::cluster::controlplane_client::build()?,
        base_url: base_url.clone(),
        credential: credential.clone(),
        node_id: membership.node_id.clone(),
        registration: Box::new(move || registration.registration()),
        storage_id: Some(storage_id.to_hex()),
    };
    tokio::spawn(census_report::report_censuses(
        Arc::clone(keys),
        reporter,
        shutdown.clone(),
    ));
    Ok(())
}

/// Use only hybrid post-quantum key exchange on peer links when this broker
/// encrypts at rest: it has a root key and durable storage to seal. Entries
/// and snapshots cross those links decoded, so a classical exchange recorded
/// now would expose what the disk keeps sealed once it can be broken. Every
/// Felix build offers a hybrid group first, so this refuses no Felix peer.
fn hybrid_peer_key_exchange(config: &mut crate::config::BrokerConfig, durable: bool) {
    // A root key without durable storage encrypts nothing (`encryption::keyrings`).
    let encrypted = durable && config.encrypts();
    if let Some(peer) = config.peer_transport.as_mut() {
        peer.hybrid_key_exchange_only = encrypted;
    }
}

/// Say what runs this broker's durable stream shards.
fn log_shard_engine(engine: crate::config::ShardEngine, durable: bool) {
    use crate::config::ShardEngine;
    match engine {
        // A cluster member without a disk: the control plane gives it only
        // in-memory stream shards.
        ShardEngine::Raft if !durable => tracing::info!(
            "no durable storage (FELIX_DURABLE_STORAGE_DIR): this broker serves only in-memory \
             stream shards, each as a memory group"
        ),
        ShardEngine::Raft => tracing::info!("durable stream shards run on Raft"),
        ShardEngine::InMemory => tracing::info!(
            "no durable storage (FELIX_DURABLE_STORAGE_DIR): streams run as memory groups and \
             caches are kept in memory"
        ),
    }
}

#[cfg(test)]
mod tests;
