//! A cluster member's shard ownership, its peer transport, and the tasks that
//! keep ownership and replication in step with the control plane.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use felix_broker::Broker;
use felix_router::ShardRouter;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::peer_dispatch;
use crate::cluster::client_endpoints::ClientEndpoints;
use crate::cluster::credential::NodeCredential;
use crate::config::BrokerConfig;
use crate::serving::auth::BrokerAuth;
use crate::shards::{lifecycle as shard_lifecycle, routing as shard_routing, watch as shard_watch};
use felix_replication as replication;
use felix_replication::controlplane_link::ControlPlaneLink;
use felix_replication::peer::{self, PeerPool, tls::PeerTls};

/// The router, ingress router and ownership of a cluster member.
pub(super) type ShardState = (
    Arc<ShardRouter>,
    Arc<shard_routing::IngressRouter>,
    Arc<tokio::sync::RwLock<shard_watch::ShardOwnership>>,
);

/// Cluster ownership, when this broker has an identity. Built before the
/// accept loop because the publish path consults it, and `None` on a
/// single-node broker so that path is a null check.
pub(super) fn shard_state(config: &BrokerConfig) -> Option<ShardState> {
    config.membership.as_ref().map(|membership| {
        let router = Arc::new(felix_router::ShardRouter::new(
            membership.node_id.clone(),
            membership.region.clone(),
            felix_router::RegionRouter::with_bridges(
                membership.region.clone(),
                membership.region_bridges.iter().cloned(),
            ),
        ));
        let ingress = Arc::new(if config.controlplane_url.is_some() {
            shard_routing::IngressRouter::new_awaiting_feed(Arc::clone(&router))
        } else {
            shard_routing::IngressRouter::new(Arc::clone(&router))
        });
        let ownership = Arc::new(tokio::sync::RwLock::new(
            shard_watch::ShardOwnership::default(),
        ));
        (router, ingress, ownership)
    })
}

/// The runtime cache groups' Raft control traffic runs on, when it needs
/// one of its own: timing and sending their heartbeat batches, sending
/// their heartbeats, votes and read indexes, and answering peers' ones.
/// Stream groups' messages, appends with entries, forwarded publishes and
/// every other request stay on the broker runtime, beside the groups and
/// fanout they feed.
///
/// Under eight cores stream groups get no group threads and their openraft
/// tasks run on the broker runtime, while the cache group has a thread of
/// its own from four cores up. Opening hundreds of shards at once kept the
/// broker runtime's queue 100 to 400 ms long, and the cache group's
/// heartbeats waited in it to be batched, sent and answered (#3808).
/// `None` keeps them on the broker runtime: with group threads it is not
/// busy, with no cache thread the cache group waits in that queue anyway,
/// and a broker with no peers sends none.
pub(super) fn raft_control_runtime(
    config: &BrokerConfig,
    settings: crate::config::RaftSettings,
) -> Option<tokio::runtime::Handle> {
    static RAFT_CONTROL: std::sync::OnceLock<Option<tokio::runtime::Runtime>> =
        std::sync::OnceLock::new();
    let has_peers = config.peer_transport.is_some() && config.membership.is_some();
    if !has_peers || !needs_raft_control_runtime(&timers(settings)) {
        return None;
    }
    RAFT_CONTROL
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(RAFT_CONTROL_THREADS)
                .thread_name("felix-raft-control")
                .enable_all()
                .build()
                .inspect_err(|err| {
                    tracing::warn!(error = %err, "could not start the runtime for Raft heartbeats, so they share the broker runtime");
                })
                .ok()
        })
        .as_ref()
        .map(|runtime| runtime.handle().clone())
}

/// The peer pool's endpoint on `runtime`. A control message goes around
/// the first connection only while the broker runtime has run within the
/// peer deadline, the time a leader gives any answer before counting the
/// call failed, and no append or other data-path request to that peer has
/// waited longer than that unanswered. So a leader whose broker runtime or
/// data path stalls stops heartbeating at most that much later than without
/// the control path, and its followers elect.
pub(super) fn control_endpoint(
    runtime: tokio::runtime::Handle,
    settings: crate::config::RaftSettings,
) -> peer::ControlEndpoint {
    peer::ControlEndpoint {
        runtime,
        progress_within: timers(settings).peer_deadline(),
    }
}

/// Its threads. They carry heartbeats and votes, not group work, so two
/// keep up on a small host.
const RAFT_CONTROL_THREADS: usize = 2;

/// Whether Raft heartbeats get a runtime of their own: when stream groups
/// share the broker runtime and the cache group does not.
fn needs_raft_control_runtime(timers: &replication::raft::RuntimeConfig) -> bool {
    timers.group_threads == 0 && timers.cache_threads > 0
}

/// Outbound peer connections, and the mTLS identity both ends of the peer
/// transport use.
///
/// Built before the accept loop because the publish path forwards through the
/// pool, for the same reason the router is: a publish must never arrive at a
/// broker that can resolve a remote owner and not reach it.
pub(super) fn connect_peers(
    config: &BrokerConfig,
    peer_shutdown: &CancellationToken,
    raft_control: Option<peer::ControlEndpoint>,
) -> Result<Peers> {
    // One identity for both ends of the peer transport, so a rotation
    // reaches the listener and the dialler together. Loaded before either
    // binds: unreadable key material is a misconfiguration to refuse at
    // startup, not a handshake to fail later.
    let peer_tls = match config
        .peer_transport
        .as_ref()
        .and_then(|peer| peer.tls.as_ref())
    {
        Some(paths) => {
            let tls = Arc::new(peer::tls::PeerTls::load(paths).context("load peer mTLS material")?);
            drop(Arc::clone(&tls).spawn_reload(peer_shutdown.clone()));
            Some(tls)
        }
        None => None,
    };
    let peers = match (&config.peer_transport, &config.membership) {
        (Some(peer_config), Some(membership_config)) => Some(
            peer::PeerPool::new_with_control(
                membership_config.node_id.clone(),
                peer::PeerTransportConfig {
                    forward_timeout: config.peer_forward_timeout(),
                    ..peer_config.clone()
                },
                peer_shutdown.clone(),
                peer_tls.clone(),
                raft_control,
            )
            .context("bind peer transport")?,
        ),
        _ => None,
    };
    Ok(Peers {
        tls: peer_tls,
        pool: peers,
    })
}

/// The peer mTLS identity and the outbound pool, each absent when not configured.
pub(super) struct Peers {
    pub(super) tls: Option<Arc<PeerTls>>,
    pub(super) pool: Option<Arc<PeerPool>>,
}

/// The broker-internal listener's task. Absent outside a cluster.
pub(super) struct PeerListener {
    pub(super) task: Option<JoinHandle<()>>,
}

/// The Raft shards a broker started with `FELIX_SHARD_ENGINE=raft` runs.
/// Both absent on every other broker.
#[derive(Default)]
pub(super) struct RaftShards {
    /// Takes its shards out of the routing feed's assignments.
    pub(super) engine_shards: Option<Arc<dyn shard_routing::EngineShards>>,
    /// Answers peers' Raft messages on the broker-internal listener.
    pub(super) handler: Option<Arc<dyn peer::RaftHandler>>,
    /// The members, for [`open_raft_root`] to let open and for the
    /// in-memory shards' memory groups.
    pub(super) members: Option<Arc<crate::shards::raft::RaftShards>>,
}

/// Start the group runtime and hand it this broker's Raft shards. Call it
/// before the peer listener binds and before the routing feed starts.
#[allow(clippy::too_many_arguments)]
pub(super) fn start_raft_shards(
    config: &BrokerConfig,
    settings: crate::config::RaftSettings,
    cluster: &Option<ShardState>,
    peers: &Option<Arc<PeerPool>>,
    broker: &Arc<Broker>,
    engine: &Arc<shard_routing::StreamEngine>,
    fleet: &Arc<felix_common::fleet::FleetGate>,
    transport_home: Option<tokio::runtime::Handle>,
) -> Result<RaftShards> {
    use replication::raft::{GroupRuntime, PeerTransport};

    let (Some(membership), Some(pool), Some((router, _, _))) = (&config.membership, peers, cluster)
    else {
        anyhow::bail!("Raft shards need cluster membership and a peer transport");
    };
    let router = Arc::clone(router);
    let transport = PeerTransport::new(
        Arc::clone(pool),
        Arc::new(move |broker: &str| router.node_addr(broker)),
    );
    let runtime = GroupRuntime::start_on(
        membership.node_id.clone(),
        timers(settings),
        Arc::new(transport),
        transport_home,
    )
    .map_err(|err| anyhow::anyhow!("start the Raft group runtime: {err}"))?;
    let shards = crate::shards::raft::RaftShards::new(
        Arc::clone(broker),
        runtime.clone(),
        membership.node_id.clone(),
        Arc::clone(fleet),
    );
    engine.set_raft(Arc::clone(&shards));
    Ok(RaftShards {
        engine_shards: Some(Arc::clone(&shards) as Arc<dyn shard_routing::EngineShards>),
        handler: Some(Arc::new(runtime)),
        members: Some(shards),
    })
}

/// Start a standalone broker's Raft shards: a group of one for each durable
/// stream and cache shard, under [`standalone::LOCAL_MEMBER`], fed by
/// [`standalone::run`] off the broker's own registrations. There is no
/// peer, no internal listener and no control-plane placement. Call it before
/// any stream registers.
///
/// [`standalone::LOCAL_MEMBER`]: crate::shards::raft::standalone::LOCAL_MEMBER
/// [`standalone::run`]: crate::shards::raft::standalone::run
pub(super) fn start_standalone_raft_shards(
    settings: crate::config::RaftSettings,
    broker: &Arc<Broker>,
    engine: &Arc<shard_routing::StreamEngine>,
    fleet: &Arc<felix_common::fleet::FleetGate>,
    storage_id: felix_storage::StorageId,
    stop: &CancellationToken,
    writers: &tokio_util::task::TaskTracker,
) -> Result<RaftShards> {
    use crate::shards::raft::standalone::{self, LOCAL_MEMBER, NoPeers};
    use replication::raft::{GroupRuntime, RootOpened, open_root};

    let root = broker
        .durable_storage()
        .context("a standalone broker runs Raft shards only on durable storage")?
        .root()
        .to_path_buf();
    let runtime = GroupRuntime::start(LOCAL_MEMBER, timers(settings), Arc::new(NoPeers))
        .map_err(|err| anyhow::anyhow!("start the Raft group runtime: {err}"))?;
    let shards = crate::shards::raft::RaftShards::new(
        Arc::clone(broker),
        runtime,
        LOCAL_MEMBER.to_string(),
        Arc::clone(fleet),
    );
    engine.set_raft(Arc::clone(&shards));
    // Readers see only what a group committed, as on a cluster member.
    broker.set_read_bounds(Arc::new(crate::shards::routing::CommittedReads::new(
        Arc::clone(engine),
    )));
    let (members, broker, stop) = (Arc::clone(&shards), Arc::clone(broker), stop.clone());
    writers.spawn(async move {
        // The gate guards against a restored root voting in a group whose
        // other members remember its newer votes. A single voter has no
        // other member and no copy that could be ahead of its root, so it
        // vouches for the root itself: a copy at sequence 0 is never ahead.
        let own_copy = || async move {
            Some(felix_storage::raft_copy::ControlPlaneCopy {
                storage_id,
                sequence: 0,
            })
        };
        let root = loop {
            match open_root(&root, None, false, storage_id, own_copy, ROOT_RETRY, &stop).await {
                Ok(RootOpened::Open(opened)) => break Arc::new(opened),
                Ok(RootOpened::Stopped) => return,
                Ok(other) => {
                    tracing::error!(
                        root = %root.display(),
                        outcome = ?other,
                        "the Raft restore gate refused this standalone broker's data root; no \
                         Raft member opens",
                    );
                    return;
                }
                Err(err) => {
                    tracing::error!(
                        root = %root.display(),
                        error = %err,
                        "could not run the Raft restore gate on the data root; retrying",
                    );
                    tokio::select! {
                        () = stop.cancelled() => return,
                        () = tokio::time::sleep(ROOT_RETRY) => {}
                    }
                }
            }
        };
        members.set_root(root);
        standalone::run(members, broker, standalone::Disk::Root, stop).await;
    });
    Ok(RaftShards {
        engine_shards: Some(Arc::clone(&shards) as Arc<dyn shard_routing::EngineShards>),
        handler: None,
        members: Some(shards),
    })
}

/// Start the memory-only runtime of a standalone broker without durable
/// storage: each in-memory stream shard runs as a memory group of one, fed
/// by [`standalone::run`], and no member ever opens on a disk. Call it
/// before any stream registers.
///
/// [`standalone::run`]: crate::shards::raft::standalone::run
pub(super) fn start_memory_only_shards(
    settings: crate::config::RaftSettings,
    broker: &Arc<Broker>,
    engine: &Arc<shard_routing::StreamEngine>,
    fleet: &Arc<felix_common::fleet::FleetGate>,
    stop: &CancellationToken,
    writers: &tokio_util::task::TaskTracker,
) -> Result<RaftShards> {
    use crate::shards::raft::standalone::{self, LOCAL_MEMBER, NoPeers};
    use replication::raft::GroupRuntime;

    anyhow::ensure!(
        broker.durable_storage().is_none(),
        "the memory-only runtime is for a broker without durable storage"
    );
    let runtime = GroupRuntime::start(LOCAL_MEMBER, timers(settings), Arc::new(NoPeers))
        .map_err(|err| anyhow::anyhow!("start the Raft group runtime: {err}"))?;
    let shards = crate::shards::raft::RaftShards::new(
        Arc::clone(broker),
        runtime,
        LOCAL_MEMBER.to_string(),
        Arc::clone(fleet),
    );
    engine.set_raft(Arc::clone(&shards));
    standalone::begin(&shards);
    writers.spawn(standalone::run(
        Arc::clone(&shards),
        Arc::clone(broker),
        standalone::Disk::None,
        stop.clone(),
    ));
    Ok(RaftShards {
        engine_shards: Some(Arc::clone(&shards) as Arc<dyn shard_routing::EngineShards>),
        handler: None,
        members: Some(shards),
    })
}

/// The runtime's timers, with what the environment changed.
fn timers(settings: crate::config::RaftSettings) -> replication::raft::RuntimeConfig {
    let mut timers = replication::raft::RuntimeConfig::default();
    if let Some(lease) = settings.lease {
        timers.lease = lease;
    }
    if let Some(elections) = settings.elections_at_once {
        timers.max_elections_at_once = elections;
    }
    if let Some(longest) = settings.election_max {
        timers.election_max = longest;
    }
    if let Some(threads) = settings.group_threads {
        timers.group_threads = threads;
        timers.cache_threads = threads;
    }
    if let Some(every) = settings.cache_snapshot_every {
        timers.cache_snapshot_every = every;
    }
    if let Some(keep) = settings.cache_log_keep {
        timers.cache_log_keep = keep;
    }
    if let Some(permits) = settings.placed_permits {
        timers.placement.permits = permits;
    }
    if let Some(starts) = settings.placed_starts_per_second {
        timers.placement.starts_per_second = u32::try_from(starts).unwrap_or(u32::MAX);
    }
    timers
}

/// How often a data root the restore gate holds is checked again.
const ROOT_RETRY: Duration = Duration::from_secs(5);

/// What [`open_raft_root`] judges the data root on.
pub(super) struct RaftRoot<L> {
    pub(super) root: std::path::PathBuf,
    pub(super) witness: Option<std::path::PathBuf>,
    /// Cancelled once the start's restore check has answered. A rotation
    /// that check makes removes the mark log, so the gate waits for it.
    pub(super) restore_checked: CancellationToken,
    /// Set by a start from the control-plane view without the unified fence
    /// (never, now that it is always on), to the token cancelled once the broker has
    /// registered. The gate then judges the root on the run witness without
    /// waiting for the restore check, and the members that open vote but do
    /// not lead until the broker has registered.
    pub(super) votes_unchecked: Option<CancellationToken>,
    /// A start from the control-plane view: members also wait for the
    /// routing feed's first answer from the control plane
    /// (`RaftShards::hold_for_routes`).
    pub(super) from_view: bool,
    pub(super) link: Option<L>,
    pub(super) node_id: String,
    /// The storage id this run registers under.
    pub(super) storage_id: felix_storage::StorageId,
    pub(super) credential: Option<NodeCredential>,
    /// Set once the root opens, for the heartbeat.
    pub(super) slot: crate::cluster::membership::RootSequenceSlot,
    pub(super) stop: CancellationToken,
    /// Cancelled when the gate gave the root a new storage id: the broker
    /// stops, so the restart registers under it.
    pub(super) rotated: CancellationToken,
}

/// Run the restore gate on the data root, off the start: a root nothing
/// vouches for is held until the control plane answers with its copy of the
/// root sequence, and the broker serves its other shards meanwhile. Raft
/// members open once it passes. A root behind a copy gets a new storage id
/// and the broker stops. See `docs/per-shard-raft.md`, "The root
/// sequence".
///
/// With [`RaftRoot::votes_unchecked`] the gate does not wait for the
/// restore check: the run witness is the proof that the root is the one the
/// last run left, so its members vote while the control plane is down. See
/// `docs/per-shard-raft.md`, "Voting before the restore check".
pub(super) fn open_raft_root<L: ControlPlaneLink>(
    shards: &RaftShards,
    on: RaftRoot<L>,
    writers: &tokio_util::task::TaskTracker,
) {
    use crate::cluster::membership::registered;
    use felix_storage::raft_copy::ControlPlaneCopy;
    use replication::raft::{RootOpened, RootReport, open_root};

    let Some(members) = shards.members.clone() else {
        return;
    };
    if on.from_view {
        members.hold_for_routes();
    }
    writers.spawn(async move {
        match &on.votes_unchecked {
            Some(registered) => members.vote_unchecked_until(registered.clone()),
            None => tokio::select! {
                () = on.stop.cancelled() => return,
                () = on.restore_checked.cancelled() => {}
            },
        }
        // No answer and no record are both no copy.
        let (link, credential, node_id) = (
            on.link.as_ref(),
            on.credential.as_ref(),
            on.node_id.as_str(),
        );
        let (checked, unchecked) = (&on.restore_checked, on.votes_unchecked.is_some());
        let control_plane = move || async move {
            // A start that votes before its restore check found the control
            // plane down. Until the check hears from it, asking again would
            // only hold the vote up by a request timeout.
            if unchecked && !checked.is_cancelled() {
                return None;
            }
            let (storage_id, sequence) = registered(link?, node_id, credential?)
                .await
                .ok()??
                .root_sequence?;
            Some(ControlPlaneCopy {
                storage_id,
                sequence,
            })
        };
        let mut failed = false;
        let root = loop {
            // The restore check rotates a restored root itself, whether it
            // answered before the gate or answers after, so the gate is not
            // told of one.
            let opened = open_root(
                &on.root,
                on.witness.as_deref(),
                false,
                on.storage_id,
                control_plane,
                ROOT_RETRY,
                &on.stop,
            )
            .await;
            match opened {
                Ok(RootOpened::Open(root)) => break Arc::new(root),
                Ok(RootOpened::Stopped) => return,
                Ok(RootOpened::Rotated {
                    storage_id,
                    sequence,
                    witness,
                    control_plane,
                }) => {
                    // This run registered under the old id and its hybrid
                    // copies stopped being trusted with the rotation.
                    tracing::error!(
                        root = %on.root.display(),
                        storage_id = %storage_id,
                        sequence,
                        witness = ?witness,
                        control_plane = ?control_plane,
                        "this data root is behind a copy of its root sequence, as a restored \
                         snapshot is; gave it a new storage id and stopping, so it starts again \
                         under the new id and every Raft copy in it rejoins as a new member",
                    );
                    on.rotated.cancel();
                    return;
                }
                Ok(RootOpened::NotRegistered {
                    storage_id,
                    registered,
                }) => {
                    tracing::error!(
                        root = %on.root.display(),
                        storage_id = %storage_id,
                        registered = %registered,
                        "this data root's storage id is not the one this run registered under, \
                         as after a rotation that failed part way; stopping, so it starts again \
                         under the new id",
                    );
                    on.rotated.cancel();
                    return;
                }
                Err(err) => {
                    if !failed {
                        tracing::error!(
                            root = %on.root.display(),
                            error = %err,
                            "could not run the Raft restore gate on the data root; no Raft \
                             member opens until it runs",
                        );
                        failed = true;
                    }
                    tokio::select! {
                        () = on.stop.cancelled() => return,
                        () = tokio::time::sleep(ROOT_RETRY) => {}
                    }
                }
            }
        };
        // A file that does not decode is not read as 0: that would report
        // an acknowledgement this root may never have made.
        let placement_root = on.root.clone();
        match felix_common::blocking::spawn(move || {
            felix_storage::raft_copy::acked_placement_incarnation(&placement_root)
        })
        .await
        {
            Ok(Ok(acked)) => {
                on.slot.set_placement_root(on.root.clone(), acked);
            }
            Ok(Err(err)) => tracing::error!(
                root = %on.root.display(),
                error = %err,
                "could not read the placement incarnation this root acknowledged; not \
                 reporting one",
            ),
            Err(err) => tracing::error!(error = %err, "the placement incarnation read panicked"),
        }
        let reported = Arc::clone(&root);
        on.slot.set(move || {
            let report = RootReport::of(reported.mark_log());
            (report.storage_id, report.sequence)
        });
        members.set_root(root);
    });
}

/// Report the committed log id of every Raft group this broker leads, once
/// a second until `stop`. Only a broker that runs Raft shards and is a
/// cluster member has any to report.
pub(super) fn report_raft_floors<L: ControlPlaneLink>(
    shards: &RaftShards,
    link: Option<L>,
    node_id: String,
    credential: Option<NodeCredential>,
    stop: CancellationToken,
    writers: &tokio_util::task::TaskTracker,
) {
    let (Some(members), Some(link)) = (shards.members.clone(), link) else {
        return;
    };
    writers.spawn(crate::shards::raft::floor::run(
        members, link, node_id, credential, stop,
    ));
}

/// Report the storage sizes of every durable Raft group this broker leads and
/// its local `disk_low` flag to the control plane every 5 seconds until `stop`.
#[allow(clippy::too_many_arguments)]
pub(super) fn report_storage_usage<L: ControlPlaneLink>(
    shards: &RaftShards,
    link: Option<L>,
    node_id: String,
    storage_id: felix_storage::StorageId,
    credential: Option<NodeCredential>,
    registration: crate::cluster::membership::RootSequenceSlot,
    stop: CancellationToken,
    writers: &tokio_util::task::TaskTracker,
) {
    let (Some(members), Some(link)) = (shards.members.clone(), link) else {
        return;
    };
    writers.spawn(crate::shards::raft::storage_usage::run(
        members,
        link,
        node_id,
        storage_id,
        credential,
        registration,
        stop,
    ));
}

/// Report the copy id of every Raft member open here, so the control plane
/// can write each shard's target. Only a broker that runs Raft shards and is
/// a cluster member has any to report.
pub(super) fn report_raft_copy_ids<L: ControlPlaneLink>(
    shards: &RaftShards,
    link: Option<L>,
    node_id: String,
    credential: Option<NodeCredential>,
    registration: crate::cluster::membership::RootSequenceSlot,
    stop: CancellationToken,
    writers: &tokio_util::task::TaskTracker,
) {
    let (Some(members), Some(link)) = (shards.members.clone(), link) else {
        return;
    };
    writers.spawn(crate::shards::raft::copy_id::run(
        members,
        link,
        node_id,
        credential,
        registration,
        stop,
    ));
}

/// Answer the stream fences heartbeats carry with the Raft members this
/// broker has stopped. Only a broker that runs Raft shards holds any.
pub(super) fn answer_stream_fences(
    shards: &RaftShards,
    slot: &crate::cluster::membership::RootSequenceSlot,
) {
    let Some(members) = shards.members.clone() else {
        return;
    };
    slot.set_stop_check(Arc::new(move |fences| {
        let members = Arc::clone(&members);
        Box::pin(async move { members.stopped(fences).await })
    }));
}

/// Answer the control plane's re-form surveys about the Raft copies held
/// here. Only a broker that runs Raft shards and is a cluster member holds
/// any.
pub(super) fn answer_reform_surveys<L: ControlPlaneLink>(
    shards: &RaftShards,
    link: Option<L>,
    node_id: String,
    credential: Option<NodeCredential>,
    stop: CancellationToken,
    writers: &tokio_util::task::TaskTracker,
) {
    let (Some(members), Some(link)) = (shards.members.clone(), link) else {
        return;
    };
    writers.spawn(crate::shards::raft::reform_survey::run(
        members, link, node_id, credential, stop,
    ));
}

/// Let this broker's RF 1 Raft shards ask the control plane to record their
/// re-formed epoch after a relaxed crash.
pub(super) fn write_alone_reforms<L: ControlPlaneLink>(
    shards: &RaftShards,
    link: Option<L>,
    node_id: String,
    credential: Option<NodeCredential>,
) {
    let (Some(members), Some(link)) = (shards.members.clone(), link) else {
        return;
    };
    members.set_alone_writer(Arc::new(crate::shards::raft::alone_cluster::LinkWriter {
        link,
        node_id,
        credential,
    }));
}

/// Route the shards `shards` runs by what it says. Call it before the
/// routing feed starts.
pub(super) fn route_engine_shards(engine: &Arc<shard_routing::StreamEngine>, shards: &RaftShards) {
    if let (Some(ingress), Some(engine_shards)) = (engine.serving(), &shards.engine_shards) {
        ingress.set_engine_shards(Arc::clone(engine_shards));
    }
}

/// Bind and serve the broker-internal listener, when this broker is in a
/// cluster. This is the address `NodeSpec.advertise_addr` names, so it must be
/// up for peers to reach this node at all.
#[allow(clippy::too_many_arguments)]
pub(super) fn bind_peer_listener(
    config: &BrokerConfig,
    cluster: &Option<ShardState>,
    engine: &Arc<shard_routing::StreamEngine>,
    broker: &Arc<Broker>,
    auth: &Arc<BrokerAuth>,
    peer_tls: &Option<Arc<PeerTls>>,
    known_capabilities: Option<peer::KnownCapabilities>,
    storage_id: felix_storage::StorageId,
    incarnation: tokio::sync::watch::Receiver<Option<u64>>,
    clients: Option<CancellationToken>,
    serving: Option<&CancellationToken>,
    raft: Option<Arc<dyn peer::RaftHandler>>,
    peer_shutdown: &CancellationToken,
    raft_control: Option<tokio::runtime::Handle>,
) -> Result<PeerListener> {
    Ok(
        match (&config.peer_transport, &config.membership, cluster) {
            (Some(peer_config), Some(membership_config), Some((router, _, _))) => {
                let handler = peer_handler(config, router, engine, broker, auth);
                let handler = match clients {
                    Some(clients) => handler.serving_clients_after(clients),
                    None => handler,
                };
                let server = peer::PeerServer::bind_with_tls(
                    membership_config.node_id.clone(),
                    peer_config,
                    Arc::new(handler),
                    peer_tls.clone(),
                )
                .context("bind broker-internal listener")?;
                let server = match raft_control {
                    Some(runtime) => server.with_control_listener(runtime)?,
                    None => server,
                };
                if let Some(Ok(addr)) = server.control_addr() {
                    tracing::info!(%addr, "Raft control listener started");
                }
                // Shared with the pool, so a leader knows what a replica that
                // only ever dialled it can do.
                let server = match known_capabilities {
                    Some(known) => server.with_known_capabilities(known),
                    None => server,
                }
                .with_storage_identity(storage_id)
                .with_node_incarnation(incarnation);
                let server = match serving {
                    Some(serving) => server.with_serving(serving.clone()),
                    None => server,
                };
                let server = match raft {
                    Some(raft) => server.with_raft(raft),
                    None => server,
                };
                match &peer_config.tls {
                    Some(tls) => tracing::info!(
                        addr = %server.local_addr()?,
                        ca = %tls.ca_path,
                        "broker-internal listener started; peers must present a certificate \
                         from this CA issued to their node id",
                    ),
                    None => tracing::warn!(
                        addr = %server.local_addr()?,
                        "broker-internal listener started WITHOUT peer authentication: \
                         anything that can reach it is a peer. Set FELIX_INTERNAL_TLS_CERT, \
                         FELIX_INTERNAL_TLS_KEY and FELIX_INTERNAL_TLS_CA, or keep the port \
                         reachable from brokers only; see docs/internal-protocol.md",
                    ),
                }
                PeerListener {
                    task: Some(tokio::spawn(server.serve(peer_shutdown.clone()))),
                }
            }
            _ => PeerListener { task: None },
        },
    )
}

/// What answers every request a peer sends this broker.
pub(super) fn peer_handler(
    config: &BrokerConfig,
    router: &Arc<ShardRouter>,
    engine: &Arc<shard_routing::StreamEngine>,
    broker: &Arc<Broker>,
    auth: &Arc<BrokerAuth>,
) -> peer_dispatch::BrokerPeerHandler {
    let advertise_addr = config
        .membership
        .as_ref()
        .map(|membership| membership.advertise_addr.clone())
        .unwrap_or_default();
    peer_dispatch::BrokerPeerHandler::new(crate::serving::forward::ForwardingHandler::new(
        Arc::clone(broker),
        Arc::clone(engine),
        Arc::clone(router),
        advertise_addr,
        Duration::from_millis(config.publish_quorum_timeout_ms.max(1)),
        Arc::clone(auth),
    ))
}

/// The shard watch and the routing feed.
pub(super) struct ShardTasks {
    pub(super) watch: JoinHandle<()>,
    pub(super) feed: JoinHandle<()>,
}

/// What the shard tasks read and publish to.
pub(super) struct ShardTaskDeps<'a, L> {
    pub(super) config: &'a BrokerConfig,
    pub(super) cluster: &'a Option<ShardState>,
    /// The control plane.
    pub(super) link: &'a Option<L>,
    pub(super) credential: &'a Option<NodeCredential>,
    pub(super) client_endpoints: &'a Arc<ClientEndpoints>,
    pub(super) broker: &'a Arc<Broker>,
    pub(super) fleet: &'a Arc<felix_common::fleet::FleetGate>,
    /// Node addresses from the control-plane view, routed by until the
    /// first node catalog read.
    pub(super) nodes: felix_common::random::HashMap<String, felix_router::NodeRef>,
    /// Whoever runs the durable shards: the Raft engine.
    pub(super) engine_shards: Option<Arc<dyn shard_routing::EngineShards>>,
    /// The Raft engine's members, whose runtime runs the in-memory shards'
    /// memory groups.
    pub(super) raft_members: Option<Arc<crate::shards::raft::RaftShards>>,
    /// Wakes the shard watch/feed when tenant encryption keys arrive or change.
    pub(super) tenant_key_status: Option<&'a Arc<crate::cluster::tenant_keys::Status>>,
    pub(super) sync_shutdown: &'a CancellationToken,
}

/// Shard ownership: follow the control plane's assignments, and keep local
/// state and the routing table in step with them. The Raft engine takes every
/// stream shard, the in-memory ones as memory groups.
pub(super) fn spawn_shard_tasks<L>(deps: ShardTaskDeps<'_, L>) -> Option<ShardTasks>
where
    L: ControlPlaneLink + Clone,
{
    let ShardTaskDeps {
        config,
        cluster,
        link,
        credential,
        client_endpoints,
        broker,
        fleet,
        nodes,
        engine_shards,
        raft_members,
        tenant_key_status,
        sync_shutdown,
    } = deps;
    match (cluster, link) {
        (Some((_, ingress, ownership)), Some(link)) => {
            let readers = shard_lifecycle::ShardReaders::new(Arc::clone(broker))
                .with_endpoints(Arc::clone(client_endpoints));
            if let Some(members) = &raft_members {
                members.memory().set_readers(readers.clone());
            }
            // Ends readers on a lapsed lease, or once this broker learns it
            // was deposed.
            tokio::spawn(readers.watch_leadership(
                ingress.lease().cloned(),
                engine_shards.clone(),
                sync_shutdown.clone(),
            ));
            // The watch wakes the feed, so a cut-over runs through both as
            // soon as it is written rather than a tick apart.
            let assignments_changed = Arc::new(tokio::sync::Notify::new());
            {
                let catalog_updated = broker.catalog_updated();
                let wake_feed = Arc::clone(&assignments_changed);
                let wake_shutdown = sync_shutdown.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = wake_shutdown.cancelled() => return,
                            _ = catalog_updated.notified() => wake_feed.notify_one(),
                        }
                    }
                });
            }
            if let Some(status) = tenant_key_status {
                status.wake_shards_with(Arc::clone(&assignments_changed));
            }
            if let Some(engine_shards) = &engine_shards {
                engine_shards.wake_with(Arc::clone(&assignments_changed));
                if let Some(lease) = ingress.lease() {
                    engine_shards.follow_lease(Arc::clone(lease));
                }
                if let Some(unplaced) = engine_shards.unplaced_shards() {
                    if let Ok(mut owned) = ownership.try_write() {
                        owned.set_unplaced(unplaced);
                    } else {
                        tracing::warn!(
                            "could not register unplaced Raft shard handle on shard watch"
                        );
                    }
                }
                if let Some(refresh) = engine_shards.admit_refresher() {
                    if let Ok(mut owned) = ownership.try_write() {
                        owned.set_admit_refresh(refresh);
                    } else {
                        tracing::warn!(
                            "could not register Raft admission refresher on shard watch"
                        );
                    }
                }
            }
            let watch = tokio::spawn(shard_watch::run(
                link.clone(),
                // The assignment feed is cluster metadata, so it is read with
                // the same credential the rest of membership uses.
                credential.clone(),
                Arc::clone(ownership),
                Arc::clone(&assignments_changed),
                Duration::from_millis(config.controlplane_sync_interval_ms),
                ingress.lease().cloned(),
                true,
                Some(Arc::new({
                    let broker = Arc::clone(broker);
                    move |tenant: &str, seq| broker.tenant_encrypts(tenant, seq)
                })),
                sync_shutdown.clone(),
            ));
            let feed = shard_routing::spawn_feed(
                shard_routing::FeedState {
                    ownership: Arc::clone(ownership),
                    ingress: Arc::clone(ingress),
                    client_endpoints: Some(Arc::clone(client_endpoints)),
                    assignments_changed,
                    routes_changed: Arc::new(tokio::sync::Notify::new()),
                    joint_fence: Some(Arc::clone(fleet)),
                    nodes,
                    engine_shards,
                },
                Some(shard_routing::CatalogSource {
                    link: link.clone(),
                    token: credential.clone(),
                }),
                Duration::from_millis(config.controlplane_sync_interval_ms),
                sync_shutdown.clone(),
            );
            Some(ShardTasks { watch, feed })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests;
