//! Ownership resolution on the ingress path.
//!
//! Every publish asks one question before anything else happens: is this shard
//! mine? The answer is `Local`, `Forward`, or a typed refusal — never a
//! shrug. A broker that treats an unresolved shard as its own is a broker
//! writing data another node owns.
//!
//! **Single-node brokers are unaffected.** A broker with no cluster identity has
//! no router to consult and no assignments to honour, so dispatch is `Local` by
//! construction. Clustering is opt-in, and a broker that never joined one must
//! behave exactly as it did before this existed.

/// Map a request to a shard number.
///
/// Re-exported from `felix_wire::routing` rather than defined here: a client
/// that routes its publishes to the shard's owner has to reach the same answer
/// this broker does, and two copies of a hash are two things that can drift.
/// The wire crate is where both sides already meet.
pub use felix_wire::routing::shard_for;

pub mod hold;

use felix_common::random::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use arc_swap::ArcSwap;
use felix_replication::controlplane_link::ControlPlaneLink;
use felix_replication::engine::CommitError;
use felix_router::{Resolution, ShardRouter, Unavailable};

use crate::cluster::lease::LeaseState;
use crate::cluster::lease::metrics as lease_metrics;
use crate::shards::lifecycle::Phase;
use crate::shards::lifecycle::fence::{FenceGuard, Fenced, ShardFence};
use crate::shards::routing::hold::MoveHold;
use crate::shards::{ShardKey, ShardKind};

/// Bound on one node catalog read. A control plane that accepts the request
/// and never answers would otherwise stop every later refresh.
const CATALOG_FETCH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// What ingress should do with a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dispatch {
    /// Serve it here, at this generation.
    ///
    /// A write carries the generation to its claim, where the fence refuses it
    /// if the shard stopped serving in between. Zero on a single-node broker,
    /// which has no generations and no fence.
    Local { generation: u64 },
    /// Another node owns it. The publish is forwarded there over the internal
    /// protocol and its answer is relayed back to the client.
    Forward {
        node_id: String,
        advertise_addr: SocketAddr,
        /// The generation this broker resolved against.
        ///
        /// Carried to the owner, which compares it with its own. A mismatch in
        /// either direction is a typed answer and never a successful ownership
        /// claim — see `docs/internal-protocol.md`.
        generation: u64,
        /// The stream or cache incarnation the route is for, 0 for one from
        /// before incarnations. Carried to an owner that reads it, which
        /// refuses a forward routed by another incarnation's assignment.
        incarnation: u64,
    },
    /// Nobody can serve it right now, and this says why.
    Unavailable(Reason),
}

/// Why a request cannot be served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason {
    /// Placement has not assigned the shard.
    NotAssigned,
    /// The owner is known but unreachable or not live.
    OwnerUnavailable(String),
    /// This node owns the shard but has not finished opening it.
    ///
    /// Deliberately not `Local`: serving now would acknowledge a write against
    /// a log that is not yet recovered.
    NotReady,
    /// This node's copy of a Raft shard was stopped by a storage error.
    /// Retryable like [`Self::NotReady`]: another copy takes over, or this
    /// one rejoins once it is reopened. The error is not in the message: it
    /// can name the broker's data paths, so it goes to the broker log and
    /// `shard_inspect` only.
    CopyStopped,
    /// This node's routing view is behind the caller's.
    Stale { have: u64, wanted: u64 },
    /// The shard is moving to another broker and has not cut over yet.
    Moving,
    /// The leader is in a region this broker has no bridge to, so it will not
    /// forward there. A client that connects to the leader directly is not
    /// refused by this.
    RegionNotRoutable { region: String },
}

impl Reason {
    /// The `reason` a `shard_unavailable` error carries to the client.
    pub fn wire_name(&self) -> &'static str {
        use felix_wire::shard_unavailable_reason as wire;
        match self {
            Self::NotAssigned => wire::NOT_ASSIGNED,
            Self::OwnerUnavailable(_) => wire::OWNER_UNAVAILABLE,
            Self::NotReady | Self::CopyStopped => wire::NOT_READY,
            Self::Stale { .. } => wire::STALE,
            Self::Moving => wire::MOVING,
            Self::RegionNotRoutable { .. } => wire::REGION_NOT_ROUTABLE,
        }
    }
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotAssigned => write!(f, "shard is not assigned to any broker"),
            Self::OwnerUnavailable(detail) => write!(f, "shard owner is unavailable: {detail}"),
            Self::NotReady => write!(f, "this broker is still opening the shard"),
            Self::CopyStopped => write!(
                f,
                "this broker's copy of the shard was stopped by a storage error"
            ),
            Self::Stale { have, wanted } => {
                write!(
                    f,
                    "routing view is behind: have generation {have}, caller has {wanted}"
                )
            }
            Self::Moving => write!(f, "shard is moving to another broker"),
            Self::RegionNotRoutable { region } => write!(
                f,
                "shard leader is in region {region}, which this broker has no bridge to"
            ),
        }
    }
}

/// Shards this broker has opened, and the generation each was opened at.
///
/// Published as an immutable snapshot for the same reason routes are: the
/// publish path reads this on every request, and it must not take a lock a
/// writer can hold -- least of all an async one, which would put an await into
/// the hot path for a lookup that is two loads.
pub type ServableShards = HashMap<ShardKey, u64>;

pub(crate) use super::engine::RaftShard;
pub(crate) use super::engine::leave_stores_to_engines;
pub use super::engine::{
    CommittedReads, RaftIdempotentPublish, RaftPublish, RaftRefusal, StreamEngine,
};

/// Resolves ingress requests against cluster ownership.
///
/// Absent on a single-node broker — see [`dispatch`].
///
/// One `ArcSwap` load per request, so `dispatch` is synchronous and allocation
/// free. That is deliberate: it sits in front of every publish, and a resolver
/// that cost a lock or an await would show up in p999 long before it showed up
/// in a correctness test.
pub struct IngressRouter {
    router: Arc<ShardRouter>,
    view: ArcSwap<View>,
    fence: Arc<ShardFence>,
    /// The broker's control-plane lease, once membership has one. Unset only
    /// where there is no control plane to grant one.
    lease: std::sync::OnceLock<Arc<LeaseState>>,
    hold: MoveHold,
    /// Routes for the shards the hybrid does not run. They never reach the
    /// view, so they are asked for first.
    engine_shards: std::sync::OnceLock<Arc<dyn EngineShards>>,
    /// Runs inside [`IngressRouter::publish`] just before the view is stored,
    /// so a test can land a change between the read and the store. Held while
    /// the hook runs, so a hook must not call `publish` itself.
    #[cfg(test)]
    before_publish: std::sync::Mutex<Option<PublishHook>>,
    /// Tests only: see [`Self::lapse_lease_at_answer`].
    #[cfg(test)]
    lapse_at_answer: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
type PublishHook = Box<dyn FnMut(&IngressRouter) + Send>;

/// Routes and the servable set, published as one value.
///
/// Two swaps would leave a moment where one is updated and the other is not:
/// a new owner that has opened a shard but still routes it to the old leader,
/// or an old leader that has stopped serving but still routes it to itself.
struct View {
    routes: Arc<felix_router::Routes>,
    servable: ServableShards,
}

impl IngressRouter {
    /// `fence` is the one the shard lifecycle opens and closes; see
    /// [`crate::shards::lifecycle::ShardLifecycle::fence`].
    pub fn new(router: Arc<ShardRouter>, fence: Arc<ShardFence>) -> Self {
        let view = ArcSwap::from_pointee(View {
            routes: router.routes(),
            servable: ServableShards::default(),
        });
        Self {
            router,
            view,
            fence,
            lease: std::sync::OnceLock::new(),
            hold: MoveHold::disabled(),
            engine_shards: std::sync::OnceLock::new(),
            #[cfg(test)]
            before_publish: std::sync::Mutex::new(None),
            #[cfg(test)]
            lapse_at_answer: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Gate every write on `lease`. Called once, at startup, before any shard
    /// is served; a second call is ignored.
    pub fn bind_lease(&self, lease: Arc<LeaseState>) {
        let _ = self.lease.set(lease);
    }

    /// The lease bound with [`Self::bind_lease`], if any.
    pub fn lease(&self) -> Option<&Arc<LeaseState>> {
        self.lease.get()
    }

    /// Whether the lease, if one is bound, is valid right now against the
    /// clock, not the cached admission flag: a write can sit in a queue, or
    /// the process can be suspended, for longer than the lease had left.
    pub fn lease_valid(&self) -> bool {
        self.lease.get().is_none_or(|lease| lease.is_valid_now())
    }

    /// Refuse unless the lease is valid, whatever the shard's writes need.
    /// Group state is acknowledged on the leader alone, so a deposed leader
    /// taking it without the lease would lose it at the failover.
    pub fn require_lease(&self) -> Result<(), Fenced> {
        if self.lease_valid() {
            return Ok(());
        }
        lease_metrics::record_refusal(lease_metrics::BOUNDARY_COMMIT);
        Err(Fenced::LeaseLapsed)
    }

    /// Enter the shard's write fence for a write admitted at `generation`,
    /// then check the lease; see [`ShardFence::admit`].
    pub(crate) fn admit(&self, key: &ShardKey, generation: u64) -> Result<FenceGuard, Fenced> {
        let guard = self.fence.admit(key, generation)?;
        self.require_lease()?;
        Ok(guard)
    }

    /// Refuse to acknowledge a write once the lease has lapsed, read against
    /// the clock. The write may already be in the log, so the refusal
    /// reports its outcome as unknown.
    pub(crate) fn answer_lease(&self) -> Result<(), CommitError> {
        #[cfg(test)]
        if self
            .lapse_at_answer
            .load(std::sync::atomic::Ordering::SeqCst)
            && let Some(lease) = self.lease.get()
        {
            lease.surrender();
        }
        if self.lease_valid() {
            return Ok(());
        }
        lease_metrics::record_refusal(lease_metrics::BOUNDARY_ACK);
        Err(CommitError::LeadershipLost {
            what: "write",
            detail: "this broker's control-plane lease lapsed",
        })
    }

    /// Surrender the bound lease when the next answer reads it, so a test
    /// can lapse it after a write is done and before it is answered.
    #[cfg(test)]
    pub(crate) fn lapse_lease_at_answer(&self) {
        self.lapse_at_answer
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Route the shards `engine_shards` runs by what it says. Only the first
    /// call counts.
    pub fn set_engine_shards(&self, engine_shards: Arc<dyn EngineShards>) {
        let _ = self.engine_shards.set(engine_shards);
    }

    /// The in-memory shards released from this broker and closed here, for
    /// the heartbeat. Empty until the feed runs.
    pub(crate) fn released_memory_shards(&self) -> Vec<(ShardKey, u64)> {
        self.engine_shards
            .get()
            .map(|engine| engine.released_memory())
            .unwrap_or_default()
    }

    /// [`EngineShards::memory_reads`] of the engine that serves `key` in
    /// memory here: `None` when none does.
    pub(crate) fn engine_memory_reads(
        &self,
        key: &ShardKey,
    ) -> Option<Result<u64, felix_replication::raft::MemoryRefusal>> {
        self.engine_shards.get()?.memory_reads(key)
    }

    /// Where another engine sends `key`, when one runs it here. A local
    /// answer has no place in the hybrid's fence and needs no broker lease.
    ///
    /// A forward into a region this broker has no bridge to is refused, as
    /// the hybrid's routes refuse it: region policy does not depend on which
    /// engine runs the shard.
    pub(crate) fn engine_dispatch(&self, key: &ShardKey) -> Option<Dispatch> {
        let nodes = |broker: &str| self.router.node_addr(broker);
        let dispatch = self.engine_shards.get()?.dispatch(key, &nodes)?;
        if let Dispatch::Forward { node_id, .. } = &dispatch
            && let Some(node) = self.router.node(node_id)
            && !self.router.routes_to_region(&node.region)
        {
            return Some(Dispatch::Unavailable(Reason::RegionNotRoutable {
                region: node.region,
            }));
        }
        Some(dispatch)
    }

    /// [`EngineShards::elected_leader`] of the engine that runs `key` here.
    pub(crate) fn engine_elected_leader(&self, key: &ShardKey) -> Option<String> {
        self.engine_shards.get()?.elected_leader(key)
    }

    /// Whether another engine holds a member of `key` on this broker.
    pub(crate) fn engine_holds(&self, key: &ShardKey) -> bool {
        self.engine_shards
            .get()
            .is_some_and(|engine| engine.holds(key))
    }

    /// Whether the cluster last reported `node_id` able to serve. `None` for
    /// a node the catalog does not name.
    pub(crate) fn node_live(&self, node_id: &str) -> Option<bool> {
        self.router.node(node_id).map(|node| node.live)
    }

    /// Whether another engine serves `key`'s readers here without leading it.
    pub(crate) fn engine_serves_reads(&self, key: &ShardKey) -> bool {
        self.engine_shards
            .get()
            .is_some_and(|engine| engine.serves_reads(key))
    }

    /// Whether another engine leads `key` here unheard by a majority.
    pub(crate) fn engine_leads_unheard(&self, key: &ShardKey) -> bool {
        self.engine_shards
            .get()
            .is_some_and(|engine| engine.leads_unheard(key))
    }

    /// [`EngineShards::placed_elsewhere`] of the engine that runs `key` here.
    pub(crate) fn engine_placed_elsewhere(&self, key: &ShardKey) -> bool {
        self.engine_shards
            .get()
            .is_some_and(|engine| engine.placed_elsewhere(key))
    }

    /// [`EngineShards::backup_members`] of the engine that runs shards here.
    pub(crate) fn engine_backup_members(&self) -> Vec<BackupMember> {
        self.engine_shards
            .get()
            .map(|engine| engine.backup_members())
            .unwrap_or_default()
    }

    /// Hold writes to a moving shard under `hold` rather than refusing them.
    pub fn with_move_hold(mut self, hold: MoveHold) -> Self {
        self.hold = hold;
        self
    }

    /// The write fence every local write enters when it claims its place in
    /// the log. Here because every write path already holds this router.
    pub fn fence(&self) -> &Arc<ShardFence> {
        &self.fence
    }

    /// The limits writes to a moving shard are held under.
    pub fn move_hold(&self) -> &MoveHold {
        &self.hold
    }

    /// Publish new routes and the shards this broker can serve, together.
    ///
    /// The feed calls this after each lifecycle reconcile, which is the only
    /// thing that changes the servable set.
    pub fn publish(
        &self,
        table: felix_router::RoutingTable,
        nodes: &HashMap<String, felix_router::NodeRef>,
        servable: ServableShards,
    ) {
        let routes = self.router.publish(table, nodes);
        #[cfg(test)]
        if let Some(hook) = self.before_publish.lock().unwrap().as_mut() {
            hook(self);
        }
        self.store(View { routes, servable });
    }

    /// Replace the servable set, keeping the routes last published to the
    /// router.
    pub fn publish_servable(&self, servable: ServableShards) {
        self.store(View {
            routes: self.router.routes(),
            servable,
        });
    }

    /// The generation this broker currently leads `key` at, if it does.
    ///
    /// A publish waiting for a quorum needs it: the majority is over the
    /// replica set of *that* generation, and an acknowledgement from an older
    /// one does not count toward a newer one's quorum.
    pub fn generation(&self, key: &ShardKey) -> Option<u64> {
        match self.dispatch(key) {
            Dispatch::Local { generation } => Some(generation),
            _ => None,
        }
    }

    /// Whether `key` has a replica besides its leader. A shard with none has
    /// its majority in the leader alone, and nothing ships for it.
    pub fn replicated(&self, key: &ShardKey) -> bool {
        self.view
            .load()
            .routes
            .table()
            .get(&to_router_key(key))
            .is_some_and(|route| !route.replicas.is_empty())
    }

    /// The route last published for `key`: its leader and replicas.
    pub fn route(&self, key: &ShardKey) -> Option<felix_router::Route> {
        self.view
            .load()
            .routes
            .table()
            .get(&to_router_key(key))
            .cloned()
    }

    /// Every shard this broker leads and has opened, with the generation it
    /// leads each at.
    pub(crate) fn led_shards(&self) -> Vec<(ShardKey, u64)> {
        let view = self.view.load();
        view.servable
            .keys()
            .filter_map(|key| match self.dispatch_in(&view, key) {
                Dispatch::Local { generation } => Some((key.clone(), generation)),
                _ => None,
            })
            .collect()
    }

    /// How many shards this stream or cache was placed with.
    ///
    /// Read from the published routes, which is an `ArcSwap` load and no lock.
    pub fn shards_for(
        &self,
        kind: ShardKind,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> u32 {
        self.view.load().routes.table().shards_for(
            to_router_kind(kind),
            tenant_id,
            namespace,
            stream,
        )
    }

    /// This broker's node id, as the routes name it.
    pub(crate) fn local_node_id(&self) -> &str {
        self.router.local_node_id()
    }

    /// How the stream was placed, or `None` if the routing snapshot does not
    /// know it. See [`felix_router::RoutingTable::placement_for`].
    pub(crate) fn placement_for(
        &self,
        kind: ShardKind,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Option<felix_router::StreamPlacement> {
        self.view.load().routes.table().placement_for(
            to_router_kind(kind),
            tenant_id,
            namespace,
            stream,
        )
    }

    /// The shard `routing_key` belongs to, by the stream's own width and
    /// mapping. See [`felix_router::RoutingTable::shard_for_key`].
    pub(crate) fn shard_for_key(
        &self,
        kind: ShardKind,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        routing_key: Option<&[u8]>,
    ) -> u32 {
        self.view.load().routes.table().shard_for_key(
            to_router_kind(kind),
            tenant_id,
            namespace,
            stream,
            routing_key,
        )
    }

    /// The placed shard count, or `None` if the routing snapshot does not know
    /// this stream. See [`felix_router::RoutingTable::placed_shards_for`].
    pub fn placed_shards_for(
        &self,
        kind: ShardKind,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Option<u32> {
        self.view.load().routes.table().placed_shards_for(
            to_router_kind(kind),
            tenant_id,
            namespace,
            stream,
        )
    }

    /// Decide what to do with a request for `key`.
    ///
    /// Two sources have to agree. The routes say who the cluster believes owns
    /// the shard; the servable set says whether this broker has actually opened
    /// it. Trusting only the routes would serve writes during recovery;
    /// trusting only local state would keep serving a shard that has been
    /// reassigned.
    pub fn dispatch(&self, key: &ShardKey) -> Dispatch {
        if let Some(dispatch) = self.engine_dispatch(key) {
            return dispatch;
        }
        self.dispatch_in(&self.view.load(), key)
    }

    /// [`Self::dispatch`] for a write, waiting out a planned move.
    ///
    /// A shard between its fence and its cut-over is held until the routes
    /// show where it went, then dispatched there; see [`hold`]. So is one this
    /// broker has just taken and is still opening. A local answer
    /// comes with the write's place in the fence, entered here so a fence that
    /// closes before the write claims its offsets still counts it and the move
    /// waits for it.
    pub(crate) async fn dispatch_write(&self, key: &ShardKey) -> (Dispatch, Option<FenceGuard>) {
        let (dispatch, fenced, _) = self.dispatch_write_by(key).await;
        (dispatch, fenced)
    }

    /// [`Self::dispatch_write`], and whether another engine runs `key` here:
    /// what [`Self::engine_dispatch`]`.is_some()` would answer right after,
    /// without a second dispatch when the first already asked the engine.
    pub(crate) async fn dispatch_write_engine(
        &self,
        key: &ShardKey,
    ) -> (Dispatch, Option<FenceGuard>, bool) {
        let (dispatch, fenced, by) = self.dispatch_write_by(key).await;
        let other_engine = match by {
            AnsweredBy::Engine => true,
            AnsweredBy::View { waited: false } => false,
            // The engine may have taken the shard during the wait.
            AnsweredBy::View { waited: true } => self.engine_dispatch(key).is_some(),
        };
        (dispatch, fenced, other_engine)
    }

    async fn dispatch_write_by(
        &self,
        key: &ShardKey,
    ) -> (Dispatch, Option<FenceGuard>, AnsweredBy) {
        // Not held through an election: the group answers who leads next,
        // and the client's retry finds it.
        if let Some(dispatch) = self.engine_dispatch(key) {
            return (dispatch, None, AnsweredBy::Engine);
        }
        let mut held = None;
        let mut waited = false;
        loop {
            let changed = self.fence.changed().notified();
            tokio::pin!(changed);
            // Registered before the view is read, so a view published in
            // between still wakes this.
            changed.as_mut().enable();
            let view = self.view.load();
            let dispatch = self.dispatch_in(&view, key);
            let moving = match &dispatch {
                Dispatch::Local { generation } => match self.admit(key, *generation) {
                    Ok(fenced) => {
                        return (
                            settled(held, dispatch),
                            Some(fenced),
                            AnsweredBy::View { waited },
                        );
                    }
                    // No move to wait out: the write goes on without a place
                    // in the fence and is refused when it tries to enter it.
                    Err(Fenced::LeaseLapsed) => {
                        return (settled(held, dispatch), None, AnsweredBy::View { waited });
                    }
                    // The lifecycle closed the fence and the view that says
                    // why is a moment behind it.
                    Err(Fenced::NotServing) => true,
                },
                Dispatch::Unavailable(Reason::Moving) => true,
                // The write waits for a takeover as it waits out a move,
                // rather than failing the cut-over it arrived at.
                Dispatch::Unavailable(Reason::NotReady) => self.taking_over(key),
                // The leader named here is fenced and will not take it,
                // whether this broker would forward to it or cannot reach it.
                _ => draining(&view, key),
            };
            if !moving {
                return (settled(held, dispatch), None, AnsweredBy::View { waited });
            }
            if held.is_none() {
                match self.hold.begin() {
                    Ok(hold) => held = Some(hold),
                    Err(_) => return (gave_up(dispatch), None, AnsweredBy::View { waited }),
                }
            }
            let deadline = held.as_ref().map(hold::Held::deadline).expect("held");
            waited = true;
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                if let Some(hold) = held.take() {
                    hold.timed_out();
                }
                return (gave_up(dispatch), None, AnsweredBy::View { waited });
            }
        }
    }

    /// Wait until `key` is not moving, this broker's routes have reached
    /// `generation` (and `incarnation`, when the requester named one), and a
    /// shard this broker has just taken is serving, or the hold gives up.
    ///
    /// Routes for a newer incarnation than the requester named are settled
    /// at any generation: the ownership check refuses the forward, and no
    /// wait would change that.
    ///
    /// For a write forwarded here: the requester may have seen a cut-over this
    /// broker has not, may have sent it here in the gap before one, or may
    /// have sent it the moment the routes named this broker, while it still
    /// fences the replicas. Each settles in milliseconds, and the answer after
    /// waiting is a definite one, and usually a success.
    pub(crate) async fn settle(&self, key: &ShardKey, generation: u64, incarnation: Option<u64>) {
        let mut held = None;
        loop {
            let changed = self.fence.changed().notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let view = self.view.load();
            let unsettled = match view.routes.table().get(&to_router_key(key)) {
                Some(route) => {
                    route.draining
                        || match incarnation {
                            Some(sent) if sent != route.incarnation => route.incarnation < sent,
                            _ => route.generation < generation,
                        }
                }
                None => generation > 0 || incarnation.is_some(),
            } || (self.dispatch_in(&view, key)
                == Dispatch::Unavailable(Reason::NotReady)
                && self.taking_over(key));
            if !unsettled {
                if let Some(hold) = held {
                    hold::Held::settled(hold);
                }
                return;
            }
            if held.is_none() {
                match self.hold.begin() {
                    Ok(hold) => held = Some(hold),
                    Err(_) => return,
                }
            }
            let deadline = held.as_ref().map(hold::Held::deadline).expect("held");
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                if let Some(hold) = held.take() {
                    hold.timed_out();
                }
                return;
            }
        }
    }

    /// Whether this broker has just taken `key` and is opening it, which
    /// usually takes a round trip. `Active` too: the lifecycle opens the shard
    /// a moment before the servable set that says so is published.
    /// Not an open held for a retry (it keeps its error): that waits for
    /// descriptors to free up, which is no round trip, so it is refused now.
    fn taking_over(&self, key: &ShardKey) -> bool {
        self.fence.phase_of(key).is_some_and(|record| {
            matches!(record.phase, Phase::Opening | Phase::Active)
                && !(record.phase == Phase::Opening && record.error.is_some())
        })
    }

    fn dispatch_in(&self, view: &View, key: &ShardKey) -> Dispatch {
        match self.router.resolve_with(&view.routes, &to_router_key(key)) {
            Resolution::Local { generation } => {
                // The cluster says ours. Local readiness has the deciding vote,
                // and only at this exact generation: an older one means we have
                // not caught up with a reassignment that already happened.
                if view.servable.get(key) == Some(&generation) {
                    Dispatch::Local { generation }
                } else if draining(view, key) {
                    Dispatch::Unavailable(Reason::Moving)
                } else {
                    Dispatch::Unavailable(Reason::NotReady)
                }
            }
            Resolution::Remote {
                node_id,
                advertise_addr,
                generation,
                incarnation,
            } => Dispatch::Forward {
                node_id,
                advertise_addr,
                generation,
                incarnation,
            },
            Resolution::Stale { have, wanted } => {
                Dispatch::Unavailable(Reason::Stale { have, wanted })
            }
            Resolution::Unavailable(Unavailable::NoAssignment) => {
                Dispatch::Unavailable(Reason::NotAssigned)
            }
            Resolution::Unavailable(Unavailable::RegionNotRoutable { region }) => {
                Dispatch::Unavailable(Reason::RegionNotRoutable { region })
            }
            Resolution::Unavailable(other) => {
                Dispatch::Unavailable(Reason::OwnerUnavailable(other.to_string()))
            }
        }
    }

    fn store(&self, view: View) {
        self.view.store(Arc::new(view));
        self.fence.changed().notify_waiters();
    }
}

/// What answered a write's dispatch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AnsweredBy {
    /// Another engine that runs the shard here.
    Engine,
    /// The routes and the fence, after waiting out a move or not.
    View { waited: bool },
}

/// Whether `key`'s leader in `view` has been fenced for a move.
fn draining(view: &View, key: &ShardKey) -> bool {
    view.routes
        .table()
        .get(&to_router_key(key))
        .is_some_and(|route| route.draining)
}

fn settled(held: Option<hold::Held<'_>>, dispatch: Dispatch) -> Dispatch {
    if let Some(hold) = held {
        hold.settled();
    }
    dispatch
}

/// What a write is told when the hold gives up on a moving shard. Anything
/// but a local answer is refused as moving: forwarding to a fenced leader
/// would only be refused there. A local answer whose fence closed is left for
/// the claim to refuse, as it always did.
fn gave_up(dispatch: Dispatch) -> Dispatch {
    match dispatch {
        Dispatch::Local { .. } => dispatch,
        _ => Dispatch::Unavailable(Reason::Moving),
    }
}

/// Decide what to do with a request, for a broker that may or may not be in a
/// cluster.
///
/// `None` is a single-node broker: no identity, no assignments, nothing to
/// resolve against. Everything is local, at the term of the shard's Raft
/// group of one when `engine` runs it on one.
#[inline]
pub fn dispatch(
    ingress: Option<&IngressRouter>,
    engine: &StreamEngine,
    key: &ShardKey,
) -> Dispatch {
    match ingress {
        None => engine
            .standalone_dispatch(key)
            .unwrap_or(Dispatch::Local { generation: 0 }),
        Some(ingress) => ingress.dispatch(key),
    }
}

/// [`dispatch`] for a write, held through a planned move; see
/// [`IngressRouter::dispatch_write`].
pub(crate) async fn dispatch_write(
    ingress: Option<&IngressRouter>,
    engine: &StreamEngine,
    key: &ShardKey,
) -> (Dispatch, Option<FenceGuard>) {
    match ingress {
        None => (dispatch(None, engine, key), None),
        Some(ingress) => ingress.dispatch_write(key).await,
    }
}

pub(crate) fn to_router_key(key: &ShardKey) -> felix_router::ShardKey {
    felix_router::ShardKey {
        tenant_id: key.tenant_id.clone(),
        namespace: key.namespace.clone(),
        stream: key.stream.clone(),
        shard: key.shard,
        kind: to_router_kind(key.kind),
    }
}

/// The watch's kind and the router's kind are separate types on purpose — the
/// router is a library that does not know about the control plane's wire
/// format — so the two are mapped here, in one place.
pub(crate) fn to_router_kind(kind: ShardKind) -> felix_router::ShardKind {
    match kind {
        ShardKind::Stream => felix_router::ShardKind::Stream,
        ShardKind::Cache => felix_router::ShardKind::Cache,
    }
}

/// Build a routing table from what the watch currently holds.
///
/// Lives here rather than in the watch because it is the point where two
/// separate views -- ownership and node addresses -- are joined into the one
/// the hot path reads.
pub fn routing_table_from<A: std::hash::BuildHasher, N: std::hash::BuildHasher>(
    assignments: &std::collections::HashMap<ShardKey, crate::shards::watch::ShardAssignment, A>,
    nodes: &std::collections::HashMap<String, felix_router::NodeRef, N>,
) -> felix_router::RoutingTable {
    routing_table_of(assignments.values(), nodes)
}

/// [`routing_table_from`] for any set of assignments, so a caller can filter
/// one without copying the map it holds.
fn routing_table_of<'a, N: std::hash::BuildHasher>(
    assignments: impl Iterator<Item = &'a crate::shards::watch::ShardAssignment>,
    nodes: &std::collections::HashMap<String, felix_router::NodeRef, N>,
) -> felix_router::RoutingTable {
    felix_router::RoutingTable::build_with(
        assignments.map(|assignment| felix_router::Placed {
            key: to_router_key(&assignment.key),
            leader: assignment.leader.clone(),
            // While a change is pending the route names the new set, as it
            // did when a cut-over took the new set at once, and keeps the
            // control plane's set beside it for the acknowledgements.
            replicas: assignment.pending_set.as_ref().map_or_else(
                || assignment.replicas.clone(),
                |pending| pending.replicas.clone(),
            ),
            generation: assignment.generation,
            draining: assignment.is_draining(),
            successor: assignment.successor.clone(),
            routing: assignment.routing,
            incarnation: assignment.incarnation,
            fence_storage_ids: assignment.fence_storage_ids.clone(),
            member_storage_ids: assignment.member_storage_ids.clone(),
            pending: assignment
                .pending_set
                .as_ref()
                .map(|pending| felix_router::PendingChange {
                    generation: pending.generation,
                    leaving: std::iter::once(&assignment.leader)
                        .chain(&assignment.replicas)
                        .cloned()
                        .collect(),
                }),
            readmitted: assignment
                .readmitted
                .iter()
                .map(|entry| felix_router::Readmitted {
                    node: entry.node.clone(),
                    storage_id: entry.storage_id.clone(),
                    generation: entry.generation,
                    offset: entry.offset,
                })
                .collect(),
        }),
        nodes,
    )
}

/// The shards an engine took in one pass, each with its stream's key mapping.
pub type Taken = Vec<(ShardKey, felix_wire::routing::ShardRouting)>;

/// One member another engine runs on this broker, as a backup point reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupMember {
    pub key: ShardKey,
    /// The stream or cache incarnation the group runs.
    pub incarnation: u64,
    /// This member, as its group's membership names it.
    pub member: felix_replication::raft::MemberId,
    /// The member's current term.
    pub term: u64,
    /// The voter sets of the last membership in the member's log: one, or
    /// two while a change is joint. A backup point needs a majority of
    /// each to answer before it trusts the newest term it sees.
    pub voter_sets: Vec<std::collections::BTreeSet<felix_replication::raft::MemberId>>,
    /// The entry that membership is from, so the collector can tell which
    /// of several members' memberships is the newest.
    pub membership_at: Option<felix_replication::raft::LogPoint>,
    /// One past the furthest entry this member acknowledged (its commit
    /// index, or a write answered before its commit), while it leads `term`
    /// and serves it. Every write acknowledged before the read is below it.
    pub committed_end: Option<u64>,
    /// The term of the entry below `committed_end`, set with it. A restore
    /// checks the copy's entry there against it.
    pub end_term: Option<u64>,
}

/// Shards an engine other than the hybrid runs on this broker.
///
/// No method has a default: a wrapper such as `EngineMatch` that left one
/// out would answer for the engine it wraps with nothing, and the caller
/// could not tell that from an engine with nothing to say.
pub trait EngineShards: Send + Sync {
    /// Take this engine's shards out of `assignments` and bring its members
    /// here in line with them. What is left is the hybrid's. Returns every
    /// shard taken with its stream's key mapping, whether or not this
    /// broker holds a member of it.
    ///
    /// The feed calls it first in every pass, so the hybrid lifecycle, its
    /// replica handler and the routes never see a shard taken here: one
    /// shard is never opened by two engines. The routing table still learns
    /// the taken streams' width and key mapping, which every broker answers
    /// clients with and maps keys by.
    fn take<'a>(
        &'a self,
        assignments: &'a mut HashMap<ShardKey, crate::shards::watch::ShardAssignment>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>>;

    /// Where a request for `key` goes, when this engine runs the shard on
    /// this broker: here once it leads and may take writes, to the leader
    /// it follows (addressed through `nodes`) otherwise. With no member
    /// here, to the broker the shard's placement names as leader. `None`
    /// for a shard this engine does not run.
    fn dispatch(
        &self,
        key: &ShardKey,
        nodes: &dyn Fn(&str) -> Option<SocketAddr>,
    ) -> Option<Dispatch>;

    /// The other broker the member of `key` here follows as its group's
    /// elected leader, for a client that connects to the leader itself
    /// (Kafka) rather than being forwarded. Unlike [`Self::dispatch`], not
    /// filtered by whether this broker may forward there or knows its
    /// address, and never a hop through a broker that only knows the leader.
    /// `None` when no member here follows another broker.
    fn elected_leader(&self, key: &ShardKey) -> Option<String>;

    /// Whether `key`'s subscribers and readers are served on this broker
    /// although it does not lead the shard: from the engine's log, up to
    /// what the engine committed here.
    fn serves_reads(&self, key: &ShardKey) -> bool;

    /// Whether this broker holds a member of `key`'s group. A broker with
    /// none routes by placement alone.
    fn holds(&self, key: &ShardKey) -> bool;

    /// Whether this broker leads `key` but no majority answered it lately.
    /// Its commit index has stopped, so it serves no reader.
    fn leads_unheard(&self, key: &ShardKey) -> bool;

    /// Whether this broker holds a member of `key` that hears no leader while
    /// placement names only other brokers. Requests for it are routed by
    /// placement, as on a broker that holds no member.
    fn placed_elsewhere(&self, key: &ShardKey) -> bool;

    /// Every member this engine runs here, for a backup point: its term, and
    /// its committed end while it leads and serves that term.
    fn backup_members(&self) -> Vec<BackupMember>;

    /// Hands over the feed's wake, for an engine that learns something
    /// between passes that the next pass must act on.
    fn wake_with(&self, wake: Arc<tokio::sync::Notify>);

    /// Hands over the broker's lease, whose heartbeats bring the
    /// assignment feed's head.
    fn follow_lease(&self, lease: Arc<crate::cluster::lease::LeaseState>);

    /// Serve the in-memory stream shards in `assignments`, every one of
    /// this pass's feed, and close any other it serves. Called every pass.
    fn serve_memory<'a>(
        &'a self,
        assignments: &'a HashMap<ShardKey, crate::shards::watch::ShardAssignment>,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        let _ = assignments;
        Box::pin(std::future::ready(()))
    }

    /// Whether a new reader of `key` is served, when this engine serves it
    /// in memory here: the generation, or why not. `None` otherwise.
    fn memory_reads(
        &self,
        key: &ShardKey,
    ) -> Option<Result<u64, felix_replication::raft::MemoryRefusal>> {
        let _ = key;
        None
    }

    /// The in-memory shards this engine serves here, with their generations.
    fn memory_servable(&self) -> Vec<(ShardKey, u64)> {
        Vec::new()
    }

    /// The in-memory shards released from this broker whose groups have
    /// closed here, by the release's generation.
    fn released_memory(&self) -> Vec<(ShardKey, u64)> {
        Vec::new()
    }

    /// Called after each [`Self::take`] with the view it was given: the
    /// instant the request that fetched it started, and the feed sequence
    /// it reached.
    fn answered(&self, as_of: Option<tokio::time::Instant>, checkpoint: Option<u64>);

    /// Stop every member and close its log. The broker calls it once, when
    /// it stops, before storage is flushed. False when a log failed to
    /// close, here or earlier, so the stop may have left it unsynced.
    fn shutdown(&self) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + '_>>;
}

/// The cluster state one task keeps in step. Grouped because they are only ever
/// used together, and only in the order this feed applies them.
pub struct FeedState {
    pub ownership: Arc<tokio::sync::RwLock<crate::shards::watch::ShardOwnership>>,
    pub lifecycle: Arc<tokio::sync::Mutex<crate::shards::lifecycle::ShardLifecycle>>,
    pub store: Arc<dyn crate::shards::lifecycle::ShardStore>,
    pub ingress: Arc<IngressRouter>,
    /// Refreshed on the same tick as the catalog it is derived from, so what a
    /// client is told and what this broker forwards to cannot come from
    /// different fetches.
    pub client_endpoints: Option<Arc<crate::cluster::client_endpoints::ClientEndpoints>>,
    /// Notified by the watch when ownership changed. The feed acts on it at
    /// once instead of at its next tick.
    pub assignments_changed: Arc<tokio::sync::Notify>,
    /// Notified by the feed after it acts on a change, so replication ships a
    /// newly fenced or newly led shard without waiting for its own tick.
    pub routes_changed: Arc<tokio::sync::Notify>,
    /// Priors are read only once `joint_fence` is finalized here, so they are
    /// built only then.
    pub joint_fence: Option<Arc<felix_common::fleet::FleetGate>>,
    /// Node addresses to route by until the first catalog read lands: those
    /// a start from the control-plane view kept. Empty otherwise.
    pub nodes: HashMap<String, felix_router::NodeRef>,
    /// Whoever runs the shards the hybrid does not. `None` when it runs all.
    pub engine_shards: Option<Arc<dyn EngineShards>>,
}

/// What the feed needs to read the node catalog.
pub struct CatalogSource<L> {
    pub link: L,
    /// The same credential the assignment feed uses: `/v1/nodes` and
    /// `/v1/shard-assignments` both require `node.view:cluster:*`. Held, not
    /// copied, so a refresh reaches this feed too.
    pub token: Option<crate::cluster::credential::NodeCredential>,
}

/// Take every stream shard out of `assignments`. Called with what the Raft
/// engine left, which is only shards of streams registered in memory, so no
/// in-memory shard reaches the lifecycle.
fn take_stream_shards(
    assignments: &mut HashMap<ShardKey, crate::shards::watch::ShardAssignment>,
) -> HashMap<ShardKey, crate::shards::watch::ShardAssignment> {
    let keys: Vec<ShardKey> = assignments
        .keys()
        .filter(|key| key.kind == ShardKind::Stream)
        .cloned()
        .collect();
    keys.into_iter()
        .filter_map(|key| assignments.remove_entry(&key))
        .collect()
}

/// Keep local shard state and the routing table in step with the watch.
///
/// One task owns the sequence, so the two never disagree: reconcile local state
/// first, then publish what is servable and the routes together.
///
/// Runs on a tick, whenever the watch reports a change, and whenever a node
/// catalog refresh brings a different catalog. An assignment names an owner by
/// id, and only the catalog turns that into an address to forward to.
///
/// The catalog is read by a task of its own, and a pass publishes with the
/// newest one it has. A pass never waits on the control plane: an elected
/// leader is published from the election alone, and a candidate that has to
/// open within a few seconds would otherwise wait out a control plane that
/// accepts the request and never answers. A wake asks for a refresh too, because
/// a broker that restarted re-registers under the same id on new ports, and
/// nothing in the assignments says so.
pub fn spawn_feed<L: ControlPlaneLink>(
    state: FeedState,
    catalog_source: Option<CatalogSource<L>>,
    interval: std::time::Duration,
    shutdown: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let FeedState {
        ownership,
        lifecycle,
        store,
        ingress,
        client_endpoints,
        assignments_changed,
        routes_changed,
        joint_fence,
        nodes,
        engine_shards,
    } = state;
    // Seeded with the kept addresses, so a first read that fails still leaves
    // the feed something to route by.
    let (refreshed, mut fetched) =
        tokio::sync::watch::channel(Arc::new(crate::cluster::node_catalog::NodeCatalog {
            nodes,
            ..Default::default()
        }));
    let refresh_now = Arc::new(tokio::sync::Notify::new());
    let reads_catalog = catalog_source.is_some();
    if let Some(source) = catalog_source {
        tokio::spawn(refresh_catalog(
            source,
            refreshed,
            Arc::clone(&refresh_now),
            interval,
            shutdown.clone(),
        ));
    }
    tokio::spawn(async move {
        // Its own allocation, never the watch's, so the first pass always
        // refreshes the client endpoints.
        let mut catalog: Arc<crate::cluster::node_catalog::NodeCatalog> = Arc::default();
        // The first pass waits for the first read, which is bounded, so a
        // broker that starts with the control plane up never publishes routes
        // without addresses. Nothing is elected yet for it to hold up.
        if reads_catalog {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = fetched.changed() => {}
            }
        }
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // The assignments the last pass applied, to tell which are new.
        let mut applied = HashMap::default();
        let mut published_priors = HashMap::default();
        loop {
            // Ends with an error once there is no refresher, which disables
            // the branch rather than waking the loop.
            let woken = tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = ticker.tick() => false,
                _ = assignments_changed.notified() => {
                    refresh_now.notify_one();
                    true
                }
                Ok(()) = fetched.changed() => true,
            };

            let joint = joint_fence
                .as_ref()
                .is_some_and(|fleet| fleet.supports(felix_common::fleet::JOINT_FENCE));
            let (mut assignments, renewals, priors, as_of, checkpoint) = {
                let owned = ownership.read().await;
                (
                    owned.assignments().clone(),
                    owned.renewals().clone(),
                    if joint {
                        owned.priors()
                    } else {
                        HashMap::default()
                    },
                    owned.as_of(),
                    owned.checkpoint(),
                )
            };
            let taken = match &engine_shards {
                Some(engine_shards) => {
                    let taken = engine_shards.take(&mut assignments).await;
                    engine_shards.answered(as_of, checkpoint);
                    taken
                }
                None => Taken::new(),
            };
            // After the Raft engine took the durable ones, so only in-memory
            // shards are left to take. None of them reaches the lifecycle
            // below.
            let in_memory = match &engine_shards {
                Some(_) => take_stream_shards(&mut assignments),
                None => HashMap::default(),
            };

            // Shards new to this pass are routed as they open, not when the
            // whole pass is done: a bulk create opens hundreds one after
            // another. Only additions: every other route and its priors stay
            // as last published, and only a fence's own publish stops a shard
            // being served, until the pass has applied its changes. Not
            // before the first catalog, which
            // would publish every remote shard without an address.
            let mut early = EarlyRoutes {
                ingress: &ingress,
                catalog: &catalog.nodes,
                published_priors: &published_priors,
                local: ingress.local_node_id(),
                assignments: (!reads_catalog || !catalog.nodes.is_empty())
                    .then(|| early_assignments(&applied, &assignments, &priors))
                    .flatten(),
                last: None,
            };
            crate::shards::lifecycle::reconcile_reporting(
                &lifecycle,
                store.as_ref(),
                &assignments,
                &renewals,
                &mut early,
            )
            .await;
            if let Some(engine) = &engine_shards {
                engine.serve_memory(&in_memory).await;
                // Routed like any other shard, so every broker forwards to
                // the owner.
                assignments.extend(in_memory);
            }
            let newest = Arc::clone(&fetched.borrow_and_update());
            if !Arc::ptr_eq(&newest, &catalog) {
                catalog = newest;
                if let Some(endpoints) = &client_endpoints {
                    endpoints.refresh(&catalog);
                }
            }

            // Read after reconcile, so an open that just finished is included:
            // publishing the routes first would advertise this node as the
            // owner of a shard it has not opened. Held through the publish: a
            // fence publishes under this lock too, and one finishing between
            // the read and the publish would be undone until the next pass.
            let table = routing_table_from(&assignments, &catalog.nodes)
                .with_priors(priors.clone())
                .with_placed_elsewhere(
                    taken
                        .iter()
                        .map(|(key, routing)| (to_router_key(key), *routing)),
                );
            {
                let owned = lifecycle.lock().await;
                ingress.publish(table, &catalog.nodes, owned.servable());
            }
            published_priors = priors;
            crate::shards::watch::metrics::set_catalog_nodes(catalog.nodes.len());
            // After the publish, so a lease held back for the routes serves
            // only on routes at least as new as the renewal.
            if let (Some(lease), Some(as_of)) = (ingress.lease(), as_of) {
                lease.routes_current(as_of, checkpoint);
            }
            if woken {
                routes_changed.notify_one();
            }
            applied = assignments;
        }
    })
}

/// Read the node catalog on every tick and whenever the feed asks, and hand
/// the feed each one that differs from the last.
///
/// A failed read keeps the previous catalog: a control-plane blip must not
/// erase every address this broker can forward to and turn a healthy cluster
/// into one that refuses every remote publish. After a failure the next read
/// waits for the tick, so a control plane that is down is not asked again on
/// every assignment change.
async fn refresh_catalog<L: ControlPlaneLink>(
    source: CatalogSource<L>,
    refreshed: tokio::sync::watch::Sender<Arc<crate::cluster::node_catalog::NodeCatalog>>,
    refresh_now: Arc<tokio::sync::Notify>,
    interval: std::time::Duration,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut failing = false;
    let mut first = true;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = ticker.tick() => {}
            _ = refresh_now.notified(), if !failing => {}
        }
        // Read on every refresh rather than once, so a refreshed token is in
        // use from the next read.
        let bearer = source.token.as_ref().map(|token| token.bearer());
        let fetch = crate::cluster::node_catalog::fetch(
            &source.link,
            bearer.as_deref().map(String::as_str),
        );
        let fetched = tokio::select! {
            _ = shutdown.cancelled() => return,
            fetched = tokio::time::timeout(CATALOG_FETCH_TIMEOUT, fetch) => {
                fetched.unwrap_or_else(|_| Err(anyhow::anyhow!("timed out")))
            }
        };
        match fetched {
            Ok(fetched) => {
                failing = false;
                refreshed.send_if_modified(|current| {
                    if **current == fetched {
                        return first;
                    }
                    *current = Arc::new(fetched);
                    true
                });
            }
            Err(err) => {
                failing = true;
                tracing::warn!(error = %err, "node catalog refresh failed; keeping the last one");
                crate::shards::watch::metrics::record_catalog_refresh_failure();
                // The feed's first pass waits on the first read either way.
                if first {
                    refreshed.send_modify(|_| {});
                }
            }
        }
        first = false;
    }
}

/// The last applied assignments with this pass's new shards added, those new
/// shards' keys, and their priors; `None` when the pass names none.
fn early_assignments(
    applied: &HashMap<ShardKey, crate::shards::watch::ShardAssignment>,
    assignments: &HashMap<ShardKey, crate::shards::watch::ShardAssignment>,
    priors: &HashMap<felix_router::ShardKey, felix_router::PriorSet>,
) -> Option<EarlyAdditions> {
    let added: HashMap<_, _> = assignments
        .iter()
        .filter(|(key, _)| !applied.contains_key(*key))
        .map(|(key, assignment)| (key.clone(), assignment.clone()))
        .collect();
    if added.is_empty() {
        return None;
    }
    let priors = added
        .keys()
        .map(to_router_key)
        .filter_map(|key| priors.get(&key).map(|prior| (key, prior.clone())))
        .collect();
    let added_keys = added.keys().cloned().collect();
    let mut routes = applied.clone();
    routes.extend(added);
    Some(EarlyAdditions {
        routes,
        added: added_keys,
        priors,
    })
}

/// What a pass routes early: the last applied assignments with the new shards
/// added.
struct EarlyAdditions {
    routes: HashMap<ShardKey, crate::shards::watch::ShardAssignment>,
    /// The new shards in `routes`.
    added: felix_common::random::HashSet<ShardKey>,
    /// The new shards' priors.
    priors: HashMap<felix_router::ShardKey, felix_router::PriorSet>,
}

/// The view a reconcile pass publishes while it is still opening shards: the
/// live one, plus each new shard's route and every shard that now serves at
/// the generation routed here.
struct EarlyRoutes<'a> {
    ingress: &'a IngressRouter,
    catalog: &'a HashMap<String, felix_router::NodeRef>,
    /// The priors of the last end-of-pass publish.
    published_priors: &'a HashMap<felix_router::ShardKey, felix_router::PriorSet>,
    /// This broker's node id.
    local: &'a str,
    /// `None` when there is nothing to add.
    assignments: Option<EarlyAdditions>,
    last: Option<tokio::time::Instant>,
}

/// How often a pass republishes while it opens shards. Each publish rebuilds
/// the whole table, so a pass opening hundreds does not do it per shard.
const EARLY_PUBLISH_EVERY: std::time::Duration = std::time::Duration::from_millis(100);

impl crate::shards::lifecycle::PassProgress for EarlyRoutes<'_> {
    fn due(&self) -> bool {
        self.assignments.is_some()
            && self
                .last
                .is_none_or(|last| last.elapsed() >= EARLY_PUBLISH_EVERY)
    }

    /// The pass's own publish at the end follows regardless, so one skipped
    /// here is only late.
    fn opened(&mut self, servable: ServableShards) {
        let Some(early) = &self.assignments else {
            return;
        };
        self.last = Some(tokio::time::Instant::now());
        // Start from what is live, not from the last end-of-pass publish: a
        // fence finishing mid-pass publishes the servable set on its own, and
        // that adds and removes shards. Add every shard now serving at the
        // generation routed here; other removals wait for the pass's end.
        let mut early_servable = self.ingress.view.load().servable.clone();
        early_servable.extend(servable.into_iter().filter(|(key, generation)| {
            early
                .routes
                .get(key)
                .is_some_and(|assignment| assignment.generation == *generation)
        }));
        // A new shard this broker leads is routed once it serves, not when it
        // is named: replication starts shipping and fencing every led route it
        // sees, and hundreds of shards still opening would hold its pass
        // slots while their followers open copies, starving shards that
        // already take writes.
        // Filtered as the table is built, not by copying the map: this runs
        // under the lifecycle lock, and the map holds every shard (#2133).
        let routes = early.routes.iter().filter(|(key, assignment)| {
            let waiting = early.added.contains(*key)
                && assignment.leader == self.local
                && early_servable.get(*key) != Some(&assignment.generation);
            !waiting
        });
        let mut priors = self.published_priors.clone();
        priors.extend(
            early
                .priors
                .iter()
                .map(|(key, prior)| (key.clone(), prior.clone())),
        );
        self.ingress.publish(
            routing_table_of(routes.map(|(_, assignment)| assignment), self.catalog)
                .with_priors(priors),
            self.catalog,
            early_servable,
        );
    }
}

#[cfg(test)]
mod tests;
