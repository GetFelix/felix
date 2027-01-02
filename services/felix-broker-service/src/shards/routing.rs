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

use felix_common::random::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use arc_swap::ArcSwap;
use felix_replication::controlplane_link::ControlPlaneLink;
use felix_replication::engine::CommitError;
use felix_router::{NodeAt, Resolution, ShardRouter, Unavailable};

use crate::cluster::lease::LeaseState;
use crate::cluster::lease::metrics as lease_metrics;
use crate::shards::lifecycle::fence::Fenced;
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

pub(crate) use super::engine::RaftShard;
pub(crate) use super::engine::leave_stores_to_engines;
pub use super::engine::{CommittedReads, StreamEngine};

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
    /// The broker's control-plane lease, once membership has one. Unset only
    /// where there is no control plane to grant one.
    lease: std::sync::OnceLock<Arc<LeaseState>>,
    /// Routes for the shards the hybrid does not run. They never reach the
    /// view, so they are asked for first.
    engine_shards: std::sync::OnceLock<Arc<dyn EngineShards>>,
    /// Runs inside [`IngressRouter::publish`] just before the view is stored,
    /// so a test can land a change between the read and the store. Held while
    /// the hook runs, so a hook must not call `publish` itself.
    #[cfg(test)]
    before_publish: std::sync::Mutex<Option<PublishHook>>,
}

#[cfg(test)]
type PublishHook = Box<dyn FnMut(&IngressRouter) + Send>;

/// The routes last published, behind one pointer.
struct View {
    routes: Arc<felix_router::Routes>,
    /// False on a cluster broker between startup and the routing feed's first
    /// `publish`. While false, an unknown shard is reported `NotReady` rather
    /// than `NotAssigned` so clients wait out startup instead of giving up.
    published: bool,
}

impl IngressRouter {
    pub fn new(router: Arc<ShardRouter>) -> Self {
        Self::with_published(router, true)
    }

    /// A router whose routing feed has not published yet. Until the first
    /// [`Self::publish`], unknown shards answer [`Reason::NotReady`] rather
    /// than [`Reason::NotAssigned`].
    pub fn new_awaiting_feed(router: Arc<ShardRouter>) -> Self {
        Self::with_published(router, false)
    }

    fn with_published(router: Arc<ShardRouter>, published: bool) -> Self {
        let view = ArcSwap::from_pointee(View {
            routes: router.routes(),
            published,
        });
        Self {
            router,
            view,
            lease: std::sync::OnceLock::new(),
            engine_shards: std::sync::OnceLock::new(),
            #[cfg(test)]
            before_publish: std::sync::Mutex::new(None),
        }
    }

    /// Whether the routing feed has published at least one routing snapshot.
    pub(crate) fn routes_published(&self) -> bool {
        self.view.load().published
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

    /// Refuse to acknowledge a write once the lease has lapsed, read against
    /// the clock. The write may already be in the log, so the refusal
    /// reports its outcome as unknown.
    pub(crate) fn answer_lease(&self) -> Result<(), CommitError> {
        if self.lease_valid() {
            return Ok(());
        }
        lease_metrics::record_refusal(lease_metrics::BOUNDARY_ACK);
        Err(CommitError::LeadershipLost {
            what: "write",
            detail: "this broker's control-plane lease lapsed",
        })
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
        let nodes = |broker: &str| self.router.node_at(broker);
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
    pub(crate) async fn engine_backup_members(&self) -> Vec<BackupMember> {
        match self.engine_shards.get() {
            Some(engine) => engine.backup_members().await,
            None => Vec::new(),
        }
    }

    /// Publish new routes.
    pub fn publish(
        &self,
        table: felix_router::RoutingTable,
        nodes: &HashMap<String, felix_router::NodeRef>,
    ) {
        let routes = self.router.publish(table, nodes);
        #[cfg(test)]
        if let Some(hook) = self.before_publish.lock().unwrap().as_mut() {
            hook(self);
        }
        self.store(View {
            routes,
            published: true,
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

    /// [`EngineShards::placement`] of the engine that took `key` out of the
    /// routing table.
    pub(crate) fn engine_placement(&self, key: &ShardKey) -> Option<EnginePlacement> {
        self.engine_shards.get()?.placement(key)
    }

    /// Whether `key` has a replica besides its leader. A shard with none has
    /// its majority in the leader alone, and nothing ships for it.
    pub fn replicated(&self, key: &ShardKey) -> bool {
        if self
            .view
            .load()
            .routes
            .table()
            .get(&to_router_key(key))
            .is_some_and(|route| !route.replicas.is_empty())
        {
            return true;
        }
        self.engine_placement(key)
            .is_some_and(|placed| placed.is_replicated())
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
    /// The engine that runs the shard here answers for it. Otherwise the
    /// routes say who the cluster believes owns it, and a shard they name this
    /// broker for that no engine has taken is not ready: serving it would
    /// acknowledge writes before it is open.
    pub fn dispatch(&self, key: &ShardKey) -> Dispatch {
        if let Some(dispatch) = self.engine_dispatch(key) {
            return dispatch;
        }
        self.dispatch_in(&self.view.load(), key)
    }

    /// [`Self::dispatch`] for a write.
    ///
    /// A shard whose owner has released it for a move is refused as moving
    /// rather than forwarded: the released group admits nothing, and the
    /// client's retry finds the successor once the routes name it.
    pub(crate) fn dispatch_write(&self, key: &ShardKey) -> Dispatch {
        self.dispatch_write_engine(key).0
    }

    /// [`Self::dispatch_write`], and whether another engine runs `key` here.
    pub(crate) fn dispatch_write_engine(&self, key: &ShardKey) -> (Dispatch, bool) {
        if let Some(dispatch) = self.engine_dispatch(key) {
            return (dispatch, true);
        }
        let view = self.view.load();
        if draining(&view, key) {
            return (Dispatch::Unavailable(Reason::Moving), false);
        }
        (self.dispatch_in(&view, key), false)
    }

    fn dispatch_in(&self, view: &View, key: &ShardKey) -> Dispatch {
        match self.router.resolve_with(&view.routes, &to_router_key(key)) {
            Resolution::Local { .. } => {
                // The cluster says ours, but no engine has taken the shard.
                if draining(view, key) {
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
                if !view.published {
                    Dispatch::Unavailable(Reason::NotReady)
                } else {
                    Dispatch::Unavailable(Reason::NotAssigned)
                }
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
    }
}

/// Whether `key`'s leader in `view` has been fenced for a move.
fn draining(view: &View, key: &ShardKey) -> bool {
    view.routes
        .table()
        .get(&to_router_key(key))
        .is_some_and(|route| route.draining)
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

/// [`dispatch`] for a write; see
/// [`IngressRouter::dispatch_write`].
pub(crate) async fn dispatch_write(
    ingress: Option<&IngressRouter>,
    engine: &StreamEngine,
    key: &ShardKey,
) -> Dispatch {
    match ingress {
        None => engine
            .standalone_dispatch_write(key)
            .await
            .unwrap_or(Dispatch::Local { generation: 0 }),
        Some(ingress) => ingress.dispatch_write(key),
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
    /// The offset after the furthest entry this member acknowledged (its
    /// commit index, or a write answered before its commit), while it leads
    /// `term` and serves it. Every write acknowledged before the read is
    /// below it.
    pub committed_end: Option<u64>,
    /// The term of that entry, set with it. A restore checks that the copy
    /// holds an entry of this term ending at `committed_end`.
    pub end_term: Option<u64>,
}

/// Placement metadata an engine retains for a shard it took out of the routing
/// table, for Kafka metadata, `AckDurability`, and `shard_inspect`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnginePlacement {
    pub generation: u64,
    pub leader: String,
    /// Replica node ids as the control plane placed them (the pending set while
    /// a change is pending, otherwise `assignment.replicas`).
    pub replicas: Vec<String>,
    pub draining: bool,
    pub successor: Option<String>,
}

impl EnginePlacement {
    /// Whether placement names at least one replica besides its leader.
    pub fn is_replicated(&self) -> bool {
        self.replicas
            .iter()
            .any(|replica| !replica.is_empty() && replica != &self.leader)
    }
}

/// Shards the Raft engine runs on this broker.
///
/// [`RaftShards`](crate::shards::raft::RaftShards) is the only engine; the
/// trait exists so the routing feed and the handlers' tests can stand in a
/// small fake. Only `take` has no default: every other method answers "this
/// engine has nothing to say", which a fake overrides where a test varies it.
pub trait EngineShards: Send + Sync {
    /// Take this engine's shards out of `assignments` and bring its members
    /// here in line with them. What is left is the in-memory streams'.
    /// Returns every shard taken with its stream's key mapping, whether or
    /// not this broker holds a member of it.
    ///
    /// The feed calls it first in every pass, so the lifecycle, its replica
    /// handler and the routes never see a shard taken here. The routing
    /// table still learns the taken streams' width and key mapping, which
    /// every broker answers clients with and maps keys by.
    fn take<'a>(
        &'a self,
        assignments: &'a mut HashMap<ShardKey, crate::shards::watch::ShardAssignment>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Taken> + Send + 'a>>;

    /// Where a request for `key` goes, when this engine runs the shard on
    /// this broker: here once it leads and may take writes, to the leader
    /// it follows (addressed through `nodes`) otherwise. With no member
    /// here, to the broker the shard's placement names as leader. `None`
    /// for a shard this engine does not run.
    fn dispatch(&self, key: &ShardKey, nodes: &dyn Fn(&str) -> Option<NodeAt>) -> Option<Dispatch> {
        let _ = (key, nodes);
        None
    }

    /// Placement metadata this engine retained for `key` after taking it out
    /// of the routing table. `None` when this engine does not know `key`.
    fn placement(&self, key: &ShardKey) -> Option<EnginePlacement> {
        let _ = key;
        None
    }

    /// The other broker the member of `key` here follows as its group's
    /// elected leader, for a client that connects to the leader itself
    /// (Kafka) rather than being forwarded. Unlike [`Self::dispatch`], not
    /// filtered by whether this broker may forward there or knows its
    /// address, and never a hop through a broker that only knows the leader.
    /// `None` when no member here follows another broker.
    fn elected_leader(&self, key: &ShardKey) -> Option<String> {
        let _ = key;
        None
    }

    /// Whether `key`'s subscribers and readers are served on this broker
    /// although it does not lead the shard: from the engine's log, up to
    /// what the engine committed here.
    fn serves_reads(&self, key: &ShardKey) -> bool {
        let _ = key;
        false
    }

    /// Whether this broker holds a member of `key`'s group. A broker with
    /// none routes by placement alone.
    fn holds(&self, key: &ShardKey) -> bool {
        let _ = key;
        false
    }

    /// Whether this broker leads `key` but no majority answered it lately.
    /// Its commit index has stopped, so it serves no reader.
    fn leads_unheard(&self, key: &ShardKey) -> bool {
        let _ = key;
        false
    }

    /// Whether this broker holds a member of `key` that hears no leader while
    /// placement names only other brokers. Requests for it are routed by
    /// placement, as on a broker that holds no member.
    fn placed_elsewhere(&self, key: &ShardKey) -> bool {
        let _ = key;
        false
    }

    /// Every member this engine runs here, for a backup point: its term, and
    /// its committed end while it leads and serves that term.
    fn backup_members<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn Future<Output = Vec<BackupMember>> + Send + 'a>> {
        Box::pin(std::future::ready(Vec::new()))
    }

    /// Hands over the feed's wake, for an engine that learns something
    /// between passes that the next pass must act on.
    fn wake_with(&self, wake: Arc<tokio::sync::Notify>) {
        let _ = wake;
    }

    /// Hands over the broker's lease, whose heartbeats bring the
    /// assignment feed's head.
    fn follow_lease(&self, lease: Arc<crate::cluster::lease::LeaseState>) {
        let _ = lease;
    }

    /// Set of off-placement Raft shards with members still open here, so the
    /// shard watch rereads snapshots for in-place `raft_voters` updates (#3195).
    fn unplaced_shards(
        &self,
    ) -> Option<Arc<parking_lot::Mutex<felix_common::random::HashSet<ShardKey>>>> {
        None
    }

    /// Refresh Raft admission liveness at the start of a feed pass so a slow
    /// `take` pass does not let blank-copy admissions lapse (#2927).
    fn admit_as_of(&self, as_of: Option<tokio::time::Instant>) {
        let _ = as_of;
    }

    /// Callback the shard watch invokes whenever a poll reaches the control
    /// plane, keeping Raft admissions live while `take` is in flight (#2927).
    fn admit_refresher(&self) -> Option<Arc<dyn Fn(tokio::time::Instant) + Send + Sync>> {
        None
    }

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

    /// Whether a timer tick can skip [`Self::take`], [`Self::serve_memory`],
    /// the routing table build, and the publish because neither
    /// `ownership_changes`, `catalog`, nor any engine input moved since the
    /// last full pass. Always returns `false` by default.
    fn unchanged(
        &self,
        ownership_changes: u64,
        catalog: &Arc<crate::cluster::node_catalog::NodeCatalog>,
    ) -> bool {
        let _ = (ownership_changes, catalog);
        false
    }

    /// Record the feed inputs read before cloning `assignments` for a full
    /// pass, so a change arriving mid-pass ends the quiet on the next tick.
    fn begin_pass(
        &self,
        ownership_changes: u64,
        catalog: &Arc<crate::cluster::node_catalog::NodeCatalog>,
    ) {
        let _ = (ownership_changes, catalog);
    }

    /// Called after each [`Self::take`] (or after a skipped quiet tick) with
    /// the view it read: the instant the request that fetched it started, and
    /// the feed sequence it reached.
    fn answered(&self, as_of: Option<tokio::time::Instant>, checkpoint: Option<u64>) {
        let _ = (as_of, checkpoint);
    }

    /// Wait until every replicated shard this broker leads has shipped its
    /// current tail to at least one voting follower. Called on graceful stop
    /// after client writes finish and before peer transport shuts down.
    fn wait_followers_caught_up(&self) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::ready(()))
    }

    /// Stop every member and close its log. The broker calls it once, when
    /// it stops, before storage is flushed. False when a log failed to
    /// close, here or earlier, so the stop may have left it unsynced.
    fn shutdown(&self) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(std::future::ready(true))
    }
}

/// The cluster state one task keeps in step. Grouped because they are only ever
/// used together, and only in the order this feed applies them.
pub struct FeedState {
    pub ownership: Arc<tokio::sync::RwLock<crate::shards::watch::ShardOwnership>>,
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
/// first, then publish the routes.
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
        let mut last_joint: Option<bool> = None;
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
            let newest = Arc::clone(&fetched.borrow_and_update());
            let (mut assignments, priors, as_of, admitted, checkpoint, ownership_seq) = {
                let owned = ownership.read().await;
                let ownership_seq = owned.changes().load(std::sync::atomic::Ordering::Acquire);
                let as_of = owned.as_of();
                let admitted = owned.admitted_as_of();
                let checkpoint = owned.checkpoint();
                if !woken
                    && Arc::ptr_eq(&newest, &catalog)
                    && last_joint == Some(joint)
                    && engine_shards
                        .as_ref()
                        .is_some_and(|engine| engine.unchanged(ownership_seq, &catalog))
                {
                    drop(owned);
                    if let Some(engine) = &engine_shards {
                        engine.admit_as_of(admitted);
                        engine.answered(as_of, checkpoint);
                    }
                    if let (Some(lease), Some(as_of)) = (ingress.lease(), as_of) {
                        lease.routes_current(as_of, checkpoint);
                    }
                    continue;
                }
                (
                    owned.assignments().clone(),
                    if joint {
                        owned.priors()
                    } else {
                        HashMap::default()
                    },
                    as_of,
                    admitted,
                    checkpoint,
                    ownership_seq,
                )
            };
            let taken = match &engine_shards {
                Some(engine_shards) => {
                    engine_shards.begin_pass(ownership_seq, &newest);
                    engine_shards.admit_as_of(admitted);
                    let taken = engine_shards.take(&mut assignments).await;
                    engine_shards.answered(as_of, checkpoint);
                    taken
                }
                None => Taken::new(),
            };
            // After the Raft engine took the durable ones, so only in-memory
            // shards are left to take.
            let in_memory = match &engine_shards {
                Some(_) => take_stream_shards(&mut assignments),
                None => HashMap::default(),
            };

            if let Some(engine) = &engine_shards {
                engine.serve_memory(&in_memory).await;
                // Routed like any other shard, so every broker forwards to
                // the owner.
                assignments.extend(in_memory);
            }
            if !Arc::ptr_eq(&newest, &catalog) {
                catalog = newest;
                if let Some(endpoints) = &client_endpoints {
                    endpoints.refresh(&catalog);
                }
            }

            let table = routing_table_from(&assignments, &catalog.nodes)
                .with_priors(priors)
                .with_placed_elsewhere(
                    taken
                        .iter()
                        .map(|(key, routing)| (to_router_key(key), *routing)),
                );
            ingress.publish(table, &catalog.nodes);
            last_joint = Some(joint);
            crate::shards::watch::metrics::set_catalog_nodes(catalog.nodes.len());
            // After the publish, so a lease held back for the routes serves
            // only on routes at least as new as the renewal.
            if let (Some(lease), Some(as_of)) = (ingress.lease(), as_of) {
                lease.routes_current(as_of, checkpoint);
            }
            if woken {
                routes_changed.notify_one();
            }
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

#[cfg(test)]
mod tests;
