//! Moves an operator starts or cancels, and abandoning a shard's log.
//!
//! Each is one assignment write, decided like a placement step from the store
//! and fresh reports. The caller writes it only at the placement token and
//! generation it was decided from (`put_shard_assignment_if`), so a cancel or
//! start decided just before another step lands nothing rather than undoing
//! it or taking a slot that step took; the caller re-reads and decides again.
//! That is how a request on any instance keeps to the same limits as the
//! lease holder's placement.
use crate::store::MetadataStore;
use std::collections::BTreeSet;

use super::moves::MovePolicy;
use super::plan::plan_with;
use super::{Blocked, CaughtUp, Decision, MoveStep, Unplaceable, zones};
use crate::model::{
    AbandonEpochStart, AbandonError, Cache, MoveReason, Node, NodeLifecycle, ShardAssignment,
    ShardKey, ShardKind, ShardState, Stream,
};

/// What an operator's request is decided against: one read of the catalog.
pub struct Catalog<'a> {
    pub streams: &'a [Stream],
    pub caches: &'a [Cache],
    pub nodes: &'a [Node],
    pub existing: &'a [ShardAssignment],
    pub caught_up: &'a dyn CaughtUp,
    pub policy: MovePolicy,
}

/// The write an operator's request calls for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorStep {
    pub step: MoveStep,
    pub assignment: ShardAssignment,
    /// The generation it was decided from, and the only one it may be
    /// written over.
    pub expected_generation: u64,
    /// What a started move does to the shard's zone spread. `None` for a
    /// cancel or an abandon, and when no eligible broker reports a zone.
    pub zones: Option<ZoneImpact>,
}

/// How many failure domains a shard's live copies span now, and how many
/// placement expects them to span once a move cuts over. A broker without a
/// zone counts as a domain of its own, as it does in placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZoneImpact {
    pub before: usize,
    pub after: usize,
}

impl ZoneImpact {
    /// Whether the shard would span fewer zones after the move.
    pub fn narrows(&self) -> bool {
        self.after < self.before
    }
}

/// An [`OperatorStep`] and the placement token read before the catalog it was
/// decided from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FencedStep {
    pub(super) step: OperatorStep,
    pub(super) fence: u64,
}

/// Why a request was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// The shard has no assignment, or its stream or cache is gone.
    UnknownShard,
    /// The destination is not a registered node.
    UnknownNode(String),
    /// The destination is registered but not live.
    NotLive {
        node: String,
        lifecycle: NodeLifecycle,
    },
    /// The destination's copy of the shard is halted: its leader has stopped
    /// shipping to it, so a move there would never catch up.
    DestinationHalted { node: String, reason: String },
    /// The destination already leads the shard.
    AlreadyLeads(String),
    /// The destination is at its `max_shards` cap.
    AtCapacity(String),
    /// The destination is marked internal, which holds no tenant's shard.
    InternalNode(String),
    /// The destination has no durable storage, and the shard is a durable
    /// stream's or a cache's.
    NoDurableStorage(String),
    /// The tenant has an encryption key and the node has no encryption root
    /// key, so it would not open the shard.
    NoRootKey(String),
    /// The destination's region may not hold this stream's data: it is not
    /// the stream's region and has no bridge from it.
    RegionNotAllowed {
        node: String,
        region: String,
        home: String,
    },
    /// A move or replacement is already in progress; cancel it first.
    Moving,
    /// The leader is down; failover places the shard, not a move.
    LeaderUnavailable(String),
    /// A move limit is reached.
    Blocked(Blocked),
    /// Nothing to cancel: no move in progress, or it has cut over.
    NotMoving,
    /// Nothing to abandon: the shard is not waiting on a log that is out of
    /// reach. Its leader serves it, or a replica can take over without loss.
    NotStranded,
    /// The log was given up, but no node can take the shard.
    Unplaceable(Unplaceable),
    /// A cut-over's set change is pending. It ends on the leader's report, a
    /// timeout or a failover; a cancel ends it, a move cannot.
    SetChangePending,
    /// The shard's engine is Raft. The control plane no longer places it, so
    /// there is nothing to move, cancel or give up here.
    Switched,
    /// A Raft shard's destination is a learner of its group: a change that
    /// adds it is still in progress.
    NotAMember(String),
    /// A Raft shard's log cannot be abandoned while this broker, placed in
    /// its group's epoch and so possibly holding a copy, is not declared dead.
    NotDeclaredDead(String),
    /// An abandon of a Raft shard's log needs every broker to support it.
    AbandonUnsupported,
    /// The abandon of a Raft shard's log cannot be written as asked.
    AbandonRefused(String),
    /// A Raft shard's set cannot change yet: the group's target for its
    /// current set is not stored, or the group has not formed on it.
    SetUnsettled,
    /// A Raft shard's set cannot change while this member is not serving:
    /// the joint change needs a majority of both sets.
    MemberDown(String),
}

impl Refused {
    /// A stable name for the API's error code.
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnknownShard => "unknown_shard",
            Self::UnknownNode(_) => "unknown_node",
            Self::NotLive { .. } => "destination_not_live",
            Self::DestinationHalted { .. } => "destination_halted",
            Self::AlreadyLeads(_) => "already_leader",
            Self::AtCapacity(_) => "at_capacity",
            Self::InternalNode(_) => "internal_node",
            Self::NoDurableStorage(_) => "no_durable_storage",
            Self::NoRootKey(_) => "no_encryption_root_key",
            Self::RegionNotAllowed { .. } => "region_not_allowed",
            Self::Moving => "already_moving",
            Self::LeaderUnavailable(_) => "leader_unavailable",
            Self::Blocked(_) => "move_limit",
            Self::NotMoving => "not_moving",
            Self::NotStranded => "not_stranded",
            Self::Unplaceable(_) => "unplaceable",
            Self::SetChangePending => "set_change_pending",
            Self::Switched => "switched",
            Self::NotAMember(_) => "not_a_member",
            Self::NotDeclaredDead(_) => "not_declared_dead",
            Self::AbandonUnsupported => "abandon_unsupported",
            Self::AbandonRefused(_) => "abandon_refused",
            Self::SetUnsettled => "set_unsettled",
            Self::MemberDown(_) => "member_down",
        }
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownShard => write!(f, "no such shard, or it has no assignment"),
            Self::UnknownNode(node) => write!(f, "node {node} is not registered"),
            Self::NotLive { node, lifecycle } => {
                write!(f, "node {node} is {lifecycle:?}, not live")
            }
            Self::DestinationHalted { node, reason } => write!(
                f,
                "the copy of this shard on {node} is halted ({reason}); replication \
                 to it has stopped, so a move there would not finish"
            ),
            Self::AlreadyLeads(node) => write!(f, "node {node} already leads this shard"),
            Self::AtCapacity(node) => write!(f, "node {node} is at its max_shards capacity"),
            Self::InternalNode(node) => write!(
                f,
                "node {node} is marked internal (FELIX_NODE_ROLE) and holds no tenant shards"
            ),
            Self::NoDurableStorage(node) => write!(
                f,
                "node {node} has no durable storage and holds only in-memory stream shards"
            ),
            Self::NoRootKey(node) => write!(
                f,
                "node {node} has no encryption root key and this shard's tenant has an encryption key"
            ),
            Self::RegionNotAllowed { node, region, home } => write!(
                f,
                "node {node} is in region {region}, which has no bridge from this stream's region {home}"
            ),
            Self::Moving => write!(
                f,
                "a move or replacement is already in progress for this shard; cancel it first"
            ),
            Self::LeaderUnavailable(node) => write!(
                f,
                "leader {node} is not serving; failover places this shard, not a move"
            ),
            Self::Blocked(blocked) => write!(f, "{blocked}"),
            Self::NotMoving => write!(
                f,
                "no move is in progress for this shard; it may already have cut over"
            ),
            Self::NotStranded => write!(
                f,
                "this shard is not waiting on a lost log: its leader is serving, or a replica can take over"
            ),
            Self::Unplaceable(why) => write!(f, "{why}"),
            Self::SetChangePending => write!(
                f,
                "a cut-over's replica set change is pending until the leader reports it on both sets"
            ),
            Self::Switched => write!(
                f,
                "this shard switched to Raft; its leader and members are no longer placed by the control plane"
            ),
            Self::NotDeclaredDead(node) => write!(
                f,
                "broker {node} may hold a copy of this Raft shard's log and is not declared dead; declare it dead first"
            ),
            Self::AbandonUnsupported => write!(
                f,
                "abandoning a Raft shard's log needs the fleet feature raft_abandon, which not every broker supports"
            ),
            Self::AbandonRefused(why) => write!(f, "the abandon cannot be written: {why}"),
            Self::NotAMember(node) => write!(
                f,
                "node {node} is still being added to this Raft shard's group; move it once the change is done"
            ),
            Self::SetUnsettled => write!(
                f,
                "this Raft shard's membership target for its current set is not stored yet, or its group has not formed; a set change waits for it"
            ),
            Self::MemberDown(node) => write!(
                f,
                "member {node} of this Raft shard is not serving; its set changes once it is"
            ),
        }
    }
}

/// Start moving `key`'s leadership to `destination`.
///
/// Held to the same limits as placement's own moves, but not to a pause:
/// pausing is how an operator keeps placement out of the way while moving
/// shards by hand.
pub fn start_move(
    catalog: &Catalog<'_>,
    key: &ShardKey,
    destination: &str,
) -> Result<OperatorStep, Refused> {
    let existing = assignment_of(catalog, key)?;
    refuse_switched(existing)?;
    let (replication_factor, durable, home) =
        placeable_of(catalog, key).ok_or(Refused::UnknownShard)?;
    let node = catalog
        .nodes
        .iter()
        .find(|node| node.node_id == destination)
        .ok_or_else(|| Refused::UnknownNode(destination.to_string()))?;
    if node.status.lifecycle != NodeLifecycle::Live {
        return Err(Refused::NotLive {
            node: destination.to_string(),
            lifecycle: node.status.lifecycle,
        });
    }
    if node.spec.is_internal() {
        return Err(Refused::InternalNode(destination.to_string()));
    }
    if durable && !node.spec.has_durable_storage() {
        return Err(Refused::NoDurableStorage(destination.to_string()));
    }
    if durable && lacks_root_key(catalog, existing, node) {
        return Err(Refused::NoRootKey(destination.to_string()));
    }
    if let Some(home) = home
        && !catalog.policy.regions.can_route(home, &node.spec.region)
    {
        return Err(Refused::RegionNotAllowed {
            node: destination.to_string(),
            region: node.spec.region.clone(),
            home: home.clone(),
        });
    }
    if existing.leader == destination {
        if durable {
            return raft_move_back(catalog, existing, destination, replication_factor);
        }
        return Err(Refused::AlreadyLeads(destination.to_string()));
    }
    if !durable {
        return in_memory_move(catalog, existing, destination);
    }
    if existing.pending_set.is_some() {
        return Err(Refused::SetChangePending);
    }
    if moving(existing) {
        return Err(Refused::Moving);
    }
    raft_leader_move(catalog, existing, destination, replication_factor, home)
}

/// Whether `node`, outside `existing`'s set, may not take a copy because its
/// tenant encrypts and it has no encryption root key. A member keeps the copy
/// it has.
fn lacks_root_key(catalog: &Catalog<'_>, existing: &ShardAssignment, node: &Node) -> bool {
    !node.has_encryption_root_key()
        && catalog.policy.encrypting.contains(&existing.key.tenant_id)
        && !existing.nodes().any(|member| *member == node.node_id)
}

/// Release an in-memory shard from its owner to `destination`, as placement
/// releases one from a draining owner: `destination` is named owner once the
/// old owner reports the shard closed. Nothing is copied, so it takes no move
/// slot. The old owner must be live, as for any move: one that is not is
/// placement's to replace.
fn in_memory_move(
    catalog: &Catalog<'_>,
    existing: &ShardAssignment,
    destination: &str,
) -> Result<OperatorStep, Refused> {
    if existing.pending_set.is_some() {
        return Err(Refused::SetChangePending);
    }
    if moving(existing) {
        return Err(Refused::Moving);
    }
    if lifecycle_of(catalog, &existing.leader) != Some(NodeLifecycle::Live) {
        return Err(Refused::LeaderUnavailable(existing.leader.clone()));
    }
    if let Some(max) = catalog
        .nodes
        .iter()
        .find(|node| node.node_id == destination)
        .and_then(|node| node.spec.capacity.max_shards)
        && roles_on(catalog, destination) >= max
    {
        return Err(Refused::AtCapacity(destination.to_string()));
    }
    Ok(OperatorStep {
        step: MoveStep::OwnerReleased {
            from: existing.leader.clone(),
            to: destination.to_string(),
        },
        assignment: super::in_memory::release_of(
            &existing.key,
            &existing.leader,
            destination,
            crate::model::MoveReason::Operator,
        ),
        expected_generation: existing.generation,
        zones: None,
    })
}

/// Name `destination` a Raft shard's leader. A member of the set: one write
/// that changes nothing else, so no move slot is taken, and a leader that is
/// down may be moved too, since this only says which member placement wants
/// leading. A broker outside the set: one write that gives it the leader's
/// seat, and the group's leader carries the change out through its
/// membership (`raft_leaders::seat_moved`).
fn raft_leader_move(
    catalog: &Catalog<'_>,
    existing: &ShardAssignment,
    destination: &str,
    replication_factor: u32,
    home: Option<&String>,
) -> Result<OperatorStep, Refused> {
    if existing.learners.contains(destination) {
        return Err(Refused::NotAMember(destination.to_string()));
    }
    // A set over the factor is an RF 1 move placement has not finished.
    if existing.nodes().count() > replication_factor.max(1) as usize {
        return Err(Refused::SetUnsettled);
    }
    if !existing.replicas.iter().any(|node| node == destination) {
        return raft_seat_move(catalog, existing, destination, replication_factor, home);
    }
    // With a member down the group's leader hands over to an operator's
    // name only while the members still up are a majority, so a move that
    // could never land is refused here rather than given up later.
    let serving = |node: &str| lifecycle_of(catalog, node).is_some_and(|l| l.is_serving());
    let members: Vec<&String> = existing.nodes().collect();
    if members.iter().filter(|node| serving(node)).count() <= members.len() / 2 {
        let down = members.iter().find(|node| !serving(node)).copied();
        return Err(Refused::MemberDown(down.cloned().unwrap_or_default()));
    }
    // The set stays, so the spread does too.
    let zones =
        zone_impact(catalog, existing, destination, replication_factor, home).map(|zones| {
            ZoneImpact {
                after: zones.before,
                ..zones
            }
        });
    // Marked as an operator's, so the group's leader hands over even with a
    // member down, and placement leaves the name alone until it lands or
    // `RAFT_OPERATOR_LEADER_MILLIS` runs out (#3234).
    let assignment = ShardAssignment {
        move_reason: Some(MoveReason::Operator),
        move_started_at_millis: catalog.caught_up.as_of_millis(),
        ..super::raft_leaders::led_by(existing, destination)
    };
    Ok(OperatorStep {
        step: MoveStep::RaftLeader {
            from: existing.leader.clone(),
            to: destination.to_string(),
        },
        assignment,
        expected_generation: existing.generation,
        zones,
    })
}

/// Move an RF 1 shard mid-move back to its leader, `destination`: the
/// destination leaves the set again. Once it votes the group needs its vote
/// to remove it, so a voting destination that is not serving is refused, and
/// so is a set the reported voters do not yet keep a majority of.
fn raft_move_back(
    catalog: &Catalog<'_>,
    existing: &ShardAssignment,
    destination: &str,
    replication_factor: u32,
) -> Result<OperatorStep, Refused> {
    let Some((node, assignment)) =
        super::raft_leaders::single_move_undone(existing, replication_factor)
    else {
        return Err(Refused::AlreadyLeads(destination.to_string()));
    };
    if existing.move_destination_may_vote(node)
        && !lifecycle_of(catalog, node).is_some_and(|l| l.is_serving())
    {
        return Err(Refused::MemberDown(node.to_string()));
    }
    // The grow cleared the copy ids, so until they and a voter report are
    // back the store refuses the old leader alone (#2905).
    if existing.holds_formed_set_with(
        &assignment.nodes().cloned().collect(),
        catalog.policy.joint_top_up,
    ) {
        return Err(Refused::SetUnsettled);
    }
    Ok(OperatorStep {
        step: MoveStep::RaftMoveUndone {
            node: node.to_string(),
        },
        assignment,
        expected_generation: existing.generation,
        zones: None,
    })
}

/// Give a Raft shard's leader seat to `destination`, outside its set. Every
/// member must be serving, since the group's leader runs the change, and
/// the set must be settled: one set change at a time.
fn raft_seat_move(
    catalog: &Catalog<'_>,
    existing: &ShardAssignment,
    destination: &str,
    replication_factor: u32,
    home: Option<&String>,
) -> Result<OperatorStep, Refused> {
    let serving = |node: &str| lifecycle_of(catalog, node).is_some_and(|l| l.is_serving());
    if let Some(down) = existing.nodes().find(|node| !serving(node)) {
        return Err(Refused::MemberDown(down.clone()));
    }
    let max_shards = catalog
        .nodes
        .iter()
        .find(|node| node.node_id == destination)
        .and_then(|node| node.spec.capacity.max_shards);
    if let Some(max) = max_shards
        && roles_on(catalog, destination) >= max
    {
        return Err(Refused::AtCapacity(destination.to_string()));
    }
    super::raft_leaders::seat_open(existing).map_err(|_| Refused::SetUnsettled)?;
    Ok(OperatorStep {
        step: MoveStep::RaftReplace {
            from: existing.leader.clone(),
            to: destination.to_string(),
        },
        // One member has no voter both sets keep, so an RF 1 shard grows
        // first and placement shrinks it once the destination votes.
        assignment: if existing.replicas.is_empty() {
            super::raft_leaders::grown(existing, destination)
        } else {
            super::raft_leaders::seat_moved(existing, destination)
        },
        expected_generation: existing.generation,
        zones: zone_impact(catalog, existing, destination, replication_factor, home),
    })
}

/// The shard's spread now and once `destination` leads it, over the live
/// brokers the shard may use; `None` when none of them reports a zone.
fn zone_impact(
    catalog: &Catalog<'_>,
    existing: &ShardAssignment,
    destination: &str,
    replication_factor: u32,
    home: Option<&String>,
) -> Option<ZoneImpact> {
    // A node without storage never holds a durable shard's copy.
    let durable = placeable_of(catalog, &existing.key).is_none_or(|(_, durable, _)| durable);
    let eligible: Vec<&Node> = catalog
        .nodes
        .iter()
        .filter(|node| node.status.lifecycle == NodeLifecycle::Live)
        .filter(|node| !node.spec.is_internal())
        .filter(|node| {
            home.is_none_or(|home| catalog.policy.regions.can_route(home, &node.spec.region))
        })
        .filter(|node| {
            !durable
                || (node.spec.has_durable_storage() && !lacks_root_key(catalog, existing, node))
        })
        .collect();
    if !eligible.iter().any(|node| node.spec.zone.is_some()) {
        return None;
    }
    let live_copies = existing
        .nodes()
        .map(String::as_str)
        .filter(|id| eligible.iter().any(|node| node.node_id == *id));
    Some(ZoneImpact {
        before: zones::spread(&eligible, live_copies),
        after: zones::spread_if_led_by(existing, destination, replication_factor, &eligible),
    })
}

/// Cancel `key`'s move. Refused as not moving for every shard placement
/// writes: neither a Raft shard nor an in-memory one has a move in flight
/// that an operator could take back.
pub fn cancel_move(catalog: &Catalog<'_>, key: &ShardKey) -> Result<OperatorStep, Refused> {
    let existing = assignment_of(catalog, key)?;
    refuse_switched(existing)?;
    placeable_of(catalog, key).ok_or(Refused::UnknownShard)?;
    // A Raft group's set step is one membership change its leader commits,
    // and an in-memory release ends on its owner's next heartbeat, so
    // neither is left in flight for an operator to take back.
    Err(Refused::NotMoving)
}

/// Why `key`, which [`abandons_on_raft`] turned down, cannot be abandoned:
/// it has no assignment, its stream or cache is gone, the in-place switch
/// sealed it, or it is an in-memory shard with no log to give up.
pub fn abandon_refused(catalog: &Catalog<'_>, key: &ShardKey) -> Refused {
    let existing = match assignment_of(catalog, key) {
        Ok(existing) => existing,
        Err(refused) => return refused,
    };
    if let Err(refused) = refuse_switched(existing) {
        return refused;
    }
    if placeable_of(catalog, key).is_none() {
        return Refused::UnknownShard;
    }
    Refused::NotStranded
}

/// Whether `key` is a shard on Raft, whose abandon is [`abandon_raft_log`].
pub fn abandons_on_raft(catalog: &Catalog<'_>, key: &ShardKey) -> bool {
    let Ok(existing) = assignment_of(catalog, key) else {
        return false;
    };
    let durable = placeable_of(catalog, key).is_none_or(|(_, durable, _)| durable);
    super::raft_leaders::on_raft(existing, durable)
}

/// `abandon_shard_log` for a shard on Raft: the command that gives up its
/// group's log and starts the next epoch empty, above every offset the lost
/// group can have given out (`docs/per-shard-raft.md`, "Abandoning a lost
/// group").
///
/// Refused unless every broker placed in the group's epoch is in `dead`,
/// so a copy that may come back is never left out. The new leader is
/// chosen as for a new shard. The store checks the same conditions again
/// in the write, against its own dead set, so this only answers an operator
/// early.
pub fn abandon_raft_log(
    catalog: &Catalog<'_>,
    key: &ShardKey,
    dead: &BTreeSet<String>,
    planned_at_millis: u64,
) -> Result<AbandonEpochStart, Refused> {
    let existing = assignment_of(catalog, key)?;
    placeable_of(catalog, key).ok_or(Refused::UnknownShard)?;
    // Placed as a new shard: placement keeps a Raft shard's down owner.
    let others: Vec<ShardAssignment> = catalog
        .existing
        .iter()
        .filter(|assignment| &assignment.key != key)
        .cloned()
        .collect();
    let decision = plan_with(
        catalog.streams,
        catalog.caches,
        catalog.nodes,
        &others,
        catalog.caught_up,
        catalog.policy.clone(),
    )
    .shards
    .into_iter()
    .find(|shard| &shard.key == key)
    .map(|shard| shard.decision);
    let leader = match decision {
        Some(Decision::Place(leader, _)) => leader,
        Some(Decision::Unplaceable(why)) => return Err(Refused::Unplaceable(why)),
        _ => return Err(Refused::NotStranded),
    };
    let start = AbandonEpochStart {
        incarnation: existing.incarnation,
        expected_epoch: existing.group_epoch(),
        expected_generation: existing.generation,
        leader,
        planned_at_millis,
        offset_gap: felix_storage::raft_copy::DEFAULT_OFFSET_GAP,
        // The store sets it at the write, from the members' level.
        offsets: false,
    };
    match existing.abandon_epoch(&start, dead) {
        Ok(_) => Ok(start),
        Err(AbandonError::Unaccounted(node)) => Err(Refused::NotDeclaredDead(node)),
        Err(AbandonError::NotPlaced) => Err(Refused::NotStranded),
        Err(other) => Err(Refused::AbandonRefused(other.to_string())),
    }
}

/// Whether a move or replacement is in progress.
pub(super) fn moving(assignment: &ShardAssignment) -> bool {
    assignment.successor.is_some()
        || assignment.joining.is_some()
        || assignment.state == ShardState::Draining
}

/// A switched shard takes no hybrid write, so refuse before deciding one
/// the store would only reject.
fn refuse_switched(assignment: &ShardAssignment) -> Result<(), Refused> {
    if assignment.switched() {
        return Err(Refused::Switched);
    }
    Ok(())
}

fn assignment_of<'a>(
    catalog: &Catalog<'a>,
    key: &ShardKey,
) -> Result<&'a ShardAssignment, Refused> {
    catalog
        .existing
        .iter()
        .find(|assignment| &assignment.key == key)
        .ok_or(Refused::UnknownShard)
}

/// The replication factor, durability and home region of the stream or cache
/// `key` is a shard of, if it still exists.
fn placeable_of<'a>(
    catalog: &Catalog<'a>,
    key: &ShardKey,
) -> Option<(u32, bool, Option<&'a String>)> {
    match key.kind {
        ShardKind::Stream => catalog
            .streams
            .iter()
            .find(|s| {
                s.tenant_id == key.tenant_id
                    && s.namespace == key.namespace
                    && s.stream == key.stream
            })
            .filter(|s| key.shard < s.shards)
            .map(|s| (s.replication_factor.max(1), s.durable, s.region.as_ref())),
        ShardKind::Cache => catalog
            .caches
            .iter()
            .find(|c| {
                c.tenant_id == key.tenant_id
                    && c.namespace == key.namespace
                    && c.cache == key.stream
            })
            .filter(|c| key.shard < c.shards)
            .map(|c| (c.replication_factor.max(1), true, None)),
    }
}

fn lifecycle_of(catalog: &Catalog<'_>, node_id: &str) -> Option<NodeLifecycle> {
    catalog
        .nodes
        .iter()
        .find(|node| node.node_id == node_id)
        .map(|node| node.status.lifecycle)
}

/// Roles `node_id` holds, leaders and followers, which is what `max_shards`
/// caps.
fn roles_on(catalog: &Catalog<'_>, node_id: &str) -> u32 {
    catalog
        .existing
        .iter()
        .filter(|assignment| assignment.nodes().any(|node| node == node_id))
        .count() as u32
}

/// How many times a request is decided again after another writer got in
/// first. Placement writes a shard at most once a pass, and a pass is a burst
/// of writes, so losing this many races in a row means something is writing
/// in a loop.
const ATTEMPTS: usize = 5;

/// Pause before deciding again after a placement pass got in first, so the
/// rest of its burst lands before the next read rather than during it.
const FENCED_BACKOFF: std::time::Duration = std::time::Duration::from_millis(20);

/// Why an operator's request was not carried out.
#[derive(Debug)]
pub enum OperatorError {
    Refused(Refused),
    Store(crate::store::StoreError),
    /// The shard changed under every attempt.
    Contended,
}

/// Decide an operator's request against a fresh read and write it at the
/// generation it was decided from. A write that finds the shard moved on
/// lands nothing, and the request is decided again from a new read: a cancel
/// that raced a cut-over then finds nothing to cancel, rather than handing
/// the shard back to a leader that no longer has every acknowledged write.
pub async fn run_operator(
    store: &MetadataStore,
    liveness: &crate::config::NodeLivenessConfig,
    policy: MovePolicy,
    wakes: &super::PlacementWakes,
    decide: impl Fn(&Catalog<'_>) -> Result<OperatorStep, Refused>,
) -> Result<OperatorStep, OperatorError> {
    for _ in 0..ATTEMPTS {
        let (fence, read) = super::PlacementRead::load_fenced(store, liveness)
            .await
            .map_err(OperatorError::Store)?;
        let step = decide(&read.catalog(policy.clone())).map_err(OperatorError::Refused)?;
        let decided = FencedStep { step, fence };
        match write_operator_step(store, &decided)
            .await
            .map_err(OperatorError::Store)?
        {
            OperatorWrite::Written(written) => {
                // The next step, a fence or the move this one freed a slot
                // for, need not wait for the tick.
                wakes.request_pass();
                return Ok(OperatorStep {
                    assignment: *written,
                    ..decided.step
                });
            }
            OperatorWrite::Stale => continue,
            OperatorWrite::Fenced => tokio::time::sleep(FENCED_BACKOFF).await,
        }
    }
    Err(OperatorError::Contended)
}

/// Decide an operator's request against a fresh read without writing it:
/// what [`run_operator`] would write if nothing changed in between.
pub async fn preview_operator(
    store: &MetadataStore,
    liveness: &crate::config::NodeLivenessConfig,
    policy: MovePolicy,
    decide: impl Fn(&Catalog<'_>) -> Result<OperatorStep, Refused>,
) -> Result<OperatorStep, OperatorError> {
    let read = super::PlacementRead::load(store, liveness)
        .await
        .map_err(OperatorError::Store)?;
    decide(&read.catalog(policy)).map_err(OperatorError::Refused)
}

/// What [`write_operator_step`] did.
#[derive(Debug)]
pub(super) enum OperatorWrite {
    Written(Box<ShardAssignment>),
    /// The shard moved on since the read.
    Stale,
    /// Another placement write landed since the read.
    Fenced,
}

/// Write one decided step, only at the token and generation it was decided
/// from.
pub(super) async fn write_operator_step(
    store: &MetadataStore,
    fenced: &FencedStep,
) -> crate::store::StoreResult<OperatorWrite> {
    let decided = &fenced.step;
    let key = &decided.assignment.key;
    let mut assignment = decided.assignment.clone();
    // No report is read here, so a learner stays one until a placement write
    // sees its leader's report admit it.
    let previous = match store
        .enabled_fleet_features()
        .await?
        .contains(felix_common::fleet::JOINT_FENCE.name())
    {
        // A failed read must not stand in for "no shard yet": naming members
        // without the previous set would drop its learners.
        true => match store.get_shard_assignment(key).await {
            Ok(previous) => Some(previous),
            Err(crate::store::StoreError::NotFound(_)) => None,
            Err(err) => return Err(err),
        },
        false => None,
    };
    let admitted = std::collections::BTreeSet::new();
    assignment.name_members(
        &super::reconciler::registered_storage(&store.list_nodes().await?),
        previous.as_ref().map(|previous| crate::model::Learning {
            previous,
            admitted: &admitted,
        }),
    );
    match store
        .put_shard_assignment_if(assignment, Some(decided.expected_generation), fenced.fence)
        .await?
    {
        crate::store::AssignmentWrite::Fenced { token } => {
            metrics::counter!(super::PLACEMENT_WRITES_FENCED_TOTAL).increment(1);
            tracing::info!(
                kind = %key.kind,
                name = %key.stream,
                shard = key.shard,
                step = decided.step.label(),
                fence = fenced.fence,
                token,
                "another placement write landed while an operator's request was decided; deciding again",
            );
            Ok(OperatorWrite::Fenced)
        }
        crate::store::AssignmentWrite::Written(written) => {
            metrics::counter!(super::SHARD_MOVE_STEPS_TOTAL, "step" => decided.step.label())
                .increment(1);
            tracing::info!(
                kind = %key.kind,
                name = %key.stream,
                shard = key.shard,
                step = decided.step.label(),
                detail = ?decided.step,
                leader = %written.leader,
                successor = ?written.successor,
                generation = written.generation,
                "shard move changed by an operator",
            );
            Ok(OperatorWrite::Written(Box::new(written)))
        }
        crate::store::AssignmentWrite::Stale { current } => {
            metrics::counter!(super::SHARD_ASSIGNMENT_WRITE_CONFLICTS_TOTAL).increment(1);
            tracing::info!(
                kind = %key.kind,
                name = %key.stream,
                shard = key.shard,
                step = decided.step.label(),
                planned_from = decided.expected_generation,
                current = ?current,
                "shard changed while an operator's request was decided; deciding again",
            );
            Ok(OperatorWrite::Stale)
        }
    }
}
