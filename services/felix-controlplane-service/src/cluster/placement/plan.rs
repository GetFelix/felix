//! One pass of placement over a metadata snapshot, as a pure function.
use felix_common::random::HashMap;
use std::sync::Arc;

use super::in_memory::in_memory_step;
use super::leadership::{Leadership, Owner, Shares};
use super::moves::{DEFAULT_RESTORE_AFTER_MILLIS, MovePolicy, Moves};
use super::raft_leaders;
use super::rendezvous::{choose, choose_replicas};
use super::restore::replication;
use super::zones;
use super::{Blocked, CaughtUp, Decision, MoveStep, Unplaceable};
use crate::model::{
    Cache, Node, NodeLifecycle, ShardAssignment, ShardKey, ShardKind, ShardState, Stream,
};

/// The full result of one reconciliation pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Plan {
    pub shards: Vec<ShardPlan>,
    /// Shards whose copies, as this plan leaves them, share a zone although
    /// the live brokers they may use span more zones than they do. Placement
    /// spreads wherever it can, so this is the fallback: no broker with room
    /// was in a missing zone, or the move that would spread it is waiting for
    /// a slot.
    pub unspread: Vec<ShardKey>,
    /// Shards with fewer copies on serving brokers than their replication
    /// factor, as the pass found them.
    pub under_replicated: Vec<ShardKey>,
    /// The copies those shards are missing between them.
    pub missing_copies: u32,
    /// Durable shards whose group has no majority on serving brokers, as the
    /// pass found them. Each keeps its assignment, since only its own copies
    /// can lead it, so none of them is [`Self::unplaceable`].
    pub without_majority: Vec<ShardKey>,
    /// Copy ids placement reports for down Raft voters
    /// ([`raft_leaders::vouched_copy`]).
    pub(crate) vouched: Vec<VouchedCopy>,
}

/// A copy id reported for a down member of a Raft shard's set, with the
/// registration and group the store checks a broker's own report against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VouchedCopy {
    pub(crate) key: ShardKey,
    pub(crate) node_id: String,
    pub(crate) registered_at_millis: u64,
    pub(crate) node_incarnation: u64,
    pub(crate) copy_id: u64,
    pub(crate) shard_incarnation: u64,
    pub(crate) group_epoch: u64,
}

impl Plan {
    pub fn to_place(&self) -> impl Iterator<Item = (&ShardKey, &str, &[String])> {
        self.shards.iter().filter_map(|plan| match &plan.decision {
            Decision::Place(leader, replicas) => {
                Some((&plan.key, leader.as_str(), replicas.as_slice()))
            }
            _ => None,
        })
    }

    pub fn unplaceable(&self) -> impl Iterator<Item = (&ShardKey, &Unplaceable)> {
        self.shards.iter().filter_map(|plan| match &plan.decision {
            Decision::Unplaceable(reason) => Some((&plan.key, reason)),
            _ => None,
        })
    }

    pub fn kept(&self) -> usize {
        self.shards
            .iter()
            .filter(|plan| plan.decision == Decision::Kept)
            .count()
    }

    pub fn moves(&self) -> impl Iterator<Item = (&ShardKey, &MoveStep, &ShardAssignment)> {
        self.shards.iter().filter_map(|plan| match &plan.decision {
            Decision::Move(step, assignment) => Some((&plan.key, step, assignment)),
            _ => None,
        })
    }

    /// New shards held back for more brokers to register, with how many
    /// were live and when the hold ends.
    pub fn settling(&self) -> impl Iterator<Item = (&ShardKey, u32, u64)> {
        self.shards.iter().filter_map(|plan| match plan.decision {
            Decision::Settling { live, until_millis } => Some((&plan.key, live, until_millis)),
            _ => None,
        })
    }

    pub fn waiting(&self) -> impl Iterator<Item = (&ShardKey, &Blocked)> {
        self.shards.iter().filter_map(|plan| match &plan.decision {
            Decision::Waiting(reason) => Some((&plan.key, reason)),
            _ => None,
        })
    }
}

/// One shard's outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardPlan {
    pub key: ShardKey,
    pub decision: Decision,
}

/// Decide where every shard of every stream belongs.
///
/// Independent of the order `streams`, `nodes`, and `existing` arrive in: shards
/// are planned in sorted order and candidates are chosen by score, so two
/// control-plane instances reading the same rows agree without coordinating.
pub fn plan(
    streams: &[Stream],
    caches: &[Cache],
    nodes: &[Node],
    existing: &[ShardAssignment],
    caught_up: &dyn CaughtUp,
) -> Plan {
    plan_with(
        streams,
        caches,
        nodes,
        existing,
        caught_up,
        MovePolicy::default(),
    )
}

/// [`plan`] under an explicit move policy.
pub fn plan_with(
    streams: &[Stream],
    caches: &[Cache],
    nodes: &[Node],
    existing: &[ShardAssignment],
    caught_up: &dyn CaughtUp,
    policy: MovePolicy,
) -> Plan {
    // A move for the cluster's totals waits while some stream still wants
    // one of its own: made first, it lands where the stream's moves then
    // move shards again.
    let plan = |cluster_moves| {
        plan_once(
            streams,
            caches,
            nodes,
            existing,
            caught_up,
            policy.clone(),
            cluster_moves,
        )
    };
    match plan(false) {
        (plan_, true) => plan_,
        (_, false) => plan(true).0,
    }
}

/// One pass, and whether any shard wanted a move to even out its stream.
#[allow(clippy::too_many_arguments)]
fn plan_once(
    streams: &[Stream],
    caches: &[Cache],
    nodes: &[Node],
    existing: &[ShardAssignment],
    caught_up: &dyn CaughtUp,
    policy: MovePolicy,
    cluster_moves: bool,
) -> (Plan, bool) {
    let placeables: Vec<Placeable<'_>> = streams
        .iter()
        .map(Placeable::of_stream)
        .chain(caches.iter().map(Placeable::of_cache))
        .collect();

    // A live node may be given shards. A draining node keeps serving what it
    // has until each shard is moved off it, so its assignments go through the
    // move path, not the failover path. An internal node is never given one:
    // every shard is a tenant's, and it is treated as draining so any it
    // already holds is moved off.
    let eligible: Vec<&Node> = {
        let mut live: Vec<&Node> = nodes
            .iter()
            .filter(|node| node.status.lifecycle == NodeLifecycle::Live)
            .filter(|node| !node.spec.is_internal())
            .collect();
        // Sorted so the tie-break below is stable regardless of input order.
        live.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        live
    };
    let is_live = |id: &str| eligible.iter().any(|node| node.node_id == id);
    let is_draining = |id: &str| {
        nodes.iter().any(|node| {
            node.node_id == id
                && (node.status.lifecycle == NodeLifecycle::Draining
                    || (node.status.lifecycle == NodeLifecycle::Live && node.spec.is_internal()))
        })
    };
    let is_serving = |id: &str| is_live(id) || is_draining(id);
    let is_internal = |id: &str| {
        nodes
            .iter()
            .any(|node| node.node_id == id && node.spec.is_internal())
    };
    // A follower whose broker has been down or gone long enough that
    // placement copies the shard elsewhere. Only by the reports' clock: with
    // no clock nothing is lost, and nothing is copied.
    let now = caught_up.as_of_millis();
    let restore_after = policy.restore_after_millis;
    let is_lost = |id: &str| {
        let (Some(after), Some(now)) = (restore_after, now) else {
            return false;
        };
        match nodes.iter().find(|node| node.node_id == id) {
            // Removed from the catalog: nothing will bring it back.
            None => true,
            Some(node) => {
                !node.status.lifecycle.is_serving()
                    && now.saturating_sub(node.status.last_heartbeat_at_millis) >= after
            }
        }
    };
    let found = replication(streams, caches, nodes, existing);
    let under_replicated: Vec<ShardKey> = found
        .iter()
        .filter(|shard| shard.under_replicated())
        .map(|shard| shard.key.clone())
        .collect();
    // A broker down and not yet replaced: brokers are busy failing over or
    // catching a copy up, and a leader change for balance now adds to it
    // (#1805). Bounded by the restore window, so a broker that never returns
    // does not stop balancing for good.
    let recovering = {
        let window = restore_after.unwrap_or(DEFAULT_RESTORE_AFTER_MILLIS);
        let recently_down = |node: &Node| {
            now.is_some_and(|now| {
                !node.status.lifecycle.is_serving()
                    && now.saturating_sub(node.status.last_heartbeat_at_millis) < window
            })
        };
        nodes.iter().any(recently_down)
    };
    let missing_copies = found
        .iter()
        .map(|shard| shard.desired.saturating_sub(shard.current))
        .sum();

    let current: HashMap<&ShardKey, &ShardAssignment> =
        existing.iter().map(|a| (&a.key, a)).collect();

    // Load counts every assignment we intend to exist after this pass, so a
    // cap is respected across kept and newly placed shards alike.
    let mut load: HashMap<&str, u32> = HashMap::default();
    // Leaders per live node as they will stand once every move in flight
    // completes: a staged successor already counts. Otherwise an over-share
    // node stages more moves than it needs and the destination ends up over.
    let mut leaders = Leadership::default();

    // Keyed by the same string `owner_of` builds, so the lookup below cannot
    // disagree with the key it is derived from.
    let placeable_of: HashMap<String, &Placeable<'_>> = placeables
        .iter()
        .map(|placeable| {
            (
                format!(
                    "{}/{}/{}/{}",
                    placeable.kind, placeable.tenant_id, placeable.namespace, placeable.name
                ),
                placeable,
            )
        })
        .collect();

    let without_majority = {
        let mut lost: Vec<ShardKey> = existing
            .iter()
            .filter(|assignment| {
                placeable_of
                    .get(owner_of(&assignment.key).as_str())
                    .is_some_and(|placeable| placeable.durable)
            })
            .filter(|assignment| !assignment.has_serving_majority(&is_serving))
            .map(|assignment| assignment.key.clone())
            .collect();
        lost.sort_by(|a, b| order(a).cmp(&order(b)));
        lost
    };

    for assignment in existing {
        // Every role, followers too: `max_shards` caps roles.
        for node in assignment.nodes().filter(|node| is_live(node)) {
            *load.entry(node.as_str()).or_default() += 1;
        }
        let placeable = placeable_of.get(owner_of(&assignment.key).as_str());
        // An RF 1 Raft move names its destination leader only at its end,
        // so it counts for the destination from the start (#3118). An
        // in-memory shard's owner is never staged out, only replaced.
        let will_lead = if placeable.is_some_and(|p| p.in_memory()) {
            match &assignment.successor {
                Some(successor) if super::in_memory::is_release(assignment) => successor.as_str(),
                _ => assignment.leader.as_str(),
            }
        } else if raft_leaders::on_raft(assignment, placeable.is_none_or(|p| p.durable)) {
            let replication_factor = placeable.map_or(1, |p| p.replication_factor);
            raft_leaders::will_lead(assignment, replication_factor, &is_live)
        } else {
            assignment.leader.as_str()
        };
        if is_live(will_lead) {
            leaders.add(Owner::of(&assignment.key), will_lead);
        }
    }

    let mut keys: Vec<ShardKey> = placeables
        .iter()
        .flat_map(|placeable| (0..placeable.shards).map(move |shard| placeable.key(shard)))
        .collect();
    keys.sort_by(|a, b| order(a).cmp(&order(b)));

    // The balanced share for bounded-load rendezvous: total roles (leaders and
    // replicas) spread evenly across the eligible nodes. Counting replicas keeps
    // a replicated stream's replica load from starving a node of leadership.
    let total_roles: u32 = placeables
        .iter()
        .map(|p| p.shards.saturating_mul(p.replication_factor.max(1)))
        .sum();
    let cap = if eligible.is_empty() {
        u32::MAX
    } else {
        total_roles.div_ceil(eligible.len() as u32).max(1)
    };
    // Fair share of leadership, cluster-wide; each stream's own share is
    // worked out per shard below. Leaders only: that is the load a client
    // feels.
    let (leader_floor, leader_share) = if eligible.is_empty() {
        (u32::MAX, u32::MAX)
    } else {
        let nodes = eligible.len() as u32;
        let shards = keys.len() as u32;
        (shards / nodes, shards.div_ceil(nodes).max(1))
    };

    // Brokers started together register moments apart, and a shard placed
    // before the last of them gets fewer copies than its factor, each added
    // later by a restore. While the cluster is that young, a new shard waits
    // for enough brokers instead.
    let settling_until = match (policy.settle_millis, now) {
        (Some(settle), Some(now)) => nodes
            .iter()
            .map(|node| node.status.registered_at_millis)
            .min()
            .map(|first| first.saturating_add(settle))
            .filter(|until| now < *until),
        _ => None,
    };

    let regions = Arc::clone(&policy.regions);
    let region_of: HashMap<&str, &String> = nodes
        .iter()
        .map(|node| (node.node_id.as_str(), &node.spec.region))
        .collect();
    let diskless: Vec<&str> = nodes
        .iter()
        .filter(|node| !node.spec.has_durable_storage())
        .map(|node| node.node_id.as_str())
        .collect();
    let keyless: Vec<&str> = nodes
        .iter()
        .filter(|node| !node.has_encryption_root_key())
        .map(|node| node.node_id.as_str())
        .collect();
    let encrypting = Arc::clone(&policy.encrypting);
    let mut moves = Moves::new(policy);
    moves.cluster_moves = cluster_moves;
    moves.recovering = recovering;

    // Slots go to drains first, then to rebalancing, and last to shards whose
    // previous move timed out; see `start_order`. Planned in that order, and
    // listed in key order.
    let class = |key: &ShardKey| {
        let replication_factor = placeable_of
            .get(owner_of(key).as_str())
            .map_or(1, |p| p.replication_factor);
        current.get(key).map_or(0, |existing| {
            start_order(existing, &is_live, &is_draining, &|existing| {
                existing.replicas.iter().any(|id| is_lost(id))
                    || existing.nodes().count() < replication_factor.max(1) as usize
            })
        })
    };
    // Among shards whose last move was given up, the one that last had a slot
    // longest ago goes first, so two that keep failing take turns. Stable, so
    // key order breaks the remaining ties.
    //
    // Among shards with nothing to repair, streams go before caches. The
    // first over-share shard planned is the one that moves for the totals,
    // and by name that is often a cache, which every client of it waits on
    // while it is fenced. A cache's own spread, zone and trim moves also
    // wait behind the streams' for a slot; none of them is urgent.
    keys.sort_by_cached_key(|key| {
        let class = class(key);
        let retried = current
            .get(key)
            .filter(|_| class >= RETRIED)
            .and_then(|existing| existing.move_started_at_millis);
        let cache_last = class == BALANCE && key.kind == ShardKind::Cache;
        (class, retried, cache_last)
    });

    let is_empty_cluster = eligible.is_empty();
    // The tally above counted leaders live anywhere, before a shard's region
    // narrows `is_live`.
    let counted = |id: &str| is_live(id);
    let mut shards = Vec::with_capacity(keys.len());
    let mut unspread = Vec::new();
    let mut vouched = Vec::new();
    for key in keys {
        let placeable = placeable_of.get(owner_of(&key).as_str()).copied();
        let replication_factor = placeable.map_or(1, |p| p.replication_factor);
        let durable = placeable.is_none_or(|p| p.durable);

        // A node in a region this shard may not be in is, for this shard,
        // draining: it is given nothing, and whatever it holds is moved off
        // it the way a drain moves it. Only a stream with a home region is
        // constrained; for any other every node is allowed.
        let home = placeable.and_then(|p| p.region);
        // A node without durable storage may hold only an in-memory stream's
        // shard. Kept out the way a region is, so anything durable already on
        // one is moved off it as a drain moves it.
        let in_region = |id: &str| match home {
            None => true,
            Some(home) => region_of
                .get(id)
                .is_some_and(|region| regions.can_route(home, region)),
        };
        let stores = |id: &str| in_region(id) && (!durable || !diskless.contains(&id));
        // A node without an encryption root key opens no shard of a tenant
        // that encrypts, so it is given none. A group that may have formed
        // keeps the members it has; one that never did cannot form with such
        // a member, so that seat is given away.
        let keeps = current
            .get(&key)
            .copied()
            .filter(|existing| !raft_leaders::never_started(existing));
        let encrypts = durable && encrypting.contains(&key.tenant_id);
        let barred = |id: &str| {
            encrypts
                && keyless.contains(&id)
                && !keeps.is_some_and(|existing| existing.nodes().any(|node| node == id))
        };
        let allowed = |id: &str| stores(id) && !barred(id);
        // Why the live nodes the region allows cannot take the shard, for
        // one that is left unplaced.
        let excluded = {
            let mut in_region = eligible
                .iter()
                .map(|node| node.node_id.as_str())
                .filter(|id| in_region(id))
                .peekable();
            if in_region.peek().is_none() {
                None
            } else if in_region.any(stores) {
                Some(Unplaceable::NoRootKey)
            } else {
                Some(Unplaceable::NoDurableStorage)
            }
        };
        let eligible: Vec<&Node> = eligible
            .iter()
            .copied()
            .filter(|node| allowed(&node.node_id))
            .collect();
        let is_live = |id: &str| is_live(id) && allowed(id);
        let is_draining = |id: &str| is_draining(id) || (!allowed(id) && is_serving(id));
        let serving_here = |id: &str| is_live(id) || is_draining(id);
        let shares = Shares::new(
            leader_floor,
            leader_share,
            placeable.map_or(1, |p| p.shards),
            eligible.len(),
        );

        // Only a stream the catalog lists as not durable: one whose record
        // is missing counts as durable above, and keeps the log's rules.
        if let Some(placeable) = placeable.filter(|p| p.in_memory()) {
            let decision = in_memory_step(
                &key,
                placeable.owner(),
                current.get(&key).copied(),
                &eligible,
                &is_live,
                &serving_here,
                &counted,
                &mut load,
                &mut leaders,
                cap,
                shares,
                &|| unplaced(&eligible, home, is_empty_cluster, excluded.clone()),
            );
            shards.push(ShardPlan { key, decision });
            note_spread(&mut unspread, shards.last(), &current, &eligible);
            continue;
        }

        // A Raft group elects and keeps its own members: placement only
        // names the member it wants leading. A new shard is placed below like
        // any other, and the brokers form its group from that set.
        if let Some(existing) = current.get(&key) {
            // Only the in-place switch seals a shard, and 0.8 never orders
            // one. Its writes are the switch's, so placement leaves it be.
            if existing.switched() {
                shards.push(ShardPlan {
                    key,
                    decision: Decision::Kept,
                });
                continue;
            }
            // No root key first: it holds the group unformed whatever else is
            // true of the node. Then internal: its gauge counts it whether
            // it is draining or not.
            let leaving = |id: &str| {
                if barred(id) {
                    Some(super::Leaving::NoRootKey)
                } else if is_internal(id) {
                    Some(super::Leaving::Internal)
                } else if is_draining(id) {
                    Some(super::Leaving::Draining)
                } else if is_lost(id) {
                    Some(super::Leaving::Lost)
                } else {
                    None
                }
            };
            let decision = raft_leaders::raft_step(
                existing,
                replication_factor,
                &is_live,
                &serving_here,
                &counted,
                &mut leaders,
                &mut moves,
                &leaving,
                &eligible,
                &mut load,
                shares,
                now,
            );
            // Not beside a write, which may change the set the id is for.
            if !matches!(decision, Decision::Move(..))
                && let Some((node_id, copy_id)) =
                    raft_leaders::vouched_copy(existing, &is_serving, moves.joint_top_up())
                && let Some(node) = nodes.iter().find(|node| node.node_id == node_id)
            {
                vouched.push(VouchedCopy {
                    key: key.clone(),
                    node_id: node_id.to_string(),
                    registered_at_millis: node.status.registered_at_millis,
                    node_incarnation: node.status.incarnation,
                    copy_id,
                    shard_incarnation: existing.incarnation,
                    group_epoch: existing.group_epoch(),
                });
            }
            shards.push(ShardPlan { key, decision });
            note_spread(&mut unspread, shards.last(), &current, &eligible);
            continue;
        }

        if let Some(until_millis) = settling_until
            && !eligible.is_empty()
            && (eligible.len() as u32) < replication_factor
        {
            shards.push(ShardPlan {
                key,
                decision: Decision::Settling {
                    live: eligible.len() as u32,
                    until_millis,
                },
            });
            continue;
        }

        let decision = match choose(&key, &eligible, &load, cap, &leaders, shares) {
            Some(leader) => {
                *load.entry(leader).or_default() += 1;
                if let Some(p) = placeable {
                    leaders.add(p.owner(), leader);
                }
                // Followers are the next best-scoring nodes for this shard,
                // excluding the leader. Chosen by the same score so the whole
                // replica set is a deterministic function of the shard key and
                // the cluster -- two control-plane instances planning the same
                // cluster produce the same set.
                let replicas = choose_replicas(
                    &key,
                    &eligible,
                    &mut load,
                    &[leader],
                    replication_factor.saturating_sub(1),
                );
                Decision::Place(leader.to_string(), replicas)
            }
            None => Decision::Unplaceable(unplaced(&eligible, home, is_empty_cluster, excluded)),
        };
        shards.push(ShardPlan { key, decision });
        note_spread(&mut unspread, shards.last(), &current, &eligible);
    }

    // The store refuses a set change while a Raft group has not formed
    // (#2794). Whichever path planned it, waiting here keeps the refused
    // write from being proposed, and spending a move slot, every pass.
    for plan in &mut shards {
        let Some(existing) = current.get(&plan.key) else {
            continue;
        };
        let held = match &plan.decision {
            Decision::Move(_, next) => existing.moves_unformed_set(next, existing.incarnation),
            Decision::Place(leader, followers) => existing.holds_set_from(leader, followers),
            _ => false,
        };
        if held {
            plan.decision = Decision::Waiting(Blocked::Unformed);
            continue;
        }
        // And a formed group's step its reported voters do not keep a
        // majority of (#2905).
        let held = match &plan.decision {
            Decision::Move(_, next) => {
                existing.moves_formed_set_with(next, existing.incarnation, moves.joint_top_up())
            }
            Decision::Place(leader, followers) => {
                existing.holds_formed_set_from_with(leader, followers, moves.joint_top_up())
            }
            _ => false,
        };
        if held {
            plan.decision = Decision::Waiting(Blocked::Unapplied);
        }
    }
    shards.sort_by(|a, b| order(&a.key).cmp(&order(&b.key)));
    vouched.sort_by(|a, b| order(&a.key).cmp(&order(&b.key)));
    unspread.sort_by(|a, b| order(a).cmp(&order(b)));
    let stream_wanted = moves.stream_wanted;
    (
        Plan {
            shards,
            unspread,
            under_replicated,
            missing_copies,
            without_majority,
            vouched,
        },
        stream_wanted,
    )
}

/// Why no node in `eligible` can take a shard `choose` found nowhere for.
fn unplaced(
    eligible: &[&Node],
    home: Option<&String>,
    is_empty_cluster: bool,
    excluded: Option<Unplaceable>,
) -> Unplaceable {
    if eligible.is_empty()
        && let Some(why) = excluded
    {
        return why;
    }
    match home {
        _ if !eligible.is_empty() => Unplaceable::AllNodesAtCapacity,
        Some(region) if !is_empty_cluster => Unplaceable::NoNodeInRegion {
            region: region.clone(),
        },
        _ => Unplaceable::NoEligibleNode,
    }
}

/// Record `planned` in `unspread` if the copies it leaves span fewer zones
/// than the shard's eligible brokers offer.
fn note_spread(
    unspread: &mut Vec<ShardKey>,
    planned: Option<&ShardPlan>,
    current: &HashMap<&ShardKey, &ShardAssignment>,
    eligible: &[&Node],
) {
    let Some(planned) = planned else {
        return;
    };
    let set: Vec<&str> = match &planned.decision {
        Decision::Place(leader, replicas) => std::iter::once(leader)
            .chain(replicas)
            .map(String::as_str)
            .collect(),
        Decision::Move(_, assignment) => assignment.nodes().map(String::as_str).collect(),
        _ => match current.get(&planned.key) {
            Some(existing) => existing.nodes().map(String::as_str).collect(),
            None => return,
        },
    };
    if zones::unspread(eligible, &set) {
        unspread.push(planned.key.clone());
    }
}

/// Build the assignment a `Place` decision calls for.
///
/// New assignments start `Assigning`: placement has decided, and the broker has
/// not yet confirmed it is serving. Generation is the store's.
pub fn assignment_for(key: &ShardKey, leader: &str, replicas: Vec<String>) -> ShardAssignment {
    ShardAssignment {
        key: key.clone(),
        leader: leader.to_string(),
        replicas,
        generation: 0,
        state: ShardState::Assigning,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft: Default::default(),
    }
}

/// The class in [`start_order`] of a shard with nothing to repair, which
/// moves only for balance.
const BALANCE: u8 = 2;

/// Added to a shard's class in [`start_order`] while its last move's start
/// is still recorded: one that was given up.
const RETRIED: u8 = 3;

/// Which shards get a move slot first. Only matters for shards that may
/// start a move; one already moving holds its slot whatever its class.
///
/// A draining node is waiting to leave, where an imbalance only costs
/// evenness, so drains go before rebalancing. A shard missing a copy goes
/// with the draining followers: both are a copy short or about to be. Within a drain the leaders go
/// first: clients feel a leader, not a missing follower, and a broker
/// stopping for a restart waits only until it leads nothing. A shard whose
/// last move timed out goes behind all of these, or the one move that keeps
/// failing takes the slot every time.
fn start_order(
    existing: &ShardAssignment,
    is_live: &dyn Fn(&str) -> bool,
    is_draining: &dyn Fn(&str) -> bool,
    wants_restore: &dyn Fn(&ShardAssignment) -> bool,
) -> u8 {
    let moving = existing.successor.is_some()
        || existing.joining.is_some()
        || existing.state == ShardState::Draining;
    if moving {
        return 0;
    }
    let class = if !is_live(&existing.leader) {
        0
    } else if existing.replicas.iter().any(|replica| is_draining(replica))
        || wants_restore(existing)
    {
        1
    } else {
        BALANCE
    };
    if existing.move_started_at_millis.is_some() {
        class + RETRIED
    } else {
        class
    }
}

/// One thing with shards to place, viewed the only way placement cares about.
///
/// Streams and caches are placed by the same algorithm because they are the
/// same log underneath. Collapsing them here rather than running two passes is
/// what makes the `max_shards` cap and the load counting apply across both — two
/// passes would each believe it had the whole cluster to itself.
#[derive(Debug, Clone, Copy)]
struct Placeable<'a> {
    tenant_id: &'a str,
    namespace: &'a str,
    name: &'a str,
    kind: ShardKind,
    shards: u32,
    replication_factor: u32,
    /// Whether there is a log to hand off. An in-memory stream is placed
    /// again outright.
    durable: bool,
    /// The home region, for a stream that has one.
    region: Option<&'a String>,
}

impl<'a> Placeable<'a> {
    fn of_stream(stream: &'a Stream) -> Self {
        Self {
            tenant_id: &stream.tenant_id,
            namespace: &stream.namespace,
            name: &stream.stream,
            kind: ShardKind::Stream,
            shards: stream.shards,
            // An in-memory shard is never replicated: its owner is its one
            // copy, whatever factor the stream was created with.
            replication_factor: if stream.durable {
                stream.replication_factor.max(1)
            } else {
                1
            },
            durable: stream.durable,
            region: stream.region.as_ref(),
        }
    }

    fn of_cache(cache: &'a Cache) -> Self {
        Self {
            tenant_id: &cache.tenant_id,
            namespace: &cache.namespace,
            name: &cache.cache,
            kind: ShardKind::Cache,
            shards: cache.shards,
            replication_factor: cache.replication_factor.max(1),
            // A cache is durable wherever the broker is; assume it is.
            durable: true,
            region: None,
            // A promoted `Quorum` cache fences its cache and counter logs on a
            // majority of the set before it serves, as a `Quorum` stream does.
        }
    }

    /// An in-memory stream's shard, placed by [`in_memory_step`].
    fn in_memory(&self) -> bool {
        !self.durable
    }

    fn owner(&self) -> Owner<'a> {
        Owner::new(self.kind, self.tenant_id, self.namespace, self.name)
    }

    fn key(&self, shard: u32) -> ShardKey {
        ShardKey {
            tenant_id: self.tenant_id.to_string(),
            namespace: self.namespace.to_string(),
            stream: self.name.to_string(),
            shard,
            kind: self.kind,
        }
    }
}

/// Each stream's and cache's replication factor, keyed by [`owner_of`].
pub(super) fn replication_factors(streams: &[Stream], caches: &[Cache]) -> HashMap<String, u32> {
    streams
        .iter()
        .map(Placeable::of_stream)
        .chain(caches.iter().map(Placeable::of_cache))
        .map(|p| {
            (
                format!("{}/{}/{}/{}", p.kind, p.tenant_id, p.namespace, p.name),
                p.replication_factor,
            )
        })
        .collect()
}

/// The stream or cache a shard belongs to, as `kind/tenant/namespace/name`.
///
/// The kind leads because a cache and a stream may share every other field.
pub(super) fn owner_of(key: &ShardKey) -> String {
    format!(
        "{}/{}/{}/{}",
        key.kind, key.tenant_id, key.namespace, key.stream
    )
}

/// Kind sorts last so the relative order of stream shards is what it always
/// was, and a cache sharing a stream's name is never an unstable tie.
pub(super) fn order(key: &ShardKey) -> (&str, &str, &str, u32, ShardKind) {
    (
        &key.tenant_id,
        &key.namespace,
        &key.stream,
        key.shard,
        key.kind,
    )
}
