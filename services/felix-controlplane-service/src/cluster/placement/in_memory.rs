//! Placement for an in-memory stream's shard.
//!
//! There is no log, so nothing is copied, caught up or fenced, and no replica
//! report is read. The shard has one owner and no followers. The owner keeps
//! it while it is live and may hold it. Once it is down or gone, the shard is
//! placed again in the same pass, chosen as a new shard is. Every placement
//! is a new assignment, which the store writes at the next generation: that
//! is how the old owner and its subscribers learn they are stale. The new
//! owner starts empty.
//!
//! An owner that is still up but may not keep the shard (draining, internal
//! or outside the stream's region) is released instead: one write names it
//! again, `Draining`, with the chosen broker as successor. It stops taking
//! writes, closes the shard and says so in a heartbeat, and only then is the
//! successor named owner ([`place_released`]). Placed in one write, the old
//! and new owner would both take writes until the old one's feed caught up.
//! `docs/control-plane.md`, "In-memory shards".
use felix_common::random::HashMap;

use super::leadership::{Leadership, Owner, Shares};
use super::rendezvous::choose;
use super::{Blocked, Decision, MoveStep, Unplaceable, assignment_for};
use crate::model::{MoveReason, Node, NodeLifecycle, ShardAssignment, ShardKey, ShardState};

/// What to do about an in-memory shard, `existing` its assignment if it has
/// one.
///
/// `is_live` is the shard's own: live, not internal, and in a region the
/// stream may use. `is_serving` is `is_live` or a broker that is up but may
/// not keep the shard, whose shard is released rather than placed again.
/// `counted` is the cluster-wide one the leader tally was built with.
/// `unplaced` says why when no node can take the shard.
#[allow(clippy::too_many_arguments)]
pub(super) fn in_memory_step<'a>(
    key: &ShardKey,
    owner: Owner<'a>,
    existing: Option<&'a ShardAssignment>,
    eligible: &[&'a Node],
    is_live: &dyn Fn(&str) -> bool,
    is_serving: &dyn Fn(&str) -> bool,
    counted: &dyn Fn(&str) -> bool,
    load: &mut HashMap<&'a str, u32>,
    leaders: &mut Leadership<'a>,
    cap: u32,
    shares: Shares,
    unplaced: &dyn Fn() -> Unplaceable,
) -> Decision {
    if let Some(existing) = existing
        && is_release(existing)
        && is_serving(&existing.leader)
    {
        // The owner is still up, so only its report names the successor.
        if existing.successor.as_deref().is_some_and(is_live) {
            return Decision::Waiting(Blocked::LeaderStopping);
        }
        // The successor cannot take it any more: release to another.
        forget(existing, load);
        if counted(&existing.leader) {
            leaders.remove(owner, &existing.leader);
        }
        return match choose(key, eligible, load, cap, leaders, shares) {
            // Nobody else opened it, so the owner may simply keep it.
            Some(chosen) if chosen == existing.leader => {
                *load.entry(chosen).or_default() += 1;
                leaders.add(owner, chosen);
                Decision::Place(chosen.to_string(), Vec::new())
            }
            Some(chosen) => release(existing, chosen, load, leaders, owner),
            None => Decision::Waiting(Blocked::NoDestination),
        };
    }
    if let Some(existing) = existing
        && is_live(&existing.leader)
    {
        if !hybrid_leftovers(existing) {
            return Decision::Kept;
        }
        // A hybrid move or set change left on the shard would wait for
        // reports that never come. The owner is named again alone.
        forget(existing, load);
        *load.entry(existing.leader.as_str()).or_default() += 1;
        return Decision::Place(existing.leader.clone(), Vec::new());
    }
    if let Some(existing) = existing {
        forget(existing, load);
        if counted(&existing.leader) {
            leaders.remove(owner, &existing.leader);
        }
        // Up, but it may not keep the shard: released, so it closes before
        // anyone else opens it.
        if is_serving(&existing.leader) {
            return match choose(key, eligible, load, cap, leaders, shares) {
                Some(chosen) => release(existing, chosen, load, leaders, owner),
                None => Decision::Unplaceable(unplaced()),
            };
        }
    }
    match choose(key, eligible, load, cap, leaders, shares) {
        Some(chosen) => {
            *load.entry(chosen).or_default() += 1;
            leaders.add(owner, chosen);
            Decision::Place(chosen.to_string(), Vec::new())
        }
        None => Decision::Unplaceable(unplaced()),
    }
}

/// Release `existing` from its owner to `to`, counting `to` as where it will
/// be.
fn release<'a>(
    existing: &'a ShardAssignment,
    to: &'a str,
    load: &mut HashMap<&'a str, u32>,
    leaders: &mut Leadership<'a>,
    owner: Owner<'a>,
) -> Decision {
    *load.entry(existing.leader.as_str()).or_default() += 1;
    *load.entry(to).or_default() += 1;
    leaders.add(owner, to);
    Decision::Move(
        MoveStep::OwnerReleased {
            from: existing.leader.clone(),
            to: to.to_string(),
        },
        release_of(&existing.key, &existing.leader, to, MoveReason::Drain),
    )
}

/// The write that releases `key` from `from` to `to`: `from` named again,
/// `Draining`, with `to` as successor. No broker opens the shard from it.
pub(super) fn release_of(
    key: &ShardKey,
    from: &str,
    to: &str,
    reason: MoveReason,
) -> ShardAssignment {
    ShardAssignment {
        state: ShardState::Draining,
        successor: Some(to.to_string()),
        move_reason: Some(reason),
        ..assignment_for(key, from, vec![to.to_string()])
    }
}

/// Whether `existing` is a release still waiting on its owner's report.
pub(super) fn is_release(existing: &ShardAssignment) -> bool {
    existing.state == ShardState::Draining && existing.successor.is_some()
}

/// Name the successor of every release `node_id` reports it has closed,
/// each only if the shard is still that release, of an in-memory stream,
/// and the successor is still live. Called once the heartbeat that carried
/// the report was accepted from the node's current process.
///
/// A report at a generation that is not a release is a shard the broker
/// closed when it moved its in-memory shards onto memory groups. Its new
/// group starts empty, so it waits for a generation it never served at:
/// the same broker is named again, at the next one. A release report never
/// matches that way, since the release is the write at its generation.
///
/// Every write is conditional on the release's generation and on the
/// placement token, as placement's own are. A write that loses either is
/// left for the next beat, which reports the release again while it stands.
/// Returns how many successors were named.
pub async fn place_released(
    store: &dyn crate::store::ControlPlaneStore,
    node_id: &str,
    released: &[crate::api::types::ReleasedShard],
) -> crate::store::StoreResult<usize> {
    use crate::store::{AssignmentWrite, StoreError};
    if released.is_empty() {
        return Ok(0);
    }
    // Read before anything decided from, as a placement pass does.
    let mut fence = store.placement_token().await?;
    let nodes = store.list_nodes().await?;
    let registered = super::reconciler::registered_storage(&nodes);
    let mut placed = 0;
    for report in released {
        let key = ShardKey {
            kind: crate::model::ShardKind::Stream,
            tenant_id: report.tenant_id.clone(),
            namespace: report.namespace.clone(),
            stream: report.stream.clone(),
            shard: report.shard,
        };
        let current = match store.get_shard_assignment(&key).await {
            Ok(current) => current,
            Err(StoreError::NotFound(_)) => continue,
            Err(err) => return Err(err),
        };
        if current.generation != report.generation || current.leader != node_id {
            continue;
        }
        let reopened = !is_release(&current);
        // A draining or moving shard is placement's.
        if reopened && hybrid_leftovers(&current) {
            continue;
        }
        let stream_key = crate::model::StreamKey {
            tenant_id: key.tenant_id.clone(),
            namespace: key.namespace.clone(),
            stream: key.stream.clone(),
        };
        match store.get_stream(&stream_key).await {
            Ok(stream) if !stream.durable => {}
            Ok(_) | Err(StoreError::NotFound(_)) => continue,
            Err(err) => return Err(err),
        }
        let successor = if reopened {
            node_id
        } else {
            let Some(successor) = current.successor.as_deref() else {
                continue;
            };
            successor
        };
        // One that left meanwhile is placement's to choose again.
        let live = nodes.iter().any(|node| {
            node.node_id == successor
                && node.status.lifecycle == NodeLifecycle::Live
                && !node.spec.is_internal()
        });
        if !live {
            continue;
        }
        let mut next = assignment_for(&key, successor, Vec::new());
        next.name_members(&registered, None);
        match store
            .put_shard_assignment_if(next, Some(current.generation), fence)
            .await?
        {
            AssignmentWrite::Written(written) => {
                fence += 1;
                placed += 1;
                if reopened {
                    tracing::info!(
                        name = %key.stream,
                        shard = key.shard,
                        owner = %node_id,
                        generation = written.generation,
                        "in-memory shard named again at a new generation for its memory group",
                    );
                    continue;
                }
                metrics::counter!(super::SHARD_MOVE_STEPS_TOTAL, "step" => "owner_replaced")
                    .increment(1);
                tracing::info!(
                    name = %key.stream,
                    shard = key.shard,
                    from = %node_id,
                    to = %successor,
                    generation = written.generation,
                    "in-memory shard placed on its successor after its owner closed it",
                );
            }
            AssignmentWrite::Stale { .. } => {}
            AssignmentWrite::Fenced { .. } => break,
        }
    }
    Ok(placed)
}

/// Whether `existing` carries state only the hybrid's move steps end: a
/// staged successor, a joining copy, a pending set or a fence. A release is
/// handled before this is asked.
fn hybrid_leftovers(existing: &ShardAssignment) -> bool {
    existing.successor.is_some()
        || existing.joining.is_some()
        || existing.pending_set.is_some()
        || existing.state == ShardState::Draining
}

/// Take `existing`'s roles off `load`: the write replacing it names none of
/// them but the one it adds back.
fn forget(existing: &ShardAssignment, load: &mut HashMap<&str, u32>) {
    for node in existing.nodes() {
        if let Some(count) = load.get_mut(node.as_str()) {
            *count = count.saturating_sub(1);
        }
    }
}
