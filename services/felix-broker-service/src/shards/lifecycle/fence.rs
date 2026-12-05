//! The per-shard write fence: the line between the writes a broker commits
//! for a shard and the ones it refuses once it has stopped serving it.
//!
//! Admission checks ownership, but an admitted write can then wait in a queue
//! for as long as the queue is deep. So every write enters the fence again at
//! the moment it claims its place in the log, and stays counted until it is
//! durable and fanned out. Once the fence is closed, a closed fence with
//! nothing in flight means nothing more can land: that is what makes the
//! drained report exact rather than a guess about how long a queue can hold a
//! write. See "Planned handoff" in `docs/replication-design.md`.
//!
//! [`ShardLifecycle`](super::ShardLifecycle) is the only thing that opens and
//! closes it: open while the shard is `Active` at a generation, closed in
//! every other phase.

use felix_common::random::HashMap;
use felix_replication::engine::CommitError;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};

use parking_lot::RwLock;
use tokio::sync::Notify;

use super::Phase;
use crate::shards::ShardKey;
use crate::shards::routing::IngressRouter;

/// `Gate::open_at` for a closed fence. No assignment reaches this generation.
const CLOSED: u64 = u64::MAX;

/// Write fences for every shard this broker has served, keyed by kind as well
/// as name: a cache and a stream of the same name are different shards.
#[derive(Debug, Default)]
pub struct ShardFence {
    gates: RwLock<HashMap<ShardKey, Arc<Gate>>>,
    /// Each shard's lifecycle phase, mirrored as the lifecycle sets it, for an
    /// operator's `shard_inspect`. Here because the lifecycle sets the phase
    /// and the fence together, and a read must not take the lifecycle's lock.
    phases: RwLock<HashMap<ShardKey, PhaseRecord>>,
    /// Woken on every new routing view and every recorded open error, for
    /// writes held while their shard moves or opens.
    changed: Notify,
}

impl ShardFence {
    /// Mirror the phase the lifecycle just set for `key`.
    pub(crate) fn record_phase(&self, key: &ShardKey, phase: Phase, generation: u64) {
        self.phases.write().insert(
            key.clone(),
            PhaseRecord {
                phase,
                generation,
                error: None,
            },
        );
    }

    /// Keep why `key`'s log could not be opened beside its `Failed` phase.
    pub(crate) fn record_open_error(&self, key: &ShardKey, error: String) {
        if let Some(record) = self.phases.write().get_mut(key) {
            record.error = Some(error);
            self.changed.notify_waiters();
        }
    }

    /// See the `changed` field.
    pub(crate) fn changed(&self) -> &Notify {
        &self.changed
    }

    /// The phase the lifecycle last set for `key`, if it has held it.
    pub(crate) fn phase_of(&self, key: &ShardKey) -> Option<PhaseRecord> {
        self.phases.read().get(key).cloned()
    }

    /// Let writes to `key` in, if they were admitted at `generation`.
    pub fn open(&self, key: &ShardKey, generation: u64) {
        let gate = Arc::clone(self.gates.write().entry(key.clone()).or_default());
        gate.open_at.store(generation, SeqCst);
    }

    /// Refuse every write to `key` that has not entered yet. Writes already in
    /// finish; [`Self::quiesced`] says when they have.
    pub fn close(&self, key: &ShardKey) {
        if let Some(gate) = self.gates.read().get(key) {
            gate.open_at.store(CLOSED, SeqCst);
        }
    }

    /// Whether `key` served here and its fence has since closed. False for a
    /// shard that never opened here.
    pub fn is_closed(&self, key: &ShardKey) -> bool {
        self.gates
            .read()
            .get(key)
            .is_some_and(|gate| gate.open_at.load(SeqCst) == CLOSED)
    }

    /// Enter the fence for one write admitted at `generation`, right before it
    /// claims its place in the log. `None` means the shard stopped serving
    /// since admission and the write must be refused. Hold the guard until the
    /// write is durable and fanned out.
    pub fn enter(&self, key: &ShardKey, generation: u64) -> Option<FenceGuard> {
        self.admit(key, generation).ok()
    }

    /// [`Self::enter`], with the refusal and its reason as an error.
    pub fn admit(&self, key: &ShardKey, generation: u64) -> Result<FenceGuard, Fenced> {
        let gate = Arc::clone(self.gates.read().get(key).ok_or(Fenced::NotServing)?);
        // Counted before the check. A close that lands between the two then
        // still sees this write in flight, so `quiesced` cannot miss a write
        // that got in; one that gets refused only delays it a moment.
        gate.in_flight.fetch_add(1, SeqCst);
        let guard = FenceGuard { gate, generation };
        if guard.gate.open_at.load(SeqCst) != generation {
            return Err(Fenced::NotServing);
        }
        Ok(guard)
    }

    /// Whether `key` is closed with no write in flight, so its log cannot grow
    /// until it is opened again. True for a shard that was never opened here.
    pub fn quiesced(&self, key: &ShardKey) -> bool {
        self.gates
            .read()
            .get(key)
            .is_none_or(|gate| gate.quiesced())
    }

    /// Wait until [`Self::quiesced`] holds for `key`.
    pub async fn quiesce(&self, key: &ShardKey) {
        let Some(gate) = self.gates.read().get(key).cloned() else {
            return;
        };
        loop {
            let idle = gate.idle.notified();
            tokio::pin!(idle);
            // Registered before the check, so a last write leaving in between
            // still wakes this.
            idle.as_mut().enable();
            if gate.quiesced() {
                return;
            }
            idle.await;
        }
    }
}

/// Enter the fence for a write about to claim its place in `key`'s log, having
/// been admitted at `generation`.
///
/// `Ok(None)` on a single-node broker: no router, so no fence and nothing to
/// refuse. A cluster member with no shard to name refuses rather than skip the
/// fence.
pub fn enter(
    ingress: Option<&IngressRouter>,
    key: Option<&ShardKey>,
    generation: u64,
) -> Result<Option<FenceGuard>, Fenced> {
    match (ingress, key) {
        (None, _) => Ok(None),
        // The engine's memory group is the gate: it reads the lease and the
        // generation itself. Refused here only with the reason the fence
        // would give, so a client sees the same answer.
        (Some(ingress), Some(key)) if let Some(reads) = ingress.engine_memory_reads(key) => {
            match reads {
                Ok(_) => Ok(None),
                Err(felix_replication::raft::MemoryRefusal::LeaseLapsed) => {
                    Err(Fenced::LeaseLapsed)
                }
                Err(_) => Err(Fenced::NotServing),
            }
        }
        (Some(ingress), Some(key)) => ingress.admit(key, generation).map(Some),
        (Some(_), None) => Err(Fenced::NotServing),
    }
}

/// Refuse a successful `result` for a write if the lease lapsed since the
/// claim (see [`IngressRouter::answer_lease`]). Called right before the answer
/// goes out. Nothing to check on a single-node broker.
pub fn answer<T, E: From<Fenced> + From<CommitError>>(
    ingress: Option<&IngressRouter>,
    key: Option<&ShardKey>,
    result: Result<T, E>,
) -> Result<T, E> {
    let (Some(ingress), Some(_), Ok(_)) = (ingress, key, &result) else {
        return result;
    };
    // The claim checked the lease, but the write can take any time to become
    // durable. A broker that lost the lease meanwhile may already have been
    // replaced, and the new owner's history does not hold this write.
    ingress.answer_lease()?;
    result
}

/// [`IngressRouter::answer_lease`] for a write about to be acknowledged, on a
/// path that has no abandon mark to read. Nothing to check on a single-node
/// broker.
pub(crate) fn answer_lease(ingress: Option<&IngressRouter>) -> Result<(), CommitError> {
    ingress.map_or(Ok(()), IngressRouter::answer_lease)
}

/// [`enter`], for a write that may already hold a guard from admission.
pub fn enter_or_keep(
    held: &mut Option<FenceGuard>,
    ingress: Option<&IngressRouter>,
    key: Option<&ShardKey>,
    generation: u64,
) -> Result<Option<FenceGuard>, Fenced> {
    match held.take() {
        Some(guard) => {
            // Admission may have been a queue ago. The lease has to hold at
            // the claim, not just when the write came in.
            if let Some(ingress) = ingress {
                ingress.require_lease()?;
            }
            Ok(Some(guard))
        }
        None => enter(ingress, key, generation),
    }
}

/// A write refused at its claim. Nothing was written, so it is safe to send
/// again, to this broker once it holds the lease or to the shard's new owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fenced {
    /// The shard stopped serving here, or never was, at the write's generation.
    NotServing,
    /// This broker's lease lapsed: another broker may be leading the shard.
    LeaseLapsed,
}

impl std::fmt::Display for Fenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotServing => write!(
                f,
                "shard is not servable here: this broker stopped serving it after the write was admitted"
            ),
            Self::LeaseLapsed => write!(
                f,
                "lease lapsed: this broker may no longer lead the shard, so it commits no writes until the lease is renewed"
            ),
        }
    }
}

impl std::error::Error for Fenced {}

/// A shard's phase as the lifecycle last set it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PhaseRecord {
    pub(crate) phase: Phase,
    pub(crate) generation: u64,
    /// Why the log could not be opened: while the phase is `Failed`, or while
    /// it stays `Opening` to retry after running out of file descriptors.
    pub(crate) error: Option<String>,
}

/// One write inside the fence. Dropping it lets the fence quiesce.
#[derive(Debug)]
pub struct FenceGuard {
    gate: Arc<Gate>,
    generation: u64,
}

impl FenceGuard {
    /// Whether the fence this guard entered is still open at its generation.
    pub(crate) fn still_open(&self) -> bool {
        self.gate.open_at.load(SeqCst) == self.generation
    }
}

impl Drop for FenceGuard {
    fn drop(&mut self) {
        if self.gate.in_flight.fetch_sub(1, SeqCst) == 1 {
            self.gate.idle.notify_waiters();
        }
    }
}

#[derive(Debug)]
struct Gate {
    /// The generation writes must have been admitted at, or [`CLOSED`].
    open_at: AtomicU64,
    in_flight: AtomicUsize,
    idle: Notify,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            open_at: AtomicU64::new(CLOSED),
            in_flight: AtomicUsize::new(0),
            idle: Notify::new(),
        }
    }
}

impl Gate {
    fn quiesced(&self) -> bool {
        self.open_at.load(SeqCst) == CLOSED && self.in_flight.load(SeqCst) == 0
    }
}

#[cfg(test)]
mod tests;
