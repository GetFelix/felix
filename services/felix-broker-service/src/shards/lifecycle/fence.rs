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
//!
//! The fence is also the commit gate for the lease. Every write path already
//! has to enter it -- publishes, forwarded writes, cache puts, counter adds,
//! group acks -- so checking the lease here, against the clock, is what makes
//! a lapsed lease refuse all of them rather than whichever paths remembered to
//! ask. See "Leases" in `docs/replication-design.md`.

use felix_common::random::HashMap;
use felix_replication::engine::CommitError;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;
use tokio::sync::Notify;

use super::Phase;
use crate::cluster::lease::LeaseState;
use crate::cluster::lease::metrics as lease_metrics;
use crate::shards::ShardKey;
use crate::shards::routing::IngressRouter;

/// `Gate::open_at` for a closed fence. No assignment reaches this generation.
const CLOSED: u64 = u64::MAX;

/// Write fences for every shard this broker has served, keyed by kind as well
/// as name: a cache and a stream of the same name are different shards.
#[derive(Debug, Default)]
pub struct ShardFence {
    gates: RwLock<HashMap<ShardKey, Arc<Gate>>>,
    /// The broker's lease, once membership has one. Unset only where there is
    /// no control plane to grant one (unit tests of the fence on its own).
    lease: OnceLock<Arc<LeaseState>>,
    /// Each shard's lifecycle phase, mirrored as the lifecycle sets it, for an
    /// operator's `shard_inspect`. Here because the lifecycle sets the phase
    /// and the fence together, and a read must not take the lifecycle's lock.
    phases: RwLock<HashMap<ShardKey, PhaseRecord>>,
    /// Woken on every new routing view and every recorded open error, for
    /// writes held while their shard moves or opens.
    changed: Notify,
    /// Shards [`crate::shards::memory`] serves. Replication never walks them.
    in_memory: RwLock<felix_common::random::HashSet<ShardKey>>,
    /// Tests only: see [`Self::lapse_lease_at_answer`].
    #[cfg(test)]
    lapse_at_answer: std::sync::atomic::AtomicBool,
}

impl ShardFence {
    /// Gate every write on `lease` as well as on the generation. Called once,
    /// at startup, before any shard is opened; a second call is ignored.
    pub fn bind_lease(&self, lease: Arc<LeaseState>) {
        let _ = self.lease.set(lease);
    }

    /// Hand `key` to [`crate::shards::memory`]: no replication pass reports
    /// it or fences it.
    pub(crate) fn serve_in_memory(&self, key: &ShardKey) {
        if !self.in_memory.read().contains(key) {
            self.in_memory.write().insert(key.clone());
        }
    }

    /// Keep only the in-memory shards `keep` names.
    pub(crate) fn retain_in_memory(&self, keep: impl Fn(&ShardKey) -> bool) {
        self.in_memory.write().retain(|key| keep(key));
    }

    /// The lease bound with [`Self::bind_lease`], if any.
    pub fn lease(&self) -> Option<&Arc<LeaseState>> {
        self.lease.get()
    }

    /// Whether the lease, if one is bound, is valid right now against the
    /// clock. The same check a write makes when it enters, for callers that
    /// must re-check before acknowledging.
    pub fn lease_valid(&self) -> bool {
        self.lease.get().is_none_or(|lease| lease.is_valid_now())
    }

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
    ///
    /// The lease is read from the clock here, not from the cached admission
    /// flag: a write can sit in a queue, or the process can be suspended,
    /// for longer than the lease had left when the write was admitted.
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
        self.check_lease()?;
        Ok(guard)
    }

    /// Refuse a write that already holds its place in the fence if the lease
    /// lapsed since it entered. The generation is not re-checked: a write in
    /// the fence is one a close waits for, which is what makes it safe to
    /// finish.
    pub fn recheck(&self, _held: &FenceGuard) -> Result<(), Fenced> {
        self.check_lease()
    }

    /// Refuse unless the lease is valid, whatever the shard's writes need.
    /// Group state is acknowledged on the leader alone, so a deposed leader
    /// taking it without the lease would lose it at the failover.
    pub fn require_lease(&self) -> Result<(), Fenced> {
        self.check_lease()
    }

    fn check_lease(&self) -> Result<(), Fenced> {
        if self.lease_valid() {
            Ok(())
        } else {
            lease_metrics::record_refusal(lease_metrics::BOUNDARY_COMMIT);
            Err(Fenced::LeaseLapsed)
        }
    }

    /// Refuse the answer of every write admitted to `key` at `generation` or
    /// below that has not been answered yet. A closing in-memory shard calls
    /// this once its wait for in-flight writes is over, before it reports the
    /// shard closed, so no write of the old owner is answered once a
    /// successor may be serving.
    pub(crate) fn abandon(&self, key: &ShardKey, generation: u64) {
        if let Some(gate) = self.gates.read().get(key) {
            gate.abandoned_below
                .fetch_max(generation.saturating_add(1), SeqCst);
        }
    }

    /// Whether a write admitted to `key` at `generation` may still be
    /// answered: false once [`Self::abandon`] covered it.
    pub fn answerable(&self, key: &ShardKey, generation: u64) -> bool {
        self.gates
            .read()
            .get(key)
            .is_none_or(|gate| generation >= gate.abandoned_below.load(SeqCst))
    }

    /// Refuse to acknowledge a write once the lease has lapsed, read against
    /// the clock. The write may already be in the log, so the refusal
    /// reports its outcome as unknown.
    pub(crate) fn answer_lease(&self) -> Result<(), CommitError> {
        #[cfg(test)]
        if self.lapse_at_answer.load(SeqCst)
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
        self.lapse_at_answer.store(true, SeqCst);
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
        (Some(ingress), Some(key)) => ingress.fence().admit(key, generation).map(Some),
        (Some(_), None) => Err(Fenced::NotServing),
    }
}

/// Refuse a successful `result` for a write admitted to `key` at `generation`
/// if the shard was closed and abandoned since (see [`ShardFence::abandon`]),
/// or if the lease lapsed since the claim (see [`ShardFence::answer_lease`]).
/// Called right before the answer goes out. Nothing to check on a
/// single-node broker.
pub fn answer<T, E: From<Fenced> + From<CommitError>>(
    ingress: Option<&IngressRouter>,
    key: Option<&ShardKey>,
    generation: u64,
    result: Result<T, E>,
) -> Result<T, E> {
    let (Some(ingress), Some(key), Ok(_)) = (ingress, key, &result) else {
        return result;
    };
    let fence = ingress.fence();
    if !fence.answerable(key, generation) {
        return Err(Fenced::NotServing.into());
    }
    // The claim checked the lease, but the write can take any time to become
    // durable. A broker that lost the lease meanwhile may already have been
    // replaced, and the new owner's history does not hold this write.
    fence.answer_lease()?;
    result
}

/// [`ShardFence::answer_lease`] for a write about to be acknowledged, on a
/// path that has no abandon mark to read. Nothing to check on a single-node
/// broker.
pub(crate) fn answer_lease(ingress: Option<&IngressRouter>) -> Result<(), CommitError> {
    ingress.map_or(Ok(()), |ingress| ingress.fence().answer_lease())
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
                ingress.fence().recheck(&guard)?;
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
    /// Writes admitted below this generation are not answered. Only rises.
    abandoned_below: AtomicU64,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            open_at: AtomicU64::new(CLOSED),
            in_flight: AtomicUsize::new(0),
            idle: Notify::new(),
            abandoned_below: AtomicU64::new(0),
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
