//! What a reader of a stream shard may see, and the batches held back until
//! it may.
//!
//! On a replicated `Quorum` shard a record is committed when the quorum mark
//! passes it, not when the leader has it: a record past the mark can be lost
//! at failover and its offset reused for a different one. So a batch that is
//! durable here but past the mark is neither appended to the replay ring nor
//! fanned out. It waits in [`CommitHold`], in commit order, and is released
//! once the mark passes it -- ring append and fanout together, one envelope
//! for every subscriber, exactly as an unheld publish does. The ring therefore
//! only ever holds committed records, and every reader that starts from it
//! (cursor replay, resume, the live edge) inherits the bound.
//!
//! Whether a shard is bounded, and where, is the service's to say: it owns
//! the marks and the routes. It answers through [`ReadBounds`], asked only for
//! `Quorum` streams, so a `Leader` stream never pays for the question. A shard
//! whose engine commits every write (Raft) is bounded at every level instead.
//! See "Readers stop at the committed mark" in `docs/replication-design.md`.
//!
//! On such a shard the engine, not the broker, gives a batch its offsets.
//! [`ProposalOrder`] keeps the batches joining the hold in the order they
//! were handed to the engine, which is their offset order.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use felix_storage::{CommitSequencer, CommitTurn};
use parking_lot::Mutex;
use tokio::time::Instant;

/// How far a reader may see into a stream shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadBound {
    /// Everything durable here is committed: a `Leader` stream, a shard
    /// served here with no replicas, or a broker with no cluster.
    Unbounded,
    /// Offsets below this are committed; the rest may yet be lost.
    Committed(u64),
    /// This broker leads the shard but has no mark for its generation yet, so
    /// nothing here is known to be committed. Usually one replication pass
    /// after taking the shard.
    Settling,
    /// This broker must not serve reads of the shard: its lease lapsed, or it
    /// no longer leads it.
    Refused,
}

impl ReadBound {
    /// Whether every offset below `end` is committed.
    pub fn covers(&self, end: u64) -> bool {
        match self {
            Self::Unbounded => true,
            Self::Committed(mark) => end <= *mark,
            Self::Settling | Self::Refused => false,
        }
    }
}

/// The service's answer to "how far may readers see", per stream shard.
///
/// Asked for `Quorum` streams and for shards bounded at every level, on the
/// publish path among others, so it must be cheap and must not block.
pub trait ReadBounds: Send + Sync + std::fmt::Debug {
    fn stream_bound(&self, tenant_id: &str, namespace: &str, stream: &str, shard: u32)
    -> ReadBound;

    /// `end`, a bound this returned, less the offsets just below it that hold
    /// no record. Those reach the ring only once a record follows them, so a
    /// reader waiting for the ring to reach `end` waits for this instead.
    fn records_end(
        &self,
        _tenant_id: &str,
        _namespace: &str,
        _stream: &str,
        _shard: u32,
        end: u64,
    ) -> u64 {
        end
    }
}

/// Batches durable on this broker that readers may not see yet.
#[derive(Debug, Default)]
pub(crate) struct CommitHold {
    source: OnceLock<ReadSource>,
    /// Something is held or being released. While it is set, every durable
    /// publish joins the queue whatever its own bound says, or it would
    /// overtake the batches ahead of it.
    busy: AtomicBool,
    queue: Mutex<Queue>,
    /// Wakes a release waiting for the bound to cover the front batch.
    wake: tokio::sync::Notify,
    /// Wakes [`Self::settled`]: a release ended or a batch was held.
    settled: tokio::sync::Notify,
    /// Readers at every consistency level stop at the bound, not only
    /// `Quorum` ones.
    every_level: AtomicBool,
    /// Wakes [`Self::room`]: a batch went out or was dropped.
    room: tokio::sync::Notify,
    /// [`HELD_BATCHES`] and [`HELD_BYTES`] unless a test set its own.
    #[cfg(test)]
    limits: Mutex<Option<(usize, usize)>>,
}

/// Batches a hold may have queued or going out before the next one waits
/// for room. A batch answered before its fanout gives up its turn at once,
/// so without a bound a release slower than the commits (one stream, many
/// subscribers, one runtime thread) would let the hold grow without limit.
/// Waiting keeps the batch's turn, so the batches behind it wait too, and
/// the engine stops being handed more once they have waited too long.
pub(crate) const HELD_BATCHES: usize = 1024;

/// Payload bytes the same batches may hold.
pub(crate) const HELD_BYTES: usize = 64 * 1024 * 1024;

impl CommitHold {
    /// Tie the hold to its shard and to where the broker's bounds come from.
    /// Called once, as the stream state is built; the bounds themselves can
    /// be installed later, when the cluster side starts.
    pub(crate) fn bind(&self, source: ReadSource) {
        let _ = self.source.set(source);
    }

    /// The bound as the service states it now. When nobody states one it is
    /// `Unbounded`, except on a shard bounded at every level, which shows
    /// nothing until its engine says what is committed.
    pub(crate) fn bound(&self) -> ReadBound {
        let unstated = if self.bounds_every_level() {
            ReadBound::Refused
        } else {
            ReadBound::Unbounded
        };
        let Some(source) = self.source.get() else {
            return unstated;
        };
        let Some(bounds) = source.bounds.get() else {
            return unstated;
        };
        bounds.stream_bound(
            &source.tenant_id,
            &source.namespace,
            &source.stream,
            source.shard,
        )
    }

    /// [`ReadBounds::records_end`] for this shard.
    pub(crate) fn records_end(&self, end: u64) -> u64 {
        let Some(source) = self.source.get() else {
            return end;
        };
        let Some(bounds) = source.bounds.get() else {
            return end;
        };
        bounds.records_end(
            &source.tenant_id,
            &source.namespace,
            &source.stream,
            source.shard,
            end,
        )
    }

    /// Bound readers at every consistency level, for a shard whose engine
    /// acknowledges no write before it commits.
    pub(crate) fn bound_every_level(&self) {
        self.every_level.store(true, Ordering::Release);
    }

    /// Whether [`Self::bound_every_level`] was called.
    pub(crate) fn bounds_every_level(&self) -> bool {
        self.every_level.load(Ordering::Acquire)
    }

    /// The stream and shard this hold is bound to, for naming them in an
    /// error.
    pub(crate) fn shard(&self) -> Option<(&str, u32)> {
        self.source
            .get()
            .map(|source| (source.stream.as_str(), source.shard))
    }

    /// The replay ring's capacity, which a released batch is appended under.
    pub(crate) fn log_capacity(&self) -> Option<usize> {
        self.source.get().map(|source| source.log_capacity)
    }

    /// Whether anything is held or being released.
    pub(crate) fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }

    /// Queue a batch behind the ones already held. True when the caller must
    /// start a release; otherwise the one running picks this up.
    pub(crate) fn push(&self, batch: HeldBatch) -> bool {
        let mut queue = self.queue.lock();
        queue.batches += 1;
        queue.bytes += batch.bytes();
        queue.held.push_back(batch);
        self.busy.store(true, Ordering::SeqCst);
        let start = self.start(&mut queue);
        drop(queue);
        self.settled.notify_waiters();
        start
    }

    /// Ask for another look at the bound. True when the caller must start a
    /// release: something is held and no release is running.
    pub(crate) fn kick(&self) -> bool {
        let mut queue = self.queue.lock();
        if queue.held.is_empty() && !queue.releasing {
            return false;
        }
        self.start(&mut queue)
    }

    fn start(&self, queue: &mut Queue) -> bool {
        let start = queue.start();
        if !start {
            self.wake.notify_one();
        }
        start
    }

    /// Resolves on the next kick or push while a release is running.
    pub(crate) async fn woken(&self) {
        self.wake.notified().await;
    }

    /// Whether a batch is queued. A release reads the bound only then: on a
    /// shard bounded at every level the read is a lookup of its group.
    pub(crate) fn holds_any(&self) -> bool {
        !self.queue.lock().held.is_empty()
    }

    /// Resolves once fewer than [`HELD_BATCHES`] batches holding fewer than
    /// [`HELD_BYTES`] are queued or going out. Counted from [`Self::push`]
    /// until [`Self::released`] or [`Self::discard`].
    pub(crate) async fn room(&self) {
        let (batches, bytes) = self.limits();
        loop {
            let notified = self.room.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let queue = self.queue.lock();
                if queue.batches < batches && queue.bytes < bytes {
                    return;
                }
            }
            notified.await;
        }
    }

    /// A batch [`Self::take_ready`] handed out has been appended and fanned
    /// out, or dropped. `bytes` is its [`HeldBatch::bytes`].
    pub(crate) fn released(&self, bytes: usize) {
        let mut queue = self.queue.lock();
        queue.batches = queue.batches.saturating_sub(1);
        queue.bytes = queue.bytes.saturating_sub(bytes);
        drop(queue);
        self.room.notify_waiters();
    }

    /// Batches queued or going out, and their payload bytes.
    #[cfg(test)]
    pub(crate) fn occupancy(&self) -> (usize, usize) {
        let queue = self.queue.lock();
        (queue.batches, queue.bytes)
    }

    /// Bound the hold at `batches` and `bytes` instead of the defaults.
    #[cfg(test)]
    pub(crate) fn set_limits(&self, batches: usize, bytes: usize) {
        *self.limits.lock() = Some((batches, bytes));
    }

    fn limits(&self) -> (usize, usize) {
        #[cfg(test)]
        if let Some(limits) = *self.limits.lock() {
            return limits;
        }
        (HELD_BATCHES, HELD_BYTES)
    }

    /// Called by the release before it reads the bound, so a kick after the
    /// read is not lost.
    pub(crate) fn begin_pass(&self) {
        self.queue.lock().again = false;
    }

    /// The batches the bound now covers, oldest first.
    ///
    /// [`Pass::Wait`] while some stay held: the release keeps running and
    /// looks again, because the bound can come to cover them without the
    /// mark moving (the shard's route or lease changing back), and nothing
    /// kicks the hold then. [`Pass::Done`] once nothing is held, which ends
    /// the release.
    pub(crate) fn take_ready(&self, bound: ReadBound) -> Pass {
        let mut queue = self.queue.lock();
        let mut ready = Vec::new();
        while let Some(front) = queue.held.front()
            && bound.covers(front.end())
        {
            ready.extend(queue.held.pop_front());
        }
        if !ready.is_empty() || queue.again {
            return Pass::Ready(ready);
        }
        if !queue.held.is_empty() {
            return Pass::Wait;
        }
        queue.releasing = false;
        self.busy.store(false, Ordering::SeqCst);
        drop(queue);
        self.settled.notify_waiters();
        Pass::Done
    }

    /// Resolves once the hold is idle or holds a batch, not while a release
    /// runs over an empty queue.
    ///
    /// After [`Self::discard`] the hold stays busy until its release task
    /// next runs and sees nothing left. A caller deciding on
    /// [`Self::is_busy`] right after a discard would otherwise act on a
    /// release that only has to be scheduled to end.
    pub(crate) async fn settled(&self) {
        loop {
            let notified = self.settled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let queue = self.queue.lock();
                if !queue.releasing || !queue.held.is_empty() {
                    return;
                }
            }
            notified.await;
        }
    }

    /// Drop everything held. For a shard this broker stopped leading: what
    /// it holds was never committed under its leadership, and the next
    /// leader's log is the one readers follow.
    pub(crate) fn discard(&self) -> usize {
        let mut queue = self.queue.lock();
        let dropped = queue.held.len();
        let bytes: usize = queue.held.drain(..).map(|batch| batch.bytes()).sum();
        queue.batches = queue.batches.saturating_sub(dropped);
        queue.bytes = queue.bytes.saturating_sub(bytes);
        self.busy.store(queue.releasing, Ordering::SeqCst);
        if queue.releasing {
            self.wake.notify_one();
        }
        drop(queue);
        self.room.notify_waiters();
        dropped
    }
}

/// What a release does after one look at the bound.
#[derive(Debug)]
pub(crate) enum Pass {
    /// Append and fan these out, then look again.
    Ready(Vec<HeldBatch>),
    /// Something is held that the bound does not cover yet.
    Wait,
    /// Nothing is held; the release ends.
    Done,
}

/// Where a hold asks for its bound.
#[derive(Debug)]
pub(crate) struct ReadSource {
    pub(crate) bounds: Arc<OnceLock<Arc<dyn ReadBounds>>>,
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    pub(crate) stream: String,
    pub(crate) shard: u32,
    pub(crate) log_capacity: usize,
}

/// A trim record: the floor it sets, and how many offsets it took. One
/// below the offset-rule marker and on the hybrid's log, none past it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TrimRecord {
    pub(crate) floor: u64,
    pub(crate) taken: u64,
}

/// One publish batch, durable and waiting for the mark.
#[derive(Debug)]
pub(crate) struct HeldBatch {
    pub(crate) payloads: Vec<Bytes>,
    pub(crate) publisher: Option<Bytes>,
    /// Each record's headers block, when any has one.
    pub(crate) record_headers: Option<std::sync::Arc<[Option<Bytes>]>>,
    /// When the batch's records were appended.
    pub(crate) timestamp_micros: Option<u64>,
    pub(crate) first_offset: u64,
    /// A commit's state updates, applied when the event is released.
    pub(crate) commit: Option<std::sync::Arc<[crate::commit::StateOp]>>,
    /// A trim record, the batch's one record, which is applied to the ring
    /// rather than appended to it.
    pub(crate) trim: Option<TrimRecord>,
    /// Told once the batch reaches the ring: a trim's floor, or a commit's
    /// state updates.
    pub(crate) ring_applied: Option<tokio::sync::oneshot::Sender<()>>,
    /// Offsets just below the batch that hold no record, which subscribers
    /// are told were skipped.
    pub(crate) skipped_before: u64,
    /// Why those offsets hold no record.
    pub(crate) skip_reason: felix_wire::SkipReason,
    /// Holds no records: it stands where a batch with an unknown outcome
    /// would have been, and the replay ring restarts there.
    pub(crate) gap: bool,
    /// One past the last offset of the batch a gap stands for, when its
    /// engine wrote it.
    pub(crate) gap_end: Option<u64>,
    /// Holds no records: a conditional publish of this many records stored
    /// as blanks from `first_offset`, zero for any other batch. The ring
    /// stays, and the stream moves past the offsets as past
    /// generation-start records.
    pub(crate) blanks: u64,
    /// Holds no records and no offsets: a batch the engine refused before
    /// appending any of it. Its release does nothing, so the ring stays and
    /// the stream's next offset does not move.
    pub(crate) refused: bool,
}

impl HeldBatch {
    /// Stands in the order for a batch whose outcome is unknown. Its
    /// records may have committed, so the replay ring restarts above it and
    /// a reader resuming below it is served from the log.
    pub(crate) fn gap(written_end: Option<u64>) -> Self {
        Self {
            payloads: Vec::new(),
            publisher: None,
            record_headers: None,
            timestamp_micros: None,
            first_offset: 0,
            commit: None,
            trim: None,
            ring_applied: None,
            skipped_before: 0,
            skip_reason: felix_wire::SkipReason::Removed,
            gap: true,
            gap_end: written_end,
            blanks: 0,
            refused: false,
        }
    }

    /// Stands in the order for a conditional publish of `count` records the
    /// engine stored as blanks from `offset`. Its outcome is known, so unlike
    /// a gap it keeps the replay ring.
    pub(crate) fn blank(offset: u64, count: u64) -> Self {
        Self {
            first_offset: offset,
            gap: false,
            gap_end: None,
            blanks: count,
            ..Self::gap(None)
        }
    }

    /// Stands in the order for a batch the engine refused before it
    /// appended any of it. Nothing of it can commit, so unlike a gap it keeps
    /// the replay ring, and unlike a blank it takes no offset.
    pub(crate) fn refused() -> Self {
        Self {
            gap: false,
            refused: true,
            ..Self::gap(None)
        }
    }

    /// What the batch's payloads hold, as the hold counts it.
    pub(crate) fn bytes(&self) -> usize {
        self.payloads.iter().map(Bytes::len).sum()
    }

    /// One past the batch's last offset. A trim's headers are its one
    /// payload, but it takes only the offsets it took: none past the
    /// offset-rule marker, where waiting for the bound to pass its record
    /// would wait for the next publish.
    pub(crate) fn end(&self) -> u64 {
        match self.trim {
            Some(trim) => self.first_offset + trim.taken,
            None => self.first_offset + self.payloads.len() as u64 + self.blanks,
        }
    }
}

/// The order batches were handed to an engine that gives them their
/// offsets, so they join the hold in offset order.
///
/// The engine queues a batch when it is handed one and writes its queue in
/// order, so the order of hand-overs is the order of offsets. Publishers
/// learn their offsets in any order; each waits for the turn of the one
/// handed over before it. A turn is released however its publish ends, so
/// a failed or cancelled one never holds up the rest.
#[derive(Debug)]
pub(crate) struct ProposalOrder {
    /// Locked across the hand-over itself.
    order: Mutex<HandOvers>,
    turns: Arc<CommitSequencer>,
}

#[derive(Debug, Default)]
struct HandOvers {
    /// The next hand-over's place.
    next: u64,
    /// When each batch the engine has not settled was handed over, oldest
    /// first. Batches settle in hand-over order.
    pending: VecDeque<Instant>,
}

/// How many unsettled batches a stream may have ahead of a batch whose
/// publisher is still answered before its commit.
pub const ANSWERED_AHEAD: usize = 256;

/// A publisher is answered before its commit only while the oldest
/// unsettled batch has waited no more than this share of the time after
/// which hand-overs are refused.
const ANSWERED_LAG_SHARE: u32 = 4;

/// A batch's place in a [`ProposalOrder`].
pub(crate) struct HandedOver<T> {
    /// What the hand-over returned.
    pub(crate) queued: T,
    pub(crate) turn: CommitTurn<'static>,
    /// The stream's unsettled batches are few and recent enough for this
    /// one's publisher to be answered before its commit.
    pub(crate) answer_early: bool,
}

impl Default for ProposalOrder {
    fn default() -> Self {
        Self {
            order: Mutex::default(),
            turns: Arc::new(CommitSequencer::new(0)),
        }
    }
}

impl ProposalOrder {
    /// Call `hand_over` with the next place taken. It must queue its batch
    /// with the engine before it returns.
    ///
    /// Refused, with how long the oldest unsettled batch has waited, once
    /// that is more than `stalled_after`. Each unsettled batch keeps its
    /// payload in memory, and an engine that cannot commit (a leader cut
    /// off from its majority) settles none, so this is what bounds them.
    pub(crate) fn hand_over<T>(
        &self,
        stalled_after: Duration,
        hand_over: impl FnOnce() -> T,
    ) -> Result<HandedOver<T>, Duration> {
        let mut order = self.order.lock();
        let waited = order.pending.front().map(Instant::elapsed);
        if let Some(waited) = waited
            && waited > stalled_after
        {
            return Err(waited);
        }
        // A publisher answered before its commit comes back for more while
        // its batch still waits. Past either limit the answer is left at
        // the commit, so the publisher is slowed to the engine's pace
        // before the refusal above is reached.
        let answer_early = order.pending.len() < ANSWERED_AHEAD
            && waited.is_none_or(|waited| waited <= stalled_after / ANSWERED_LAG_SHARE);
        let place = order.next;
        order.next += 1;
        order.pending.push_back(Instant::now());
        let turn = self.turns.reserve_owned(place, place + 1);
        Ok(HandedOver {
            queued: hand_over(),
            turn,
            answer_early,
        })
    }

    /// Whether every batch handed over has settled.
    pub(crate) fn is_idle(&self) -> bool {
        self.order.lock().pending.is_empty()
    }

    /// The oldest unsettled batch joined the hold, or was given up on.
    pub(crate) fn settled(&self) {
        self.order.lock().pending.pop_front();
    }
}

#[derive(Debug, Default)]
struct Queue {
    held: VecDeque<HeldBatch>,
    /// A release task is running. There is one per stream at most, which is
    /// what keeps released batches in offset order.
    releasing: bool,
    /// The bound may have moved since the running release last read it.
    again: bool,
    /// Batches pushed and not yet released or dropped, `held` and those a
    /// release took, and their payload bytes.
    batches: usize,
    bytes: usize,
}

impl Queue {
    fn start(&mut self) -> bool {
        if self.releasing {
            self.again = true;
            false
        } else {
            self.releasing = true;
            true
        }
    }
}

#[cfg(test)]
mod tests;
