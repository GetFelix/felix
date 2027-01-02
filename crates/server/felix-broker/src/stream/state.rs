//! Per-stream state: the subscriber registry, its lock-free publish snapshot,
//! and the bounded in-memory log that backs cursor replay.

use felix_common::random::HashMap;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arc_swap::ArcSwap;
use bytes::Bytes;
use felix_storage::log::LogRecord;
use felix_storage::{CommitSequencer, CommitTurn};
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::budget::{QueueBytes, SubscriberBytes};
use super::catch_up::CatchUp;
use super::committed::{CommitHold, ProposalOrder, ReadBound, TrimRecord};
use super::delivery::{QueuedDelivery, SubQueuePolicy, queue_metrics};
use super::producers::ProducerTable;
use super::ring::{LogEntry, Ring, RingBytes};
use super::subscription::{Lag, SubscriptionReceiver};
use crate::ConsistencyLevel;
use crate::broker::RingRecord;
use crate::commit::{StateEntry, StateOp, StateView};
use crate::durable::StreamLog;
use crate::error::BrokerError;
use crate::handoff::{Ending, FeedEnd, ShardHandoff, ShardMoved};

/// One stream shard's live state, shared by every handle to it.
#[derive(Debug)]
pub(crate) struct StreamState {
    pub(crate) handle_id: u64,
    /// The tenant the stream belongs to.
    pub(crate) tenant: Arc<str>,
    /// The incarnation of the stream this shard belongs to. Fixed: a stream
    /// created again gets states of its own.
    pub(crate) incarnation: u64,
    pub(crate) active: AtomicBool,
    // Snapshot used by publish hot path: lock-free read, no per-publish allocation.
    pub(crate) subscribers_snapshot: ArcSwap<Vec<SubscriberEntry>>,
    // Inner registry mutated only on subscribe/unsubscribe paths.
    pub(crate) subscribers: Mutex<SubscriberRegistry>,
    // In-memory log for cursor-based replay.
    pub(crate) log_state: Mutex<LogState>,
    // Per-subscriber bounded queue depth.
    pub(crate) subscriber_queue_capacity: usize,
    // Queue admission policy when subscriber queue is full.
    pub(crate) subscriber_queue_policy: SubQueuePolicy,
    // Byte bounds each subscriber queue is held to.
    subscriber_queue_bytes: QueueBytes,
    // Approximate number of queued items across subscribers in this stream.
    pub(crate) queued_items: Arc<AtomicUsize>,
    // Disk-backed log, present only for streams registered as durable. The
    // in-memory ring above is kept either way: it is what cursor replay and
    // fanout read from, and dropping it for durable streams would put a file
    // read on the fanout path.
    pub(crate) durable: Option<StreamLog>,
    // Orders the post-durability half of a publish by disk offset, so cursor
    // replay and subscriber delivery agree with what is on disk. Only durable
    // streams use it; an ephemeral stream has no disk offsets to order by.
    /// `Arc` so a claim can outlive the call that made it: see
    /// `CommitSequencer::reserve_owned` and `Broker::claim_publish` (#535).
    pub(crate) commit_sequencer: Arc<CommitSequencer>,
    /// What an acknowledgement of a publish to this stream means. Carried on
    /// the state so the publish path reads it from the handle it already has,
    /// rather than looking the stream up again on the hot path.
    ///
    /// Atomic because it can change under a live stream: an operator raising a
    /// stream to `Quorum` must take effect on the next publish, not on the next
    /// broker restart. Read on the publish path, so an atomic rather than a
    /// lock.
    consistency: AtomicU8,
    /// The producers whose sequences this shard's leader remembers.
    pub(crate) producers: ProducerTable,
    /// Woken after each durable publish is committed, for readers that poll
    /// the log by offset (the Kafka listener's long-poll fetch) rather than
    /// holding a subscription.
    pub(crate) appended: Arc<tokio::sync::Notify>,
    /// Durable batches past the committed mark, kept from the ring and from
    /// subscribers until it passes them. Empty unless the stream is `Quorum`.
    pub(crate) held: CommitHold,
    /// The order publishes were handed to an engine that gives them their
    /// offsets. Unused unless the shard runs on one.
    pub(crate) proposals: ProposalOrder,
    /// The log belongs to the shard's engine, which gives records their
    /// offsets: nothing here appends to it, and what is held was committed.
    pub(crate) engine_log: bool,
    /// This broker leads the shard on its engine's log: records reach the
    /// ring from its publishers' batches. Otherwise they are read from the
    /// log as the engine commits them.
    pub(crate) leads_engine_log: AtomicBool,
    /// Held across a pass that delivers from the engine's log, and across a
    /// new leader's move to the committed tail, so the two never interleave.
    pub(crate) log_pass: tokio::sync::Mutex<()>,
    /// How many callers wait to lead the shard on its engine's log. While
    /// one does, a pass ends a `Block` subscriber it finds full instead of
    /// waiting on it: a slow reader must not hold up a term's writes.
    pub(crate) leads_wanted: AtomicUsize,
    /// Wakes a pass waiting on full subscribers when `leads_wanted` rises.
    pub(crate) lead_wanted: tokio::sync::Notify,
    /// Wakes a state read waiting for `next_seq` to reach the read bound.
    pub(crate) ring_moved: tokio::sync::Notify,
    /// Holds a release just before its ring append, for a test to act there.
    #[cfg(test)]
    pub(crate) stall_release: Stall,
    /// Passes a release on a publisher's task makes before handing over,
    /// when not zero, and how many times one handed over for that.
    #[cfg(test)]
    pub(crate) inline_passes: AtomicUsize,
    #[cfg(test)]
    pub(crate) release_handoffs: std::sync::atomic::AtomicU64,
    /// Holds a trim's commit scan after it reads the log, for a test to act there.
    #[cfg(test)]
    pub(crate) stall_trim_scan: Stall,
    /// Reads of the log a pass over an engine's log made, for a test to count.
    #[cfg(test)]
    pub(crate) pass_reads: AtomicU64,
    /// Holds a pass between a batch's ring append and its offer.
    #[cfg(test)]
    pub(crate) stall_pass_offer: Stall,
    /// Holds a subscriber's catch-up before it looks at the tail.
    #[cfg(test)]
    pub(crate) stall_catch_up: Stall,
    /// What this broker knows about atomic commits in the log, for refusing
    /// a head trim on a stream that holds one. See [`CommitScan`].
    pub(crate) commits: Arc<CommitScan>,
}

/// Whether a stream's log holds an atomic commit, learned without reading
/// the whole log on every trim.
///
/// A commit counts as in flight from before it is appended or proposed until
/// its outcome is known, and a trim is refused meanwhile. One that landed
/// sets `seen`, which refuses every later trim. One that did not leaves
/// nothing behind, and neither does one whose outcome was never learned: the
/// log is then what says whether it was written, and the next trim reads it.
/// A commit still on its way to the log by then lands at or above the tail
/// that trim checked, so above its floor.
///
/// `below` is how far a scan found no commit, so a trim reads only from
/// there to the tail it expects. On an engine's log it stays within what the
/// engine had committed when the scan began, since entries above that can be
/// cut and written again. A commit found above it refuses the one trim, and
/// is read again by the next.
///
/// A truncation can put a different record below `below`, so it forgets that
/// and `seen`. Its epoch keeps a scan or a commit that started before it from
/// recording what it learned of the records that went.
#[derive(Debug, Default)]
pub(crate) struct CommitScan(Mutex<CommitsKnown>);

#[derive(Debug, Default)]
struct CommitsKnown {
    seen: bool,
    in_flight: usize,
    below: u64,
    epoch: u64,
}

/// Where a scan starts, and the epoch it reads in.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ScanMark {
    pub(crate) below: u64,
    epoch: u64,
}

/// What a finished scan says of the trim it was made for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScanEnd {
    /// No commit has landed and none is in flight.
    Clear,
    /// The log holds a commit that cannot be cut.
    Landed,
    /// None has landed, but one may be about to.
    InFlight,
    /// The log was cut back or rebuilt under the scan.
    Stale,
}

/// An atomic commit whose outcome is not known yet. Dropped without
/// [`Self::landed`], it is left to the log to say whether it was written.
#[derive(Debug)]
pub(crate) struct CommitInFlight {
    commits: Arc<CommitScan>,
    epoch: u64,
    landed: bool,
}

impl CommitScan {
    /// A commit is about to be appended or proposed.
    pub(crate) fn begin(self: &Arc<Self>) -> CommitInFlight {
        let mut known = self.0.lock();
        known.in_flight += 1;
        CommitInFlight {
            commits: Arc::clone(self),
            epoch: known.epoch,
            landed: false,
        }
    }

    /// The log holds a commit that cannot be cut.
    pub(crate) fn saw(&self) {
        self.0.lock().seen = true;
    }

    /// Whether a trim is refused without reading the log.
    pub(crate) fn blocked(&self) -> bool {
        let known = self.0.lock();
        known.seen || known.in_flight > 0
    }

    pub(crate) fn start(&self) -> ScanMark {
        let known = self.0.lock();
        ScanMark {
            below: known.below,
            epoch: known.epoch,
        }
    }

    /// The scan from `from` found no commit below `below`, and, with
    /// `found`, one there that cannot be cut.
    pub(crate) fn end(&self, from: ScanMark, below: u64, found: bool) -> ScanEnd {
        let mut known = self.0.lock();
        if known.epoch != from.epoch {
            return ScanEnd::Stale;
        }
        known.below = known.below.max(below);
        known.seen |= found;
        match (known.seen, known.in_flight) {
            (true, _) => ScanEnd::Landed,
            (false, 0) => ScanEnd::Clear,
            (false, _) => ScanEnd::InFlight,
        }
    }

    /// The log was cut back or rebuilt: nothing read from it still holds. A
    /// commit in flight still is.
    pub(crate) fn reset(&self) {
        let mut known = self.0.lock();
        known.epoch += 1;
        known.below = 0;
        known.seen = false;
    }
}

impl CommitInFlight {
    /// The commit is in the log to stay.
    pub(crate) fn landed(mut self) {
        self.landed = true;
    }
}

impl Drop for CommitInFlight {
    fn drop(&mut self) {
        let mut known = self.commits.0.lock();
        known.in_flight -= 1;
        // A reset since may have cut it. The next scan starts over and finds
        // it if it is still there.
        known.seen |= self.landed && known.epoch == self.epoch;
    }
}

impl StreamState {
    /// The state of a stream of `tenant`.
    pub(crate) fn of_tenant(mut self, tenant: &str) -> Self {
        self.tenant = Arc::from(tenant);
        self
    }

    /// The state of the stream at `incarnation`.
    pub(crate) fn of_incarnation(mut self, incarnation: u64) -> Self {
        self.incarnation = incarnation;
        self
    }

    /// A stream over its engine's log. Readers at every level stop at what
    /// the engine says is committed.
    pub(crate) fn on_engine_log(mut self) -> Self {
        self.engine_log = true;
        self.held.bound_every_level();
        self
    }

    /// Refuse a write the stream's engine does not take.
    pub(crate) fn refuse_on_engine_log(&self, what: &'static str) -> Result<(), BrokerError> {
        if self.engine_log {
            return Err(BrokerError::NotOnEngineStream { what });
        }
        Ok(())
    }

    pub(crate) fn new(
        handle_id: u64,
        subscriber_queue_capacity: usize,
        subscriber_queue_policy: SubQueuePolicy,
        subscriber_queue_bytes: QueueBytes,
        ring_bytes: &RingBytes,
        durable: Option<StreamLog>,
        consistency: ConsistencyLevel,
    ) -> Self {
        Self {
            handle_id,
            tenant: Arc::default(),
            incarnation: 0,
            consistency: AtomicU8::new(consistency.as_u8()),
            active: AtomicBool::new(true),
            subscribers_snapshot: ArcSwap::from_pointee(Vec::new()),
            subscribers: Mutex::new(SubscriberRegistry::default()),
            log_state: Mutex::new(LogState {
                log: Ring::new(ring_bytes),
                next_seq: 0,
                generation_start_run: None,
                jumped: false,
                state_view: None,
                resets: 0,
            }),
            subscriber_queue_capacity,
            subscriber_queue_policy,
            subscriber_queue_bytes,
            queued_items: Arc::new(AtomicUsize::new(0)),
            durable,
            commit_sequencer: Arc::new(CommitSequencer::new(0)),
            producers: ProducerTable::default(),
            appended: Arc::new(tokio::sync::Notify::new()),
            held: CommitHold::default(),
            proposals: ProposalOrder::default(),
            engine_log: false,
            leads_engine_log: AtomicBool::new(false),
            log_pass: tokio::sync::Mutex::new(()),
            leads_wanted: AtomicUsize::new(0),
            lead_wanted: tokio::sync::Notify::new(),
            ring_moved: tokio::sync::Notify::new(),
            #[cfg(test)]
            stall_release: Stall::default(),
            #[cfg(test)]
            inline_passes: AtomicUsize::new(0),
            #[cfg(test)]
            release_handoffs: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            stall_trim_scan: Stall::default(),
            #[cfg(test)]
            pass_reads: AtomicU64::new(0),
            #[cfg(test)]
            stall_pass_offer: Stall::default(),
            #[cfg(test)]
            stall_catch_up: Stall::default(),
            commits: Arc::default(),
        }
    }

    /// What an acknowledgement of a publish to this stream currently means.
    pub(crate) fn consistency(&self) -> ConsistencyLevel {
        ConsistencyLevel::from_u8(self.consistency.load(Ordering::Acquire))
    }

    /// Apply a consistency change to a stream that is already live.
    ///
    /// The state holds its own copy, so registration has to reach every open
    /// shard of the stream, not only the metadata map.
    pub(crate) fn set_consistency(&self, consistency: ConsistencyLevel) {
        self.consistency
            .store(consistency.as_u8(), Ordering::Release);
    }

    /// How far readers of this shard may see. Only a `Quorum` stream, or a
    /// shard bounded at every level, asks the service; everything else is
    /// bounded by local durability alone, which matters once a failed flush
    /// poisons the log with a failed batch at its tail. A shard bounded at
    /// every level is held to both.
    ///
    /// On an engine's log only the engine says what is committed. While the
    /// shard closes or opens again there is no engine to ask, and the log may
    /// hold entries a later leader cuts, so no bound means no reads.
    pub(crate) fn read_bound(&self) -> ReadBound {
        let poisoned = || self.durable.as_ref().and_then(StreamLog::poisoned_read_end);
        if self.held.bounds_every_level() {
            return match (self.held.bound(), poisoned()) {
                (ReadBound::Unbounded, _) if self.engine_log => ReadBound::Refused,
                (ReadBound::Unbounded, Some(end)) => ReadBound::Committed(end),
                (ReadBound::Committed(mark), Some(end)) => ReadBound::Committed(mark.min(end)),
                (bound, _) => bound,
            };
        }
        if self.consistency() != ConsistencyLevel::Quorum {
            return match poisoned() {
                Some(end) => ReadBound::Committed(end),
                None => ReadBound::Unbounded,
            };
        }
        self.held.bound()
    }

    /// Where the records below `end`, a read bound, end: the offsets just
    /// below it that hold no record (a Raft leader's blank entry, a
    /// membership change) never reach the ring until a record follows them.
    pub(crate) fn records_end(&self, end: u64) -> u64 {
        self.held.records_end(end)
    }

    /// Drop the held batches and the replay ring, keeping `next_seq`.
    ///
    /// The ring goes too so it cannot end up with a hole where the dropped
    /// batches were: the next batch released here pins its own offsets, and
    /// a reader below it is served from disk.
    ///
    /// A stream on its engine's log keeps them: a batch joins that hold only
    /// once the engine committed it, so it is delivered whoever leads now.
    pub(crate) fn discard_held(&self) -> usize {
        if self.engine_log {
            return 0;
        }
        let mut state = self.log_state.lock();
        let dropped = self.held.discard();
        if dropped > 0 {
            state.log.clear();
        }
        dropped
    }

    /// Empty the replay ring, keeping `next_seq`, so the next batch
    /// appended starts it and a reader below that is served from the log.
    /// For a batch whose outcome is unknown, in its place in the order.
    ///
    /// `written_end` is one past that batch's last offset, when the engine
    /// wrote it. The sequence moves up to it, so a reader resuming while the
    /// ring is empty reads the batch from the log instead of joining live
    /// below it.
    pub(crate) fn restart_ring(&self, written_end: Option<u64>) {
        let mut state = self.log_state.lock();
        state.log.clear();
        if let Some(end) = written_end
            && end > state.next_seq
        {
            state.state_view = None;
            state.next_seq = end;
        }
    }

    pub(crate) fn has_subscribers(&self) -> bool {
        !self.subscribers.lock().senders.is_empty()
    }

    /// Start again at `to` with an empty ring, if nobody is registered to
    /// miss what lies between. A reader below `to` is served from the log.
    ///
    /// Unless `far`, a built state view also keeps the ring: a state read
    /// asked for it, and dropping it would send every read to the log again.
    pub(crate) fn jump_unwatched(&self, to: u64, far: bool) -> bool {
        let mut state = self.log_state.lock();
        if to <= state.next_seq
            || (!far && state.state_view.is_some())
            || !self.subscribers.lock().senders.is_empty()
        {
            return false;
        }
        state.log.clear();
        state.state_view = None;
        state.generation_start_run = None;
        state.jumped = true;
        state.next_seq = to;
        self.ring_moved.notify_waiters();
        true
    }

    /// Whether the sequence was moved by [`Self::jump_unwatched`] since a
    /// pass or a term last counted the offsets below it that hold no record.
    pub(crate) fn jumped(&self) -> bool {
        self.log_state.lock().jumped
    }

    /// The offsets just below the sequence that hold no record are counted
    /// again, by whoever saw [`Self::jumped`].
    pub(crate) fn clear_jumped(&self) {
        self.log_state.lock().jumped = false;
    }

    pub(crate) fn deactivate(&self) {
        self.active.store(false, Ordering::Release);
    }

    pub(crate) fn tail_seq(&self) -> u64 {
        let state = self.log_state.lock();
        // The cursor tail points to the next sequence to be published.
        state.next_seq
    }

    /// Oldest sequence the in-memory replay ring can still serve.
    pub(crate) fn oldest_seq(&self) -> u64 {
        let state = self.log_state.lock();
        state
            .log
            .front()
            .map(|entry| entry.seq)
            .unwrap_or(state.next_seq)
    }

    /// How many subscriber slots are registered right now.
    ///
    /// `Broker::registered_subscribers` exposes it so a test can prove a
    /// *failed* subscribe left nothing behind. A stranded registration is
    /// otherwise invisible until some later publish reaps it.
    pub(crate) fn subscriber_count(&self) -> usize {
        let state = self.subscribers.lock();
        state.senders.len()
    }

    /// How many times the sequence was rebuilt, for a catch-up to notice one.
    pub(crate) fn resets(&self) -> u64 {
        self.log_state.lock().resets
    }

    /// Put a catching-up subscriber back on the pass if `cursor` has reached
    /// the sequence. Under the ring lock, where every batch takes its
    /// offsets: one appended before this is below the sequence, so the
    /// catch-up covered it, and one after is the pass's.
    pub(crate) fn rejoin(&self, catch_up: &CatchUp, cursor: u64, resets: u64) -> Rejoin {
        let state = self.log_state.lock();
        if state.resets != resets {
            return Rejoin::Reset;
        }
        if cursor < state.next_seq {
            return Rejoin::Behind(state.next_seq);
        }
        catch_up.rejoin_at(state.next_seq);
        Rejoin::Joined
    }

    /// End a catch-up that fell too far behind: the subscriber's queue
    /// dropped everything from `cursor` to the sequence, and the pass serves
    /// it again from there, as a leader serves a subscriber after a drop.
    /// Returns how many offsets it passed over.
    pub(crate) fn give_up_catch_up(&self, catch_up: &CatchUp, lag: &Lag, cursor: u64) -> u64 {
        let state = self.log_state.lock();
        lag.dropped(cursor);
        catch_up.rejoin_at(state.next_seq);
        state.next_seq.saturating_sub(cursor)
    }

    /// Refill the replay ring from a recovered durable log, and start the
    /// sequence at `next_seq`.
    ///
    /// A durable stream that recovered records from disk must not restart its
    /// cursor numbering at zero, or a subscriber resuming from a pre-restart
    /// cursor would silently receive the wrong records.
    ///
    ///
    /// Without this, a restart leaves the ring empty while `next_seq` jumps to
    /// the durable tail, so every cursor a client held from before the restart
    /// looks older than the oldest entry and `subscribe_with_cursor` answers
    /// `CursorTooOld` — even though the records are sitting on disk. Hydrating
    /// restores the same replay window the stream had before it stopped.
    ///
    /// `records` is already bounded by the caller to the ring's capacity; the
    /// ring is a fixed-size cache of the tail, not a second copy of the log.
    ///
    /// For durable streams a record's cursor sequence *is* its disk offset:
    /// both start at zero and advance by one per record, and this is what keeps
    /// them in step across a restart. The entries are therefore seeded with
    /// their on-disk offsets rather than renumbered.
    pub(crate) fn hydrate(&self, records: Vec<LogRecord>, next_seq: u64, capacity: usize) {
        let mut state = self.log_state.lock();
        // Only ever seeds a fresh stream. A re-registration of a live stream
        // must not disturb a ring that is already serving cursors.
        if !state.log.is_empty() {
            return;
        }
        // The ring holds what readers see, so a commit record goes in as its
        // event.
        for record in records {
            if record.offset >= next_seq {
                continue;
            }
            let record = crate::commit::client_record(record);
            if !state
                .log
                .admit(record.payload.len() + record.headers.as_deref().map_or(0, Bytes::len))
            {
                continue;
            }
            state.log.push_back(LogEntry {
                seq: record.offset,
                payload: record.payload,
                publisher: record.publisher,
                headers: record.headers,
                timestamp_micros: Some(record.timestamp_micros),
            });
        }
        state.log.trim(capacity);
        state.next_seq = next_seq;
        state.state_view = None;
        state.next_seq = next_seq;
        // The commit order is keyed on disk offsets, so it has to restart from
        // the recovered tail too, or the first publish after a restart would
        // wait for an offset that has already been written.
        self.commit_sequencer.reset(next_seq);
    }

    /// Move the stream's idea of its tail up to `next_seq`.
    ///
    /// For records that reached the log without passing through this state —
    /// replication writes the shard's log directly, so a follower's `next_seq`
    /// and commit order stay at zero while its disk fills.
    ///
    /// **The commit order has to move with it.** It is keyed on disk offsets, so
    /// a publish after those writes reserves a turn past them and then waits for
    /// turns that were never taken: the first write a promoted broker accepts
    /// would hang forever. Same reasoning as recovery after a restart, which is
    /// why `hydrate` does this too.
    ///
    /// The ring is emptied rather than refilled. Refilling it from disk on
    /// every replicated batch would read the whole window each time, and a
    /// reader is served from the log when the ring has nothing — see
    /// `Broker::subscribe_from`. Kept, it would end below the records just
    /// written, and a reader from before them would get the ring and then the
    /// live edge, skipping everything in between.
    ///
    /// Subscribers still registered were offered none of those records, so
    /// they are ended here as for a move to `to()`, told to resume where the
    /// sequence stood. Ended later, they would be told to resume past them.
    pub(crate) fn advance_to(&self, next_seq: u64, to: impl FnOnce() -> ShardHandoff) {
        let mut state = self.log_state.lock();
        // The commit order can stand past the ring: dropping a hold releases
        // turns for records that stay on disk but never reach the ring. A
        // batch shipped again answers with its own end, below those records,
        // and moving the order back to it would leave a turn nobody takes.
        if next_seq <= state.next_seq.max(self.commit_sequencer.next_offset()) {
            return;
        }
        self.end_passed_over(&state, to);
        state.log.clear();
        state.next_seq = next_seq;
        self.ring_moved.notify_waiters();
        state.generation_start_run = None;
        state.state_view = None;
        // Writes arriving as a follower: whatever this broker held as a
        // leader was not committed under it.
        self.held.discard();
        // Under the ring lock, so a publish that checks its turn under the
        // same lock either lands before the clear or sees it superseded.
        self.commit_sequencer.reset(next_seq);
    }

    /// Forget everything and continue from `next_seq`, wherever that is.
    ///
    /// For a follower whose log was just rebuilt: the ring and the sequence
    /// described records that are gone, and `advance_to` only ever moves
    /// forward.
    ///
    /// A rebuild that keeps the committed records can move the sequence up,
    /// past a batch held here that the mark already covers. Subscribers still
    /// registered were never offered it, so they are ended first, as in
    /// `advance_to`. A downward reset leaves them registered: ending them at
    /// the old sequence would skip the records the new log is about to hold.
    pub(crate) fn reset_to(&self, next_seq: u64, to: impl FnOnce() -> ShardHandoff) {
        let mut state = self.log_state.lock();
        if next_seq > state.next_seq {
            self.end_passed_over(&state, to);
        }
        state.log.clear();
        state.next_seq = next_seq;
        state.generation_start_run = None;
        state.state_view = None;
        state.resets += 1;
        self.held.discard();
        self.commits.reset();
        // Under the ring lock, as in `advance_to`.
        self.commit_sequencer.reset(next_seq);
    }

    /// Append to the replay ring, optionally pinning the sequence numbers.
    ///
    /// `first_seq` is `Some` for durable streams, carrying the offsets the log
    /// already assigned. That pinning is what keeps a cursor's sequence number
    /// and a record's disk offset the same value.
    ///
    /// Deriving the sequence from an independent counter instead let the two
    /// drift the moment a publish did not reach the ring — a cancelled publish
    /// consumes a disk offset, so the next record would take the *next* offset
    /// on disk but the *cancelled* record's sequence in memory. The same record
    /// then answered to one cursor before a restart and a different one after,
    /// because hydration rebuilds sequences from disk offsets. Pinning removes
    /// the possibility rather than relying on every path to keep two counters
    /// in step.
    ///
    /// Returns the subscriber list that must receive this batch, how many
    /// record-less offsets precede it, and where its first record sits in the
    /// ring. The append and the capture happen under one lock on purpose. A subscriber joining is only
    /// well defined relative to a point in the log: it takes everything before
    /// that point as backlog and everything after it live. If a publish could
    /// append *after* a joining subscriber captured its backlog and then fan
    /// out to a list captured *before* that subscriber registered, the record
    /// would be in neither — silently dropped from a replay the caller believes
    /// is contiguous. Pairing the append with the fanout list, and pairing
    /// registration with the backlog snapshot (see
    /// [`StreamState::register_with_backlog`]), removes the window.
    ///
    /// `turn` is the batch's commit turn, when it has one. `None` comes back,
    /// and nothing is appended, if a reset superseded it: resets bump the
    /// sequencer under this same lock, so the check cannot race one.
    ///
    /// `released_from` is where a batch released from the hold starts,
    /// counting the record-less offsets just below it. On an engine's log
    /// that this broker no longer leads, a batch starting above the
    /// sequence is not appended, and `None` comes back.
    ///
    /// `commit` is a commit's state updates. They go to the state view under
    /// the same lock as the event goes to the ring, so no reader sees one
    /// without the other.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn append_batch_at(
        &self,
        payloads: &[Bytes],
        first_seq: Option<u64>,
        released_from: Option<u64>,
        turn: Option<&CommitTurn<'_>>,
        log_capacity: usize,
        commit: Option<&[StateOp]>,
        publisher: Option<&Bytes>,
        timestamp_micros: Option<u64>,
        headers: Option<&[Option<Bytes>]>,
    ) -> Option<(Arc<Vec<SubscriberEntry>>, u64, u64)> {
        if payloads.is_empty() {
            // An empty batch delivers nothing, so where it would sit is moot.
            return Some((self.subscribers_snapshot.load_full(), 0, 0));
        }

        // Hot path: one lock per publish batch (instead of per payload).
        #[cfg(feature = "perf_debug")]
        let lock_wait_start = std::time::Instant::now();
        let mut state = self.log_state.lock();
        #[cfg(feature = "perf_debug")]
        {
            let wait_ns = lock_wait_start.elapsed().as_nanos() as u64;
            metrics::histogram!("felix_perf_log_lock_wait_ns").record(wait_ns as f64);
        }
        #[cfg(debug_assertions)]
        {
            // Debug-only invariant check kept outside the append loop.
            if let Some(last) = state.log.back() {
                debug_assert!(last.seq < state.next_seq);
            }
        }
        if turn.is_some_and(|turn| !turn.is_current()) {
            return None;
        }
        // On an engine's log a batch can come twice: released from a deposed
        // term's hold, and read from the log by the pass that followed.
        if self.engine_log
            && let Some(first) = first_seq
            && first + payloads.len() as u64 <= state.next_seq
        {
            return None;
        }
        // A failed batch on a broker that no longer leads keeps the sequence
        // below offsets that may hold committed records. A batch released
        // behind it would carry the sequence past them, so it is left to the
        // pass over the log. Decided under the log lock, which ending the
        // deposed term's readers takes too: a reader that joins after they
        // are ended is either above this batch or gets it, and what lies
        // below it, from the pass.
        if self.engine_log
            && released_from.is_some_and(|from| from > state.next_seq)
            && !self.leads_engine_log.load(Ordering::Acquire)
        {
            return None;
        }

        // Merge `generation_start_run` (`[at - run, at)`) with the batch's own
        // skipped prefix (`[released_from, first)`) when they adjoin or
        // overlap, without double-counting. A leader change can record one
        // start entry in `generation_start_run` and the next in the engine's
        // `skipped_before` (#2869).
        let own_skipped = first_seq
            .zip(released_from)
            .map_or(0, |(first, from)| first.saturating_sub(from));
        let skipped_before = match (first_seq, state.generation_start_run) {
            (Some(first), Some((at, run)))
                if released_from.unwrap_or(first) <= at && at <= first =>
            {
                let start_of_run = at.saturating_sub(run);
                let start_of_own = released_from.unwrap_or(first);
                first.saturating_sub(start_of_run.min(start_of_own))
            }
            _ => own_skipped,
        };
        let start = first_seq.unwrap_or(state.next_seq);
        if matches!(state.generation_start_run, Some((at, _)) if start >= at) {
            state.generation_start_run = None;
        }
        let mut seq = start;
        let bytes = payloads.iter().map(Bytes::len).sum::<usize>()
            + headers.map_or(0, |headers| {
                headers.iter().flatten().map(Bytes::len).sum::<usize>()
            });
        if state.log.admit(bytes) {
            for (index, payload) in payloads.iter().enumerate() {
                state.log.push_back(LogEntry {
                    seq,
                    payload: payload.clone(),
                    publisher: publisher.cloned(),
                    headers: headers
                        .and_then(|headers| headers[index].clone())
                        .map(Box::new),
                    timestamp_micros,
                });
                seq = seq.checked_add(1).expect("log sequence overflow");
            }
        } else {
            seq = seq
                .checked_add(payloads.len() as u64)
                .expect("log sequence overflow");
        }
        // A pinned batch may start beyond `next_seq` when an earlier publish
        // consumed offsets without reaching the ring; the tail is what the next
        // cursor must point at either way.
        state.forget_view_across(start, skipped_before);
        state.next_seq = state.next_seq.max(seq);
        if let (Some(ops), Some(first), Some(view)) = (commit, first_seq, state.state_view.as_mut())
        {
            view.apply(first, ops);
        }

        // Trim once after append to keep the newest `log_capacity` entries.
        state.log.trim(log_capacity);
        self.ring_moved.notify_waiters();

        // Captured while the log lock is still held, so any subscriber that
        // registers after this point takes these records as backlog instead.
        Some((self.subscribers_snapshot.load_full(), skipped_before, start))
    }

    /// The trim record at `offset` reached the ring in its turn: drop every
    /// entry below its floor, and move past the offsets it took as past a
    /// generation-start record, so the next publish reports them as skipped
    /// rather than as a drop. `false`, and nothing changed, if a reset
    /// superseded `turn`.
    ///
    /// Under the ring lock, so a subscriber registering after this takes no
    /// entry below the floor, and the trim is answered only after it.
    pub(crate) fn apply_trim(
        &self,
        offset: u64,
        trim: TrimRecord,
        turn: Option<&CommitTurn<'_>>,
    ) -> bool {
        let mut state = self.log_state.lock();
        if turn.is_some_and(|turn| !turn.is_current()) {
            return false;
        }
        state.log.drop_below(trim.floor);
        // A released trim behind a gap on a broker that no longer leads
        // leaves the sequence to the pass over the log, as a blank does.
        if turn.is_none()
            && self.engine_log
            && offset > state.next_seq
            && !self.leads_engine_log.load(Ordering::Acquire)
        {
            return true;
        }
        state.pass_blank(offset, trim.taken);
        self.ring_moved.notify_waiters();
        true
    }

    /// A conditional publish of `count` records stored as blanks from
    /// `offset` reached the ring in its turn. The ring stays; the next
    /// publish reports the offsets as skipped rather than as a drop.
    pub(crate) fn pass_blank(&self, offset: u64, count: u64) {
        let mut state = self.log_state.lock();
        // As for a released batch: behind a gap on a broker that no longer
        // leads, the pass over the log moves the sequence.
        if self.engine_log
            && offset > state.next_seq
            && !self.leads_engine_log.load(Ordering::Acquire)
        {
            return;
        }
        state.pass_blank(offset, count);
        self.ring_moved.notify_waiters();
    }

    /// Move `next_seq` up to `tail`, the log's end, for a broker about to
    /// lead the shard.
    /// The `run` offsets just below `tail` are generation-start or trim
    /// records.
    ///
    /// A hold dropped when the shard was given up leaves its records on disk
    /// past `next_seq`, and the new generation commits them. Left there, the
    /// state view would answer without them, and a rebuild would stop at
    /// `next_seq` too. Moved here, the view is dropped and a read rebuilds
    /// it to `tail`, which waits until the read bound covers `tail`.
    ///
    /// Skipped while batches are held: they are released in order and pin
    /// their own offsets. Only before the leader serves. Subscribers still
    /// registered are ended as for a move to `to()`, as in `advance_to`.
    pub(crate) fn lead_from(&self, tail: u64, run: u64, to: impl FnOnce() -> ShardHandoff) {
        let mut state = self.log_state.lock();
        if state.next_seq >= tail || self.held.is_busy() {
            return;
        }
        // Readers still registered were never offered the records it passes.
        // On an engine's log they were delivered up to `next_seq` from the
        // log, so a pass over offsets that hold no record skips nothing.
        if !self.engine_log || tail - state.next_seq > run {
            self.end_passed_over(&state, to);
        }
        state.forget_view_across(tail, run);
        // The ring would end below records a reader from it then never gets.
        state.log.clear();
        state.next_seq = tail;
        self.ring_moved.notify_waiters();
        state.generation_start_run = (run > 0).then_some((tail, run));
        state.jumped = false;
        if self.commit_sequencer.next_offset() < tail {
            self.commit_sequencer.reset(tail);
        }
    }

    /// The `run` offsets just below `next_offset` hold generation-start
    /// records; a publish at `next_offset` reports them as skipped. For a
    /// recovered log whose tail is one.
    pub(crate) fn set_generation_start_run(&self, next_offset: u64, run: u64) {
        let mut state = self.log_state.lock();
        state.generation_start_run = (run > 0).then_some((next_offset, run));
    }

    /// `key`'s entry in the state view and the view's version. `Err` holds
    /// the offset a rebuild must read to when the view is not built.
    pub(crate) fn read_state(
        &self,
        key: &str,
    ) -> std::result::Result<(Option<StateEntry>, Option<u64>), u64> {
        let state = self.log_state.lock();
        match &state.state_view {
            Some(view) => Ok((view.get(key).cloned(), view.version())),
            None => Err(state.next_seq),
        }
    }

    /// Install a view rebuilt from the log below `end`, if nothing reached
    /// the ring since. Otherwise the view has missed a commit and the caller
    /// rebuilds again.
    pub(crate) fn install_state_view(&self, view: StateView, end: u64) -> bool {
        let mut state = self.log_state.lock();
        if state.state_view.is_some() {
            return true;
        }
        if state.next_seq != end {
            return false;
        }
        state.state_view = Some(view);
        true
    }

    /// Append with sequence numbers drawn from the ring's own counter.
    ///
    /// Only ephemeral streams use this; a durable stream pins its sequences to
    /// disk offsets via [`StreamState::append_batch_at`]. Kept for tests, which
    /// exercise the ring without a log behind it.
    #[cfg(test)]
    pub(crate) fn append_batch(&self, payloads: &[Bytes], log_capacity: usize) {
        self.append_batch_at(
            payloads,
            None,
            None,
            None,
            log_capacity,
            None,
            None,
            None,
            None,
        );
    }

    pub(crate) fn register_subscriber(&self) -> (u64, SubscriptionReceiver) {
        self.register_subscriber_sized(None)
    }

    /// Register a subscriber whose queue holds `capacity` envelopes, or the
    /// stream's default for `None`. The overflow policy is always the stream's.
    pub(crate) fn register_subscriber_sized(
        &self,
        capacity: Option<usize>,
    ) -> (u64, SubscriptionReceiver) {
        let capacity = capacity.unwrap_or(self.subscriber_queue_capacity).max(1);
        let mut state = self.subscribers.lock();
        let (tx, rx) = mpsc::channel(capacity);
        let id = state.next_id;
        state.next_id += 1;
        let lag = Arc::default();
        let stats = Arc::default();
        // A subscribe that resolved this state before the stream was deleted
        // gets a feed that is already over, rather than one nothing will end.
        if matches!(state.ended.get(), Some(FeedEnd::Deleted)) {
            return (
                id,
                SubscriptionReceiver::new(rx, Arc::clone(&state.ended), lag, stats),
            );
        }
        state.senders.insert(
            id,
            RegisteredSubscriber {
                sender: tx,
                bytes: self.subscriber_queue_bytes.for_subscriber(),
                lag: Arc::clone(&lag),
                stats: Arc::clone(&stats),
                catch_up: Arc::default(),
            },
        );
        self.rebuild_subscriber_snapshot(&state);
        (
            id,
            SubscriptionReceiver::new(rx, Arc::clone(&state.ended), lag, stats),
        )
    }

    /// Register a subscriber and capture its backlog atomically.
    ///
    /// Returns `(oldest, backlog, subscriber_id, receiver)`. Holding the log
    /// lock across both halves is what makes the handoff lossless: a publish
    /// either completes before this and appears in the backlog, or happens
    /// after and is fanned out to a list that already contains this
    /// subscriber. It cannot fall between.
    pub(crate) fn register_with_backlog(
        &self,
        from_seq: u64,
    ) -> std::result::Result<(Vec<Bytes>, u64, SubscriptionReceiver), u64> {
        let state = self.log_state.lock();
        let oldest = state
            .log
            .front()
            .map(|entry| entry.seq)
            .unwrap_or(state.next_seq);
        // Checked before registering, so a rejected subscribe leaves no slot
        // behind for the publish path to discover and reap.
        if from_seq < oldest {
            return Err(oldest);
        }
        let backlog = state
            .log
            .iter()
            .filter(|entry| entry.seq >= from_seq)
            .map(|entry| entry.payload.clone())
            .collect();

        let (subscriber_id, receiver) = self.register_subscriber();
        drop(state);
        Ok((backlog, subscriber_id, receiver))
    }

    /// Register a subscriber starting as far back as the replay ring allows,
    /// reporting where that turned out to be.
    ///
    /// This is [`Self::register_with_backlog`] without the rejection. It cannot
    /// fail on a too-old cursor: it clamps to the oldest entry the ring still
    /// holds and returns that offset, so the caller learns exactly which range
    /// it must serve from disk to close the gap.
    ///
    /// The clamp has to happen *here*, under the one lock acquisition that also
    /// takes the backlog and registers the subscriber. Discovering `oldest` from
    /// a failed call and registering again would leave a window in which the
    /// ring evicts further, and the second registration would start later than
    /// the offset the caller was told to read up to -- which is precisely the
    /// gap this whole path exists to prevent.
    ///
    /// Returns `(backlog, backlog_start, subscriber_id, receiver)`, where
    /// `backlog_start` is the offset of the first backlog entry. Everything from
    /// `backlog_start` onward is either in `backlog` or will arrive on
    /// `receiver`; nothing can fall between them.
    pub(crate) fn register_clamped(
        &self,
        from_seq: u64,
        queue_capacity: Option<usize>,
    ) -> (Vec<RingRecord>, u64, u64, SubscriptionReceiver) {
        let state = self.log_state.lock();
        let oldest = state
            .log
            .front()
            .map(|entry| entry.seq)
            .unwrap_or(state.next_seq);
        let start = from_seq.max(oldest);
        // Each payload keeps its sequence number. The ring is *not* guaranteed
        // contiguous: a publish that consumed disk offsets and was cancelled
        // before reaching the ring leaves a hole. Returning bare payloads made
        // the caller assume `start, start+1, start+2, ...`, which both mislabels
        // every offset after a hole and hides the missing record entirely.
        let backlog: Vec<RingRecord> = state
            .log
            .iter()
            .filter(|entry| entry.seq >= start)
            .map(|entry| RingRecord {
                offset: entry.seq,
                payload: entry.payload.clone(),
                publisher: entry.publisher.clone(),
                headers: entry.headers.as_deref().cloned(),
                timestamp_micros: entry.timestamp_micros,
            })
            .collect();
        // Where the backlog *actually* begins, which is not `start` when the
        // first surviving entry sits above it.
        let backlog_start = match backlog.first() {
            Some(record) => record.offset,
            // An empty ring means the live edge is `next_seq`, and that is where
            // the backlog would have started had there been one.
            None => state.next_seq.max(start),
        };

        let (subscriber_id, receiver) = self.register_subscriber_sized(queue_capacity);
        drop(state);
        (backlog, backlog_start, subscriber_id, receiver)
    }

    pub(crate) fn remove_subscriber(&self, id: u64) {
        let mut state = self.subscribers.lock();
        if state.senders.remove(&id).is_some() {
            self.rebuild_subscriber_snapshot(&state);
        }
    }

    pub(crate) fn remove_subscribers(&self, subscriber_ids: &[u64]) {
        let mut state = self.subscribers.lock();
        let mut removed = false;
        for subscriber_id in subscriber_ids {
            removed |= state.senders.remove(subscriber_id).is_some();
        }
        if removed {
            self.rebuild_subscriber_snapshot(&state);
        }
    }

    /// Drop every subscriber's sender, so each receiver drains what is queued
    /// and then sees its channel close. Returns how many there were.
    ///
    /// The fanout snapshot holds clones of the senders, so it is emptied too;
    /// otherwise the channels would stay open until the next publish.
    ///
    /// With `Ending::Moved`, each receiver also learns the shard moved and
    /// where to resume. `resume_from` is read under the log lock, the lock
    /// `append_batch_at` captures its fanout list under, so every batch below
    /// it was offered to these subscribers and none at or above it will be.
    /// That holds per subscriber whatever its queue dropped, which is why it
    /// is the stream's position and not what the subscriber received.
    ///
    /// With `Ending::Deposed`, each receiver learns the shard moved and to
    /// resume after the last record it saw.
    ///
    /// With `Ending::Deleted`, each receiver learns the stream is gone, and so
    /// does any subscriber that registers on this state afterwards.
    pub(crate) fn end_subscribers(&self, ending: Option<Ending>) -> usize {
        let log = self.log_state.lock();
        self.end_locked(&log, ending)
    }

    /// End the subscribers still registered as for a move to `to()`, at the
    /// sequence as it stands, before it moves past records they were never
    /// offered. Under the log lock.
    fn end_passed_over(&self, log: &LogState, to: impl FnOnce() -> ShardHandoff) {
        if self.subscribers.lock().senders.is_empty() {
            return;
        }
        let ended = self.end_locked(log, Some(Ending::Moved(to())));
        tracing::info!(
            stream = self.held.shard().map(|(stream, _)| stream),
            shard = self.held.shard().map(|(_, shard)| shard),
            ended,
            resume_from = log.next_seq,
            "ended readers of a shard whose log another leader rewrote",
        );
    }

    /// [`Self::end_subscribers`] with the log lock already held.
    fn end_locked(&self, log: &LogState, ending: Option<Ending>) -> usize {
        let mut state = self.subscribers.lock();
        let ended = state.senders.len();
        match ending {
            Some(Ending::Moved(to)) => {
                // An in-memory stream's sequence is local to this broker.
                let resume_from = self.durable.is_some().then_some(log.next_seq);
                let _ = state
                    .ended
                    .set(FeedEnd::Moved(ShardMoved { resume_from, to }));
                // A subscriber that registers after this, if the shard comes
                // back, must not inherit the old move.
                state.ended = Arc::default();
            }
            Some(Ending::Deposed) => {
                let _ = state.ended.set(FeedEnd::Moved(ShardMoved {
                    resume_from: None,
                    to: ShardHandoff::default(),
                }));
                state.ended = Arc::default();
            }
            Some(Ending::Deleted) => {
                let _ = state.ended.set(FeedEnd::Deleted);
            }
            None => {}
        }
        // A subscriber catching up was not queued everything below
        // `next_seq`, so it resumes where its catch-up stands. A lag
        // outranks a move for its reader.
        for registered in state.senders.values() {
            if registered.catch_up.catching_up() {
                registered.lag.dropped(registered.catch_up.cursor());
            }
        }
        state.senders.clear();
        self.rebuild_subscriber_snapshot(&state);
        // Offset readers registered on `appended` (an MQTT session's) look
        // again now and find the shard no longer served here.
        self.appended.notify_waiters();
        ended
    }

    /// The current fanout list.
    ///
    /// Test-only: the publish path takes the list from
    /// [`StreamState::append_batch_at`] under the log lock, which is what makes
    /// a joining subscriber's handoff lossless.
    #[cfg(test)]
    #[inline]
    pub(crate) fn subscriber_snapshot(&self) -> Arc<Vec<SubscriberEntry>> {
        self.subscribers_snapshot.load_full()
    }

    /// Count one batch of `count` items as queued for one subscriber.
    pub(crate) fn increment_queue_depth(&self, count: usize) {
        self.reserve_queue_depth(count);
        self.settle_queue_depth(0, count, 1);
    }

    /// Count `count` items as queued before they are sent, so a receiver that
    /// takes one at once never finds the depth short. A fanout reserves for
    /// every subscriber in one step rather than touching these shared
    /// counters once per subscriber, then settles with
    /// [`Self::settle_queue_depth`].
    pub(crate) fn reserve_queue_depth(&self, count: usize) {
        self.queued_items.fetch_add(count, Ordering::Relaxed);
        queue_metrics().len.increment(count as f64);
    }

    /// Give back the `unsent` items of a reservation, and count the `sent`
    /// ones, queued as `batches` entries.
    pub(crate) fn settle_queue_depth(&self, unsent: usize, sent: usize, batches: usize) {
        let metrics = queue_metrics();
        if unsent > 0 {
            self.queued_items.fetch_sub(unsent, Ordering::Relaxed);
            metrics.len.decrement(unsent as f64);
        }
        metrics.enqueued.increment(sent as u64);
        metrics.shared_batch_handles.increment(batches as u64);
    }

    fn rebuild_subscriber_snapshot(&self, state: &SubscriberRegistry) {
        let mut snapshot = Vec::with_capacity(state.senders.len());
        for (id, registered) in state.senders.iter() {
            snapshot.push(SubscriberEntry {
                id: *id,
                sender: registered.sender.clone(),
                bytes: registered.bytes.clone(),
                lag: Arc::clone(&registered.lag),
                stats: Arc::clone(&registered.stats),
                catch_up: Arc::clone(&registered.catch_up),
            });
        }
        // The fanout reads this in order and a HashMap does not have one.
        // Delivery order across subscribers is not a guarantee, but an order
        // that reshuffles between publishes makes a fanout timing difference
        // look like a bug in whatever changed last.
        snapshot.sort_unstable_by_key(|entry| entry.id);
        self.subscribers_snapshot.store(Arc::new(snapshot));
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SubscriberEntry {
    pub(crate) id: u64,
    pub(crate) sender: mpsc::Sender<QueuedDelivery>,
    pub(crate) bytes: SubscriberBytes,
    /// Told where this subscriber's queue first dropped a batch.
    pub(crate) lag: Arc<super::subscription::Lag>,
    pub(crate) stats: Arc<super::stats::SubscriberStats>,
    pub(crate) catch_up: Arc<CatchUp>,
}

/// A live subscriber as the registry holds it.
#[derive(Debug)]
pub(crate) struct RegisteredSubscriber {
    pub(crate) sender: mpsc::Sender<QueuedDelivery>,
    pub(crate) bytes: SubscriberBytes,
    pub(crate) lag: Arc<super::subscription::Lag>,
    pub(crate) stats: Arc<super::stats::SubscriberStats>,
    pub(crate) catch_up: Arc<CatchUp>,
}

impl Drop for RegisteredSubscriber {
    /// However it leaves, a subscriber's catch-up stops waiting on a queue
    /// nothing will end while the catch-up holds its sender.
    fn drop(&mut self) {
        self.catch_up.leave();
    }
}

/// What a catch-up found when it looked at the tail.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Rejoin {
    /// The subscriber is back on the pass.
    Joined,
    /// Records below this are still to read.
    Behind(u64),
    /// The sequence was rebuilt since the catch-up started.
    Reset,
}

/// The stream's live subscribers, keyed by an id that is never reused.
///
/// Reuse is the whole point of the counter. Both unregister paths work from an
/// id captured earlier — the publish fanout reaps senders it found closed, and
/// the subscription guard unregisters on drop — and neither can hold a lock
/// across that gap. If an id named a slot, a subscriber that registered in the
/// gap would inherit the slot and be unregistered in place of the one that
/// actually went away: silently unsubscribed, holding a live subscription that
/// never delivers again.
#[derive(Debug, Default)]
pub(crate) struct SubscriberRegistry {
    pub(crate) senders: HashMap<u64, RegisteredSubscriber>,
    next_id: u64,
    /// Shared with every receiver registered since the last move; set when
    /// the shard moves away or the stream is deleted.
    ended: Arc<OnceLock<FeedEnd>>,
}

#[derive(Debug)]
pub(crate) struct LogState {
    // Bounded log; oldest entries are dropped as new ones arrive.
    pub(crate) log: Ring,
    // Next sequence number to assign.
    pub(crate) next_seq: u64,
    /// `(offset, run)`: the `run` offsets just below `offset` hold
    /// generation-start or trim records, so the batch published at `offset`
    /// reports them as skipped rather than letting a subscriber read them as
    /// a drop.
    pub(crate) generation_start_run: Option<(u64, u64)>,
    /// `next_seq` was moved without reading the log, so the generation-start
    /// records just below it were not counted; the next reader counts them
    /// from the log.
    pub(crate) jumped: bool,
    /// The keyed state of every commit below `next_seq`, once built. `None`
    /// until a reader asks, and again whenever the ring is reset.
    pub(crate) state_view: Option<StateView>,
    /// Times [`StreamState::reset_to`] rebuilt the sequence. A catch-up
    /// that started before a reset read a log that is gone.
    pub(crate) resets: u64,
}

impl LogState {
    /// Drop the state view if moving `next_seq` up to `start` passes records
    /// it never applied: ones that reached the log without the ring, such as
    /// a hold dropped when the shard was given up and committed by a later
    /// generation. The `skipped` offsets just below `start` are
    /// generation-start or trim records, which change no state. A read
    /// rebuilds the view from the log.
    fn forget_view_across(&mut self, start: u64, skipped: u64) {
        if start > self.next_seq.saturating_add(skipped) {
            self.state_view = None;
        }
    }

    /// Move past `offset`, which holds no record a reader is given, as past
    /// a generation-start record.
    fn pass_blank(&mut self, offset: u64, count: u64) {
        let next = offset + count;
        self.generation_start_run = match self.generation_start_run {
            Some((at, run)) if at == offset => Some((next, run + count)),
            _ => Some((next, count)),
        };
        self.next_seq = self.next_seq.max(next);
    }
}

/// A point a test can hold a task at.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct Stall(tokio::sync::watch::Sender<bool>);

#[cfg(test)]
impl Default for Stall {
    fn default() -> Self {
        Self(tokio::sync::watch::Sender::new(false))
    }
}

#[cfg(test)]
impl Stall {
    pub(crate) fn set(&self, stalled: bool) {
        self.0.send_replace(stalled);
    }

    /// Whether a task is held here now.
    pub(crate) fn holds(&self) -> bool {
        *self.0.borrow() && self.0.receiver_count() > 0
    }

    pub(crate) async fn wait(&self) {
        let _ = self.0.subscribe().wait_for(|stalled| !stalled).await;
    }
}

#[cfg(test)]
mod tests;
