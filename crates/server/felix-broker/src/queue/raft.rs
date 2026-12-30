//! Consumer groups on a stream shard's Raft or memory group.
//!
//! A group's writes are entries in the shard's own log ([`GroupEntry`]), and
//! its state is the [`ShardGroups`] table every member folds from them. The
//! leader keeps what is in flight in a [`GroupTracker`], bound to the term
//! and the group incarnation it was hydrated for.
//!
//! The rules are those `docs/formal/FelixRaftGroups.tla` checks:
//!
//! - A write is answered only once its entry has applied.
//! - When the fold drops an entry a tracker decided, it forgets that tracker
//!   (in the apply path). The proposer sees its token gone after the wait,
//!   answers the claim lapsed, and the next poll hydrates afresh.
//! - A new group's creation is committed at its first hand-out, so a delete
//!   of another group never voids a group still closing its first run.
//! - A dead letter is written before the advance over it.
//! - Hydrate and every operation first wait for the shard's last proposed
//!   group entry, which a timed-out write leaves unanswered. An ack or a
//!   poll on a current tracker does not: its own entries follow that one in
//!   the log. While its term is still served it skips the read index as
//!   well, since its entries are bound to that term and answered only once
//!   applied; a poll still waits for this member to apply what it
//!   acknowledged. One that writes nothing takes the read index, and waits
//!   for this leader's own entries in flight, before it answers.
//! - A record that is not data is settled in the tracker alone. No entry is
//!   proposed for it; the next advance over a data record covers it.
//! - A claim is held as the group's setting says (`docs/group-claims-design.md`).
//!   A group created with a setting other than the default gets a
//!   `Configure` in the proposal that creates it, so the setting is the
//!   table's from the first hand-out on every member.
//!   Under `leader`, the default, it is this tracker's memory: a poll writes
//!   only the counts of the records it delivers again, and an extension
//!   writes nothing. Under `durable`, a poll answers only once a claim entry
//!   for what it hands out has applied, and an extension likewise, so a new
//!   leader holds every claim a consumer was told about, for its full
//!   visibility from when it rebuilds the tracker.
//! - A tracker holding leader-held claims is never dropped while its term
//!   lasts: a refused proposal keeps it and undoes only what the failed
//!   operation did, and a seek or delete answered unsettled keeps it until
//!   the apply path forgets it.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use felix_common::random::HashMap;
use felix_storage::log::ReadPage;
use parking_lot::RwLock;
use tokio::sync::{Mutex, OwnedMutexGuard};

use super::entry::{
    ClaimHolder, Claims, ClaimsSetting, CreatedBy, CreationToken, GroupEntry, GroupOp,
};
use super::group::{Claimed, DEFAULT_MAX_IN_FLIGHT, GroupKey, GroupSnapshot, MAX_POLL_BYTES, Seek};
use super::table::ShardGroups;
use super::tracker::{GroupConsumer, GroupTracker};
use crate::error::{BrokerError, Result};

/// What a Raft stream shard offers its consumer groups. The broker service
/// implements it over the shard's Raft group; every call is about the shard
/// `key` names (its `group` is not read).
pub trait GroupConsensus: Send + Sync {
    /// Wait, until `deadline`, for this member to lead the shard and to have
    /// applied every entry committed when the call began (a read index).
    fn fresh(
        &self,
        key: &GroupKey,
        deadline: Instant,
    ) -> impl Future<Output = Result<FreshGroups>> + Send;

    /// The term this member serves the shard in and its folded groups as
    /// applied so far, with no read-index round: nothing says another
    /// leader has not been elected since. `None` when it serves none.
    fn leading(&self, key: &GroupKey) -> Option<FreshGroups>;

    /// This member's folded groups of the shard, whether it leads or not.
    /// `None` when it holds no member of the shard.
    fn folded(&self, key: &GroupKey) -> Option<Arc<RwLock<ShardGroups>>>;

    /// Wait, until `deadline`, for this member to have applied every write
    /// of the shard it committed or answered in `term` before the call, with
    /// no read-index round. Refused unless it still serves `term`. Unlike
    /// [`Self::fresh`] this says nothing about another leader.
    fn caught_up(
        &self,
        key: &GroupKey,
        term: u64,
        deadline: Instant,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Append `entries` to the shard's log, in order at consecutive
    /// indexes, all or none, without waiting for them to commit. Refused
    /// unless this member still leads the shard in `term`: the entries were
    /// decided from state read in that term. The answer is the last one's
    /// place; `entries` is never empty.
    ///
    /// Any error means nothing was appended in `term`. An implementation that
    /// cannot tell must stop leading `term` before it returns the error, so
    /// whatever it did append is settled by the next term's read index, and
    /// answer [`BrokerError::WriteUnsettled`]: the entry may still commit
    /// under the next leader, so the client must not be told to retry.
    fn propose(
        &self,
        key: &GroupKey,
        term: u64,
        entries: &[GroupEntry],
    ) -> impl Future<Output = Result<Proposed>> + Send;

    /// Wait, until `deadline`, for `proposed` to commit and apply. An error
    /// leaves its outcome unknown.
    fn applied(
        &self,
        key: &GroupKey,
        proposed: Proposed,
        deadline: Instant,
    ) -> impl Future<Output = Result<()>> + Send;
}

/// What [`GroupConsensus::fresh`] or [`GroupConsensus::leading`] found.
#[derive(Debug, Clone)]
pub struct FreshGroups {
    /// The term this member leads the shard in.
    pub term: u64,
    /// The shard's folded groups: from `fresh`, as of at least the read
    /// index.
    pub groups: Arc<RwLock<ShardGroups>>,
}

/// A proposed group entry's Raft log id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Proposed {
    /// The term the entry was appended in.
    pub term: u64,
    /// The entry's index in the shard's log.
    pub index: u64,
    /// The offset after the entry, as the log counted it: the wait for its
    /// apply is woken at this offset, which need not be one past `index`.
    pub end: u64,
}

/// The consumer groups of this broker's Raft stream shards.
pub struct RaftGroups<C> {
    consensus: C,
    visibility: Duration,
    max_attempts: u32,
    max_in_flight: usize,
    slots: parking_lot::Mutex<Slots>,
    /// Per shard, the last group entry proposed from here.
    last_proposed: parking_lot::Mutex<HashMap<ShardId, Proposed>>,
    /// Per shard, how many planned hand-overs fence it.
    fences: Arc<parking_lot::Mutex<HashMap<ShardId, usize>>>,
    /// Bumped whenever a fence goes up, so an operation waiting before it
    /// hands anything out can give way to the drain.
    fence_raised: tokio::sync::watch::Sender<()>,
}

/// A shard fenced for a planned transfer by [`RaftGroups::hand_over`]. The
/// fence comes down when this is dropped.
#[must_use = "dropping it lifts the fence"]
pub struct Fenced {
    fences: Arc<parking_lot::Mutex<HashMap<ShardId, usize>>>,
    shard: ShardId,
}

impl Drop for Fenced {
    fn drop(&mut self) {
        let mut fences = self.fences.lock();
        if let Some(count) = fences.get_mut(&self.shard) {
            *count -= 1;
            if *count == 0 {
                fences.remove(&self.shard);
            }
        }
    }
}

type ShardId = (String, String, String, u32);

/// Every group's slot, and per shard the newest term an operation saw.
#[derive(Default)]
struct Slots {
    slots: HashMap<GroupKey, Slot>,
    terms: HashMap<ShardId, u64>,
    last_sweep: Option<Instant>,
}

struct Slot {
    cell: Arc<Mutex<Option<Tracked>>>,
    /// Acks waiting for the slot, written as one proposal by whichever of
    /// them takes it first.
    acks: Arc<AckQueue>,
    last_used: Instant,
}

type AckQueue = parking_lot::Mutex<Vec<QueuedAck>>;

/// An ack waiting for the slot, and where its answer goes.
struct QueuedAck {
    id: u64,
    offset: u64,
    attempts: Option<u32>,
    now: Instant,
    verdict: tokio::sync::oneshot::Sender<AckVerdict>,
}

/// What the ack that took the slot decided for a queued one.
enum AckVerdict {
    /// Written in this proposal: wait for it to apply.
    Written(Pending),
    /// Not decided here. Ask again, so its own answer or error is its own.
    Again,
    /// The proposal that held it failed and may still commit.
    Unsettled,
}

/// A queued ack leaves the queue when its future is dropped, unless a
/// holder of the slot took it first.
struct Waiting<'a> {
    queue: &'a AckQueue,
    id: u64,
}

impl Waiting<'_> {
    /// Take the ack back out. False when a holder already took it.
    fn withdraw(&self) -> bool {
        let mut queue = self.queue.lock();
        let before = queue.len();
        queue.retain(|queued| queued.id != self.id);
        queue.len() < before
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.withdraw();
    }
}

fn ack_unsettled(offset: u64) -> BrokerError {
    BrokerError::WriteUnsettled {
        timed_out: false,
        detail: format!("the ack of offset {offset} was taken into a write that failed"),
    }
}

/// A group's tracker and the incarnation it serves.
#[derive(Debug)]
struct Tracked {
    tracker: GroupTracker,
    cre: CreationToken,
    term: u64,
    /// The table holds the group under `cre`.
    created: bool,
    groups: Arc<RwLock<ShardGroups>>,
}

/// Bytes one raw log read asks for. A run of group or generation records is
/// settled a page at a time rather than one read per offset.
const PAGE_BYTES: usize = 64 * 1024;

/// How long a group goes untouched before its tracker may be dropped. A
/// dropped tracker is rebuilt from the table on next use, redelivering what
/// it had in flight, as a new leader would.
const TRACKER_IDLE: Duration = Duration::from_secs(10 * 60);

/// How often an operation also sweeps for idle trackers.
const SWEEP_EVERY: Duration = Duration::from_secs(60);

/// How a group's claims are held until a `Configure` says otherwise. The
/// service asks for `durable` at creation for a client that did not offer
/// `FEATURE_LEADER_CLAIMS`.
pub(crate) const DEFAULT_CLAIMS: ClaimsSetting = ClaimsSetting::Leader;

impl<C: GroupConsensus> RaftGroups<C> {
    pub fn new(consensus: C, visibility: Duration, max_attempts: u32) -> Self {
        Self {
            consensus,
            visibility,
            max_attempts,
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            slots: parking_lot::Mutex::default(),
            last_proposed: parking_lot::Mutex::default(),
            fences: Arc::default(),
            fence_raised: tokio::sync::watch::Sender::new(()),
        }
    }

    /// Bound how many records one group may have handed out and unsettled
    /// on a shard. A poll past it answers empty until acknowledgements or
    /// lapsed claims free room.
    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = max_in_flight.max(1);
        self
    }

    #[cfg(test)]
    pub(crate) fn consensus(&self) -> &C {
        &self.consensus
    }

    /// Take up to `max` records for the group, claimed until `visibility`
    /// lapses, or the configured visibility when `None`. Gives up waiting for the
    /// shard at `deadline`.
    ///
    /// Reads are by offset rather than as a range: the offsets a group is
    /// owed are not contiguous once anything has been redelivered. The first
    /// record is returned whatever its size, so a record larger than the
    /// poll's byte budget is delivered alone rather than owed for ever.
    ///
    /// `committed` gives one past the last committed record. It is asked
    /// only after the read index, or on a current tracker once this member
    /// has applied what it acknowledged, so the poll hands out every record
    /// acknowledged before it began, and still nothing above the commit.
    ///
    /// `new_claims` is the setting a group this poll creates is given, when
    /// the table holds none for it. A group that exists keeps its own.
    #[allow(clippy::too_many_arguments)]
    pub async fn poll_below(
        &self,
        key: &GroupKey,
        log: &crate::durable::StreamLog,
        committed: impl Fn() -> Result<u64> + Sync,
        max: usize,
        now: Instant,
        consumer: Option<&GroupConsumer>,
        visibility: Option<Duration>,
        new_claims: ClaimsSetting,
        deadline: Instant,
    ) -> Result<Vec<Claimed>> {
        let poll = |wait| {
            self.poll_once(
                key, log, &committed, max, now, consumer, visibility, new_claims, deadline, wait,
            )
        };
        let polled = match poll(self.initial_poll_wait(key)).await {
            // Only an applied entry bound to the term proves it. A poll that
            // wrote none, whatever it returned, needs the read index.
            Ok((_, read, wrote)) if needs_read_index(read, wrote) => poll(Await::All).await,
            polled => polled,
        };
        match polled {
            // A delete of another group voided this one's hydrate before its
            // creation committed. Nothing went out; a fresh hydrate is after
            // that delete.
            Err(BrokerError::GroupClaimLapsed { .. }) => poll(Await::All).await,
            polled => polled,
        }
        .map(|(claimed, ..)| claimed)
    }

    #[allow(clippy::too_many_arguments)]
    async fn poll_once(
        &self,
        key: &GroupKey,
        log: &crate::durable::StreamLog,
        committed: &(impl Fn() -> Result<u64> + Sync),
        max: usize,
        now: Instant,
        consumer: Option<&GroupConsumer>,
        visibility: Option<Duration>,
        new_claims: ClaimsSetting,
        deadline: Instant,
        wait: Await,
    ) -> Result<(Vec<Claimed>, Read, bool)> {
        // A current tracker skips the read index, as an ack does: the claim
        // entry this poll answers on is bound to the term and answered once
        // applied, so it proves the term. A poll that wrote no entry is taken
        // again with the read index (`poll_below`).
        let (fresh, mut guard, read) = self.current_with(key, wait, deadline).await?;
        // A leader-held claim is tracker memory and writes no entry that
        // proves the term, so a deposed leader could hand records out. Stop
        // before claiming anything and let `poll_below` retake it with the
        // read index; claiming first would strand this pass's records.
        if read == Read::Skipped
            && setting_of(guard.as_ref().expect("current hydrates"), &key.group)
                == ClaimsSetting::Leader
        {
            return Ok((Vec::new(), read, false));
        }
        if read == Read::Skipped {
            // What the read index would cover here: every publish this
            // leader acknowledged before the poll, early acks included.
            let raised = self.fence_raised.subscribe();
            self.unless_fenced(
                key,
                raised,
                self.consensus.caught_up(key, fresh.term, deadline),
            )
            .await?;
        }
        // After the read index `current` ran, not before: a bound taken
        // first misses a publish acknowledged ahead of its commit.
        let committed = committed()?;
        let log_tail = log.tail_offset().await?;
        let tail = log_tail
            .min(committed)
            .min(log.poisoned_read_end().unwrap_or(u64::MAX));
        let visibility = visibility.unwrap_or(self.visibility);
        let max_in_flight = self.max_in_flight;
        let held = guard.as_mut().expect("current hydrates");
        held.tracker.skip_below(log.readable_base());
        // A tracker hydrated for a group the table holds takes over its
        // predecessor's claims. One for an absent group already inherits none.
        held.tracker.inherit_below(log_tail);
        held.tracker.set_max_in_flight(max_in_flight);

        let mut claimed: Vec<Claimed> = Vec::new();
        // Set once an entry of this term has applied.
        let mut wrote = false;
        let mut bytes = 0usize;
        let mut page: Option<(u64, ReadPage)> = None;
        let mut capped = false;
        loop {
            let held = guard.as_mut().expect("current hydrates");
            let claim = held
                .tracker
                .claim_as(tail, max - claimed.len(), now, visibility, consumer);
            capped |= claim.capped;
            for (i, dead) in claim.dead_lettered.iter().enumerate() {
                let written = self.dead_letter_settled(key, &mut guard, dead.offset, deadline);
                if let Err(err) = written.await {
                    if let Some(held) = guard.as_mut() {
                        for dead in &claim.dead_lettered[i..] {
                            held.tracker.owe(dead.offset);
                        }
                        for offset in claim
                            .offsets
                            .iter()
                            .chain(claimed.iter().map(|c| &c.offset))
                        {
                            held.tracker.unclaim(*offset);
                        }
                    }
                    return Err(err);
                }
                wrote = true;
            }
            let held = guard
                .as_mut()
                .expect("a dead letter that applied keeps the tracker");
            let mut skipped_any = false;
            for (i, &offset) in claim.offsets.iter().enumerate() {
                if bytes >= MAX_POLL_BYTES {
                    for &offset in &claim.offsets[i..] {
                        held.tracker.unclaim(offset);
                    }
                    break;
                }
                if !page
                    .as_ref()
                    .is_some_and(|(start, page)| *start <= offset && offset < page.next)
                {
                    match log.read_log_from(offset, PAGE_BYTES).await {
                        Ok(read) => page = Some((offset, read)),
                        Err(BrokerError::CursorTooOld { .. }) => {
                            // Retention removed it: settled, nobody can deliver it.
                            held.tracker.skip(offset);
                            held.tracker.ack(offset);
                            skipped_any = true;
                            continue;
                        }
                        Err(err) => {
                            for offset in claimed
                                .iter()
                                .map(|c| c.offset)
                                .chain(claim.offsets[i..].iter().copied())
                            {
                                held.tracker.unclaim(offset);
                            }
                            return Err(err);
                        }
                    }
                }
                let (_, read) = page.as_ref().expect("read above");
                let found = read
                    .records
                    .binary_search_by_key(&offset, |record| record.offset)
                    .ok()
                    .map(|at| read.records[at].clone());
                match found {
                    Some(record) if record.mark.is_data() => {
                        let record = crate::commit::client_record(record);
                        bytes += record.payload.len();
                        let skipped_before = held.tracker.skipped_before(offset);
                        claimed.push(Claimed {
                            offset,
                            payload: record.payload,
                            attempts: held.tracker.attempts(offset),
                            skipped_before,
                            skipped_reason: log.skip_reason(offset - skipped_before..offset),
                            publisher: record.publisher,
                            timestamp_micros: record.timestamp_micros,
                            term: Some(fresh.term),
                        });
                    }
                    // A group, generation or trim record: nobody's work. Settled in
                    // the tracker alone; proposing an advance per record would cost
                    // a Raft entry for every group entry the shard holds.
                    Some(_) => {
                        held.tracker.skip(offset);
                        held.tracker.ack(offset);
                        skipped_any = true;
                    }
                    None if offset < read.next => {
                        held.tracker.skip(offset);
                        held.tracker.ack(offset);
                        skipped_any = true;
                    }
                    // Below the tail and yet nothing there: owed again.
                    None => held.tracker.nack(offset),
                }
            }
            // A claim that was only skipped records claims again past them, so a
            // long run of group records costs one poll, not one per claim.
            if !claimed.is_empty() || !skipped_any || bytes >= MAX_POLL_BYTES {
                break;
            }
        }
        if capped {
            metrics::counter!("felix_group_polls_capped_total").increment(1);
        }

        let held = guard.as_mut().expect("current hydrates");
        if !claimed.is_empty() && !held.created {
            // The group's first hand-out: commit its creation before any record
            // goes out, so a delete elsewhere in the shard cannot void it. A
            // setting other than the default goes in the same proposal, ahead
            // of it, so every member folds the group with it from the start.
            let advance = GroupOp::Advance {
                cre: held.cre,
                to: held.tracker.committed(),
            };
            let ops: Vec<GroupOp> = setting_for_new(&held.groups, &key.group, new_claims)
                .map(|claims| GroupOp::Configure { claims })
                .into_iter()
                .chain([advance])
                .collect();
            let first = claimed[0].offset;
            if let Err(err) = self
                .write_held_all(key, &mut guard, ops, first, deadline)
                .await
            {
                if let Some(held) = guard.as_mut() {
                    for c in &claimed {
                        held.tracker.unclaim(c.offset);
                    }
                }
                return Err(err);
            }
            wrote = true;
            guard.as_mut().expect("applied").created = true;
        }
        let entry = (!claimed.is_empty())
            .then(|| {
                let held = guard.as_ref().expect("current hydrates");
                match setting_of(held, &key.group) {
                    // Before anything goes out, so a new leader never hands a
                    // record a consumer was given to someone else before its
                    // claim lapses.
                    ClaimsSetting::Durable => Some(GroupOp::Claim {
                        cre: held.cre,
                        claims: Claims {
                            holder: holder_of(&held.tracker, claimed[0].offset),
                            visibility_ms: millis(visibility),
                            records: claimed.iter().map(|c| (c.offset, c.attempts)).collect(),
                        },
                    }),
                    // Only a redelivery's count, so a new leader keeps the
                    // dead-letter bound. A first delivery writes nothing.
                    ClaimsSetting::Leader => {
                        let mut records: Vec<(u64, u32)> = claimed
                            .iter()
                            .filter(|c| c.attempts >= 2)
                            .map(|c| (c.offset, c.attempts))
                            .collect();
                        records.sort_unstable();
                        (!records.is_empty()).then_some(GroupOp::Attempts {
                            cre: held.cre,
                            records,
                        })
                    }
                }
            })
            .flatten();
        if let Some(entry) = entry {
            let first = claimed[0].offset;
            if let Err(err) = self
                .write_held(key, &mut guard, entry, first, deadline)
                .await
            {
                if let Some(held) = guard.as_mut() {
                    for c in &claimed {
                        held.tracker.unclaim(c.offset);
                    }
                }
                return Err(err);
            }
            wrote = true;
        }
        Ok((claimed, read, wrote))
    }

    /// Finish one record. Answered once the entries it wrote have applied.
    ///
    /// The entries are proposed under the slot and awaited after it is
    /// released, so acks on one group commit together rather than one commit
    /// apart. Apply is in log order, and a later entry of a term commits only
    /// with every earlier one, so this ack's last entry applied means all the
    /// leader proposed before it did too. A cut entry fails the wait.
    ///
    /// Acks that wait for the slot together are written as one proposal by
    /// the first of them to take it.
    pub async fn ack(&self, key: &GroupKey, offset: u64, deadline: Instant) -> Result<()> {
        self.ack_claim(key, offset, None, super::now(), deadline)
            .await
    }

    /// Finish `offset`, optionally bound to the delivery `attempts` names.
    ///
    /// With `attempts`, the ack is refused with [`BrokerError::GroupClaimLapsed`]
    /// once that claim no longer stands at `now`, so a late ack cannot settle
    /// someone else's delivery (#2207).
    pub async fn ack_claim(
        &self,
        key: &GroupKey,
        offset: u64,
        attempts: Option<u32>,
        now: Instant,
        deadline: Instant,
    ) -> Result<()> {
        static IDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let queue = self.ack_queue(key);
        loop {
            // Queued before the slot is asked for, so whoever holds it next
            // finds this ack and writes it with the others waiting.
            let id = IDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let (verdict, mut answer) = tokio::sync::oneshot::channel();
            queue.lock().push(QueuedAck {
                id,
                offset,
                attempts,
                now,
                verdict,
            });
            let waiting = Waiting { queue: &queue, id };
            let taken = self.current_with(key, Await::Own, deadline).await;
            let (fresh, mut guard, read) = match taken {
                Ok(taken) => taken,
                Err(err) => {
                    if waiting.withdraw() {
                        return Err(err);
                    }
                    // A holder took it, so it may have been written: answer
                    // what became of that, never a definite refusal.
                    return match answer.try_recv() {
                        Ok(AckVerdict::Written(pending)) => {
                            self.acked(key, &pending, offset, deadline).await
                        }
                        Ok(AckVerdict::Again) => Err(err),
                        _ => Err(ack_unsettled(offset)),
                    };
                }
            };
            // An earlier holder of the slot may have written it already.
            match answer.try_recv() {
                Ok(AckVerdict::Written(pending)) => {
                    drop(guard);
                    return self.acked(key, &pending, offset, deadline).await;
                }
                Ok(AckVerdict::Unsettled) => return Err(ack_unsettled(offset)),
                Ok(AckVerdict::Again) | Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                    continue;
                }
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
            }
            let batch = std::mem::take(&mut *queue.lock());
            let written = self.write_acks(key, &fresh, &mut guard, batch, id).await;
            let Some(pending) = written? else {
                let done = self
                    .answer_unwritten(key, &fresh, &guard, read, offset, deadline)
                    .await;
                return done;
            };
            drop(guard);
            return self.acked(key, &pending, offset, deadline).await;
        }
    }

    fn ack_queue(&self, key: &GroupKey) -> Arc<AckQueue> {
        let mut slots = self.slots.lock();
        let slot = slots.slots.entry(key.clone()).or_insert_with(|| Slot {
            cell: Arc::default(),
            acks: Arc::default(),
            last_used: super::now(),
        });
        Arc::clone(&slot.acks)
    }

    /// Wait for the proposal that holds an ack to apply.
    async fn acked(
        &self,
        key: &GroupKey,
        pending: &Pending,
        offset: u64,
        deadline: Instant,
    ) -> Result<()> {
        let kept = self.applied_kept(key, pending, deadline).await?;
        if kept {
            Ok(())
        } else {
            // The next operation's `locked` finds the tracker gone and drops it.
            Err(BrokerError::GroupClaimLapsed { offset })
        }
    }

    /// Why an ack of `offset` cannot be taken.
    fn ack_refusal(
        &self,
        key: &GroupKey,
        fresh: &FreshGroups,
        held: &mut Tracked,
        offset: u64,
        attempts: Option<u32>,
        now: Instant,
    ) -> Result<()> {
        let tracker = &mut held.tracker;
        check_handed_out(tracker, offset)?;
        // A dead letter is not settled by an ack: answering OK would let a
        // redrive hand out a record the consumer was told is settled. An ack
        // names only the offset, so it cannot drop the letter either, which
        // takes `group.manage` (#3595).
        if fresh
            .groups
            .read()
            .table()
            .group(&key.group)
            .is_some_and(|state| state.dead.contains(&offset))
        {
            return Err(BrokerError::GroupClaimLapsed { offset });
        }
        // An ack of a redriven record nobody was given since the redrive is
        // from a consumer that held it before it was dead-lettered. Taking it
        // would finish the redrive with no delivery (RefuseStaleRedrive).
        // Only this tracker's own hand-outs count: a claim an earlier leader
        // wrote may be from a poll that gave up (CountOwnDeliveries). If that
        // leader did deliver it, refusing costs one more delivery.
        if tracker.is_redriven(offset) && !tracker.delivered_since_redrive(offset) {
            return Err(BrokerError::GroupClaimLapsed { offset });
        }
        // With `attempts`, only the claim that delivery made may finish it
        // (#2207): once it has lapsed or been handed out again, a late ack
        // must not settle someone else's delivery.
        if let Some(attempts) = attempts
            && !tracker.claim_stands(offset, attempts, now)
        {
            return Err(BrokerError::GroupClaimLapsed { offset });
        }
        Ok(())
    }

    /// Propose the acks of `batch` as one write, with the slot held, and
    /// settle them. `mine` is the caller's: its refusal is returned to it.
    /// Another ack that cannot be written here is told to ask again.
    /// `None` when nothing needed writing.
    ///
    /// The tracker is settled only once the proposal is accepted, so a
    /// refusal leaves it as it was.
    async fn write_acks(
        &self,
        key: &GroupKey,
        fresh: &FreshGroups,
        guard: &mut OwnedMutexGuard<Option<Tracked>>,
        batch: Vec<QueuedAck>,
        mine: u64,
    ) -> Result<Option<Pending>> {
        let mut others: Vec<QueuedAck> = Vec::new();
        let mut offsets: Vec<u64> = Vec::new();
        let mut refused = None;
        for queued in batch {
            let held = guard.as_mut().expect("current hydrates");
            let fine =
                self.ack_refusal(key, fresh, held, queued.offset, queued.attempts, queued.now);
            if queued.id == mine {
                match fine {
                    Ok(()) => offsets.push(queued.offset),
                    Err(err) => refused = Some(err),
                }
            } else if fine.is_ok() {
                offsets.push(queued.offset);
                others.push(queued);
            } else {
                let _ = queued.verdict.send(AckVerdict::Again);
            }
        }
        let again = |others: Vec<QueuedAck>| {
            for other in others {
                let _ = other.verdict.send(AckVerdict::Again);
            }
        };
        if let Some(err) = refused {
            again(others);
            return Err(err);
        }
        offsets.sort_unstable();
        offsets.dedup();
        let held = guard.as_ref().expect("current hydrates");
        let (cursor, in_table) = {
            let groups = held.groups.read();
            let state = groups.table().group(&key.group);
            let in_table: Vec<u64> = offsets
                .iter()
                .copied()
                .filter(|offset| state.is_some_and(|state| state.acked.contains(offset)))
                .collect();
            (state.map_or(0, |state| state.cursor), in_table)
        };
        let ops = ack_ops(held, cursor, &in_table, &offsets);
        let settle = |guard: &mut OwnedMutexGuard<Option<Tracked>>| {
            let tracker = &mut guard.as_mut().expect("hydrated").tracker;
            for &offset in &offsets {
                tracker.ack(offset);
                tracker.take_redriven(offset);
            }
        };
        if ops.is_empty() {
            settle(guard);
            again(others);
            return Ok(None);
        }
        // One proposal: appended together in this order, so the acks wait
        // for one local write, not one per ack.
        let pending = match self.propose_held(key, guard, ops).await {
            Ok(pending) => pending,
            Err(err) => {
                // One that may still commit is unknown to every ack in it.
                let unsettled = matches!(err, BrokerError::WriteUnsettled { .. });
                for other in others {
                    let _ = other.verdict.send(if unsettled {
                        AckVerdict::Unsettled
                    } else {
                        AckVerdict::Again
                    });
                }
                return Err(err);
            }
        };
        settle(guard);
        for other in others {
            let _ = other.verdict.send(AckVerdict::Written(pending.clone()));
        }
        Ok(Some(pending))
    }

    /// Answer an ack of `offset` that had nothing new to write.
    async fn answer_unwritten(
        &self,
        key: &GroupKey,
        fresh: &FreshGroups,
        guard: &OwnedMutexGuard<Option<Tracked>>,
        read: Read,
        offset: u64,
        deadline: Instant,
    ) -> Result<()> {
        // Answered from the applied cursor alone, with no entry of this
        // term to prove the term still stands: a deposed leader would
        // answer from a table a successor may have moved back.
        if read == Read::Skipped {
            self.confirm_held(key, guard, deadline).await?;
        }
        // Nothing new to write may mean an earlier ack of this record
        // settled the tracker and its entry has not applied yet (#3620).
        // Answered only once it has, and only if the fold kept it.
        let waited = self.own_applied(key, fresh.term, deadline).await?;
        let held = guard.as_ref().expect("current hydrates");
        // The table stands in for a registry a deposition cleared only once
        // this term's last entry is known applied. Without that wait the
        // earlier ack's entry may have been cut, and the table never saw it.
        let kept = if waited {
            self.kept(key, &fresh.groups, held.cre, held.term)
        } else {
            fresh.groups.read().tracker(&key.group) == Some(held.cre)
        };
        if !kept {
            return Err(BrokerError::GroupClaimLapsed { offset });
        }
        Ok(())
    }

    /// Tell the group's tracker the log tail, if it has not seen one yet:
    /// claims a predecessor made before a move, failover or eviction are all
    /// below it, and settles for them are taken. A poll does this itself.
    ///
    /// Returns whether `offset` is a claim the group holds: handed out and
    /// unsettled, so a record. The claims are the ones this term's tracker
    /// holds, rebuilt from the applied table.
    pub async fn inherit_below(
        &self,
        key: &GroupKey,
        tail: u64,
        offset: u64,
        deadline: Instant,
    ) -> Result<bool> {
        // No read index on a current tracker: the answer only steers the
        // settle that follows, and that confirms the term itself.
        let (_fresh, mut guard, _) = self.current_with(key, Await::Own, deadline).await?;
        let tracker = &mut guard.as_mut().expect("current hydrates").tracker;
        tracker.inherit_below(tail);
        Ok(tracker.holds_claim(offset))
    }

    /// A read index confirming that the held tracker is still current. A
    /// new term or a forgotten tracker is refused as a moved shard, so the
    /// client asks again and the next operation hydrates.
    async fn confirm_held(
        &self,
        key: &GroupKey,
        guard: &OwnedMutexGuard<Option<Tracked>>,
        deadline: Instant,
    ) -> Result<()> {
        let fresh = self.consensus.fresh(key, deadline).await?;
        let held = guard.as_ref().expect("hydrated");
        if held.term == fresh.term && fresh.groups.read().tracker(&key.group) == Some(held.cre) {
            return Ok(());
        }
        Err(BrokerError::StateNotReadable(
            crate::error::NotReadable::Refused,
        ))
    }

    /// Give one record back, owed again at once. Leader memory only.
    pub async fn nack(&self, key: &GroupKey, offset: u64, deadline: Instant) -> Result<()> {
        self.nack_after(key, offset, None, Duration::ZERO, super::now(), deadline)
            .await
    }

    /// Give one record back, to be owed again `delay` after `now`, or at once
    /// for a zero `delay`. Until then it holds a place in flight, as a claim
    /// would, so a group cannot park more records than its in-flight cap.
    /// Claims are leader memory, so nothing is proposed.
    ///
    /// With `attempts`, only the claim that delivery made is handed back:
    /// refused with [`BrokerError::GroupClaimLapsed`] once it no longer
    /// stands, so a nack arriving after the record went out again does not
    /// take the new delivery from whoever holds it.
    pub async fn nack_after(
        &self,
        key: &GroupKey,
        offset: u64,
        attempts: Option<u32>,
        delay: Duration,
        now: Instant,
        deadline: Instant,
    ) -> Result<()> {
        let (_fresh, mut guard) = self.current(key, deadline).await?;
        let held = guard.as_mut().expect("current hydrates");
        check_handed_out(&held.tracker, offset)?;
        if let Some(attempts) = attempts
            && !held.tracker.claim_stands(offset, attempts, now)
        {
            return Err(BrokerError::GroupClaimLapsed { offset });
        }
        if delay.is_zero() {
            held.tracker.nack(offset);
        } else {
            held.tracker.nack_after(offset, now + delay);
        }
        Ok(())
    }

    /// Keep the claim `attempts` names on `offset` standing until `by` after
    /// `now`. On a `durable` group, answered once the extension's claim entry
    /// has applied.
    pub async fn extend(
        &self,
        key: &GroupKey,
        offset: u64,
        attempts: u32,
        by: Duration,
        now: Instant,
        deadline: Instant,
    ) -> Result<()> {
        let (_fresh, mut guard) = self.current(key, deadline).await?;
        let held = guard.as_mut().expect("current hydrates");
        check_handed_out(&held.tracker, offset)?;
        if !held.tracker.extend(offset, attempts, now, now + by) {
            return Err(BrokerError::GroupClaimLapsed { offset });
        }
        // Leader-held: the lease moved in memory. The read index `current`
        // took is what keeps a deposed leader from answering.
        if setting_of(held, &key.group) == ClaimsSetting::Leader {
            return Ok(());
        }
        let entry = GroupOp::Claim {
            cre: held.cre,
            claims: Claims {
                holder: holder_of(&held.tracker, offset),
                visibility_ms: millis(by),
                records: vec![(offset, attempts)],
            },
        };
        self.write_held(key, &mut guard, entry, offset, deadline)
            .await
    }

    /// Give up on one record for a consumer. False, writing nothing, when it
    /// is already finished.
    pub async fn dead_letter(
        &self,
        key: &GroupKey,
        offset: u64,
        deadline: Instant,
    ) -> Result<bool> {
        let (_fresh, mut guard) = self.current(key, deadline).await?;
        let held = guard.as_ref().expect("current hydrates");
        check_handed_out(&held.tracker, offset)?;
        if !held.tracker.in_play(offset) {
            return Ok(false);
        }
        self.dead_letter_settled(key, &mut guard, offset, deadline)
            .await?;
        Ok(true)
    }

    /// The group's dead letters, ascending.
    pub async fn dead_letters(&self, key: &GroupKey, deadline: Instant) -> Result<Vec<u64>> {
        let fresh = self.ready(key, deadline).await?;
        let groups = fresh.groups.read();
        Ok(groups
            .table()
            .group(&key.group)
            .map(|state| state.dead.iter().copied().collect())
            .unwrap_or_default())
    }

    /// Put one dead letter back in the queue. Returns whether it was taken.
    pub async fn redrive(&self, key: &GroupKey, offset: u64, deadline: Instant) -> Result<bool> {
        let (fresh, mut guard) = self.current(key, deadline).await?;
        let dead = fresh
            .groups
            .read()
            .table()
            .group(&key.group)
            .is_some_and(|state| state.dead.contains(&offset));
        let held = guard.as_ref().expect("current hydrates");
        if !dead || !held.tracker.can_redrive(offset) {
            return Ok(false);
        }
        let entry = GroupOp::Redrive {
            cre: held.cre,
            offset,
        };
        // Proposed first, so a refusal leaves the tracker as it was.
        let pending = self.propose_held(key, &mut guard, vec![entry]).await?;
        // Owed before the wait: a tracker that outlives an unanswered wait
        // serves only once the entry has applied (see `write_held`).
        let held = guard.as_mut().expect("current hydrates");
        held.tracker.redrive(offset);
        held.tracker.mark_redriven(offset);
        if !self.applied_kept(key, &pending, deadline).await? {
            guard.take();
            return Err(BrokerError::GroupClaimLapsed { offset });
        }
        Ok(true)
    }

    /// Stop tracking one dead letter. Returns whether it was listed.
    pub async fn discard(&self, key: &GroupKey, offset: u64, deadline: Instant) -> Result<bool> {
        let (fresh, _guard) = self.locked(key, deadline).await?;
        let cre = fresh
            .groups
            .read()
            .table()
            .group(&key.group)
            .filter(|state| state.dead.contains(&offset))
            .map(|state| state.cre);
        let Some(cre) = cre else {
            return Ok(false);
        };
        let entry = GroupEntry {
            group: key.group.clone(),
            op: GroupOp::Discard { cre, offset },
        };
        // A failed write keeps the tracker: a discard decides nothing from it,
        // and `locked` drops it if the term ended.
        self.write(key, fresh.term, &entry, deadline).await?;
        // Dropped only if a seek or delete came between: then it is not listed.
        Ok(!fresh
            .groups
            .read()
            .table()
            .group(&key.group)
            .is_some_and(|state| state.dead.contains(&offset)))
    }

    /// Move the group's cursor to `offset`. With `if_new`, a group the table
    /// holds or this leader has handed records out from is left alone, and
    /// nothing is proposed.
    ///
    /// A seek that creates the group gives it `new_claims` when the table
    /// holds no setting for it, as a poll does.
    ///
    /// `admit` is asked once it is known that the seek writes, and its refusal
    /// is returned with nothing proposed.
    pub async fn seek(
        &self,
        key: &GroupKey,
        offset: u64,
        if_new: bool,
        new_claims: ClaimsSetting,
        deadline: Instant,
        admit: impl FnOnce() -> Result<()>,
    ) -> Result<Seek> {
        let (fresh, mut guard) = self.locked(key, deadline).await?;
        if if_new {
            let committed = fresh
                .groups
                .read()
                .table()
                .group(&key.group)
                .map(|state| state.cursor);
            let current = committed.or_else(|| {
                guard
                    .as_ref()
                    .filter(|held| held.tracker.high_water() > 0)
                    .map(|held| held.tracker.committed())
            });
            if let Some(offset) = current {
                return Ok(Seek {
                    offset,
                    moved: false,
                });
            }
        }
        admit()?;
        let creates = fresh.groups.read().table().group(&key.group).is_none()
            && guard
                .as_ref()
                .is_none_or(|held| held.tracker.high_water() == 0);
        let entries: Vec<GroupEntry> = creates
            .then(|| setting_for_new(&fresh.groups, &key.group, new_claims))
            .flatten()
            .map(|claims| GroupOp::Configure { claims })
            .into_iter()
            .chain([GroupOp::Seek { to: offset, if_new }])
            .map(|op| GroupEntry {
                group: key.group.clone(),
                op,
            })
            .collect();
        // A refused seek changed nothing. One answered unsettled may still
        // apply in this term: the next operation's `ready` waits for it, and
        // the apply path forgets the tracker if it lands. Either way the
        // tracker's claims stand until then.
        self.write_all(key, fresh.term, &entries, deadline).await?;
        // The table's token, not one made from the proposal: the fold names
        // the incarnation, and it is what later writes are checked against.
        let (cre, tracker) = {
            let mut groups = fresh.groups.write();
            let Some(state) = groups.table().group(&key.group) else {
                // A delete applied after the seek. The next operation hydrates.
                drop(groups);
                self.forget(key, &fresh, &mut guard);
                return Ok(Seek {
                    offset,
                    moved: true,
                });
            };
            let cre = state.cre;
            let mut tracker = GroupTracker::moved_to(state.cursor, self.max_attempts);
            for &offset in &state.redriven {
                tracker.restore_redrive(offset);
            }
            groups.track(&key.group, cre, fresh.term);
            (cre, tracker)
        };
        *guard = Some(Tracked {
            tracker,
            cre,
            term: fresh.term,
            created: true,
            groups: Arc::clone(&fresh.groups),
        });
        Ok(Seek {
            offset,
            moved: true,
        })
    }

    /// Delete the group on this shard. Returns whether there was anything to
    /// delete. Only this group is touched: every other group's claims stand.
    pub async fn delete(&self, key: &GroupKey, deadline: Instant) -> Result<bool> {
        let (fresh, mut guard) = self.locked(key, deadline).await?;
        let existed = fresh.groups.read().table().group(&key.group).is_some()
            || guard
                .as_ref()
                .is_some_and(|held| held.tracker.high_water() > 0);
        let entry = GroupEntry {
            group: key.group.clone(),
            op: GroupOp::Delete,
        };
        // Forgotten only once the delete applied, as for a seek.
        let written = self.write(key, fresh.term, &entry, deadline).await;
        if written.is_ok() {
            self.forget(key, &fresh, &mut guard);
        }
        self.release(key, guard);
        written.map(|()| existed)
    }

    /// Set how the group holds its claims on this shard. Answered with the
    /// setting in force once its `Configure` has applied. Kept by name, so a
    /// seek or a delete leaves it.
    ///
    /// A switch from `leader` to `durable` first writes the tracker's
    /// standing claims, one entry per holder, and the counts of records it
    /// delivered and no longer holds, in the same proposal: from the answer
    /// on, a new leader finds all of them in the table, and none is handed
    /// out twice. The slot stays locked until the `Configure` applies, so no
    /// poll runs under a setting that is not yet the table's.
    ///
    /// The setting already in force writes nothing. `admit` is asked for any
    /// other, as in [`Self::seek`].
    pub async fn configure(
        &self,
        key: &GroupKey,
        claims: ClaimsSetting,
        deadline: Instant,
        admit: impl FnOnce() -> Result<()>,
    ) -> Result<ClaimsSetting> {
        let (fresh, mut guard) = self.locked(key, deadline).await?;
        let written = async {
            let current = fresh.groups.read().table().setting(&key.group);
            if current == Some(claims) {
                return Ok(());
            }
            admit()?;
            let configure = GroupOp::Configure { claims };
            let flush = match guard.as_mut() {
                Some(held)
                    if claims == ClaimsSetting::Durable
                        && current.unwrap_or(DEFAULT_CLAIMS) == ClaimsSetting::Leader =>
                {
                    flush_ops(held, super::now())
                }
                _ => Vec::new(),
            };
            if flush.is_empty() {
                let entry = GroupEntry {
                    group: key.group.clone(),
                    op: configure,
                };
                return self.write(key, fresh.term, &entry, deadline).await;
            }
            let ops: Vec<GroupOp> = flush.into_iter().chain([configure]).collect();
            let pending = self.propose_held(key, &mut guard, ops).await?;
            // The configure always applies. Claims the fold dropped belonged
            // to an incarnation a seek or delete already voided.
            if !self.applied_kept(key, &pending, deadline).await? {
                guard.take();
            }
            Ok(())
        }
        .await;
        self.release(key, guard);
        written.map(|()| claims)
    }

    /// Before a planned transfer of `shard` (its `group` is not read) in
    /// `term`: fence the shard's groups, so an operation that takes its
    /// group's slot from now on is refused as a moved shard; take each slot
    /// once, which waits for the operations already inside; then write
    /// every `leader` group's standing claims and the counts of records it
    /// delivered and no longer holds, and wait until they and every entry
    /// proposed here before them have applied. A new leader then holds each
    /// of those claims and counts on from each of those counts.
    ///
    /// The fence stays up until [`Fenced`] is dropped, which the caller does
    /// once the term is closed, so nothing is handed out in this term after
    /// the flush. A group whose slot is still busy at half of `deadline` is
    /// skipped and the rest are written. An error means some claims were not
    /// written by `deadline`; those are redelivered as after a crash.
    pub async fn hand_over(
        &self,
        shard: &GroupKey,
        term: u64,
        deadline: Instant,
    ) -> (Fenced, Result<()>) {
        let id = shard_id(shard);
        *self.fences.lock().entry(id.clone()).or_default() += 1;
        self.fence_raised.send_replace(());
        let fenced = Fenced {
            fences: Arc::clone(&self.fences),
            shard: id.clone(),
        };
        let flushed = self.flush_shard(shard, &id, term, deadline).await;
        (fenced, flushed)
    }

    async fn flush_shard(
        &self,
        shard: &GroupKey,
        id: &ShardId,
        term: u64,
        deadline: Instant,
    ) -> Result<()> {
        // After the fence is up: a slot made later is refused at `locked`.
        let cells: Vec<(String, Arc<Mutex<Option<Tracked>>>)> = self
            .slots
            .lock()
            .slots
            .iter()
            .filter(|(key, _)| shard_id(key) == *id)
            .map(|(key, slot)| (key.group.clone(), Arc::clone(&slot.cell)))
            .collect();
        // The drain gets half the time, so the flush still has the rest to
        // apply. Past it a free slot is still taken: the lock is tried first.
        let start = super::now();
        let drain_by = start + deadline.saturating_duration_since(start) / 2;
        let mut entries = Vec::new();
        let mut busy = 0usize;
        for (group, cell) in cells {
            // Taking the slot waits for an operation that passed `locked`
            // before the fence and may still be handing out (DrainBeforeFlush).
            let lock = tokio::time::timeout_at(drain_by.into(), cell.lock());
            let Ok(mut held) = lock.await else {
                // Its claims go unwritten and are redelivered as after a
                // crash; every other group's are still written.
                busy += 1;
                tracing::warn!(
                    stream = %shard.stream,
                    shard = shard.shard,
                    group = %group,
                    term,
                    "a planned transfer's hand-over found the group busy and skipped it"
                );
                continue;
            };
            let Some(held) = held.as_mut() else {
                continue;
            };
            let current = held.term == term && held.groups.read().tracker(&group) == Some(held.cre);
            if !current || setting_of(held, &group) == ClaimsSetting::Durable {
                continue;
            }
            entries.extend(
                flush_ops(held, super::now())
                    .into_iter()
                    .map(|op| GroupEntry {
                        group: group.clone(),
                        op,
                    }),
            );
        }
        if !entries.is_empty() {
            self.propose(shard, term, &entries).await?;
        }
        // Everything this leader proposed in the term, the flush last: an ack
        // that settled a record in its tracker is in the table too.
        self.own_applied(shard, term, deadline).await?;
        if busy > 0 {
            return Err(BrokerError::ProposalsStalled {
                waited: drain_by.saturating_duration_since(start),
            });
        }
        Ok(())
    }

    /// Once this returns, this member has applied every entry of the shard
    /// answered before it was called: a read index and the apply up to it.
    pub async fn confirm(&self, key: &GroupKey, deadline: Instant) -> Result<()> {
        self.consensus.fresh(key, deadline).await.map(drop)
    }

    /// Where the group stands. The cursor and dead letters are the table's;
    /// in flight and owed are this leader's memory.
    pub async fn describe(&self, key: &GroupKey, deadline: Instant) -> Result<GroupSnapshot> {
        let (fresh, mut guard) = self.locked(key, deadline).await?;
        let (committed, dead_letters, claims) = {
            let groups = fresh.groups.read();
            let table = groups.table();
            let state = table.group(&key.group);
            (
                state.map(|s| s.cursor),
                state.map_or(0, |s| s.dead.len()),
                table.setting(&key.group).unwrap_or(DEFAULT_CLAIMS),
            )
        };
        let (in_flight, owed) = match guard.as_mut() {
            Some(held) => {
                held.tracker.expire(super::now());
                held.tracker.outstanding()
            }
            None => (0, 0),
        };
        Ok(GroupSnapshot {
            committed,
            in_flight: in_flight as u64,
            owed: owed as u64,
            dead_letters: dead_letters as u64,
            claims,
        })
    }

    /// Record `offset` as a dead letter, then settle it.
    async fn dead_letter_settled(
        &self,
        key: &GroupKey,
        guard: &mut OwnedMutexGuard<Option<Tracked>>,
        offset: u64,
        deadline: Instant,
    ) -> Result<()> {
        let cre = guard.as_ref().expect("hydrated").cre;
        // Before the advance over it: an advance first would leave a record
        // the group never finished and never listed.
        let entry = GroupOp::DeadLetter { cre, offset };
        self.write_held(key, guard, entry, offset, deadline).await?;
        // The dead letter replaced any redrive.
        guard
            .as_mut()
            .expect("applied")
            .tracker
            .take_redriven(offset);
        self.settle(key, guard, offset, Settled::Dead, deadline)
            .await
    }

    /// Settle `offset` in the tracker, then write what that closed. Every
    /// write has applied before this returns, so an ack answered OK is in
    /// the table and no later leader hands the record out again.
    async fn settle(
        &self,
        key: &GroupKey,
        guard: &mut OwnedMutexGuard<Option<Tracked>>,
        offset: u64,
        how: Settled,
        deadline: Instant,
    ) -> Result<()> {
        let Some(pending) = self.propose_settled(key, guard, offset, how).await? else {
            return Ok(());
        };
        if !self.applied_kept(key, &pending, deadline).await? {
            guard.take();
            return Err(BrokerError::GroupClaimLapsed { offset });
        }
        Ok(())
    }

    /// Settle `offset` in the tracker and propose what that closed, without
    /// waiting. `None` when nothing needed writing.
    async fn propose_settled(
        &self,
        key: &GroupKey,
        guard: &mut OwnedMutexGuard<Option<Tracked>>,
        offset: u64,
        how: Settled,
    ) -> Result<Option<Pending>> {
        let held = guard.as_ref().expect("hydrated");
        let advanced = held.tracker.ack_would_advance(offset);
        let redriven = held.tracker.is_redriven(offset);
        let cre = held.cre;
        // An ack the table's cursor has not passed and no advance here
        // covers is written on its own. The tracker's position is not enough:
        // a rebuilt tracker settles a dead letter above the cursor without an
        // advance, and a redrive of it is then below the tracker only. A dead
        // letter is on disk already.
        let cursor = held
            .groups
            .read()
            .table()
            .group(&key.group)
            .map_or(0, |state| state.cursor);
        let ahead =
            how == Settled::Acked && offset >= cursor && advanced.is_none_or(|to| to <= offset);
        let ops: Vec<GroupOp> = [
            redriven.then_some(GroupOp::FinishRedrive { cre, offset }),
            ahead.then_some(GroupOp::Ack { cre, offset }),
            advanced.map(|to| GroupOp::Advance { cre, to }),
        ]
        .into_iter()
        .flatten()
        .collect();
        let settle = |guard: &mut OwnedMutexGuard<Option<Tracked>>| {
            let tracker = &mut guard.as_mut().expect("hydrated").tracker;
            tracker.ack(offset);
            tracker.take_redriven(offset);
        };
        if ops.is_empty() {
            settle(guard);
            return Ok(None);
        }
        // One proposal: appended together in this order, so the settle
        // waits for one local write, not one per entry.
        let proposed = self.propose_held(key, guard, ops).await;
        // A refused ack leaves the tracker as it was, so a retry proposes
        // again what the table lacks. A dead letter is on disk already and
        // settles regardless: a later advance, or a new leader's hydrate,
        // passes it.
        if proposed.is_ok() || how == Settled::Dead {
            settle(guard);
        }
        proposed.map(Some)
    }

    /// Write a tracker-decided entry. The tracker is forgotten when the fold
    /// dropped the entry; the claim on `offset` is then answered lapsed, and
    /// the next operation hydrates afresh. A refused proposal keeps it.
    ///
    /// A wait that gives up keeps the tracker: the next operation's
    /// [`Self::ready`] waits for this entry in the same term, and
    /// [`Self::locked`] drops the tracker if the term ended or the fold
    /// dropped the entry. Dropping it here would hand standing claims out
    /// again and redeliver what it holds acked ahead of the cursor.
    async fn write_held(
        &self,
        key: &GroupKey,
        guard: &mut OwnedMutexGuard<Option<Tracked>>,
        op: GroupOp,
        offset: u64,
        deadline: Instant,
    ) -> Result<()> {
        self.write_held_all(key, guard, vec![op], offset, deadline)
            .await
    }

    /// [`Self::write_held`] for several entries proposed as one write.
    async fn write_held_all(
        &self,
        key: &GroupKey,
        guard: &mut OwnedMutexGuard<Option<Tracked>>,
        ops: Vec<GroupOp>,
        offset: u64,
        deadline: Instant,
    ) -> Result<()> {
        let pending = self.propose_held(key, guard, ops).await?;
        if !self.applied_kept(key, &pending, deadline).await? {
            guard.take();
            return Err(BrokerError::GroupClaimLapsed { offset });
        }
        Ok(())
    }

    /// Propose tracker-decided entries as one write.
    ///
    /// A refusal keeps the tracker: its leader-held claims exist nowhere
    /// else, and dropping it mid-term would hand them out again. Nothing of
    /// ours was appended, or this member no longer leads `term` (see
    /// [`GroupConsensus::propose`]) and [`Self::locked`] drops the tracker
    /// at the next operation. The caller undoes what it decided.
    async fn propose_held(
        &self,
        key: &GroupKey,
        guard: &mut OwnedMutexGuard<Option<Tracked>>,
        ops: Vec<GroupOp>,
    ) -> Result<Pending> {
        let entries: Vec<GroupEntry> = ops
            .into_iter()
            .map(|op| GroupEntry {
                group: key.group.clone(),
                op,
            })
            .collect();
        let held = guard.as_ref().expect("hydrated");
        let (cre, term, groups) = (held.cre, held.term, Arc::clone(&held.groups));
        let proposed = self.propose(key, term, &entries).await?;
        Ok(Pending {
            proposed,
            cre,
            groups,
        })
    }

    /// Wait for `pending` to apply. False when the apply path forgot the
    /// tracker that decided it: the table takes none of its writes, so none
    /// of its claims stands.
    async fn applied_kept(
        &self,
        key: &GroupKey,
        pending: &Pending,
        deadline: Instant,
    ) -> Result<bool> {
        self.consensus
            .applied(key, pending.proposed, deadline)
            .await
            .map_err(unsettled)?;
        Ok(self.kept(key, &pending.groups, pending.cre, pending.proposed.term))
    }

    /// Whether the fold took the writes of the tracker carrying `cre`,
    /// decided in `term`, now that they applied. The registry names that
    /// tracker until the fold drops one of its entries or a seek or delete
    /// of the group applies, and a deposition clears it as well. After a
    /// deposition the table decides: the fold drops an entry only when the
    /// group's token differs, and a token never comes back.
    fn kept(
        &self,
        key: &GroupKey,
        groups: &RwLock<ShardGroups>,
        cre: CreationToken,
        term: u64,
    ) -> bool {
        let deposed = self
            .consensus
            .leading(key)
            .is_none_or(|leading| leading.term != term);
        let groups = groups.read();
        groups.tracker(&key.group) == Some(cre)
            || (deposed
                && groups
                    .table()
                    .group(&key.group)
                    .is_some_and(|state| state.cre == cre))
    }

    async fn write(
        &self,
        key: &GroupKey,
        term: u64,
        entry: &GroupEntry,
        deadline: Instant,
    ) -> Result<()> {
        self.write_all(key, term, std::slice::from_ref(entry), deadline)
            .await
    }

    async fn write_all(
        &self,
        key: &GroupKey,
        term: u64,
        entries: &[GroupEntry],
        deadline: Instant,
    ) -> Result<()> {
        let proposed = self.propose(key, term, entries).await?;
        self.consensus
            .applied(key, proposed, deadline)
            .await
            .map_err(unsettled)
    }

    async fn propose(&self, key: &GroupKey, term: u64, entries: &[GroupEntry]) -> Result<Proposed> {
        let proposed = self.consensus.propose(key, term, entries).await?;
        let mut last = self.last_proposed.lock();
        let slot = last.entry(shard_id(key)).or_insert(proposed);
        *slot = (*slot).max(proposed);
        Ok(proposed)
    }

    /// The shard fresh, and this leader's own last proposed entry applied.
    async fn ready(&self, key: &GroupKey, deadline: Instant) -> Result<FreshGroups> {
        let fresh = self.consensus.fresh(key, deadline).await?;
        self.own_applied(key, fresh.term, deadline).await?;
        Ok(fresh)
    }

    /// This leader's last proposed entry of `term` applied. True when there
    /// was one to wait for.
    async fn own_applied(&self, key: &GroupKey, term: u64, deadline: Instant) -> Result<bool> {
        let last = self.last_proposed.lock().get(&shard_id(key)).copied();
        // An older term's entry is either committed, and so under the read
        // index, or never will be from here.
        if let Some(last) = last
            && last.term == term
        {
            self.consensus.applied(key, last, deadline).await?;
            return Ok(true);
        }
        Ok(false)
    }

    /// The group's slot locked, the shard ready, and a tracker kept only if
    /// it is still the one the table serves the group from in this term.
    async fn locked(
        &self,
        key: &GroupKey,
        deadline: Instant,
    ) -> Result<(FreshGroups, OwnedMutexGuard<Option<Tracked>>)> {
        let (fresh, guard, _) = self.locked_with(key, Await::All, deadline).await?;
        Ok((fresh, guard))
    }

    /// [`Self::locked`]. With [`Await::Own`], a tracker that is current skips
    /// the wait for this leader's earlier entries: what it decides next is
    /// proposed after them, so it cannot apply without them. It skips the
    /// read index too when this member still serves the tracker's term; the
    /// [`FreshGroups`] returned is then [`GroupConsensus::leading`]'s.
    async fn locked_with(
        &self,
        key: &GroupKey,
        wait: Await,
        deadline: Instant,
    ) -> Result<(FreshGroups, OwnedMutexGuard<Option<Tracked>>, Read)> {
        let now = super::now();
        let (slot, sweep) = {
            let mut slots = self.slots.lock();
            let sweep = slots
                .last_sweep
                .is_none_or(|last| now.saturating_duration_since(last) >= SWEEP_EVERY);
            let slot = slots.slots.entry(key.clone()).or_insert_with(|| Slot {
                cell: Arc::default(),
                acks: Arc::default(),
                last_used: now,
            });
            slot.last_used = now;
            (Arc::clone(&slot.cell), sweep)
        };
        if sweep {
            self.evict_idle(now);
        }
        let mut guard = slot.lock_owned().await;
        let raised = self.fence_raised.subscribe();
        // Checked once the slot is ours, so an operation either finished
        // before a hand-over's drain took the slot or sees its fence.
        if self.fences.lock().contains_key(&shard_id(key)) {
            return Err(BrokerError::StateNotReadable(
                crate::error::NotReadable::Refused,
            ));
        }
        let current_in = |fresh: &FreshGroups, guard: &Option<Tracked>| {
            guard.as_ref().is_some_and(|held| {
                held.term == fresh.term && fresh.groups.read().tracker(&key.group) == Some(held.cre)
            })
        };
        // A write from a current tracker needs no read-index round. The
        // tracker was hydrated after one in this term, and the table has
        // since taken only this leader's entries, which apply ahead of the
        // write. The write is proposed bound to the term and answered only
        // once applied, so if another leader exists it cannot commit, and
        // a new leader's log holds it ahead of anything it decides.
        if wait == Await::Own
            && let Some(leading) = self.consensus.leading(key)
            && current_in(&leading, &guard)
        {
            return Ok((leading, guard, Read::Skipped));
        }
        let fresh = self
            .unless_fenced(key, raised.clone(), self.consensus.fresh(key, deadline))
            .await?;
        let current = |guard: &Option<Tracked>| current_in(&fresh, guard);
        // A hydrate always waits: it reads the table, which must hold every
        // entry this leader may already have answered from its tracker.
        if wait == Await::All || !current(&guard) {
            self.unless_fenced(key, raised, self.own_applied(key, fresh.term, deadline))
                .await?;
        }
        self.saw_term(key, fresh.term);
        if !current(&guard) {
            *guard = None;
        }
        Ok((fresh, guard, Read::Index))
    }

    /// `work`, unless a hand-over fences the shard first: then refused as
    /// [`Self::locked_with`] refuses once fenced. For the waits an operation
    /// makes before it hands anything out, so a slow read index or apply
    /// gives the slot to the drain instead of making it skip the group.
    async fn unless_fenced<T>(
        &self,
        key: &GroupKey,
        mut raised: tokio::sync::watch::Receiver<()>,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let id = shard_id(key);
        let fenced = async {
            loop {
                if self.fences.lock().contains_key(&id) {
                    return;
                }
                if raised.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        };
        tokio::select! {
            biased;
            done = work => done,
            () = fenced => Err(BrokerError::StateNotReadable(
                crate::error::NotReadable::Refused,
            )),
        }
    }

    /// [`Self::locked`], hydrating the tracker from the table if there is none.
    async fn current(
        &self,
        key: &GroupKey,
        deadline: Instant,
    ) -> Result<(FreshGroups, OwnedMutexGuard<Option<Tracked>>)> {
        let (fresh, guard, _) = self.current_with(key, Await::All, deadline).await?;
        Ok((fresh, guard))
    }

    async fn current_with(
        &self,
        key: &GroupKey,
        wait: Await,
        deadline: Instant,
    ) -> Result<(FreshGroups, OwnedMutexGuard<Option<Tracked>>, Read)> {
        let (fresh, mut guard, read) = self.locked_with(key, wait, deadline).await?;
        if guard.is_none() {
            let mut groups = fresh.groups.write();
            let table = groups.table();
            let (cursor, cre, created, redriven) = match table.group(&key.group) {
                Some(state) => (state.cursor, state.cre, true, state.redriven.clone()),
                // A group that has never written starts at the beginning of
                // what the log holds, under a token naming this hydrate.
                // It inherits no claims: req (c) puts every group with live
                // claims in the table, so an ack above 0 is from a deleted
                // incarnation and must not count here.
                None => (
                    0,
                    CreationToken {
                        term: fresh.term,
                        index: table.applied(),
                        by: CreatedBy::Hydrate,
                    },
                    false,
                    Default::default(),
                ),
            };
            let mut tracker = if created {
                GroupTracker::new(cursor, self.max_attempts)
            } else {
                GroupTracker::moved_to(cursor, self.max_attempts)
            };
            // A dead letter or an ack above the cursor is settled: the
            // advance over it may not have been written before the leader
            // changed.
            if let Some(state) = table.group(&key.group) {
                for &offset in state
                    .dead
                    .range(cursor..)
                    .chain(state.acked.range(cursor..))
                {
                    tracker.ack(offset);
                }
            }
            for offset in redriven {
                tracker.restore_redrive(offset);
            }
            // The table cannot say how much of a claim's time is left, so it
            // gets all of it again from now: later than the old leader's
            // deadline, never sooner.
            if let Some(state) = table.group(&key.group) {
                let now = super::now();
                for (&offset, claim) in &state.claims {
                    let holder = claim
                        .holder
                        .as_ref()
                        .map(|h| (h.principal.as_str(), h.name.as_str()));
                    let lapses = now + Duration::from_millis(claim.visibility_ms);
                    tracker.restore_claim(offset, claim.attempts, holder, lapses);
                }
                // The larger of a record's claim and its written count, so
                // neither a switch of setting nor a redelivery lowers it.
                for (&offset, &attempts) in &state.attempts {
                    tracker.seed_attempts(offset, attempts);
                }
            }
            groups.track(&key.group, cre, fresh.term);
            drop(groups);
            *guard = Some(Tracked {
                tracker,
                cre,
                term: fresh.term,
                created,
                groups: Arc::clone(&fresh.groups),
            });
        }
        Ok((fresh, guard, read))
    }

    /// Drop the trackers of `shard`'s groups (its `group` is not read): this
    /// member no longer leads it in `term`. A slot in use keeps its tracker
    /// until [`Self::locked`] finds it stale. The registry forgets every
    /// tracker of `term` or earlier, so none outlives the term there.
    pub fn step_down(&self, shard: &GroupKey, term: u64) {
        if let Some(groups) = self.consensus.folded(shard) {
            groups.write().end_term(term);
        }
        let id = shard_id(shard);
        // The shard may be served again as another incarnation whose log
        // reuses these indexes under an earlier term; a stale entry would
        // make `own_applied` wait on one that never commits.
        self.last_proposed.lock().remove(&id);
        self.evict(|key, _, _| shard_id(key) == id);
    }

    /// Drop every tracker nobody is using that has been idle for
    /// [`TRACKER_IDLE`] (at least twice the visibility timeout) and holds no
    /// standing claim. A `leader` group's tracker that counts a delivery of
    /// an unsettled record stays too: a first delivery's count is only here.
    /// Returns how many went.
    pub(crate) fn evict_idle(&self, now: Instant) -> usize {
        let idle_after = TRACKER_IDLE.max(self.visibility * 2);
        let evicted = self.evict(|key, slot, held| {
            now.saturating_duration_since(slot.last_used) >= idle_after
                && held.is_none_or(|held| {
                    held.tracker.last_lapse().is_none_or(|lapse| lapse <= now)
                        && !(held.tracker.counts_any()
                            && setting_of(held, &key.group) == ClaimsSetting::Leader)
                })
        });
        self.slots.lock().last_sweep = Some(now);
        evicted
    }

    /// How many groups hold a slot here.
    #[cfg(any(test, feature = "test-support"))]
    pub fn tracked(&self) -> usize {
        self.slots.lock().slots.len()
    }

    /// Note `term` for the shard. A newer one drops the trackers of every
    /// older term there: a former leader's are of no use.
    fn saw_term(&self, key: &GroupKey, term: u64) {
        let shard = shard_id(key);
        let newer = {
            let mut slots = self.slots.lock();
            let seen = slots.terms.entry(shard.clone()).or_insert(term);
            let newer = term > *seen;
            *seen = (*seen).max(term);
            newer
        };
        if newer {
            self.evict(|other, _, held| {
                shard_id(other) == shard && held.is_some_and(|held| held.term < term)
            });
        }
    }

    /// Remove every slot nobody else holds for which `stale` says so.
    fn evict(&self, stale: impl Fn(&GroupKey, &Slot, Option<&Tracked>) -> bool) -> usize {
        let mut slots = self.slots.lock();
        let before = slots.slots.len();
        // Only the map's count: anyone else holding the slot is mid
        // operation, and a new slot beside it would be a second tracker.
        slots.slots.retain(|key, slot| {
            Arc::strong_count(&slot.cell) > 1
                || Arc::strong_count(&slot.acks) > 1
                || !slot
                    .cell
                    .try_lock()
                    .is_ok_and(|held| stale(key, slot, held.as_ref()))
        });
        before - slots.slots.len()
    }

    /// Unlock the slot, and drop it if it holds no tracker and nobody else
    /// holds it.
    fn release(&self, key: &GroupKey, guard: OwnedMutexGuard<Option<Tracked>>) {
        let empty = guard.is_none();
        let mut slots = self.slots.lock();
        drop(guard);
        if empty
            && slots.slots.get(key).is_some_and(|slot| {
                Arc::strong_count(&slot.cell) == 1 && Arc::strong_count(&slot.acks) == 1
            })
        {
            slots.slots.remove(key);
        }
    }

    /// Drop the group's tracker here and in the table's registry.
    fn forget(
        &self,
        key: &GroupKey,
        fresh: &FreshGroups,
        guard: &mut OwnedMutexGuard<Option<Tracked>>,
    ) {
        if guard.take().is_some() {
            fresh.groups.write().untrack(&key.group);
        }
    }
}

/// What [`RaftGroups::locked_with`] waits for before it reads the tracker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Await {
    /// Every entry this leader proposed in the term.
    All,
    /// None if the tracker is current, which already holds them, and no
    /// read index while its term is still served; all of them, after a
    /// read index, before a hydrate. Only for an operation whose answer
    /// rests on entries it writes in the tracker's term; one that ends up
    /// writing nothing confirms the term before it answers.
    Own,
}

/// Whether [`RaftGroups::locked_with`] took a read index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Read {
    Index,
    /// The tracker was current in the term still served; nothing confirmed
    /// that no other leader has been elected since.
    Skipped,
}

/// A proposed entry and the tracker that decided it.
#[derive(Clone)]
struct Pending {
    proposed: Proposed,
    cre: CreationToken,
    groups: Arc<RwLock<ShardGroups>>,
}

/// How [`RaftGroups::settle`] came to settle a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Settled {
    Acked,
    Dead,
}

/// How `held`'s group holds its claims now, from the applied table: a
/// switch holds the slot until its `Configure` applies.
fn setting_of(held: &Tracked, group: &str) -> ClaimsSetting {
    held.groups
        .read()
        .table()
        .setting(group)
        .unwrap_or(DEFAULT_CLAIMS)
}

/// The setting to record for `group` as it is created: `new_claims` when it
/// is not the default and the table holds none. The default is what every
/// member folds for a group with no setting, so it needs no entry.
fn setting_for_new(
    groups: &RwLock<ShardGroups>,
    group: &str,
    new_claims: ClaimsSetting,
) -> Option<ClaimsSetting> {
    (new_claims != DEFAULT_CLAIMS && groups.read().table().setting(group).is_none())
        .then_some(new_claims)
}

/// The entries that put `held`'s leader-held claims and counts in the
/// table: one `Claim` per holder, at the longest visibility it has left,
/// rounded up, then one `Attempts` for records delivered and not held.
/// Rounding up only holds a record longer after a change of leader.
fn flush_ops(held: &mut Tracked, now: Instant) -> Vec<GroupOp> {
    type ByHolder = BTreeMap<Option<ClaimHolder>, (Duration, Vec<(u64, u32)>)>;
    let cre = held.cre;
    let mut by_holder = ByHolder::new();
    for claim in held.tracker.standing(now) {
        let holder = claim.holder.map(|(principal, name)| ClaimHolder {
            principal: principal.to_owned(),
            name: name.to_owned(),
        });
        let left = claim.lapses.saturating_duration_since(now);
        let (longest, records) = by_holder.entry(holder).or_default();
        *longest = (*longest).max(left);
        records.push((claim.offset, claim.attempts));
    }
    let mut ops: Vec<GroupOp> = by_holder
        .into_iter()
        .map(|(holder, (longest, records))| GroupOp::Claim {
            cre,
            claims: Claims {
                holder,
                visibility_ms: millis_up(longest),
                records,
            },
        })
        .collect();
    let counts = held.tracker.unheld_counts();
    if !counts.is_empty() {
        ops.push(GroupOp::Attempts {
            cre,
            records: counts,
        });
    }
    ops
}

fn millis_up(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos().div_ceil(1_000_000))
        .unwrap_or(u64::MAX)
        .max(1)
}

/// What acking `offsets` (sorted, distinct) writes: the redrives they finish,
/// each ack neither the cursor's advance nor the table (`in_table`, sorted)
/// already holds, and the advance. A repeated ack writes nothing, and is
/// answered once this term's entries have applied.
fn ack_ops(held: &Tracked, cursor: u64, in_table: &[u64], offsets: &[u64]) -> Vec<GroupOp> {
    let cre = held.cre;
    let advanced = held.tracker.acks_would_advance(offsets);
    let mut ops = Vec::new();
    for &offset in offsets {
        if held.tracker.is_redriven(offset) {
            ops.push(GroupOp::FinishRedrive { cre, offset });
        }
    }
    for &offset in offsets {
        if offset >= cursor
            && advanced.is_none_or(|to| to <= offset)
            && in_table.binary_search(&offset).is_err()
        {
            ops.push(GroupOp::Ack { cre, offset });
        }
    }
    if let Some(to) = advanced {
        ops.push(GroupOp::Advance { cre, to });
    }
    ops
}

/// Whether a poll's answer needs a read index. Skipping one is safe only
/// when the poll wrote an entry bound to the term, whatever it returned.
fn needs_read_index(read: Read, wrote: bool) -> bool {
    read == Read::Skipped && !wrote
}

fn shard_id(key: &GroupKey) -> ShardId {
    (
        key.tenant_id.clone(),
        key.namespace.clone(),
        key.stream.clone(),
        key.shard,
    )
}

fn holder_of(tracker: &GroupTracker, offset: u64) -> Option<ClaimHolder> {
    tracker.holder(offset).map(|(principal, name)| ClaimHolder {
        principal: principal.to_owned(),
        name: name.to_owned(),
    })
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis())
        .unwrap_or(u64::MAX)
        .max(1)
}

fn check_handed_out(tracker: &GroupTracker, offset: u64) -> Result<()> {
    if tracker.handed_out(offset) {
        return Ok(());
    }
    Err(BrokerError::GroupOffsetNotHandedOut {
        offset,
        next: tracker.high_water(),
    })
}

/// A write's error once its entry is proposed. The entry is in the log and
/// may commit, so whatever ended the wait, retrying could write it twice.
fn unsettled(err: BrokerError) -> BrokerError {
    BrokerError::WriteUnsettled {
        timed_out: matches!(err, BrokerError::ProposalsStalled { .. }),
        detail: err.to_string(),
    }
}

impl<C: GroupConsensus> RaftGroups<C> {
    /// Whether the first pass of [`Self::poll_below`] should take the read
    /// index up front. A leader-held group writes no claim entry on a first
    /// delivery, so skipping the read index with [`Await::Own`] would always
    /// throw away that pass and retake the slot with [`Await::All`].
    fn initial_poll_wait(&self, key: &GroupKey) -> Await {
        let leader_held = self.consensus.leading(key).is_some_and(|leading| {
            leading
                .groups
                .read()
                .table()
                .setting(&key.group)
                .unwrap_or(DEFAULT_CLAIMS)
                == ClaimsSetting::Leader
        });
        if leader_held { Await::All } else { Await::Own }
    }
}

#[cfg(test)]
mod tests;
