//! One member of one group: its openraft instance over the shard's log.

use felix_storage::log::Index;
use std::collections::BTreeSet;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use felix_storage::log::Offset;
use felix_storage::raft_copy::{CopyMarks, LogMarkMode, MarkLog};
use felix_storage::raft_log::{FrameStore, MIN_RECLAIM_SEAL_BYTES};
use felix_storage::raft_log::{LogPoint, LogPositions, RaftLog, SnapshotStore, TailBudget};
use felix_storage::waiters::Waiters;
use openraft::entry::EntryPayload;
use openraft::error::{ForwardReason, InitializeError, LinearizableReadError, RaftError};
use openraft::raft::{SnapshotResponse, VoteResponse};
use openraft::storage::{RaftLogReader, Snapshot};
use openraft::type_config::alias::{LogIdOf, VoteOf};
use openraft::vote::RaftLeaderId;
use openraft::{Config, Raft, ReadPolicy, ServerState};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use bytes::Bytes;

use super::backup_hold::{BackupHold, MemberHold};
use super::cache::{Answer, CacheCommand, CacheWatch, MARK_RETRY_MICROS, WatchSignal};
use super::codec::ShardCodec;
use super::commit::{self, Commits, SkipClaim, Skips};
use super::executor::Placed;
use super::install::{self, Incoming, Piece, Unsendable};
use super::lead::{self, Leadership};
use super::lease::{Lease, View};
use super::machine::{self, Cache, Groups, Machine, SnapshotData};
use super::membership::{Target, Told};
use super::network::{
    Addressee, Ask, Beat, Network, RaftReply, RaftRequest, RaftTransport, ReadPoint, Refused,
    Reply, Request, Router, term_of,
};
use super::offset_bucket::OffsetBucket;
use super::propose::{
    self, AckAt, Batch, Clock, Heard, Proposal, Stamper, Unacknowledged, Unstamped, Waiting,
};
use super::reach::{Reach, Refusals};
use super::read_rounds::{ReadRounds, Reading};
use super::runtime::{Admission, FollowerProgress, GroupStatus, OpenError, Role};
use super::ticker::{VoteClock, VoteSaves};
use super::types::{GroupId, MemberId, ShardTypes};
use super::written::Reports;
use crate::ShardKind;
use crate::engine::{CommitError, TermHook, Written};
use crate::peer::Turn;
use placed::Placement;

pub(crate) mod driver;
pub(crate) mod membership;
pub(crate) mod placed;

use driver::MembershipProgress;

/// Why a member a group reached before its rotation does not answer that
/// it is blank. Re-forming the group is an operator command.
pub(super) const REACHED_BEFORE: &str =
    "an earlier copy of this shard held records, so no group forms on it until it is re-formed";

/// How long a purge pass waits for its snapshot before the next pass tries
/// again.
const PURGE_SNAPSHOT_WITHIN: Duration = Duration::from_secs(30);
/// How long a purge pass waits for openraft to drop the log it asked for.
const PURGE_WITHIN: Duration = Duration::from_secs(2);
/// Cache watch replays from the log one group runs at once. Each holds the
/// snapshot's bytes and a restored state, up to two copies of a large
/// cache, so a burst of resumes after a restart queues instead of piling up.
pub(super) const LOG_REPLAYS: usize = 2;

pub(crate) struct Group {
    pub(crate) id: GroupId,
    /// The copy's re-form epoch, fixed while it is open: only a closed copy
    /// takes another. See [`RaftRequest::reform_epoch`].
    pub(crate) reform_epoch: u64,
    pub(crate) member: MemberId,
    raft: Raft<ShardTypes, Machine>,
    /// The member's log, to drain its queued flushes at the stop.
    log: RaftLog<ShardTypes, ShardCodec, FrameStore>,
    /// Where the next stream snapshot is to be written, for a purge.
    purge_at: machine::PurgeAt,
    /// This member's part in a backup's hold on cache snapshots.
    backup_hold: Arc<MemberHold>,
    pace: Arc<Pace>,
    lease: Arc<Lease>,
    /// Empty for a member that started with no vote on disk.
    hold: Hold,
    /// See [`Host::stands_after`].
    stands_after: Option<CancellationToken>,
    /// Carries this member's written position to its leader.
    transport: Arc<dyn RaftTransport>,
    /// The written positions other members told this one.
    reports: Arc<Reports>,
    /// The furthest entry acknowledged on `reports` before its commit,
    /// which a confirmed read must wait to have applied.
    answered: Arc<parking_lot::Mutex<Option<Acked>>>,
    /// The furthest entry acknowledged on the leader lease before its
    /// commit. `answered_point` counts it with `answered`, so a confirmed read
    /// also waits for a lease-acked write to be applied.
    acked_on_lease: parking_lot::Mutex<Option<Acked>>,
    /// The data root's mark log, when the member has one. Its
    /// vouched-unsynced marker is synced before a strict log's unsynced write
    /// is told to a leader or counted here, so a power cut rotates the copy.
    root: Option<MarkLog>,
    /// The brokers on which this group's member refused this one's calls.
    refusals: Arc<Refusals>,
    /// One past the newest term given up by a failed write stepping down or
    /// by a planned transfer, so a term is handed on once.
    stepped_down: AtomicU64,
    /// Shared cold-frame corruption state between the Raft log reader and the
    /// replication network clients (#4019).
    cold_damage: Arc<super::network::ColdDamage>,
    /// One past the newest term in which this leader attempted a leadership
    /// transfer after hitting a damaged cold frame.
    cold_transfer_term: AtomicU64,
    /// What the log holds written and flushed, as the adapter reports it.
    positions: tokio::sync::watch::Receiver<LogPositions>,
    /// Waits on `positions.written` and `positions.flushed`, woken only
    /// once the position reaches theirs.
    written_waiters: Waiters<(u64, Index)>,
    flushed_waiters: Waiters<(u64, Index)>,
    /// What this member has applied, as its state machine reports it.
    commits: tokio::sync::watch::Receiver<Commits>,
    /// Waits on the applied index, woken only once it reaches theirs.
    applied: Waiters<u64>,
    /// What the records the state machine applied had below them that
    /// holds no record.
    skips: Skips,
    /// The member's log, and its first index read live: a purge held only in
    /// memory counts.
    copy: felix_storage::raft_copy::CurrentCopy,
    /// Whether this member leads and the shard is open.
    leadership: Arc<Leadership>,
    /// Set when a group reached an earlier copy of this directory. The
    /// member then never answers that it is blank, so no group forms on it.
    reached_before: AtomicBool,
    /// A cache shard's projection, as this member has applied it.
    cache: Option<Cache>,
    /// The group's stored snapshot, which a resuming cache watch's replay
    /// folds the log from.
    snapshots: SnapshotStore,
    /// Bounds the cache watch replays from the log running at once.
    log_replays: Arc<tokio::sync::Semaphore>,
    /// Watch activity on this member, for the marks that keep every
    /// member of a watched cache shard recording.
    watch_signal: Arc<WatchSignal>,
    /// When this member, leading, last appended a mark, on its clock.
    marked_at: AtomicU64,
    /// A stream shard's consumer groups, as this member has applied them.
    groups: Option<Groups>,
    /// The snapshot a cache shard's member is being sent.
    incoming: Arc<Incoming>,
    /// What a cache shard's leader stamps entries and judges expiry by.
    clock: Clock,
    /// Whether the fleet finalized `raft_snapshot_offsets`, which lets this
    /// member, leading a stream shard, propose the offset-rule marker.
    rule_gate: Option<machine::CarryOffsets>,
    /// Whether the fleet finalized `raft_batch_entries`, which lets this
    /// member, leading a stream shard, propose a publish as one entry. Read
    /// per write; apply never reads it.
    batch_gate: Option<machine::CarryOffsets>,
    /// Whether the fleet finalized `raft_cache_batch_entries`, which lets
    /// this member, leading a cache shard, propose the writes drained
    /// together as one entry. Read per write; apply never reads it.
    cache_batch_gate: Option<machine::CarryOffsets>,
    /// The term this member last proposed the marker in, and when.
    rule_offered: parking_lot::Mutex<Option<(u64, u64)>>,
    #[cfg(test)]
    pub(crate) gate: Arc<propose::Gate>,
    #[cfg(test)]
    pub(crate) apply_hold: Arc<tokio::sync::Mutex<()>>,
    /// Stream batches handed to [`Self::propose`], for tests.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) proposed: AtomicU64,
    /// Each placement transfer this member asked: the term it gave up and
    /// the broker it asked to take over, for tests.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) placed_transfers: parking_lot::Mutex<Vec<(u64, String)>>,
    /// Reads below a floor this leader served on its lease, with no round.
    #[cfg(test)]
    pub(crate) lease_reads: AtomicU64,
    /// The newest target this member was told and the term it was told
    /// in, kept in memory only: after a restart nothing changes until the
    /// control plane speaks again.
    target: tokio::sync::watch::Sender<Option<Told>>,
    /// Where the membership stands against the target, as the driver
    /// reports it.
    progress: Arc<tokio::sync::watch::Sender<MembershipProgress>>,
    /// How far behind a learner may be when it is promoted.
    lag_threshold: u64,
    /// The broker placement names as this group's leader. The member that
    /// leads hands it the leadership.
    preferred: tokio::sync::watch::Sender<Option<placed::Preferred>>,
    placement: Placement,
    placed_budget: Arc<placed::Budget>,
    acked: Arc<AtomicU64>,
    /// Timer checks the group was sent.
    ticks: AtomicU64,
    /// Timer checks the ticker gave up on because the group had not taken
    /// them by the next interval.
    dropped_ticks: AtomicU64,
    /// Whether openraft's own election timer is on. openraft times a
    /// follower out by its fixed election timeout, which an idle leader's
    /// slow heartbeats outlast, so the timer runs only once this member's
    /// pace says its leader is gone. The lock orders the switch with
    /// [`Self::hold_elections`].
    elections: parking_lot::Mutex<bool>,
    /// Waiting in the ticker's queue for a place to stand
    /// (`ticker::Elections`).
    waiting: AtomicBool,
    /// The term this member was first seen leading, and when, on the
    /// runtime's clock. It ages a term no majority has answered yet.
    leads_since: parking_lot::Mutex<Option<(u64, u64)>>,
    /// Set once a timer check finds the group's core gone.
    stopped: AtomicBool,
    /// Set when the registry stops holding this member open, by a close or
    /// the runtime's shutdown. A publish that looked the group up earlier
    /// then refuses as if it had found no group.
    released: AtomicBool,
    /// A stream learner's pull of its re-formed base, at most one at a
    /// time. See [`super::base_pull`].
    base_pull: Arc<super::base_pull::PullState>,
    /// The shard's publish queue, in commit order. Its task starts with the
    /// first publish, so a group that takes none has none.
    proposals: OnceLock<mpsc::UnboundedSender<Proposal>>,
    /// Calls made to openraft for publishes. One carries every batch that
    /// was queued when it was made.
    client_writes: Arc<AtomicU64>,
    /// Cancelled when the member is told to stop. Ends the publish task and
    /// every publisher's wait.
    stop: CancellationToken,
    /// The read-index rounds the shard's reads share.
    reads: Arc<ReadRounds<Round>>,
    /// Reads waiting in [`Self::read_index`]; the router sends heartbeats
    /// alone while there are any.
    reading: Arc<Reading>,
    /// Set once `self.member` has appeared in any membership (open, applied,
    /// installed snapshot, or queried core state), so `removal_basis` does not
    /// confuse a catching-up newcomer replaying pre-addition entries with a
    /// removed member (#3195).
    seen_in_membership: Arc<AtomicBool>,
    /// Deadline (`timers.now() + election_max`) for closing a member that
    /// reopened with a non-empty committed+effective membership omitting
    /// `self.member` and never saw itself in its log (e.g. restarted after
    /// snapshotting past its own removal), provided no leader replicates to it.
    foreign_open_grace_until: Option<u64>,
    /// Where the group's openraft core runs: its group thread, or else the
    /// runtime it was opened on. The publish task starts there, not on the
    /// first publisher's runtime, which may end while the group lives on.
    runtime: tokio::runtime::Handle,
    /// Its place on a group thread, held while the group lives.
    _thread: Option<Placed>,
}

/// The runtime's clock and timers, as a group needs them to say when its
/// next timer check is due.
#[derive(Clone, Copy)]
pub(crate) struct Timers {
    pub(crate) started: tokio::time::Instant,
    pub(crate) tick: u64,
    pub(crate) heartbeat: u64,
    /// [`super::RuntimeConfig::peer_deadline`].
    pub(crate) peer_deadline: Duration,
    pub(crate) idle_heartbeat: u64,
    pub(crate) idle_after: u64,
    pub(crate) election_min: u64,
    pub(crate) election_max: u64,
    pub(crate) lease: u64,
    /// [`super::RuntimeConfig::max_elections_at_once`].
    pub(crate) max_elections_at_once: usize,
    /// [`super::RuntimeConfig::commit_hold`].
    pub(crate) commit_hold: Duration,
}

impl Timers {
    pub(crate) fn now(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    /// A peer that has answered nothing for this long (5 s by default) no
    /// longer holds its leader at the short gap. That is less than the 6-7 s
    /// an idle follower waits, which is the safe side: a follower that still
    /// hears the leader was told the idle gap, so the slow heartbeats reach
    /// it inside its wait. Only one that restarts meanwhile and loses its
    /// first idle heartbeat can stand (docs/per-shard-raft.md, "Idle groups").
    pub(super) fn silent(&self) -> u64 {
        self.election_min + 2 * self.election_max
    }
}

/// How fast a group's timers run: a leader that has sent no entry for
/// `idle_after` heartbeats at the idle interval, and its followers wait
/// longer for it. Shared by the member and its side of the router, which
/// sees what the leader sends and what comes back.
///
/// The rule that keeps a slow leader from being deposed: a follower waits
/// by the gap its leader last told it, and a leader slows down only once
/// every follower has answered a message that named the idle gap. A lost
/// message leaves the leader fast or the follower patient, never a patient
/// leader with an impatient follower. A follower that restarts forgets the
/// gap it was told, so an append it does not take voids its answer. Each
/// append carries a send number, and a follower stores a gap only from an
/// append newer than the one it stored last, so a late append never
/// overwrites a later heartbeat's gap. See `docs/per-shard-raft.md`, "Idle
/// groups".
pub(crate) struct Pace {
    timers: Timers,
    /// When the next timer check can matter, in milliseconds on the
    /// runtime's clock. The ticker skips the group until then.
    due: AtomicU64,
    /// When this member last took an append from its leader or granted a
    /// vote. Either restarts its election timer.
    heard: AtomicU64,
    /// As a follower: the longest its leader said it may stay silent.
    promised: AtomicU64,
    /// When this member last took an append, or [`NEVER`].
    led: AtomicU64,
    /// As a leader: when it last sent an entry to anyone.
    wrote: AtomicU64,
    /// As a leader: the term this member leads and when it was first seen
    /// leading it.
    reign: parking_lot::Mutex<(u64, u64)>,
    peers: parking_lot::Mutex<Vec<Peer>>,
    /// As a leader: the newest entry any append has carried.
    sent: parking_lot::Mutex<Option<LogIdOf<ShardTypes>>>,
    /// As a leader: the number the next append goes out under. It starts
    /// at the wall clock, so a leader that restarts in the same term
    /// numbers its appends above the ones it sent before, unless the clock
    /// stepped back across the restart.
    sends: AtomicU64,
    /// As a follower: the term and number of the append whose gap it
    /// stored last.
    stored: parking_lot::Mutex<(u64, u64)>,
    /// Spreads the members of a group over the idle wait, so they do not
    /// all stand in the same tick.
    jitter: u64,
    /// Vote and pre-vote requests this member sent, and how many of them
    /// are not answered yet. The election bound reads them to see a round
    /// end.
    asks: AtomicU64,
    asks_out: AtomicU64,
    /// The highest term this member sent a real vote request at.
    asked_term: AtomicU64,
    /// Vote saves of this member under way.
    saving: Arc<AtomicU64>,
    /// The shard, for a test's write hold. Here rather than an argument to
    /// the publish task, whose future every member keeps.
    #[cfg(feature = "testing")]
    pub(super) shard: Arc<crate::ShardKey>,
    /// How often the publish task waited on its offset bucket.
    #[cfg(test)]
    pub(super) offsets_paced: AtomicU64,
}

/// A vote or pre-vote request on its way, counted in [`Pace`] until it is
/// answered or given up.
pub(crate) struct Asking<'a>(&'a Pace);

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        self.0.asks_out.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Peer {
    id: MemberId,
    /// The `wrote` this peer answered an idle heartbeat under. It counts
    /// only while `wrote` is still that, so any later entry voids it.
    idle_under: Option<u64>,
    answered: u64,
}

/// An append on its way to a peer, for [`Pace::answered`] or
/// [`Pace::unanswered`]. Exactly one of them must be called for it.
pub(crate) struct Sent {
    pub(crate) gap: u64,
    /// The append's send number. Later sends have higher ones.
    pub(crate) seq: u64,
    wrote: u64,
}

impl Pace {
    pub(super) fn new(timers: Timers, group: &GroupId, member: &MemberId) -> Self {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        (group, member).hash(&mut hasher);
        let now = timers.now();
        Self {
            timers,
            due: AtomicU64::new(0),
            heard: AtomicU64::new(0),
            promised: AtomicU64::new(timers.heartbeat),
            led: AtomicU64::new(NEVER),
            wrote: AtomicU64::new(now),
            reign: parking_lot::Mutex::new((0, 0)),
            peers: parking_lot::Mutex::new(Vec::new()),
            sent: parking_lot::Mutex::new(None),
            sends: AtomicU64::new(wall_clock_nanos()),
            stored: parking_lot::Mutex::new((0, 0)),
            jitter: hasher.finish() % (timers.election_max - timers.election_min).max(1),
            asks: AtomicU64::new(0),
            asks_out: AtomicU64::new(0),
            asked_term: AtomicU64::new(0),
            saving: Arc::default(),
            #[cfg(feature = "testing")]
            shard: Arc::clone(&group.shard),
            #[cfg(test)]
            offsets_paced: AtomicU64::new(0),
        }
    }

    /// Whether an append whose last entry is `last` carries an entry no
    /// append carried before. Only that makes the group busy: a retry to a
    /// member that is down, or a catch-up, sends nothing new, and would
    /// otherwise hold the group at the short gap for as long as it lasts.
    pub(crate) fn new_entries(&self, last: &LogIdOf<ShardTypes>) -> bool {
        let mut sent = self.sent.lock();
        if sent.as_ref().is_some_and(|sent| last <= sent) {
            return false;
        }
        *sent = Some(*last);
        true
    }

    /// The leader is sending `to` an append. The gap it names is the idle
    /// one once no entry has gone out for `idle_after`. `entries` is
    /// whether the append carries a new one ([`Self::new_entries`]).
    pub(crate) fn sending(&self, to: &MemberId, entries: bool) -> Sent {
        let timers = &self.timers;
        if entries {
            // The followers hear the short gap in this message.
            self.wrote();
        }
        // Numbered under the lock, so a later number never names an older
        // `wrote` or a shorter gap under the same `wrote`.
        let mut peers = self.peers.lock();
        let now = timers.now();
        let wrote = self.wrote.load(Ordering::Relaxed);
        if !peers.iter().any(|peer| &peer.id == to) {
            peers.push(Peer {
                id: to.clone(),
                idle_under: None,
                answered: now,
            });
        }
        let gap = match now >= wrote + timers.idle_after {
            true => timers.idle_heartbeat,
            false => timers.heartbeat,
        };
        let seq = self.sends.fetch_add(1, Ordering::Relaxed);
        Sent { gap, seq, wrote }
    }

    /// The leader has an entry to send. An idle group is busy again: the
    /// answers it slowed down on are void and its next heartbeat is due
    /// within the short gap. A publish calls this itself, so a group with
    /// nobody to send to, or nobody reachable, speeds up all the same.
    pub(crate) fn wrote(&self) {
        let timers = &self.timers;
        let now = timers.now();
        self.wrote.store(now, Ordering::Relaxed);
        self.due
            .fetch_min(now + timers.heartbeat, Ordering::Relaxed);
    }

    /// `to` took the append: it now waits by the gap the append named, or
    /// by a later one ([`Self::took`]).
    pub(crate) fn answered(&self, to: &MemberId, sent: &Sent) {
        let timers = &self.timers;
        let now = timers.now();
        if let Some(peer) = self.peers.lock().iter_mut().find(|peer| &peer.id == to) {
            peer.answered = now;
            if sent.gap > timers.heartbeat {
                peer.idle_under = Some(sent.wrote);
            }
        }
    }

    /// `to` did not take the append: it was lost, refused or rejected. The
    /// peer may have restarted and forgotten the idle gap, so the leader
    /// goes back to the short one until it answers again.
    pub(crate) fn unanswered(&self, to: &MemberId) {
        let timers = &self.timers;
        let now = timers.now();
        let mut peers = self.peers.lock();
        let Some(peer) = peers.iter_mut().find(|peer| &peer.id == to) else {
            return;
        };
        peer.idle_under = None;
        // A peer long silent is not waited for (`leader_gap`), so a broker
        // that is down does not keep its groups' leaders fast.
        if now < peer.answered + timers.silent() {
            self.due
                .fetch_min(now + timers.heartbeat, Ordering::Relaxed);
        }
    }

    /// The peers that answered lately: within the time after which a peer
    /// counts as silent, and never less than two idle heartbeats, which an
    /// idle group sends that far apart. A leader of `term` has not heard a
    /// peer's answers from before it led, so the window starts no earlier
    /// than its reign: a peer is not written off for silence this leader
    /// never waited through.
    pub(crate) fn live(&self, term: u64) -> BTreeSet<MemberId> {
        let timers = &self.timers;
        let now = timers.now();
        let reign = {
            let mut reign = self.reign.lock();
            if reign.0 != term {
                *reign = (term, now);
            }
            reign.1
        };
        let silent = timers
            .silent()
            .max(2 * timers.idle_heartbeat + timers.election_min);
        let peers = self.peers.lock();
        let live = peers
            .iter()
            .filter(|peer| now < peer.answered.max(reign) + silent);
        live.map(|peer| peer.id.clone()).collect()
    }

    /// How long a leader waits until its next heartbeat.
    pub(super) fn leader_gap(&self, now: u64) -> u64 {
        let timers = &self.timers;
        let wrote = self.wrote.load(Ordering::Relaxed);
        if timers.idle_heartbeat <= timers.heartbeat || now < wrote + timers.idle_after {
            return timers.heartbeat;
        }
        // A peer long silent no longer holds the leader to the short gap.
        let silent = timers.silent();
        let patient = |peer: &Peer| peer.idle_under == Some(wrote) || now >= peer.answered + silent;
        match self.peers.lock().iter().all(patient) {
            true => timers.idle_heartbeat,
            false => timers.heartbeat,
        }
    }

    /// How long a follower goes unchecked after it hears its leader. At the
    /// short gap that is the shortest election timeout. At the idle gap it
    /// is three of them, so two heartbeats can be lost.
    pub(super) fn follower_wait(&self) -> u64 {
        let timers = &self.timers;
        let promised = self.promised.load(Ordering::Relaxed);
        if promised <= timers.heartbeat {
            return timers.election_min;
        }
        timers
            .election_min
            .max(promised.saturating_mul(3))
            .saturating_add(self.jitter)
    }

    /// This member took an append from its leader, which named `gap`.
    pub(super) fn followed(&self, gap: Option<u64>) {
        let timers = &self.timers;
        let now = timers.now();
        if let Some(gap) = gap {
            self.promised.store(self.held_to(gap), Ordering::Relaxed);
        }
        self.heard.store(now, Ordering::Relaxed);
        self.due
            .store(now.saturating_add(self.follower_wait()), Ordering::Relaxed);
    }

    /// This member took an append of `term` that named `gap` under send
    /// number `seq`. The gap is stored only if the append is newer than the
    /// one whose gap was stored last: the leader may count a later
    /// heartbeat's idle gap as heard, and an older short gap stored after
    /// it would leave this member impatient under a slow leader.
    pub(super) fn took(&self, term: u64, gap: u64, seq: u64) {
        {
            // The gap is written under the lock too, so two appends handled
            // at once cannot store the older one's gap last.
            let mut stored = self.stored.lock();
            if (term, seq) > *stored {
                *stored = (term, seq);
                self.promised.store(self.held_to(gap), Ordering::Relaxed);
            }
        }
        self.followed(None);
        self.led.store(self.timers.now(), Ordering::Relaxed);
    }

    /// An unknown gap is the short one: checked early is safe. The value is
    /// a peer's, so it is held to the longest gap this member would name
    /// itself: no message can make it wait longer.
    fn held_to(&self, gap: u64) -> u64 {
        match gap {
            0 => self.timers.heartbeat,
            gap => gap.min(self.timers.idle_heartbeat),
        }
    }

    /// The leader handed its leadership on: this member counts on it no
    /// longer. If the target never stands, the old leader stands once the
    /// transfer expires, and must not be refused for a leader that is gone.
    pub(super) fn forget_leader(&self) {
        self.led.store(NEVER, Ordering::Relaxed);
    }

    /// Whether this member, as a follower, still counts on the leader it
    /// last took an append from: it would not stand itself yet.
    pub(super) fn follows_live_leader(&self, now: u64) -> bool {
        let led = self.led.load(Ordering::Relaxed);
        led != NEVER && now < led.saturating_add(self.follower_wait())
    }

    /// Whether a leader that a majority answered `acked` ago is still
    /// waited for by its followers. Some may have been told the idle gap
    /// even when the leader is back at the short one.
    pub(super) fn leads_live(&self, acked: Duration) -> bool {
        let timers = &self.timers;
        let wait = timers
            .election_min
            .max(timers.idle_heartbeat.saturating_mul(3));
        (acked.as_millis() as u64) < wait
    }

    /// This member is sending a vote or pre-vote request.
    pub(crate) fn asking(&self) -> Asking<'_> {
        self.asks.fetch_add(1, Ordering::Relaxed);
        self.asks_out.fetch_add(1, Ordering::Relaxed);
        Asking(self)
    }

    /// This member is sending a real vote request at `term`.
    pub(crate) fn asking_at(&self, term: u64) {
        self.asked_term.fetch_max(term, Ordering::Relaxed);
    }

    /// This member granted a vote. Whoever wins starts at the short gap.
    pub(super) fn voted(&self) {
        self.promised
            .store(self.timers.heartbeat, Ordering::Relaxed);
        self.followed(None);
    }
}

/// The vote hold of a member that started with a vote on disk it may have
/// promised a leader on. See `docs/per-shard-raft.md`, "A restarted member
/// grants no vote at first".
#[derive(Default)]
struct Hold {
    /// On the runtime's clock: until then this member takes no vote or
    /// pre-vote request, but for the one below.
    until: u64,
    /// On the runtime's clock: when a member that does not campaign may
    /// first stand. Past `until` by its [`Pace`] jitter, since openraft's
    /// own random deadline falls inside the hold and members held together
    /// would otherwise all stand the moment it ends.
    stands: u64,
    /// Whether the member is ticked inside the hold, so it campaigns at
    /// once: it promised nobody, or no other voter can have taken its
    /// promise. It still grants nobody else until `until`.
    campaigns: bool,
    /// The stored vote, if it was committed and nothing can have replaced
    /// it since. It names the leader this member followed, and that one
    /// candidate is let through once: the promise was made to it. A vote
    /// that is not committed may name a candidate that never led, and
    /// lets nobody through.
    follows: parking_lot::Mutex<Option<VoteOf<ShardTypes>>>,
}

impl Hold {
    /// Whether the candidate asking with `vote` is the leader the stored
    /// vote names. Once: granting replaces the stored vote with one that
    /// is not committed.
    fn lets_through(&self, vote: &VoteOf<ShardTypes>) -> bool {
        let mut follows = self.follows.lock();
        let named = follows
            .as_ref()
            .is_some_and(|stored| stored.leader_id().node_id() == vote.leader_id().node_id());
        if named {
            *follows = None;
        }
        named
    }

    /// openraft is about to take a message that can replace the stored
    /// vote: an append or a snapshot under `vote`, or one that has this
    /// member stand.
    fn vote_may_change(&self, vote: Option<&VoteOf<ShardTypes>>) {
        let mut follows = self.follows.lock();
        if follows.as_ref() != vote {
            *follows = None;
        }
    }
}

/// Timer checks dropped on this broker because a group had not taken one by
/// the next interval, across every group: a label per group would be a label
/// per shard.
pub(super) const DROPPED_TICKS_TOTAL: &str = "felix_broker_raft_dropped_ticks_total";
/// Cache shards whose snapshots a backup held back until their hold reached a
/// bound, by which bound.
pub(super) const BACKUP_HOLDS_ENDED_TOTAL: &str = "felix_broker_raft_backup_holds_ended_total";
/// Gap snapshots a learner refused although it held its re-formed base, by
/// why the base does not match.
pub(super) const HELD_BASE_REFUSALS_TOTAL: &str = "felix_broker_raft_held_base_refusals_total";

/// Counts a timer check that was dropped before the group took it.
pub(super) struct Dropped<'a>(pub(super) Option<&'a AtomicU64>);

impl Drop for Dropped<'_> {
    fn drop(&mut self) {
        if let Some(dropped) = self.0 {
            dropped.fetch_add(1, Ordering::Relaxed);
            metrics::counter!(DROPPED_TICKS_TOTAL).increment(1);
        }
    }
}

/// What one read-index round answered, shared by the reads that joined it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Round {
    /// A majority answered this member as leader of this term.
    Leads {
        term: u64,
        /// The commit index a majority confirmed.
        index: u64,
    },
    /// This member leads but its lease lapsed: ask again after a heartbeat.
    /// The pinned openraft says this to writes only.
    LeaseExpired,
    NotLeader,
    /// No majority answered in time.
    QuorumNotEnough,
    Stopped,
}

/// Runs a future on the caller's task, and finishes it on a task of its
/// own if the caller stops waiting first. An append or vote handed to
/// openraft must still restart the election timer once it is taken, and a
/// task per request would cost a spawn and a wakeup on every append.
struct FinishOnDrop<F: Future<Output: Send> + Send + 'static>(Option<std::pin::Pin<Box<F>>>);

impl<F: Future<Output: Send> + Send + 'static> Future for FinishOnDrop<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        // Out of the slot while it runs, so a panic is not finished again
        // on drop.
        let Some(mut work) = self.0.take() else {
            return std::task::Poll::Pending;
        };
        let polled = work.as_mut().poll(cx);
        if polled.is_pending() {
            self.0 = Some(work);
        }
        polled
    }
}

impl<F: Future<Output: Send> + Send + 'static> Drop for FinishOnDrop<F> {
    fn drop(&mut self) {
        if let Some(work) = self.0.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(work);
        }
    }
}

/// What a member is told and asks of the broker it runs on.
pub(crate) struct Host {
    /// The broker's part in a term of the shard here (`lead.rs`).
    pub(crate) hook: Option<Arc<dyn TermHook>>,
    pub(crate) clock: Clock,
    pub(crate) placement: Placement,
    /// The broker's placement transfers, shared by all its groups.
    pub(crate) placed_budget: Arc<placed::Budget>,
    /// The members the broker's leaders could not send a snapshot to,
    /// shared by all its groups so that an idle member holds none of it.
    pub(crate) unsendable: Arc<Unsendable>,
    /// The highest placement incarnation the broker has heard of.
    pub(crate) acked: Arc<AtomicU64>,
    /// Where a cache shard's member reports its changes for watches.
    pub(crate) cache_changes: Option<Arc<dyn felix_storage::CacheObserver>>,
    /// Until this is cancelled the member votes and replicates but does not
    /// stand, take its old leadership back or take a transfer: its broker
    /// serves no client yet, so a group it led would serve nobody.
    pub(crate) stands_after: Option<CancellationToken>,
    /// See [`machine::CarryOffsets`]. `None` never carries them.
    pub(crate) carry_offsets: Option<machine::CarryOffsets>,
    /// See [`super::GroupRuntime::propose_batch_entries_when`]. `None` never
    /// proposes them.
    pub(crate) batch_entries: Option<machine::CarryOffsets>,
    /// See [`super::GroupRuntime::propose_cache_batch_entries_when`]. `None`
    /// never packs cache writes.
    pub(crate) cache_batch_entries: Option<machine::CarryOffsets>,
    /// See [`super::GroupRuntime::hold_for_backup`].
    pub(crate) backup_hold: Arc<BackupHold>,
    /// The group thread its tasks run on. `None` runs them on the runtime
    /// the group is opened on.
    pub(crate) thread: Option<Placed>,
}

/// [`Pace`]'s mark for a time that has not come yet.
const NEVER: u64 = u64::MAX;

/// Where a leader's send numbers start. Only their order within a term
/// matters, and a restart within one term starts above the last run's.
fn wall_clock_nanos() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_nanos()).unwrap_or(u64::MAX)
        })
}

/// Expired values deleted by one pass of the expiry task.
const EXPIRE_AT_ONCE: usize = 256;

/// How long a leader waits for its offset-rule marker to apply before it
/// proposes another.
const RULE_RETRY_MS: u64 = 10_000;

/// How long a stop waits for the member's queued flushes.
const DRAIN_LIMIT: Duration = Duration::from_secs(5);

impl Group {
    /// Start `member` on `log`. The log decides where the member resumes: an
    /// empty one is a member that has never voted.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open(
        id: GroupId,
        reform_epoch: u64,
        member: MemberId,
        log: FrameStore,
        marks: Option<(CopyMarks, LogMarkMode)>,
        config: Arc<Config>,
        transport: Arc<dyn RaftTransport>,
        timers: Timers,
        host: Host,
        tail_budget: Arc<TailBudget>,
        reach: Arc<Reach>,
        vote_saves: Arc<VoteSaves>,
    ) -> Result<Self, OpenError> {
        let Host {
            hook,
            clock,
            placement,
            placed_budget,
            unsendable,
            acked,
            cache_changes,
            stands_after,
            carry_offsets,
            batch_entries,
            cache_batch_entries,
            backup_hold,
            thread,
        } = host;
        // Leader restore makes a member lead without an election, which a
        // member that may not stand yet must not do either.
        let config = match &stands_after {
            Some(after) if !after.is_cancelled() => Arc::new(Config {
                enable_leader_restore: Some(false),
                ..(*config).clone()
            }),
            _ => config,
        };
        let runtime = thread
            .as_ref()
            .map_or_else(tokio::runtime::Handle::current, |thread| {
                thread.handle().clone()
            });
        let snapshots = snapshot_store(log.dir(), id.shard.kind, log.segment_keys())?;
        let log =
            RaftLog::<ShardTypes, ShardCodec, FrameStore>::on_frames(log, ShardCodec, tail_budget)?;
        let own_saves = Arc::new(AtomicU64::new(0));
        log.time_vote_saves(Arc::new(VoteClock {
            saves: vote_saves,
            timers,
            own: Arc::clone(&own_saves),
        }));
        // A member that has voted may have promised a leader not to vote
        // again for one election timeout, and that promise was in memory.
        // It started after the last message it took, so waiting the
        // timeout out from here covers it. A member with no vote has
        // taken no message and is not held.
        //
        // The vote on disk, not openraft's: at a start openraft demotes
        // its own committed vote in memory.
        let stored = RaftLogReader::read_vote(&mut log.reader()).await?;
        // One whose vote is its own committed one took no later leader's
        // message, so it promised nobody and may stand at once. It still
        // grants nobody else inside the hold, as FelixRaftLease.tla's
        // MayGrant has it.
        let led = stored
            .as_ref()
            .is_some_and(|vote| vote.is_committed() && vote.leader_id().node_id() == &member);
        // A stream shard's state is its log, and a cache shard's is its
        // snapshot plus the log above it. Either way nothing can rebuild
        // what a purge past the snapshot would drop.
        log.purge_within(&snapshots)?;
        // openraft makes these calls on its core: one that outlasts a
        // heartbeat stops the member's heartbeats (#3263).
        log.warn_slow_calls(Duration::from_millis(timers.heartbeat));
        let copy_id = marks.as_ref().map(|(marks, _)| marks.copy());
        let root = marks.as_ref().map(|(marks, _)| marks.mark_log().clone());
        if let Some((marks, mode)) = marks {
            log.mark_with(marks, mode)?;
            log.mark_recovered().await?;
            // For a new leader's own first entry, which no proposal or
            // message carries.
            log.mark_ahead(false, false).await;
        }
        let positions = log.positions();
        let (written_waiters, flushed_waiters) = (log.written_waiters(), log.flushed_waiters());
        let copy = felix_storage::raft_copy::CurrentCopy::new(
            log.frame_store().clone(),
            copy_id,
            log.first_index_reader(),
        );
        let watch_signal = Arc::new(WatchSignal::default());
        let machine::Opened {
            mut machine,
            commits,
            applied,
            skips,
            cache,
            groups,
        } = Machine::open(
            snapshots.clone(),
            id.shard.kind,
            Some(log.frame_store()),
            cache_changes.map(|observer| {
                CacheWatch::new(observer, Arc::clone(&id.shard), Arc::clone(&watch_signal))
            }),
        )
        .await?;
        let rule_gate = carry_offsets.clone();
        if let Some(gate) = carry_offsets {
            machine.carry_offsets_when(gate);
        }
        let backup_hold = machine.hold_for_backup(backup_hold);
        let purge_at = machine.purging(log.reader());
        #[cfg(test)]
        let apply_hold = Arc::clone(&machine.hold);
        let mut pace = Pace::new(timers, &id, &member);
        pace.saving = own_saves;
        let pace = Arc::new(pace);
        let lease = Arc::new(Lease::new(Duration::from_millis(timers.lease)));
        let reports = Arc::new(Reports::new());
        let refusals = Arc::new(Refusals::new(id.clone()));
        let reading = Arc::new(Reading::default());
        log.tolerate_replication_corruption();
        let cold_damage = {
            let log = log.clone();
            Arc::new(super::network::ColdDamage::new(move |index| {
                log.replication_damage_at(index)
            }))
        };
        let network = Network {
            router: Router::new(
                Arc::clone(&transport),
                Arc::clone(&pace),
                Arc::clone(&lease),
                Arc::clone(&reports),
                reach,
                Arc::clone(&refusals),
                reform_epoch,
                Arc::clone(&config),
                unsendable,
            )
            .reading(Arc::clone(&reading)),
            group: id.clone(),
            commit_hold: timers.commit_hold,
            cold_damage: Arc::clone(&cold_damage),
        };
        let seen_in_membership = Arc::new(AtomicBool::new(false));
        machine.track_member_seen(member.clone(), Arc::clone(&seen_in_membership));
        let lag_threshold = config.replication_lag_threshold;
        let started = Raft::new(member.clone(), config, network, log.clone(), machine);
        // Started on its group thread, openraft spawns all its tasks there.
        let started = match &thread {
            // Aborted if this open is dropped, as awaiting it here would be.
            Some(thread) => {
                tokio_util::task::AbortOnDropHandle::new(thread.handle().spawn(started))
                    .await
                    .map_err(|err| OpenError::Raft(err.to_string()))?
            }
            None => started.await,
        };
        let raft = started.map_err(|err| OpenError::Raft(err.to_string()))?;
        // A sole voter's promise binds nobody else, so it stands at once
        // too. The newest set must
        // name this member alone, and the committed one no other voter:
        // while a change down to one voter is not committed, the others
        // still vote. The committed set is empty when the log holds only
        // the group's first set.
        let voter = member.clone();
        let (sole_voter, seen_on_open, foreign_on_open) = raft
            .with_raft_state(move |state| {
                let sets = &state.membership_state;
                let eff_m = sets.effective().membership();
                let com_m = sets.committed().membership();
                let sole = sets.effective().voter_ids().eq([voter.clone()])
                    && sets.committed().voter_ids().all(|id| id == voter);
                let eff_non_empty =
                    eff_m.voter_ids().next().is_some() || eff_m.learner_ids().next().is_some();
                let com_non_empty =
                    com_m.voter_ids().next().is_some() || com_m.learner_ids().next().is_some();
                let has = |m: &crate::raft::types::Membership| {
                    m.voter_ids().chain(m.learner_ids()).any(|id| id == voter)
                };
                let seen = has(eff_m) || has(com_m);
                let foreign = eff_non_empty && com_non_empty && !seen;
                (sole, seen, foreign)
            })
            .await
            .map_err(|err| OpenError::Raft(err.to_string()))?;
        if seen_on_open {
            seen_in_membership.store(true, Ordering::Release);
        }
        let foreign_open_grace_until = (foreign_on_open
            && !seen_in_membership.load(Ordering::Acquire))
        .then(|| timers.now() + timers.election_max);
        let until = timers.now() + timers.election_max;
        let hold = match stored {
            Some(vote) => Hold {
                until,
                stands: until + pace.jitter,
                campaigns: led || sole_voter,
                follows: parking_lot::Mutex::new(Some(vote).filter(|vote| vote.is_committed())),
            },
            None => Hold::default(),
        };
        let stop = CancellationToken::new();
        let leadership = Arc::new(Leadership::new(Arc::clone(&id.shard), hook));
        // Ends on `stop`, or when the group's core is gone.
        runtime.spawn(lead::run(
            Arc::clone(&leadership),
            raft.clone(),
            commits.clone(),
            stop.clone(),
        ));
        Ok(Self {
            id,
            reform_epoch,
            member,
            raft,
            log,
            purge_at,
            backup_hold,
            pace,
            lease,
            hold,
            stands_after,
            transport,
            reports,
            answered: Arc::default(),
            acked_on_lease: parking_lot::Mutex::default(),
            root,
            refusals,
            stepped_down: AtomicU64::new(0),
            cold_damage,
            cold_transfer_term: AtomicU64::new(0),
            positions,
            written_waiters,
            flushed_waiters,
            commits,
            applied,
            skips,
            copy,
            leadership,
            reached_before: AtomicBool::new(false),
            cache,
            snapshots,
            log_replays: Arc::new(tokio::sync::Semaphore::new(LOG_REPLAYS)),
            watch_signal,
            marked_at: AtomicU64::new(0),
            groups,
            incoming: Arc::default(),
            clock,
            rule_gate,
            batch_gate: batch_entries,
            cache_batch_gate: cache_batch_entries,
            rule_offered: parking_lot::Mutex::default(),
            #[cfg(test)]
            gate: Arc::default(),
            #[cfg(test)]
            apply_hold,
            #[cfg(any(test, feature = "testing"))]
            proposed: AtomicU64::new(0),
            #[cfg(any(test, feature = "testing"))]
            placed_transfers: parking_lot::Mutex::default(),
            #[cfg(test)]
            lease_reads: AtomicU64::new(0),
            target: tokio::sync::watch::Sender::default(),
            progress: Arc::default(),
            lag_threshold,
            preferred: tokio::sync::watch::Sender::new(None),
            placement,
            placed_budget,
            acked,
            ticks: AtomicU64::new(0),
            dropped_ticks: AtomicU64::new(0),
            elections: parking_lot::Mutex::new(false),
            waiting: AtomicBool::new(false),
            leads_since: parking_lot::Mutex::new(None),
            stopped: AtomicBool::new(false),
            released: AtomicBool::new(false),
            base_pull: Arc::default(),
            proposals: OnceLock::new(),
            client_writes: Arc::default(),
            stop,
            reads: Arc::default(),
            reading,
            seen_in_membership,
            foreign_open_grace_until,
            runtime,
            _thread: thread,
        })
    }

    /// Start the task that makes this group's membership match its
    /// target while this member leads. It ends on `stop`, or when the
    /// group's core is gone.
    pub(crate) fn drive(self: &Arc<Self>) {
        let timers = &self.pace.timers;
        let placing = placed::Placing::new(
            self.placement.clone(),
            Duration::from_millis(timers.election_min),
            Duration::from_millis(timers.election_min + timers.election_max),
            Arc::clone(&self.placed_budget),
        );
        let mut driver = driver::Driver::new(
            Arc::clone(self),
            self.lag_threshold,
            driver::Retry::default(),
            Arc::clone(&self.progress),
            placing,
        );
        driver.acked = Arc::clone(&self.acked);
        self.runtime.spawn(driver::run(
            driver,
            self.target.subscribe(),
            self.leadership.changes(),
            self.preferred.subscribe(),
            self.log.watch_replication_damage(),
            self.stop.clone(),
        ));
    }

    /// Log cold-frame corruption seen during replication catch-up and, when
    /// another healthy voting member exists past the damaged index, hand
    /// leadership to it so catch-up can proceed from an undamaged copy. With
    /// no other healthy voter (e.g. a 1-copy shard), the leader keeps serving
    /// what it can instead of stopping (#4019).
    async fn on_cold_read_damage(&self, damage: &felix_storage::raft_log::ReplicationDamage) {
        tracing::error!(
            shard = ?self.id.shard,
            member = %self.member,
            index = %damage.index,
            error = %damage.error,
            "a damaged cold frame blocked replica catch-up; keeping leader alive on healthy tail"
        );
        let term = {
            use openraft::async_runtime::watch::WatchReceiver;
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            if metrics.state != ServerState::Leader {
                return;
            }
            metrics.current_term
        };
        let log = self.replication();
        let candidate = self
            .voters()
            .into_iter()
            .filter(|voter| {
                *voter != self.member
                    && self.cold_damage.blocked_for(voter).is_none()
                    && log
                        .matched
                        .get(voter)
                        .is_some_and(|&matched| matched >= damage.index.get())
            })
            .max_by_key(|voter| (log.live.contains(voter), log.matched.get(voter).copied()));
        let Some(to) = candidate else {
            return;
        };
        if self
            .cold_transfer_term
            .fetch_max(term + 1, Ordering::AcqRel)
            > term
        {
            return;
        }
        tracing::warn!(
            shard = ?self.id.shard,
            member = %self.member,
            %to,
            term,
            index = %damage.index,
            "transferring leadership to a healthy voter after hitting a damaged cold frame"
        );
        let _ = self.raft.trigger().transfer_leader(to).await;
    }

    /// Placement names `broker` as this group's leader, `by_operator` when
    /// an operator move did. Returns whether that is new.
    pub(crate) fn prefer(&self, broker: &str, by_operator: bool) -> bool {
        let preferred = placed::Preferred {
            broker: broker.to_owned(),
            by_operator,
        };
        self.preferred.send_if_modified(|held| {
            let new = held.as_ref() != Some(&preferred);
            if new {
                *held = Some(preferred);
            }
            new
        })
    }

    /// The control plane's target for this group, told for `term`. A
    /// newer target replaces the one held, and so does the same version
    /// told in a newer term, or any target told in the term the held "no
    /// target" was. Returns whether it did.
    pub(crate) fn retarget(&self, target: Target, term: u64) -> bool {
        self.target.send_if_modified(|held| {
            let newer = match held.as_ref() {
                None => true,
                Some(Told {
                    target: Some(held),
                    term: held_term,
                }) => (target.version, term) > (held.version, *held_term),
                Some(Told {
                    target: None,
                    term: held_term,
                }) => term >= *held_term,
            };
            if newer {
                *held = Some(Told {
                    target: Some(target),
                    term,
                });
            }
            newer
        })
    }

    /// The control plane holds no target for this group, as of a view fresh
    /// enough for `term`. Kept only for a term newer than the one held, so
    /// the leader of `term` knows no target waits and placement may move it.
    pub(crate) fn untarget(&self, term: u64) -> bool {
        self.target.send_if_modified(|held| {
            let newer = held.as_ref().is_none_or(|held| term > held.term);
            if newer {
                *held = Some(Told { target: None, term });
            }
            newer
        })
    }

    pub(crate) fn membership_progress(&self) -> MembershipProgress {
        self.progress.borrow().clone()
    }

    /// Form the group from its first member set. Every member of the set
    /// calls this with the same set. A member that has already voted or
    /// holds an entry is past this step, and the call does nothing.
    /// Refused while the member's broker may not lead ([`Host::stands_after`]).
    pub(crate) async fn initialize(&self, members: BTreeSet<MemberId>) -> Result<(), String> {
        // Forming a group elects the member that forms it.
        if self.stands_unregistered() {
            return Err("this member's broker has not registered, so it forms no group".into());
        }
        // Each group gets its own copy of the names. A caller forming many
        // groups from one set would otherwise have every group's clones
        // count on the same three allocations, from every thread.
        let members: BTreeSet<MemberId> = members
            .iter()
            .map(|member| MemberId::new(&*member.broker, member.copy))
            .collect();
        match self.raft.initialize(members).await {
            Ok(()) | Err(RaftError::APIError(InitializeError::NotAllowed(_))) => Ok(()),
            Err(err) => Err(err.to_string()),
        }
    }

    /// One timer check: a heartbeat if one is due, and openraft's election
    /// timer turned on, since the member's wait for its leader has run out. Waits while the group's queue is full. A
    /// caller that gives up drops the future, which is counted.
    pub(crate) async fn tick(&self) {
        if self.stopped.load(Ordering::Relaxed) {
            return;
        }
        self.stop_lapsed_recording();
        self.signal_watched();
        // A member that takes no vote does not ask for one, unless it
        // promised nobody. One handed the leadership meanwhile is ticked
        // too: its first tick as leader comes once `Pace::wrote` or
        // `Pace::unanswered` lowers `due` below the hold's end.
        if self.waits_to_stand() && !self.leads() {
            // No end is known for a broker that has not registered, so it
            // is looked at again one election timeout on.
            let due = match self.stands_unregistered() {
                true => self.pace.timers.now() + self.pace.timers.election_min,
                false => self.hold.stands,
            };
            self.pace.due.store(due, Ordering::Relaxed);
            return;
        }
        self.ticks.fetch_add(1, Ordering::Relaxed);
        // Under the election bound the ticker turns a voter's timer on
        // instead. A leader's only election is the one openraft starts when
        // its transfer is not taken, and that one must not wait for a place
        // (`ticker::Elections` only queues followers and candidates).
        if !self.leads() && self.excluded_from_voters() {
            self.hold_elections();
        } else if self.pace.timers.max_elections_at_once == 0 || self.leads() {
            self.allow_elections();
        }
        let mut dropped = Dropped(Some(&self.dropped_ticks));
        // The ticker found a leader's heartbeat due by its own gap, so it
        // is sent whatever openraft's timer says: that timer runs at the
        // peer deadline, which is longer than the gap.
        if self.leads() {
            self.offer_offset_rule();
        }
        let ticked = match self.leads() {
            true => self.raft.trigger().heartbeat().await,
            false => self.raft.trigger().tick().await,
        };
        dropped.0 = None;
        self.pace.due.store(self.next_due(), Ordering::Relaxed);
        if let Err(err) = ticked
            && !self.stopped.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(group = %self.id, member = %self.member, error = %err, "a Raft group stopped and is no longer ticked");
        }
    }

    /// Propose the offset-rule marker, leading a stream shard whose fleet
    /// finalized `raft_snapshot_offsets` and whose applied log holds no
    /// marker yet. Only once the term is open, so the marker follows the
    /// term's blank. A marker that does not commit is offered again after
    /// [`RULE_RETRY_MS`]; a second one that does is a no-op. Apply depends
    /// on the log alone, never on this gate, which members can see change
    /// at different moments.
    fn offer_offset_rule(&self) {
        if self.cache.is_some()
            || self.commits.borrow().switched()
            || !self.rule_gate.as_ref().is_some_and(|gate| gate())
        {
            return;
        }
        let Some(term) = self.leadership.lead().started() else {
            return;
        };
        let now = self.pace.timers.now();
        {
            let mut offered = self.rule_offered.lock();
            if offered.is_some_and(|(at, when)| at == term && now < when + RULE_RETRY_MS) {
                return;
            }
            *offered = Some((term, now));
        }
        tracing::info!(group = %self.id, term, "proposing the offset-rule marker");
        // Its answer is not waited on: the applied log says whether it took.
        let _ = self.send(propose::split_marker(term));
    }

    /// Turn openraft's election timer on: this member's pace has run out,
    /// so openraft decides from here when it stands and when it retries. A
    /// member that heard its leader since the ticker read its due time
    /// keeps the timer off.
    fn allow_elections(&self) {
        let mut on = self.elections.lock();
        if !*on && self.pace.timers.now() >= self.due_at() {
            self.raft.runtime_config().elect(true);
            *on = true;
        }
    }

    /// Whether this member's wait for its leader ran out and it would stand
    /// if the election bound let it: a voter that does not lead, whose
    /// election timer is off.
    pub(crate) fn wants_to_stand(&self) -> bool {
        self.pace.timers.now() >= self.due_at() && self.may_stand(u64::MAX)
    }

    /// Whether this member may still stand, having heard no leader and
    /// granted no vote since `since`.
    pub(crate) fn may_stand(&self, since: u64) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        if self.stopped.load(Ordering::Relaxed)
            || *self.elections.lock()
            || self.pace.heard.load(Ordering::Relaxed) >= since
            || self.waits_to_stand()
            || self.excluded_from_voters()
        {
            return false;
        }
        let state = self.raft.metrics().borrow_watched().state;
        matches!(state, ServerState::Follower | ServerState::Candidate)
    }

    /// A candidate whose real vote requests for its term have not gone out
    /// yet: openraft sends them once its own vote is saved.
    pub(crate) fn saving_its_vote(&self) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        let watched = self.raft.metrics();
        let metrics = watched.borrow_watched();
        // A save of its own vote begins before openraft reports it a
        // candidate, so the counter covers that gap too.
        self.pace.saving.load(Ordering::Relaxed) > 0
            || (metrics.state == ServerState::Candidate
                && metrics.current_term > self.pace.asked_term.load(Ordering::Relaxed))
    }

    /// Its group took writes when this member last heard its leader: the
    /// leader was at the short gap. A member that never had a leader is
    /// not urgent.
    pub(crate) fn urgent(&self) -> bool {
        let pace = &self.pace;
        pace.led.load(Ordering::Relaxed) != NEVER
            && pace.promised.load(Ordering::Relaxed) <= pace.timers.heartbeat
    }

    /// Mark this member as waiting for a place, or as not.
    pub(crate) fn set_waiting(&self, waiting: bool) {
        self.waiting.store(waiting, Ordering::Relaxed);
    }

    /// Let openraft run this member's elections, if it heard no leader and
    /// granted no vote since `since`. Returns whether it did.
    pub(crate) fn arm(&self, since: u64) -> bool {
        if !self.may_stand(since) {
            return false;
        }
        // Read again under the lock that orders it with
        // `hold_elections`, so an append taken meanwhile wins.
        let mut on = self.elections.lock();
        if self.pace.heard.load(Ordering::Relaxed) >= since {
            return false;
        }
        if !*on {
            self.raft.runtime_config().elect(true);
            *on = true;
        }
        true
    }

    /// Whether the election this member was let into is over: it leads,
    /// heard a leader or granted a vote (which turned the timer off), or
    /// stopped.
    pub(crate) fn settled(&self) -> bool {
        self.stopped.load(Ordering::Relaxed) || !*self.elections.lock() || self.leads()
    }

    /// Whether openraft's election timer is on.
    #[cfg(test)]
    pub(crate) fn elections_on(&self) -> bool {
        *self.elections.lock()
    }

    /// Vote and pre-vote requests sent so far, and how many are unanswered.
    pub(crate) fn asks(&self) -> (u64, u64) {
        let pace = &self.pace;
        (
            pace.asks.load(Ordering::Relaxed),
            pace.asks_out.load(Ordering::Relaxed),
        )
    }

    /// A stable order for this member among the ones that came due
    /// together, different on each broker.
    pub(crate) fn order(&self) -> u64 {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        (&self.id, &self.member).hash(&mut hasher);
        hasher.finish()
    }

    /// Turn openraft's election timer off: this member hears a leader, or
    /// voted for one, and its pace times that leader out from now on.
    /// Called after [`Pace::took`] or [`Pace::voted`] has moved the due time.
    pub(crate) fn hold_elections(&self) {
        let mut on = self.elections.lock();
        if *on {
            self.raft.runtime_config().elect(false);
            *on = false;
        }
    }

    /// Whether this member started less than one election timeout ago with
    /// a vote on disk. See `docs/per-shard-raft.md`, "A restarted member
    /// grants no vote at first".
    pub(super) fn holds_votes(&self) -> bool {
        self.pace.timers.now() < self.hold.until
    }

    /// Whether this member is held from standing: it may have promised
    /// another voter, and `Hold::stands` has not come.
    fn waits_to_stand(&self) -> bool {
        self.stands_unregistered()
            || (!self.hold.campaigns && self.pace.timers.now() < self.hold.stands)
    }

    /// Whether this member's broker may not lead yet ([`Host::stands_after`]).
    fn stands_unregistered(&self) -> bool {
        self.stands_after
            .as_ref()
            .is_some_and(|after| !after.is_cancelled())
    }

    /// When the vote hold ends, and this member's jitter.
    #[cfg(test)]
    pub(super) fn hold_and_jitter(&self) -> (u64, u64) {
        (self.hold.until, self.pace.jitter)
    }

    #[cfg(test)]
    pub(super) fn now(&self) -> u64 {
        self.pace.timers.now()
    }

    /// Mark this member as one a group reached an earlier copy of. Called
    /// before the member takes messages.
    pub(super) fn set_reached_before(&self) {
        self.reached_before.store(true, Ordering::Release);
    }

    pub(super) fn reached_before(&self) -> bool {
        self.reached_before.load(Ordering::Acquire)
    }

    /// Whether this group's member on `broker` refused the last call to it.
    pub(crate) fn refused_on(&self, broker: &str) -> bool {
        self.refusals.holds(broker)
    }

    /// If this member leads, retry its members on `broker` now rather than
    /// after openraft's next backoff delay. That broker just answered.
    pub(crate) async fn retry_now(&self, broker: &str) {
        use openraft::async_runtime::watch::WatchReceiver;
        let to: Vec<MemberId> = match &self.raft.metrics().borrow_watched().replication {
            Some(followers) => followers
                .keys()
                .filter(|member| &*member.broker == broker)
                .cloned()
                .collect(),
            None => return,
        };
        if !to.is_empty() {
            let _ = self.raft.trigger().reset_backoff(to).await;
        }
    }

    pub(crate) fn backup_hold(&self) -> &Arc<MemberHold> {
        &self.backup_hold
    }

    /// The size of the log's segments on disk.
    pub(crate) fn log_bytes(&self) -> u64 {
        self.log.frame_store().segment_bytes()
    }

    /// Ask openraft for a snapshot, whatever its policy says. It may be put
    /// off all the same, or lost to a core that is busy.
    pub(crate) async fn snapshot_now(&self) {
        const ASK_WITHIN: Duration = Duration::from_millis(100);
        let _ = tokio::time::timeout(ASK_WITHIN, self.raft.trigger().snapshot()).await;
    }

    /// If this member leads, heartbeat now, whatever its gap.
    pub(crate) async fn heartbeat_now(&self) {
        if self.leads() {
            let _ = self.raft.trigger().heartbeat().await;
        }
    }

    /// Whether this member follows a leader it heard within its wait, or
    /// leads with a majority's answer within its followers' wait.
    fn leader_seems_live(&self) -> bool {
        use openraft::Instant as _;
        use openraft::async_runtime::watch::WatchReceiver;
        let now = self.pace.timers.now();
        if self.pace.follows_live_leader(now) {
            return true;
        }
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let acked = metrics.last_quorum_acked.map(|acked| acked.elapsed());
        metrics.state == ServerState::Leader
            && acked.is_some_and(|acked| self.pace.leads_live(acked))
    }

    /// Whether this member, as leader, is still heard by its group: a
    /// majority answered it within its followers' wait. A term no majority
    /// has answered yet counts from when it was first seen here. openraft
    /// never steps a leader down for a lost majority, so without this a
    /// cut-off leader would serve readers for good. A sole voter needs
    /// nobody.
    fn leads_heard(&self, metrics: &openraft::RaftMetrics<ShardTypes>) -> bool {
        use openraft::Instant as _;
        // Only when the one voter is this member: a leader kept on as a
        // learner beside one voter still needs that voter's answers.
        let mut voters = metrics.membership_config.membership().voter_ids();
        if voters.all(|voter| voter == self.member) {
            return true;
        }
        let now = self.pace.timers.now();
        let mut since = self.leads_since.lock();
        let term = metrics.current_term;
        let first = match *since {
            Some((led, at)) if led == term => at,
            _ => {
                *since = Some((term, now));
                now
            }
        };
        let age = match metrics.last_quorum_acked {
            Some(acked) => acked.elapsed(),
            None => Duration::from_millis(now.saturating_sub(first)),
        };
        self.pace.leads_live(age)
    }

    /// A pre-vote answer that grants nothing, naming this member's vote and
    /// last log id as openraft's own refusal would.
    fn refusal(&self) -> VoteResponse<ShardTypes> {
        use openraft::async_runtime::watch::WatchReceiver;
        let vote = self.raft.metrics().borrow_watched().vote.clone();
        let last = self.raft.data_metrics().borrow_watched().last_log;
        VoteResponse::new(vote, last, false)
    }

    /// One purge pass on a stream shard: write a snapshot at
    /// `P = min(applied, floor - 1)`, on the leader also at or below the
    /// match of every other member that answered lately ([`Pace::live`]),
    /// then drop the log through `P`. Two steps in that order, so the log
    /// never starts above the snapshot. The cap keeps a leader from sending
    /// installs to members that are only behind; safety does not rest on it.
    /// A member that stopped answering is not waited for, so it cannot keep
    /// the leader's disk; it installs the snapshot when it is back. Returns
    /// `P` once the log is purged through it, by this pass or an earlier
    /// one, and `None` while openraft still holds the purge. See `docs/per-shard-raft.md`,
    /// "Purging below the floor".
    pub(crate) async fn purge_below_floor(&self) -> Option<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        if self.id.shard.kind != ShardKind::Stream || self.stopped.load(Ordering::Relaxed) {
            return None;
        }
        let floor = self.log.frame_store().head_trim()?.floor;
        let below = below_floor(self.log.frame_store(), floor)?;
        let metrics = self.raft.metrics().borrow_watched().clone();
        let mut at = metrics.last_applied?.index.min(below);
        if metrics.state == ServerState::Leader {
            let live = self.pace.live(metrics.current_term);
            for (id, matched) in metrics.replication.as_ref()?.iter() {
                if *id != self.member && live.contains(id) {
                    at = at.min(matched.as_ref()?.index);
                }
            }
        }
        let snapshot = metrics.snapshot.map(|id| id.index);
        let purged = metrics.purged.map(|id| id.index);
        match purge_step(snapshot, purged, at) {
            // An earlier pass's purge, which openraft ran late.
            None => return Some(at),
            Some(PurgeStep::SnapshotThenPurge) => {
                if !self
                    .log
                    .frame_store()
                    .purge_frees_record_or_segment(Index::new(at))
                {
                    return None;
                }
                *self.purge_at.lock() = Some(at);
                self.raft.trigger().snapshot().await.ok()?;
                self.raft
                    .wait(Some(PURGE_SNAPSHOT_WITHIN))
                    .metrics(
                        |m| m.snapshot.is_some_and(|snapshot| snapshot.index >= at),
                        "a purge snapshot",
                    )
                    .await
                    .ok()?;
            }
            Some(PurgeStep::Purge) => {}
        }
        self.raft.trigger().purge_log(at).await.ok()?;
        // A leader's openraft holds the purge while a replication stream
        // still reads the range, even one to a member that is down, and runs
        // it on that stream's next answer or error. Report only a purge that
        // ran; a later pass sees one that ran late.
        self.raft
            .wait(Some(PURGE_WITHIN))
            .metrics(
                |m| m.purged.as_ref().is_some_and(|purged| purged.index >= at),
                "a purge",
            )
            .await
            .ok()?;
        Some(at)
    }

    pub(crate) fn leads(&self) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        self.raft.metrics().borrow_watched().state == ServerState::Leader
    }

    /// Wait until at least one other voter holds every entry in this leader's
    /// log, or until this member stops leading or has no other voter.
    pub(crate) async fn wait_follower_caught_up(&self) {
        use openraft::async_runtime::watch::WatchReceiver;
        let caught_up = |metrics: &openraft::RaftMetrics<ShardTypes>| -> bool {
            if metrics.state != ServerState::Leader {
                return true;
            }
            let Some(tail) = metrics.last_log_index else {
                return true;
            };
            let other_voters: Vec<MemberId> = metrics
                .membership_config
                .membership()
                .voter_ids()
                .filter(|voter| *voter != self.member)
                .collect();
            if other_voters.is_empty() {
                return true;
            }
            metrics.replication.as_ref().is_some_and(|replication| {
                other_voters.iter().any(|voter| {
                    replication
                        .get(voter)
                        .and_then(|matched| matched.as_ref())
                        .is_some_and(|id| id.index >= tail)
                })
            })
        };
        let mut watch = self.raft.metrics();
        if caught_up(&watch.borrow_watched()) {
            return;
        }
        while watch.changed().await.is_ok() {
            if caught_up(&watch.borrow_watched()) {
                return;
            }
        }
    }

    /// When a timer check could next find something to do.
    pub(crate) fn due_at(&self) -> u64 {
        self.pace.due.load(Ordering::Relaxed)
    }

    /// When the next timer check can matter, after one was just sent.
    ///
    /// A leader's only timer is its heartbeat, at the short gap or the idle
    /// one. A voter's is its election timeout, which cannot pass until
    /// `election_min` after it last heard its leader, so a follower that
    /// keeps hearing one is never checked. A follower of an idle leader
    /// waits longer ([`Pace::follower_wait`]).
    /// The first check past that time turns openraft's election timer on,
    /// and openraft runs the election from there. Later checks come once a
    /// heartbeat, only so a change of role is seen. A learner
    /// never stands, and is checked only so a change of role is seen.
    fn next_due(&self) -> u64 {
        use openraft::async_runtime::watch::WatchReceiver;
        let pace = &self.pace;
        let Timers {
            tick, election_min, ..
        } = pace.timers;
        let now = pace.timers.now();
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        match metrics.state {
            // One past the interval, so the check lands after the heartbeat
            // is due and not just before it. An entry not yet committed
            // keeps the short gap: it waits on a member that is down, and a
            // heartbeat is what finds that member back and retries it.
            ServerState::Leader => {
                let committed = metrics.local_committed.map(|log_id| log_id.index);
                let gap = match metrics.last_log_index > committed {
                    true => pace.timers.heartbeat,
                    false => pace.leader_gap(now),
                };
                now + gap + 1
            }
            // Past its wait, openraft's own election timer runs the member's
            // elections and retries. The ticker looks again only so a change
            // of role is seen.
            ServerState::Follower | ServerState::Candidate => {
                let heard = pace.heard.load(Ordering::Relaxed);
                let wait = heard.saturating_add(pace.follower_wait());
                // A member waiting for a place to stand is looked at once a
                // heartbeat, like one whose timer is on.
                match *self.elections.lock() || self.waiting.load(Ordering::Relaxed) {
                    true => wait.max(now + pace.timers.heartbeat),
                    false => wait.max(now + tick),
                }
            }
            ServerState::Learner | ServerState::Shutdown => now + election_min,
        }
    }

    /// `beat` is the gap a leader's append named. Taking the append or
    /// granting a vote restarts this member's election timer. `report` is
    /// what the leader asks to be told once the append's entries are written.
    ///
    /// The timer restarts even if the caller stops waiting: openraft
    /// persists the append or vote either way, and a follower that keeps
    /// answering past the sender's deadline would otherwise stand for
    /// election while it still hears its leader. The gap is stored only
    /// if no later append's was ([`Pace::took`]).
    pub(crate) async fn handle(
        self: &Arc<Self>,
        body: Request,
        beat: Beat,
        report: Ask,
        turn: Option<Turn>,
    ) -> Result<Reply, Refused> {
        let group = Arc::clone(self);
        // A granted pre-vote promises nothing, so it leaves the pace alone.
        let pre_vote = matches!(body, Request::PreVote(_));
        FinishOnDrop(Some(Box::pin(async move {
            let term = match &body {
                Request::Append(rpc) => Some(term_of(&rpc.vote)),
                _ => None,
            };
            let reply = group.answer(body, report, turn).await?;
            match (&reply, term) {
                (Reply::Append(Ok(_)), Some(term)) => {
                    group.pace.took(term, beat.gap, beat.seq);
                    group.hold_elections();
                }
                (Reply::Vote(vote), _) if vote.vote_granted && !pre_vote => {
                    group.pace.voted();
                    group.hold_elections();
                }
                _ => {}
            }
            Ok(reply)
        })))
        .await
    }

    /// Answer `body`. When it is an append whose leader asked for a report,
    /// the report goes out as soon as the entries are written. On a log
    /// that fsyncs before it answers, an answer that is ready first says
    /// more, and the report is dropped. A written-commit log answers at the
    /// write, so its answer is the report and nothing else is sent: the
    /// leader counts it ([`Reports::answered`]).
    async fn answer(
        self: &Arc<Self>,
        body: Request,
        report: Ask,
        turn: Option<Turn>,
    ) -> Result<Reply, Refused> {
        use openraft::entry::RaftEntry;
        use openraft::vote::RaftLeaderId;
        let asked = match &body {
            Request::Append(rpc) if report == Ask::Written => rpc.entries.last().map(|last| {
                let last = last.log_id();
                let at = LogPoint {
                    term: last.leader_id.term,
                    index: Index::new(last.index),
                };
                (rpc.vote.leader_id().node_id().clone(), at)
            }),
            _ => None,
        };
        let Some((leader, last)) = asked.filter(|_| !self.log.written_commit()) else {
            return self.dispatch(body, turn).await;
        };
        let answer = self.dispatch(body, turn);
        let tell = self.tell_written(leader, last);
        tokio::pin!(answer, tell);
        let mut told = false;
        loop {
            tokio::select! {
                biased;
                reply = &mut answer => return reply,
                () = &mut tell, if !told => told = true,
            }
        }
    }

    /// Tell `leader` this member's written position once it holds the
    /// leader's entry `last`: the id of the last entry the log has taken,
    /// before its fsync. A log that never gets there says nothing.
    async fn tell_written(&self, leader: MemberId, last: LogPoint) {
        let holds = |at: &LogPositions| {
            let written = at.written;
            written.filter(|at| at.term == last.term && at.index >= last.index)
        };
        let key = (last.term, last.index);
        let waited = self.written_waiters.wait_for(&self.positions, key, holds);
        let Ok(at) = waited.await else {
            return;
        };
        // Before the report leaves. Without the marker a power cut here would
        // keep the storage id, and the leader would go on counting a record
        // this copy lost.
        if let Some(root) = &self.root
            && let Err(err) = root.vouch_unsynced().await
        {
            tracing::debug!(group = %self.id, error = %err, "no written report: its marker did not sync");
            return;
        }
        let deadline = self.pace.timers.peer_deadline;
        let request = RaftRequest {
            group: self.id.clone(),
            reform_epoch: self.reform_epoch,
            to: leader,
            beat: Beat::default(),
            report: Ask::Nothing,
            deadline,
            body: Request::Written {
                from: self.member.clone(),
                at,
            },
        };
        // A lost report costs nothing but the early acknowledgement: the
        // leader counts silence as not written and waits for the commit.
        let _ = tokio::time::timeout(deadline, self.transport.send(request)).await;
    }

    /// `turn`, on an append that carries entries, is its place among its
    /// leader's: it goes to openraft once the ones before it are answered.
    async fn dispatch(&self, body: Request, turn: Option<Turn>) -> Result<Reply, Refused> {
        let stopped = |reason: String| {
            let member = Addressee {
                group: self.id.clone(),
                to: self.member.clone(),
            };
            Refused::Stopped(Box::new(member), reason)
        };
        // A term-0 pre-vote is the question a group is formed on.
        if let Request::PreVote(rpc) = &body
            && rpc.vote.leader_id.term == 0
            && self.reached_before()
        {
            return Err(stopped(REACHED_BEFORE.to_string()));
        }
        // openraft refuses a pre-vote only within its own lease of
        // `election_max` (2 s), which lapses just before each idle
        // heartbeat. A member that still counts on a live leader refuses it
        // for as long as it would wait for that leader itself. The refusal
        // is a real answer, so the candidate keeps the broker counted as
        // reachable and still learns a higher term or a longer log.
        if let Request::PreVote(_) = &body
            && self.leader_seems_live()
        {
            return Ok(Reply::Vote(self.refusal()));
        }
        let held = self.holds_votes();
        let asks = match &body {
            Request::Vote(rpc) => !(held && self.hold.lets_through(&rpc.vote)),
            Request::PreVote(_) => true,
            // Anything else openraft takes may replace the stored vote. A
            // cache snapshot is handed over at its last piece, below.
            Request::Append(rpc) => {
                self.hold.vote_may_change(Some(&rpc.vote));
                false
            }
            Request::TransferLeader(_) => {
                self.hold.vote_may_change(None);
                self.pace.forget_leader();
                false
            }
            Request::Snapshot { .. }
            | Request::Written { .. }
            | Request::ReadIndex
            | Request::ReadPoint
            | Request::Watched
            | Request::BasePull { .. } => false,
        };
        if held && asks {
            // Dropped, not refused: the candidate asks again at its next
            // timeout.
            return Err(Refused::Unreachable(format!(
                "{} of {} has just started and takes no vote yet",
                self.member, self.id
            )));
        }
        // The lease is given up before openraft sees a message it takes,
        // or on the answer, before that leaves. A pre-vote changes no
        // vote and gives nothing up.
        match body {
            Request::Append(rpc) => {
                self.lease.named(term_of(&rpc.vote));
                let entries = !rpc.entries.is_empty();
                // The turn is held until openraft answers, so the next
                // append from this leader reaches openraft after this one.
                // A slow follower's flushes then run one after another.
                if let Some(turn) = &turn {
                    turn.wait().await;
                }
                // Here, off the Raft core, so a slow marker sync does not
                // stop this member's core. Inside the turn, so appends
                // still reach openraft in order.
                if entries && self.log.marks_due(true, true) {
                    let (mut trim, mut headers) = (false, false);
                    for entry in &rpc.entries {
                        if let EntryPayload::Normal(command) = &entry.payload {
                            trim |= command.trim.is_some();
                            headers |= command.headers.is_some()
                                || (command.packed >= 2
                                    && felix_storage::segment::frame::packed_has_headers(
                                        &command.payload,
                                        command.packed,
                                    ));
                        }
                    }
                    if self.log.marks_due(trim, headers) {
                        self.log.mark_ahead(trim, headers).await;
                    }
                }
                let answer = self.raft.append_entries(rpc).await;
                drop(turn);
                // A member that took entries is no longer blank: a base it
                // pulled must not replace them.
                if entries && matches!(answer, Ok(Ok(_))) {
                    self.base_pull.abandon();
                }
                answer
                    .map(Reply::Append)
                    .map_err(|err| stopped(err.to_string()))
            }
            Request::Vote(rpc) => {
                let answer = self.raft.vote(rpc).await;
                let answer = answer.map_err(|err| stopped(err.to_string()))?;
                // The vote this member holds now: the candidate's if it
                // granted, and still its own if it refused.
                self.lease.named(term_of(&answer.vote));
                Ok(Reply::Vote(answer))
            }
            Request::PreVote(rpc) => self
                .raft
                .pre_vote(rpc)
                .await
                .map(Reply::Vote)
                .map_err(|err| stopped(err.to_string())),
            Request::Snapshot {
                vote,
                meta,
                data_len,
                offset,
                data,
            } => {
                use openraft::async_runtime::watch::WatchReceiver;
                // Before the outvoted check: the sender's term ends the
                // ones below it either way, and an outvoted sender's term
                // is never above this member's, so its lease is untouched.
                self.lease.named(term_of(&vote));
                // A sender this member has outvoted is told so before any
                // of its snapshot is kept.
                let mine = self.raft.metrics().borrow_watched().vote.clone();
                if vote < mine {
                    return Ok(Reply::Snapshot(SnapshotResponse::new(mine)));
                }
                let piece = self.incoming.take(&vote, &meta, data_len, offset, &data);
                match piece.map_err(Refused::Unreachable)? {
                    Piece::More => {
                        if offset == 0 && self.incoming.watch() {
                            self.drop_incoming_when_idle();
                        }
                        Ok(Reply::Snapshot(SnapshotResponse::new(vote)))
                    }
                    Piece::Whole(snapshot) if self.id.shard.kind == ShardKind::Stream => {
                        let bytes = Bytes::from(snapshot);
                        let mut installable = stream_installable(&meta, &bytes, None);
                        if installable.is_err() {
                            let held = self.held_base().await;
                            installable = stream_installable(&meta, &bytes, held);
                            match (held, &installable) {
                                (None, Err(_)) => self.pull_base(&meta, &bytes),
                                (Some(held), Err(why)) => {
                                    self.held_base_refused(held, &meta, &bytes, why).await;
                                }
                                _ => {}
                            }
                        }
                        if let Err(why) = installable {
                            tracing::error!(group = %self.id, member = %self.member, upto = ?meta.last_log_id, "refused a snapshot: {why}");
                            return Err(Refused::NoSnapshots(Box::new(Addressee {
                                group: self.id.clone(),
                                to: self.member.clone(),
                            })));
                        }
                        let snapshot = SnapshotData {
                            bytes,
                            restored: None,
                        };
                        self.hold.vote_may_change(Some(&vote));
                        // Before the install, so a pull finishing under it
                        // never signals a base to adopt over it.
                        self.base_pull.abandon();
                        self.raft
                            .install_full_snapshot(vote, Snapshot { meta, snapshot })
                            .await
                            .map(Reply::Snapshot)
                            .map_err(|err| stopped(err.to_string()))
                    }
                    Piece::Whole(snapshot) => {
                        // openraft takes a snapshot the state machine cannot
                        // restore as a storage failure and stops the member,
                        // so one this build cannot read (a newer format, a
                        // bad sender) is refused here and the member keeps
                        // running behind.
                        // The state parsed here is the one installed, so
                        // the bytes are read once.
                        let bytes = Bytes::from(snapshot);
                        let restored = match machine::restore(
                            bytes.clone(),
                            meta.last_log_id.is_some(),
                        )
                        .await
                        {
                            Ok(restored) => restored,
                            Err(err) => {
                                tracing::warn!(group = %self.id, member = %self.member, upto = ?meta.last_log_id, error = %err, "refused a snapshot this member cannot read");
                                return Err(Refused::Unreachable(format!(
                                    "a snapshot this member cannot read: {err}"
                                )));
                            }
                        };
                        let snapshot = SnapshotData {
                            bytes,
                            restored: Some(Box::new(restored)),
                        };
                        self.hold.vote_may_change(Some(&vote));
                        self.raft
                            .install_full_snapshot(vote, Snapshot { meta, snapshot })
                            .await
                            .map(Reply::Snapshot)
                            .map_err(|err| stopped(err.to_string()))
                    }
                }
            }
            Request::TransferLeader(_) if self.stands_unregistered() => Err(Refused::Unreachable(
                "this member's broker has not registered, so it takes no leadership".to_string(),
            )),
            Request::TransferLeader(req) => self
                .raft
                .handle_transfer_leader(req)
                .await
                .map(Reply::TransferLeader)
                .map_err(|err| stopped(err.to_string())),
            // Kept whatever this member's role is now: the count checks the
            // term on the log id, not when the report came.
            Request::Written { from, at } => {
                self.reports.heard(from, at);
                Ok(Reply::Written)
            }
            Request::ReadIndex => Ok(Reply::ReadIndex {
                index: self.point_for_follower().await.map(|point| point.end),
            }),
            Request::ReadPoint => Ok(Reply::ReadPoint {
                point: self.point_for_follower().await,
            }),
            Request::Watched => {
                self.mark_watched();
                Ok(Reply::Watched)
            }
            Request::BasePull {
                from,
                start,
                max_bytes,
                max_count,
            } => self.serve_base(&from, start, max_bytes, max_count).await,
        }
    }

    /// Start pulling this copy's re-form base, refused with the snapshot
    /// `bytes`, from the snapshot's voters. Off the apply path, and never two
    /// at once: the snapshot comes again while one runs. Once the base is
    /// staged, [`Self::base_staged`] tells the runtime to reopen the member,
    /// so the open adopts it.
    fn pull_base(
        &self,
        meta: &openraft::type_config::alias::SnapshotMetaOf<ShardTypes>,
        bytes: &[u8],
    ) {
        let Ok(snapshot) = super::stream_snapshot::StreamSnapshot::decode(bytes) else {
            return;
        };
        let floor = super::base_pull::pull_floor(&snapshot);
        let voters: Vec<MemberId> = meta
            .last_membership
            .membership()
            .voter_ids()
            .filter(|voter| *voter != self.member)
            .collect();
        let source = super::base_pull::TransportSource {
            transport: Arc::clone(&self.transport),
            group: self.id.clone(),
            reform_epoch: self.reform_epoch,
            from: self.member.clone(),
            deadline: Duration::from_millis(self.pace.timers.election_max),
        };
        let dir = self.log.frame_store().dir().to_path_buf();
        let config = self.log.frame_store().config();
        super::base_pull::spawn(
            &self.runtime,
            Arc::clone(&self.base_pull),
            source,
            voters,
            dir,
            config,
            floor,
            self.stop.clone(),
            format!("{} of {}", self.member, self.id),
        );
    }

    /// What this member's log holds of its copy's latest re-form base, when
    /// it ends exactly at the base's last entry in the base's term. A learner
    /// holds that once it has adopted a pulled base.
    async fn held_base(&self) -> Option<HeldBase> {
        let dir = self.log.frame_store().dir().to_path_buf();
        let base =
            felix_common::blocking::spawn(move || felix_storage::raft_copy::latest_base(&dir))
                .await
                .ok()?
                .ok()??;
        let last = base.base_last?;
        // Below what openraft is shown: an adopted base is hidden from it
        // until this install.
        let entries = self
            .log
            .reader()
            .base_page(
                Index::new(last.index),
                Index::new(last.index.saturating_add(2)),
            )
            .await
            .ok()?;
        let [entry] = entries.as_slice() else {
            return None;
        };
        if entry.log_id.index != last.index || entry.log_id.leader_id.term != last.term {
            return None;
        }
        held_base_in(self.log.frame_store(), last.index, base.first_index)
    }

    /// The gap snapshot was refused although this copy holds a base, which
    /// no later snapshot of this epoch will match either. Logged and
    /// counted, rate-limited; once refused long enough the base is dropped
    /// at the next open so a pull runs again, a bounded number of times per
    /// epoch with a growing wait. See `docs/per-shard-raft.md`, "A new
    /// member of a re-formed group".
    async fn held_base_refused(
        &self,
        held: HeldBase,
        meta: &openraft::type_config::alias::SnapshotMetaOf<ShardTypes>,
        bytes: &[u8],
        why: &str,
    ) {
        let reason = held_refusal(held, meta, bytes);
        metrics::counter!(HELD_BASE_REFUSALS_TOTAL, "reason" => reason).increment(1);
        let (refused_for, warn, check) = self.base_pull.held_refused();
        if warn {
            tracing::warn!(group = %self.id, member = %self.member, reason, refused_secs = refused_for.as_secs(), "a learner holding its re-formed base cannot install the gap snapshot: {why}");
        }
        if !check {
            return;
        }
        let dir = self.log.frame_store().dir().to_path_buf();
        let first_index = held.first_index;
        let asked = felix_common::blocking::spawn(move || {
            felix_storage::raft_copy::request_discard(&dir, first_index, refused_for)
        })
        .await;
        match asked {
            Ok(Ok(felix_storage::raft_copy::BaseDiscard::Requested(n))) => {
                tracing::warn!(group = %self.id, member = %self.member, reason, discards = n, "dropping the held re-formed base so the learner pulls it again");
                self.base_pull.discard();
            }
            Ok(Ok(felix_storage::raft_copy::BaseDiscard::Exhausted)) => {
                if self.base_pull.exhausted() {
                    tracing::warn!(group = %self.id, member = %self.member, reason, discards = felix_storage::raft_copy::MAX_BASE_DISCARDS, "gave up copying the re-formed base for this epoch: the gap snapshot never installed over it ({why}); the member stays a learner");
                }
            }
            Ok(Ok(felix_storage::raft_copy::BaseDiscard::Wait)) => {}
            Ok(Err(err)) => {
                tracing::warn!(group = %self.id, member = %self.member, error = %err, "could not ask to drop the held re-formed base");
            }
            Err(err) => {
                tracing::warn!(group = %self.id, member = %self.member, error = %err, "could not ask to drop the held re-formed base");
            }
        }
    }

    /// True once this copy must close and open again: its re-form base is
    /// staged whole for the open to adopt, or the base it holds is to be
    /// dropped.
    pub(crate) fn base_staged(&self) -> bool {
        self.base_pull.staged()
    }

    /// Seal snapshots installed from now on under `keys`.
    pub(crate) fn begin_sealing(&self, keys: felix_storage::encryption::SegmentKeys) {
        self.snapshots.set_keys(keys);
    }

    /// A chunk of this copy's re-form base for the learner `from`. Read
    /// from the log alone, so it waits on no apply, publish or flush.
    async fn serve_base(
        &self,
        from: &MemberId,
        start: u64,
        max_bytes: u32,
        max_count: u32,
    ) -> Result<Reply, Refused> {
        if self.id.shard.kind != ShardKind::Stream {
            return Err(Refused::Unreachable(
                "only a stream group serves a base".into(),
            ));
        }
        let dir = self.log.frame_store().dir().to_path_buf();
        let base =
            felix_common::blocking::spawn(move || felix_storage::raft_copy::latest_base(&dir))
                .await
                .map_err(|err| Refused::Unreachable(err.to_string()))?
                .map_err(|err| Refused::Unreachable(err.to_string()))?;
        // The oldest entry on disk, not the log's first index: a re-formed
        // voter's purged id sits at the gap's end, with the base below it.
        let disk = self.log.frame_store().clone();
        let floor = move |last: u64| base_floor(&disk, last);
        let disk = self.log.frame_store().clone();
        let start_of = move |index: u64| {
            disk.start_of(Index::new(index))
                .map_err(|err| err.to_string())
        };
        let mut reader = self.log.reader();
        let chunk = super::base_pull::serve(
            &mut reader,
            floor,
            start_of,
            base,
            start,
            max_bytes,
            max_count,
        )
            .await
            .map_err(|why| {
                tracing::warn!(group = %self.id, member = %self.member, learner = %from, start, "refused a base pull: {why}");
                Refused::Unreachable(why)
            })?;
        Ok(Reply::Base {
            floor: chunk.floor,
            entries: chunk.entries,
            start: chunk.start,
        })
    }

    /// Queue `batch` behind every batch queued before it and answer where
    /// it landed, once its records are as far as `batch.ack` asks, or at
    /// its apply when `heard` says so.
    ///
    /// The batch is queued by the call, not by the first poll of what it
    /// returns. Dropping that future takes nothing back: the batch is still
    /// written if this member leads, and the batches behind it keep their
    /// place. An error is an unknown outcome and must not be retried as if
    /// nothing was written.
    ///
    /// A cache shard takes no batch: its entries are commands stamped by
    /// its publish task, and a raw record would fail to apply on every
    /// member.
    /// Queue `batch` with the proposer, dropping `hold` once it is written on
    /// this leader's log, refused, lost, or stopped.
    pub(crate) fn propose_holding<H: Send + 'static>(
        &self,
        batch: Batch,
        heard: Heard,
        hold: H,
    ) -> impl Future<Output = Result<Written, Unacknowledged>> + Send + use<H> {
        #[cfg(any(test, feature = "testing"))]
        self.proposed.fetch_add(1, Ordering::Relaxed);
        let whole = self.batch_entries();
        let split = match self.cache {
            Some(_) => Err(propose::not_a_stream()),
            None => propose::split(batch, whole).map(|(proposal, mut waiting)| {
                waiting.heard = heard;
                (proposal, waiting)
            }),
        };
        self.queue_holding(split, hold)
    }

    /// Queue consumer-group writes, each an encoded
    /// [`felix_broker::GroupEntry`], appended together at consecutive
    /// indexes only while this member leads `term`. A cache shard has no
    /// groups and refuses them.
    ///
    /// An `Err` here means the write never reached the proposer, so nothing
    /// was appended; the future's errors come after it may have been.
    pub(crate) fn propose_group(
        &self,
        entries: Vec<Bytes>,
        timestamp_micros: u64,
        term: u64,
    ) -> Result<impl Future<Output = Result<Written, Unacknowledged>> + Send + use<>, CommitError>
    {
        let split = match self.cache {
            Some(_) => Err(propose::not_a_stream()),
            None => propose::split_group(entries, timestamp_micros, term),
        };
        // The gate answers as a write whose append is not known, without
        // sending it.
        #[cfg(test)]
        let gated = self
            .gate
            .unknown_groups
            .load(std::sync::atomic::Ordering::Relaxed)
            .then(propose::unknown);
        #[cfg(not(test))]
        let gated: Option<CommitError> = None;
        let acknowledged = match gated {
            Some(unknown) => Err(unknown),
            None => Ok(self.acknowledge(self.send(split)?)),
        };
        Ok(async move { acknowledged?.await })
    }

    /// A stream shard's consumer groups, as this member has applied them.
    pub(crate) fn groups(&self) -> Option<Groups> {
        self.groups.clone()
    }

    fn queue(
        &self,
        split: Result<(Proposal, Waiting), CommitError>,
    ) -> impl Future<Output = Result<Written, Unacknowledged>> + Send + use<> {
        self.queue_holding(split, ())
    }

    fn queue_holding<H: Send + 'static>(
        &self,
        split: Result<(Proposal, Waiting), CommitError>,
        hold: H,
    ) -> impl Future<Output = Result<Written, Unacknowledged>> + Send + use<H> {
        let acknowledged = self
            .send(split)
            .map(|waiting| self.acknowledge_holding(waiting, hold));
        async move { acknowledged?.await }
    }

    /// Hand a split write to the proposer.
    fn send(
        &self,
        split: Result<(Proposal, Waiting), CommitError>,
    ) -> Result<Waiting, CommitError> {
        if self.stop.is_cancelled() {
            return Err(propose::stopped());
        }
        let (proposal, waiting) = split?;
        let queued = self.proposer().send(proposal);
        queued.map(|()| waiting).map_err(|_| propose::stopped())
    }

    /// The answer to a write [`Self::send`] queued.
    fn acknowledge(
        &self,
        waiting: Waiting,
    ) -> impl Future<Output = Result<Written, Unacknowledged>> + Send + use<> {
        self.acknowledge_holding(waiting, ())
    }

    fn acknowledge_holding<H: Send + 'static>(
        &self,
        waiting: Waiting,
        hold: H,
    ) -> impl Future<Output = Result<Written, Unacknowledged>> + Send + use<H> {
        let positions = self.positions.clone();
        let flushed = self.flushed_waiters.clone();
        let leading = self.leadership.watch(&self.raft);
        let stop = self.stop.clone();
        propose::acknowledged_holding(waiting, hold, positions, flushed, leading, stop)
    }

    /// The member's copy, for deciding whether a kept copy of an earlier
    /// rotation is still needed.
    pub(crate) fn current_copy(&self) -> &felix_storage::raft_copy::CurrentCopy {
        &self.copy
    }

    /// Why the member's core stopped, if it stopped on a storage error.
    pub(crate) fn storage_failure(&self) -> Option<String> {
        use openraft::async_runtime::watch::WatchReceiver;
        match &self.raft.metrics().borrow_watched().running_state {
            Err(openraft::error::Fatal::StorageError(err)) => Some(err.to_string()),
            // A callback outside the guard (save_vote, save_committed) panicked.
            Err(openraft::error::Fatal::Panicked) => Some("raft core panicked".to_owned()),
            _ => None,
        }
    }

    /// Note that the registry no longer holds this member open. Called
    /// under the registry's lock, so it is set before anyone else can open
    /// the shard again.
    pub(crate) fn release(&self) {
        self.released.store(true, Ordering::Release);
    }

    /// Whether the registry still holds this member open: what a lookup
    /// of the shard would find.
    pub(crate) fn held(&self) -> bool {
        !self.released.load(Ordering::Acquire)
    }

    /// Cancelled when the member is shut down.
    pub(crate) fn stopped(&self) -> CancellationToken {
        self.stop.clone()
    }

    /// Where this group's tasks run: its group thread, or the runtime it
    /// was opened on.
    pub(crate) fn runtime(&self) -> &tokio::runtime::Handle {
        &self.runtime
    }

    /// The commit table as the state machine publishes it.
    pub(crate) fn commits(&self) -> tokio::sync::watch::Receiver<Commits> {
        self.commits.clone()
    }

    /// Hold the skip counts of the records about to be proposed. See
    /// [`Skips`].
    pub(crate) fn claim_skips(&self) -> SkipClaim {
        self.skips.claim(&self.commits)
    }

    /// One past the last offset this member knows committed. It moves when the
    /// state machine applies an entry, so it never passes the commit index,
    /// on a leader or a follower. See [`Commits::read_bound`].
    pub(crate) fn read_bound(&self) -> u64 {
        self.commits.borrow().read_bound()
    }

    /// See [`Commits::records_end`].
    pub(crate) fn records_end(&self, end: u64) -> u64 {
        self.commits.borrow().records_end(end)
    }

    /// Wait until `written` is committed: the commit index has passed it
    /// and the entry there has the term it was written at.
    pub(crate) fn await_commit(
        &self,
        written: Written,
        timeout: Duration,
    ) -> impl Future<Output = Result<(), CommitError>> + Send + use<> {
        self.await_commit_within(written, Some(timeout))
    }

    /// [`Self::await_commit`] with no deadline: only the commit, a lost
    /// leadership or the member's stop ends it.
    pub(crate) fn await_commit_within(
        &self,
        written: Written,
        timeout: Option<Duration>,
    ) -> impl Future<Output = Result<(), CommitError>> + Send + use<> {
        commit::committed(
            written,
            self.commits.clone(),
            self.applied.clone(),
            self.leadership.watch(&self.raft),
            self.stop.clone(),
            timeout,
        )
    }

    /// Wait until a `Quorum` write may be acknowledged. With `AckAt::Flushed`
    /// that is its commit in Raft (`watch_commit_progress`), before the state
    /// machine applies it. With `AckAt::Written` it is the commit or a
    /// majority of the voters having written it, whichever is first. The
    /// written count acknowledges and does nothing else: the commit index
    /// and the read bound do not move on it. Both record `answered` before
    /// returning so read barriers wait for the apply.
    pub(crate) fn await_quorum(
        &self,
        written: Written,
        ack: AckAt,
        timeout: Duration,
    ) -> impl Future<Output = Result<(), CommitError>> + Send + use<> {
        let commit = self.await_commit(written, timeout);
        // Either early answer is tracked by entry index; a write rebuilt from
        // an offset does not know its index and waits for apply.
        let early = Acked::of(written);
        let reports = Arc::clone(&self.reports);
        if ack == AckAt::Written && early.is_some() {
            // Here, not in the arm below: the commit is polled first and
            // can win before that arm ever runs.
            reports.want();
        }
        let answered = Arc::clone(&self.answered);
        let raft = self.raft.clone();
        let me = self.member.clone();
        let root = self.root.clone();
        async move {
            let Some(early) = early else {
                return commit.await;
            };
            let majority = async {
                match ack {
                    AckAt::Written => {
                        // The written count includes this leader's own unsynced write,
                        // so the marker syncs before the count is read. In this arm, so
                        // a slow sync holds up neither the commit nor the timeout.
                        if let Some(root) = &root
                            && root.vouch_unsynced().await.is_err()
                        {
                            std::future::pending::<()>().await;
                        }
                        reports.majority(&raft, &me, early.at).await;
                    }
                    AckAt::Flushed => {
                        let mut progress = raft.watch_commit_progress();
                        let reached = progress
                            .wait_until(|at| {
                                at.as_ref().is_some_and(|id| {
                                    id.index >= early.at.index.get()
                                        || **id.committed_leader_id() > early.at.term
                                })
                            })
                            .await;
                        let committed_in_term = reached.ok().flatten().is_some_and(|id| {
                            id.index >= early.at.index.get()
                                && **id.committed_leader_id() == early.at.term
                        });
                        if !committed_in_term {
                            std::future::pending::<()>().await;
                        }
                    }
                }
            };
            tokio::select! {
                biased;
                // First, so a member that no longer leads is refused even
                // with a majority's reports or a commit in hand.
                committed = commit => committed,
                () = majority => {
                    // Before the caller is told, so a read that starts
                    // after the answer waits for this entry.
                    early.raise(&mut answered.lock());
                    Ok(())
                }
            }
        }
    }

    /// Confirm by a read-index round that this member still leads `term`,
    /// the term it had open before the reader took its value. The term
    /// open now is not enough: a member deposed and elected again since
    /// the read is open in a later term, and its value can miss what the
    /// leader in between committed.
    ///
    /// A majority that does not answer is a timeout, and so is a lapsed
    /// lease: neither says another leader exists, and neither closes the
    /// shard. Ok only once this member has applied the read index and
    /// still has `term` open, so a value the reader takes after this
    /// returns has every answered write.
    pub(crate) async fn confirm_read(&self, term: u64) -> Result<(), CommitError> {
        let patience = Duration::from_millis(self.pace.timers.election_max);
        let deadline = tokio::time::Instant::now() + patience;
        let point = self.confirmed_point(term).await?;
        let unanswered = CommitError::TimedOut {
            what: "read",
            timeout: patience,
        };
        self.applied_through(point, deadline, unanswered).await?;
        // The wait can outlast the term: a member deposed during it still
        // applies the index as a follower.
        if self.started_term() != Some(term) {
            return Err(CommitError::LeadershipLost {
                what: "read",
                detail: "the shard closed while the read waited for its apply",
            });
        }
        Ok(())
    }

    /// Wait, with no read-index round, until this member has applied every
    /// write of `term` committed or answered here before the call. Only for
    /// a reader whose answer rests on a write of its own proposed in `term`
    /// and answered once applied: that write proves the term, so nothing
    /// here does. Refused once `term` is not the one open.
    pub(crate) async fn applied_own_term(&self, term: u64) -> Result<(), CommitError> {
        use openraft::async_runtime::watch::WatchReceiver;
        let lost = |detail| CommitError::LeadershipLost {
            what: "read",
            detail,
        };
        if self.started_term() != Some(term) {
            return Err(lost("this broker does not have the shard open in the term"));
        }
        let committed = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            metrics.local_committed.map(|id| id.index)
        };
        let committed = match committed {
            Some(index) => self.point_at(index)?,
            None => ReadPoint::default(),
        };
        let point = committed.max(self.answered_point(term));
        let patience = Duration::from_millis(self.pace.timers.election_max);
        let timed_out = CommitError::TimedOut {
            what: "read",
            timeout: patience,
        };
        self.applied_through(point, tokio::time::Instant::now() + patience, timed_out)
            .await?;
        if self.started_term() != Some(term) {
            return Err(lost("the shard closed while the read waited for its apply"));
        }
        Ok(())
    }

    /// Before this member serves a read that could start below a head
    /// trim's floor. A follower asks the leader for a read index and waits
    /// until it has applied it, so a trim answered before the read began is
    /// in its log and its floor applies (or is pending) here too. A leader
    /// runs its own read-index round, [`Group::confirm_read`]: a leader cut
    /// off from a successor that trimmed has not heard of the trim, and the
    /// round is what tells it that it was deposed.
    ///
    /// Every refusal is retryable: no leader known, no answer in time, the
    /// index not applied within `election_max` of the start, or a leader
    /// too old to answer a stream's follower, which must serve the read
    /// itself.
    pub(crate) async fn read_barrier(&self) -> Result<(), ReadRefused> {
        use openraft::async_runtime::watch::WatchReceiver;
        let leader = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            (metrics.state != ServerState::Leader).then(|| metrics.current_leader.clone())
        };
        let Some(leader) = leader else {
            let Some(term) = self.started_term() else {
                return Err(ReadRefused::Settling(
                    "this member leads but has not opened its term",
                ));
            };
            if let Some(point) = self.leased_point(term) {
                return self
                    .lease_read(term, point)
                    .await
                    .map_err(ReadRefused::Settling);
            }
            return self.confirm_read(term).await.map_err(|_| {
                ReadRefused::Settling("a majority did not confirm this member still leads")
            });
        };
        let Some(leader) = leader.filter(|leader| *leader != self.member) else {
            return Err(ReadRefused::Settling("this member knows no leader"));
        };
        let patience = Duration::from_millis(self.pace.timers.election_max);
        let deadline = tokio::time::Instant::now() + patience;
        let request = RaftRequest {
            group: self.id.clone(),
            reform_epoch: self.reform_epoch,
            to: leader,
            beat: Beat::default(),
            report: Ask::Nothing,
            deadline: patience,
            // Every entry of a cache group takes an offset, so the older
            // message still says enough, and a leader of any build answers.
            body: match self.cache {
                Some(_) => Request::ReadIndex,
                None => Request::ReadPoint,
            },
        };
        let asked = tokio::select! {
            biased;
            () = self.stop.cancelled() => {
                return Err(ReadRefused::Settling("the member stopped"));
            }
            asked = tokio::time::timeout_at(deadline, self.transport.send(request)) => asked,
        };
        let point = match asked {
            Ok(Ok(RaftReply(Reply::ReadPoint { point: Some(point) }))) => point,
            Ok(Ok(RaftReply(Reply::ReadIndex { index: Some(end) }))) if self.cache.is_some() => {
                ReadPoint { index: 0, end }
            }
            Ok(Ok(_)) => return Err(ReadRefused::Settling("the leader gave no read index")),
            Ok(Err(Refused::Predates(_))) => return Err(ReadRefused::OnLeader),
            Ok(Err(_)) | Err(_) => {
                return Err(ReadRefused::Settling("the leader did not answer in time"));
            }
        };
        let timed_out = CommitError::TimedOut {
            what: "read",
            timeout: patience,
        };
        self.applied_through(point, deadline, timed_out)
            .await
            .map_err(|_| ReadRefused::Settling("the read index was not applied in time"))
    }

    /// The read index of `term` with no round, while this member holds its
    /// leader lease for `term` ([`Group::admit_local_ack`]). The lease is
    /// shorter than `election_max` by the clock drift bound, so no voter
    /// that answered within it grants a successor a vote yet: no other
    /// leader exists and every answered trim is in this log. That rests on
    /// the clocks drifting no more than `clock_drift_ppm` (see
    /// `docs/per-shard-raft.md`, "Head trims").
    fn leased_point(&self, term: u64) -> Option<ReadPoint> {
        use openraft::async_runtime::watch::WatchReceiver;
        self.admit_local_ack(term).ok()?;
        // Read after the check: a commit index seen before it could be of
        // a term already over.
        let committed = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            metrics.local_committed.map(|id| id.index)
        };
        // A log that cannot say where the entry ends leaves the read to a
        // round, which fails it the same way.
        let committed = match committed {
            Some(index) => self.point_at(index).ok()?,
            None => ReadPoint::default(),
        };
        let answered = self.answered_point(term);
        #[cfg(test)]
        self.lease_reads.fetch_add(1, Ordering::Relaxed);
        Some(committed.max(answered))
    }

    /// Wait to apply `point` from [`Group::leased_point`], then check the
    /// term is still open, as [`Group::confirm_read`] does.
    async fn lease_read(&self, term: u64, point: ReadPoint) -> Result<(), &'static str> {
        let patience = Duration::from_millis(self.pace.timers.election_max);
        let timed_out = CommitError::TimedOut {
            what: "read",
            timeout: patience,
        };
        self.applied_through(point, tokio::time::Instant::now() + patience, timed_out)
            .await
            .map_err(|_| "the read index was not applied in time")?;
        if self.started_term() != Some(term) {
            return Err("the shard closed while the read waited for its apply");
        }
        Ok(())
    }

    /// What a follower that asks must have applied before it reads, `None`
    /// when this member cannot say.
    async fn point_for_follower(&self) -> Option<ReadPoint> {
        self.confirmed_point(self.started_term()?).await.ok()
    }

    /// What a reader of `term` must have applied: the read index, or past
    /// it a write of `term` already answered ([`Group::answered_point`]).
    /// Shared by this leader's reads and its followers'.
    async fn confirmed_point(&self, term: u64) -> Result<ReadPoint, CommitError> {
        let point = self.read_index(term).await?;
        Ok(point.max(self.answered_point(term)))
    }

    /// The committed entry at `index` as a read point, its end as this
    /// member's log counts it. Every member counts the same offsets for the
    /// same entries, so a follower can wait for a point its leader read.
    /// See [`end_after`].
    fn point_at(&self, index: u64) -> Result<ReadPoint, CommitError> {
        let end = end_after(self.log.frame_store(), &self.commits.borrow(), index).ok_or(
            CommitError::LeadershipLost {
                what: "read",
                detail: "this member could not read where the read index ends in its log",
            },
        )?;
        Ok(ReadPoint { index, end })
    }

    /// The offset after the entry at `index` in this member's log, or
    /// `None` when the log cannot say. See [`end_after`].
    pub(super) fn offset_after_entry(&self, index: u64) -> Option<u64> {
        end_after(self.log.frame_store(), &self.commits.borrow(), index)
    }

    /// The last write of `term` a publisher was told was taken,
    /// on a written majority or on this leader's lease, before its commit.
    /// A read that starts after that answer waits for the entry: it commits
    /// unless this member stops leading `term`, and then the read fails.
    fn answered_point(&self, term: u64) -> ReadPoint {
        let ours = |mark: Option<Acked>| {
            mark.filter(|mark| mark.at.term == term)
                .map_or_else(ReadPoint::default, |mark| ReadPoint {
                    index: mark.at.index.get(),
                    end: mark.end,
                })
        };
        ours(*self.answered.lock()).max(ours(*self.acked_on_lease.lock()))
    }

    /// What a reader must have applied before it reads: through the
    /// leader's commit index when a majority confirmed that this member
    /// still leads `term`. `confirm_read` then waits for the apply, bounded
    /// by `election_max` from its start; the cache read waits under the
    /// caller's deadline.
    async fn read_index(&self, term: u64) -> Result<ReadPoint, CommitError> {
        let lost = |detail| CommitError::LeadershipLost {
            what: "read",
            detail,
        };
        match self.started_term() {
            Some(open) if open == term => {}
            Some(_) => return Err(lost("the shard was opened again after the read began")),
            None => return Err(lost("this broker does not have the shard open")),
        }
        let timers = self.pace.timers;
        let patience = Duration::from_millis(timers.election_max);
        let started = tokio::time::Instant::now();
        // The error names how long the read waited.
        let unanswered = || CommitError::TimedOut {
            what: "read",
            timeout: started.elapsed().min(patience),
        };
        let mut deadline = started + patience;
        // A majority answers a round within a lease or is not there. Held to
        // the election timeout instead, a leader cut off from every peer
        // keeps each group call waiting that long before it can refuse.
        let round_limit = Duration::from_millis(timers.lease.max(timers.heartbeat)).min(patience);
        // A round that found no majority may have sent its last heartbeat
        // too late to hear the answer. One peer deadline past the first
        // round covers that answer and still refuses a cut-off leader early.
        let unanswered_by = started + round_limit + timers.peer_deadline;
        let mut current_limit = round_limit;
        let mut widened = false;
        let _waiting = self.reading.enter();
        loop {
            let raft = self.raft.clone();
            let stop = self.stop.clone();
            let entered = self.reads.enter(
                &self.runtime,
                current_limit,
                Round::QuorumNotEnough,
                move || read_round(raft.clone(), stop.clone()),
            );
            // A read that arrives during a round waits for the next one too,
            // so the bound is on the wait, not on one round.
            let round = tokio::select! {
                biased;
                () = self.stop.cancelled() => return Err(propose::stopped()),
                round = tokio::time::timeout_at(deadline, entered.answer()) => match round {
                    Ok(Some(round)) => round,
                    // The task asking rounds ended without an answer. A new
                    // read starts a new task.
                    Ok(None) => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    Err(_) => return Err(unanswered()),
                },
            };
            match round {
                Round::Leads { term: leads, index } if leads == term => {
                    return self.point_at(index);
                }
                Round::Leads { .. } => {
                    return Err(lost(
                        "this broker leads a later term than the read began in",
                    ));
                }
                Round::LeaseExpired => {}
                Round::QuorumNotEnough => {
                    let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if left <= round_limit {
                        // No headroom past a normal round: keep the fast
                        // cut-off cap and ordinary heartbeat retry.
                        deadline = deadline.min(unanswered_by);
                    } else if widened {
                        return Err(unanswered());
                    } else {
                        let wait_until = unanswered_by.min(deadline);
                        match probe_slow_majority(&self.raft, &self.stop, wait_until).await {
                            Probe::Answered => {
                                let left =
                                    deadline.saturating_duration_since(tokio::time::Instant::now());
                                if left.is_zero() {
                                    return Err(unanswered());
                                }
                                // A majority answered slowly after the first round timed out:
                                // allow one widened retry using the remaining `election_max`
                                // budget, since the retry queues behind the probe heartbeat
                                // on openraft's replication stream (#3080).
                                widened = true;
                                current_limit = left;
                                continue;
                            }
                            Probe::NotLeader => {
                                return Err(lost("this broker does not lead the shard"));
                            }
                            Probe::Stopped => return Err(propose::stopped()),
                            Probe::TimedOut => return Err(unanswered()),
                        }
                    }
                }
                Round::NotLeader => return Err(lost("this broker does not lead the shard")),
                Round::Stopped => return Err(propose::stopped()),
            }
            // The leader is still the leader. Ask for a heartbeat, wait for
            // a majority to answer it, and ask again.
            if tokio::time::Instant::now() >= deadline {
                return Err(unanswered());
            }
            let _ = self.raft.trigger().heartbeat().await;
            let answered = lead::quorum_answered(&self.raft);
            let again = Duration::from_millis(timers.heartbeat);
            let _ = tokio::time::timeout(again, answered).await;
        }
    }

    /// Wait until this member has applied every entry through `point`. A
    /// write can be answered after it commits but before it is applied
    /// here, and a value taken before then would miss it. `timed_out` once
    /// `deadline` passes.
    async fn applied_through(
        &self,
        point: ReadPoint,
        deadline: tokio::time::Instant,
        timed_out: CommitError,
    ) -> Result<(), CommitError> {
        let applied = self.applied.wait_for(&self.commits, point.end, |commits| {
            commits.applied_through(point).then_some(())
        });
        tokio::select! {
            biased;
            () = self.stop.cancelled() => Err(propose::stopped()),
            waited = tokio::time::timeout_at(deadline, applied) => match waited {
                Ok(Ok(_)) => Ok(()),
                // The state machine is gone with the member.
                Ok(Err(_)) => Err(propose::stopped()),
                Err(_) => Err(timed_out),
            },
        }
    }

    /// A transfer of leadership away from this member is about to start.
    /// Gives up the lease and closes the shard for the rest of the term
    /// this member leads, before it returns that term. `None` if it leads
    /// none.
    pub(crate) async fn transfer_starting(&self) -> Option<u64> {
        self.transfer_starting_in(None).await
    }

    /// [`Self::transfer_starting`], and nothing is given up unless the
    /// term this member leads is `only`, when one is named.
    pub(super) async fn transfer_starting_in(&self, only: Option<u64>) -> Option<u64> {
        // Asked of the core, in the queue a transfer request goes through.
        let leads = self.raft.with_raft_state(move |state| {
            let leads = state.server_state == ServerState::Leader;
            let term = state.vote_ref().leader_id().term();
            (leads && only.is_none_or(|only| only == term)).then_some(term)
        });
        let leads = leads.await.ok().flatten();
        if let Some(term) = leads {
            self.lease.void_through(term);
        }
        self.leadership.transfer_starting(leads)
    }

    /// [`Self::transfer_starting_in`] for a planned transfer. While the
    /// shard is still open, the host first writes what it holds only in
    /// memory for the term (a consumer group's leader-held claims), giving
    /// up after `within`. Its guard is dropped once the term is closed, so
    /// nothing the host serves between the hand-over and the close goes
    /// unwritten. `None`, and nothing for the caller to ask, if the term
    /// was already given up by [`Self::step_down_in`]. See
    /// `docs/group-claims-design.md`, "Leader change".
    pub(super) async fn hand_over_and_close(
        &self,
        only: Option<u64>,
        within: Duration,
    ) -> Option<u64> {
        let term = only.or(self.leadership.lead().term);
        let handing = term.and_then(|term| {
            self.leadership
                .handing_over(term, tokio::time::Instant::now().into_std() + within)
        });
        let guard = match handing {
            Some(handing) => Some(handing.await),
            None => None,
        };
        // Taken as `step_down_in` takes it: a flush whose outcome is unknown
        // steps down and asks a successor itself, and a write failing after
        // this transfer must not ask another. Either way one ask per term.
        if let Some(term) = term
            && self
                .stepped_down
                .fetch_max(term + 1, std::sync::atomic::Ordering::AcqRel)
                > term
        {
            return None;
        }
        let closed = self.transfer_starting_in(only).await;
        drop(guard);
        closed
    }

    /// Hand this member's leadership to `to`. The host hands over the
    /// term, then the lease is given up and the shard closed before
    /// openraft is asked. Returns the term given up, or `None` if this
    /// member leads none, and then nothing is asked.
    pub(crate) async fn transfer(&self, to: MemberId) -> Option<u64> {
        let within = Duration::from_millis(self.pace.timers.election_min);
        let term = self.hand_over_and_close(None, within).await?;
        // A core that has stopped has nothing to hand over.
        let _ = self.raft.trigger().transfer_leader(to).await;
        Some(term)
    }

    /// Whether a write of `term` may be acknowledged on this member's log
    /// alone: it leads `term`, a majority answered a message it handed off
    /// less than one lease ago (or its newest membership has it as the
    /// only voter), it is a voter of that membership, it has not given the
    /// term up, and it was not suspended since.
    pub(crate) fn admit_local_ack(&self, term: u64) -> Result<(), CommitError> {
        use openraft::Instant as _;
        use openraft::async_runtime::watch::WatchReceiver;
        let view = || {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            let leads = metrics.state == ServerState::Leader;
            // openraft's effective membership is the newest one appended, but
            // metrics publish it once per core loop (which can be long under
            // load), so a change that adds a voter ends this at the next
            // flush. Safe: the next membership
            // still needs this member's vote, and voting voids the lease.
            let voters = metrics.membership_config.membership().get_joint_config();
            let sole = matches!(voters.as_slice(), [only] if only.len() == 1 && only.contains(&self.member));
            let voter = voters.iter().all(|set| set.contains(&self.member));
            View {
                leads: leads.then(|| metrics.vote.leader_id().term()),
                acked: metrics.last_quorum_acked.map(|acked| acked.elapsed()),
                sole,
                voter,
            }
        };
        self.lease.admit(term, view).map_err(propose::lost)
    }

    /// [`Self::admit_local_ack`] for `written`, which once admitted is
    /// noted before the caller answers on it, as `await_quorum` notes a
    /// written majority.
    /// A write rebuilt from an offset is refused, since its mark needs the
    /// entry's index.
    pub(crate) fn admit_local_ack_of(&self, written: Written) -> Result<(), CommitError> {
        let acked = Acked::of(written).ok_or_else(|| propose::lost(propose::NO_INDEX))?;
        self.admit_local_ack(written.generation)?;
        acked.raise(&mut self.acked_on_lease.lock());
        Ok(())
    }

    /// The term this member serves the shard in (`lead.rs`): the one a
    /// write is taken at.
    pub(crate) fn open_term(&self) -> Option<u64> {
        self.leadership.lead().served()
    }

    /// The term this member leads with its blank entry committed, served or
    /// still getting ready (`lead.rs`). Reads and the engine's own entries
    /// go by it: they need the committed log, not the broker's stream.
    pub(crate) fn started_term(&self) -> Option<u64> {
        self.leadership.lead().started()
    }

    #[cfg(test)]
    pub(crate) fn offsets_paced(&self) -> u64 {
        self.pace.offsets_paced.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn marked_at(&self) -> u64 {
        self.marked_at.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn watcher_looks(&self) -> u64 {
        self.leadership.looks.load(Ordering::Relaxed)
    }

    fn proposer(&self) -> &mpsc::UnboundedSender<Proposal> {
        let timers = self.pace.timers;
        self.proposals.get_or_init(|| {
            let (queue, queued) = mpsc::unbounded_channel();
            // Ends on `stop`, or when this group and its queue are dropped.
            let run = propose::run(
                self.raft.clone(),
                Arc::clone(&self.pace),
                queued,
                self.stop.clone(),
                Arc::clone(&self.client_writes),
                propose::Lease {
                    length: Duration::from_millis(timers.election_max),
                    again: Duration::from_millis(timers.heartbeat),
                },
                self.cache.clone().map(|cache| Stamper {
                    #[cfg(test)]
                    gate: Arc::clone(&self.gate),
                    cache,
                    leadership: Arc::clone(&self.leadership),
                    clock: Arc::clone(&self.clock),
                    last: 0,
                }),
                Box::new(propose::ProposeLog {
                    store: self.log.frame_store().clone(),
                    raft_log: self.log.clone(),
                    positions: self.log.positions(),
                    bucket: OffsetBucket::new(tokio::time::Instant::now()),
                }),
            );
            #[cfg(test)]
            let run = propose::Polled {
                run: Box::pin(run),
                gate: Arc::clone(&self.gate),
            };
            self.runtime.spawn(run);
            queue
        })
    }

    /// Whether this member may propose several records as one entry: see
    /// [`Self::batch_gate`].
    fn batch_entries(&self) -> bool {
        self.batch_gate.as_ref().is_some_and(|gate| gate())
    }

    /// Whether this member may propose several cache writes as one entry:
    /// see [`Self::cache_batch_gate`].
    fn cache_batch_entries(&self) -> bool {
        self.cache_batch_gate.as_ref().is_some_and(|gate| gate())
    }

    fn cache_group(&self) -> Result<&Cache, CommitError> {
        self.cache.as_ref().ok_or(CommitError::LeadershipLost {
            what: "cache request",
            detail: "the shard is not a cache shard",
        })
    }

    /// Stamp `writes`, commit them in order and return once this member
    /// has applied them. Nothing is written unless it has the shard open.
    async fn cache_commit(
        &self,
        writes: Vec<Unstamped>,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.cache_group()?;
        let queued = self.queue(propose::split_cache(writes, self.cache_batch_entries()));
        let committed = async {
            // `told` keeps a refusal made before the append distinct, so the
            // caller can answer it as safe to send again.
            let written = queued.await.map_err(propose::Unacknowledged::told)?;
            // The state machine folds an entry in before it publishes it.
            self.await_commit(written, timeout).await
        };
        // A packed write is answered at its apply, inside `queue`, which
        // never comes without a majority: the deadline covers that wait too.
        tokio::time::timeout(timeout, committed)
            .await
            .unwrap_or(Err(CommitError::TimedOut {
                what: "batch",
                timeout,
            }))
    }

    /// Commit `command` and return what it answered when it was first
    /// applied, so a retry gets the first answer. A put with a `ttl`
    /// (microseconds, zero for none) expires that long after its stamp.
    ///
    /// [`Answer::Forgotten`] means the request is below its producer's
    /// floor and its answer is gone: it was applied by an earlier entry, or
    /// a later entry of the same producer (a higher floor, a retire) dropped
    /// the answer before this read. Either way it was applied once, provided
    /// the caller follows the floor rule: a request's `floor` is the lowest
    /// sequence the producer has no answer for, never higher, and a retire's
    /// is one past the producer's last sequence once every request has its
    /// answer. A floor past an unanswered request turns that request into
    /// Forgotten without applying it.
    pub(crate) async fn cache_write(
        &self,
        command: CacheCommand,
        ttl: u64,
        timeout: Duration,
    ) -> Result<Answer, CommitError> {
        let cache = self.cache_group()?;
        let request = match &command {
            CacheCommand::Put { request, .. }
            | CacheCommand::Delete { request, .. }
            | CacheCommand::Add { request, .. } => Some(*request),
            CacheCommand::Expire { .. } | CacheCommand::Retire { .. } | CacheCommand::Watched => {
                None
            }
        };
        self.cache_commit(vec![Unstamped { command, ttl }], timeout)
            .await?;
        let answer = request.and_then(|request| {
            let cache = cache.read();
            cache.answer(request.producer, request.sequence)
        });
        Ok(answer.unwrap_or(Answer::Forgotten))
    }

    /// Returns once this member is known to lead and has applied
    /// everything committed when a majority said so. A read of its state
    /// taken then misses no acknowledged write.
    async fn cache_fresh(
        &self,
        deadline: tokio::time::Instant,
        timeout: Duration,
    ) -> Result<&Cache, CommitError> {
        let cache = self.cache_group()?;
        let lost = CommitError::LeadershipLost {
            what: "read",
            detail: "this broker does not have the shard open",
        };
        let term = self.started_term().ok_or(lost)?;
        let point = self.read_index(term).await?;
        let applied = self.applied.wait_for(&self.commits, point.end, |commits| {
            commits.applied_through(point).then_some(())
        });
        tokio::select! {
            biased;
            () = self.stop.cancelled() => Err(propose::stopped()),
            applied = applied => applied.map(|_| cache).map_err(|_| propose::stopped()),
            () = tokio::time::sleep_until(deadline) => Err(CommitError::TimedOut {
                what: "read",
                timeout,
            }),
        }
    }

    /// A cache watch's live edge on this member, one past the last entry
    /// applied, and every value `keep` takes below it, read under one hold
    /// of the state's lock. `None` in a stream shard's group.
    pub(crate) fn cache_watch_point(
        &self,
        keep: &dyn Fn(&str) -> bool,
    ) -> Option<(u64, Vec<(String, super::cache::Watched)>)> {
        let cache = self.cache.as_ref()?;
        self.watch_signal.saw();
        self.signal_watched();
        let state = cache.read();
        Some((state.applied() + 1, state.watched_entries(keep)))
    }

    /// A resuming cache watch's live edge on this member and every kept
    /// change in `[from, edge)` that `keep` takes, read under one hold of
    /// the state's lock. The changes are `None` when some from `from` on are
    /// no longer kept. `None` in a stream shard's group.
    pub(crate) fn cache_replay(
        &self,
        from: u64,
        keep: &dyn Fn(&str) -> bool,
    ) -> Option<(u64, Option<Vec<super::cache::Change>>)> {
        let cache = self.cache.as_ref()?;
        self.watch_signal.saw();
        self.signal_watched();
        // Record from the edge, read under the same lock, so a resume at or
        // past it is a replay even when the mark it just asked for lands
        // before the handler would read the edge again.
        let mut state = cache.write();
        state.watch_ended((self.clock)());
        Some((state.applied() + 1, state.recent_since(from, keep)))
    }

    /// Every change in `[from, tail)` that `keep` takes, folded from the
    /// log above the stored snapshot, for a resume [`Self::cache_replay`]
    /// kept no changes for. `tail` is the edge that call read. `None` when
    /// the snapshot covers `from` or the read failed: the watch is then
    /// resnapshotted.
    pub(crate) async fn cache_replay_from_log(
        &self,
        from: u64,
        tail: u64,
        keep: &(dyn Fn(&str) -> bool + Sync),
    ) -> Option<Vec<super::cache::Change>> {
        self.cache.as_ref()?;
        // Answered from the covered index alone, so a resnapshot neither
        // reads the file nor waits behind a replay.
        if self
            .snapshots
            .covered_end()
            .is_some_and(|(_, end)| end > from)
        {
            return None;
        }
        // Waiting, not failing: a waiter that falls behind meanwhile ends
        // as lagged and the handler resnapshots it instead.
        let _permit = self.log_replays.acquire().await.ok()?;
        match machine::replay_from_log(&self.snapshots, self.log.reader(), from, tail, keep).await {
            Ok(changes) => changes,
            Err(err) => {
                tracing::warn!(group = %self.id, error = %err, "a cache watch's replay from the log failed");
                None
            }
        }
    }

    /// [`machine::replay_from_log`] on this group's store and log, with its
    /// error, for tests that tell a refusal from a failed read.
    #[cfg(test)]
    pub(super) async fn replay_from_log(
        &self,
        from: u64,
        tail: u64,
    ) -> std::io::Result<Option<Vec<super::cache::Change>>> {
        machine::replay_from_log(&self.snapshots, self.log.reader(), from, tail, &|_| true).await
    }

    /// Every permit for a replay from the log, so a test can hold resumes
    /// at the bound.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) async fn hold_log_replays(&self) -> tokio::sync::OwnedSemaphorePermit {
        Arc::clone(&self.log_replays)
            .acquire_many_owned(LOG_REPLAYS as u32)
            .await
            .expect("never closed")
    }

    /// Take a snapshot of what this member has applied and return the entry
    /// the stored one covers, or `None` if none covers it within 10 s.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) async fn snapshot_applied(&self) -> Option<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        let applied = self.raft.metrics().borrow_watched().last_applied?.index;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        // Asked again: a build can be deferred while the last one folds back.
        loop {
            self.raft.trigger().snapshot().await.ok()?;
            tokio::time::sleep(Duration::from_millis(50)).await;
            if let Some(covered) = self
                .snapshots
                .covers()
                .filter(|id| id.index >= Index::new(applied))
            {
                return Some(covered.index.get());
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
        }
    }

    /// A cache watch of this group's shard ended here: keep recording for a
    /// window, so the client's resume can be replayed.
    pub(crate) fn cache_watch_ended(&self) {
        if let Some(cache) = &self.cache {
            self.watch_signal.saw();
            cache.write().watch_ended((self.clock)());
            self.signal_watched();
        }
    }

    /// If a watch here was active since the applied state last held a
    /// fresh mark, have one appended: this member's own when it leads, or
    /// its leader's when asked. Called when a watch joins or ends, on each
    /// applied run and on the tick. Asked again every [`MARK_RETRY_MICROS`]
    /// until a mark is applied here, so a lost ask or a failover costs a
    /// retry, never a member that silently stops recording. An unwatched
    /// shard never gets past the first load.
    fn signal_watched(&self) {
        let Some(seen) = self.watch_signal.unmarked() else {
            return;
        };
        let Some(cache) = &self.cache else {
            return;
        };
        let now = (self.clock)();
        let Some(wants) = cache.try_read().map(|state| state.wants_mark(now)) else {
            return;
        };
        if !wants {
            self.watch_signal.marked(seen);
            return;
        }
        if self.leads() {
            self.mark_watched();
            return;
        }
        let asked_at = &self.watch_signal.asked_at;
        let last = asked_at.load(Ordering::Relaxed);
        if last != 0 && now < last.saturating_add(MARK_RETRY_MICROS) {
            return;
        }
        asked_at.store(now, Ordering::Relaxed);
        use openraft::async_runtime::watch::WatchReceiver;
        let leader = self.raft.metrics().borrow_watched().current_leader.clone();
        let Some(leader) = leader.filter(|leader| *leader != self.member) else {
            return;
        };
        let deadline = self.pace.timers.peer_deadline;
        let request = RaftRequest {
            group: self.id.clone(),
            reform_epoch: self.reform_epoch,
            to: leader,
            beat: Beat::default(),
            report: Ask::Nothing,
            deadline,
            body: Request::Watched,
        };
        let transport = Arc::clone(&self.transport);
        // A lost ask is asked again: the applied state shows no fresh mark.
        self.runtime.spawn(async move {
            let _ = tokio::time::timeout(deadline, transport.send(request)).await;
        });
    }

    /// Append a [`CacheCommand::Watched`] if this member leads with the
    /// shard open and the last mark it applied keeps members recording for
    /// less than a window more. One in flight at a time, so a watched
    /// shard costs about one entry a window.
    fn mark_watched(&self) {
        let Some(cache) = &self.cache else {
            return;
        };
        let now = (self.clock)();
        // The served term, not the started one: the mark is a write, and
        // one refused before the term is served would hold the next ask
        // back a whole retry.
        if self.open_term().is_none() || !cache.read().wants_mark(now) {
            return;
        }
        let last = self.marked_at.load(Ordering::Relaxed);
        if last != 0 && now < last.saturating_add(MARK_RETRY_MICROS) {
            return;
        }
        self.marked_at.store(now, Ordering::Relaxed);
        let mark = vec![Unstamped {
            command: CacheCommand::Watched,
            ttl: 0,
        }];
        // Queued by the call; nothing waits on it. A mark that does not
        // commit is asked for again.
        drop(self.queue(propose::split_cache(mark, self.cache_batch_entries())));
    }

    /// Free the changes a cache group kept for watches once its window has
    /// passed with no watch. Never waits on apply.
    fn stop_lapsed_recording(&self) {
        let Some(cache) = &self.cache else {
            return;
        };
        let now = (self.clock)();
        if cache
            .try_read()
            .is_some_and(|state| state.recording_lapsed(now))
            && let Some(mut state) = cache.try_write()
        {
            state.stop_lapsed_recording(now);
        }
    }

    /// End `observer`'s watches of this cache group at the live edge, to be
    /// carried on elsewhere. Under the state's lock, so no change lands
    /// between the edge and the ending.
    pub(crate) fn end_cache_watches(&self, observer: &dyn felix_storage::CacheObserver) {
        let Some(cache) = self.cache.as_ref() else {
            return;
        };
        let state = cache.read();
        let shard = &self.id.shard;
        observer.cache_unserved(
            &shard.tenant_id,
            &shard.namespace,
            &shard.stream,
            shard.shard,
            state.applied() + 1,
        );
    }

    /// `key`'s value and version, if it has an unexpired one.
    ///
    /// Expiry is judged at the later of this leader's clock and the log's
    /// time. When only the clock says the value expired, the delete is
    /// committed before the reader is told it is gone, so no later leader
    /// with a slower clock finds the key again.
    pub(crate) async fn cache_read(
        &self,
        key: &str,
        timeout: Duration,
    ) -> Result<Option<(Bytes, u64)>, CommitError> {
        use super::cache::Read;
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let cache = self.cache_fresh(deadline, timeout).await?;
            let read = cache.read().read(key, (self.clock)());
            let version = match read {
                Read::Value { value, version } => return Ok(Some((value, version))),
                Read::Absent => return Ok(None),
                Read::Expire { version } => version,
            };
            let expire = CacheCommand::Expire {
                key: key.to_owned(),
                version,
            };
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let writes = vec![Unstamped {
                command: expire,
                ttl: 0,
            }];
            self.cache_commit(writes, left).await?;
        }
    }

    /// A counter's sum, if it was ever added to.
    pub(crate) async fn counter_read(
        &self,
        key: &str,
        timeout: Duration,
    ) -> Result<Option<i64>, CommitError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let cache = self.cache_fresh(deadline, timeout).await?;
        Ok(cache.read().sum(key))
    }

    /// Delete what has expired by this leader's clock, and say how long
    /// until the next value does. `None` if nothing is waiting to expire
    /// or this member does not have the shard open.
    async fn expire(&self) -> Option<Duration> {
        let cache = self.cache.as_ref()?;
        // Its deletes are writes. The task wakes again when the term is
        // served.
        self.open_term()?;
        let timers = self.pace.timers;
        let due = cache.read().due((self.clock)(), EXPIRE_AT_ONCE);
        if !due.is_empty() {
            let writes = due
                .into_iter()
                .map(|(key, version)| Unstamped {
                    command: CacheCommand::Expire { key, version },
                    ttl: 0,
                })
                .collect();
            let patience = Duration::from_millis(timers.election_max);
            if self.cache_commit(writes, patience).await.is_err() {
                // Deposed, or no majority in reach. Look again later.
                return Some(Duration::from_millis(timers.heartbeat));
            }
        }
        let cache = cache.read();
        let now = (self.clock)().max(cache.time());
        let next = cache.next_expiry()?;
        Some(Duration::from_micros(next.saturating_sub(now)))
    }

    /// Start a cache shard's expiry task: on the leader, it deletes each
    /// value when it expires. It wakes when leadership changes, when an
    /// entry is applied and when the next value is due, so an idle group
    /// with nothing to expire costs nothing. A stream shard has none.
    pub(crate) fn start_expiry(self: &Arc<Self>) {
        if self.cache.is_none() {
            return;
        }
        let group = Arc::downgrade(self);
        let mut lead = self.leadership.changes();
        let mut commits = self.commits.clone();
        let stop = self.stop.clone();
        self.runtime.spawn(async move {
            loop {
                let wait = match group.upgrade() {
                    Some(group) => {
                        // Here as well as on the tick: an idle follower
                        // hearing its leader is not ticked.
                        group.signal_watched();
                        group.expire().await
                    }
                    None => return,
                };
                let due = async {
                    match wait {
                        Some(wait) => tokio::time::sleep(wait).await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    biased;
                    () = stop.cancelled() => return,
                    changed = lead.changed() => if changed.is_err() { return },
                    changed = commits.changed() => if changed.is_err() { return },
                    () = due => {}
                }
            }
        });
    }

    #[cfg(test)]
    pub(crate) fn incoming(&self) -> &Incoming {
        &self.incoming
    }

    /// A sender that goes away part way must not leave its pieces held.
    /// One task at a time, however often senders start again.
    fn drop_incoming_when_idle(&self) {
        let incoming = Arc::clone(&self.incoming);
        let stop = self.stop.clone();
        self.runtime.spawn(async move {
            loop {
                tokio::select! {
                    () = stop.cancelled() => return,
                    () = tokio::time::sleep(install::IDLE) => {}
                }
                if incoming.settled() {
                    return;
                }
            }
        });
    }

    /// The data root's mark log, when the member has one.
    pub(crate) fn mark_root(&self) -> Option<&MarkLog> {
        self.root.as_ref()
    }

    /// Stop the member's tasks. Entries and the vote it acknowledged are
    /// already on disk; nothing is written here.
    pub(crate) async fn shutdown(&self) {
        self.stop.cancel();
        // An append waiting out a full disk would hold the stop for up to
        // its retry limit.
        self.log.stop_retrying();
        if let Err(err) = self.raft.shutdown().await {
            tracing::warn!(group = %self.id, member = %self.member, error = %err, "a Raft group did not stop cleanly");
        }
        // Before the caller closes the log, so each queued flush gets its
        // real result. A hung disk does not hold the stop.
        match tokio::time::timeout(DRAIN_LIMIT, self.log.drain_flushes()).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                tracing::warn!(group = %self.id, member = %self.member, error = %err, "a stopped member's queued flushes failed");
            }
            Err(_) => {
                tracing::warn!(group = %self.id, member = %self.member, "a stopped member's queued flushes timed out");
            }
        }
    }

    pub(crate) fn status(&self) -> GroupStatus {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics().borrow_watched().clone();
        let role = if metrics.running_state.is_err() {
            Role::Stopped
        } else {
            match metrics.state {
                ServerState::Leader => Role::Leader,
                ServerState::Candidate => Role::Candidate,
                ServerState::Follower => Role::Follower,
                ServerState::Learner => Role::Learner,
                ServerState::Shutdown => Role::Stopped,
            }
        };
        // Borrowed once. A second borrow while the first is held waits behind
        // an append that publishes in between, and that append behind the
        // first: the caller and the member's log would both stop for good.
        let positions = *self.positions.borrow();
        let live = self.leader_live(&metrics);
        let leader_hint = metrics.current_leader.clone();
        GroupStatus {
            member: self.member.clone(),
            role,
            term: metrics.current_term,
            leader: leader_hint.clone().filter(|_| live),
            leader_hint,
            last_index: metrics.last_log_index,
            written: positions.written,
            flushed: positions.flushed,
            committed: metrics.local_committed.map(|id| id.index),
            ticks: self.ticks.load(Ordering::Relaxed),
            dropped_ticks: self.dropped_ticks.load(Ordering::Relaxed),
            client_writes: self.client_writes.load(Ordering::Relaxed),
            membership: self.membership_progress(),
            offset_rule: self.commits.borrow().switched(),
        }
    }

    /// Whether the leader openraft names is one this member counts on now.
    /// Pre-vote keeps a cut-off member at its term, so openraft names the
    /// last leader forever. A follower counts on it only as long as it
    /// would refuse a pre-vote for it.
    fn leader_live(&self, metrics: &openraft::RaftMetrics<ShardTypes>) -> bool {
        match metrics.state {
            ServerState::Leader => self.leads_heard(metrics),
            _ => self.pace.follows_live_leader(self.pace.timers.now()),
        }
    }

    /// [`GroupStatus::leader`]`.is_some()`, read without cloning the metrics.
    pub(crate) fn hears_leader(&self) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let live = self.leader_live(&metrics);
        live && metrics.current_leader.is_some()
    }

    /// Fold this member's routing-relevant state into `hasher` from one borrow
    /// of its metrics, with no clone or registry lookup. Returns `false` when
    /// the member hears no leader so the routing feed runs a full pass to end
    /// any subscribers served from its log.
    pub(crate) fn fold_fingerprint(&self, hasher: &mut impl std::hash::Hasher) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        use std::hash::Hash;

        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        if !(self.leader_live(&metrics) && metrics.current_leader.is_some()) {
            return false;
        }
        self.id.epoch.hash(hasher);
        self.reform_epoch.hash(hasher);
        self.member.hash(hasher);
        metrics.current_term.hash(hasher);
        self.open_term().hash(hasher);
        std::mem::discriminant(&metrics.state).hash(hasher);
        metrics.current_leader.hash(hasher);
        metrics
            .membership_config
            .log_id()
            .as_ref()
            .map(|id| (**id.committed_leader_id(), id.index))
            .hash(hasher);
        metrics.last_log_index.is_none().hash(hasher);
        metrics.running_state.is_err().hash(hasher);
        self.base_staged().hash(hasher);
        self.cold_read_damage().is_some().hash(hasher);
        true
    }

    /// [`GroupStatus::leader_hint`] and [`GroupStatus::term`], read from one
    /// borrow of the metrics without cloning them.
    pub(crate) fn leader_hint(&self) -> (Option<MemberId>, u64) {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        (metrics.current_leader.clone(), metrics.current_term)
    }

    /// The committed log id, while this member leads its group.
    pub(crate) fn led_commit(&self) -> Option<LogPoint> {
        self.led_report().map(|(at, _)| at)
    }

    /// The committed log id while this member leads, with the group's
    /// voters when its membership is committed at that id and not joint.
    /// One read of the metrics, so the voters are never newer than the id.
    pub(crate) fn led_report(&self) -> Option<(LogPoint, Option<BTreeSet<MemberId>>)> {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        if metrics.running_state.is_err() || metrics.state != ServerState::Leader {
            return None;
        }
        let committed = metrics.local_committed.as_ref()?;
        let at = LogPoint {
            term: **committed.committed_leader_id(),
            index: Index::new(committed.index),
        };
        let stored = &metrics.membership_config;
        let voters = (stored.membership().get_joint_config().len() == 1
            && stored
                .log_id()
                .as_ref()
                .is_none_or(|id| id.index <= committed.index))
        .then(|| stored.membership().voter_ids().collect());
        Some((at, voters))
    }

    /// Visit this member's committed point and membership log id from one
    /// borrow of its metrics, evaluating the voters closure only when the
    /// caller decides it needs them.
    pub(crate) fn visit_led(
        &self,
        visit: impl FnOnce(
            &GroupId,
            LogPoint,
            Option<LogPoint>,
            bool,
            &dyn Fn() -> Option<BTreeSet<MemberId>>,
        ),
    ) {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        if metrics.running_state.is_err() || metrics.state != ServerState::Leader {
            return;
        }
        let Some(committed) = metrics.local_committed.as_ref() else {
            return;
        };
        let at = LogPoint {
            term: **committed.committed_leader_id(),
            index: Index::new(committed.index),
        };
        let stored = &metrics.membership_config;
        let membership_at = stored.log_id().as_ref().map(|id| LogPoint {
            term: **id.committed_leader_id(),
            index: Index::new(id.index),
        });
        let committed_single = stored.membership().get_joint_config().len() == 1
            && stored
                .log_id()
                .as_ref()
                .is_none_or(|id| id.index <= committed.index);
        let read_voters = || committed_single.then(|| stored.membership().voter_ids().collect());
        visit(&self.id, at, membership_at, committed_single, &read_voters);
    }

    /// The furthest entry this member acknowledged while it leads, with
    /// the term it leads: its commit index or applied index, or past them a
    /// write of its term answered on a written majority or on its lease
    /// before the commit. A backup point reads it, so a write answered
    /// before the read is at or below it. Every mark is an entry of this
    /// leader's log; one on a written majority is in every later leader's
    /// log too. `None` while it does not lead or has committed nothing.
    pub(crate) fn led_acked(&self) -> Option<(u64, LogPoint)> {
        use openraft::async_runtime::watch::WatchReceiver;
        let (term, committed) = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            if metrics.running_state.is_err() || metrics.state != ServerState::Leader {
                return None;
            }
            let committed = metrics.local_committed.as_ref()?;
            let at = LogPoint {
                term: **committed.committed_leader_id(),
                index: Index::new(committed.index),
            };
            (metrics.vote.leader_id().term(), at)
        };
        // Read after the commit, so a mark set before it is seen. A commit
        // answers on the apply watch, which the metrics may trail.
        let applied = self.commits.borrow().applied();
        let ours = |mark: Option<Acked>| mark.map(|mark| mark.at).filter(|at| at.term == term);
        let furthest = [
            applied,
            ours(*self.answered.lock()),
            ours(*self.acked_on_lease.lock()),
        ]
        .into_iter()
        .flatten()
        .fold(committed, |a, b| if b.index > a.index { b } else { a });
        Some((term, furthest))
    }

    /// Cold-frame corruption encountered while reading sealed entries for
    /// replica catch-up, if still at or above the log's purged base (#4019).
    pub(crate) fn cold_read_damage(&self) -> Option<felix_storage::raft_log::ReplicationDamage> {
        self.log.replication_damage()
    }

    /// Replication to every other member, while this member leads. Read
    /// from openraft's metrics, so a member it is not replicating to yet
    /// is absent.
    pub(crate) fn followers(&self) -> Option<Vec<FollowerProgress>> {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return None;
        }
        let voters: BTreeSet<MemberId> =
            metrics.membership_config.membership().voter_ids().collect();
        let live = self.pace.live(metrics.current_term);
        let followers = metrics
            .replication
            .as_ref()?
            .iter()
            .filter(|(member, _)| **member != self.member)
            .map(|(member, matched)| FollowerProgress {
                member: member.clone(),
                voter: voters.contains(member),
                matched: matched.as_ref().map(|id| id.index),
                live: live.contains(member),
                halted: self.cold_damage.blocked_for(member).map(|d| d.error),
            })
            .collect();
        Some(followers)
    }

    /// The voter sets of the last membership in this member's log, and the
    /// entry it is from. See [`super::GroupRuntime::voter_sets`].
    pub(crate) fn voter_sets(&self) -> (Vec<BTreeSet<MemberId>>, Option<LogPoint>) {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let stored = &metrics.membership_config;
        let at = stored.log_id().as_ref().map(|id| LogPoint {
            term: **id.committed_leader_id(),
            index: Index::new(id.index),
        });
        (stored.membership().get_joint_config().clone(), at)
    }

    pub(crate) fn voters(&self) -> BTreeSet<MemberId> {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        metrics.membership_config.membership().voter_ids().collect()
    }

    /// Every member of the latest membership this member holds, voters and
    /// learners.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn members(&self) -> BTreeSet<MemberId> {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let membership = metrics.membership_config.membership();
        membership
            .voter_ids()
            .chain(membership.learner_ids())
            .collect()
    }

    /// Why a message from a connection bound to broker `from` is refused,
    /// or `None` when it may be answered. `named` is the member the message
    /// says sent it; a read index names none, and then any copy of `from`
    /// will do. The sender must be a voter or learner of this member's
    /// effective or committed membership, every set of a joint one
    /// included. Otherwise it is not of the group, and answering would let
    /// it raise this member's term, take its vote or truncate its log. A
    /// copy that holds no membership yet cannot know its leader, so it
    /// takes the message only from a broker its [`Admission`] says is in
    /// the group now, and from no one without one. A member also takes one
    /// from a broker the control plane places in the group now, which a
    /// member that missed the change adding it does not know. The
    /// membership half of the runtime's admission check, its only caller.
    /// See `docs/threat-model-internal.md`.
    pub(crate) async fn outsider(
        &self,
        from: &str,
        named: Option<&MemberId>,
        admission: Option<&Admission>,
    ) -> Option<Refused> {
        use openraft::async_runtime::watch::WatchReceiver;
        let sends = {
            let from: Arc<str> = from.into();
            let named = named.cloned();
            move |id: &MemberId| match &named {
                Some(named) => id == named,
                None => *id.broker == *from,
            }
        };
        {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            let membership = metrics.membership_config.membership();
            if membership
                .voter_ids()
                .chain(membership.learner_ids())
                .any(|id| sends(&id))
            {
                return None;
            }
        }
        // The metrics can trail the core, and hold only the effective set.
        let known = self
            .raft
            .with_raft_state(move |state| {
                let sets = &state.membership_state;
                let effective = sets.effective().membership();
                let committed = sets.committed().membership();
                let mut ids = effective
                    .voter_ids()
                    .chain(effective.learner_ids())
                    .chain(committed.voter_ids())
                    .chain(committed.learner_ids())
                    .peekable();
                if ids.peek().is_none() {
                    return Known::Blank;
                }
                if ids.any(|id| sends(&id)) {
                    Known::Member
                } else {
                    Known::Outsider
                }
            })
            .await
            .unwrap_or(Known::Outsider);
        match known {
            Known::Member => return None,
            Known::Blank if admission.is_some_and(|admitted| admitted.blank.contains(from)) => {
                return None;
            }
            Known::Outsider
                if admission.is_some_and(|admitted| admitted.current.contains(from)) =>
            {
                return None;
            }
            Known::Blank | Known::Outsider => {}
        }
        tracing::warn!(
            from,
            named = ?named,
            group = %self.id,
            "refusing a Raft message from a broker outside the group's membership",
        );
        Some(Refused::Unreachable(format!(
            "broker {from} is not a member of group {}",
            self.id
        )))
    }

    pub(crate) fn positions(&self) -> tokio::sync::watch::Receiver<LogPositions> {
        self.positions.clone()
    }

    /// When this member last took an append or granted a vote.
    #[cfg(test)]
    pub(crate) fn heard(&self) -> u64 {
        self.pace.heard.load(Ordering::Relaxed)
    }

    /// How long ago this member last took an append, and how long it
    /// waits for its leader after one.
    #[cfg(test)]
    pub(crate) fn led_age(&self) -> (u64, u64) {
        let led = self.pace.led.load(Ordering::Relaxed);
        let age = self.pace.timers.now().saturating_sub(led);
        (age, self.pace.follower_wait())
    }

    /// How long this member, as a leader, would wait for its next heartbeat.
    #[cfg(test)]
    pub(crate) fn leader_gap(&self) -> u64 {
        self.pace.leader_gap(self.pace.timers.now())
    }

    #[cfg(test)]
    pub(crate) fn write_in_term(
        &self,
        command: super::types::Command,
        term: u64,
    ) -> impl Future<Output = bool> + use<> {
        let raft = self.raft.clone();
        async move {
            let (to, told) = tokio::sync::oneshot::channel();
            let responders = propose::respond(vec![(1, to)], true);
            let sent = propose::write(&raft, vec![command], responders, Some(term), None).await;
            sent.expect("running");
            matches!(told.await, Ok(Ok(_)))
        }
    }

    /// Queue `batch` as [`Self::propose`] does, without its check of the
    /// shard's kind, to reach the publish task's own check.
    #[cfg(test)]
    pub(crate) fn propose_unchecked(
        &self,
        batch: Batch,
    ) -> impl Future<Output = Result<Written, Unacknowledged>> + Send + use<> {
        self.queue(propose::split(batch, false))
    }

    #[cfg(test)]
    pub(crate) fn cache(&self) -> &Cache {
        self.cache.as_ref().expect("a cache group")
    }

    #[cfg(test)]
    pub(crate) fn lease(&self) -> &Lease {
        &self.lease
    }

    #[cfg(test)]
    pub(crate) fn reports(&self) -> &Reports {
        &self.reports
    }

    #[cfg(test)]
    pub(crate) fn reads_waiting(&self) -> bool {
        self.reading.waiting()
    }

    #[cfg(test)]
    pub(crate) fn read_rounds_asked(&self) -> u64 {
        self.reads.asked()
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn raft(&self) -> &Raft<ShardTypes, Machine> {
        &self.raft
    }

    /// The log calls that held this member's core for a while.
    #[cfg(test)]
    pub(crate) fn slow_calls(&self) -> Vec<felix_storage::raft_log::SlowCall> {
        self.log.slow_calls()
    }

    /// True when this member's metrics hold a non-empty membership that omits
    /// `self.member` from its voting sets.
    fn excluded_from_voters(&self) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let membership = metrics.membership_config.membership();
        let has_any =
            membership.voter_ids().next().is_some() || membership.learner_ids().next().is_some();
        has_any && !membership.voter_ids().any(|id| id == self.member)
    }

    /// Return `(locally_removed, local_voter_membership_index)` from openraft's
    /// core state, or `None` if the core has stopped (#3195).
    ///
    /// `locally_removed` is `true` when both committed and effective
    /// memberships are non-empty, neither lists `self.member` as a voter or
    /// learner, and either `self.member` previously appeared in a membership
    /// or this member reopened already holding a foreign membership and has
    /// heard no leader for at least one `election_max`. This prevents a
    /// catching-up newcomer replaying pre-addition log entries or snapshots
    /// from closing while its leader is replicating a joint membership to it.
    /// `local_voter_membership_index` is the highest log index among
    /// effective/committed memberships that name `self.member` as a voter, or
    /// `None` if neither does.
    pub(crate) async fn removal_basis(&self) -> Option<(bool, Option<u64>)> {
        let member = self.member.clone();
        let seen_flag = Arc::clone(&self.seen_in_membership);
        let foreign_grace = self.foreign_open_grace_until;
        let now = self.pace.timers.now();
        let heard = self.pace.heard.load(Ordering::Relaxed);
        let election_max = self.pace.timers.election_max;
        self.raft
            .with_raft_state(move |state| {
                let sets = &state.membership_state;
                let effective = sets.effective();
                let committed = sets.committed();
                let eff_m = effective.membership();
                let com_m = committed.membership();
                let eff_non_empty =
                    eff_m.voter_ids().next().is_some() || eff_m.learner_ids().next().is_some();
                let com_non_empty =
                    com_m.voter_ids().next().is_some() || com_m.learner_ids().next().is_some();
                let has_member = |m: &crate::raft::types::Membership| {
                    m.voter_ids().chain(m.learner_ids()).any(|id| id == member)
                };
                if has_member(eff_m) || has_member(com_m) {
                    seen_flag.store(true, Ordering::Release);
                }
                let omitted =
                    eff_non_empty && com_non_empty && !has_member(eff_m) && !has_member(com_m);
                let seen = seen_flag.load(Ordering::Acquire);
                let silent_foreign_open = foreign_grace
                    .is_some_and(|until| now >= until && now.saturating_sub(heard) >= election_max);
                let locally_removed = omitted && (seen || silent_foreign_open);
                let eff_voter = eff_m.voter_ids().any(|id| id == member);
                let com_voter = com_m.voter_ids().any(|id| id == member);
                let voter_index = if eff_voter || com_voter {
                    let mut max_idx = 0u64;
                    if eff_voter && let Some(id) = effective.log_id() {
                        max_idx = max_idx.max(id.index);
                    }
                    if com_voter && let Some(id) = committed.log_id() {
                        max_idx = max_idx.max(id.index);
                    }
                    Some(max_idx)
                } else {
                    None
                };
                (locally_removed, voter_index)
            })
            .await
            .ok()
    }
}

/// Why a read barrier refused a read. Either way the client may try again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadRefused {
    /// This member cannot serve the read now, and why.
    Settling(&'static str),
    /// The leader's build cannot tell this follower which entry the read
    /// needs, so the leader has to serve the read.
    OnLeader,
}

impl ReadRefused {
    pub fn why(self) -> &'static str {
        match self {
            Self::Settling(why) => why,
            Self::OnLeader => "the leader's broker predates read points",
        }
    }
}

/// One read-index round, asked of the core after every read that shares it
/// arrived.
async fn read_round(raft: Raft<ShardTypes, Machine>, stop: CancellationToken) -> Round {
    let round = tokio::select! {
        biased;
        () = stop.cancelled() => return Round::Stopped,
        round = raft.get_read_log_id(ReadPolicy::ReadIndex) => round,
    };
    match round {
        Ok((read, _)) => Round::Leads {
            term: **read.committed_leader_id(),
            index: read.index(),
        },
        Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(forward)))
            if forward.reason == ForwardReason::LeaseExpired =>
        {
            Round::LeaseExpired
        }
        Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(_))) => Round::NotLeader,
        Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(_))) => {
            Round::QuorumNotEnough
        }
        Err(RaftError::Fatal(_)) => Round::Stopped,
    }
}

/// The offset after the entry at `index` in `store`, or `None` when the
/// log cannot say. An entry already purged below what `commits` applied
/// ends at or below the applied end, a bound already reached.
pub(super) fn end_after(store: &FrameStore, commits: &Commits, index: u64) -> Option<u64> {
    match store.next_offset_after(Index::new(index)) {
        Ok(Some(end)) => Some(end),
        Ok(None) => commits
            .applied()
            .filter(|at| at.index >= Index::new(index))
            .map(|_| commits.applied_end()),
        Err(_) => None,
    }
}

/// The last entry of `store` ending at or below the offset `floor`, the
/// highest a purge may reach. Found in the log, as an entry need not take one
/// offset; zero-offset entries sitting at `floor` after the offset-rule marker
/// are included. `None` when nothing ends at or below the floor or the log
/// cannot say.
pub(super) fn below_floor(store: &FrameStore, floor: Offset) -> Option<u64> {
    store.last_index_ending_by(floor).ok()?.map(Index::get)
}

/// What `store` holds of a re-form base whose last entry is at `last`, its
/// epoch starting at `first_index`. `None` when the log cannot say where
/// that entry ends: no install is accepted over a guess.
pub(super) fn held_base_in(store: &FrameStore, last: u64, first_index: u64) -> Option<HeldBase> {
    Some(HeldBase {
        first: store.base_offset(),
        end: store.end_offset_of(Index::new(last)).ok()??,
        first_index,
    })
}

/// A base chunk's floor for a base ending at the entry `last`: the index a
/// learner restarts pulling at. The trim floor in force as of that entry
/// and the log's base are offsets, found as the entries that hold them.
/// While an entry takes one offset this is the offset itself, so the wire
/// carries what it always did.
pub(super) fn base_floor(store: &FrameStore, last: u64) -> u64 {
    // From the entry's own frame: on a re-formed copy the index after the
    // base's last entry is a gap.
    let as_of = match store.end_offset_of(Index::new(last)) {
        Ok(Some(_)) => store.floor_as_of(Index::new(last)),
        // No floor is better known than the log's base, which a learner
        // must not pull below either.
        Ok(None) | Err(_) => 0,
    };
    // A floor the log cannot place raises nothing: a pull below it finds
    // no entry and is refused, and the learner asks again.
    store
        .index_at_offset(store.base_offset().max(as_of))
        .unwrap_or(Index::ZERO)
        .get()
}

/// What a purge pass to `at` still has to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PurgeStep {
    SnapshotThenPurge,
    /// A snapshot covers `at` but the log was not purged to it: a pass
    /// stopped between the two steps (a timeout, a failed purge, a
    /// restart). Without this the log would wait for the floor to move.
    Purge,
}

/// `None` once the log is purged through `at`.
pub(super) fn purge_step(snapshot: Option<u64>, purged: Option<u64>, at: u64) -> Option<PurgeStep> {
    if purged.is_some_and(|purged| purged >= at) {
        return None;
    }
    if snapshot.is_some_and(|snapshot| snapshot >= at) {
        return Some(PurgeStep::Purge);
    }
    Some(PurgeStep::SnapshotThenPurge)
}

/// What a member's log holds of its copy's re-form base, for a gap
/// snapshot's install: read only when the log ends exactly at the base's
/// last entry, in the base's term, so nothing in it is above the base.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HeldBase {
    /// The log's first offset.
    pub(super) first: Offset,
    /// The offset after the base's last entry.
    pub(super) end: Offset,
    /// The epoch's first index: the gap runs from `last + 1` to below it.
    pub(super) first_index: u64,
}

/// Why the gap snapshot `bytes` does not install over the base a member
/// holds, `held`, as a metric label: it ends somewhere other than the gap's
/// end (a newer epoch file, or a leader whose snapshot moved on), the held
/// log starts above the snapshot's floor, or the floor is past the base.
pub(super) fn held_refusal(
    held: HeldBase,
    meta: &openraft::type_config::alias::SnapshotMetaOf<ShardTypes>,
    bytes: &[u8],
) -> &'static str {
    let Ok(snapshot) = super::stream_snapshot::StreamSnapshot::decode(bytes) else {
        return "unreadable";
    };
    let floor = snapshot.purge.as_ref().map_or(0, |purge| purge.floor);
    match meta.last_log_id.as_ref() {
        Some(last) if held.first_index.checked_sub(1) == Some(last.index) => {
            if held.first > floor {
                "held_above_floor"
            } else {
                "floor_past_base"
            }
        }
        _ => "not_gap_end",
    }
}

/// Whether a member may install the stream snapshot `bytes`: only when every
/// entry it skips is below the floor the snapshot itself carries, so the
/// member drops nothing a reader could still be served. The member's own
/// floor does not count: a snapshot cut above its sender's floor would skip
/// records the sender still serves. A snapshot without purge floors (one no
/// purge wrote) is never installable. See `docs/per-shard-raft.md`
/// ("Purging below the floor").
///
/// The one other install is a re-form's gap snapshot, which ends at the
/// gap's end and carries a floor at or below the base: it skips nothing
/// still served only when the member `held` every entry from that floor
/// through the base, and the rest up to the snapshot is the gap.
pub(super) fn stream_installable(
    meta: &openraft::type_config::alias::SnapshotMetaOf<ShardTypes>,
    bytes: &[u8],
    held: Option<HeldBase>,
) -> Result<(), String> {
    let snapshot = super::stream_snapshot::StreamSnapshot::decode(bytes)
        .map_err(|err| format!("a snapshot this member cannot read: {err}"))?;
    let Some(last) = meta.last_log_id.as_ref() else {
        return Err("a stream snapshot with no last entry".into());
    };
    // A gap snapshot of a stream never trimmed carries no floor: its base
    // runs from the start of the log.
    let floor = snapshot.purge.as_ref().map_or(0, |purge| purge.floor);
    if let Some(held) = held
        && held.first_index.checked_sub(1) == Some(last.index)
        && held.first <= floor
        && floor <= held.end
    {
        return Ok(());
    }
    let end = snapshot
        .end_after(last.index)
        .map_err(|err| err.to_string())?;
    let Some(purge) = snapshot.purge else {
        return Err("taking it would purge records this member was not sent".into());
    };
    if end > purge.floor {
        return Err(format!(
            "it ends at offset {end} but carries floor {}, so it skips records still served",
            purge.floor
        ));
    }
    Ok(())
}

/// A write of this leader acknowledged before its commit: its last entry,
/// and the offset after its last record. A read point takes both, a backup
/// point the entry, and the two differ once an entry can take other than one
/// offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Acked {
    at: LogPoint,
    end: u64,
}

impl Acked {
    /// `None` for a write that does not know its entry's index.
    fn of(written: Written) -> Option<Self> {
        let index = written.index?;
        Some(Self {
            at: LogPoint {
                term: written.generation,
                index: Index::new(index),
            },
            end: written.end,
        })
    }

    /// Keep the later of `mark` and `self`.
    fn raise(self, mark: &mut Option<Self>) {
        if mark.is_none_or(|was| (was.at.term, was.at.index) < (self.at.term, self.at.index)) {
            *mark = Some(self);
        }
    }
}

/// Where a sender stands in a member's membership, for [`Group::outsider`].
enum Known {
    Member,
    /// The member holds no membership.
    Blank,
    Outsider,
}

/// The snapshot store of a group of `kind` in `dir`. A purge through the
/// snapshot's entry keeps the offset after it, which the snapshot carries.
pub(crate) fn snapshot_store(
    dir: &std::path::Path,
    kind: ShardKind,
    keys: Option<felix_storage::encryption::SegmentKeys>,
) -> std::io::Result<SnapshotStore> {
    let ends = match kind {
        ShardKind::Stream => super::stream_snapshot::StreamSnapshot::next_offset_of,
        ShardKind::Cache => super::cache::cache_snapshot_end,
    };
    SnapshotStore::open_with(dir, Some(ends), keys)
}

impl Group {
    /// Reclaim disk space on a durable cache shard when uncovered log bytes
    /// plus its snapshot file exceed live state by at least
    /// `max(MIN_RECLAIM_SEAL_BYTES, live_bytes)`.
    pub(crate) async fn reclaim_cache_space(&self, backup_hold: &BackupHold) -> Option<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        if self.id.shard.kind != ShardKind::Cache
            || self.stopped.load(Ordering::Relaxed)
            || backup_hold.holds(&self.backup_hold)
        {
            return None;
        }
        let cache = self.cache.as_ref()?;
        let metrics = self.raft.metrics().borrow_watched().clone();
        let last_applied = metrics.last_applied.map(|id| id.index);
        let last_snap = metrics.snapshot.map(|id| id.index);
        let store = self.log.frame_store();
        let space = store.cache_log_space(last_snap.map(Index::new));
        if space.pending_seal {
            return None;
        }
        let live_bytes = cache.write().live_bytes();
        let snapshot_bytes = if last_snap.is_some() {
            self.snapshots.file_bytes().await
        } else {
            0
        };
        let reclaimable = space
            .uncovered_bytes
            .saturating_add(snapshot_bytes)
            .saturating_sub(live_bytes);
        let snapshot_due = last_applied
            .is_some_and(|applied| last_snap.is_none_or(|snap| applied > snap))
            && reclaimable >= MIN_RECLAIM_SEAL_BYTES
            && reclaimable >= live_bytes;
        if snapshot_due {
            // Fold any idle overlay left by a finished snapshot build so
            // openraft's snapshot trigger is not deferred; defer if a live
            // cut still holds the base or a backup hold began meanwhile.
            while cache.write().fold(512) {
                tokio::task::yield_now().await;
            }
            if cache.read().layered() || backup_hold.holds(&self.backup_hold) {
                return None;
            }
        }
        if (snapshot_due || space.active_covered) && space.active_bytes >= MIN_RECLAIM_SEAL_BYTES {
            store
                .seal_active_at_least(MIN_RECLAIM_SEAL_BYTES)
                .await
                .ok()?;
        }
        if snapshot_due {
            let target = self.raft.metrics().borrow_watched().last_applied?.index;
            self.raft.trigger().snapshot().await.ok()?;
            self.raft
                .wait(Some(PURGE_SNAPSHOT_WITHIN))
                .metrics(
                    |m| m.snapshot.is_some_and(|snapshot| snapshot.index >= target),
                    "a cache reclaim snapshot",
                )
                .await
                .ok()?;
        }
        let metrics = self.raft.metrics().borrow_watched().clone();
        let mut at = metrics.snapshot?.index;
        if metrics.state == ServerState::Leader {
            let live = self.pace.live(metrics.current_term);
            for (id, matched) in metrics.replication.as_ref()?.iter() {
                if *id != self.member && live.contains(id) {
                    at = at.min(matched.as_ref()?.index);
                }
            }
        }
        if metrics.purged.is_some_and(|purged| purged.index >= at) {
            return None;
        }
        if !store.purge_frees_record_or_segment(Index::new(at)) {
            return None;
        }
        // Unlike post-snapshot compaction, `purge_log` ignores `max_in_snapshot_log_to_keep`.
        self.raft.trigger().purge_log(at).await.ok()?;
        self.raft
            .wait(Some(PURGE_WITHIN))
            .metrics(
                |m| m.purged.as_ref().is_some_and(|purged| purged.index >= at),
                "a cache reclaim purge",
            )
            .await
            .ok()?;
        Some(at)
    }

    /// Current term and counted storage bytes (`max(log + snapshot, 1 MiB)`)
    /// when this member is open and leading its Raft group.
    pub(crate) fn led_storage_bytes(&self) -> Option<(u64, u64)> {
        use openraft::async_runtime::watch::WatchReceiver;
        if self.stopped.load(Ordering::Relaxed) {
            return None;
        }
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return None;
        }
        Some((
            metrics.current_term,
            self.log.frame_store().counted_storage_bytes(),
        ))
    }

    /// Snapshot of this member's leadership, term, counted storage bytes, and
    /// current voter count, or `None` once stopped.
    pub(crate) fn storage_usage(&self) -> Option<(bool, u64, u64, u32)> {
        use openraft::async_runtime::watch::WatchReceiver;
        if self.stopped.load(Ordering::Relaxed) {
            return None;
        }
        let metrics = self.raft.metrics().borrow_watched().clone();
        let leading = metrics.state == ServerState::Leader;
        let voters = metrics
            .membership_config
            .membership()
            .voter_ids()
            .count()
            .max(1) as u32;
        Some((
            leading,
            metrics.current_term,
            self.log.frame_store().counted_storage_bytes(),
            voters,
        ))
    }
}

enum Probe {
    Answered,
    NotLeader,
    Stopped,
    TimedOut,
}

async fn probe_slow_majority(
    raft: &Raft<ShardTypes, Machine>,
    stop: &CancellationToken,
    wait_until: tokio::time::Instant,
) -> Probe {
    use openraft::async_runtime::watch::WatchReceiver;
    let mut metrics = raft.metrics();
    let at_timeout = metrics.borrow_watched().last_quorum_acked;
    let _ = raft.trigger().heartbeat().await;
    let wait = async {
        loop {
            let (state, acked) = {
                let current = metrics.borrow_watched();
                (current.state, current.last_quorum_acked)
            };
            if state != ServerState::Leader {
                return Probe::NotLeader;
            }
            if acked != at_timeout {
                return Probe::Answered;
            }
            if metrics.changed().await.is_err() {
                return Probe::Stopped;
            }
        }
    };
    tokio::select! {
        biased;
        () = stop.cancelled() => Probe::Stopped,
        res = tokio::time::timeout_at(wait_until, wait) => res.unwrap_or(Probe::TimedOut),
    }
}
