//! The groups one broker holds, and their lifecycle.

use felix_storage::log::Index;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arc_swap::ArcSwap;
use std::path::Path;

use felix_storage::log::LogConfig;
use felix_storage::raft_copy::{
    CopyMarks, CopyRoot, KeptReport, LogMarkMode, MarkLog, Rotation, StoppedCopy, reached_before,
    reclaim_kept,
};
use felix_storage::raft_log::FrameStore;
use felix_storage::raft_log::{LogPoint, LogPositions, TailBudget};
use openraft::impls::leader_id_std::LeaderId;
use openraft::raft::{VoteRequest, VoteResponse};
use openraft::{Config, SnapshotPolicy, Vote};
use tokio_util::sync::CancellationToken;

use super::backup_hold::{self, BackupHold};
use super::executor::GroupThreads;
use super::group::driver::MembershipProgress;
use super::group::placed::{self, Placement};
use super::group::{self, Group, ReadRefused, Timers};
use super::install::Unsendable;
use super::membership::Target;
use super::memory_group::MemoryGroup;
use super::network::{RaftReply, RaftRequest, RaftTransport, Refused, Reply, Request};
use super::propose::Clock;
use super::reach::Reach;
use super::ticker;
use super::types::{GroupId, MemberId, ShardTypes};
use crate::engine::TermHook;
use crate::{ShardKey, ShardKind};

mod admission;
mod memory;

pub(crate) use admission::Admission;

/// How often a kept-copy reclaim that waits only on a commit save looks
/// again. A Raft log saves its commit at most this often.
const SAVE_POLL: Duration = felix_storage::disk_log::COMMIT_PERSIST_INTERVAL;
/// How long a shutdown waits for its last batch of log marks, all roots
/// together.
const LAST_MARK_LIMIT: Duration = Duration::from_secs(5);

/// The timers every group on a broker shares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// How often the ticker runs each group's timer check. A timeout is
    /// noticed at the next check, so this adds to the two below.
    pub tick: Duration,
    /// How often a leader with nothing to send sends a heartbeat. One goes
    /// out at the first timer check after this has passed, so with the
    /// default tick a busy leader sends one every 250 ms.
    pub heartbeat: Duration,
    /// The longest a call to a peer waits for its answer. See
    /// [`Self::peer_deadline`], which also keeps it under the election
    /// timeout.
    pub max_peer_deadline: Duration,
    /// How often it sends one once the group is idle: no entry sent for
    /// [`Self::idle_after`]. A follower of an idle leader waits three of
    /// these before it may stand, so a dead leader of an idle group is
    /// noticed that much later. Equal to `heartbeat`, groups never slow
    /// down.
    pub idle_heartbeat: Duration,
    pub idle_after: Duration,
    /// A follower that has heard no leader for a time picked between these
    /// two starts an election.
    pub election_min: Duration,
    pub election_max: Duration,
    /// A cache shard snapshots its state each time this many entries have
    /// committed since its last snapshot. Zero never snapshots, and the
    /// shard's log then grows without bound.
    pub cache_snapshot_every: u64,
    /// How many of the entries under a cache shard's snapshot stay in its
    /// log, so a member a little behind catches up from the log and only
    /// one further behind is sent the snapshot.
    pub cache_log_keep: u64,
    /// How long after [`GroupRuntime::hold_for_backup`] a cache shard's
    /// member puts its snapshots off, and so keeps its log.
    pub backup_hold: Duration,
    /// The bytes a member's log may gain under that hold before the member
    /// snapshots all the same.
    pub backup_hold_shard_bytes: u64,
    /// The bytes all held logs on a broker may gain together. Past it the
    /// one that gained most snapshots, then the next.
    pub backup_hold_broker_bytes: u64,
    /// How long after a majority's last answer a leader still acknowledges
    /// a `Leader` write on its own log. A follower promises its leader
    /// `election_max` on its own clock, so the lease must end before that
    /// on any two clocks within the drift bound:
    /// `lease * (1 + p) / (1 - p) <= election_max`.
    pub lease: Duration,
    /// `p` above, in parts per million: how much faster or slower than real
    /// time a broker's clock may run.
    pub clock_drift_ppm: u32,
    /// How a member opened by [`GroupRuntime::open_copy`] keeps its log
    /// mark at the data root. The default batches every shard's mark into
    /// one synced write per second; see `docs/per-shard-raft.md`,
    /// "What this does not catch", for what the trailing mark gives up.
    pub log_mark: LogMarkMode,
    /// Record bytes the shard groups' Raft logs of this runtime keep in
    /// memory for replication reads, all groups together. Each log keeps at
    /// most 4 MiB. Over the limit, logs that have not appended since the
    /// last pass are emptied first, then busy ones are trimmed to their
    /// newest records. The bound is soft: a log whose cache is in use is
    /// skipped until the next pass. The metadata group's log is not
    /// counted; it keeps its own 4 MiB.
    pub tail_cache_bytes: u64,
    /// Most entries one append to a follower carries. openraft reads an
    /// append's entries before it sends them and holds no permit for the
    /// read, so each lagging follower of each group can hold one in memory:
    /// 1 MiB of 1 KiB records at the default, about 2 GiB at 1000 groups
    /// with two lagging followers each. Larger records are bounded by bytes:
    /// by the log reader's 4 MiB page and by `wire::fit`.
    pub append_entries: u64,
    /// How a leader hands its leadership to the broker placement names.
    pub placement: Placement,
    /// How many groups on this broker may be in an election at once when
    /// the disk or CPU is not keeping up. The rest wait their turn, so the
    /// vote fsyncs of one round cannot outlast the election timeout and set
    /// off another. The runtime lowers it while this broker's vote saves
    /// are slow, to no less than 8, and raises it up to four times this
    /// while fewer than one round in eight loses and the vote-save queue
    /// drains in a quarter of `election_min`. 0 takes the bound off.
    /// See `docs/per-shard-raft.md`, "Many groups electing at once".
    pub max_elections_at_once: usize,
    /// How many group threads run the groups' openraft tasks, a few groups
    /// to each, so wakes inside a group stay on one thread. `0` runs them
    /// on the runtime each group is opened on. Defaults to
    /// one per four cores, at most 8, and none under eight cores. See
    /// docs/per-shard-raft.md, "Group threads".
    pub group_threads: usize,
    /// How many threads run cache groups, apart from the stream groups.
    /// `0` places them as stream groups are placed. Defaults to as many as
    /// `group_threads`, and one from four cores up where stream groups get
    /// none.
    pub cache_threads: usize,
    /// How long a leader holds an append that carries only a new commit
    /// index, for the next append to carry it instead. Followers, and the
    /// subscribers they serve, learn of a commit up to this much later, so
    /// it is zero by default: only an append that is ready already replaces
    /// one. Shorter than `heartbeat`. See docs/per-shard-raft.md, "A commit
    /// goes at once".
    pub commit_hold: Duration,
    /// How long a heartbeat waits for others to the same broker, so the
    /// heartbeats of every group handed off within it go as one message.
    /// Appends that carry entries never wait. It only ages a leader's lease:
    /// the lease counts from when openraft handed the heartbeat off, before
    /// this wait. Shorter than `heartbeat`; zero sends each on its own. See
    /// docs/per-shard-raft.md, "Heartbeats sent together".
    pub beat_window: Duration,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            tick: Duration::from_millis(50),
            heartbeat: Duration::from_millis(200),
            max_peer_deadline: Duration::from_millis(800),
            idle_heartbeat: Duration::from_secs(2),
            idle_after: Duration::from_secs(5),
            election_min: Duration::from_secs(1),
            election_max: Duration::from_secs(2),
            cache_snapshot_every: 16_384,
            cache_log_keep: 1_024,
            backup_hold: Duration::from_secs(600),
            // Anyone who reaches the metrics port can start a hold, so all of
            // them together take at most a tenth of the 50 GiB volume the
            // Helm chart gives a broker, and one busy cache a fifth of that.
            backup_hold_shard_bytes: 1 << 30,
            backup_hold_broker_bytes: 5 << 30,
            // A quarter under the follower's promise, which holds for
            // clocks up to 10% off.
            lease: Duration::from_millis(1500),
            clock_drift_ppm: 100_000,
            // An exact mark is a second synced write, and a witness
            // rewrite, on every flush round of every member.
            log_mark: LogMarkMode::Batched(Duration::from_secs(1)),
            tail_cache_bytes: TailBudget::DEFAULT_LIMIT_BYTES,
            append_entries: 1024,
            placement: Placement::default(),
            max_elections_at_once: 64,
            group_threads: default_group_threads(),
            cache_threads: default_cache_threads(),
            commit_hold: Duration::ZERO,
            beat_window: Duration::from_millis(1),
        }
    }
}

/// The elections on a broker, as its ticker last counted them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ElectionLoad {
    /// Members let stand whose election is not over.
    pub in_flight: usize,
    /// Members whose wait for a leader ran out and that wait for a place.
    pub waiting: usize,
    /// How many may be in flight now. It moves between 8 (or the bound,
    /// if lower) and [`RuntimeConfig::max_elections_at_once`] with how long
    /// this broker's vote saves take.
    pub limit: usize,
    /// The most that were in flight at once since the ticker started.
    pub peak: usize,
    /// Elections that ended in a lead, a heard leader or a granted vote,
    /// and that were given up as lost, since the ticker started.
    pub won: u64,
    pub lost: u64,
    /// Times the limit was cut below where it stood.
    pub cuts: u64,
    /// Vote saves under way on this broker when the ticker last looked.
    pub saving: u64,
}

/// How long one piece of a snapshot may take to send and be answered. The
/// last piece's answer waits for the install as well.
pub(super) const SNAPSHOT_PIECE_MILLIS: u64 = 10_000;

/// One group thread per four cores the process may use, at most 8.
///
/// Under eight cores there are none. The broker runtime already runs a
/// worker per core, so a group thread there is one more runnable thread
/// than the machine has cores, and with so few workers there are few
/// cross-worker wakes for it to save.
pub(crate) fn default_group_threads() -> usize {
    group_threads_for(std::thread::available_parallelism().map_or(1, std::num::NonZero::get))
}

pub(crate) fn group_threads_for(cores: usize) -> usize {
    if cores < 8 { 0 } else { (cores / 4).min(8) }
}

/// `count` group threads, or none. A broker that cannot start them runs its
/// groups on its own runtime, which is slower but the same otherwise.
fn start_group_threads(count: usize) -> Option<GroupThreads> {
    if count == 0 {
        return None;
    }
    GroupThreads::start(count)
        .inspect_err(|err| {
            tracing::warn!(error = %err, count, "could not start Raft group threads, so groups run on the broker runtime");
        })
        .ok()
}

pub(crate) fn default_cache_threads() -> usize {
    cache_threads_for(std::thread::available_parallelism().map_or(1, std::num::NonZero::get))
}

/// As many cache group threads as stream group threads, and one from four
/// cores up where stream groups have none. Separate threads keep a cache's
/// core from queueing behind stream groups opened in bulk, which left lease
/// reads waiting seconds (#3470, #3577). Under four cores every group shares
/// the broker runtime, which has too few workers to give one up.
pub(crate) fn cache_threads_for(cores: usize) -> usize {
    match group_threads_for(cores) {
        0 if cores >= 4 => 1,
        threads => threads,
    }
}

/// Cache groups' own threads, or none when `count` is 0. Tenants size
/// caches themselves, so they are not assumed few.
fn start_cache_threads(count: usize) -> Option<GroupThreads> {
    if count == 0 {
        return None;
    }
    GroupThreads::start_named(count, "felix-raft-group-cache")
        .inspect_err(|err| {
            tracing::warn!(error = %err, "could not start the Raft cache group threads, so cache groups share the stream groups' threads");
        })
        .ok()
}

fn wall_clock_micros() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.map_or(0, |now| now.as_micros() as u64)
}

impl RuntimeConfig {
    /// How long a leader waits for a follower's answer to an append or a
    /// heartbeat, and a follower for its leader's to a written report,
    /// before it gives the call up and tries again. A shard cannot commit
    /// over a link whose round trip is longer.
    ///
    /// It is [`Self::max_peer_deadline`], 800 ms by default, cut to the
    /// shortest election timeout less one heartbeat where that is shorter,
    /// and never under the heartbeat. The lease is not stretched by it: it
    /// counts from when a message was handed off, never from its answer.
    pub fn peer_deadline(&self) -> Duration {
        self.max_peer_deadline
            .min(self.election_min.saturating_sub(self.heartbeat))
            .max(self.heartbeat)
    }

    pub(crate) fn raft(&self, kind: ShardKind) -> Result<Config, InvalidTimers> {
        if self.tick.is_zero() {
            return Err(InvalidTimers("the tick interval is zero".into()));
        }
        if self.commit_hold >= self.heartbeat {
            return Err(InvalidTimers(
                "the commit hold is not shorter than the heartbeat".into(),
            ));
        }
        if self.beat_window >= self.heartbeat {
            return Err(InvalidTimers(
                "the heartbeat window is not shorter than the heartbeat".into(),
            ));
        }
        if self.idle_heartbeat < self.heartbeat {
            return Err(InvalidTimers(
                "the idle heartbeat is shorter than the heartbeat".into(),
            ));
        }
        if !self.lease_fits() {
            return Err(InvalidTimers(format!(
                "a lease of {:?} can outlast a follower's promise of {:?} on clocks {} ppm off",
                self.lease, self.election_max, self.clock_drift_ppm
            )));
        }
        let millis = |duration: Duration| duration.as_millis() as u64;
        Config {
            cluster_name: "felix-shard".into(),
            // openraft paces nothing by this with its tick off: the node
            // ticker sends each heartbeat (`Group::tick`). What is left is
            // the deadline openraft gives every append and heartbeat.
            heartbeat_interval: millis(self.peer_deadline()),
            election_timeout_min: millis(self.election_min),
            election_timeout_max: millis(self.election_max),
            max_payload_entries: self.append_entries,
            // The node ticker paces each leader's heartbeats, slower once
            // the group is idle, which openraft's fixed interval cannot.
            enable_tick: false,
            // openraft's election timer starts only once the member's pace
            // says its leader is gone (`Group::tick`). On from the start, it
            // would depose an idle leader between two slow heartbeats.
            enable_elect: false,
            // A stream shard's log is its data. Raft logs take no retention
            // (#2602): entries leave only by an openraft purge, and a
            // snapshot must not cause one. A cache
            // shard's state is in its snapshot, so its log is cut to it.
            // openraft checks the policy after each batch of messages, not
            // on its tick, which is off.
            snapshot_policy: match kind {
                ShardKind::Cache if self.cache_snapshot_every > 0 => {
                    SnapshotPolicy::LogsSinceLast(self.cache_snapshot_every)
                }
                _ => SnapshotPolicy::Never,
            },
            // For a stream shard a snapshot that is taken anyway purges
            // nothing. The default keeps only the last 1,000 entries.
            max_in_snapshot_log_to_keep: match kind {
                ShardKind::Cache if self.cache_snapshot_every > 0 => self.cache_log_keep,
                _ => u64::MAX,
            },
            // The deadline of one piece of a snapshot, which also sizes it.
            install_snapshot_timeout: SNAPSHOT_PIECE_MILLIS,
            // A voter that comes back with a shorter log stops its leader.
            // A copy that lost records rejoins under a new copy id instead.
            allow_log_reversion: Some(false),
            // A member whose stored vote is its own committed one stands
            // for the next term as it starts. It promised nobody, so it
            // skips the vote hold too (`Group::open`).
            enable_leader_restore: Some(true),
            // A member raises its term only once a majority would vote for
            // it. Without this, a member nobody hears raises its term at
            // every timeout and deposes the leader when it is heard again.
            // A transfer target still stands at once, so one transfer
            // costs at most one term.
            enable_pre_vote: Some(true),
            // openraft keeps six ring buffers of this many slots per member
            // for its `runtime-stats` feature, which is off: about 360 KB a
            // member at the default 1,024.
            log_stage_capacity: Some(1),
            ..Config::default()
        }
        .validate()
        .map_err(|err| InvalidTimers(err.to_string()))
    }
}

impl RuntimeConfig {
    /// `lease * (1 + p) / (1 - p) <= election_max`: the leader's lease on
    /// a fast clock ends before a follower's promise on a slow one.
    fn lease_fits(&self) -> bool {
        const MILLION: u128 = 1_000_000;
        let drift = u128::from(self.clock_drift_ppm);
        drift < MILLION
            && self.lease.as_nanos() * (MILLION + drift)
                <= self.election_max.as_nanos() * (MILLION - drift)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the Raft timers are not usable: {0}")]
pub struct InvalidTimers(String);

#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    #[error("the runtime has shut down")]
    Closed,
    #[error("the shard already has a group here")]
    AlreadyOpen,
    /// A close of the shard's last member has not finished. Until it has,
    /// that member may still write to the log. Try again after the close
    /// returns.
    #[error("the shard's last group here is still stopping")]
    Closing,
    /// The log cannot be a Raft log, its Raft state does not read back, or
    /// the files could not be opened. Kept as the source, so a caller can
    /// tell an exhausted open-file limit, which is worth a retry.
    #[error("the group's log could not be opened")]
    Log(#[from] io::Error),
    #[error("the group did not start: {0}")]
    Raft(String),
    /// A re-form stopped this copy in its epoch. Nothing runs on it, and the
    /// next open after a leader of the epoch is heard rejoins it under a
    /// new copy id. See `docs/per-shard-raft.md`, "Re-forming a group".
    #[error("{0}")]
    Stopped(StoppedCopy),
}

#[derive(Debug, thiserror::Error)]
pub enum InitializeError {
    #[error("the shard has no group here")]
    NoSuchGroup,
    /// A member forms a group only from a set that names it. A copy wiped
    /// since has a new id, so it cannot start the group again on an empty log.
    #[error("{0} is not in the first member set")]
    NotAMember(MemberId),
    #[error("the group was not formed: {0}")]
    Raft(String),
}

/// Why a member set was not found untouched by any group.
#[derive(Debug, thiserror::Error)]
pub enum NotBlank {
    #[error("the shard has no group here")]
    NoSuchGroup,
    #[error("{0} did not answer: {1}")]
    Unanswered(MemberId, String),
    #[error("{0} already holds a vote or an entry of a group")]
    Formed(MemberId),
    #[error("{0}: {reason}", reason = group::REACHED_BEFORE)]
    ReachedBefore(MemberId),
}

impl NotBlank {
    /// Whether the set was refused because an earlier copy held records,
    /// here or on a peer, so only an operator re-form opens it.
    pub fn held_records(&self) -> bool {
        match self {
            Self::ReachedBefore(_) => true,
            Self::Unanswered(_, why) => why.contains(group::REACHED_BEFORE),
            _ => false,
        }
    }
}

/// A member [`GroupRuntime::open_copy`] started.
pub struct OpenedMember {
    /// This broker and the copy id the directory holds.
    pub member: MemberId,
    /// The shard's log. Close it once the member is closed.
    pub log: FrameStore,
    /// Set when the directory's copy was rotated.
    pub rotation: Option<Rotation>,
    /// What reclaiming the copies earlier rotations kept did at open. The
    /// ones it held are tried again as the group commits.
    pub kept: KeptReport,
}

/// The name a shard's marks go by at the data root. It is on disk, so it
/// must not change: names come from users and may hold any character, so
/// each is length-prefixed, and the kind is a fixed tag.
pub(super) fn mark_name(shard: &ShardKey) -> String {
    let ShardKey {
        tenant_id,
        namespace,
        stream,
        shard,
        kind,
    } = shard;
    let kind = match kind {
        ShardKind::Stream => "stream",
        ShardKind::Cache => "cache",
    };
    format!(
        "{}:{tenant_id}/{}:{namespace}/{}:{stream}/{shard}/{kind}",
        tenant_id.len(),
        namespace.len(),
        stream.len()
    )
}

/// What a member is doing in its group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Leader,
    Candidate,
    Follower,
    Learner,
    Stopped,
}

/// What a leader reports to the control plane for one group it leads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedReport {
    pub group: GroupId,
    /// The committed log id.
    pub at: LogPoint,
    /// The voters, when the membership is committed at `at` and not joint.
    pub voters: Option<BTreeSet<MemberId>>,
}

/// A member's view of its group, as of its last state change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupStatus {
    pub member: MemberId,
    pub role: Role,
    pub term: u64,
    /// The leader this member follows, itself included, while it is heard:
    /// a follower names none once its leader is silent past its election
    /// wait, and a leader names none once no majority answered it within
    /// its followers' wait. Under pre-vote a cut-off member keeps its term,
    /// and with it openraft's leader. Readers are served only while this
    /// names one.
    pub leader: Option<MemberId>,
    /// The leader openraft names at this member's term, heard lately or
    /// not. Enough to forward a request to, which fails if it is gone.
    pub leader_hint: Option<MemberId>,
    pub last_index: Option<u64>,
    /// The last entry this member's log has written since it was opened,
    /// fsynced or not. A power cut can still take it.
    pub written: Option<LogPoint>,
    /// The last entry on disk. Votes, a follower's answer and the commit
    /// index count this one.
    pub flushed: Option<LogPoint>,
    /// The commit index as openraft last published it. It is published
    /// after the entries are handed on to be applied, so for a moment it
    /// can be below the read bound. Never read it as a limit on the bound.
    pub committed: Option<u64>,
    /// Timer checks the ticker sent this member.
    pub ticks: u64,
    /// Timer checks dropped because the group had not taken one by the next
    /// interval. It rises while a group is too busy to look at its timers.
    pub dropped_ticks: u64,
    /// Calls made to openraft for publishes. Each carries every batch that
    /// was queued when it was made, so under load this is well below the
    /// number of batches.
    pub client_writes: u64,
    /// Where the membership stands against the control plane's target.
    pub membership: MembershipProgress,
    /// The member's applied log holds the offset-rule marker: from here on
    /// an entry that holds no record takes no offset.
    pub offset_rule: bool,
}

/// A leader's replication to one other member of its group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowerProgress {
    pub member: MemberId,
    /// False for a learner, which copies the log without voting.
    pub voter: bool,
    /// The last entry the leader knows this member holds. `None` until the
    /// member's first answer.
    pub matched: Option<u64>,
    /// The member answered lately, by the leader's own heartbeat window.
    pub live: bool,
    /// Set when replication to this member is halted by a damaged cold frame
    /// in the leader's log.
    pub halted: Option<String>,
}

enum Slot {
    /// Reserved by an open that is still starting the member.
    Opening,
    Open(Arc<Group>),
    /// A memory group. Only the memory calls reach it: every path that
    /// takes a Raft member, peer messages and membership changes among them,
    /// finds none here.
    Memory(Arc<MemoryGroup>),
    /// Held by a close until the member has stopped, so no second member
    /// starts on the log while the first can still write to it.
    Closing(Arc<Group>),
}

/// A shard's slot while its member starts. Dropped before the member is
/// placed, by a failed or abandoned open, it frees the slot.
struct Reserved<'a> {
    registry: &'a Registry,
    shard: Option<Arc<ShardKey>>,
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        if let Some(shard) = self.shard.take() {
            let mut slots = self.registry.slots.write();
            if matches!(slots.by_shard.get(&shard), Some(Slot::Opening)) {
                slots.by_shard.remove(&shard);
            }
        }
    }
}

pub(crate) struct Registry {
    slots: parking_lot::RwLock<Slots>,
    /// The open groups, as the ticker walks them. Replaced whole on every
    /// open and close, so a tick takes no lock.
    ticked: ArcSwap<Vec<Arc<Group>>>,
    /// Times the ticker ended on a panic and was started again.
    pub(crate) ticker_restarts: AtomicU64,
    /// Shared by every group's log, and read by the ticker for its gauge.
    pub(crate) tail_budget: Arc<TailBudget>,
    /// The peer brokers this runtime's calls could not reach.
    pub(crate) reach: Arc<Reach>,
    /// How long this broker's vote saves take, for the election bound.
    pub(crate) vote_saves: Arc<ticker::VoteSaves>,
    election_load: parking_lot::Mutex<ElectionLoad>,
    /// Shard lookups by [`Self::get`] and [`Self::holds`], for tests.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) lookups: AtomicU64,
    /// Makes the ticker's next interval panic.
    #[cfg(test)]
    pub(crate) trip_ticker: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct Slots {
    /// Ordered, so the ticked view comes out in shard order without a sort
    /// under the lock: a fixed tick order lets a simulation seed replay.
    by_shard: BTreeMap<Arc<ShardKey>, Slot>,
    closed: bool,
}

impl Registry {
    pub(crate) fn ticked(&self) -> Arc<Vec<Arc<Group>>> {
        self.ticked.load_full()
    }

    pub(crate) fn set_election_load(&self, load: ElectionLoad) {
        *self.election_load.lock() = load;
    }

    fn publish(&self, slots: &Slots) {
        let open: Vec<_> = slots
            .by_shard
            .values()
            .filter_map(|slot| match slot {
                Slot::Open(group) => Some(Arc::clone(group)),
                Slot::Opening | Slot::Closing(_) | Slot::Memory(_) => None,
            })
            .collect();
        self.ticked.store(Arc::new(open));
    }

    pub(super) fn get(&self, shard: &ShardKey) -> Option<Arc<Group>> {
        #[cfg(any(test, feature = "testing"))]
        self.lookups.fetch_add(1, Ordering::Relaxed);
        match self.slots.read().by_shard.get(shard) {
            Some(Slot::Open(group)) => Some(Arc::clone(group)),
            _ => None,
        }
    }

    fn memory(&self, shard: &ShardKey) -> Option<Arc<MemoryGroup>> {
        match self.slots.read().by_shard.get(shard) {
            Some(Slot::Memory(group)) => Some(Arc::clone(group)),
            _ => None,
        }
    }

    fn holds(&self, shard: &ShardKey) -> bool {
        #[cfg(any(test, feature = "testing"))]
        self.lookups.fetch_add(1, Ordering::Relaxed);
        matches!(self.slots.read().by_shard.get(shard), Some(Slot::Open(_)))
    }
}

/// This broker's member of every Raft group it holds.
///
/// Cheap to clone; every clone is the same runtime.
#[derive(Clone)]
pub struct GroupRuntime {
    inner: Arc<Inner>,
}

struct Inner {
    broker: String,
    tick: Duration,
    log_mark: LogMarkMode,
    timers: Timers,
    raft: Arc<Config>,
    /// What a cache shard's member runs on: it snapshots and purges.
    raft_cache: Arc<Config>,
    transport: Arc<dyn RaftTransport>,
    registry: Arc<Registry>,
    /// The broker's part in each shard's terms here.
    hook: OnceLock<Arc<dyn TermHook>>,
    /// See [`GroupRuntime::report_cache_changes`].
    cache_changes: OnceLock<Arc<dyn felix_storage::CacheObserver>>,
    /// The clock cache shards opened from here on stamp by.
    clock: parking_lot::RwLock<Clock>,
    stop: CancellationToken,
    ticker: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Every data root a member opened here keeps marks at, once each. The
    /// shutdown writes their last batch even after the members closed.
    mark_roots: parking_lot::Mutex<Vec<MarkLog>>,
    placement: Placement,
    placed_budget: Arc<placed::Budget>,
    /// The members this broker's leaders could not send a snapshot to.
    unsendable: Arc<Unsendable>,
    /// See [`GroupRuntime::ack_incarnation`].
    acked: Arc<AtomicU64>,
    /// Copies a re-form stopped, by shard: no member runs on them.
    stopped: parking_lot::Mutex<BTreeMap<ShardKey, StoppedMember>>,
    /// See [`GroupRuntime::admit`].
    admitted: parking_lot::Mutex<BTreeMap<ShardKey, Arc<Admission>>>,
    /// See [`GroupRuntime::admit_until`].
    admitted_until: parking_lot::Mutex<Option<tokio::time::Instant>>,
    /// See [`GroupRuntime::stand_after`].
    stands_after: OnceLock<CancellationToken>,
    /// See [`GroupRuntime::carry_snapshot_offsets_when`].
    carry_offsets: OnceLock<super::machine::CarryOffsets>,
    /// See [`GroupRuntime::propose_batch_entries_when`].
    batch_entries: OnceLock<super::machine::CarryOffsets>,
    /// See [`GroupRuntime::propose_cache_batch_entries_when`].
    cache_batch_entries: OnceLock<super::machine::CarryOffsets>,
    /// See [`GroupRuntime::hold_for_backup`].
    backup_hold: Arc<BackupHold>,
    /// See [`RuntimeConfig::group_threads`].
    threads: Option<GroupThreads>,
    /// See [`start_cache_threads`].
    cache_threads: Option<GroupThreads>,
    /// The runtime this one was started on: the broker's. Work that must
    /// not hold up a group thread runs here, such as follower fanout.
    home: Option<tokio::runtime::Handle>,
}

impl Inner {
    /// A place for a new group of `kind`: cache groups on their own thread,
    /// stream groups on theirs. `None` runs it on the broker runtime.
    fn place(&self, kind: ShardKind) -> Option<super::executor::Placed> {
        let threads = match kind {
            ShardKind::Cache => self.cache_threads.as_ref().or(self.threads.as_ref()),
            ShardKind::Stream => self.threads.as_ref(),
        };
        threads.map(GroupThreads::place)
    }
}

/// A copy an open found stopped, which rejoins once a leader is heard
/// committing past its last entry.
struct StoppedMember {
    group: GroupId,
    member: MemberId,
    /// The marker's epoch, so a stop in a later epoch starts over.
    epoch: u64,
    /// The index of its last entry when it stopped.
    last: Option<u64>,
    heard: bool,
}

impl GroupRuntime {
    /// A runtime for `broker` with its ticker running and no groups.
    pub fn start(
        broker: impl Into<String>,
        config: RuntimeConfig,
        transport: Arc<dyn RaftTransport>,
    ) -> Result<Self, InvalidTimers> {
        Self::start_on(broker, config, transport, None)
    }

    /// [`Self::start`], with heartbeats batched and sent on
    /// `transport_home`, the peer transport's own runtime when it has one.
    /// Without it they go from the runtime this is called on.
    pub fn start_on(
        broker: impl Into<String>,
        config: RuntimeConfig,
        transport: Arc<dyn RaftTransport>,
        transport_home: Option<tokio::runtime::Handle>,
    ) -> Result<Self, InvalidTimers> {
        let runtime = Self::without_ticker_on(broker, config, transport, transport_home)?;
        runtime.start_ticker();
        Ok(runtime)
    }

    /// The runtime with no ticker: its groups never notice a timeout.
    #[cfg(test)]
    pub(crate) fn without_ticker(
        broker: impl Into<String>,
        config: RuntimeConfig,
        transport: Arc<dyn RaftTransport>,
    ) -> Result<Self, InvalidTimers> {
        Self::without_ticker_on(broker, config, transport, None)
    }

    fn without_ticker_on(
        broker: impl Into<String>,
        config: RuntimeConfig,
        transport: Arc<dyn RaftTransport>,
        transport_home: Option<tokio::runtime::Handle>,
    ) -> Result<Self, InvalidTimers> {
        let started = tokio::time::Instant::now();
        Ok(Self {
            inner: Arc::new(Inner {
                broker: broker.into(),
                tick: config.tick,
                log_mark: config.log_mark,
                timers: Timers {
                    started,
                    tick: config.tick.as_millis() as u64,
                    heartbeat: config.heartbeat.as_millis() as u64,
                    peer_deadline: config.peer_deadline(),
                    idle_heartbeat: config.idle_heartbeat.as_millis() as u64,
                    idle_after: config.idle_after.as_millis() as u64,
                    election_min: config.election_min.as_millis() as u64,
                    election_max: config.election_max.as_millis() as u64,
                    lease: config.lease.as_millis() as u64,
                    max_elections_at_once: config.max_elections_at_once,
                    commit_hold: config.commit_hold,
                },
                raft: Arc::new(config.raft(ShardKind::Stream)?),
                raft_cache: Arc::new(config.raft(ShardKind::Cache)?),
                transport: super::beats::Beats::for_config(transport, &config, transport_home),
                clock: parking_lot::RwLock::new(Arc::new(wall_clock_micros)),
                registry: Arc::new(Registry {
                    slots: parking_lot::RwLock::default(),
                    ticked: ArcSwap::default(),
                    ticker_restarts: AtomicU64::new(0),
                    tail_budget: TailBudget::new(config.tail_cache_bytes),
                    reach: Arc::new(Reach::new(started, config.heartbeat)),
                    vote_saves: Arc::default(),
                    election_load: parking_lot::Mutex::default(),
                    #[cfg(any(test, feature = "testing"))]
                    lookups: AtomicU64::new(0),
                    #[cfg(test)]
                    trip_ticker: std::sync::atomic::AtomicBool::new(false),
                }),
                hook: OnceLock::new(),
                cache_changes: OnceLock::new(),
                stop: CancellationToken::new(),
                ticker: parking_lot::Mutex::new(None),
                mark_roots: parking_lot::Mutex::default(),
                placed_budget: Arc::new(placed::Budget::new(&config.placement)),
                unsendable: Arc::default(),
                acked: Arc::default(),
                stopped: parking_lot::Mutex::default(),
                admitted: parking_lot::Mutex::default(),
                admitted_until: parking_lot::Mutex::default(),
                stands_after: OnceLock::new(),
                carry_offsets: OnceLock::new(),
                batch_entries: OnceLock::new(),
                cache_batch_entries: OnceLock::new(),
                backup_hold: Arc::new(BackupHold::new(backup_hold::Limits {
                    length: config.backup_hold,
                    shard_bytes: config.backup_hold_shard_bytes,
                    broker_bytes: config.backup_hold_broker_bytes,
                })),
                placement: config.placement,
                threads: start_group_threads(config.group_threads),
                cache_threads: start_cache_threads(config.cache_threads),
                home: tokio::runtime::Handle::try_current().ok(),
            }),
        })
    }

    /// Get `hook` ready for each term a shard is served in here, and tell
    /// it when the term ends: a term is served only once the hook's
    /// [`TermHook::term_starting`] answers. See `docs/per-shard-raft.md`,
    /// "When a leader opens".
    ///
    /// Call it before the first [`Self::open_copy`]: a group opened earlier
    /// serves its terms with no hook. Only the first call counts.
    pub fn report_to(&self, hook: Arc<dyn TermHook>) {
        let _ = self.inner.hook.set(hook);
    }

    /// Tell `observer` of every change a cache shard's applied entries make
    /// here, for cache watches. Call it before the first
    /// [`Self::open_copy`], as [`Self::report_to`]. Only the first call counts.
    pub fn report_cache_changes(&self, observer: Arc<dyn felix_storage::CacheObserver>) {
        let _ = self.inner.cache_changes.set(observer);
    }

    #[cfg(test)]
    pub(crate) fn set_clock(&self, clock: Clock) {
        *self.inner.clock.write() = clock;
    }

    /// Members opened from here on vote and replicate but do not stand,
    /// take their old leadership back or take a transfer until `registered`
    /// is cancelled. For a broker that opens its members before it has
    /// registered: it serves no client yet, so a group it led would serve
    /// nobody while a peer that could lead it waits. Only the first call
    /// counts.
    pub fn stand_after(&self, registered: CancellationToken) {
        let _ = self.inner.stands_after.set(registered);
    }

    /// Put this broker's cache snapshots off for
    /// [`RuntimeConfig::backup_hold`], then wait a few seconds at most for
    /// any already being built. Call it before reading the ends a backup
    /// point is made of: a snapshot past the point would leave the copy with
    /// nothing to cut back to.
    ///
    /// A member whose log reaches a bound under the hold snapshots all the
    /// same, which is logged and counted. A follower too far behind for its
    /// leader's log is sent the leader's last snapshot.
    pub async fn hold_for_backup(&self) {
        if self.inner.backup_hold.extend() {
            tokio::spawn(check_holds(Arc::downgrade(&self.inner)));
        }
        let groups = self.inner.registry.ticked();
        let built = async {
            for group in groups.iter() {
                group.backup_hold().built().await;
            }
        };
        if tokio::time::timeout(BUILD_WAIT, built).await.is_err() {
            tracing::warn!(
                "a cache snapshot was still being built when a backup point was read; check the copy with restore-point --check"
            );
        }
    }

    /// Stream snapshots of members opened from here on carry the offset
    /// after their last entry whenever `gate` says so: once the fleet has
    /// finalized `raft_snapshot_offsets`, which a member that predates it
    /// would refuse. Until then they keep the layout every member reads.
    /// Only the first call counts.
    pub fn carry_snapshot_offsets_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.inner.carry_offsets.set(Arc::new(gate));
    }

    /// Members opened from here on, leading a stream shard, propose a
    /// publish of several records as one entry whenever `gate` says so: once
    /// the fleet has finalized `raft_batch_entries`, which a member that
    /// predates it would refuse. Until then each record is an entry. Every
    /// member applies both, whatever `gate` says. Only the first call counts.
    pub fn propose_batch_entries_when(&self, gate: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.inner.batch_entries.set(Arc::new(gate));
    }

    /// Members opened from here on, leading a cache shard, propose the
    /// writes drained together as one entry whenever `gate` says so: once the
    /// fleet has finalized `raft_cache_batch_entries`, which a member that
    /// has only `raft_batch_entries` would refuse. Until then each write is
    /// an entry. Every member applies both, whatever `gate` says. Only the
    /// first call counts.
    pub fn propose_cache_batch_entries_when(
        &self,
        gate: impl Fn() -> bool + Send + Sync + 'static,
    ) {
        let _ = self.inner.cache_batch_entries.set(Arc::new(gate));
    }

    pub(crate) fn start_ticker(&self) {
        let inner = &self.inner;
        let mut ticker = inner.ticker.lock();
        if ticker.is_none() && !inner.stop.is_cancelled() {
            *ticker = Some(tokio::spawn(ticker::supervise(
                Arc::clone(&inner.registry),
                inner.tick,
                inner.timers,
                inner.stop.clone(),
            )));
        }
    }

    /// Start this broker's member of `group` on `log`, as copy `copy`.
    ///
    /// `log` must be a Raft log that fsyncs on commit. The member resumes
    /// from what the log holds: its vote, its entries and its membership. A
    /// member on an empty log waits to be told its group's first members
    /// ([`Self::initialize`]) or to hear from a leader.
    ///
    /// Nothing here checks that the directory may still hold copy `copy`,
    /// and no marks are kept, so only tests open a member this way. A
    /// broker opens its members through [`Self::open_copy`].
    #[cfg(any(test, feature = "testing"))]
    pub async fn open(&self, group: GroupId, copy: u64, log: FrameStore) -> Result<(), OpenError> {
        self.open_in_epoch(group, 0, copy, log).await
    }

    /// As [`Self::open`], for a copy of re-form epoch `reform_epoch`.
    #[cfg(any(test, feature = "testing"))]
    pub async fn open_in_epoch(
        &self,
        group: GroupId,
        reform_epoch: u64,
        copy: u64,
        log: FrameStore,
    ) -> Result<(), OpenError> {
        let reserved = self.reserve(&group)?;
        let member = MemberId::new(self.inner.broker.clone(), copy);
        self.start_member(reserved, group, reform_epoch, member, log, None, false)
            .await
    }

    /// Start this broker's member of `group` on the shard directory `dir`,
    /// opened as a copy through `root`, a data root that passed the gate.
    ///
    /// The directory keeps its copy id only if it may: an empty directory,
    /// one minted under another storage id, one whose copy the root's marks
    /// do not name, one whose vote or log is below its marks, or one whose
    /// log was poisoned in its last run gets a new copy id that never voted and an
    /// empty log. The member id is this
    /// broker and the copy id in the directory. From here on the vote mark
    /// is synced before a vote is answered and the log mark follows the log
    /// as [`RuntimeConfig::log_mark`] says. See `docs/per-shard-raft.md`,
    /// "Group and member identity".
    pub async fn open_copy(
        &self,
        group: GroupId,
        dir: &Path,
        config: LogConfig,
        root: &CopyRoot,
    ) -> Result<OpenedMember, OpenError> {
        let reserved = self.reserve(&group)?;
        let kept_config = config.clone();
        let shard = group.shard.clone();
        let name = mark_name(&group.shard);
        let opened = match root
            .open_copy(&name, dir, group.to_string(), config.clone())
            .await
        {
            Err(err) if let Some(stopped) = StoppedCopy::of(&err) => {
                if !self.heard_leader(&group, stopped) {
                    return Err(OpenError::Stopped(stopped));
                }
                tracing::info!(shard = ?shard, epoch = stopped.epoch, "a stopped copy heard a leader commit past it and rejoins under a new copy id");
                root.rejoin(&name, dir, group.to_string(), config).await?
            }
            opened => opened?,
        };
        self.inner.stopped.lock().remove(&*group.shard);
        let member = MemberId::new(self.inner.broker.clone(), opened.copy);
        let log = opened.log;
        let earlier = {
            let (dir, spacing) = (dir.to_path_buf(), kept_config.index_spacing_bytes);
            felix_common::blocking::spawn(move || reached_before(&dir, spacing))
                .await
                .map_err(std::io::Error::other)
                .flatten()
        };
        // Out of descriptors says nothing about the kept copies, and holding
        // the group for it would outlast the shortage.
        let earlier = match earlier {
            Err(err) if felix_storage::open_files::exhausted_in(&err) => {
                let _ = log.close().await;
                return Err(OpenError::Log(err));
            }
            earlier => earlier,
        };
        // Read once the open has taken the directory: a rotation carries
        // `raft-epoch` into the fresh one.
        let reform_epoch = {
            let dir = dir.to_path_buf();
            felix_common::blocking::spawn(move || felix_storage::raft_copy::group_epoch(&dir))
                .await
                .map_err(std::io::Error::other)
                .flatten()
        };
        let reform_epoch = match reform_epoch {
            Ok(epoch) => epoch.unwrap_or(0),
            Err(err) => {
                let _ = log.close().await;
                return Err(OpenError::Log(err));
            }
        };
        // A kept copy that cannot be read may hold the group's records.
        let kept_unreadable = earlier.is_err();
        let earlier = earlier.unwrap_or_else(|err| {
            tracing::warn!(dir = %dir.display(), error = %err, "kept shard copies cannot be read, so no group forms on this one");
            true
        });
        if earlier && !kept_unreadable {
            tracing::warn!(
                shard = ?shard,
                "a Raft shard is held: this broker held records of it before and every copy rotated, \
                 so no group forms on it until it is re-formed (docs/per-shard-raft.md, \"Re-forming a group\")"
            );
        }
        let started = self
            .start_member(
                reserved,
                group,
                reform_epoch,
                member.clone(),
                log.clone(),
                Some(opened.marks),
                earlier,
            )
            .await;
        if let Err(err) = started {
            let _ = log.close().await;
            return Err(err);
        }
        let kept = self.reclaim_kept(&shard, dir, kept_config).await;
        Ok(OpenedMember {
            member,
            log,
            rotation: opened.rotation,
            kept,
        })
    }

    /// Delete the kept copies the running member already covers. For the
    /// ones it is behind, a task waits for its saved commit and flushed tail
    /// to reach them and tries again. It ends when the group or the runtime
    /// stops and never deletes anything after that. Failures are logged: a
    /// kept copy left on disk is never worse than one deleted early.
    async fn reclaim_kept(&self, shard: &ShardKey, dir: &Path, config: LogConfig) -> KeptReport {
        let Some(group) = self.inner.registry.get(shard) else {
            return KeptReport::default();
        };
        let (stop, stopped) = (self.inner.stop.clone(), group.stopped());
        let halted = {
            let (stop, stopped) = (stop.clone(), stopped.clone());
            move || stop.is_cancelled() || stopped.is_cancelled()
        };
        let report = match reclaim_kept(dir, group.current_copy(), config.clone(), &halted).await {
            Ok(report) => report,
            Err(err) => {
                tracing::warn!(dir = %dir.display(), error = %err, "could not reclaim kept shard copies");
                return KeptReport::default();
            }
        };
        let Some(mut wait) = report.wait_for() else {
            return report;
        };
        let dir = dir.to_path_buf();
        let (mut commits, mut positions) = (group.commits(), group.positions());
        let covers = |group: &Group, wait: u64| {
            let at = group.current_copy();
            at.committed().is_some_and(|at| at >= Index::new(wait))
                && at.flushed_last().is_some_and(|at| at >= Index::new(wait))
        };
        // The saved commit follows the one in memory with nothing to wake
        // on, so a wait that lacks only the save polls for it.
        let saving = |group: &Group, wait: u64| {
            let at = group.current_copy();
            at.committed_in_memory()
                .is_some_and(|at| at >= Index::new(wait))
                && !at.committed().is_some_and(|at| at >= Index::new(wait))
        };
        tokio::spawn(async move {
            loop {
                while !covers(&group, wait.get()) {
                    let poll = saving(&group, wait.get());
                    tokio::select! {
                        () = stop.cancelled() => return,
                        () = stopped.cancelled() => return,
                        changed = commits.changed() => if changed.is_err() { return },
                        changed = positions.changed() => if changed.is_err() { return },
                        () = tokio::time::sleep(SAVE_POLL), if poll => {}
                    }
                }
                if halted() {
                    return;
                }
                let report = match reclaim_kept(&dir, group.current_copy(), config.clone(), &halted)
                    .await
                {
                    Ok(report) => report,
                    Err(err) => {
                        tracing::warn!(dir = %dir.display(), error = %err, "could not reclaim kept shard copies");
                        return;
                    }
                };
                let Some(next) = report.wait_for() else {
                    return;
                };
                // Covered, yet still held: the pass saw an older state. Wait
                // for the next change instead of spinning.
                if covers(&group, next.get()) {
                    tokio::select! {
                        () = stop.cancelled() => return,
                        () = stopped.cancelled() => return,
                        changed = commits.changed() => if changed.is_err() { return },
                        changed = positions.changed() => if changed.is_err() { return },
                    }
                }
                wait = next;
            }
        });
        report
    }

    /// Hold `group`'s shard while a member starts on it.
    fn reserve(&self, group: &GroupId) -> Result<Reserved<'_>, OpenError> {
        let registry = &self.inner.registry;
        let shard = group.shard.clone();
        let mut slots = registry.slots.write();
        if slots.closed {
            return Err(OpenError::Closed);
        }
        match slots.by_shard.get(&shard) {
            None => {}
            Some(Slot::Closing(_)) => return Err(OpenError::Closing),
            Some(Slot::Memory(group)) if group.stopping() => return Err(OpenError::Closing),
            Some(Slot::Opening | Slot::Open(_) | Slot::Memory(_)) => {
                return Err(OpenError::AlreadyOpen);
            }
        }
        slots.by_shard.insert(shard.clone(), Slot::Opening);
        Ok(Reserved {
            registry,
            shard: Some(shard),
        })
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "each is one fact the start needs"
    )]
    async fn start_member(
        &self,
        mut reserved: Reserved<'_>,
        group: GroupId,
        reform_epoch: u64,
        member: MemberId,
        log: FrameStore,
        marks: Option<CopyMarks>,
        reached_before: bool,
    ) -> Result<(), OpenError> {
        let inner = &self.inner;
        let registry = &inner.registry;
        let host = group::Host {
            hook: inner.hook.get().cloned(),
            clock: Arc::clone(&inner.clock.read()),
            placement: inner.placement.clone(),
            placed_budget: Arc::clone(&inner.placed_budget),
            unsendable: Arc::clone(&inner.unsendable),
            acked: Arc::clone(&inner.acked),
            cache_changes: inner.cache_changes.get().cloned(),
            stands_after: inner.stands_after.get().cloned(),
            carry_offsets: inner.carry_offsets.get().cloned(),
            batch_entries: inner.batch_entries.get().cloned(),
            cache_batch_entries: inner.cache_batch_entries.get().cloned(),
            backup_hold: Arc::clone(&inner.backup_hold),
            thread: inner.place(group.shard.kind),
        };
        let raft = match group.shard.kind {
            ShardKind::Stream => &inner.raft,
            ShardKind::Cache => &inner.raft_cache,
        };
        // Every member on the root shares its mark writes, so they run here,
        // not on the thread of the member that asked (#3503).
        if let (Some(marks), Some(home)) = (&marks, &inner.home) {
            marks.mark_log().run_on(home.clone());
        }
        let group = Group::open(
            group,
            reform_epoch,
            member,
            log,
            marks.map(|marks| (marks, inner.log_mark)),
            Arc::clone(raft),
            Arc::clone(&inner.transport),
            inner.timers,
            host,
            Arc::clone(&registry.tail_budget),
            Arc::clone(&registry.reach),
            Arc::clone(&registry.vote_saves),
        )
        .await?;
        if reached_before {
            group.set_reached_before();
        }
        let group = Arc::new(group);
        group.start_expiry();
        group.drive();
        let placed = {
            let mut slots = registry.slots.write();
            let placed = !slots.closed;
            if placed && let Some(shard) = reserved.shard.take() {
                slots.by_shard.insert(shard, Slot::Open(Arc::clone(&group)));
                registry.publish(&slots);
            }
            placed
        };
        if !placed {
            // The runtime shut down while the member was starting.
            group.shutdown().await;
            return Err(OpenError::Closed);
        }
        if let Some(root) = group.mark_root() {
            let mut roots = inner.mark_roots.lock();
            if !roots.iter().any(|known| known.same_log(root)) {
                roots.push(root.clone());
            }
        }
        Ok(())
    }

    /// Form `shard`'s group from its first member set. Every member in the
    /// set is told the same set. Doing it again, or after the member has
    /// heard from the group, changes nothing.
    pub async fn initialize(
        &self,
        shard: &ShardKey,
        members: BTreeSet<MemberId>,
    ) -> Result<(), InitializeError> {
        let group = self
            .inner
            .registry
            .get(shard)
            .ok_or(InitializeError::NoSuchGroup)?;
        if !members.contains(&group.member) {
            return Err(InitializeError::NotAMember(group.member.clone()));
        }
        group
            .initialize(members)
            .await
            .map_err(InitializeError::Raft)
    }

    /// Ask every other member of `members` whether it has heard from a
    /// group of `shard`. `Ok` only when each one answered within `within`
    /// that it holds no vote and no entry.
    ///
    /// The one member that forms a group asks this first: a set with a
    /// member a group already reached must not be formed a second time,
    /// because the second group would elect on empty logs and overwrite
    /// what the first acknowledged. Silence is not an answer. The question
    /// is a pre-vote, which changes nothing on the member asked.
    pub async fn peers_blank(
        &self,
        shard: &ShardKey,
        members: &BTreeSet<MemberId>,
        within: Duration,
    ) -> Result<(), NotBlank> {
        let group = self
            .inner
            .registry
            .get(shard)
            .ok_or(NotBlank::NoSuchGroup)?;
        if group.reached_before() {
            return Err(NotBlank::ReachedBefore(group.member.clone()));
        }
        let asks = members
            .iter()
            .filter(|member| **member != group.member)
            .map(|member| self.ask_blank(&group, member.clone(), within));
        futures::future::try_join_all(asks).await.map(|_| ())
    }

    /// The first member set of `shard`'s group on `brokers`: this broker's
    /// member, and for every other broker the member it holds, by the copy
    /// id its directory was given. `Ok` only when each of those answered
    /// within `within` that it holds no vote and no entry, as for
    /// [`Self::peers_blank`].
    ///
    /// A copy id is minted where the copy is, so the broker that forms a
    /// group asks for each: a question to a copy id the broker does not
    /// hold is refused with the one it does, and is asked again of that
    /// one. If a copy rotates after it answered, the set names its old id:
    /// the new copy joins only when a target names it.
    pub async fn first_members(
        &self,
        shard: &ShardKey,
        brokers: impl IntoIterator<Item = &str>,
        within: Duration,
    ) -> Result<BTreeSet<MemberId>, NotBlank> {
        let group = self
            .inner
            .registry
            .get(shard)
            .ok_or(NotBlank::NoSuchGroup)?;
        if group.reached_before() {
            return Err(NotBlank::ReachedBefore(group.member.clone()));
        }
        let asks = brokers
            .into_iter()
            .filter(|broker| **broker != *group.member.broker)
            .map(|broker| {
                let group = &group;
                async move {
                    // No copy has id 0, so this asks which one is there.
                    let unknown = MemberId::new(broker, 0);
                    match self.ask(group, unknown.clone(), within).await {
                        Err(Refused::OtherCopy(_, copy)) => {
                            self.ask_blank(group, MemberId::new(broker, copy), within)
                                .await
                        }
                        Err(refused) => Err(NotBlank::Unanswered(unknown, refused.to_string())),
                        Ok(_) => Err(NotBlank::Unanswered(
                            unknown,
                            "answered as a copy with no copy id".into(),
                        )),
                    }
                }
            });
        let mut members: BTreeSet<MemberId> = futures::future::try_join_all(asks)
            .await?
            .into_iter()
            .collect();
        members.insert(group.member.clone());
        Ok(members)
    }

    /// The members a target on `brokers` names: this broker's member, and
    /// for every other broker the copy it holds now, asked as
    /// [`Self::first_members`] asks. For tests that stand in for the control
    /// plane only: [`Self::retarget`] must be passed exactly the members the
    /// control plane stored, and this can name a set it never ordered, which
    /// no re-form would know of (`docs/per-shard-raft.md`, "Where a target
    /// comes from").
    ///
    /// A broker joins a group as a learner only through the copy its
    /// directory holds, opened with [`Self::open_copy`], so its id is asked
    /// for, never guessed. A broker that refuses any other way (silence, an
    /// error, an answer with no copy id) keeps the member the group's
    /// membership already names on it, which leaves that member as it is. One
    /// the membership does not name stops the call. This broker's own member
    /// is in the result only when `brokers` names this broker, so a target can
    /// drain the leader's broker.
    #[cfg(any(test, feature = "testing"))]
    pub async fn target_members(
        &self,
        shard: &ShardKey,
        brokers: impl IntoIterator<Item = &str>,
        within: Duration,
    ) -> Result<BTreeSet<MemberId>, NotBlank> {
        let group = self
            .inner
            .registry
            .get(shard)
            .ok_or(NotBlank::NoSuchGroup)?;
        let known = group.members();
        let brokers: Vec<&str> = brokers.into_iter().collect();
        let names_self = brokers
            .iter()
            .any(|broker| **broker == *group.member.broker);
        let asks = brokers
            .into_iter()
            .filter(|broker| **broker != *group.member.broker)
            .map(|broker| {
                let (group, known) = (&group, &known);
                async move {
                    let unknown = MemberId::new(broker, 0);
                    let refused = match self.ask(group, unknown.clone(), within).await {
                        Err(Refused::OtherCopy(_, copy)) => {
                            return Ok(MemberId::new(broker, copy));
                        }
                        Err(refused) => refused.to_string(),
                        Ok(_) => "answered as a copy with no copy id".into(),
                    };
                    let mut held = known.iter().filter(|member| *member.broker == *broker);
                    match (held.next(), held.next()) {
                        (Some(member), None) => Ok(member.clone()),
                        _ => Err(NotBlank::Unanswered(unknown, refused)),
                    }
                }
            });
        let mut members: BTreeSet<MemberId> = futures::future::try_join_all(asks)
            .await?
            .into_iter()
            .collect();
        if names_self {
            members.insert(group.member.clone());
        }
        Ok(members)
    }

    /// Ask `member` whether a group reached it. `Ok(member)` if not.
    async fn ask_blank(
        &self,
        group: &Group,
        member: MemberId,
        within: Duration,
    ) -> Result<MemberId, NotBlank> {
        match self.ask(group, member.clone(), within).await {
            Ok(Reply::Vote(answer)) if blank(&answer) => Ok(member),
            Ok(Reply::Vote(_)) => Err(NotBlank::Formed(member)),
            Ok(_) => Err(NotBlank::Unanswered(
                member,
                "not an answer to the question".into(),
            )),
            Err(refused) => Err(NotBlank::Unanswered(member, refused.to_string())),
        }
    }

    /// Send `member` a pre-vote of term 0, which changes nothing on it.
    async fn ask(
        &self,
        group: &Group,
        member: MemberId,
        within: Duration,
    ) -> Result<Reply, Refused> {
        let request = RaftRequest {
            group: group.id.clone(),
            reform_epoch: group.reform_epoch,
            to: member,
            beat: super::network::Beat::default(),
            report: crate::raft::network::Ask::Nothing,
            deadline: within,
            body: Request::PreVote(VoteRequest::new(
                Vote {
                    leader_id: LeaderId {
                        term: 0,
                        voted_for: group.member.clone(),
                    },
                    committed: false,
                },
                None,
            )),
        };
        match tokio::time::timeout(within, self.inner.transport.send(request)).await {
            Ok(answer) => answer.map(|RaftReply(reply)| reply),
            Err(_) => Err(Refused::Unreachable(format!("nothing within {within:?}"))),
        }
    }

    /// Why `shard`'s member here stopped, if its core stopped on a storage
    /// error. Such a member answers nothing until it is closed and opened
    /// again: openraft never restarts a core. The open recovers the copy from
    /// disk as after a crash, so it rejoins with only what its disk holds.
    /// See `docs/per-shard-raft.md`, "A member that stops on a storage error".
    pub fn storage_failure(&self, shard: &ShardKey) -> Option<String> {
        self.inner.registry.get(shard)?.storage_failure()
    }

    /// Cold-frame corruption encountered while this broker's member of `shard`
    /// was reading sealed entries for replica catch-up, if still above the
    /// log's purged base (#4019).
    pub fn cold_read_damage(
        &self,
        shard: &ShardKey,
    ) -> Option<felix_storage::raft_log::ReplicationDamage> {
        self.inner.registry.get(shard)?.cold_read_damage()
    }

    /// True when this broker's member of `shard`, a learner of a re-formed
    /// stream, has staged the base below the gap. The caller must close it
    /// and open it again through [`Self::open_copy`], which adopts the base
    /// before the log opens; until then the member refuses the gap snapshot.
    pub fn base_staged(&self, shard: &ShardKey) -> bool {
        self.inner
            .registry
            .get(shard)
            .is_some_and(|group| group.base_staged())
    }

    /// Seal snapshots installed from now on for `shard` under `keys`. Returns
    /// whether the shard's member is open here.
    pub fn begin_sealing(
        &self,
        shard: &ShardKey,
        keys: felix_storage::encryption::SegmentKeys,
    ) -> bool {
        let Some(group) = self.inner.registry.get(shard) else {
            return false;
        };
        group.begin_sealing(keys);
        true
    }

    /// The voter sets of the last membership in this broker's member of
    /// `shard`, committed or not (one, or two while a change is joint;
    /// learners are in none), with the entry that membership is from. Empty
    /// sets and `None` for a copy that holds no membership yet. Read for a
    /// backup point only, so it is not part of [`Self::status`].
    pub fn voter_sets(
        &self,
        shard: &ShardKey,
    ) -> Option<(Vec<BTreeSet<MemberId>>, Option<LogPoint>)> {
        self.inner
            .registry
            .get(shard)
            .map(|group| group.voter_sets())
    }

    /// The brokers that vote in `shard`'s group, as this member's log has
    /// them. Empty until the member has heard from a group.
    pub fn voters(&self, shard: &ShardKey) -> Option<BTreeSet<MemberId>> {
        self.inner.registry.get(shard).map(|group| group.voters())
    }

    /// Stop this broker's member of `shard`'s group and forget it. The log
    /// is left as it is, for the caller to close or reopen. False if the
    /// shard has no group here.
    ///
    /// The shard cannot be opened again until the member has stopped: an
    /// open before that is refused with [`OpenError::Closing`]. That holds
    /// even if the caller drops this future. A close that finds an earlier
    /// one still stopping the member waits for it too, and returns true,
    /// unless [`Self::shutdown`] has taken the member over by then.
    pub async fn close(&self, shard: &ShardKey) -> bool {
        self.inner.stopped.lock().remove(shard);
        if let Some(memory) = self.inner.registry.memory(shard) {
            self.close_memory(memory).await;
            return true;
        }
        let registry = Arc::clone(&self.inner.registry);
        let (shard, group) = {
            let mut slots = registry.slots.write();
            let (shard, group) = match slots.by_shard.get_key_value(shard) {
                Some((shard, Slot::Open(group) | Slot::Closing(group))) => {
                    (Arc::clone(shard), Arc::clone(group))
                }
                Some((_, Slot::Memory(_))) => return false,
                // A slot still opening is its open's to place or free.
                Some((_, Slot::Opening)) | None => return false,
            };
            group.release();
            slots
                .by_shard
                .insert(Arc::clone(&shard), Slot::Closing(Arc::clone(&group)));
            registry.publish(&slots);
            (shard, group)
        };
        // In its own task, so the slot is freed when the member has
        // stopped and not when the caller stops waiting. A retried close
        // waits on the same stop.
        let stopped = tokio::spawn(async move {
            group.shutdown().await;
            let mut slots = registry.slots.write();
            // Only this member's slot: after the first close freed it, the
            // shard may have been opened and be closing again.
            if matches!(slots.by_shard.get(&shard), Some(Slot::Closing(closing)) if Arc::ptr_eq(closing, &group))
            {
                slots.by_shard.remove(&shard);
            }
        });
        let _ = stopped.await;
        true
    }

    /// Tell `shard`'s member here the control plane's target for `term`:
    /// the voters the group should have, and the target's version. The
    /// member that leads takes the steps: it adds each new member as a
    /// learner, changes the voters once the learners have caught up, and
    /// hands the leadership over first if the target leaves it out.
    ///
    /// The member acts on a target only while it leads `term`, so a new
    /// term needs the target told again. A target is kept if it is newer
    /// than the one held, or the same version told for a newer term, and
    /// the leader acts only on one at least as new as its membership.
    /// False if it was not kept, or the shard has no group here.
    pub fn retarget(&self, shard: &ShardKey, target: Target, term: u64) -> bool {
        self.group(shard)
            .is_some_and(|group| group.retarget(target, term))
    }

    /// No target is held for `shard` as of a view fresh enough for `term`,
    /// so its leader in `term` may move by placement. False if a target or
    /// "no target" for `term` or later is already held, or the shard has no
    /// group here.
    pub fn untarget(&self, shard: &ShardKey, term: u64) -> bool {
        self.group(shard).is_some_and(|group| group.untarget(term))
    }

    /// The control plane's placement incarnation has reached `incarnation`.
    /// No leader here acts on a target from a lower one: it was ordered
    /// before a restore that the control plane no longer holds.
    pub fn ack_incarnation(&self, incarnation: u64) {
        self.inner.acked.fetch_max(incarnation, Ordering::AcqRel);
    }

    /// Placement names `broker` as the leader of `shard`. The member that
    /// leads the group hands it the leadership once that broker's member
    /// is a voter and has caught up, paced as [`Placement`] says. A
    /// preference only: the group still elects whoever it can. False if
    /// the preference is not new, or the shard has no group here.
    pub fn prefer(&self, shard: &ShardKey, broker: &str) -> bool {
        self.prefer_as(shard, broker, false)
    }

    /// [`Self::prefer`], saying whether an operator move named `broker`.
    /// An operator's preference is handed over even while a voter is not
    /// answering, as long as the caught-up voters are a majority.
    pub fn prefer_as(&self, shard: &ShardKey, broker: &str, by_operator: bool) -> bool {
        self.group(shard)
            .is_some_and(|group| group.prefer(broker, by_operator))
    }

    /// Return `(locally_removed, local_voter_membership_index)` for `shard`,
    /// or `None` if no open group is running (#3195).
    pub async fn removal_basis(&self, shard: &ShardKey) -> Option<(bool, Option<u64>)> {
        let group = self.group(shard)?;
        group.removal_basis().await
    }

    /// Each placement transfer this broker's member of `shard` asked: the
    /// term it gave up and the broker it asked to take over. Empty if the
    /// shard has no group here.
    #[cfg(any(test, feature = "testing"))]
    pub fn placed_transfers(&self, shard: &ShardKey) -> Vec<(u64, String)> {
        self.group(shard)
            .map(|group| group.placed_transfers.lock().clone())
            .unwrap_or_default()
    }

    /// The most placement transfers this broker ever had in flight at once.
    #[cfg(any(test, feature = "testing"))]
    pub fn placed_transfers_peak(&self) -> usize {
        self.inner.placed_budget.peak()
    }

    /// Wait until every replicated group this broker leads has replicated its
    /// current tail to at least one voting follower. Called on graceful stop
    /// after client writes drain and before peer links close, bounded by the
    /// shutdown drain deadline.
    pub async fn wait_followers_caught_up(&self) {
        let groups: Vec<Arc<Group>> = {
            let slots = self.inner.registry.slots.read();
            slots
                .by_shard
                .values()
                .filter_map(|slot| match slot {
                    Slot::Open(group) => Some(Arc::clone(group)),
                    Slot::Opening | Slot::Closing(_) | Slot::Memory(_) => None,
                })
                .collect()
        };
        futures::future::join_all(groups.iter().map(|group| group.wait_follower_caught_up())).await;
    }

    /// Stop the ticker and every group, then write the batched log marks
    /// once more. Later opens are refused.
    pub async fn shutdown(&self) {
        let inner = &self.inner;
        inner.stop.cancel();
        let ticker = inner.ticker.lock().take();
        if let Some(ticker) = ticker {
            let _ = ticker.await;
        }
        let mut memory = Vec::new();
        let groups: Vec<Arc<Group>> = {
            let mut slots = inner.registry.slots.write();
            slots.closed = true;
            let groups = std::mem::take(&mut slots.by_shard)
                .into_values()
                .filter_map(|slot| match slot {
                    // A member being closed is stopped by its close too.
                    // Both wait for the same stop.
                    Slot::Open(group) | Slot::Closing(group) => {
                        group.release();
                        Some(group)
                    }
                    Slot::Opening => None,
                    Slot::Memory(group) => {
                        memory.push(group);
                        None
                    }
                })
                .collect();
            inner.registry.publish(&slots);
            groups
        };
        futures::future::join_all(memory.iter().map(|group| group.shutdown())).await;
        futures::future::join_all(groups.iter().map(|group| group.shutdown())).await;
        // One last batch per root, so a planned stop leaves every batched log
        // mark at its flushed log, members closed before this included. A
        // hung disk does not hold the stop: the next open marks what it
        // recovered anyway.
        let roots = std::mem::take(&mut *inner.mark_roots.lock());
        let last = futures::future::join_all(roots.iter().map(MarkLog::mark_batched));
        match tokio::time::timeout(LAST_MARK_LIMIT, last).await {
            Ok(results) => {
                for err in results.into_iter().filter_map(Result::err) {
                    tracing::warn!(error = %err, "the last batched log marks were not written");
                }
            }
            Err(_) => tracing::warn!("the last batched log marks timed out"),
        }
        // Not left to Drop: a broker's leading host holds this runtime, so
        // Inner may never drop.
        for threads in [&inner.threads, &inner.cache_threads].into_iter().flatten() {
            threads.stop();
        }
    }

    /// Whether a leader was heard committing past the stopped copy's last
    /// entry since the open that found it stopped. The first such open only
    /// starts listening.
    fn heard_leader(&self, group: &GroupId, stopped: StoppedCopy) -> bool {
        let mut held = self.inner.stopped.lock();
        if let Some(found) = held.get(&*group.shard)
            && found.group == *group
            && Some(found.member.copy) == stopped.copy
            && (found.epoch, found.last) == (stopped.epoch, stopped.last)
        {
            return found.heard;
        }
        let Some(copy) = stopped.copy else {
            return false;
        };
        held.insert(
            (*group.shard).clone(),
            StoppedMember {
                group: group.clone(),
                member: MemberId::new(self.inner.broker.clone(), copy),
                epoch: stopped.epoch,
                last: stopped.last,
                heard: false,
            },
        );
        false
    }

    /// A message for a copy a re-form stopped. It is answered with nothing
    /// but the refusal. An append from a committed leader whose commit is
    /// past the copy's last entry is what lets the next open rejoin it: a
    /// majority without the copy committed it, so the group goes on without
    /// it and a re-run of the re-form needs none of its votes. A leader that
    /// only proves an election may still need the copy, and one from a
    /// broker not `placed` in the group's epoch proves nothing.
    fn stopped_member(&self, group: &GroupId, to: &MemberId, body: &Request, placed: bool) -> bool {
        let mut held = self.inner.stopped.lock();
        let Some(found) = held.get_mut(&*group.shard) else {
            return false;
        };
        if found.group != *group || found.member != *to {
            return false;
        }
        if placed
            && let Request::Append(append) = body
            && append.vote.is_committed()
            && let Some(commit) = &append.leader_commit
        {
            found.heard |= found.last.is_none_or(|last| commit.index > last);
        }
        true
    }

    /// This broker's member of `shard`'s group, if it has one.
    pub fn status(&self, shard: &ShardKey) -> Option<GroupStatus> {
        self.inner.registry.get(shard).map(|group| group.status())
    }

    /// The re-form epoch this broker's member of `shard` was opened at, fixed
    /// for the member's life. `None` when it has no member.
    pub fn reform_epoch(&self, shard: &ShardKey) -> Option<u64> {
        self.inner
            .registry
            .get(shard)
            .map(|group| group.reform_epoch)
    }

    /// Replication to every other member of `shard`'s group, while this
    /// broker's member leads it. `None` when it does not.
    pub fn followers(&self, shard: &ShardKey) -> Option<Vec<FollowerProgress>> {
        self.inner.registry.get(shard)?.followers()
    }

    /// Whether this broker holds a member of `shard`: exactly when
    /// [`Self::status`] is `Some`. Per-message paths ask this, since a
    /// status clones the member's whole Raft metrics.
    pub fn holds(&self, shard: &ShardKey) -> bool {
        self.inner.registry.holds(shard)
    }

    /// Every group this broker holds an open member of, whatever placement
    /// or the copy id report says of it.
    pub fn held_groups(&self) -> Vec<GroupId> {
        self.inner
            .registry
            .ticked()
            .iter()
            .map(|group| group.id.clone())
            .collect()
    }

    /// [`GroupStatus::leader`]`.is_some()` for this broker's member of
    /// `shard`, without building the status. `None` when it holds none.
    pub fn hears_leader(&self, shard: &ShardKey) -> Option<bool> {
        self.group(shard).map(|group| group.hears_leader())
    }

    /// Whether this broker holds a member of `shard` that does not lead it
    /// now.
    pub fn follows(&self, shard: &ShardKey) -> bool {
        self.group(shard).is_some_and(|group| !group.leads())
    }

    /// The term this broker's member leads `shard` in and serves it in
    /// (`lead.rs`), if it does.
    pub fn led_term(&self, shard: &ShardKey) -> Option<u64> {
        self.group(shard)
            .filter(|group| group.leads())
            .and_then(|group| group.open_term())
    }

    /// The term this broker's member leads `shard` in with the term's blank
    /// entry committed, whether or not it is served yet (`lead.rs`). For
    /// asking whether a live leader runs here, not whether it takes writes.
    pub fn started_term(&self, shard: &ShardKey) -> Option<u64> {
        self.group(shard)
            .filter(|group| group.leads())
            .and_then(|group| group.started_term())
    }

    /// Before this broker serves a read of `shard` that could start below
    /// a head trim's floor: a follower applies the leader's read index, and
    /// a leader confirms by a read-index round that it still leads, so
    /// every trim answered before the read is in the member's log. Ok at
    /// once when the shard has no member here.
    pub async fn read_barrier(&self, shard: &ShardKey) -> Result<(), ReadRefused> {
        match self.group(shard) {
            Some(group) => group.read_barrier().await,
            None => Ok(()),
        }
    }

    /// Walk every open member in shard order with no registry lookup and no
    /// clone, folding routing-relevant state into a fingerprint. Returns
    /// `None` if any member hears no leader so the feed runs a full pass.
    pub fn members_fingerprint(&self) -> Option<(usize, u64)> {
        use std::hash::{Hash, Hasher};

        let ticked = self.inner.registry.ticked();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        ticked.len().hash(&mut hasher);
        for group in ticked.iter() {
            (Arc::as_ptr(group) as usize).hash(&mut hasher);
            if !group.fold_fingerprint(&mut hasher) {
                return None;
            }
        }
        Some((ticked.len(), hasher.finish()))
    }

    /// [`Self::led_commits`], with each group's voters when its membership
    /// is committed and not joint. The control plane checks a set change
    /// against them (`docs/per-shard-raft.md`, "Changing a formed group's set").
    pub fn led_reports(&self) -> Vec<LedReport> {
        self.inner
            .registry
            .ticked()
            .iter()
            .filter_map(|group| {
                let (at, voters) = group.led_report()?;
                Some(LedReport {
                    group: group.id.clone(),
                    at,
                    voters,
                })
            })
            .collect()
    }

    /// Walk every led member's committed point and membership log id without
    /// allocating or cloning voters unless `visit` calls the closure.
    pub fn visit_led_reports<F>(&self, mut visit: F)
    where
        F: FnMut(
            &GroupId,
            LogPoint,
            Option<LogPoint>,
            bool,
            &dyn Fn() -> Option<BTreeSet<MemberId>>,
        ),
    {
        let ticked = self.inner.registry.ticked();
        for group in ticked.iter() {
            group.visit_led(&mut visit);
        }
    }

    /// The offset after the entry at `index` in this broker's member of
    /// `group`, read from its log. `None` when no member of that
    /// incarnation is open here or the log cannot say. It can read the log,
    /// so a caller asks only for the groups it is about to report.
    pub fn offset_after(&self, group: &GroupId, index: u64) -> Option<u64> {
        let member = self.group(&group.shard)?;
        if member.id != *group {
            return None;
        }
        member.offset_after_entry(index)
    }

    /// The committed log id of every group this broker leads.
    pub fn led_commits(&self) -> Vec<(GroupId, LogPoint)> {
        self.inner
            .registry
            .ticked()
            .iter()
            .filter_map(|group| Some((group.id.clone(), group.led_commit()?)))
            .collect()
    }

    /// The furthest entry `shard`'s member acknowledged while it leads,
    /// with the term it leads: [`Group::led_acked`]. What a backup point
    /// reads.
    pub fn led_acked(&self, shard: &ShardKey) -> Option<(u64, LogPoint)> {
        self.group(shard)?.led_acked()
    }

    /// [`Self::led_acked`] with the offset after that entry, read from the
    /// log: where a backup point ends. After the offset-rule marker an
    /// entry need not take one offset, so the index cannot say. `None` also
    /// when the log cannot say.
    pub fn led_acked_end(&self, shard: &ShardKey) -> Option<(u64, LogPoint, u64)> {
        let group = self.group(shard)?;
        let (term, last) = group.led_acked()?;
        Some((term, last, group.offset_after_entry(last.index.get())?))
    }

    /// What `shard`'s log holds, as it changes: written as soon as an
    /// append has handed its entries to the log, flushed once they are
    /// fsynced. A publisher's acknowledgement on a stream that does not
    /// fsync on commit waits on the first; everything Raft counts waits on
    /// the second. See `docs/per-shard-raft.md`, "Two signals from one
    /// append".
    pub fn log_positions(
        &self,
        shard: &ShardKey,
    ) -> Option<tokio::sync::watch::Receiver<LogPositions>> {
        self.inner
            .registry
            .get(shard)
            .map(|group| group.positions())
    }

    /// The broker runtime, or the current one if this was built outside a
    /// runtime.
    pub(crate) fn home(&self) -> tokio::runtime::Handle {
        self.inner
            .home
            .clone()
            .unwrap_or_else(tokio::runtime::Handle::current)
    }

    /// How many groups run on each group thread. Empty without them.
    #[cfg(test)]
    pub(crate) fn group_thread_loads(&self) -> Vec<usize> {
        self.inner
            .threads
            .as_ref()
            .map_or_else(Vec::new, GroupThreads::placed)
    }

    /// How many groups run on each cache group thread. Empty without them.
    #[cfg(test)]
    pub(crate) fn cache_thread_loads(&self) -> Vec<usize> {
        self.inner
            .cache_threads
            .as_ref()
            .map_or_else(Vec::new, GroupThreads::placed)
    }

    /// How many groups are open here.
    pub fn groups(&self) -> usize {
        self.inner.registry.ticked.load().len()
    }

    /// How many times the ticker ended on a panic and was started again.
    /// Anything but zero is a bug worth a look: while the ticker is down no
    /// group on this broker heartbeats or notices a timeout.
    pub fn ticker_restarts(&self) -> u64 {
        self.inner.registry.ticker_restarts.load(Ordering::Relaxed)
    }

    /// The elections in flight and waiting on this broker. Many waiting
    /// for long says the groups here lost their leaders together and the
    /// disk is slow to take the votes.
    pub fn election_load(&self) -> ElectionLoad {
        *self.inner.registry.election_load.lock()
    }

    /// Purge this broker's member of the stream shard `shard` below its
    /// floor: a snapshot at the purge point, then the log through it.
    /// Returns the point once the log is purged through it, `None` when
    /// there was nothing to purge or the purge has not run yet. The caller gates it on the fleet having
    /// finalized `raft_stream_purge`.
    pub async fn purge_below_floor(&self, shard: &ShardKey) -> Option<u64> {
        self.group(shard)?.purge_below_floor().await
    }

    /// Reclaim space on a durable cache shard by sealing, snapshotting, and
    /// purging when uncovered log bytes plus snapshot size exceed live state
    /// by at least `max(1 MiB, live state)`. Returns `None` for memory groups
    /// or when nothing was purged.
    pub async fn reclaim_cache_space(&self, shard: &ShardKey) -> Option<u64> {
        self.group(shard)?
            .reclaim_cache_space(&self.inner.backup_hold)
            .await
    }

    pub(crate) fn group(&self, shard: &ShardKey) -> Option<Arc<Group>> {
        self.inner.registry.get(shard)
    }

    /// How many times a shard was looked up in this runtime's registry.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn lookups(&self) -> u64 {
        self.inner.registry.lookups.load(Ordering::Relaxed)
    }

    /// Record bytes the tail caches of this broker's logs hold.
    #[cfg(test)]
    pub(crate) fn tail_cache_bytes(&self) -> u64 {
        self.inner.registry.tail_budget.held()
    }

    /// The shards the ticker visits, in its order.
    #[cfg(test)]
    pub(crate) fn ticked_shards(&self) -> Vec<ShardKey> {
        let ticked = self.inner.registry.ticked();
        ticked
            .iter()
            .map(|group| (*group.id.shard).clone())
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn reach(&self) -> &Reach {
        &self.inner.registry.reach
    }

    #[cfg(test)]
    pub(crate) fn registry(&self) -> &Registry {
        &self.inner.registry
    }

    #[cfg(test)]
    pub(crate) fn trip_ticker(&self) {
        self.inner
            .registry
            .trip_ticker
            .store(true, Ordering::Relaxed);
    }
}

/// Whether a pre-vote answer comes from a member no group has reached: it
/// holds no vote and no entry. Either one alone means a group got there.
pub(super) fn blank(answer: &VoteResponse<ShardTypes>) -> bool {
    answer.vote.leader_id.term == 0 && answer.last_log_id.is_none()
}

/// The longest a backup point waits for snapshots already being built, under
/// the ten seconds `felixctl backup-point` waits for the answer.
const BUILD_WAIT: Duration = Duration::from_secs(5);

/// Check the backup hold of every cache member while one is on, and have
/// those it no longer holds take the snapshot they put off. Ends once the
/// hold is over and none owes one, or the runtime stops.
async fn check_holds(inner: std::sync::Weak<Inner>) {
    loop {
        let Some(inner) = inner.upgrade() else { return };
        let ticked = inner.registry.ticked();
        let groups: Vec<_> = ticked
            .iter()
            .filter(|group| matches!(group.id.shard.kind, ShardKind::Cache))
            .collect();
        let members: Vec<_> = groups
            .iter()
            .map(|group| (&**group.backup_hold(), group.log_bytes()))
            .collect();
        let (found, again) = inner.backup_hold.check(&members);
        for (group, found) in groups.into_iter().zip(found) {
            if let Some((bound, grown)) = found.ended {
                metrics::counter!(super::group::BACKUP_HOLDS_ENDED_TOTAL, "reason" => bound.name())
                    .increment(1);
                tracing::warn!(shard = ?group.id.shard, reason = bound.name(), grown_bytes = grown, "a cache shard's snapshots could be held back for a backup no longer; check a copy that was under way with restore-point --check");
            }
            if found.due {
                group.snapshot_now().await;
            }
        }
        if !again {
            return;
        }
        let stop = inner.stop.clone();
        drop(inner);
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(backup_hold::CHECK_EVERY) => {}
        }
    }
}

impl GroupRuntime {
    /// Every durable group this broker currently leads, as `(group_id, term, counted_bytes)`.
    pub fn led_storage_usage(&self) -> Vec<(GroupId, u64, u64)> {
        let ticked = self.inner.registry.ticked();
        let mut out = Vec::new();
        for group in ticked.iter() {
            if let Some((term, bytes)) = group.led_storage_bytes() {
                out.push((group.id.clone(), term, bytes));
            }
        }
        out
    }

    /// Every durable shard currently open in this runtime, as `(shard_key, incarnation)`.
    pub fn known_shard_tenants(&self) -> Vec<(ShardKey, u64)> {
        self.inner
            .registry
            .ticked()
            .iter()
            .map(|group| ((*group.id.shard).clone(), group.id.epoch))
            .collect()
    }

    /// Every open durable group (led and followed), as
    /// `(group_id, leading, term, counted_bytes, voters)`.
    pub fn all_storage_usage(&self) -> Vec<(GroupId, bool, u64, u64, u32)> {
        let ticked = self.inner.registry.ticked();
        let mut out = Vec::with_capacity(ticked.len());
        for group in ticked.iter() {
            if let Some((leading, term, bytes, voters)) = group.storage_usage() {
                out.push((group.id.clone(), leading, term, bytes, voters));
            }
        }
        out
    }
}
