//! The state machine of a shard group. A stream shard's state is its log,
//! so this keeps what openraft asks every state machine for (the last
//! applied entry and the membership in force) and the shard's consumer
//! groups, folded from its group entries ([`ShardGroups`]). A cache shard's
//! group folds its entries into a [`CacheState`] instead.
//!
//! All of it is kept in memory. A member starts from the snapshot in the
//! group's [`SnapshotStore`] and openraft applies the log above it again.
//! A stream shard's snapshot holds no records, only the producers its log
//! forgot, which it refuses by name, and the group table as of its last entry
//! ([`StreamSnapshot`]); a cache shard's is its projection as of the
//! snapshot's last entry.

use felix_storage::log::Index;
use felix_storage::log::position::one_per_entry;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};

use bytes::Bytes;

use felix_broker::{GroupEntry, GroupTable, ShardGroups};
use felix_storage::disk_log::CarriedFloor;
use felix_storage::log::FsyncMode;
use felix_storage::raft_log::FrameStore;
use felix_storage::raft_log::{
    LogPoint, LogReader, SnapshotId, SnapshotStore, StoredReader, StoredSnapshot,
};
use felix_storage::waiters::{Queue, Waiters};
use futures::{Stream, StreamExt};
use openraft::storage::{EntryResponder, RaftLogReader, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{EntryPayload, OptionalSend};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, watch};

use super::backup_hold::{BackupHold, Building, MemberHold};
use super::cache::{CacheState, CacheWatch, Cut, Writes, cache_snapshot_end};
use super::codec::{ShardCodec, StoredMembership, invalid};
use super::commit::{self, Commits, Holds, Skips};
use super::stream_snapshot::StreamSnapshot;
use super::types::{Command, MemberId, Membership, ShardTypes};
use crate::ShardKind;

/// A cache group's projection, shared by its state machine, which writes
/// it, and the member's read and answer paths.
pub(crate) type Cache = Arc<parking_lot::RwLock<CacheState>>;

/// A stream shard's consumer groups, shared by its state machine, which
/// folds them, and the member's group paths.
pub(crate) type Groups = Arc<parking_lot::RwLock<ShardGroups>>;

/// The entry the next stream snapshot is to be written at, set by the purge
/// driver (`Group::purge_below_floor`) before it asks openraft for one.
pub(crate) type PurgeAt = Arc<parking_lot::Mutex<Option<u64>>>;

/// Taken by a purge build once it has read the stored snapshot: it says so
/// on the sender, then waits on the receiver. Lets a test land an install
/// in between.
#[cfg(test)]
pub(crate) type FoldGate = Arc<
    parking_lot::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
>;

/// Entries read from the log per chunk while folding up to a purge point.
const FOLD_READ: u64 = 1024;

/// Snapshots a member of this broker was sent and installed, by `kind`
/// (`cache` or `stream`). One a member builds itself is not counted.
pub(crate) const INSTALLED_TOTAL: &str = "felix_broker_raft_snapshots_installed_total";

#[derive(Clone, Default)]
struct State {
    last_applied: Option<LogIdOf<ShardTypes>>,
    membership: StoredMembershipOf<ShardTypes>,
}

/// Whether this member's fleet finalized `raft_snapshot_offsets`, so a
/// stream snapshot it writes may carry its next offset.
pub(crate) type CarryOffsets = Arc<dyn Fn() -> bool + Send + Sync>;

pub(crate) struct Machine {
    snapshots: SnapshotStore,
    state: State,
    /// See [`CarryOffsets`]. Off until the runtime sets it.
    carry_offsets: CarryOffsets,
    /// What this member has applied, and so knows committed.
    commits: Commits,
    /// Puts this member's cache snapshots off while a backup copies its log.
    backup_hold: Option<(Arc<BackupHold>, Arc<MemberHold>)>,
    /// `commits` as the read bound and the commit waits see it, moved once
    /// per run of applied entries.
    published: watch::Sender<Commits>,
    /// Woken by the applied end offset, beside `published`.
    applied: Queue<u64>,
    /// What each record of a run has below it that holds no record.
    skips: Skips,
    /// The run of applied entries holding no record that ends at the last
    /// applied entry, as `start..end`, empty after a record.
    quiet: std::ops::Range<u64>,
    /// `None` in a stream shard's group.
    cache: Option<Cache>,
    /// Where a cache shard's changes are reported, if the broker watches.
    watch: Option<CacheWatch>,
    /// `None` in a cache shard's group.
    groups: Option<Groups>,
    /// A stream shard's log, `None` in a cache shard's group.
    log: Option<FrameStore>,
    /// The Raft log, of either kind of shard.
    raft_log: Option<FrameStore>,
    /// Where a purge asked for the next stream snapshot, and the log it
    /// folds from to get there.
    purge_at: PurgeAt,
    reader: Option<LogReader<ShardTypes, ShardCodec, felix_storage::raft_log::FrameStore>>,
    /// Tracks whether this member has appeared in any applied membership entry
    /// or installed snapshot, so `Group::removal_basis` distinguishes a
    /// removed member from a catching-up newcomer (#3195).
    seen_member: Option<(MemberId, Arc<AtomicBool>)>,
    /// Held by a test to keep this member from applying.
    #[cfg(test)]
    pub(crate) hold: Arc<tokio::sync::Mutex<()>>,
    /// Held by a test to keep apply from folding.
    #[cfg(test)]
    pub(crate) fold_hold: Arc<tokio::sync::Mutex<()>>,
    /// Set by a test to pause the next purge build ([`FoldGate`]).
    #[cfg(test)]
    pub(crate) fold_gate: FoldGate,
}

/// The raft log label whose next apply a test makes panic.
#[cfg(test)]
pub(crate) static PANIC_NEXT_APPLY: parking_lot::Mutex<Option<String>> =
    parking_lot::Mutex::new(None);

#[cfg(test)]
impl Machine {
    fn panic_if_asked(&self) {
        let mut asked = PANIC_NEXT_APPLY.lock();
        let label = self.raft_log.as_ref().map(FrameStore::label);
        if asked.is_some() && asked.as_deref() == label {
            *asked = None;
            panic!("apply asked to panic");
        }
    }
}

impl Machine {
    /// The state machine over the snapshot `snapshots` holds, if any, and
    /// what it has applied as that changes. `log` is the group's, which a
    /// stream shard's snapshots read and install into.
    pub(crate) async fn open(
        snapshots: SnapshotStore,
        kind: ShardKind,
        log: Option<&FrameStore>,
        watch: Option<CacheWatch>,
    ) -> io::Result<Opened> {
        let stored = snapshots.current().await?;
        let state = match &stored {
            Some(stored) => StoredMeta::state(&stored.meta)?,
            None => State::default(),
        };
        let data = stored.map(|stored| stored.data).unwrap_or_default();
        let snapshot_end;
        let mut snapshot_rule = false;
        let (cache, groups) = match kind {
            // The table as of the snapshot's last entry; openraft applies
            // the group entries above it again.
            ShardKind::Stream => {
                let carried = StreamSnapshot::decode(&data)?;
                snapshot_end = state
                    .last_applied
                    .map(|id| carried.end_after(id.index))
                    .transpose()?;
                snapshot_rule = carried.switched;
                let mut groups = ShardGroups::default();
                groups.reset(carried.groups);
                (None, Some(Arc::new(parking_lot::RwLock::new(groups))))
            }
            ShardKind::Cache => {
                snapshot_end = state
                    .last_applied
                    .map(|id| snapshot_end_of(&data, id.index + 1));
                let mut restored = restore(data, state.last_applied.is_some()).await?;
                restored.restored_through(snapshot_end.map_or(0, |end| end.saturating_sub(1)));
                (Some(Arc::new(parking_lot::RwLock::new(restored))), None)
            }
        };
        let applied = state.last_applied.as_ref().map(point);
        let end = applied_end(log, applied, snapshot_end, kind)?;
        let switched = match (log.filter(|_| matches!(kind, ShardKind::Stream)), applied) {
            (Some(log), Some(at)) => log
                .switched_after(at.index)
                .map_err(io::Error::other)?
                .unwrap_or(snapshot_rule),
            _ => snapshot_rule,
        };
        let commits = Commits::resumed(applied, end, switched);
        let (published, watched) = watch::channel(commits.clone());
        let applied = Queue::new();
        let waiters = applied.waiters();
        let skips = Skips::default();
        let machine = Self {
            snapshots,
            state,
            carry_offsets: Arc::new(|| false),
            commits,
            backup_hold: None,
            published,
            applied,
            skips: skips.clone(),
            quiet: 0..0,
            cache: cache.clone(),
            watch: watch.filter(|_| matches!(kind, ShardKind::Cache)),
            groups: groups.clone(),
            log: log.filter(|_| matches!(kind, ShardKind::Stream)).cloned(),
            raft_log: log.cloned(),
            purge_at: PurgeAt::default(),
            reader: None,
            seen_member: None,
            #[cfg(test)]
            hold: Arc::default(),
            #[cfg(test)]
            fold_hold: Arc::default(),
            #[cfg(test)]
            fold_gate: Arc::default(),
        };
        Ok(Opened {
            machine,
            commits: watched,
            applied: waiters,
            skips,
            cache,
            groups,
        })
    }

    /// Move the published commits to this member's. True if they changed.
    fn publish(&self) -> bool {
        self.published.send_if_modified(|published| {
            let moved = *published != self.commits;
            if moved {
                published.clone_from(&self.commits);
            }
            moved
        })
    }

    /// Wake the waiters up to what [`Self::publish`] showed.
    fn wake(&self) {
        // Keyed by offset: every wait on the apply is for an offset.
        self.applied.advance(Some(self.commits.applied_end()));
    }
}

/// The offset after the applied entry `applied`, asked of the log when it
/// holds the entry or the one after it. A state machine can be ahead of its
/// log at open (a crash between a snapshot install and the purge openraft
/// runs at startup), and then the log's tail says nothing about the
/// snapshot's end: that comes from the stream snapshot, `snapshot_end`, or
/// for a cache shard from the index. A log that holds the entry and cannot
/// read it fails the open: resuming at a guessed offset would set this
/// member apart. So does a stream with neither: the snapshot it applied
/// from always gives one.
pub(super) fn applied_end(
    log: Option<&FrameStore>,
    applied: Option<LogPoint>,
    snapshot_end: Option<u64>,
    kind: ShardKind,
) -> io::Result<u64> {
    let Some(at) = applied else { return Ok(0) };
    let held = match log {
        Some(log) => log.next_offset_after(at.index).map_err(io::Error::other)?,
        None => None,
    };
    match (held.or(snapshot_end), kind) {
        (Some(end), _) => Ok(end),
        (None, ShardKind::Cache) => Ok(commit::end_without_marker(at.index)),
        (None, ShardKind::Stream) => Err(invalid(format!(
            "a stream applied through entry {} has no end in its log or snapshot",
            at.index
        ))),
    }
}

/// The offset after a cache snapshot whose last entry is `index` - 1, `from`
/// being the entry after it: what its data carries, else one past that
/// index.
fn snapshot_end_of(data: &[u8], from: u64) -> u64 {
    cache_snapshot_end(data).map_or(from, |carried| carried.end)
}

/// The end a cache snapshot at the entry `index` ending at `end` carries:
/// none when it is one past the index, as every cache log's was before
/// batches of writes, so such a snapshot reads the same to any build.
fn carried_cache_end(index: Option<u64>, end: u64) -> Option<u64> {
    let implied = index.map_or(0, |index| commit::end_without_marker(Index::new(index)));
    (end != implied).then_some(end)
}

/// A cache log's offsets, counted entry by entry as [`Commits`] counts
/// them. A cache log never holds the offset-rule marker, so an entry takes
/// one offset per write and one if it holds none.
struct CacheOffsets {
    next: u64,
    /// Set once an entry or a snapshot set where offsets start.
    started: bool,
}

impl CacheOffsets {
    /// Counting from a snapshot that ends at `end`, or from the log's first
    /// entry.
    fn after(end: Option<u64>) -> Self {
        Self {
            next: end.unwrap_or(0),
            started: end.is_some(),
        }
    }

    /// The base offset of the entry at `index`, which holds `command` or
    /// is a blank or a membership change, and count past it.
    fn take(&mut self, index: u64, command: Option<&Command>) -> u64 {
        let base = match self.started {
            true => self.next,
            false => self.next.max(one_per_entry::offset_at(Index::new(index))),
        };
        let taken = command.map_or(1, |command| u64::from(command.records()));
        self.started = true;
        self.next = base + taken;
        base
    }

    /// The offset after the last entry counted.
    fn end(&self) -> u64 {
        self.next
    }
}

/// The next offset a stream snapshot at the entry `index` ending at `end`
/// carries: always once the fleet carries them or the log is past the
/// offset-rule marker, else none, which a reader takes as one past the
/// index. A snapshot that would be read wrong that way is refused instead
/// of written.
fn carried_end(
    carry: bool,
    switched: bool,
    index: Option<u64>,
    end: u64,
) -> io::Result<Option<u64>> {
    if carry || switched {
        return Ok(Some(end));
    }
    let implied = index.map_or(0, |index| commit::end_without_marker(Index::new(index)));
    if end != implied {
        return Err(invalid(format!(
            "a stream snapshot at entry {index:?} ends at offset {end}, which a fleet that has not finalized raft_snapshot_offsets reads as {implied}"
        )));
    }
    Ok(None)
}

/// The offset rule of the entry after `index` (`None`: an empty log), for
/// a snapshot to carry. Read from the log while it holds that entry, else
/// from the stored snapshot when it ends there. Never guessed: a member
/// that restarts its log over the snapshot takes the rule from it.
fn rule_after(log: &FrameStore, snapshots: &SnapshotStore, index: Option<u64>) -> io::Result<bool> {
    let Some(index) = index else {
        return Ok(false);
    };
    if let Some(switched) = log
        .switched_after(Index::new(index))
        .map_err(io::Error::other)?
    {
        return Ok(switched);
    }
    match (snapshots.covered_point(), log.empty_rule()) {
        (Some((last, carried)), _) if last.index == Index::new(index) => Ok(carried.switched),
        // An empty log under a machine that applied entries it never held:
        // only tests build one. The log's own start is then the rule.
        (_, Some(switched)) => Ok(switched),
        _ => Err(invalid(format!(
            "{}: neither the log nor the snapshot holds entry {index} to read the offset rule after it from",
            log.label()
        ))),
    }
}

/// A state machine as [`Machine::open`] opened it, and what the member's
/// other paths share with it.
pub(crate) struct Opened {
    pub(crate) machine: Machine,
    pub(crate) commits: watch::Receiver<Commits>,
    pub(crate) applied: Waiters<u64>,
    pub(crate) skips: Skips,
    pub(crate) cache: Option<Cache>,
    pub(crate) groups: Option<Groups>,
}

/// A snapshot's data as openraft carries it.
pub(crate) struct SnapshotData {
    pub(crate) bytes: Bytes,
    /// The state `bytes` hold, when a receiver has already parsed them.
    /// Install takes it instead of parsing a second time. Boxed because
    /// openraft's channels hold a `SnapshotData` in every slot, so every
    /// member, a stream member too, would pay for a `CacheState`.
    pub(crate) restored: Option<Box<CacheState>>,
}

impl SnapshotData {
    fn bytes(bytes: Bytes) -> Self {
        Self {
            bytes,
            restored: None,
        }
    }
}

/// Parse a cache snapshot on the blocking pool: near the size cap it is
/// seconds of work that would otherwise hold a runtime thread.
pub(crate) async fn restore(data: Bytes, applied: bool) -> io::Result<CacheState> {
    cpu(move || CacheState::restore(&data, applied)).await?
}

/// The longest apply run each state machine has seen, by its `hold`.
#[cfg(test)]
static LONGEST_RUN: LazyLock<parking_lot::Mutex<std::collections::HashMap<usize, u64>>> =
    LazyLock::new(Default::default);

/// The most entries one `apply` of the machine holding `hold` has taken.
#[cfg(test)]
pub(crate) fn longest_run(hold: &Arc<tokio::sync::Mutex<()>>) -> u64 {
    LONGEST_RUN
        .lock()
        .get(&(Arc::as_ptr(hold) as usize))
        .copied()
        .unwrap_or(0)
}

/// How many snapshot encodes and parses run at once, across every group.
#[cfg(test)]
pub(crate) fn cpu_jobs() -> usize {
    CPU_JOBS.1
}

static CPU_JOBS: LazyLock<(Arc<Semaphore>, usize)> = LazyLock::new(|| {
    let cores = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
    let jobs = (cores / 2).max(1);
    (Arc::new(Semaphore::new(jobs)), jobs)
});

/// Run CPU-bound snapshot work on the blocking pool, at most
/// [`cpu_jobs`] at a time. Hundreds of groups restarting or snapshotting
/// together would otherwise fill the pool that disk flushes wait on.
pub(crate) async fn cpu<F, R>(work: F) -> io::Result<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    // Under the simulator the work runs on the runtime, and a bound taken
    // from this machine's core count would change a seed's schedule.
    let permit = if felix_common::blocking::on_runtime() {
        None
    } else {
        let jobs = Arc::clone(&CPU_JOBS.0);
        Some(jobs.acquire_owned().await.map_err(io::Error::other)?)
    };
    // The permit goes with the work, so a caller that stops waiting does
    // not free a slot the work still uses.
    felix_common::blocking::spawn(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(io::Error::other)
}

fn point(id: &LogIdOf<ShardTypes>) -> LogPoint {
    let (term, index) = term_index(id);
    LogPoint {
        term,
        index: Index::new(index),
    }
}

/// A snapshot's metadata as stored, in JSON.
#[derive(Serialize, Deserialize)]
struct StoredMeta {
    /// `(term, index)` of the last applied entry.
    last_applied: Option<(u64, u64)>,
    /// `(term, index)` of the entry that holds the membership.
    membership_at: Option<(u64, u64)>,
    membership: StoredMembership,
}

fn log_id((term, index): (u64, u64)) -> LogIdOf<ShardTypes> {
    LogIdOf::<ShardTypes>::new(term.into(), index)
}

fn term_index(id: &LogIdOf<ShardTypes>) -> (u64, u64) {
    (**id.committed_leader_id(), id.index)
}

impl StoredMeta {
    fn of(meta: &SnapshotMetaOf<ShardTypes>) -> Self {
        Self {
            last_applied: meta.last_log_id.as_ref().map(term_index),
            membership_at: meta.last_membership.log_id().as_ref().map(term_index),
            membership: StoredMembership::of(meta.last_membership.membership()),
        }
    }

    fn state(bytes: &[u8]) -> io::Result<State> {
        let meta: Self = serde_json::from_slice(bytes)
            .map_err(|err| invalid(format!("a snapshot's metadata does not parse: {err}")))?;
        Ok(State {
            last_applied: meta.last_applied.map(log_id),
            membership: StoredMembershipOf::<ShardTypes>::new(
                meta.membership_at.map(log_id),
                meta.membership.membership()?,
            ),
        })
    }
}

/// The voter sets of the membership a stored snapshot's metadata holds,
/// with the index of its entry, for a re-form survey. `None` when the
/// snapshot names no membership entry.
pub(crate) fn snapshot_membership(
    meta: &[u8],
) -> io::Result<Option<(u64, Vec<std::collections::BTreeSet<super::types::MemberId>>)>> {
    let meta: StoredMeta = serde_json::from_slice(meta)
        .map_err(|err| invalid(format!("a snapshot's metadata does not parse: {err}")))?;
    let membership = meta.membership.membership()?;
    let joint = membership.get_joint_config();
    match meta.membership_at {
        Some((_, index)) => Ok(Some((index, joint.clone()))),
        None if joint.iter().all(std::collections::BTreeSet::is_empty) => Ok(None),
        None => Err(invalid(
            "a snapshot's membership names voters but no entry".into(),
        )),
    }
}

async fn store(
    snapshots: &SnapshotStore,
    meta: &SnapshotMetaOf<ShardTypes>,
    data: Bytes,
) -> io::Result<()> {
    let stored = StoredSnapshot {
        last: meta.last_log_id.as_ref().map(|id| {
            let (term, index) = term_index(id);
            SnapshotId {
                term,
                index: Index::new(index),
            }
        }),
        meta: serde_json::to_vec(&StoredMeta::of(meta))
            .map_err(io::Error::other)?
            .into(),
        data,
    };
    // False means a later snapshot is already stored, which is fine.
    snapshots.install(stored).await.map(|_| ())
}

/// A snapshot at `base`'s entry with `voters` as the membership, for tests.
#[cfg(test)]
pub(crate) fn base_snapshot(
    base: LogPoint,
    voters: &std::collections::BTreeSet<super::types::MemberId>,
) -> io::Result<StoredSnapshot> {
    let at = Some((base.term, base.index.get()));
    let meta = StoredMeta {
        last_applied: at,
        membership_at: at,
        membership: StoredMembership {
            version: super::codec::MEMBERSHIP_VERSION,
            voters: vec![voters.clone()],
            learners: std::collections::BTreeSet::new(),
            target: Some(super::membership::TargetVersion::default()),
        },
    };
    Ok(StoredSnapshot {
        last: Some(SnapshotId {
            term: base.term,
            index: base.index,
        }),
        meta: serde_json::to_vec(&meta).map_err(io::Error::other)?.into(),
        data: bytes::Bytes::new(),
    })
}

/// A voter's snapshot at a re-formed epoch's gap end, `gap_end`: the
/// stored snapshot of the copy in `dir` with every entry after it through
/// `base` applied, and `voters` as the membership, held at `gap_end`. The
/// log must end at `base`. Every voter holds the same base, so every voter
/// folds the same state whatever snapshot it starts from. The gap's end
/// comes with the epoch's first offset as its base records it, `None` to
/// derive it from the base.
///
/// A stored snapshot past `base` is refused: it holds entries the re-form
/// drops. The one exception is this fold itself, stored by a start that
/// crashed after storing it, which is returned as it is.
pub(crate) async fn gap_snapshot(
    dir: &std::path::Path,
    log: &FrameStore,
    kind: ShardKind,
    voters: &std::collections::BTreeSet<super::types::MemberId>,
    base: Option<LogPoint>,
    (gap_end, first_offset): (LogPoint, Option<u64>),
    carry_offsets: bool,
) -> io::Result<StoredSnapshot> {
    let label = dir.display().to_string();
    let at = Some((gap_end.term, gap_end.index.get()));
    let meta: Bytes = serde_json::to_vec(&StoredMeta {
        last_applied: at,
        membership_at: at,
        membership: StoredMembership {
            version: super::codec::MEMBERSHIP_VERSION,
            voters: vec![voters.clone()],
            learners: std::collections::BTreeSet::new(),
            target: Some(super::membership::TargetVersion::default()),
        },
    })
    .map_err(io::Error::other)?
    .into();
    let last = Some(SnapshotId {
        term: gap_end.term,
        index: gap_end.index,
    });
    let snapshots = SnapshotStore::open_with(dir, None, log.segment_keys())?;
    let stored = snapshots.current().await?;
    let from = match stored.as_ref().and_then(|stored| stored.last) {
        Some(id) if base.is_none_or(|base| id.index > base.index) => {
            if let Some(stored) = stored.filter(|stored| stored.last == last && stored.meta == meta)
            {
                return Ok(stored);
            }
            return Err(invalid(format!(
                "{label}: its snapshot at {} is past the base {base:?}",
                id.index
            )));
        }
        Some(id) => id.index.next().get(),
        None => 0,
    };
    let data = stored.map(|stored| stored.data).unwrap_or_default();
    let data = fold_through(
        log,
        kind,
        data,
        from,
        base,
        (gap_end, first_offset),
        carry_offsets,
    )
    .await?;
    Ok(StoredSnapshot { last, meta, data })
}

/// [`gap_snapshot`] over the log in `dir`, opened and closed around it.
#[cfg(test)]
pub(crate) async fn gap_snapshot_in(
    dir: &std::path::Path,
    config: &felix_storage::log::LogConfig,
    kind: ShardKind,
    voters: &std::collections::BTreeSet<super::types::MemberId>,
    base: Option<LogPoint>,
    gap_end: LogPoint,
    carry_offsets: bool,
) -> io::Result<StoredSnapshot> {
    let log = FrameStore::open(
        dir,
        &dir.display().to_string(),
        felix_storage::raft_log::FrameStoreConfig::from(config),
    )
    .map_err(io::Error::other)?;
    let folded = gap_snapshot(
        dir,
        &log,
        kind,
        voters,
        base,
        (gap_end, None),
        carry_offsets,
    )
    .await;
    log.close().await.map_err(io::Error::other)?;
    folded
}

/// The state machine's data after the entries `from..=base` of `log` are
/// applied over `data`, for [`gap_snapshot`].
async fn fold_through(
    log: &FrameStore,
    kind: ShardKind,
    data: Bytes,
    from: u64,
    base: Option<LogPoint>,
    (gap_end, first_offset): (LogPoint, Option<u64>),
    carry_offsets: bool,
) -> io::Result<Bytes> {
    let applied = from > 0;
    let mut groups = ShardGroups::default();
    let mut cache = None;
    let mut offsets = CacheOffsets::after(applied.then(|| snapshot_end_of(&data, from)));
    match kind {
        ShardKind::Stream => groups.reset(StreamSnapshot::decode(&data)?.groups),
        ShardKind::Cache => cache = Some(restore(data, applied).await?),
    }
    if let Some(base) = base {
        let raft =
            felix_storage::raft_log::RaftLog::<ShardTypes, ShardCodec, FrameStore>::on_frames(
                log.clone(),
                ShardCodec,
                felix_storage::raft_log::TailBudget::process(),
            )?;
        let mut reader = raft.reader();
        let mut next = from;
        while next <= base.index.get() {
            let end = base.index.get().min(next.saturating_add(FOLD_READ - 1));
            let entries = reader.try_get_log_entries(next..end + 1).await?;
            if entries.len() as u64 != end + 1 - next {
                return Err(invalid(format!(
                    "{}: the log has no entries {next}..={end} to fold the re-form's snapshot from",
                    log.label()
                )));
            }
            for entry in entries {
                let command = match &entry.payload {
                    EntryPayload::Normal(command) => Some(command),
                    _ => None,
                };
                let base = offsets.take(entry.log_id.index, command);
                let Some(command) = command else {
                    continue;
                };
                if let Some(cache) = &mut cache {
                    let writes = Writes::of(command)?;
                    for (offset, (stamp, write)) in (base..).zip(writes.as_slice()) {
                        cache.apply(offset, *stamp, write);
                    }
                } else if command.group {
                    let decoded = GroupEntry::decode(&command.payload)
                        .map_err(|err| invalid(format!("a group entry does not decode: {err}")))?;
                    let (term, index) = term_index(&entry.log_id);
                    groups.apply(term, index, &decoded);
                }
            }
            next = end + 1;
        }
    }
    let end = gap_end_offset(log, base, gap_end, first_offset)?;
    if let Some(mut cache) = cache {
        let end = carried_cache_end(Some(gap_end.index.get()), end);
        return cpu(move || cache.cut().snapshot(end)).await;
    }
    // The gap carries the base's rule over, as the re-form's purged id does.
    let switched = log
        .epoch_switched(base.map(|base| base.index))
        .map_err(io::Error::other)?
        .ok_or_else(|| {
            invalid(format!(
                "{}: the log no longer holds the base's last entry {base:?}",
                log.label()
            ))
        })?;
    let forgotten = log
        .forgotten_producers_from(end)
        .await
        .map_err(io::Error::other)?;
    let purge = log
        .carried_floor()
        .and(log.head_trim())
        .map(|trim| CarriedFloor {
            offset: trim.offset,
            floor: trim.floor,
            headers: trim.headers,
        });
    Ok(StreamSnapshot {
        forgotten,
        groups: groups.table().clone(),
        purge,
        next_offset: carried_end(carry_offsets, switched, Some(gap_end.index.get()), end)?,
        switched,
    }
    .encode())
}

/// The offset after a re-form's gap: where the epoch's first entry starts,
/// the first offset its base records or, without one, as the frame log
/// derives it from the base's end. A member that installs the gap snapshot
/// and one that keeps the base must agree on it.
fn gap_end_offset(
    log: &FrameStore,
    base: Option<LogPoint>,
    gap_end: LogPoint,
    first_offset: Option<u64>,
) -> io::Result<u64> {
    let base = base.map(|base| base.index);
    log.epoch_first_offset(base, gap_end.index.next(), first_offset)
        .map_err(io::Error::other)?
        .ok_or_else(|| {
            invalid(format!(
                "{}: the log no longer holds the base's last entry {base:?}",
                log.label(),
            ))
        })
}

/// Every change in `[from, tail)` that `keep` takes, in offset order, made
/// by folding the log above the stored snapshot into a copy of its state.
/// Apply is deterministic, so the copy makes the changes the live state
/// made. `tail` is the live state's edge, one past the last offset it
/// applied, read after the watch registered, so only applied and so
/// committed entries are folded: an entry is folded only when it starts
/// below `tail`.
///
/// `None` when the snapshot already covers `from`, or the log no longer
/// holds every entry above it: those changes are compacted away, as a
/// hybrid shard's are by retention.
pub(crate) async fn replay_from_log(
    snapshots: &SnapshotStore,
    mut reader: LogReader<ShardTypes, ShardCodec, felix_storage::raft_log::FrameStore>,
    from: u64,
    tail: u64,
    keep: &(dyn Fn(&str) -> bool + Sync),
) -> io::Result<Option<Vec<super::cache::Change>>> {
    // A purge after the snapshot was read leaves the log short of it, and
    // the snapshot that let the purge happen is read on the next try.
    'fold: for _ in 0..3 {
        // The covered end is kept in memory: a resume the snapshot covers
        // is answered without reading the file.
        if snapshots.covered_end().is_some_and(|(_, end)| end > from) {
            return Ok(None);
        }
        let (start, data) = match snapshots.open_current().await? {
            Some(reader) => {
                let start = match reader.last() {
                    Some(id) => id.index.next().get(),
                    None => 0,
                };
                (start, read_snapshot_data(reader).await?)
            }
            None => (0, Bytes::new()),
        };
        let restored_end = (start > 0).then(|| snapshot_end_of(&data, start));
        if restored_end.is_some_and(|end| end > from) {
            return Ok(None);
        }
        let mut state = restore(data, start > 0).await?;
        if let Some(end) = restored_end {
            state.restored_through(end.saturating_sub(1));
        }
        let mut offsets = CacheOffsets::after(restored_end);
        let changes = parking_lot::Mutex::new(Vec::new());
        let report = |change: &super::cache::Change| {
            if change.offset >= from && keep(&change.key) {
                changes.lock().push(change.clone());
            }
            false
        };
        // Every entry takes at least one offset, so the entry that starts
        // at an offset is at or below that index: reading up to `tail` by
        // index reads every entry below it.
        let mut next = start;
        'read: while next < tail {
            let end = tail.min(next.saturating_add(FOLD_READ));
            let Ok(entries) = reader.try_get_log_entries(next..end).await else {
                continue 'fold;
            };
            for entry in entries {
                if entry.log_id.index != next {
                    continue 'fold;
                }
                if offsets.end() >= tail {
                    break 'read;
                }
                next += 1;
                let command = match &entry.payload {
                    EntryPayload::Normal(command) => Some(command),
                    _ => None,
                };
                let base = offsets.take(entry.log_id.index, command);
                let Some(command) = command else {
                    continue;
                };
                let writes = Writes::of(command)?;
                for (offset, (stamp, write)) in (base..).zip(writes.as_slice()) {
                    state.apply_reporting(offset, *stamp, write, Some(&report));
                }
            }
            if next < end {
                break;
            }
        }
        // The log can end short of `tail` only where no entry applied, as
        // on a member that never formed. Any other shortfall is a purge.
        if state.applied() + 1 != tail {
            continue 'fold;
        }
        return Ok(Some(changes.into_inner()));
    }
    Ok(None)
}

/// The data of the snapshot `reader` opened, checked against its crc. The
/// store's install lock is held only to open the file, so a large read
/// does not hold up an install.
async fn read_snapshot_data(mut reader: StoredReader) -> io::Result<Bytes> {
    const CHUNK: usize = 4 << 20;
    let mut data = bytes::BytesMut::with_capacity(usize::try_from(reader.data_len()).unwrap_or(0));
    while let Some(chunk) = reader.next_chunk(CHUNK).await? {
        data.extend_from_slice(&chunk);
    }
    Ok(data.freeze())
}

fn meta(state: &State) -> SnapshotMetaOf<ShardTypes> {
    SnapshotMetaOf::<ShardTypes> {
        last_log_id: state.last_applied,
        last_membership: state.membership.clone(),
    }
}

pub(crate) struct Builder {
    snapshots: SnapshotStore,
    state: State,
    /// The offset after `state.last_applied`.
    applied_end: u64,
    /// See [`CarryOffsets`], read when the builder was taken.
    carry_offsets: bool,
    /// The projection as of `state.last_applied`. Let go, the apply task
    /// folds the writes made since back into the live maps.
    cut: Option<Cut>,
    /// A stream shard's group table as of `state.last_applied`.
    groups: Option<GroupTable>,
    /// A stream shard's log.
    log: Option<FrameStore>,
    /// The Raft log, synced before a snapshot is stored.
    raft_log: Option<FrameStore>,
    /// Counts a cache snapshot as under way until it is stored.
    _building: Option<Building>,
    /// Set for a purge snapshot: the entry it is written at, below the
    /// applied one, and the log it folds the state up to there from.
    purge: Option<(
        u64,
        LogReader<ShardTypes, ShardCodec, felix_storage::raft_log::FrameStore>,
    )>,
    #[cfg(test)]
    fold_gate: FoldGate,
}

/// Overlay writes folded per hold of the cache lock, so apply and reads
/// wait out at most one chunk.
const FOLD_CHUNK: usize = 256;

/// Overlay writes folded per entry applied. A write adds at most four
/// (value, expiry added and removed, producer answer), so the overlay
/// shrinks under any write rate.
const FOLD_PER_ENTRY: usize = 8;

impl RaftSnapshotBuilder<ShardTypes> for Builder {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<ShardTypes, SnapshotData>> {
        felix_storage::panic_guard::guard("snapshot build", self.build()).await
    }
}

impl Builder {
    async fn build(&mut self) -> io::Result<SnapshotOf<ShardTypes, SnapshotData>> {
        if let (Some((at, reader)), Some(log)) = (self.purge.take(), self.log.clone()) {
            return self.build_purge(at, reader, &log).await;
        }
        let meta = meta(&self.state);
        // A panic or JoinError in the encode fails the build, which stops
        // the member. A cache member whose parse fails in `Group::dispatch`
        // refuses the snapshot and keeps running. A stream member parses
        // in `install_snapshot` and stops: without the forgotten producers it
        // would accept a re-send it had refused.
        let data = match (self.cut.take(), &self.log) {
            (Some(cut), _) => {
                let index = self.state.last_applied.map(|id| id.index);
                let end = carried_cache_end(index, self.applied_end);
                cpu(move || cut.snapshot(end)).await?
            }
            (None, Some(log)) => {
                let groups = self.groups.take().unwrap_or_default();
                let index = self.state.last_applied.map(|id| id.index);
                let switched = rule_after(log, &self.snapshots, index)?;
                let next_offset =
                    carried_end(self.carry_offsets, switched, index, self.applied_end)?;
                stream_data(log, self.applied_end, next_offset, switched, groups).await?
            }
            (None, None) => Bytes::new(),
        };
        // A log that counts written entries can have applied one it has not
        // synced. The snapshot is synced, so the log below it is synced
        // first, and a purge after it never drops an unsynced entry.
        if let Some(log) = &self.raft_log
            && log.config().fsync_mode != FsyncMode::OnCommit
        {
            log.sync().await.map_err(io::Error::other)?;
        }
        store(&self.snapshots, &meta, data.clone()).await?;
        Ok(SnapshotOf::<ShardTypes, SnapshotData> {
            meta,
            snapshot: SnapshotData::bytes(data),
        })
    }

    /// A purge snapshot at entry `at`, at or below the applied one and below
    /// the floor: the group table and membership folded from the stored
    /// snapshot over the log up to `at`, the floor as of `at` for the
    /// tables, and the highest applied floor as the carried one. Written at
    /// `at` rather than at the applied entry so a member behind the purge can
    /// install it: one at or above the floor would skip records still
    /// served. When there is nothing to write (the stored snapshot is at or
    /// past `at`, or `at` is not below the floor) the stored one is returned.
    async fn build_purge(
        &mut self,
        at: u64,
        mut reader: LogReader<ShardTypes, ShardCodec, felix_storage::raft_log::FrameStore>,
        log: &FrameStore,
    ) -> io::Result<SnapshotOf<ShardTypes, SnapshotData>> {
        // An install can land while this runs (openraft builds off its
        // state machine task) and reset the log past the stored snapshot
        // read here. The entries to fold are then gone, and the build
        // starts over from the snapshot the install stored.
        let (state, groups, end, switched) = 'build: loop {
            let stored = self.snapshots.current().await?;
            let (mut state, data) = match &stored {
                Some(stored) => (StoredMeta::state(&stored.meta)?, stored.data.clone()),
                None => (State::default(), Bytes::new()),
            };
            let from = state.last_applied.map_or(0, |id| id.index + 1);
            // Below the floor when every record of `at` is: where it ends,
            // not its index, is what the floor is compared with. A log that
            // no longer holds `at` lost it to an install, which the fold
            // below finds.
            let held_end = match from <= at {
                true => log
                    .end_offset_of(Index::new(at))
                    .map_err(io::Error::other)?,
                false => None,
            };
            let below_floor = log
                .head_trim()
                .is_some_and(|trim| held_end.is_none_or(|end| end <= trim.floor));
            if from > at || !below_floor {
                return Ok(SnapshotOf::<ShardTypes, SnapshotData> {
                    meta: meta(&state),
                    snapshot: SnapshotData::bytes(data),
                });
            }
            #[cfg(test)]
            let gate = self.fold_gate.lock().take();
            #[cfg(test)]
            if let Some((reached, go)) = gate {
                let _ = reached.send(());
                let _ = go.await;
            }
            let previous = StreamSnapshot::decode(&data)?;
            let mut groups = ShardGroups::default();
            groups.reset(previous.groups);
            let mut next = from;
            while next <= at {
                let end = at.min(next.saturating_add(FOLD_READ - 1));
                let entries = reader.try_get_log_entries(next..end + 1).await?;
                if entries.len() as u64 != end + 1 - next {
                    let now = self.snapshots.current().await?;
                    if now.as_ref().map(|now| now.last) != stored.as_ref().map(|was| was.last) {
                        continue 'build;
                    }
                    return Err(io::Error::other(format!(
                        "the log has no entries {next}..={end} to fold a purge snapshot from"
                    )));
                }
                for entry in entries {
                    match &entry.payload {
                        EntryPayload::Normal(command) if command.group => {
                            let decoded = GroupEntry::decode(&command.payload).map_err(|err| {
                                invalid(format!("a group entry does not decode: {err}"))
                            })?;
                            let (term, index) = term_index(&entry.log_id);
                            groups.apply(term, index, &decoded);
                        }
                        EntryPayload::Membership(membership) => {
                            state.membership = StoredMembershipOf::<ShardTypes>::new(
                                Some(entry.log_id),
                                membership.clone(),
                            );
                        }
                        _ => {}
                    }
                    state.last_applied = Some(entry.log_id);
                }
                next = end + 1;
            }
            let held = log
                .end_offset_of(Index::new(at))
                .map_err(io::Error::other)?
                .zip(
                    log.switched_after(Index::new(at))
                        .map_err(io::Error::other)?,
                );
            match held {
                Some((end, switched)) => break (state, groups, end, switched),
                None if self.snapshots.current().await?.map(|now| now.last)
                    != stored.as_ref().map(|was| was.last) =>
                {
                    continue 'build;
                }
                None => {
                    return Err(io::Error::other(format!(
                        "the log does not hold entry {at} to end a purge snapshot at"
                    )));
                }
            }
        };
        let forgotten = log
            .forgotten_producers_from(end)
            .await
            .map_err(io::Error::other)?;
        let trim = log
            .head_trim()
            .ok_or_else(|| io::Error::other("the floor a purge snapshot carries is gone"))?;
        let data = StreamSnapshot {
            forgotten,
            groups: groups.table().clone(),
            purge: Some(CarriedFloor {
                offset: trim.offset,
                floor: trim.floor,
                headers: trim.headers,
            }),
            next_offset: carried_end(self.carry_offsets, switched, Some(at), end)?,
            switched,
        }
        .encode();
        if let Some(raft_log) = &self.raft_log
            && raft_log.config().fsync_mode != FsyncMode::OnCommit
        {
            raft_log.sync().await.map_err(io::Error::other)?;
        }
        let meta = meta(&state);
        store(&self.snapshots, &meta, data.clone()).await?;
        Ok(SnapshotOf::<ShardTypes, SnapshotData> {
            meta,
            snapshot: SnapshotData::bytes(data),
        })
    }
}

/// A stream shard's snapshot data: the forgotten producers a member whose log
/// starts right after the snapshot's last entry has to refuse by name, and
/// `groups`, the group table folded up to that entry. A member that
/// installs the snapshot holds no record below it, so the batches the log
/// forgot, or would forget once purged there, and the group writes below
/// it are known to it only from here. Built from the committed records up
/// to the snapshot's last entry and what earlier purges and installs
/// carried, never from refusals only this member has, so every member's
/// snapshot at one entry carries the same. Empty when there is nothing.
///
/// A member that keeps a carried floor (it installed a purge snapshot)
/// passes on the floor it serves, the higher of its own and any it
/// installed, never only the bytes it was sent: a member that installs from
/// it skips the trim records too.
async fn stream_data(
    log: &FrameStore,
    base: u64,
    next_offset: Option<u64>,
    switched: bool,
    groups: GroupTable,
) -> io::Result<Bytes> {
    let forgotten = log
        .forgotten_producers_from(base)
        .await
        .map_err(io::Error::other)?;
    // Only a member that keeps a carried floor names one, and then the
    // highest floor it serves.
    let purge = log
        .carried_floor()
        .and(log.head_trim())
        .map(|trim| CarriedFloor {
            offset: trim.offset,
            floor: trim.floor,
            headers: trim.headers,
        });
    Ok(StreamSnapshot {
        forgotten,
        groups,
        purge,
        next_offset,
        switched,
    }
    .encode())
}

/// Before a stream snapshot replaces this member's state: keep as its floor
/// the higher of the one it serves and the one the snapshot carries, with
/// that floor's headers. The install drops the log below the snapshot, and
/// with it the trim record behind this member's own floor, so both go to
/// the raise-only floor file, synced, before the snapshot is stored. A crash
/// at any point leaves a durable floor no lower than before: the file never
/// goes down, and the old snapshot and log still hold what they held.
async fn keep_floor(log: &FrameStore, purge: Option<CarriedFloor>) -> io::Result<()> {
    let log = log.clone();
    cpu(move || {
        if let Some(own) = log.head_trim() {
            log.carry_floor(CarriedFloor {
                offset: own.offset,
                floor: own.floor,
                headers: own.headers,
            })
            .map_err(io::Error::other)?;
        }
        if let Some(purge) = purge {
            log.carry_floor(purge).map_err(io::Error::other)?;
        }
        Ok::<_, io::Error>(())
    })
    .await?
}

impl Machine {
    /// A builder for the state as of the last applied entry, `cut` being
    /// the projection's.
    ///
    /// The state and the id it is as of are taken in one step, where no
    /// entry is being applied. Taken when the snapshot is built, the state
    /// could hold entries past the id, and a member that restored it would
    /// apply them twice. The cut copies nothing; encoding it is the cost,
    /// and happens in the build, off this task.
    fn builder(&self, cut: Option<Cut>, building: Option<Building>) -> Builder {
        let purge = self
            .purge_at
            .lock()
            .take()
            .zip(self.reader.clone())
            .filter(|_| self.log.is_some());
        Builder {
            purge,
            snapshots: self.snapshots.clone(),
            state: self.state.clone(),
            applied_end: self.commits.applied_end(),
            carry_offsets: (self.carry_offsets)(),
            cut,
            groups: self
                .groups
                .as_ref()
                .map(|groups| groups.read().table().clone()),
            log: self.log.clone(),
            raft_log: self.raft_log.clone(),
            _building: building,
            #[cfg(test)]
            fold_gate: Arc::clone(&self.fold_gate),
        }
    }

    /// Let snapshots this member writes carry their next offset whenever
    /// `gate` says so. See [`CarryOffsets`].
    pub(crate) fn carry_offsets_when(&mut self, gate: CarryOffsets) {
        self.carry_offsets = gate;
    }

    /// Put cache snapshots off while `hold` says so. Returns this member's
    /// part in it.
    pub(crate) fn hold_for_backup(&mut self, hold: Arc<BackupHold>) -> Arc<MemberHold> {
        let member = Arc::<MemberHold>::default();
        self.backup_hold = Some((hold, Arc::clone(&member)));
        member
    }

    /// Let the purge driver ask for a stream snapshot below the applied
    /// entry, folded from `reader`. Returns where it asks.
    pub(crate) fn purging(
        &mut self,
        reader: LogReader<ShardTypes, ShardCodec, felix_storage::raft_log::FrameStore>,
    ) -> PurgeAt {
        self.reader = Some(reader);
        self.report_applied();
        Arc::clone(&self.purge_at)
    }

    /// Let the log's tail cache keep what is still to be applied, so apply
    /// reads it from memory and not back from the segments.
    fn report_applied(&self) {
        if let Some(reader) = &self.reader {
            reader.applied_below(Index::new(
                self.state.last_applied.map_or(0, |id| id.index + 1),
            ));
        }
    }

    /// Fold part of the overlay a released cut left back into the live
    /// maps, after a run that applied `written` cache entries. On this task rather than a
    /// thread of its own: the overlay's nodes are freed where they were
    /// made, and no second thread competes with apply for the lock or a
    /// core. A cut still held, or no overlay, makes this a no-op.
    fn fold_back(&self, written: usize) {
        let Some(cache) = &self.cache else {
            return;
        };
        #[cfg(test)]
        let Ok(_held) = self.fold_hold.try_lock() else {
            return;
        };
        let mut budget = FOLD_CHUNK.max(written.saturating_mul(FOLD_PER_ENTRY));
        while budget > 0 {
            let chunk = budget.min(FOLD_CHUNK);
            let mut state = cache.write();
            let more = state.fold(chunk);
            parking_lot::RwLockWriteGuard::unlock_fair(state);
            if !more {
                return;
            }
            budget -= chunk;
        }
    }
}

impl Machine {
    /// The body of [`RaftStateMachine::apply`], which answers a panic in
    /// it as an error.
    async fn apply_entries<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = io::Result<EntryResponder<ShardTypes>>> + Unpin + OptionalSend,
    {
        #[cfg(test)]
        let _held = Arc::clone(&self.hold).lock_owned().await;
        #[cfg(test)]
        self.panic_if_asked();
        let mut applied = Ok(());
        let mut written = 0;
        #[cfg(test)]
        let mut entries_seen = 0u64;
        let bound = self.commits.read_bound();
        // Counted here, entry by entry, so each record's count rides to its
        // publisher however long the run.
        let mut skipped = Vec::new();
        // Answered after the publish below, so a publisher woken by its
        // answer finds its commit already published and is not woken again.
        let mut answers = Vec::new();
        while let Some(next) = entries.next().await {
            // A long run gives the thread up now and then: on a group
            // thread the other groups' tasks wait behind it.
            tokio::task::consume_budget().await;
            let (entry, responder) = match next {
                Ok(next) => next,
                Err(err) => {
                    applied = Err(err);
                    break;
                }
            };
            // Decided at the entry's base offset, which every member counts
            // the same from the entries below it.
            let base = self.commits.base_of(entry.log_id.index);
            if let (Some(cache), EntryPayload::Normal(command)) = (&self.cache, &entry.payload) {
                // An entry this build cannot read stops the member. Skipping
                // it would leave this member's state unlike the others'.
                let writes = match Writes::of(command) {
                    Ok(writes) => writes,
                    Err(err) => {
                        applied = Err(err);
                        break;
                    }
                };
                // Before the commit table moves, so a write that waits on
                // its commit finds its answer.
                let mut state = cache.write();
                let watch = self.watch.as_ref().filter(|watch| watch.watching());
                let report =
                    |change: &super::cache::Change| watch.is_some_and(|watch| watch.report(change));
                let report = watch.map(|_| &report as &dyn Fn(&super::cache::Change) -> bool);
                for (offset, (stamp, write)) in (base..).zip(writes.as_slice()) {
                    state.apply_reporting(offset, *stamp, write, report);
                }
                drop(state);
                written += writes.as_slice().len();
            }
            if let (Some(groups), EntryPayload::Normal(command)) = (&self.groups, &entry.payload)
                && command.group
            {
                // Refused like a cache entry: every member folds every
                // group write, or their tables differ.
                let decoded = match GroupEntry::decode(&command.payload) {
                    Ok(decoded) => decoded,
                    Err(err) => {
                        applied = Err(invalid(format!("a group entry does not decode: {err}")));
                        break;
                    }
                };
                // Before the commit table moves, so a write that waits on
                // its apply finds it folded.
                let (term, index) = term_index(&entry.log_id);
                groups.write().apply(term, index, &decoded);
            }
            // openraft applies entries read back from the log, where a
            // conditional publish off its offset is already a blank. Checked
            // again in case one ever reaches apply as the command.
            let holds = match &entry.payload {
                EntryPayload::Normal(command) if command.offset_rule => Holds::Marker,
                EntryPayload::Normal(command) if command.holds_record_at(base) => {
                    match command.packed {
                        packed if packed > 1 => Holds::Records(packed),
                        _ => Holds::Record,
                    }
                }
                _ => Holds::Nothing,
            };
            if let EntryPayload::Membership(membership) = entry.payload {
                self.note_membership_seen(&membership);
                self.state.membership =
                    StoredMembershipOf::<ShardTypes>::new(Some(entry.log_id), membership);
            }
            let took =
                self.commits
                    .apply(point(&entry.log_id), holds, &mut self.quiet, &mut skipped);
            self.state.last_applied = Some(entry.log_id);
            #[cfg(test)]
            {
                entries_seen += 1;
                let mut longest = LONGEST_RUN.lock();
                let seen = longest.entry(Arc::as_ptr(&self.hold) as usize).or_default();
                *seen = (*seen).max(entries_seen);
            }
            answers.extend(responder.map(|responder| (responder, took)));
        }
        self.report_applied();
        // Once for the run, whatever ended it: a waiter is woken per append,
        // not per record.
        let skips = self.skips.clone();
        if skips.applied(bound, &skipped, || self.publish()) {
            self.wake();
        }
        for (responder, took) in answers {
            responder.send(took);
        }
        // After the publish and the answers, so neither is held by it.
        self.fold_back(written);
        applied
    }
}

impl RaftStateMachine<ShardTypes> for Machine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Builder;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<ShardTypes>>, StoredMembershipOf<ShardTypes>)> {
        Ok((self.state.last_applied, self.state.membership.clone()))
    }

    async fn apply<Strm>(&mut self, entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = io::Result<EntryResponder<ShardTypes>>> + Unpin + OptionalSend,
    {
        // A panic here would leave openraft waiting on a worker whose join
        // handle it drops; as an error it stops the member instead.
        felix_storage::panic_guard::guard("state machine apply", self.apply_entries(entries)).await
    }

    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self::SnapshotBuilder> {
        // While the last build's overlay is still folding back, a cut would
        // have to finish the fold on this task, holding apply and reads.
        // Deferring is safe: openraft asks again `cache_snapshot_every`
        // entries later and the log is purged later. Only a forced build
        // takes the cut regardless, and openraft forces one only when a
        // start finds the log purged past the stored snapshot. A backup
        // under way defers it the same way ([`BackupHold`]).
        let mut building = None;
        let cut = match &self.cache {
            Some(cache) => {
                let mut state = cache.write();
                if !force && state.layered() {
                    return None;
                }
                if let Some((hold, member)) = &self.backup_hold {
                    building = Some(match force {
                        true => member.building(),
                        false => hold.build(member)?,
                    });
                }
                Some(state.cut())
            }
            None => None,
        };
        Some(self.builder(cut, building))
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let cut = self.cache.as_ref().map(|cache| cache.write().cut());
        let building = self
            .backup_hold
            .as_ref()
            .filter(|_| cut.is_some())
            .map(|(_, member)| member.building());
        self.builder(cut, building)
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<ShardTypes>,
        snapshot: SnapshotData,
    ) -> io::Result<()> {
        felix_storage::panic_guard::guard("snapshot install", self.install(meta, snapshot)).await
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<ShardTypes, SnapshotData>>> {
        let Some(stored) = self.snapshots.current().await? else {
            return Ok(None);
        };
        let state = StoredMeta::state(&stored.meta)?;
        Ok(Some(SnapshotOf::<ShardTypes, SnapshotData> {
            meta: meta(&state),
            snapshot: SnapshotData::bytes(stored.data),
        }))
    }
}

impl Machine {
    async fn install(
        &mut self,
        meta: &SnapshotMetaOf<ShardTypes>,
        snapshot: SnapshotData,
    ) -> io::Result<()> {
        let SnapshotData {
            bytes: mut data,
            restored,
        } = snapshot;
        // Read before it is stored: a snapshot that does not parse must not
        // become the one this member restarts from.
        let restored = match (&self.cache, restored) {
            (Some(_), Some(restored)) => Some(restored),
            (Some(_), None) => Some(Box::new(
                restore(data.clone(), meta.last_log_id.is_some()).await?,
            )),
            (None, _) => None,
        };
        let carried = match &self.log {
            Some(_) => Some(StreamSnapshot::decode(&data)?),
            None => None,
        };
        // Saved in the log before the snapshot is stored, so this member
        // refuses a re-send of a batch it was never sent from the moment
        // it holds nothing below the snapshot. A crash in between leaves
        // the old snapshot and only more refusals, which the next install
        // repeats.
        let mut installed_end = None;
        let mut installed_rule = false;
        let groups = match (&self.log, carried) {
            (
                Some(log),
                Some(StreamSnapshot {
                    forgotten,
                    groups,
                    purge,
                    next_offset,
                    switched,
                }),
            ) => {
                let rewrite = purge.is_some();
                keep_floor(log, purge).await?;
                // Stored with the floor this member now serves, not the one
                // it was sent: streams never build a snapshot on their own,
                // so this is the one it sends as leader, and a lower floor
                // there would lower the floor of a member installing it.
                if rewrite {
                    data = StreamSnapshot {
                        forgotten: forgotten.clone(),
                        groups: groups.clone(),
                        purge: log.carried_floor(),
                        next_offset,
                        switched,
                    }
                    .encode();
                }
                let base = match (meta.last_log_id, next_offset) {
                    (None, _) => 0,
                    (Some(_), Some(end)) => end,
                    (Some(id), None) if switched => {
                        return Err(invalid(format!(
                            "a stream snapshot at entry {} is past the offset-rule marker and carries no end",
                            id.index
                        )));
                    }
                    (Some(id), None) => commit::end_without_marker(Index::new(id.index)),
                };
                installed_end = Some(base);
                installed_rule = switched;
                log.remember_forgotten_producers(base, forgotten)
                    .await
                    .map_err(io::Error::other)?;
                Some(groups)
            }
            _ => None,
        };
        if self.cache.is_some() {
            installed_end = meta
                .last_log_id
                .map(|id| snapshot_end_of(&data, id.index + 1));
        }
        store(&self.snapshots, meta, data).await?;
        if let (Some(cache), Some(mut restored)) = (&self.cache, restored) {
            restored.restored_through(installed_end.map_or(0, |end| end.saturating_sub(1)));
            let mut state = cache.write();
            // Under the lock, so no watch reads the new state as its own.
            if let Some(watch) = &self.watch {
                watch.reset(state.applied() + 1);
            }
            *state = *restored;
        }
        // The table as of the snapshot's last entry, which openraft applies
        // above from here. Trackers go with the old table.
        if let (Some(live), Some(groups)) = (&self.groups, groups) {
            live.write().reset(groups);
        }
        self.note_membership_seen(meta.last_membership.membership());
        self.state = State {
            last_applied: meta.last_log_id,
            membership: meta.last_membership.clone(),
        };
        self.report_applied();
        // Only the snapshot's last entry is known by term now.
        let applied = meta.last_log_id.as_ref().map(point);
        // A snapshot's end is the one it carries, as the forgotten
        // producers' base above is, else one past its index.
        let end = match (installed_end, applied) {
            (Some(end), _) => end,
            (None, None) => 0,
            // One past the index holds only below the marker.
            (None, Some(at)) if self.commits.switched() => {
                return Err(invalid(format!(
                    "a snapshot through entry {} is past the offset-rule marker and carries no end",
                    at.index
                )));
            }
            (None, Some(at)) => commit::end_without_marker(at.index),
        };
        // By index: past the marker, entries that hold no record take no
        // offset, so a snapshot can be ahead at the same end.
        if applied.map(|at| at.index) > self.commits.applied().map(|at| at.index) {
            self.commits = Commits::resumed(applied, end, installed_rule);
            self.quiet = 0..0;
            if self.publish() {
                self.wake();
            }
        }
        let kind = if self.cache.is_some() {
            "cache"
        } else {
            "stream"
        };
        metrics::counter!(INSTALLED_TOTAL, "kind" => kind).increment(1);
        Ok(())
    }
}

impl Machine {
    /// Record `flag` as true whenever an applied membership entry or installed
    /// snapshot includes `member`. Also checks any membership restored from a
    /// stored snapshot on open.
    pub(crate) fn track_member_seen(&mut self, member: MemberId, flag: Arc<AtomicBool>) {
        let membership = self.state.membership.membership();
        if membership
            .voter_ids()
            .chain(membership.learner_ids())
            .any(|id| id == member)
        {
            flag.store(true, Ordering::Release);
        }
        self.seen_member = Some((member, flag));
    }

    fn note_membership_seen(&self, membership: &Membership) {
        if let Some((member, flag)) = &self.seen_member
            && !flag.load(Ordering::Relaxed)
            && membership
                .voter_ids()
                .chain(membership.learner_ids())
                .any(|id| id == *member)
        {
            flag.store(true, Ordering::Release);
        }
    }
}
