//! Groups of the per-shard Raft engine on virtual time.
//!
//! This runs the engine as the broker service holds it, without the
//! service around it: per member a `GroupRuntime`, a `RaftEngine` and a
//! broker core whose stream is bounded by the engine, with one in-memory log
//! per shard and simulated links in between.
//!
//! The brokers are fixed. In the disk modes ([`Disks`]) a member is stopped,
//! has a directory wiped or put back, and starts again through the restore
//! gate, and the run plays the control plane that makes a rotated copy a
//! voter. A seed fixes the member count, the faults, the link delays and
//! what the clients do. See `docs/simulation.md`, "Raft groups".
//!
//! A run that is still going after [`RaftSimConfig::run_limit`] of virtual
//! time ends with a finding. One that holds the thread past
//! [`RaftSimConfig::real_time_limit`] ends the process, naming the seed.

mod deliveries;
mod groups;
mod net;
mod opens;
mod terms;

use felix_storage::log::Index;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
pub use felix_broker::ClaimsSetting;
use felix_broker::{Broker, ConsistencyLevel, RaftGroups, StreamHandle, StreamLog, StreamMetadata};
use felix_cluster::history::checker::{self, Report};
use felix_cluster::history::model::{
    Action, AppendOutcome, Consistency, Element, FaultEvent, History, ListSpec, Op,
};
use felix_cluster::history::rng::Rng;
use felix_replication::raft::{
    AckAt, AnswerAt, GroupId, GroupRuntime, LogPoint, MemberId, Placement, RaftEngine, RaftReads,
    Role, RootOpened, RootReport, RuntimeConfig, Target, TargetVersion, open_root,
};
use felix_replication::{ShardKey, ShardKind};
use felix_storage::log::{AppendOnlyLog, FsyncMode, LogConfig, ReadRange, RecordMark};
use felix_storage::raft_copy::{ControlPlaneCopy, CopyRoot, Rotation};
use felix_storage::raft_log::term_of_generation;
use felix_storage::raft_log::{FrameStore, FrameStoreConfig};
use felix_storage::{EphemeralCache, StorageId, run_state, sim_fs, storage_identity};
use parking_lot::{Mutex, RwLock};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use self::net::{Links, Wire};
use self::opens::Opens;
use self::terms::Span;
use crate::payload::decode;
use crate::run::Deadline;

const TENANT: &str = "t";
const NAMESPACE: &str = "ns";
/// How long a publisher waits for its acknowledgement.
const ANSWER: Duration = Duration::from_secs(2);
/// How long after the heal a shard may take to serve again.
const RECOVERY: Duration = Duration::from_secs(30);

/// Whether the members' clocks agree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clocks {
    Off,
    /// Each member's timers run at its own rate, 0.8x to 1.2x. The engine
    /// reads no clock but its timers, so this is what skew does to it.
    Bounded,
}

#[derive(Debug, Clone)]
pub struct RaftSimConfig {
    pub clocks: Clocks,
    pub shards: u32,
    /// How long faults are injected.
    pub nemesis: Duration,
    /// Fail one flush on one member while the faults run. The log it was
    /// for stops, and with it that member's copy of one shard.
    pub failed_flush: bool,
    /// Virtual time the whole run may take. A healthy seed needs the
    /// nemesis and a few seconds more.
    pub run_limit: Duration,
    /// Real time the whole run may take.
    pub real_time_limit: Duration,
    pub disks: Disks,
    /// Once the faults start, every member's log segments ignore their
    /// flushes, so the logs answer writes a power cut takes. A broken disk
    /// that the power modes must catch. From the start, a cut would also
    /// take the first segment's header and the member would refuse to open.
    pub ignored_flushes: bool,
    /// Isolate a leader once early so every seed moves leadership. Off for
    /// the pinned seeds, whose regressions depend on their original schedule.
    pub leader_change: bool,
    /// While the early leader change has the old leader cut off, read its
    /// log below its own read bound with no read barrier and record that
    /// read. The successor has acknowledged writes past that bound by then,
    /// so the history checker must report a stale read. Only the test that
    /// shows the checker catches one turns this on.
    pub stale_read: bool,
    /// Run a consumer group on each shard beside the publishers, claims held
    /// as this setting says, and drain it after the heal. `None` runs no
    /// groups, so a seed's schedule is what it was before groups.
    pub groups: Option<ClaimsSetting>,
    /// With `groups`: a member serves its group polls from what it has
    /// applied, with no read index, so a deposed leader that has not heard
    /// of the new term still hands records out. The group rules must report
    /// it. The group clients then poll one record at a time and ask a
    /// cut-off leader once its successor serves the group. Only the test
    /// that shows the rules catch it turns this on.
    pub stale_group_leader: bool,
    /// With `groups`: a leader sometimes drops its groups' trackers while its
    /// term lasts, as a tracker dropped after a refused proposal would. A
    /// `leader` group loses its claims and hands the records out again in the
    /// same term, which the one-holder rule must report; a `durable` group
    /// gets its claims back from the log and must not. Only the tests that
    /// show it turn this on.
    pub forget_claims_mid_term: bool,
    /// Seeds the runtime's `select!` order with this instead of the seed,
    /// under `--cfg tokio_unstable`. Replays an interleaving that a loaded
    /// or coverage run found but the seed alone does not reach.
    pub runtime_seed: Option<u64>,
    /// Register the shards' streams as durable and open them on the
    /// members' Raft logs, as the broker service does. A head trim, and so
    /// a purge, needs one. Off, the streams are in memory and the seeds run
    /// as they always have.
    pub durable_streams: bool,
}

/// What happens to the members' disks while the faults run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disks {
    /// Each member opens its logs as copy 1 and never restarts.
    Off,
    /// Members open their logs as copies, through the restore gate, and
    /// some faults stop a member, empty one shard directory or its whole
    /// data root, and start it again. Never a majority's copies of a shard.
    Wipe,
    /// The same, putting back a copy of a shard directory or data root
    /// saved at least [`RESTORE_AGE`] before.
    Restore,
    /// Wipe one shard's directory on a majority of members at once. Nothing
    /// brings that group back until an operator re-forms it (#2350).
    WipeMajority,
    /// Some faults cut one member's power, inside its next log append when
    /// one comes within [`APPEND_WITHIN`], and start it again on what its
    /// disk kept. Every write is answered once it is fsynced or committed,
    /// so a cut keeps every copy id and loses nothing a peer counted.
    PowerLoss,
    /// The cuts of [`Self::PowerLoss`] on a relaxed run: the streams' fsync
    /// policy is `Periodic`, so a write is answered once a majority has
    /// written it, and every cut rotates the member's copies.
    RelaxedPowerLoss,
    /// [`Self::PowerLoss`], and one or two times a run two members or a
    /// majority lose power in the same instant.
    MajorityCut,
    /// [`Self::RelaxedPowerLoss`] with one cut of two members or a majority
    /// in the last third of the faults. A cut majority rotates a majority of
    /// every shard's voters, which closes the shards until a re-form (#2620).
    MajorityCutRelaxed,
}

impl Disks {
    /// Whether some faults cut members' power.
    pub fn power(self) -> bool {
        matches!(
            self,
            Self::PowerLoss | Self::RelaxedPowerLoss | Self::MajorityCut | Self::MajorityCutRelaxed
        )
    }

    /// Whether writes are answered on a written majority, before an fsync.
    pub fn relaxed(self) -> bool {
        matches!(self, Self::RelaxedPowerLoss | Self::MajorityCutRelaxed)
    }

    /// Whether some faults cut several members at once.
    pub fn together(self) -> bool {
        matches!(self, Self::MajorityCut | Self::MajorityCutRelaxed)
    }
}

/// How old a saved directory is before it is put back: older than the
/// most a log mark trails the log, [`MARK_TRAIL`].
pub const RESTORE_AGE: Duration = Duration::from_secs(8);
/// What a log mark is sure to cover: what was flushed this long ago. The
/// batch writes marks each second, later while its fsync is backed up
/// (`docs/per-shard-raft.md`, "What this does not catch").
const MARK_TRAIL: Duration = Duration::from_secs(7);
/// How long a disk fault waits for its shards to heal before it is skipped.
const HEAL_WAIT: Duration = Duration::from_secs(20);
/// How long a power cut waits for an append to land in before it goes
/// without one.
const APPEND_WITHIN: Duration = crate::power::APPEND_WITHIN;

impl Default for RaftSimConfig {
    fn default() -> Self {
        Self {
            clocks: Clocks::Off,
            shards: 2,
            nemesis: Duration::from_secs(60),
            failed_flush: false,
            run_limit: Duration::from_secs(360),
            real_time_limit: Duration::from_secs(900),
            disks: Disks::Off,
            ignored_flushes: false,
            leader_change: true,
            stale_read: false,
            groups: None,
            forget_claims_mid_term: false,
            stale_group_leader: false,
            runtime_seed: None,
            durable_streams: false,
        }
    }
}

/// What a seed's run found.
#[derive(Debug)]
pub struct RaftOutcome {
    pub seed: u64,
    pub members: usize,
    /// What the history checker found in what the clients saw.
    pub report: Report,
    /// What the group checks found.
    pub findings: Vec<String>,
    /// How many terms had a leader, over every shard, as sampled each
    /// second. More than the shard count means leadership moved.
    pub terms_led: usize,
    /// How many terms a broker opened a shard in, over every shard. Each
    /// is checked against what Raft elected.
    pub terms_opened: usize,
    /// Term starts whose hook waited for an earlier term's end first, and
    /// ones it answered `false` because the term ended before it was ready.
    pub start_stalls: usize,
    pub start_refusals: usize,
    /// How many times one member passed the leader lease check, as sampled
    /// at each write and each second. `None` when the run's skewed clocks
    /// are further apart than the lease is sized for, and no lease is
    /// judged.
    pub leases: Option<usize>,
    /// What a person should read and no check fails on: shards that went
    /// through more terms than the faults explain.
    pub warnings: Vec<String>,
    pub history: History,
    /// What each member's live subscribers were handed, in delivery order.
    pub deliveries: Vec<Delivery>,
    pub power: PowerCounts,
    /// How often a member's groups stepped down on losing a term, and handed
    /// their leader-held claims over before a planned transfer. Zero in a run
    /// without groups.
    pub group_fence: GroupFence,
}

/// How often the engine's calls reached the groups' fence.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GroupFence {
    pub step_downs: usize,
    pub hand_overs: usize,
    /// Hand-overs whose flush of leader-held claims was written, and ones it
    /// was not, which leaves them to be redelivered.
    pub hand_over_flushes: usize,
    pub hand_over_flush_failures: usize,
    /// Clean-run group polls aimed at a leader that had been deposed.
    pub deposed_polls: usize,
}

/// What the power cuts of a run did, so a run shows they were injected.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PowerCounts {
    /// Members whose power was cut, counting each member of a cut together.
    pub cuts: usize,
    /// Cuts of several members in one instant.
    pub together: usize,
    /// Cuts that landed in an append and left a torn tail on the device.
    pub torn: usize,
    /// Torn tails the member's recovery repaired when it opened them again.
    pub repaired: usize,
    /// Copies that came back under a new copy id.
    pub rotated: usize,
}

/// A record a member's broker handed a live subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    /// When, on the run's clock.
    pub at: u64,
    pub member: usize,
    pub list: String,
    pub offset: u64,
    pub value: u64,
}

impl RaftOutcome {
    pub fn passed(&self) -> bool {
        self.report.violations.is_empty()
            && self.report.undecided.is_empty()
            && self.findings.is_empty()
    }

    /// The run as one line per event, for comparing two runs of a seed.
    pub fn trace(&self) -> Vec<String> {
        let history = &self.history;
        let mut lines = vec![format!(
            "members {}, terms led {}",
            self.members, self.terms_led
        )];
        lines.extend(history.faults.iter().map(|e| format!("fault {e:?}")));
        lines.extend(history.ops.iter().map(|op| format!("op {op:?}")));
        lines.extend(self.deliveries.iter().map(|d| format!("delivery {d:?}")));
        lines.extend(
            history
                .groups
                .ops
                .iter()
                .map(|op| format!("group op {op:?}")),
        );
        lines.extend(
            history
                .groups
                .drained
                .iter()
                .map(|d| format!("group drained {d:?}")),
        );
        lines.extend(
            history
                .final_reads
                .iter()
                .map(|r| format!("final read {r:?}")),
        );
        let violations = self.report.violations.iter();
        lines.extend(violations.map(|v| format!("violation {v:?}")));
        lines.extend(self.findings.iter().map(|f| format!("finding {f:?}")));
        lines.extend(
            self.report
                .undecided
                .iter()
                .map(|u| format!("undecided {u:?}")),
        );
        lines.push(format!("group fence {:?}", self.group_fence));
        lines
    }

    /// [`Self::trace`] in one number (FNV-1a), the same in every build.
    pub fn trace_hash(&self) -> u64 {
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        for line in self.trace() {
            for byte in line.bytes().chain(*b"\n") {
                hash = (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
        hash
    }

    /// The first thing that failed, in one line. Empty for a run that passed.
    pub fn first_failure(&self) -> String {
        if let Some(violation) = self.report.violations.first() {
            return format!("history: {violation}").replace('\n', " ");
        }
        if let Some(note) = self.report.undecided.first() {
            return format!("history: undecided: {note}").replace('\n', " ");
        }
        self.findings
            .first()
            .map_or(String::new(), |finding| format!("group: {finding}"))
    }
}

impl std::fmt::Display for RaftOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "raft seed {}: {} members", self.seed, self.members)?;
        writeln!(f, "{}", self.history.summary())?;
        writeln!(
            f,
            "{} terms led, {} opened ({} starts stalled, {} refused), {} leases held, {} live deliveries, trace {:016x}",
            self.terms_led,
            self.terms_opened,
            self.start_stalls,
            self.start_refusals,
            self.leases
                .map_or_else(|| "no".into(), |leases| leases.to_string()),
            self.deliveries.len(),
            self.trace_hash()
        )?;
        let power = self.power;
        if power.cuts > 0 {
            writeln!(
                f,
                "{} power cuts ({} together), {} torn tails, {} repaired, {} copies rotated",
                power.cuts, power.together, power.torn, power.repaired, power.rotated
            )?;
        }
        for fault in &self.history.faults {
            writeln!(f, "  {:>8} ms  {}", fault.at / 1_000_000, fault.what)?;
        }
        for violation in &self.report.violations {
            writeln!(f, "history: {violation}")?;
        }
        for note in &self.report.undecided {
            writeln!(f, "history: undecided: {note}")?;
        }
        for finding in &self.findings {
            writeln!(f, "group: {finding}")?;
        }
        for warning in &self.warnings {
            writeln!(f, "warning: {warning}")?;
        }
        Ok(())
    }
}

/// Run `seed` on a paused clock and check it.
pub fn run_seed(seed: u64, config: RaftSimConfig) -> RaftOutcome {
    // The virtual bound in `run` needs the runtime to poll again. Work that
    // holds the thread would hang the test binary, so the process exits.
    let limit = config.real_time_limit;
    let _bound = Deadline::exits(
        limit,
        format!(
            "raft seed {seed} ran past {limit:?} of real time: something holds the simulation \
             thread and never returns to the runtime. To run it again:\n    \
             RUSTFLAGS=\"--cfg tokio_unstable\" FELIX_SIM_SEED_START={seed} FELIX_SIM_SEEDS=1 \
             cargo test -p felix-sim --test raft_seeds -- --ignored --exact raft_seeds --nocapture"
        ),
    );
    let mut builder = tokio::runtime::Builder::new_current_thread();
    builder.enable_all().start_paused(true);
    #[cfg(tokio_unstable)]
    builder.rng_seed(tokio::runtime::RngSeed::from_bytes(
        &config.runtime_seed.unwrap_or(seed).to_le_bytes(),
    ));
    // openraft's election timeouts come from this thread's draws.
    let _draws = felix_replication::raft::seed_timers(seed);
    // The engine's maps take their hash keys from this, so they walk in the
    // same order every run.
    felix_common::jitter::sim::seed(seed);
    // On a current-thread runtime only the blocking pool starts threads.
    // Work there finishes in real time, so where it lands among the
    // simulated tasks depends on how fast the machine is that day.
    let real_threads = Arc::new(AtomicUsize::new(0));
    builder.on_thread_start({
        let started = real_threads.clone();
        move || {
            started.fetch_add(1, Ordering::Relaxed);
        }
    });
    let runtime = builder.build().expect("build the simulation runtime");
    let mut outcome = runtime.block_on(run(seed, config));
    if let Some(finding) = off_the_runtime(real_threads.load(Ordering::Relaxed)) {
        outcome.findings.push(finding);
    }
    outcome
}

/// The finding for a run whose runtime started `threads` blocking-pool
/// threads. Such a run is not the seed's run: it is one of the many the
/// machine's speed picks from.
fn off_the_runtime(threads: usize) -> Option<String> {
    (threads > 0).then(|| {
        format!(
            "the run handed work to {threads} real thread(s) (tokio's blocking pool), so it \
             does not replay: send that work through felix_common::blocking::spawn"
        )
    })
}

/// A member's data directory: a name on the in-memory filesystem.
struct DataDir(PathBuf);

impl DataDir {
    fn new(member: usize) -> Self {
        let base = std::env::temp_dir().join("felix-sim-raft");
        for attempt in 0.. {
            let path = base.join(format!("b{}-{attempt}", member + 1));
            if felix_storage::sim_fs::claim_root(&path) {
                return Self(path);
            }
        }
        unreachable!("some attempt finds a free path")
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        felix_storage::sim_fs::unregister_root(&self.0);
    }
}

struct Member {
    runtime: GroupRuntime,
    engine: RaftEngine,
    broker: Broker,
    /// The consumer groups of its shards, as the service reads them.
    groups: Arc<RaftGroups<groups::GroupsOnRaft>>,
    /// Per shard: the broker's stream and the Raft log under it.
    streams: Vec<StreamHandle>,
    logs: Vec<FrameStore>,
    /// Per shard: the member this broker runs, by the copy its directory
    /// holds.
    copies: Vec<MemberId>,
    /// The data root the restore gate passed, in the disk modes.
    root: Mutex<Option<CopyRoot>>,
    /// Cancelled when the member is stopped for a disk fault.
    down: CancellationToken,
    /// Whether its streams are durable, opened on the logs above.
    durable: bool,
    /// This start of the member, as its hook reports it.
    run: u64,
}

/// Which directories of a member a disk fault replaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    Shard(u32),
    Root,
}

impl Scope {
    fn below(self) -> PathBuf {
        match self {
            Self::Shard(shard) => shard_dir(shard),
            Self::Root => PathBuf::new(),
        }
    }

    fn shards(self, shards: u32) -> Vec<u32> {
        match self {
            Self::Shard(shard) => vec![shard],
            Self::Root => (0..shards).collect(),
        }
    }

    fn describe(self, member: usize) -> String {
        match self {
            Self::Shard(shard) => format!("{}'s directory of {}", name(member), list(shard)),
            Self::Root => format!("{}'s data root", name(member)),
        }
    }
}

/// A copy of a directory taken while its member ran.
struct Save {
    at: Instant,
    member: usize,
    scope: Scope,
    /// The root's storage id then. A save from before a rotation is not
    /// put back: the control plane holds a copy only for the newest id, so
    /// that root would wait for evidence for good.
    storage_id: Option<StorageId>,
    saved: felix_storage::sim_fs::Saved,
}

/// What a disk fault does to the stopped members.
enum Replace {
    Wipe,
    Restore(felix_storage::sim_fs::Saved),
    /// The power went out. Each member's own [`Cut`].
    PowerCut(Cut),
}

/// One member's power cut.
struct Cut {
    /// Per shard: its log's durable end at the cut, read in the same
    /// instant. What the log had fsynced is on the device, and it can be
    /// ahead of the flushed index the copy last reported, which a majority
    /// cut must not miss.
    durable: Vec<u64>,
    /// The segment, below the data root, whose append the cut tore, and
    /// where that append's whole records end.
    torn: Option<(PathBuf, u64)>,
    /// How many torn tails had been repaired, and segments opened, by the
    /// reboot.
    repaired_before: usize,
    opened_before: usize,
}

/// When the power modes cut, drawn from the disk faults' stream.
struct Cuts {
    disks: Disks,
    /// The earliest each cut of several members may run.
    together: VecDeque<Instant>,
    /// A relaxed cut of a majority closed every shard: nothing more to cut.
    over: bool,
}

impl Cuts {
    fn new(disks: Disks, rng: &mut Rng, end: Instant, length: Duration) -> Self {
        let begun = end - length;
        let together = match disks {
            Disks::MajorityCut => {
                let cuts = 1 + rng.below(2) as u32;
                (1..=cuts)
                    .map(|cut| begun + length * cut / (cuts + 1))
                    .collect()
            }
            // Last, since a majority it cuts closes the shards.
            Disks::MajorityCutRelaxed => VecDeque::from([begun + length * 2 / 3]),
            _ => VecDeque::new(),
        };
        Self {
            disks,
            together,
            over: false,
        }
    }

    /// The members this round cuts, if it cuts: two or a majority once a
    /// cut together is due, else one, 40% of rounds or when `due`.
    fn next(&mut self, count: usize, due: bool, rng: &mut Rng) -> Option<Vec<usize>> {
        if !self.disks.power() || self.over {
            return None;
        }
        let first = |rng: &mut Rng| rng.below(count as u64) as usize;
        if self
            .together
            .front()
            .is_some_and(|at| Instant::now() >= *at)
        {
            self.together.pop_front();
            let majority = count / 2 + 1;
            let size = 2 + rng.below(majority as u64 - 1) as usize;
            self.over = self.disks.relaxed() && size >= majority;
            let first = first(rng);
            return Some((0..size).map(|n| (first + n) % count).collect());
        }
        (due || rng.percent(40)).then(|| vec![first(rng)])
    }
}

/// What a member's start opens its logs with.
struct Opening<'a> {
    member: usize,
    shards: u32,
    rate: u64,
    wire: Arc<Wire>,
    dir: &'a Path,
    /// Open through the restore gate as copies, or as copy 1.
    copies: bool,
    /// The control plane's copy of the root sequence.
    control_plane: Option<ControlPlaneCopy>,
    /// Counts the storage ids minted, so a run repeats.
    minted: &'a AtomicU64,
    opens: &'a Arc<Opens>,
    /// In the power modes, start a run record as a broker does, relaxed or
    /// not, so a cut of a relaxed run gives the root a new storage id.
    run: Option<bool>,
    /// See [`RaftSimConfig::stale_group_leader`].
    stale_groups: bool,
    /// Whether the run has groups, so the member's fence acts for them.
    group_fence: bool,
    /// See [`RaftSimConfig::durable_streams`].
    durable: bool,
}

/// Start a member's runtime and broker and open its logs. The streams are
/// registered by the caller, once the links are up.
async fn open_member(opening: Opening<'_>) -> anyhow::Result<(Member, Vec<Option<Rotation>>)> {
    let Opening {
        member,
        shards,
        rate,
        wire,
        dir,
        copies,
        control_plane,
        minted,
        opens,
        run,
        stale_groups,
        group_fence,
        durable,
    } = opening;
    let runtime = GroupRuntime::start(name(member), timers(rate), wire)
        .map_err(|err| anyhow::anyhow!("timers: {err:?}"))?;
    // Before the first open: a group opened earlier reports to nobody.
    let hook_run = opens.next_run();
    let leads = Arc::new(groups::Leads::new(member, hook_run, Arc::clone(opens)));
    let reporter = opens.reporter(member, hook_run, group_fence.then(|| Arc::clone(&leads)));
    runtime.report_to(reporter);
    let engine = RaftEngine::new(runtime.clone());
    let broker = Broker::new(EphemeralCache::new().into());
    if durable {
        broker.leave_durable_streams_to_engines();
    }
    broker.set_read_bounds(Arc::new(RaftReads::new(engine.clone())));
    broker.register_tenant(TENANT).await?;
    broker.register_namespace(TENANT, NAMESPACE).await?;
    let log_config = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        raft_log: true,
        ..LogConfig::default()
    };
    let (mut logs, mut ids, mut rotations) = (Vec::new(), Vec::new(), Vec::new());
    let root = if copies {
        Some(open_copy_root(member, dir, control_plane, minted, run).await?)
    } else {
        None
    };
    for shard in 0..shards {
        let group = GroupId::new(key(shard), 1);
        match &root {
            Some(root) => {
                let opened = runtime
                    .open_copy(group, &dir.join(shard_dir(shard)), log_config.clone(), root)
                    .await
                    .map_err(|err| anyhow::anyhow!("open copy: {err:?}"))?;
                logs.push(opened.log);
                ids.push(opened.member);
                rotations.push(opened.rotation);
            }
            None => {
                let path = dir.join(stream(shard));
                std::fs::create_dir_all(&path)?;
                let log =
                    FrameStore::open(&path, &list(shard), FrameStoreConfig::from(&log_config))?;
                runtime
                    .open(group, 1, log.clone())
                    .await
                    .map_err(|err| anyhow::anyhow!("open: {err:?}"))?;
                logs.push(log);
                ids.push(MemberId::new(name(member), 1));
                rotations.push(None);
            }
        }
    }
    let groups = Arc::new(RaftGroups::new(
        groups::GroupsOnRaft::new(engine.clone(), Arc::clone(&leads), stale_groups),
        groups::VISIBILITY,
        groups::MAX_ATTEMPTS,
    ));
    leads.attach(engine.clone(), &groups);
    let member = Member {
        runtime,
        groups,
        engine,
        broker,
        streams: Vec::new(),
        logs,
        copies: ids,
        root: Mutex::new(root),
        down: CancellationToken::new(),
        durable,
        run: hook_run,
    };
    Ok((member, rotations))
}

/// Open `dir` through the restore gate, as a broker's start does. A root the
/// gate finds behind the control plane's copy gets a new storage id, and the
/// broker starts again under it, which the control plane holds no copy for.
async fn open_copy_root(
    member: usize,
    dir: &Path,
    mut control_plane: Option<ControlPlaneCopy>,
    minted: &AtomicU64,
    mut run: Option<bool>,
) -> anyhow::Result<CopyRoot> {
    let fresh = || {
        let mut id = [member as u8 + 1; 16];
        id[8..].copy_from_slice(&minted.fetch_add(1, Ordering::Relaxed).to_be_bytes());
        id
    };
    loop {
        // Once per start: a second record would read the first as a crash.
        let registered = match run.take() {
            Some(relaxed) => {
                let boot = sim_fs::boot_id(dir).ok();
                run_state::begin(dir, relaxed, None, boot, || false, fresh)?.id
            }
            None => storage_identity::load_or_create(dir, fresh)?.0,
        };
        let stop = CancellationToken::new();
        let opened = open_root(
            dir,
            None,
            false,
            registered,
            || async move { control_plane },
            Duration::from_secs(1),
            &stop,
        )
        .await?;
        match opened {
            RootOpened::Open(root) => return Ok(root),
            RootOpened::Rotated { .. } => control_plane = None,
            other => anyhow::bail!("{} did not open its data root: {other:?}", name(member)),
        }
    }
}

/// Register `shard`'s stream on `member`'s broker and follow its commits.
async fn serve(member: &mut Member, shard: u32) -> anyhow::Result<()> {
    let metadata = StreamMetadata {
        consistency: ConsistencyLevel::Leader,
        durable: member.durable,
        ..Default::default()
    };
    let stream = stream(shard);
    let registered = member
        .broker
        .register_stream(TENANT, NAMESPACE, &stream, metadata);
    registered.await?;
    let handle = if member.durable {
        let log = StreamLog::from_frames(member.logs[shard as usize].clone());
        member
            .broker
            .open_stream_on_engine_log(TENANT, NAMESPACE, &stream, 0, log)
            .await?
    } else {
        member
            .broker
            .resolve_stream_handle(TENANT, NAMESPACE, &stream, 0)
            .await?
    };
    handle.bound_every_level();
    if let Some(raft) = member.engine.shard(&key(shard)) {
        raft.follow_commits(handle.clone());
    }
    member.streams.push(handle);
    Ok(())
}

/// What a stopped or replaced copy held below its read bound when it
/// stopped, read from its log then, so it counts only for those records.
#[derive(Default)]
struct Credit {
    bound: u64,
    records: BTreeMap<u64, Held>,
}

/// Whether `credit` counts its copy as holding `record` at `offset`: only
/// the record it held there, not whatever another member holds.
fn credited(credit: Option<&Credit>, offset: u64, record: &Held) -> bool {
    credit.is_some_and(|credit| credit.records.get(&offset) == Some(record))
}

/// The end of what a stopping copy had flushed: below both the flushed
/// index it reported while running and its log's durable bound once
/// stopped. A record rewritten in between is past the second.
fn flushed_bound(reported: Option<LogPoint>, durable: u64) -> u64 {
    reported.map_or(0, |point| (point.index.get() + 1).min(durable))
}

/// When a copy's flushed index was sampled, and what it was.
type Samples = VecDeque<(Instant, u64)>;

struct Sim {
    /// Swapped for a new member when one restarts.
    members: Vec<RwLock<Arc<Member>>>,
    dirs: Vec<DataDir>,
    rates: Vec<u64>,
    links: Arc<Links>,
    shards: u32,
    disks: Disks,
    stale_read: bool,
    groups: Option<ClaimsSetting>,
    stale_groups: bool,
    forget_claims: bool,
    durable: bool,
    deposed_polls: AtomicUsize,
    begun: Instant,
    history: Mutex<History>,
    findings: Mutex<Vec<String>>,
    deliveries: Mutex<Vec<Delivery>>,
    terms_led: AtomicUsize,
    /// Per (shard, term): the member the watch saw lead it.
    led: Mutex<BTreeMap<(u32, u64), usize>>,
    opens: Arc<Opens>,
    /// Whether the run's clocks let the lease be judged
    /// ([`terms::lease_judged`]).
    lease_judged: bool,
    /// Samples in which one member passed the lease check.
    leases: AtomicUsize,
    /// Per shard: the lowest and highest term any member was seen at.
    terms_seen: Mutex<BTreeMap<u32, Span>>,
    /// Per shard: the terms of the entries in its final read's log.
    committed_terms: Mutex<BTreeMap<u32, BTreeSet<u64>>>,
    /// Per shard: where that log was read, and which members hold an
    /// entry of each term, for a finding about a term missing from it.
    final_log_read: Mutex<BTreeMap<u32, opens::Read>>,
    /// Per shard: how many opens the run had reported when that log was
    /// read. Only those are judged against it.
    opens_before_final_log: Mutex<BTreeMap<u32, usize>>,
    /// Per shard: the term of the leader `recover` wrote through.
    recovered: Mutex<BTreeMap<u32, u64>>,
    /// What the run is doing, for the finding of a run that never ends.
    phase: Mutex<&'static str>,
    next_value: AtomicU64,
    next_process: AtomicUsize,
    /// Per member: how many times it has started.
    starts: Vec<AtomicU64>,
    minted: AtomicU64,
    /// Per member: the root sequence the control plane last heard.
    control_plane: Mutex<Vec<Option<ControlPlaneCopy>>>,
    /// Per (member, shard): a copy that is stopped or was replaced counts
    /// as holding every offset below its read bound when it stopped. Those
    /// were committed, so it had them. Cleared once its new copy has them.
    credit: Mutex<BTreeMap<(usize, u32), Credit>>,
    /// Per (member, shard): its flushed index, sampled each second.
    flushed: Mutex<BTreeMap<(usize, u32), Samples>>,
    saves: Mutex<Vec<Save>>,
    /// Shards a relaxed cut of a majority closed, with when: a majority of
    /// their voters came back under new ids, so no leader can be elected
    /// until a re-form.
    closed: Mutex<BTreeMap<u32, u64>>,
    power: Mutex<PowerCounts>,
}

/// A log record, as much of it as tells two apart: an old leader's entry
/// and a new leader's entry at one offset differ in generation (the term)
/// and payload.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Held {
    generation: Option<u64>,
    mark: RecordMark,
    payload: Bytes,
}

/// How many of `members` (each one's flushed point and its record at
/// `offset`) hold `record` there and have flushed it. An index alone is not
/// enough: a deposed leader can have flushed its own tail past `offset`.
fn holders(record: &Held, offset: u64, members: &[(Option<LogPoint>, Option<Held>)]) -> usize {
    members
        .iter()
        .filter(|(flushed, held)| {
            flushed.is_some_and(|point| point.index >= Index::new(offset))
                && held.as_ref() == Some(record)
        })
        .count()
}

/// The record at `offset` of `at`'s log of `shard`, blank and membership
/// entries included.
async fn record_in(at: &Member, shard: u32, offset: u64) -> Option<Held> {
    let log = &at.logs[shard as usize];
    let range = ReadRange {
        start: offset,
        max_bytes: 1 << 16,
    };
    let page = log.read_range(range).await.ok()?;
    let record = page.records.into_iter().find(|r| r.offset == offset)?;
    Some(Held {
        generation: Some(record.generation),
        mark: record.mark,
        payload: record.payload,
    })
}

/// Every record of `at`'s log of `shard` below `bound`, by offset. A read
/// that fails is an `Err` naming the member, the shard, the offset and the
/// error, so a short log is never taken for a missing record. The tail and a
/// trimmed base end the read without one.
async fn records_below(
    member: usize,
    at: &Member,
    shard: u32,
    bound: u64,
) -> Result<BTreeMap<u64, Held>, String> {
    let log = &at.logs[shard as usize];
    collect_below(bound, async |range| log.read_range(range).await)
        .await
        .map_err(|(offset, error)| {
            format!(
                "{}: reading {}'s log to its end failed at offset {offset}: {error}",
                list(shard),
                name(member)
            )
        })
}

/// The collector under [`records_below`]: pages from `read` until the tail,
/// `bound`, or a trimmed base. `Err` is the offset of a failed read and its
/// error.
async fn collect_below(
    bound: u64,
    mut read: impl AsyncFnMut(ReadRange) -> felix_storage::Result<felix_storage::log::ReadPage>,
) -> Result<BTreeMap<u64, Held>, (u64, String)> {
    let (mut records, mut start) = (BTreeMap::new(), 0);
    while start < bound {
        let range = ReadRange {
            start,
            max_bytes: 1 << 20,
        };
        let page = match read(range).await {
            Ok(page) => page,
            Err(felix_storage::StorageError::Trimmed { .. }) => break,
            Err(error) => return Err((start, error.to_string())),
        };
        if page.records.is_empty() {
            // Only trim records lie below `next`, so a page can be empty
            // short of the tail.
            if page.next > start {
                start = page.next;
                continue;
            }
            break;
        }
        for record in page.records {
            start = record.offset + 1;
            if record.offset < bound {
                let held = Held {
                    generation: Some(record.generation),
                    mark: record.mark,
                    payload: record.payload,
                };
                records.insert(record.offset, held);
            }
        }
    }
    Ok(records)
}

/// A shard's directory below a member's data root, in the disk modes.
fn shard_dir(shard: u32) -> PathBuf {
    PathBuf::from("shards").join(stream(shard))
}

fn stream(shard: u32) -> String {
    format!("s{shard}")
}

fn list(shard: u32) -> String {
    format!("{TENANT}/{NAMESPACE}/{}", stream(shard))
}

fn key(shard: u32) -> ShardKey {
    ShardKey {
        tenant_id: TENANT.into(),
        namespace: NAMESPACE.into(),
        stream: stream(shard),
        shard: 0,
        kind: ShardKind::Stream,
    }
}

fn name(member: usize) -> String {
    format!("b{}", member + 1)
}

/// The broker placement names to lead `shard`.
fn placed(shard: u32, members: usize) -> String {
    name(shard as usize % members)
}

/// Whether a shard led by `leader` at `term`, after the write that followed
/// the heal went through in `recovered`, got there the one way a healthy
/// group's leadership moves: some member handed a term since `recovered`
/// to placement's broker, and that broker leads. `transfers` holds each
/// placement transfer asked, as the term given up and the broker asked.
fn moved_by_placement(
    recovered: u64,
    term: u64,
    leader: &str,
    placed: &str,
    transfers: &[(u64, String)],
) -> bool {
    term == recovered
        || (leader == placed
            && transfers
                .iter()
                .any(|(from, to)| (recovered..term).contains(from) && to == placed))
}

/// The shipped timers as a member whose clock runs at `rate_ppm` keeps them.
fn timers(rate_ppm: u64) -> RuntimeConfig {
    let at = |d: Duration| Duration::from_micros(d.as_micros() as u64 * 1_000_000 / rate_ppm);
    let shipped = RuntimeConfig::default();
    RuntimeConfig {
        tick: at(shipped.tick),
        heartbeat: at(shipped.heartbeat),
        max_peer_deadline: at(shipped.max_peer_deadline),
        idle_heartbeat: at(shipped.idle_heartbeat),
        idle_after: at(shipped.idle_after),
        election_min: at(shipped.election_min),
        election_max: at(shipped.election_max),
        lease: at(shipped.lease),
        beat_window: at(shipped.beat_window),
        clock_drift_ppm: shipped.clock_drift_ppm,
        log_mark: shipped.log_mark,
        cache_snapshot_every: shipped.cache_snapshot_every,
        cache_log_keep: shipped.cache_log_keep,
        tail_cache_bytes: shipped.tail_cache_bytes,
        append_entries: shipped.append_entries,
        placement: Placement {
            settle: at(shipped.placement.settle),
            led_min: at(shipped.placement.led_min),
            backoff: at(shipped.placement.backoff),
            backoff_cap: at(shipped.placement.backoff_cap),
            ..shipped.placement
        },
        max_elections_at_once: shipped.max_elections_at_once,
        // The simulator runs on one simulated runtime, never group threads.
        group_threads: 0,
        cache_threads: 0,
        commit_hold: at(shipped.commit_hold),
        backup_hold: at(shipped.backup_hold),
        backup_hold_shard_bytes: shipped.backup_hold_shard_bytes,
        backup_hold_broker_bytes: shipped.backup_hold_broker_bytes,
    }
}

impl Sim {
    async fn start(config: &RaftSimConfig, rng: &mut Rng) -> anyhow::Result<Arc<Self>> {
        let count = if rng.percent(50) { 3 } else { 5 };
        let links = Arc::new(Links::default());
        let copies = config.disks != Disks::Off;
        let minted = AtomicU64::new(1);
        let opens = Arc::new(Opens::new(rng.next_u64()));
        let (mut members, mut dirs, mut rates) = (Vec::new(), Vec::new(), Vec::new());
        for member in 0..count {
            let rate = match config.clocks {
                Clocks::Off => 1_000_000,
                Clocks::Bounded => 800_000 + rng.below(400_001),
            };
            let wire = Arc::new(Wire::new(member, links.clone(), rng.fork()));
            let dir = DataDir::new(member);
            let opening = Opening {
                member,
                shards: config.shards,
                rate,
                wire,
                dir: &dir.0,
                copies,
                control_plane: None,
                minted: &minted,
                opens: &opens,
                run: config.disks.power().then_some(config.disks.relaxed()),
                stale_groups: config.stale_group_leader,
                group_fence: config.groups.is_some(),
                durable: config.durable_streams,
            };
            let (opened, _) = open_member(opening).await?;
            members.push(opened);
            dirs.push(dir);
            rates.push(rate);
        }
        links.connect(members.iter().map(|m| m.runtime.clone()).collect());
        let voters: Vec<BTreeSet<MemberId>> = (0..config.shards as usize)
            .map(|shard| members.iter().map(|m| m.copies[shard].clone()).collect())
            .collect();
        for member in &mut members {
            for shard in 0..config.shards {
                serve(member, shard).await?;
                member
                    .runtime
                    .initialize(&key(shard), voters[shard as usize].clone())
                    .await
                    .map_err(|err| anyhow::anyhow!("initialize: {err:?}"))?;
                // Placement names a leader per shard, so the runs include
                // the hand-overs brokers make to follow it.
                member.runtime.prefer(&key(shard), &placed(shard, count));
            }
        }
        // Reads end at the read bound after the broker's read barrier, so a
        // read that missed a record really missed it ([`Sim::confirmed_read`]).
        let mut history = History {
            exact_tails: true,
            ..History::default()
        };
        for shard in 0..config.shards {
            // The stream's level is `Leader`, but a Raft shard acknowledges
            // at commit whatever the level. Checked as `Leader`, a lost
            // acknowledged write and a rewritten tail would pass.
            let spec = ListSpec {
                consistency: Consistency::Quorum,
                base: 0,
            };
            history.lists.insert(list(shard), spec);
        }
        let shipped = RuntimeConfig::default();
        let lease_judged = terms::lease_judged(&rates, shipped.lease, shipped.election_max);
        let sim = Arc::new(Self {
            members: members
                .into_iter()
                .map(|m| RwLock::new(Arc::new(m)))
                .collect(),
            dirs,
            rates,
            links,
            shards: config.shards,
            disks: config.disks,
            stale_read: config.stale_read,
            groups: config.groups,
            stale_groups: config.stale_group_leader,
            forget_claims: config.forget_claims_mid_term,
            durable: config.durable_streams,
            deposed_polls: AtomicUsize::new(0),
            begun: Instant::now(),
            history: Mutex::new(history),
            findings: Mutex::new(Vec::new()),
            deliveries: Mutex::new(Vec::new()),
            terms_led: AtomicUsize::new(0),
            led: Mutex::new(BTreeMap::new()),
            opens,
            lease_judged,
            leases: AtomicUsize::new(0),
            terms_seen: Mutex::new(BTreeMap::new()),
            committed_terms: Mutex::new(BTreeMap::new()),
            final_log_read: Mutex::new(BTreeMap::new()),
            opens_before_final_log: Mutex::new(BTreeMap::new()),
            recovered: Mutex::new(BTreeMap::new()),
            phase: Mutex::new("starting"),
            next_value: AtomicU64::new(1),
            next_process: AtomicUsize::new(0),
            starts: (0..count).map(|_| AtomicU64::new(1)).collect(),
            minted,
            control_plane: Mutex::new(vec![None; count]),
            credit: Mutex::new(BTreeMap::new()),
            flushed: Mutex::new(BTreeMap::new()),
            saves: Mutex::new(Vec::new()),
            closed: Mutex::new(BTreeMap::new()),
            power: Mutex::new(PowerCounts::default()),
        });
        sim.opens.watch(&sim);
        Ok(sim)
    }

    /// The member running as `member` now.
    fn at(&self, member: usize) -> Arc<Member> {
        self.members[member].read().clone()
    }

    fn now(&self) -> u64 {
        self.begun.elapsed().as_nanos() as u64
    }

    fn finding(&self, text: String) {
        let mut findings = self.findings.lock();
        if !findings.contains(&text) {
            findings.push(text);
        }
    }

    fn fault(&self, what: String) {
        let at = self.now();
        self.history.lock().faults.push(FaultEvent { at, what });
    }

    /// The member that says it leads `shard` at the highest term and has
    /// opened it. A deposed leader cut off from the rest still says it
    /// leads, at an older term.
    fn leader(&self, shard: u32) -> Option<usize> {
        let key = key(shard);
        (0..self.members.len())
            .filter_map(|member| {
                let at = self.at(member);
                let status = at.runtime.status(&key)?;
                let leads = status.role == Role::Leader
                    && at
                        .engine
                        .shard(&key)
                        .and_then(|raft| raft.open_term())
                        .is_some();
                leads.then_some((status.term, member))
            })
            .max()
            .map(|(_, member)| member)
    }

    /// A member that still leads `shard` in an older term than `leader`.
    fn deposed(&self, shard: u32) -> Option<usize> {
        let key = key(shard);
        let leader = self.leader(shard)?;
        (0..self.members.len()).find(|&member| {
            let at = self.at(member);
            member != leader
                && at
                    .runtime
                    .status(&key)
                    .is_some_and(|s| s.role == Role::Leader)
                && at
                    .engine
                    .shard(&key)
                    .and_then(|raft| raft.open_term())
                    .is_some()
        })
    }

    /// Each member's role, term and whether it has `shard` open, for a
    /// finding that has no leader to name.
    fn roles(&self, shard: u32) -> String {
        let key = key(shard);
        let members: Vec<String> = (0..self.members.len())
            .map(|member| {
                let at = self.at(member);
                match at.runtime.status(&key) {
                    Some(status) => format!(
                        "{} {:?} term {} open {:?}",
                        name(member),
                        status.role,
                        status.term,
                        at.engine.shard(&key).and_then(|raft| raft.open_term())
                    ),
                    None => format!("{} no group", name(member)),
                }
            })
            .collect();
        format!("{}: {}", list(shard), members.join(", "))
    }

    /// Publish a fresh value to `shard` on `member` and record how it ended.
    /// Every error is recorded as unknown: a refused batch may still commit.
    async fn append(&self, process: usize, member: usize, shard: u32) -> bool {
        let value = self.next_value.fetch_add(1, Ordering::Relaxed);
        let at = self.at(member);
        let invoke = self.now();
        let payload = Bytes::from(value.to_le_bytes().to_vec());
        let key = key(shard);
        // A relaxed run's streams are `Quorum` on `Periodic`: answered once
        // a majority has written the batch. Otherwise at the commit, which
        // the checker takes every acknowledged append to be (#2514).
        let (ack, answer) = if self.disks.relaxed() {
            (AckAt::Written, AnswerAt::Majority)
        } else {
            (AckAt::Flushed, AnswerAt::Commit)
        };
        self.check_serving(shard);
        // The term the member leads in, as the broker's admission reads it.
        let raft = at.engine.shard(&key);
        let term = raft.as_ref().and_then(|raft| raft.open_term());
        if let Some(term) = term {
            self.opens.serving(at.run, member, &key, term);
        }
        let proposed = raft.map(|raft| {
            raft.publish(
                &at.broker,
                &at.streams[shard as usize],
                term,
                vec![payload],
                ack,
                answer,
                ANSWER,
            )
        });
        let outcome = match proposed {
            Some(Ok(proposed)) => match proposed.complete().await {
                // A member whose power went out answers no one.
                Ok(_) if self.disks.power() && at.down.is_cancelled() => AppendOutcome::Info,
                Ok(done) => {
                    if let Some(&closed) = self.closed.lock().get(&shard)
                        && invoke > closed
                    {
                        self.finding(format!(
                            "{}: {} acknowledged a write after a majority of its voters \
                             rotated",
                            list(shard),
                            name(member)
                        ));
                    }
                    let offset = done.offsets.map(|(first, _)| first);
                    self.acknowledged(&at, member, shard, value, offset).await;
                    AppendOutcome::Ok { offset }
                }
                Err(_) => AppendOutcome::Info,
            },
            // No member here refuses as a failed proposal would.
            Some(Err(_)) | None => AppendOutcome::Info,
        };
        self.history.lock().ops.push(Op {
            process,
            invoke,
            complete: self.now(),
            action: Action::Append {
                list: list(shard),
                value,
                outcome,
            },
        });
        matches!(outcome, AppendOutcome::Ok { .. })
    }

    /// An acknowledged record is committed, so the member that acknowledged
    /// it holds it at its offset, below its read bound, and a majority holds
    /// the same record on disk.
    async fn acknowledged(
        &self,
        at: &Member,
        member: usize,
        shard: u32,
        value: u64,
        offset: Option<u64>,
    ) {
        let Some(offset) = offset else {
            self.finding(format!(
                "{}: {} acknowledged a write without an offset",
                list(shard),
                name(member)
            ));
            return;
        };
        let key = key(shard);
        // A member stopped since it answered has closed its log.
        let stopped = at.down.is_cancelled();
        let bound = at.engine.shard(&key).map_or(0, |raft| raft.read_bound());
        // Answered on a written majority, a record may be neither committed
        // nor flushed yet. Only the leader's own log must hold it.
        let relaxed = self.disks.relaxed();
        if bound <= offset && !stopped && !relaxed {
            self.finding(format!(
                "{}: {} acknowledged offset {offset} with its read bound at {bound}",
                list(shard),
                name(member)
            ));
        }
        let Some(record) = record_in(at, shard, offset).await else {
            if at.down.is_cancelled() {
                return;
            }
            self.finding(format!(
                "{}: {} acknowledged offset {offset}, which its log does not hold",
                list(shard),
                name(member)
            ));
            return;
        };
        if record.mark != RecordMark::None || decode(&record.payload) != value {
            self.finding(format!(
                "{}: {} acknowledged value {value} at offset {offset}, where its log holds \
                 something else",
                list(shard),
                name(member)
            ));
        }
        if relaxed {
            return;
        }
        let holders = self.holders(shard, offset, &record).await;
        if holders < self.majority() {
            self.finding(format!(
                "{}: {} acknowledged offset {offset}, which only {holders} of {} members hold \
                 flushed",
                list(shard),
                name(member),
                self.members.len()
            ));
        }
    }

    fn majority(&self) -> usize {
        self.members.len() / 2 + 1
    }

    /// How many members hold `record` at `offset` of `shard` and have
    /// flushed past it, read from each member's log. A member whose copy
    /// is stopped or was replaced counts for what it was credited with.
    async fn holders(&self, shard: u32, offset: u64, record: &Held) -> usize {
        let key = key(shard);
        let mut members = Vec::new();
        for member in 0..self.members.len() {
            if credited(self.credit.lock().get(&(member, shard)), offset, record) {
                let point = LogPoint {
                    term: 0,
                    index: Index::new(offset),
                };
                members.push((Some(point), Some(record.clone())));
                continue;
            }
            let at = self.at(member);
            // Status first: a record read after it is still the one that was
            // flushed, unless it was truncated, and only uncommitted records are.
            // A member just started reports nothing flushed until it hears
            // from a leader, though its log holds what it fsynced before.
            let flushed = at
                .runtime
                .status(&key)
                .and_then(|status| status.flushed)
                .or_else(|| {
                    let durable = at.logs[shard as usize].durable_offset();
                    let index = durable.checked_sub(1)?;
                    Some(LogPoint {
                        term: 0,
                        index: Index::new(index),
                    })
                });
            members.push((flushed, record_in(&at, shard, offset).await));
        }
        holders(record, offset, &members)
    }

    /// A live subscriber on `member`'s broker. Only the member that leads
    /// has publishers, so this sees what it fans out while it leads. A
    /// record it is handed is committed: below the member's read bound then,
    /// and in the log for good (checked against the final read). When the
    /// member restarts it subscribes to the new one.
    async fn subscriber(self: Arc<Self>, member: usize, shard: u32, stop: CancellationToken) {
        loop {
            let at = self.at(member);
            self.subscribe(&at, member, shard, &stop).await;
            if stop.is_cancelled() || !at.down.is_cancelled() {
                return;
            }
            while Arc::ptr_eq(&self.at(member), &at) {
                tokio::select! {
                    () = stop.cancelled() => return,
                    () = tokio::time::sleep(Duration::from_millis(100)) => {}
                }
            }
        }
    }

    /// [`Self::subscriber`] on one start of `member`, until it stops.
    async fn subscribe(&self, at: &Member, member: usize, shard: u32, stop: &CancellationToken) {
        let stream = stream(shard);
        let subscribed = at.broker.subscribe(TENANT, NAMESPACE, &stream, 0);
        let Ok(subscription) = subscribed.await else {
            if !at.down.is_cancelled() {
                self.finding(format!(
                    "{}: {} refused a subscriber",
                    list(shard),
                    name(member)
                ));
            }
            return;
        };
        let (mut receiver, _guard) = subscription.into_parts();
        let key = key(shard);
        let mut next = 0;
        loop {
            let envelope = tokio::select! {
                biased;
                envelope = receiver.recv() => envelope,
                () = stop.cancelled() => return,
                () = at.down.cancelled() => return,
            };
            let Some(envelope) = envelope else { return };
            let Some(base) = envelope.base_offset() else {
                self.finding(format!(
                    "{}: {} delivered a batch without an offset",
                    list(shard),
                    name(member)
                ));
                continue;
            };
            let bound = at.engine.shard(&key).map_or(0, |raft| raft.read_bound());
            for (offset, payload) in (base..).zip(envelope.payloads()) {
                if offset < next {
                    self.finding(format!(
                        "{}: {} delivered offset {offset} after offset {}",
                        list(shard),
                        name(member),
                        next - 1
                    ));
                }
                next = offset + 1;
                if bound <= offset {
                    self.finding(format!(
                        "{}: {} delivered offset {offset} with its read bound at {bound}",
                        list(shard),
                        name(member)
                    ));
                }
                self.deliveries.lock().push(Delivery {
                    at: self.now(),
                    member,
                    list: list(shard),
                    offset,
                    value: decode(payload),
                });
            }
        }
    }

    /// No two members pass the leader lease check for `shard` at once
    /// (`AtMostOneServing`). One that passes may acknowledge a write on its
    /// own log and serve a read with no round. Read with no await in
    /// between, so nothing moves under it.
    fn check_serving(&self, shard: u32) {
        if !self.lease_judged {
            return;
        }
        let key = key(shard);
        let serving: Vec<usize> = (0..self.members.len())
            .filter(|member| {
                let at = self.at(*member);
                // A member whose power is out answers no one.
                !at.down.is_cancelled()
                    && at.runtime.status(&key).is_some_and(|status| {
                        status.role == Role::Leader
                            && at
                                .engine
                                .shard(&key)
                                .is_some_and(|raft| raft.admit_local_ack(status.term).is_ok())
                    })
            })
            .collect();
        if let Some(finding) = terms::two_serving(shard, &serving) {
            self.finding(finding);
        }
        if !serving.is_empty() {
            self.leases.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Copies agree on the term of every entry below their read bounds.
    /// `final_reads` compares the values a client sees; this compares what
    /// is under them, blank and membership entries included.
    async fn check_terms_agree(&self, shard: u32, running: &[usize]) {
        let mut logs = Vec::new();
        for &member in running {
            let at = self.at(member);
            let Some(bound) = at.engine.shard(&key(shard)).map(|raft| raft.read_bound()) else {
                continue;
            };
            let records = match records_below(member, &at, shard, bound).await {
                Ok(records) => records,
                Err(finding) => {
                    self.finding(finding);
                    continue;
                }
            };
            let log = records
                .into_iter()
                .map(|(offset, held)| (offset, held.generation))
                .collect();
            logs.push((member, log));
        }
        if let Some(finding) = terms::disagreement(shard, &logs) {
            self.finding(finding);
        }
    }

    /// Shards that went through more terms than the run's faults explain.
    fn burned_terms(&self) -> Vec<String> {
        let faults = self
            .history
            .lock()
            .faults
            .iter()
            .filter(|fault| {
                [
                    "isolate ",
                    "split off ",
                    "power cut ",
                    "wipe ",
                    "restore ",
                    "fail the next flush ",
                ]
                .iter()
                .any(|kind| fault.what.starts_with(kind))
            })
            .count();
        terms::burned(&self.terms_seen.lock(), faults)
    }

    /// Every open was a term Raft elected its broker in, with the blank
    /// entry committed ([`opens::judge`]). Returns how many terms opened.
    fn check_opens(&self) -> usize {
        let opens = self.opens.all();
        let led = self.led.lock().clone();
        let committed = self.committed_terms.lock().clone();
        let read = self.final_log_read.lock().clone();
        let before_read = self.opens_before_final_log.lock().clone();
        let seen = opens::Seen {
            led: &led,
            committed: &committed,
            read: &read,
            before_read: &before_read,
        };
        for finding in self
            .opens
            .early()
            .into_iter()
            .chain(opens::judge(&opens, &seen))
        {
            self.finding(finding);
        }
        let terms: BTreeSet<(u32, u64)> = opens.iter().map(|o| (o.shard, o.term)).collect();
        terms.len()
    }

    /// Every delivered record is in the final log at its offset, and no
    /// offset was delivered as two values ([`deliveries::judge`]).
    fn check_deliveries(&self) {
        let findings = {
            let history = self.history.lock();
            deliveries::judge(&self.deliveries.lock(), &history.final_reads)
        };
        for finding in findings {
            self.finding(finding);
        }
    }

    /// What `member` serves of `shard`: its log below its read bound. `None`
    /// when it refuses reads.
    async fn read(&self, member: usize, shard: u32) -> Option<Vec<Element>> {
        Self::read_below_bound(&self.at(member), shard).await
    }

    /// A read as the broker serves a replay: its read barrier first
    /// (`FollowerReads::before_read`), then the log below the read bound.
    /// The barrier is a lease or a read-index round on a leader, and the
    /// leader's read index on a follower, so the bound then covers every
    /// write acknowledged before the read began. A deposed leader fails it.
    /// `None` when the barrier refuses, or the member stops or loses power
    /// before the read ends.
    async fn confirmed_read(&self, member: usize, shard: u32) -> Option<Vec<Element>> {
        let at = self.at(member);
        let key = key(shard);
        let confirmed = match at.runtime.led_term(&key) {
            // On clocks further apart than the lease is sized for, two
            // leaders can both pass it, so a lease read promises nothing.
            // A round does not lean on the clocks.
            Some(term) if !self.lease_judged => match at.engine.shard(&key) {
                Some(raft) => raft.confirm_read(term).await.is_ok(),
                None => false,
            },
            _ => at.runtime.read_barrier(&key).await.is_ok(),
        };
        if !confirmed {
            return None;
        }
        let read = Self::read_below_bound(&at, shard).await;
        if at.down.is_cancelled() {
            return None;
        }
        read
    }

    /// The read [`RaftSimConfig::stale_read`] asks for: `member`'s log below
    /// its read bound, with no barrier.
    async fn unconfirmed_read(&self, member: usize, shard: u32) {
        let process = self.next_process.fetch_add(1, Ordering::Relaxed);
        let invoke = self.now();
        if let Some(observed) = self.read(member, shard).await {
            self.fault(format!(
                "{} serves a read of {} with no read barrier (process {process})",
                name(member),
                list(shard)
            ));
            self.history.lock().ops.push(Op {
                process,
                invoke,
                complete: self.now(),
                action: Action::Read {
                    list: list(shard),
                    observed,
                },
            });
        }
    }

    /// `at`'s log of `shard` below its read bound, from the first record.
    /// `None` when it refuses reads or the log cannot be read.
    async fn read_below_bound(at: &Member, shard: u32) -> Option<Vec<Element>> {
        let bound = at.engine.shard(&key(shard))?.read_bound();
        let log = &at.logs[shard as usize];
        let (mut elements, mut skipped, mut start) = (Vec::new(), 0, 0);
        while start < bound {
            let range = ReadRange {
                start,
                max_bytes: 1 << 20,
            };
            let page = log.read_range(range).await.ok()?;
            if page.records.is_empty() {
                break;
            }
            for record in page.records {
                start = record.offset + 1;
                if record.offset >= bound {
                    return Some(elements);
                }
                if matches!(record.mark, RecordMark::None) {
                    elements.push(Element {
                        offset: record.offset,
                        value: decode(&record.payload),
                        skipped_before: skipped,
                    });
                    skipped = 0;
                } else {
                    // A blank or membership entry: an offset no read returns.
                    skipped += 1;
                }
            }
        }
        Some(elements)
    }

    async fn writer(self: Arc<Self>, shard: u32, mut rng: Rng, stop: CancellationToken) {
        let process = self.next_process.fetch_add(1, Ordering::Relaxed);
        while !stop.is_cancelled() {
            let pause = Duration::from_millis(5)..Duration::from_millis(60);
            tokio::time::sleep(rng.between(pause.start, pause.end)).await;
            // Mostly the leader, sometimes whoever: a member that does not
            // lead must refuse, not write.
            let member = match self.leader(shard) {
                Some(leader) if !rng.percent(15) => leader,
                _ => rng.below(self.members.len() as u64) as usize,
            };
            self.append(process, member, shard).await;
        }
    }

    /// Reads on a timer. A read refused or stuck behind a barrier for 500 ms
    /// (a deposed leader, a member cut off) is retried soon, so the reads a run records follow its faults and not
    /// where the timer happened to land: a schedule that refused many of
    /// them would otherwise end under the floor in `raft_seeds.rs`.
    async fn reader(self: Arc<Self>, shard: u32, mut rng: Rng, stop: CancellationToken) {
        let process = self.next_process.fetch_add(1, Ordering::Relaxed);
        let mut refused = false;
        while !stop.is_cancelled() {
            let (from, to) = if refused { (10, 50) } else { (50, 400) };
            tokio::time::sleep(rng.between(Duration::from_millis(from), Duration::from_millis(to)))
                .await;
            let member = rng.below(self.members.len() as u64) as usize;
            let invoke = self.now();
            let observed = tokio::time::timeout(
                Duration::from_millis(500),
                self.confirmed_read(member, shard),
            )
            .await
            .ok()
            .flatten();
            refused = observed.is_none();
            if let Some(observed) = observed {
                self.history.lock().ops.push(Op {
                    process,
                    invoke,
                    complete: self.now(),
                    action: Action::Read {
                        list: list(shard),
                        observed,
                    },
                });
            }
        }
    }

    /// Faults until `length` has passed, each healed before the next. In
    /// the disk modes some of them stop a member and replace a directory,
    /// drawn from `disk`, so a seed's link faults stay the same without them.
    async fn nemesis(
        &self,
        mut rng: Rng,
        mut disk: Rng,
        mut change: Rng,
        leader_change: bool,
        length: Duration,
    ) {
        let end = Instant::now() + length;
        let count = self.members.len();
        if leader_change {
            self.change_leader(&mut change).await;
        }

        if self.disks == Disks::WipeMajority {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let majority: Vec<usize> = (0..self.majority()).collect();
            self.replace(&majority, Scope::Shard(0), Replace::Wipe, &mut disk)
                .await;
        }
        let (mut round, mut replaced) = (0, false);
        let mut cuts = Cuts::new(self.disks, &mut disk, end, length);
        while Instant::now() < end {
            round += 1;
            tokio::time::sleep(rng.between(Duration::from_secs(1), Duration::from_secs(4))).await;
            let pick = rng.below(count as u64) as usize;
            if self.disks == Disks::Restore {
                self.save(&mut disk);
            }
            // From the second round on, a run with no disk fault yet takes
            // one, or a seed could pass on link faults alone.
            let due = !replaced && round >= 2;
            if matches!(self.disks, Disks::Wipe | Disks::Restore) && (disk.percent(40) || due) {
                replaced |= self.disk_fault(&mut disk).await;
            } else if let Some(members) = cuts.next(self.members.len(), due, &mut disk) {
                replaced |= self.power_fault(&members, &mut disk).await;
            } else {
                self.link_fault(&mut rng, pick).await;
            }
            tokio::time::sleep(rng.between(Duration::from_secs(2), Duration::from_secs(10))).await;
            self.links.heal();
            self.fault("heal".into());
        }
    }

    /// Isolates a leader once, early, so every seed moves leadership and
    /// the coverage guard keeps its meaning. Drawn from its own rng, so the
    /// random faults after it stay what they were.
    async fn change_leader(&self, rng: &mut Rng) {
        tokio::time::sleep(rng.between(Duration::from_secs(1), Duration::from_secs(4))).await;
        let shard = rng.below(u64::from(self.shards)) as u32;
        let deadline = Instant::now() + Duration::from_secs(10);
        let leader = loop {
            if let Some(leader) = self.leader(shard) {
                break leader;
            }
            if Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        self.links.isolate(leader, self.members.len());
        self.fault(format!(
            "isolate {}, leader of {}, for a new term",
            name(leader),
            list(shard)
        ));
        // Long enough for the rest to elect before the link heals.
        tokio::time::sleep(Duration::from_secs(8)).await;
        if self.stale_read {
            self.unconfirmed_read(leader, shard).await;
        }
        self.links.heal();
        self.fault("heal".into());
    }

    async fn link_fault(&self, rng: &mut Rng, pick: usize) {
        let count = self.members.len();
        {
            match rng.below(4) {
                0 => {
                    self.links.isolate(pick, count);
                    self.fault(format!("isolate {}", name(pick)));
                }
                1 => {
                    // A minority, cut from the rest and joined to each other.
                    let minority: Vec<usize> = (0..count / 2).map(|n| (pick + n) % count).collect();
                    for inside in &minority {
                        for outside in (0..count).filter(|m| !minority.contains(m)) {
                            self.links.cut(*inside, outside);
                            self.links.cut(outside, *inside);
                        }
                    }
                    let names: Vec<_> = minority.iter().map(|m| name(*m)).collect();
                    self.fault(format!("split off {}", names.join(" ")));
                }
                2 => {
                    let other = (pick + 1 + rng.below(count as u64 - 1) as usize) % count;
                    self.links.cut(pick, other);
                    self.fault(format!(
                        "one way: {} cannot reach {}",
                        name(pick),
                        name(other)
                    ));
                }
                _ => {
                    let shard = rng.below(u64::from(self.shards)) as u32;
                    let leader = self.leader(shard).unwrap_or(pick);
                    self.links.isolate(leader, count);
                    self.fault(format!(
                        "isolate {}, leader of {}",
                        name(leader),
                        list(shard)
                    ));
                }
            }
        }
    }

    /// Fail the next flush on one member, half the time on a shard's leader.
    /// Whichever of its logs flushes next is poisoned and its group stops.
    /// The member's other shards carry on.
    async fn fail_a_flush(&self, mut rng: Rng, length: Duration) {
        tokio::time::sleep(rng.between(length / 8, length / 2)).await;
        let pick = rng.below(self.members.len() as u64) as usize;
        let shard = rng.below(u64::from(self.shards)) as u32;
        let member = match self.leader(shard) {
            Some(leader) if rng.percent(50) => leader,
            _ => pick,
        };
        match felix_storage::sim_fs::fail_flush(&self.dirs[member].0, 0) {
            Ok(()) => self.fault(format!("fail the next flush on {}", name(member))),
            Err(err) => self.finding(format!("no flush to fail on {}: {err}", name(member))),
        }
    }

    /// Whether a failed flush stopped `member`'s copy of `shard`.
    fn flush_stopped(&self, member: usize, shard: u32) -> bool {
        self.at(member).logs[shard as usize].is_poisoned()
    }

    /// A copy whose log a failed flush poisoned has stopped: it leads
    /// nothing and serves no read. Nothing else on its member has.
    fn check_stopped_copies(&self) {
        for member in 0..self.members.len() {
            let at = self.at(member);
            for shard in 0..self.shards {
                if !self.flush_stopped(member, shard) {
                    continue;
                }
                self.fault(format!(
                    "{}: a failed flush stopped {}",
                    list(shard),
                    name(member)
                ));
                let role = at.runtime.status(&key(shard)).map(|status| status.role);
                if role != Some(Role::Stopped) {
                    self.finding(format!(
                        "{}: {}'s log is poisoned and its group is {role:?}, not stopped",
                        list(shard),
                        name(member)
                    ));
                }
                if at
                    .engine
                    .shard(&key(shard))
                    .and_then(|raft| raft.open_term())
                    .is_some()
                {
                    self.finding(format!(
                        "{}: {} still has the shard open on a poisoned log",
                        list(shard),
                        name(member)
                    ));
                }
            }
        }
    }

    /// Checked every second of the run, faults or not.
    async fn watch(self: Arc<Self>, stop: CancellationToken) {
        // Keyed by the member's start: a new copy's bound starts over.
        let mut bounds: BTreeMap<(u32, usize, u64), u64> = BTreeMap::new();
        let majority = self.majority();
        while !stop.is_cancelled() {
            for shard in 0..self.shards {
                let key = key(shard);
                for member in 0..self.members.len() {
                    let at = self.at(member);
                    let Some(status) = at.runtime.status(&key) else {
                        continue;
                    };
                    Span::saw(&mut self.terms_seen.lock(), shard, status.term);
                    if status.role == Role::Leader {
                        let (first, led) = {
                            let mut leaders = self.led.lock();
                            let first = *leaders.entry((shard, status.term)).or_insert(member);
                            (first, leaders.len())
                        };
                        self.terms_led.store(led, Ordering::Relaxed);
                        if first != member {
                            self.finding(format!(
                                "{}: {} and {} both led term {}",
                                list(shard),
                                name(first),
                                name(member),
                                status.term
                            ));
                        }
                    }
                    if self.disks != Disks::Off {
                        self.sample_flushed(member, shard, status.flushed);
                    }
                    if member == 0 {
                        self.check_serving(shard);
                    }
                    let Some(bound) = at.engine.shard(&key).map(|raft| raft.read_bound()) else {
                        continue;
                    };
                    let start = self.starts[member].load(Ordering::Relaxed);
                    let before = bounds.insert((shard, member, start), bound).unwrap_or(0);
                    if bound < before {
                        self.finding(format!(
                            "{}: {}'s read bound went back from {before} to {bound}",
                            list(shard),
                            name(member)
                        ));
                    }
                    // A record below the bound is committed, so a majority
                    // holds the same record on disk.
                    let holders = match bound.checked_sub(1) {
                        Some(last) => match record_in(&at, shard, last).await {
                            Some(record) => self.holders(shard, last, &record).await,
                            None if at.down.is_cancelled() => majority,
                            None => 0,
                        },
                        None => majority,
                    };
                    if holders < majority {
                        self.finding(format!(
                            "{}: {} serves up to {bound}, which only {holders} of {} members have \
                             flushed",
                            list(shard),
                            name(member),
                            self.members.len()
                        ));
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Record `member`'s flushed index of `shard`, and drop the credit of a
    /// replaced copy once the new one has flushed as far.
    fn sample_flushed(&self, member: usize, shard: u32, flushed: Option<LogPoint>) {
        let Some(index) = flushed.map(|point| point.index) else {
            return;
        };
        {
            let mut samples = self.flushed.lock();
            let samples = samples.entry((member, shard)).or_default();
            samples.push_back((Instant::now(), index.get()));
            while samples.len() > 30 {
                samples.pop_front();
            }
        }
        let mut credit = self.credit.lock();
        let caught_up = credit
            .get(&(member, shard))
            .is_some_and(|credit| index.get() + 1 >= credit.bound);
        if caught_up && !self.at(member).down.is_cancelled() {
            credit.remove(&(member, shard));
        }
    }

    /// How many entries `member` had flushed of `shard` [`MARK_TRAIL`] ago.
    /// The log mark covers that much, so a copy put back to fewer must not
    /// keep its id.
    fn covered(&self, member: usize, shard: u32) -> u64 {
        let before = Instant::now().checked_sub(MARK_TRAIL);
        let samples = self.flushed.lock();
        let Some(samples) = samples.get(&(member, shard)) else {
            return 0;
        };
        samples
            .iter()
            .rev()
            .find(|(at, _)| before.is_some_and(|before| *at <= before))
            .map_or(0, |(_, index)| index + 1)
    }

    /// Every member's copy of `shard` is a voter, nothing is credited for
    /// a replaced one, and a leader is open. A disk fault waits for this, so
    /// the sweep never replaces a majority's copies of a shard.
    fn healed(&self, shard: u32) -> bool {
        let Some(leader) = self.leader(shard) else {
            return false;
        };
        let held: BTreeSet<MemberId> = (0..self.members.len())
            .map(|member| self.at(member).copies[shard as usize].clone())
            .collect();
        let credited = self.credit.lock().keys().any(|(_, s)| *s == shard);
        !credited && self.at(leader).runtime.voters(&key(shard)) == Some(held)
    }

    /// Save a copy of one member's shard directory or data root.
    fn save(&self, rng: &mut Rng) {
        let member = rng.below(self.members.len() as u64) as usize;
        let scope = if rng.percent(30) {
            Scope::Root
        } else {
            Scope::Shard(rng.below(u64::from(self.shards)) as u32)
        };
        let at = self.at(member);
        if at.down.is_cancelled() {
            return;
        }
        let storage_id = at.root.lock().as_ref().map(CopyRoot::storage_id);
        match sim_fs::save(&self.dirs[member].0, &scope.below()) {
            Ok(saved) => {
                self.saves.lock().push(Save {
                    at: Instant::now(),
                    member,
                    scope,
                    storage_id,
                    saved,
                });
                self.fault(format!("save {}", scope.describe(member)));
            }
            Err(err) => self.finding(format!("could not save {}: {err}", scope.describe(member))),
        }
    }

    /// One wipe or restore, on a member whose shards in scope are healed.
    /// Whether it happened; when it did not, the history says why.
    async fn disk_fault(&self, rng: &mut Rng) -> bool {
        let count = self.members.len() as u64;
        match self.disks {
            Disks::Wipe => {
                let member = rng.below(count) as usize;
                let scope = if rng.percent(30) {
                    Scope::Root
                } else {
                    Scope::Shard(rng.below(u64::from(self.shards)) as u32)
                };
                if !self.wait_healed(scope, member).await {
                    return false;
                }
                self.replace(&[member], scope, Replace::Wipe, rng).await;
                true
            }
            Disks::Restore => {
                let now = Instant::now();
                let eligible: Vec<usize> = {
                    let mut saves = self.saves.lock();
                    saves.retain(|save| {
                        let root = self
                            .at(save.member)
                            .root
                            .lock()
                            .as_ref()
                            .map(CopyRoot::storage_id);
                        root.is_none() || root == save.storage_id
                    });
                    (0..saves.len())
                        .filter(|at| now.duration_since(saves[*at].at) >= RESTORE_AGE)
                        .collect()
                };
                if eligible.is_empty() {
                    self.fault(format!("skip restore: no save {RESTORE_AGE:?} old yet"));
                    return false;
                }
                let pick = eligible[rng.below(eligible.len() as u64) as usize];
                let (scope, member) = {
                    let saves = self.saves.lock();
                    (saves[pick].scope, saves[pick].member)
                };
                if !self.wait_healed(scope, member).await {
                    return false;
                }
                let save = self.saves.lock().remove(pick);
                let replace = Replace::Restore(save.saved);
                self.replace(&[save.member], scope, replace, rng).await;
                true
            }
            _ => false,
        }
    }

    /// Wait up to [`HEAL_WAIT`] for every shard in `scope` to heal, so a disk
    /// fault never replaces a copy the group still needs. Says in the
    /// history when it gives up.
    async fn wait_healed(&self, scope: Scope, member: usize) -> bool {
        let deadline = Instant::now() + HEAL_WAIT;
        loop {
            let unhealed: Vec<u32> = scope
                .shards(self.shards)
                .into_iter()
                .filter(|shard| !self.healed(*shard))
                .collect();
            if unhealed.is_empty() {
                return true;
            }
            if Instant::now() >= deadline {
                let lists: Vec<_> = unhealed.into_iter().map(list).collect();
                self.fault(format!(
                    "skip {}: {} not healed after {HEAL_WAIT:?}",
                    scope.describe(member),
                    lists.join(", ")
                ));
                return false;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Stop `members`, wipe or restore `scope` on each, and start them again
    /// through the restore gate, as an operator would with the brokers down.
    async fn replace(&self, members: &[usize], scope: Scope, replace: Replace, rng: &mut Rng) {
        let mut covered: Vec<Vec<u64>> = Vec::new();
        for &member in members {
            let at = self.at(member);
            covered.push(
                (0..self.shards)
                    .map(|shard| self.covered(member, shard))
                    .collect(),
            );
            // A follower can flush and ack a record before it learns that
            // record is committed, so the credit follows what it flushed,
            // not its read bound. Sampled before the runtime stops, read after.
            let reported: Vec<Option<LogPoint>> = (0..self.shards)
                .map(|shard| at.runtime.status(&key(shard)).and_then(|s| s.flushed))
                .collect();
            self.links.set_down(member, true);
            at.down.cancel();
            at.runtime.shutdown().await;
            for shard in 0..self.shards {
                let log = &at.logs[shard as usize];
                let bound = flushed_bound(reported[shard as usize], log.durable_offset());
                let records = match records_below(member, &at, shard, bound).await {
                    Ok(records) => records,
                    Err(finding) => {
                        self.finding(finding);
                        continue;
                    }
                };
                let mut credit = self.credit.lock();
                let held = credit.entry((member, shard)).or_default();
                held.bound = held.bound.max(bound);
                held.records.extend(records);
            }
            for log in &at.logs {
                let _ = log.close().await;
            }
            drop(at.root.lock().take());
        }
        for &member in members {
            let root = &self.dirs[member].0;
            let (done, what) = match &replace {
                Replace::Wipe => (sim_fs::wipe(root, &scope.below()), "wipe"),
                Replace::Restore(saved) => {
                    (sim_fs::restore(root, &scope.below(), saved), "restore")
                }
                Replace::PowerCut(_) => unreachable!("power cuts go through power_fault"),
            };
            match done {
                Ok(()) => self.fault(format!("{what} {}", scope.describe(member))),
                Err(err) => self.finding(format!(
                    "could not {what} {}: {err}",
                    scope.describe(member)
                )),
            }
        }
        tokio::time::sleep(rng.between(Duration::from_secs(1), Duration::from_secs(4))).await;
        for (&member, covered) in members.iter().zip(covered) {
            self.reopen(member, scope, &replace, &covered, rng).await;
        }
    }

    /// Cut the power of `members`: of one inside its next append, of several
    /// in one instant. Each starts again on what its disk kept. Waits first
    /// for every shard to heal, so a cut never takes a copy a shard still
    /// needs. Whether it cut.
    async fn power_fault(&self, members: &[usize], rng: &mut Rng) -> bool {
        if !self.wait_healed(Scope::Root, members[0]).await {
            return false;
        }
        let cuts = match *members {
            [member] => vec![self.cut_one(member, rng).await],
            _ => {
                // No await until every device is fixed: it is one instant.
                let cuts = members.iter().map(|m| self.cut_now(*m, rng)).collect();
                let names: Vec<_> = members.iter().map(|m| name(*m)).collect();
                self.fault(format!("power cut {} together", names.join(" ")));
                self.power.lock().together += 1;
                cuts
            }
        };
        if self.disks.relaxed() && members.len() >= self.majority() {
            let now = self.now();
            self.closed
                .lock()
                .extend((0..self.shards).map(|shard| (shard, now)));
            self.fault("a majority of every shard's voters lost power on a relaxed run".into());
        }
        let mut stopped = Vec::new();
        for (&member, cut) in members.iter().zip(cuts) {
            stopped.push(self.stop_cut(member, cut).await);
        }
        tokio::time::sleep(rng.between(Duration::from_secs(1), Duration::from_secs(4))).await;
        let covered = vec![0; self.shards as usize];
        for (&member, cut) in members.iter().zip(stopped) {
            let replace = Replace::PowerCut(cut);
            self.reopen(member, Scope::Root, &replace, &covered, rng)
                .await;
        }
        true
    }

    /// Cut `member`'s power now. Its peers hear nothing from it after.
    fn cut_now(&self, member: usize, rng: &mut Rng) -> Cut {
        let at = self.at(member);
        let durable = at.logs.iter().map(FrameStore::durable_offset).collect();
        if let Err(err) = sim_fs::cut_power(&self.dirs[member].0, rng.below(u64::MAX)) {
            self.finding(format!("could not cut {}'s power: {err}", name(member)));
        }
        self.links.set_down(member, true);
        at.down.cancel();
        Cut {
            durable,
            torn: None,
            repaired_before: 0,
            opened_before: 0,
        }
    }

    /// Cut `member`'s power inside its next append to a log segment, or
    /// after [`APPEND_WITHIN`] with none in flight.
    async fn cut_one(&self, member: usize, rng: &mut Rng) -> Cut {
        let at = self.at(member);
        let seed = rng.below(u64::MAX);
        let fired = CancellationToken::new();
        let slot = Arc::new(Mutex::new(None));
        let on_cut = {
            let (links, down, logs) = (self.links.clone(), at.down.clone(), at.logs.clone());
            let (fired, slot) = (fired.clone(), slot.clone());
            // Inside the member's write: stop it before it runs on.
            move |segment: &Path, from: u64| {
                let durable: Vec<u64> = logs.iter().map(FrameStore::durable_offset).collect();
                links.set_down(member, true);
                down.cancel();
                *slot.lock() = Some((segment.to_path_buf(), from, durable));
                fired.cancel();
            }
        };
        if let Err(err) = sim_fs::arm_power_cut(&self.dirs[member].0, seed, on_cut) {
            self.finding(format!("could not arm {}'s power cut: {err}", name(member)));
        }
        tokio::select! {
            biased;
            () = fired.cancelled() => {}
            () = tokio::time::sleep(APPEND_WITHIN) => {}
        }
        let taken = slot.lock().take();
        match taken {
            Some((segment, from, durable)) => {
                self.fault(format!(
                    "power cut {} inside an append to {}",
                    name(member),
                    segment.display()
                ));
                Cut {
                    durable,
                    torn: Some((segment, from)),
                    repaired_before: 0,
                    opened_before: 0,
                }
            }
            None => {
                self.fault(format!(
                    "power cut {} with no append in flight",
                    name(member)
                ));
                self.cut_now(member, rng)
            }
        }
    }

    /// Stop a member whose power was cut, credit each copy with what it had
    /// flushed, and put its disk back to what the device kept.
    async fn stop_cut(&self, member: usize, mut cut: Cut) -> Cut {
        let at = self.at(member);
        at.runtime.shutdown().await;
        for shard in 0..self.shards {
            let bound = cut.durable[shard as usize];
            let records = match records_below(member, &at, shard, bound).await {
                Ok(records) => records,
                Err(finding) => {
                    self.finding(finding);
                    continue;
                }
            };
            let mut credit = self.credit.lock();
            let held = credit.entry((member, shard)).or_default();
            held.bound = held.bound.max(bound);
            held.records.extend(records);
        }
        for log in &at.logs {
            let _ = log.close().await;
        }
        drop(at.root.lock().take());
        let root = &self.dirs[member].0;
        match sim_fs::reboot(root) {
            Ok(true) => {}
            Ok(false) => self.finding(format!("{}'s power cut never went off", name(member))),
            Err(err) => self.finding(format!("could not reboot {}: {err}", name(member))),
        }
        // A segment whose name did not survive, or that holds nothing past
        // the whole records of the append, leaves recovery nothing to repair.
        cut.torn = cut.torn.filter(|(segment, from)| {
            let len = sim_fs::file_len(root, segment).ok().flatten();
            crate::power::needs_repair(len, *from)
        });
        let mut power = self.power.lock();
        power.cuts += 1;
        if let Some((segment, _)) = &cut.torn {
            power.torn += 1;
            drop(power);
            self.fault(format!(
                "{}'s {} came back with a torn tail",
                name(member),
                segment.display()
            ));
        }
        cut.repaired_before = sim_fs::torn_tails_repaired(root).map_or(0, |t| t.len());
        cut.opened_before = sim_fs::segments_opened(root).map_or(0, |o| o.len());
        cut
    }

    /// Start `member` again after a disk fault and check what its copies
    /// did: a wiped one rotates, a restored one rotates unless it holds all
    /// its log mark covers, and one the fault did not touch keeps its id.
    async fn reopen(
        &self,
        member: usize,
        scope: Scope,
        replace: &Replace,
        covered: &[u64],
        rng: &mut Rng,
    ) {
        self.starts[member].fetch_add(1, Ordering::Relaxed);
        let control_plane = self.control_plane.lock()[member];
        let opening = Opening {
            member,
            shards: self.shards,
            rate: self.rates[member],
            wire: Arc::new(Wire::new(member, self.links.clone(), rng.fork())),
            dir: &self.dirs[member].0,
            copies: true,
            control_plane,
            minted: &self.minted,
            opens: &self.opens,
            run: self.disks.power().then_some(self.disks.relaxed()),
            stale_groups: self.stale_groups,
            group_fence: self.groups.is_some(),
            durable: self.durable,
        };
        let (mut opened, rotations) = match open_member(opening).await {
            Ok(opened) => opened,
            Err(err) => {
                self.finding(format!("{} did not start again: {err:#}", name(member)));
                return;
            }
        };
        for shard in 0..self.shards {
            if let Err(err) = serve(&mut opened, shard).await {
                self.finding(format!(
                    "{}: {} did not serve: {err:#}",
                    list(shard),
                    name(member)
                ));
            }
            let placed = name(shard as usize % self.members.len());
            opened.runtime.prefer(&key(shard), &placed);
        }
        // Registered again under a new storage id, the control plane holds
        // no copy for it.
        let storage_id = opened.root.lock().as_ref().map(CopyRoot::storage_id);
        {
            let mut held = self.control_plane.lock();
            if held[member].is_some_and(|copy| Some(copy.storage_id) != storage_id) {
                held[member] = None;
            }
        }
        let runtime = opened.runtime.clone();
        // How many entries each log holds as it opens.
        let mut held = Vec::new();
        for log in &opened.logs {
            held.push(log.tail_offset().await.unwrap_or(0));
        }
        if let Replace::PowerCut(cut) = replace {
            self.check_power_cut(member, cut, &opened, &rotations).await;
        }
        *self.members[member].write() = Arc::new(opened);
        self.flushed.lock().retain(|(m, _), _| *m != member);
        self.links.replace(member, runtime);
        self.links.set_down(member, false);
        let touched = scope.shards(self.shards);
        for (shard, rotation) in (0..self.shards).zip(rotations) {
            let at = shard as usize;
            let relaxed = self.disks.relaxed();
            let finding = match (touched.contains(&shard), replace, &rotation) {
                (_, Replace::PowerCut(_), None) if relaxed => {
                    Some("kept its copy id after a power cut of a relaxed run".into())
                }
                (_, Replace::PowerCut(_), Some(rotation)) if !relaxed => Some(format!(
                    "rotated its copy ({:?}) after a power cut of a run that answered only \
                     synced writes",
                    rotation.reason
                )),
                (_, Replace::PowerCut(_), _) => None,
                (true, Replace::Wipe, None) => Some("kept its copy id on a wiped directory".into()),
                (true, Replace::Restore(_), None) if held[at] < covered[at] => Some(format!(
                    "kept its copy id on a directory put back to {} entries, below the {} its \
                     log mark covered",
                    held[at], covered[at]
                )),
                (false, _, Some(rotation)) => Some(format!(
                    "rotated its copy ({:?}) on a restart that left its directory alone",
                    rotation.reason
                )),
                _ => None,
            };
            if let Some(finding) = finding {
                self.finding(format!("{}: {} {finding}", list(shard), name(member)));
            }
            match rotation {
                Some(rotation) => {
                    if matches!(replace, Replace::PowerCut(_)) {
                        self.power.lock().rotated += 1;
                    }
                    self.fault(format!(
                        "{}: {} rotated its copy ({:?})",
                        list(shard),
                        name(member),
                        rotation.reason
                    ));
                }
                // It holds its records again.
                None => {
                    self.credit.lock().remove(&(member, shard));
                }
            }
        }
    }

    /// What a member that lost power came back with. A copy that kept its
    /// id holds every record it had flushed, so its log never answered a
    /// write before the write was on the device. A torn append that
    /// recovery opened again was repaired.
    async fn check_power_cut(
        &self,
        member: usize,
        cut: &Cut,
        opened: &Member,
        rotations: &[Option<Rotation>],
    ) {
        for (shard, rotation) in (0..self.shards).zip(rotations) {
            if rotation.is_some() {
                continue;
            }
            let Some((bound, credited)) = self
                .credit
                .lock()
                .get(&(member, shard))
                .map(|credit| (credit.bound, credit.records.clone()))
            else {
                continue;
            };
            let kept = match records_below(member, opened, shard, bound).await {
                Ok(kept) => kept,
                Err(finding) => {
                    self.finding(finding);
                    continue;
                }
            };
            let lost = credited
                .iter()
                .find(|(offset, record)| kept.get(offset) != Some(record));
            if let Some((offset, _)) = lost {
                self.finding(format!(
                    "{}: {} lost offset {offset} in a power cut, which it had flushed ({} of {} \
                     flushed records kept)",
                    list(shard),
                    name(member),
                    credited
                        .iter()
                        .filter(|(o, r)| kept.get(o) == Some(r))
                        .count(),
                    credited.len()
                ));
            }
        }
        let Some((segment, _)) = &cut.torn else {
            return;
        };
        // A rotated copy starts an empty log; the torn one is kept aside.
        let rotated = (0..self.shards)
            .zip(rotations)
            .any(|(shard, rotation)| rotation.is_some() && segment.starts_with(shard_dir(shard)));
        if rotated {
            return;
        }
        let root = &self.dirs[member].0;
        let opens = sim_fs::segments_opened(root).unwrap_or_default();
        if !opens
            .get(cut.opened_before..)
            .is_some_and(|o| o.contains(segment))
        {
            return;
        }
        let repairs = sim_fs::torn_tails_repaired(root).unwrap_or_default();
        if repairs
            .get(cut.repaired_before..)
            .is_some_and(|r| r.contains(segment))
        {
            self.power.lock().repaired += 1;
        } else {
            self.finding(format!(
                "{} opened {} again after a power cut tore it and did not repair its tail",
                name(member),
                segment.display()
            ));
        }
    }

    /// The control plane, in the disk modes. Each second it hears every
    /// running member's root sequence, as a heartbeat carries it, and tells
    /// each shard's leader a target naming the member each broker holds
    /// now, which the leader asks the brokers for.
    async fn control_plane(self: Arc<Self>, stop: CancellationToken) {
        let brokers: Vec<String> = (0..self.members.len()).map(name).collect();
        let mut told: BTreeMap<u32, (BTreeSet<MemberId>, u64)> = BTreeMap::new();
        while !stop.is_cancelled() {
            tokio::time::sleep(Duration::from_secs(1)).await;
            for member in 0..self.members.len() {
                let at = self.at(member);
                if at.down.is_cancelled() {
                    continue;
                }
                let report = at
                    .root
                    .lock()
                    .as_ref()
                    .map(|root| RootReport::of(root.mark_log()));
                if let Some(report) = report {
                    self.control_plane.lock()[member] = Some(ControlPlaneCopy {
                        storage_id: report.storage_id,
                        sequence: report.sequence,
                    });
                }
            }
            for shard in 0..self.shards {
                let Some(leader) = self.leader(shard) else {
                    continue;
                };
                let (at, key) = (self.at(leader), key(shard));
                let Some(term) = at.runtime.status(&key).map(|status| status.term) else {
                    continue;
                };
                let asked = at.runtime.target_members(
                    &key,
                    brokers.iter().map(String::as_str),
                    Duration::from_secs(1),
                );
                let Ok(members) = asked.await else { continue };
                if at.runtime.voters(&key).as_ref() == Some(&members) {
                    continue;
                }
                let (held, counter) = told.entry(shard).or_insert_with(|| (BTreeSet::new(), 0));
                if *held != members {
                    *held = members.clone();
                    *counter += 1;
                }
                let version = TargetVersion {
                    incarnation: 0,
                    counter: *counter,
                };
                let target = Target {
                    voters: members,
                    version,
                };
                at.runtime.retarget(&key, target, term);
            }
        }
    }

    /// Whether a relaxed cut of a majority closed `shard`.
    fn is_closed(&self, shard: u32) -> bool {
        self.closed.lock().contains_key(&shard)
    }

    /// With no fault since `recover` wrote through a leader, the only thing
    /// that moves a shard's leadership is that leader handing it to the
    /// broker placement names, once that broker's member has caught up and
    /// settled (`docs/per-shard-raft.md`, "Leaders follow placement"). A
    /// later term led by anyone else, or reached without a hand-over, was
    /// an election in a healthy group (#2990).
    fn check_moved_since_recovery(&self, shard: u32, leader: Option<usize>) {
        let Some(recovered) = self.recovered.lock().get(&shard).copied() else {
            return;
        };
        let Some(leader) = leader else {
            return;
        };
        let Some(term) = self.at(leader).runtime.status(&key(shard)).map(|s| s.term) else {
            return;
        };
        let placed = placed(shard, self.members.len());
        let transfers: Vec<(u64, String)> = (0..self.members.len())
            .flat_map(|member| self.at(member).runtime.placed_transfers(&key(shard)))
            .collect();
        if !moved_by_placement(recovered, term, &name(leader), &placed, &transfers) {
            self.finding(format!(
                "{}: {} leads term {term}, and the write after the heal went through in \
                 term {recovered}: with no fault since, only a hand-over to placement's \
                 {placed} moves the leadership",
                list(shard),
                name(leader)
            ));
        }
    }

    /// After the heal every shard gets an open leader that acknowledges a
    /// write.
    async fn recover(&self) {
        let process = self.next_process.fetch_add(1, Ordering::Relaxed);
        for shard in 0..self.shards {
            if self.is_closed(shard) {
                continue;
            }
            let deadline = Instant::now() + RECOVERY;
            let mut written = false;
            while !written && Instant::now() < deadline {
                if let Some(leader) = self.leader(shard) {
                    let term = self.at(leader).runtime.status(&key(shard)).map(|s| s.term);
                    written = self.append(process, leader, shard).await;
                    if written && let Some(term) = term {
                        self.recovered.lock().insert(shard, term);
                    }
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            if !written {
                self.finding(format!(
                    "{}: no leader acknowledged a write within {RECOVERY:?} of the heal",
                    list(shard)
                ));
            }
        }
    }

    /// The leader's committed terms and, per member, what its whole log holds,
    /// for `opens::judge`. A log that cannot be read to its end is a finding,
    /// and the shard is left unjudged: a short log would read as a missing
    /// term.
    ///
    /// The members keep running until the run ends, and a placement
    /// hand-over can open a later term after this read (#3126). So the opens
    /// are counted here, with the bound and the term and no await between
    /// them and the leader's choice, and only those are judged against this
    /// log. The members' commit state goes with their groups at shutdown, so
    /// the read cannot wait for that instead.
    async fn record_final_log(&self, shard: u32, leader: usize) {
        let at = self.at(leader);
        let opens_before = self.opens.len();
        let bound = at
            .engine
            .shard(&key(shard))
            .map_or(0, |raft| raft.read_bound());
        let term = at.runtime.status(&key(shard)).map_or(0, |s| s.term);
        let terms = match records_below(leader, &at, shard, bound).await {
            Ok(records) => records
                .into_values()
                .filter_map(|held| held.generation.and_then(term_of_generation))
                .collect(),
            Err(finding) => return self.finding(finding),
        };
        let mut holders: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        let mut logs = Vec::new();
        for member in 0..self.members.len() {
            let records = match records_below(member, &self.at(member), shard, u64::MAX).await {
                Ok(records) => records,
                Err(finding) => return self.finding(finding),
            };
            let last = records.last_key_value().map(|(offset, held)| {
                let term = held.generation.and_then(term_of_generation).unwrap_or(0);
                (term, *offset)
            });
            let held: BTreeSet<u64> = records
                .into_values()
                .filter_map(|held| held.generation.and_then(term_of_generation))
                .collect();
            for term in held {
                holders.entry(term).or_default().push(member);
            }
            logs.push(opens::MemberLog {
                member,
                last,
                leader: self.leader(shard) == Some(member),
            });
        }
        self.committed_terms.lock().insert(shard, terms);
        self.opens_before_final_log
            .lock()
            .insert(shard, opens_before);
        let read = opens::Read {
            from: leader,
            term,
            holders,
            logs,
        };
        self.final_log_read.lock().insert(shard, read);
    }

    /// With the writers stopped: no member refuses a read and every member
    /// serves the same records. The leader's read is the list's final read.
    async fn final_reads(&self) {
        for shard in 0..self.shards {
            // Nothing serves it, and what it held is not all on any voter.
            if self.is_closed(shard) {
                self.history.lock().unread_lists.insert(list(shard));
                self.fault(format!("{}: closed until a re-form", list(shard)));
                continue;
            }
            let deadline = Instant::now() + RECOVERY;
            let mut reads = Vec::new();
            // A copy stopped by a failed flush serves nothing and is not
            // compared. A majority is still running, or `recover` failed.
            let running: Vec<usize> = (0..self.members.len())
                .filter(|member| !self.flush_stopped(*member, shard))
                .collect();
            let Some(&first) = running.first() else {
                self.history.lock().unread_lists.insert(list(shard));
                self.finding(format!("{}: every copy has stopped", list(shard)));
                continue;
            };
            loop {
                reads.clear();
                for member in 0..self.members.len() {
                    reads.push(self.read(member, shard).await);
                }
                let same = running
                    .iter()
                    .all(|member| reads[*member].is_some() && reads[*member] == reads[running[0]]);
                if (same && self.leader(shard).is_some()) || Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            for (member, read) in running.iter().map(|member| (*member, &reads[*member])) {
                match read {
                    // Its flush failed while the reads were taken.
                    None if self.flush_stopped(member, shard) => {}
                    None => self.finding(format!(
                        "{}: {} still refuses reads {RECOVERY:?} after the heal",
                        list(shard),
                        name(member)
                    )),
                    Some(read) if Some(read) != reads[first].as_ref() => self.finding(format!(
                        "{}: {} serves {} records and {} serves {}, or not the same ones",
                        list(shard),
                        name(member),
                        read.len(),
                        name(first),
                        reads[first].as_ref().map_or(0, Vec::len)
                    )),
                    Some(_) => {}
                }
            }
            self.check_terms_agree(shard, &running).await;
            let leader = self.leader(shard);
            self.check_moved_since_recovery(shard, leader);
            if let Some(leader) = leader
                && reads[leader].is_some()
            {
                self.record_final_log(shard, leader).await;
            }
            let mut history = self.history.lock();
            match leader.and_then(|leader| reads[leader].clone()) {
                Some(read) => {
                    history.final_reads.insert(list(shard), read);
                }
                None => {
                    history.unread_lists.insert(list(shard));
                    drop(history);
                    self.finding(format!(
                        "{}: no leader to take the final read from",
                        list(shard)
                    ));
                    self.fault(self.roles(shard));
                }
            }
        }
    }
}

async fn run(seed: u64, config: RaftSimConfig) -> RaftOutcome {
    // Unseeded, the engine's maps walk in a new order each run, and two runs
    // of a seed part ways without any check failing.
    assert_eq!(
        felix_common::jitter::sim::seed_of(),
        Some(seed),
        "a Raft simulation runs on a thread seeded with felix_common::jitter::sim::seed"
    );
    // With the clock installed, storage's blocking work runs as tasks here
    // rather than on real threads, whose timing differs from run to run.
    crate::clock::install();
    let mut rng = Rng::new(seed);
    let sim = match Sim::start(&config, &mut rng).await {
        Ok(sim) => sim,
        Err(err) => {
            return RaftOutcome {
                seed,
                members: 0,
                report: checker::check(&History::default()),
                findings: vec![format!("the groups did not start: {err:#}")],
                terms_led: 0,
                terms_opened: 0,
                start_stalls: 0,
                start_refusals: 0,
                leases: None,
                warnings: Vec::new(),
                history: History::default(),
                deliveries: Vec::new(),
                power: PowerCounts::default(),
                group_fence: GroupFence::default(),
            };
        }
    };
    let (stop, watching) = (CancellationToken::new(), CancellationToken::new());
    let driven = drive(&sim, &config, rng, stop.clone(), watching.clone());
    if tokio::time::timeout(config.run_limit, driven)
        .await
        .is_err()
    {
        stop.cancel();
        watching.cancel();
        sim.finding(format!(
            "stalled: the run was still {} after {:?} of virtual time",
            *sim.phase.lock(),
            config.run_limit
        ));
        let mut history = sim.history.lock();
        for shard in 0..config.shards {
            if !history.final_reads.contains_key(&list(shard)) {
                history.unread_lists.insert(list(shard));
            }
        }
    }
    sim.check_deliveries();
    let terms_opened = sim.check_opens();
    let (start_stalls, start_refusals) = sim.opens.stalls_and_refusals();
    let history = sim.history.lock().clone();
    RaftOutcome {
        seed,
        members: sim.members.len(),
        report: checker::check(&history),
        findings: sim.findings.lock().clone(),
        terms_led: sim.terms_led.load(Ordering::Relaxed),
        terms_opened,
        start_stalls,
        start_refusals,
        leases: sim.lease_judged.then(|| sim.leases.load(Ordering::Relaxed)),
        warnings: sim.burned_terms(),
        history,
        deliveries: sim.deliveries.lock().clone(),
        power: *sim.power.lock(),
        group_fence: GroupFence {
            deposed_polls: sim.deposed_polls.load(Ordering::Relaxed),
            ..sim.opens.group_fence()
        },
    }
}

async fn drive(
    sim: &Arc<Sim>,
    config: &RaftSimConfig,
    mut rng: Rng,
    stop: CancellationToken,
    watching: CancellationToken,
) {
    let phase = |now| *sim.phase.lock() = now;
    let mut tasks = vec![tokio::spawn(sim.clone().watch(watching.clone()))];
    if config.disks != Disks::Off {
        tasks.push(tokio::spawn(sim.clone().control_plane(watching.clone())));
    }
    for shard in 0..config.shards {
        for member in 0..sim.members.len() {
            let subscriber = sim.clone().subscriber(member, shard, watching.clone());
            tasks.push(tokio::spawn(subscriber));
        }
    }
    let watchers = tasks.len();
    for shard in 0..config.shards {
        for _ in 0..2 {
            tasks.push(tokio::spawn(sim.clone().writer(
                shard,
                rng.fork(),
                stop.clone(),
            )));
        }
        tasks.push(tokio::spawn(sim.clone().reader(
            shard,
            rng.fork(),
            stop.clone(),
        )));
    }
    // Forked only with groups, so a run without them draws what it did.
    if config.groups.is_some() {
        for shard in 0..config.shards {
            for _ in 0..2 {
                tasks.push(tokio::spawn(sim.clone().group_client(
                    shard,
                    rng.fork(),
                    stop.clone(),
                )));
            }
        }
    }
    phase("injecting faults");
    if config.ignored_flushes {
        for dir in &sim.dirs {
            let _ = sim_fs::ignore_segment_flushes(&dir.0);
        }
    }
    // Forked after the nemesis, so a seed without the failed flush runs as
    // it did before.
    let (faults, flush, disk) = (rng.fork(), rng.fork(), rng.fork());
    let change = rng.fork();
    tokio::join!(
        sim.nemesis(faults, disk, change, config.leader_change, config.nemesis),
        async {
            if config.failed_flush {
                sim.fail_a_flush(flush, config.nemesis).await;
            }
        }
    );
    sim.links.heal();
    let clients = tasks.split_off(watchers);
    phase("waiting for each shard to acknowledge a write after the heal");
    sim.recover().await;
    // Nothing is written while the final reads are taken, so a record
    // acknowledged and missing from them is lost.
    phase("waiting for the clients to finish");
    stop.cancel();
    for task in clients {
        let _ = task.await;
    }
    phase("draining the groups");
    sim.drain_groups().await;
    phase("taking the final reads");
    sim.final_reads().await;
    sim.check_stopped_copies();
    phase("stopping the watch and the subscribers");
    watching.cancel();
    for task in tasks {
        let _ = task.await;
    }
    phase("stopping the members");
    for member in 0..sim.members.len() {
        sim.at(member).runtime.shutdown().await;
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod damage;
