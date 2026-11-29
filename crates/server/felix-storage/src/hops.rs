//! A latency ledger for publishes: when each one reaches each stage on its
//! way from the frame arriving to its ack being written, and how many tokio
//! tasks it passed through.
//!
//! Off unless `FELIX_LATENCY_LEDGER=1` is set at startup; then every call
//! here is one relaxed load. On, a publish is followed by the address of its
//! first payload's bytes ([`key`]): the same `Bytes` travels from the frame
//! decoder through the proposal and openraft's entry into the log append, so
//! nothing has to carry an id. The stream writer, which only sees the ack,
//! finds the publish by its request id and offset.
//!
//! A publish is finished at its ack ([`ack_sent`]), or at its answer when no
//! ack goes out. Its stage times go into histograms split by whether it was
//! the only publish in flight when it started (`idle`) or not (`busy`). The
//! ledger is written as JSON to `FELIX_LATENCY_LEDGER_OUT` every two seconds
//! and at [`dump`]; without that variable, [`dump`] prints it to stderr.
//!
//! Stages a publish never reaches, or reaches after its ack (the commit of a
//! `Leader` write), are not counted for it.
//!
//! A publish this broker forwards to the shard's owner is counted apart
//! (`forwarded`), and so is a forwarded batch this broker serves as the
//! owner (`served`): their stages are not a local publish's.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex;

/// A point on a publish's way, in the order a single-voter Raft publish
/// passes them. Not every engine or ack level passes every one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub enum Stage {
    /// The control stream queues the job for its shard's lane.
    Enqueued,
    /// A lane executor took the job.
    Laned,
    /// The executor hands the batch to the shard's engine.
    Handed,
    /// The shard's propose task took the batch off its queue.
    Dequeued,
    /// The propose task has checked openraft's write lease.
    Renewed,
    /// openraft took the write (`write_many` returned).
    Proposed,
    /// The log's append began, on openraft's core.
    AppendBegin,
    /// The batched log mark has caught up enough for the append to go on.
    CaughtUp,
    /// The log's reservation covers the batch.
    Reserved,
    /// The batch was handed to the log's append thread.
    Submitted,
    /// The append thread started on the batch.
    AppendStarted,
    /// The append thread's write of the batch returned.
    Pwritten,
    /// The appending task has the append thread's answer.
    Resumed,
    /// The batch is written to the log (not yet fsynced).
    Written,
    /// openraft was told the entries are flushed (`IOFlushed`). Under a
    /// periodic fsync that is at the write.
    LogAcked,
    /// The publisher's task saw the batch written.
    WrittenSeen,
    /// The leader lease admitted an answer on the leader's log.
    Admitted,
    /// A majority of voters wrote the batch.
    MajorityAcked,
    /// The state machine's apply reached the entry: openraft committed it.
    ApplyBegin,
    /// The state machine published the commit, before answering.
    ApplyEnd,
    /// The entry's responder was answered (`Respond::settle`).
    Settled,
    /// The commit wait on the publisher's task returned.
    Committed,
    /// The batch's commit-sequencer turn came.
    Turn,
    /// `release_now` returned: the batch went to subscribers on this task,
    /// or was held for the release task.
    Released,
    /// The broker's `ProposedPublish` has its answer.
    AnswerReady,
    /// The shard's owner answered a forwarded publish.
    ForwardAnswered,
    /// The handler settled the job (`settle`).
    Answered,
    /// The ack frame was written to the client's stream.
    AckSent,
}

const STAGES: usize = 28;
const NAMES: [&str; STAGES] = [
    "enqueued",
    "laned",
    "handed",
    "dequeued",
    "renewed",
    "proposed",
    "append_begin",
    "caught_up",
    "reserved",
    "submitted",
    "append_started",
    "pwritten",
    "resumed",
    "written",
    "log_acked",
    "written_seen",
    "admitted",
    "majority_acked",
    "apply_begin",
    "apply_end",
    "settled",
    "committed",
    "turn",
    "released",
    "answer_ready",
    "forward_answered",
    "answered",
    "ack_sent",
];

/// 0 not yet read, 1 off, 2 on.
static STATE: AtomicU8 = AtomicU8::new(0);

/// Whether the ledger is on. One relaxed load once it has been read.
#[inline]
pub fn on() -> bool {
    match STATE.load(Ordering::Relaxed) {
        1 => false,
        2 => true,
        _ => ledger().is_some(),
    }
}

/// The key a publish is followed by: where its first payload's bytes are.
/// `0` for an empty payload, whose address need not be its own.
#[inline]
pub fn key(payload: &Bytes) -> usize {
    if payload.is_empty() {
        0
    } else {
        payload.as_ptr() as usize
    }
}

/// Start following the publish whose first payload is at `key`.
pub fn start(key: usize) {
    if on() && key != 0 {
        with(|ledger| ledger.start(key, Kind::Direct));
    }
}

/// Start following a forwarded batch, at `key`, that this broker serves as
/// the shard's owner.
pub fn start_served(key: usize) {
    if on() && key != 0 {
        with(|ledger| ledger.start(key, Kind::Served));
    }
}

/// The publish at `key` goes to the shard's owner instead of being written
/// here.
pub fn forwarding(key: usize) {
    if on() && key != 0 {
        with(|ledger| ledger.forwarding(key));
    }
}

/// Note that the publish at `key` reached `stage`.
#[inline]
pub fn mark(stage: Stage, key: usize) {
    if on() && key != 0 {
        with(|ledger| ledger.mark(stage, key, ledger.now()));
    }
}

/// [`mark`] for each key.
pub fn mark_all(stage: Stage, keys: &[usize]) {
    if on() {
        with(|ledger| ledger.mark_all(stage, keys, ledger.now()));
    }
}

/// Now on the ledger's clock, for [`mark_all_at`]; 0 when it is off.
#[inline]
pub fn clock() -> u64 {
    match on() {
        // Never 0, which means off.
        true => ledger().map_or(0, |ledger| ledger.now().max(1)),
        false => 0,
    }
}

/// [`mark_all`], as of `at` from [`clock`]: for a stage passed before the
/// keys were known.
pub fn mark_all_at(stage: Stage, keys: &[usize], at: u64) {
    if on() && at != 0 {
        with(|ledger| ledger.mark_all(stage, keys, at));
    }
}

/// [`mark`] for the publish each record may start. A record's payload is
/// the publish's own bytes all the way into the log.
#[inline]
pub fn mark_records(stage: Stage, records: &[crate::log::AppendRecord]) {
    if on() {
        with(|ledger| {
            let now = ledger.now();
            for record in records {
                ledger.mark(stage, key(&record.payload), now);
            }
        });
    }
}

/// The publish at `key` was answered and its ack, for `request_id` at
/// `offset`, is on its way to the stream writer, which calls [`ack_sent`].
pub fn expect_ack(key: usize, request_id: u64, offset: u64) {
    if on() && key != 0 {
        with(|ledger| ledger.expect_ack(key, request_id, offset));
    }
}

/// The ack for `request_id` at `offset` was written: finish its publish.
pub fn ack_sent(request_id: u64, offset: u64) {
    if on() {
        with(|ledger| ledger.ack_sent(request_id, offset));
    }
}

/// Finish the publish at `key` where it is: it gets no ack.
pub fn finish(key: usize) {
    if on() && key != 0 {
        with(|ledger| ledger.finish_at(key));
    }
}

/// Stop following the publish at `key` without counting its stages: it was
/// refused or dropped before it was queued.
pub fn discard(key: usize) {
    if on() && key != 0 {
        with(|ledger| ledger.discard(key));
    }
}

/// Write the ledger now: to `FELIX_LATENCY_LEDGER_OUT` when it is set,
/// else to stderr as one line starting `LATENCY_LEDGER `.
pub fn dump() {
    let Some(ledger) = ledger() else { return };
    let json = ledger.json();
    match ledger.out.as_deref() {
        Some(out) => write_atomically(out, &json),
        None => eprintln!("LATENCY_LEDGER {json}"),
    }
}

const SHARDS: usize = 32;
/// Linear sub-buckets per power of two: an eighth, about 12% wide.
const SUB: usize = 8;
const BUCKETS: usize = 64 * SUB;
/// A publish followed this long without finishing is given up on.
const STALE: Duration = Duration::from_secs(30);

struct Trace {
    /// Nanoseconds since the ledger's epoch.
    born: u64,
    /// Nanoseconds after `born` plus one; 0 is not reached.
    at: [u64; STAGES],
    /// Bit per stage: it was reached on another task than the mark before.
    hop_into: u32,
    task: u64,
    thread: u64,
    task_hops: u32,
    thread_hops: u32,
    busy: bool,
    kind: Kind,
}

/// What kind of publish a trace follows, which picks its histograms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Written here, from a client of this broker.
    Direct,
    /// Sent on to the shard's owner.
    Forwarded,
    /// Forwarded here by another broker.
    Served,
}

impl Trace {
    fn reach(&mut self, stage: Stage, now: u64, task: u64, thread: u64) {
        let slot = &mut self.at[stage as usize];
        if *slot != 0 {
            return;
        }
        *slot = now.saturating_sub(self.born) + 1;
        if task != self.task {
            self.task_hops += 1;
            self.hop_into |= 1 << stage as usize;
            self.task = task;
        }
        if thread != self.thread {
            self.thread_hops += 1;
            self.thread = thread;
        }
    }
}

struct Hist {
    counts: Vec<AtomicU64>,
    n: AtomicU64,
    sum: AtomicU64,
    max: AtomicU64,
}

impl Hist {
    fn new() -> Self {
        Self {
            counts: (0..BUCKETS).map(|_| AtomicU64::new(0)).collect(),
            n: AtomicU64::new(0),
            sum: AtomicU64::new(0),
            max: AtomicU64::new(0),
        }
    }

    fn record(&self, value: u64) {
        self.counts[bucket(value)].fetch_add(1, Ordering::Relaxed);
        self.n.fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(value, Ordering::Relaxed);
        self.max.fetch_max(value, Ordering::Relaxed);
    }

    /// The value at quantile `q`, as its bucket's upper end.
    fn quantile(&self, q: f64) -> u64 {
        let n = self.n.load(Ordering::Relaxed);
        let rank = ((n as f64) * q).ceil().max(1.0) as u64;
        let mut seen = 0;
        for (index, count) in self.counts.iter().enumerate() {
            seen += count.load(Ordering::Relaxed);
            if seen >= rank {
                return upper(index).min(self.max.load(Ordering::Relaxed));
            }
        }
        self.max.load(Ordering::Relaxed)
    }

    /// Count, mean, p50, p90, p99 and max, each divided by `scale`.
    fn summary(&self, scale: f64) -> serde_json::Value {
        let n = self.n.load(Ordering::Relaxed);
        if n == 0 {
            return serde_json::json!({ "n": 0 });
        }
        let round = |v: f64| (v * 10.0).round() / 10.0;
        let at = |q: f64| round(self.quantile(q) as f64 / scale);
        serde_json::json!({
            "n": n,
            "mean": round(self.sum.load(Ordering::Relaxed) as f64 / n as f64 / scale),
            "p50": at(0.50),
            "p90": at(0.90),
            "p99": at(0.99),
            "max": round(self.max.load(Ordering::Relaxed) as f64 / scale),
        })
    }
}

fn bucket(value: u64) -> usize {
    if value < SUB as u64 {
        return value as usize;
    }
    let exp = 63 - value.leading_zeros() as usize;
    let sub = ((value >> (exp - 3)) as usize) & (SUB - 1);
    ((exp - 2) * SUB + sub).min(BUCKETS - 1)
}

/// The largest value in `index`'s bucket.
fn upper(index: usize) -> u64 {
    if index < SUB {
        return index as u64;
    }
    let exp = index / SUB + 2;
    let sub = (index % SUB) as u64;
    ((SUB as u64 + sub + 1) << (exp - 3)) - 1
}

/// One load's histograms.
struct Load {
    completed: AtomicU64,
    /// Since the publish started.
    at: Vec<Hist>,
    /// Since the stage reached just before it in time.
    delta: Vec<Hist>,
    /// How often the stage was reached on another task than the mark before.
    hop_into: Vec<AtomicU64>,
    task_hops: Hist,
    thread_hops: Hist,
    /// Log acked (or written, when nothing marked the ack) to answered.
    flushed_to_answered: Hist,
    /// That gap as a share of the publish's whole time, per mille.
    flushed_to_answered_permille: Hist,
    total: Hist,
}

impl Load {
    fn new() -> Self {
        Self {
            completed: AtomicU64::new(0),
            at: (0..STAGES).map(|_| Hist::new()).collect(),
            delta: (0..STAGES).map(|_| Hist::new()).collect(),
            hop_into: (0..STAGES).map(|_| AtomicU64::new(0)).collect(),
            task_hops: Hist::new(),
            thread_hops: Hist::new(),
            flushed_to_answered: Hist::new(),
            flushed_to_answered_permille: Hist::new(),
            total: Hist::new(),
        }
    }

    fn record(&self, trace: &Trace) {
        self.completed.fetch_add(1, Ordering::Relaxed);
        let mut reached: Vec<(u64, usize)> = trace
            .at
            .iter()
            .enumerate()
            .filter(|(_, at)| **at != 0)
            .map(|(stage, at)| (at - 1, stage))
            .collect();
        reached.sort_unstable();
        let mut before = 0;
        for &(at, stage) in &reached {
            self.at[stage].record(at);
            self.delta[stage].record(at - before);
            before = at;
            if trace.hop_into & (1 << stage) != 0 {
                self.hop_into[stage].fetch_add(1, Ordering::Relaxed);
            }
        }
        self.task_hops.record(u64::from(trace.task_hops));
        self.thread_hops.record(u64::from(trace.thread_hops));
        let end = reached.last().map_or(0, |(at, _)| *at);
        self.total.record(end);
        let at = |stage: Stage| trace.at[stage as usize].checked_sub(1);
        let flushed = at(Stage::LogAcked).or(at(Stage::Written));
        if let (Some(flushed), Some(answered)) = (flushed, at(Stage::Answered))
            && answered >= flushed
        {
            self.flushed_to_answered.record(answered - flushed);
            if let Some(share) = ((answered - flushed) * 1000).checked_div(end) {
                self.flushed_to_answered_permille.record(share);
            }
        }
    }

    fn json(&self) -> serde_json::Value {
        let us = 1000.0;
        let stages: Vec<_> = (0..STAGES)
            .map(|stage| {
                serde_json::json!({
                    "stage": NAMES[stage],
                    "hop_into": self.hop_into[stage].load(Ordering::Relaxed),
                    "at_us": self.at[stage].summary(us),
                    "delta_us": self.delta[stage].summary(us),
                })
            })
            .collect();
        let total_p50 = self.total.quantile(0.5);
        let gap_p50 = self.flushed_to_answered.quantile(0.5);
        let share = match (self.total.n.load(Ordering::Relaxed), total_p50) {
            (0, _) | (_, 0) => serde_json::Value::Null,
            _ => serde_json::json!((gap_p50 as f64 / total_p50 as f64 * 1000.0).round() / 1000.0),
        };
        serde_json::json!({
            "completed": self.completed.load(Ordering::Relaxed),
            "total_us": self.total.summary(us),
            "task_hops": self.task_hops.summary(1.0),
            "thread_hops": self.thread_hops.summary(1.0),
            "flushed_to_answered_us": self.flushed_to_answered.summary(us),
            "flushed_to_answered_permille": self.flushed_to_answered_permille.summary(1.0),
            "flushed_to_answered_p50_over_total_p50": share,
            "stages": stages,
        })
    }
}

struct Ledger {
    epoch: Instant,
    out: Option<String>,
    traces: Vec<Mutex<HashMap<usize, Trace>>>,
    acks: Vec<Mutex<HashMap<usize, Trace>>>,
    /// Publishes started and not yet finished or given up on.
    live: AtomicUsize,
    abandoned: AtomicU64,
    /// Refused or dropped before they were queued.
    discarded: AtomicU64,
    idle: Load,
    busy: Load,
    forwarded: Load,
    served: Load,
}

impl Ledger {
    fn new(out: Option<String>) -> Self {
        Self {
            epoch: Instant::now(),
            out,
            traces: (0..SHARDS).map(|_| Mutex::default()).collect(),
            acks: (0..SHARDS).map(|_| Mutex::default()).collect(),
            live: AtomicUsize::new(0),
            abandoned: AtomicU64::new(0),
            discarded: AtomicU64::new(0),
            idle: Load::new(),
            busy: Load::new(),
            forwarded: Load::new(),
            served: Load::new(),
        }
    }

    fn now(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    fn start(&self, key: usize, kind: Kind) {
        let now = self.now();
        let busy = self.live.fetch_add(1, Ordering::Relaxed) > 0;
        let (task, thread) = whereabouts();
        let mut trace = Trace {
            born: now,
            at: [0; STAGES],
            hop_into: 0,
            task,
            thread,
            task_hops: 0,
            thread_hops: 0,
            busy,
            kind,
        };
        trace.at[Stage::Enqueued as usize] = 1;
        if self.shard(key).lock().insert(key, trace).is_some() {
            // Its bytes were freed and reused: that publish was never finished.
            self.live.fetch_sub(1, Ordering::Relaxed);
            self.abandoned.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn forwarding(&self, key: usize) {
        if let Some(trace) = self.shard(key).lock().get_mut(&key) {
            trace.kind = Kind::Forwarded;
        }
    }

    fn mark(&self, stage: Stage, key: usize, at: u64) {
        if key == 0 {
            return;
        }
        let (task, thread) = whereabouts();
        if let Some(trace) = self.shard(key).lock().get_mut(&key) {
            trace.reach(stage, at, task, thread);
        }
    }

    fn mark_all(&self, stage: Stage, keys: &[usize], at: u64) {
        for &key in keys {
            self.mark(stage, key, at);
        }
    }

    fn expect_ack(&self, key: usize, request_id: u64, offset: u64) {
        let Some(trace) = self.shard(key).lock().remove(&key) else {
            return;
        };
        let ack = ack_key(request_id, offset);
        self.acks[ack % SHARDS].lock().insert(ack, trace);
    }

    fn ack_sent(&self, request_id: u64, offset: u64) {
        let ack = ack_key(request_id, offset);
        let Some(mut trace) = self.acks[ack % SHARDS].lock().remove(&ack) else {
            return;
        };
        let (task, thread) = whereabouts();
        trace.reach(Stage::AckSent, self.now(), task, thread);
        self.finish(trace);
    }

    fn finish_at(&self, key: usize) {
        if let Some(trace) = self.shard(key).lock().remove(&key) {
            self.finish(trace);
        }
    }

    fn discard(&self, key: usize) {
        if self.shard(key).lock().remove(&key).is_some() {
            self.live.fetch_sub(1, Ordering::Relaxed);
            self.discarded.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn shard(&self, key: usize) -> &Mutex<HashMap<usize, Trace>> {
        &self.traces[(key ^ (key >> 7) ^ (key >> 15)) % SHARDS]
    }

    fn finish(&self, trace: Trace) {
        self.live.fetch_sub(1, Ordering::Relaxed);
        match (trace.kind, trace.busy) {
            (Kind::Direct, false) => self.idle.record(&trace),
            (Kind::Direct, true) => self.busy.record(&trace),
            (Kind::Forwarded, _) => self.forwarded.record(&trace),
            (Kind::Served, _) => self.served.record(&trace),
        }
    }

    /// Give up on publishes followed for longer than [`STALE`].
    fn sweep(&self) {
        let floor = self.now().saturating_sub(STALE.as_nanos() as u64);
        for table in self.traces.iter().chain(&self.acks) {
            let mut table = table.lock();
            let before = table.len();
            table.retain(|_, trace| trace.born >= floor);
            let gone = before - table.len();
            if gone > 0 {
                self.live.fetch_sub(gone, Ordering::Relaxed);
                self.abandoned.fetch_add(gone as u64, Ordering::Relaxed);
            }
        }
    }

    fn json(&self) -> String {
        serde_json::json!({
            "pid": std::process::id(),
            "uptime_s": self.epoch.elapsed().as_secs_f64(),
            "in_flight": self.live.load(Ordering::Relaxed),
            "abandoned": self.abandoned.load(Ordering::Relaxed),
            "discarded": self.discarded.load(Ordering::Relaxed),
            "stage_order": NAMES,
            "idle": self.idle.json(),
            "busy": self.busy.json(),
            "forwarded": self.forwarded.json(),
            "served": self.served.json(),
        })
        .to_string()
    }
}

fn with(f: impl FnOnce(&Ledger)) {
    if let Some(ledger) = ledger() {
        f(ledger);
    }
}

fn ledger() -> Option<&'static Ledger> {
    static LEDGER: OnceLock<Option<Ledger>> = OnceLock::new();
    let ledger = LEDGER
        .get_or_init(|| {
            let on = std::env::var("FELIX_LATENCY_LEDGER").is_ok_and(|v| v == "1");
            on.then(|| {
                let out = std::env::var("FELIX_LATENCY_LEDGER_OUT")
                    .ok()
                    .filter(|out| !out.is_empty())
                    .map(|out| out_path(&out));
                if out.is_some() {
                    std::thread::spawn(write_every_two_seconds);
                }
                Ledger::new(out)
            })
        })
        .as_ref();
    STATE.store(if ledger.is_some() { 2 } else { 1 }, Ordering::Relaxed);
    ledger
}

/// A directory (an existing one, or a path ending in `/`) gets one file
/// per process; `{pid}` in a file name is replaced.
fn out_path(out: &str) -> String {
    let pid = std::process::id();
    if out.ends_with('/') || std::path::Path::new(out).is_dir() {
        let _ = std::fs::create_dir_all(out);
        format!("{}/ledger-{pid}.json", out.trim_end_matches('/'))
    } else {
        out.replace("{pid}", &pid.to_string())
    }
}

fn write_every_two_seconds() {
    loop {
        std::thread::sleep(Duration::from_secs(2));
        let Some(ledger) = ledger() else { return };
        ledger.sweep();
        dump();
    }
}

fn write_atomically(out: &str, json: &str) {
    let tmp = format!("{out}.tmp");
    if std::fs::write(&tmp, json).is_ok() {
        let _ = std::fs::rename(&tmp, out);
    }
}

fn ack_key(request_id: u64, offset: u64) -> usize {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (request_id, offset).hash(&mut hasher);
    hasher.finish() as usize
}

/// The current tokio task and OS thread, hashed.
fn whereabouts() -> (u64, u64) {
    let mut task = std::collections::hash_map::DefaultHasher::new();
    tokio::task::try_id().hash(&mut task);
    let mut thread = std::collections::hash_map::DefaultHasher::new();
    std::thread::current().id().hash(&mut thread);
    (task.finish(), thread.finish())
}

#[cfg(test)]
mod tests;
