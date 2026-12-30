//! Three runtimes in one process, joined by a transport that hands each
//! message straight to the runtime of the broker it names.

use felix_storage::log::Index;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use felix_storage::log::{AppendOnlyLog, FsyncMode, LogConfig};
use felix_storage::raft_log::{EntryCodec, WrittenToken};
use felix_storage::raft_log::{FrameStore, FrameStoreConfig};
use openraft::raft::VoteRequest;
use openraft::type_config::alias::{LeaderIdOf, VoteOf};
use openraft::vote::{RaftLeaderId, RaftVote};
use tempfile::{TempDir, tempdir};

use super::codec::{ShardCodec, StoredMembership};
use super::network::{Addressee, Request};
use super::reach::CEILING;
use super::types::{Command, Membership, ShardTypes};
use super::*;
use crate::{ShardKey, ShardKind};

mod apply_read;
mod base_pull;
mod batch_entries;
mod beats;
mod cache;
mod callback_panic;
mod change;
mod cold_damage;
mod commit;
mod core_stall;
mod deliver;
mod driver;
mod future_sizes;
mod groups;
mod idempotent;
mod identity;
mod lease;
mod marker_stall;
mod membership;
mod offset_rule;
mod pipeline;
mod propose;
mod purge;
mod quiet_log;
mod read;
mod reform;
mod root;
mod written;

/// Shards numbered from here are cache shards.
const CACHE: u32 = 1000;
const BROKERS: [&str; 3] = ["a", "b", "c"];
const PATIENCE: Duration = Duration::from_secs(120);

/// The shipped timers. Shorter ones churn on a loaded machine, where an
/// fsync can outlast a short election timeout.
///
/// Group threads are the shipped count for this machine.
/// `FELIX_TEST_RAFT_GROUP_THREADS=<n>` sets it, so `0` runs the suite with
/// the groups on the test's runtime. A test that pauses tokio's clock and
/// opens groups needs `group_threads: 0`: a group thread keeps real time.
fn timers() -> RuntimeConfig {
    RuntimeConfig {
        group_threads: test_group_threads(),
        cache_threads: set_group_threads().unwrap_or_else(runtime::default_cache_threads),
        ..RuntimeConfig::default()
    }
}

fn test_group_threads() -> usize {
    set_group_threads().unwrap_or_else(runtime::default_group_threads)
}

/// `FELIX_TEST_RAFT_GROUP_THREADS`, which sets cache group threads too.
fn set_group_threads() -> Option<usize> {
    std::env::var("FELIX_TEST_RAFT_GROUP_THREADS")
        .ok()
        .and_then(|threads| threads.parse().ok())
}

/// Keeps `group`'s thread busy until the returned sender is dropped, so what
/// the test queues meanwhile is found together. `None` when the group runs
/// on the test's own runtime, which runs nothing else until the test waits.
async fn hold_group_thread(group: &group::Group) -> Option<std::sync::mpsc::Sender<()>> {
    let probe = group.runtime().spawn(async {
        std::thread::current()
            .name()
            .is_some_and(|name| name.starts_with("felix-raft-group-"))
    });
    if !probe.await.expect("probe") {
        return None;
    }
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (started, holding) = tokio::sync::oneshot::channel();
    drop(group.runtime().spawn(async move {
        let _ = started.send(());
        let _ = held.recv();
    }));
    holding.await.expect("held");
    Some(release)
}

fn shard(n: u32) -> ShardKey {
    ShardKey {
        tenant_id: "t".into(),
        namespace: "ns".into(),
        stream: "orders".into(),
        shard: n,
        kind: match n >= CACHE {
            true => ShardKind::Cache,
            false => ShardKind::Stream,
        },
    }
}

fn group(n: u32) -> GroupId {
    GroupId::new(shard(n), 0)
}

fn members() -> BTreeSet<MemberId> {
    BROKERS
        .iter()
        .map(|broker| MemberId::new(*broker, 1))
        .collect()
}

fn log_config() -> LogConfig {
    LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        raft_log: true,
        ..LogConfig::default()
    }
}

fn open_log(root: &Path, broker: &str, n: u32, config: LogConfig) -> FrameStore {
    let dir = root.join(broker).join(n.to_string());
    std::fs::create_dir_all(&dir).expect("dir");
    FrameStore::open(
        &dir,
        &format!("t/ns/orders/{n}"),
        FrameStoreConfig::from(&config),
    )
    .expect("open")
}

/// Hands a message to the runtime of the broker it names, unless that
/// broker is cut off.
#[derive(Default)]
struct Net {
    brokers: parking_lot::Mutex<HashMap<String, GroupRuntime>>,
    cut: parking_lot::Mutex<HashSet<String>>,
    /// How many more appends that name the idle gap are lost on the way.
    lose_idle: std::sync::atomic::AtomicU32,
    /// The only broker they are lost on the way to, if one is named.
    lose_idle_to: parking_lot::Mutex<Option<String>>,
    lost_idle: std::sync::atomic::AtomicU32,
    /// Brokers nothing is heard from: what they send is lost.
    muted: parking_lot::Mutex<HashSet<String>>,
    /// While set, every append is lost. Votes still go through.
    lose_appends: std::sync::atomic::AtomicBool,
    /// While set, an append carrying an entry at this index or above is
    /// lost, so with one entry per append a follower gets a prefix.
    lose_entries_from: parking_lot::Mutex<Option<u64>>,
    /// While set, every vote request is lost. Pre-votes still go through.
    lose_votes: std::sync::atomic::AtomicBool,
    /// Brokers whose vote and pre-vote requests are lost, so they cannot
    /// stand. What else they send goes through.
    unheard_candidates: parking_lot::Mutex<HashSet<String>>,
    /// Vote and pre-vote requests handed to the transport, by sender.
    asks: parking_lot::Mutex<HashMap<String, u32>>,
    /// While set, a granted pre-vote's answer comes back late, after every
    /// refusal sent with it.
    late_pre_vote_grants: std::sync::atomic::AtomicBool,
    /// Cut appends as the peer transport does, and hold each for as long as
    /// its bytes take on a 1 Gbit/s link.
    gigabit: std::sync::atomic::AtomicBool,
    /// Appends to this broker are answered with this vote, as a member
    /// that has voted for a later candidate answers.
    higher_vote: parking_lot::Mutex<Option<(String, VoteOf<ShardTypes>)>>,
    /// While set, every broker's build predates `Request::ReadPoint`.
    no_read_points: std::sync::atomic::AtomicBool,
    /// While set, every transfer request is lost.
    lose_transfers: std::sync::atomic::AtomicBool,
    /// How long an append's answer takes to come back.
    answer_after: parking_lot::Mutex<Option<Duration>>,
    /// A cut broker comes back once this many appends that carry entries
    /// have been refused to it.
    heal_after: parking_lot::Mutex<HashMap<String, u32>>,
    /// When the first broker came back that way.
    healed: parking_lot::Mutex<Option<std::time::Instant>>,
    /// A member of shard `n` on a broker that is up but has not opened it
    /// yet: it refuses until this many appends that carry entries have
    /// been refused.
    closed: parking_lot::Mutex<HashMap<(String, u32), u32>>,
    /// When the first such member opened.
    opened: parking_lot::Mutex<Option<std::time::Instant>>,
    /// Every other call to this broker is answered after its deadline.
    flaky: parking_lot::Mutex<Option<String>>,
    flaky_calls: std::sync::atomic::AtomicU32,
    flaky_beats: std::sync::atomic::AtomicU32,
    flaky_rest: std::sync::atomic::AtomicU32,
    /// While set, every call to the flaky broker is answered too late.
    flaky_all: std::sync::atomic::AtomicBool,
    /// Appends carrying entries that were handed to a broker.
    appends: std::sync::atomic::AtomicU64,
    /// Appends with no entries that were handed to a broker.
    empty_appends: std::sync::atomic::AtomicU64,
    /// While set, an append is taken and its answer is lost.
    lose_answers: std::sync::atomic::AtomicBool,
    /// Calls to a cut broker.
    cut_calls: std::sync::atomic::AtomicU64,
    /// Written reports handed to the transport, each with its sender.
    written_reports: parking_lot::Mutex<Vec<String>>,
    /// Every message handed to the transport.
    sent: std::sync::atomic::AtomicU64,
    /// Heartbeats sent on their own because a read waited on them.
    alone_beats: std::sync::atomic::AtomicU64,
    /// A cut broker that comes back just after the next heartbeat to it is
    /// refused, and when it did.
    heal_after_beat: parking_lot::Mutex<Option<String>>,
    healed_after_beat: parking_lot::Mutex<Option<std::time::Instant>>,
    /// Heartbeat batches handed to the transport, and the heartbeats in
    /// them. Each heartbeat in one is also counted in `sent`.
    beat_batches: std::sync::atomic::AtomicU64,
    batched_beats: std::sync::atomic::AtomicU64,
    /// Every vote and pre-vote request that reached the network's far end,
    /// with how it was answered.
    votes: parking_lot::Mutex<Vec<VoteSeen>>,
    /// While set, appends that carry entries take a turn as the listener
    /// gives them (`peer/order.rs`), in the order they are handed over.
    in_turn: std::sync::atomic::AtomicBool,
    order: Arc<crate::peer::Order>,
    /// While set, every other append that carries entries to a member is held
    /// until the one after it has been handled or waits for its turn behind
    /// it, so the later one gets there first unless it waits for its turn.
    /// One with no append after it in 100 ms goes on alone.
    swap_pairs: std::sync::atomic::AtomicBool,
    /// Appends that carry entries to each member while swapping, by turn key.
    swapped: parking_lot::Mutex<HashMap<u64, Swapped>>,
    /// Held appends that the one after them overtook.
    overtaken: std::sync::atomic::AtomicU64,
    /// Appends refused for a missing previous entry, while `swap_pairs` is set.
    refusals: std::sync::atomic::AtomicU64,
}

/// One member's appends that carry entries while `swap_pairs` is set.
#[derive(Default)]
struct Swapped {
    /// How many have been handed over.
    sent: u64,
    /// The number of the latest one answered.
    handled: u64,
}

/// A vote or pre-vote request and its answer.
#[derive(Clone, Debug)]
struct VoteSeen {
    from: MemberId,
    to: MemberId,
    answer: VoteAnswer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VoteAnswer {
    Granted,
    Denied,
    /// The broker holds another copy of the group than the one asked.
    OtherCopy,
    /// Lost, unreachable, or refused for another reason.
    Failed,
}

impl Net {
    /// Messages that would cross a link: a batch of heartbeats is one.
    fn messages(&self) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        self.sent.load(Relaxed) - self.batched_beats.load(Relaxed) + self.beat_batches.load(Relaxed)
    }
}

impl Net {
    /// Holds the `nth` append that carries entries to `key` until the one
    /// after it has been handled, or waits for its turn behind it.
    async fn hold_for_next(&self, key: u64, nth: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        let start = tokio::time::Instant::now();
        loop {
            let (sent, handled) = self
                .swapped
                .lock()
                .get(&key)
                .map_or((false, false), |pair| (pair.sent > nth, pair.handled > nth));
            if sent && (handled || self.order.waiting(key)) {
                self.overtaken.fetch_add(1, Relaxed);
                return;
            }
            // Both well inside the leader's deadline, past which it drops
            // this append and its turn.
            let limit = Duration::from_millis(if sent { 500 } else { 100 });
            if start.elapsed() >= limit {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn refused_entries(&self, broker: &str) {
        let mut heal = self.heal_after.lock();
        let Some(left) = heal.get_mut(broker) else {
            return;
        };
        *left -= 1;
        if *left == 0 {
            heal.remove(broker);
            self.cut.lock().remove(broker);
            self.healed
                .lock()
                .get_or_insert_with(std::time::Instant::now);
        }
    }
}

/// The broker that sent `request`, when it is a leader's or a candidate's.
fn sender(request: &Request) -> Option<&str> {
    let vote = match request {
        Request::Append(rpc) => &rpc.vote,
        Request::Vote(rpc) | Request::PreVote(rpc) => &rpc.vote,
        Request::Snapshot { vote, .. } => vote,
        Request::TransferLeader(_) => return None,
        Request::Written { from, .. } | Request::BasePull { from, .. } => {
            return Some(&from.broker);
        }
        Request::ReadIndex | Request::ReadPoint | Request::Watched => return None,
    };
    Some(&vote.leader_id().node_id().broker)
}

#[async_trait]
impl RaftTransport for Net {
    async fn send(&self, mut request: RaftRequest) -> Result<RaftReply, Refused> {
        use std::sync::atomic::Ordering::Relaxed;
        // Before anything waits: the order sends start in is the order sent.
        let entries = matches!(&request.body, Request::Append(rpc) if !rpc.entries.is_empty());
        let key = entries.then(|| {
            use std::hash::{Hash, Hasher};
            let mut key = std::collections::hash_map::DefaultHasher::new();
            (&request.group, request.to()).hash(&mut key);
            key.finish()
        });
        let turn = key
            .filter(|_| self.in_turn.load(Relaxed))
            .map(|key| self.order.take(key));
        let swapping = entries && self.swap_pairs.load(Relaxed);
        let swap = key.filter(|_| swapping).map(|key| {
            let mut swapped = self.swapped.lock();
            let pair = swapped.entry(key).or_default();
            pair.sent += 1;
            (key, pair.sent)
        });
        if let Some((key, nth)) = swap
            && nth % 2 == 1
        {
            self.hold_for_next(key, nth).await;
        }
        self.sent.fetch_add(1, Relaxed);
        if request.beat.alone {
            self.alone_beats.fetch_add(1, Relaxed);
        }
        if let Request::Written { from, .. } = &request.body {
            self.written_reports.lock().push(from.broker.to_string());
        }
        if self.gigabit.load(Relaxed) {
            super::wire::fit(&mut request);
            let bytes = super::wire::encode_request(&request).expect("encode").len();
            tokio::time::sleep(Duration::from_secs_f64(bytes as f64 / 125_000_000.0)).await;
        }
        if matches!(request.body, Request::ReadPoint) && self.no_read_points.load(Relaxed) {
            return Err(Refused::Predates(Box::new(Addressee {
                group: request.group().clone(),
                to: request.to().clone(),
            })));
        }
        let broker: &str = &request.to().broker;
        let asker = match &request.body {
            Request::Vote(rpc) | Request::PreVote(rpc) => Some(rpc.vote.leader_id().node_id()),
            _ => None,
        };
        if let Some(asker) = asker {
            *self
                .asks
                .lock()
                .entry(asker.broker.to_string())
                .or_default() += 1;
            if self.unheard_candidates.lock().contains(&*asker.broker) {
                return Err(Refused::Unreachable("lost".into()));
            }
        }
        let loses = |only: &Option<String>| only.as_deref().is_none_or(|only| only == broker);
        if request.beat.gap > timers().heartbeat.as_millis() as u64
            && loses(&self.lose_idle_to.lock())
            && self
                .lose_idle
                .try_update(Relaxed, Relaxed, |left| left.checked_sub(1))
                .is_ok()
        {
            self.lost_idle.fetch_add(1, Relaxed);
            return Err(Refused::Unreachable("lost".into()));
        }
        if sender(&request.body).is_some_and(|from| self.muted.lock().contains(from))
            || (matches!(request.body, Request::Append(_)) && self.lose_appends.load(Relaxed))
            || matches!(
                (&request.body, *self.lose_entries_from.lock()),
                (Request::Append(rpc), Some(from))
                    if rpc.entries.iter().any(|entry| entry.log_id.index >= from)
            )
            || (matches!(request.body, Request::Vote(_)) && self.lose_votes.load(Relaxed))
            || (matches!(request.body, Request::TransferLeader(_))
                && self.lose_transfers.load(Relaxed))
        {
            return Err(Refused::Unreachable("lost".into()));
        }
        if matches!(request.body, Request::Append(_))
            && let Some((to, vote)) = &*self.higher_vote.lock()
            && to == broker
        {
            let higher = openraft::raft::AppendError::HigherVote(vote.clone());
            return Ok(RaftReply(super::network::Reply::Append(Err(higher))));
        }
        let cut = self.cut.lock().contains(broker);
        if cut {
            self.cut_calls.fetch_add(1, Relaxed);
        }
        // Read again after `cut`: a test mutes a broker before it heals the
        // others' cut, and a send that passed the first check before the
        // mute would otherwise get through to a broker the heal just opened.
        if !cut && sender(&request.body).is_some_and(|from| self.muted.lock().contains(from)) {
            return Err(Refused::Unreachable("lost".into()));
        }
        if cut && matches!(&request.body, Request::Append(rpc) if !rpc.entries.is_empty()) {
            self.refused_entries(broker);
        }
        if cut
            && matches!(&request.body, Request::Append(rpc) if rpc.entries.is_empty())
            && self
                .heal_after_beat
                .lock()
                .take_if(|to| to == broker)
                .is_some()
        {
            self.cut.lock().remove(broker);
            *self.healed_after_beat.lock() = Some(std::time::Instant::now());
        }
        let key = (broker.to_string(), request.group.shard.shard);
        let closed = self.closed.lock().get(&key).copied();
        if !cut && let Some(left) = closed {
            if matches!(&request.body, Request::Append(rpc) if !rpc.entries.is_empty()) {
                if left == 1 {
                    self.closed.lock().remove(&key);
                    self.opened
                        .lock()
                        .get_or_insert_with(std::time::Instant::now);
                } else {
                    self.closed.lock().insert(key, left - 1);
                }
            }
            return Err(Refused::NoSuchMember(Box::new(super::network::Addressee {
                group: request.group.clone(),
                to: request.to().clone(),
            })));
        }
        // Heartbeats and the rest alternate apart, so neither kind is
        // always the one that fails.
        let beat = matches!(&request.body, Request::Append(rpc) if rpc.entries.is_empty());
        if self.flaky.lock().as_deref() == Some(broker) {
            self.flaky_calls.fetch_add(1, Relaxed);
            let kind = match beat {
                true => &self.flaky_beats,
                false => &self.flaky_rest,
            };
            if kind.fetch_add(1, Relaxed) % 2 == 0 || self.flaky_all.load(Relaxed) {
                tokio::time::sleep(request.deadline + Duration::from_millis(10)).await;
                return Err(Refused::Unreachable("too late".into()));
            }
        }
        let runtime = match cut {
            true => None,
            false => self.brokers.lock().get(broker).cloned(),
        };
        if runtime.is_some()
            && let Request::Append(rpc) = &request.body
        {
            match rpc.entries.is_empty() {
                false => self.appends.fetch_add(1, Relaxed),
                true => self.empty_appends.fetch_add(1, Relaxed),
            };
        }
        let slow = match request.body {
            Request::Append(_) => *self.answer_after.lock(),
            _ => None,
        };
        let unheard = matches!(request.body, Request::Append(_)) && self.lose_answers.load(Relaxed);
        let late_grant =
            matches!(request.body, Request::PreVote(_)) && self.late_pre_vote_grants.load(Relaxed);
        let vote_to = asker.map(|asker| (asker.clone(), request.to().clone()));
        let answer = match runtime {
            Some(runtime) => runtime.handle_unchecked_in_turn(request, turn).await,
            None => Err(Refused::Unreachable(format!("{broker} is down"))),
        };
        if swapping
            && matches!(
                &answer,
                Ok(RaftReply(super::network::Reply::Append(Err(
                    openraft::raft::AppendError::Conflict { .. }
                ))))
            )
        {
            self.refusals.fetch_add(1, Relaxed);
        }
        // After the refusal is counted: the held append goes on at this.
        if let Some((key, nth)) = swap
            && let Some(pair) = self.swapped.lock().get_mut(&key)
        {
            pair.handled = pair.handled.max(nth);
        }
        if let Some((from, to)) = vote_to {
            let answer = match &answer {
                Ok(RaftReply(super::network::Reply::Vote(vote))) if vote.vote_granted => {
                    VoteAnswer::Granted
                }
                Ok(_) => VoteAnswer::Denied,
                Err(Refused::OtherCopy(..)) => VoteAnswer::OtherCopy,
                Err(_) => VoteAnswer::Failed,
            };
            self.votes.lock().push(VoteSeen { from, to, answer });
        }
        if unheard {
            return Err(Refused::Unreachable("the answer was lost".into()));
        }
        if late_grant
            && matches!(&answer, Ok(RaftReply(super::network::Reply::Vote(vote))) if vote.vote_granted)
        {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        if let Some(slow) = slow {
            tokio::time::sleep(slow).await;
        }
        answer
    }

    async fn send_beats(
        &self,
        beats: Vec<RaftRequest>,
        _wait: Duration,
    ) -> Vec<Result<RaftReply, Refused>> {
        use std::sync::atomic::Ordering::Relaxed;
        self.beat_batches.fetch_add(1, Relaxed);
        self.batched_beats.fetch_add(beats.len() as u64, Relaxed);
        super::network::send_each(self, beats).await
    }
}

struct Cluster {
    root: TempDir,
    net: Arc<Net>,
    timers: RuntimeConfig,
    /// Brokers that run timers of their own instead of `timers`.
    own_timers: HashMap<&'static str, RuntimeConfig>,
    logs: HashMap<(String, u32), FrameStore>,
    /// The segment size of the logs opened from here on, when not the
    /// default.
    segment_bytes: Option<u64>,
}

impl Cluster {
    /// Three brokers with their tickers running, or not.
    fn new(ticking: bool) -> Self {
        Self::with(timers(), ticking)
    }

    fn with(timers: RuntimeConfig, ticking: bool) -> Self {
        Self::with_own(timers, HashMap::new(), ticking)
    }

    fn with_own(
        timers: RuntimeConfig,
        own_timers: HashMap<&'static str, RuntimeConfig>,
        ticking: bool,
    ) -> Self {
        let cluster = Self {
            root: tempdir().expect("dir"),
            net: Arc::default(),
            timers,
            own_timers,
            logs: HashMap::new(),
            segment_bytes: None,
        };
        cluster.start(ticking);
        cluster
    }

    fn start(&self, ticking: bool) {
        for broker in BROKERS {
            let transport: Arc<dyn RaftTransport> = self.net.clone();
            let timers = self.own_timers.get(broker).unwrap_or(&self.timers);
            let runtime =
                GroupRuntime::without_ticker(broker, timers.clone(), transport).expect("timers");
            if ticking {
                runtime.start_ticker();
            }
            self.net.brokers.lock().insert(broker.into(), runtime);
        }
    }

    fn runtime(&self, broker: &str) -> GroupRuntime {
        self.net.brokers.lock()[broker].clone()
    }

    fn runtimes(&self) -> Vec<GroupRuntime> {
        BROKERS.iter().map(|broker| self.runtime(broker)).collect()
    }

    /// Open group `n` on every broker, without forming it.
    async fn open(&mut self, n: u32) {
        self.open_relaxed(n, &[]).await;
    }

    /// As [`Self::open`], with the brokers in `relaxed` on a relaxed run:
    /// their logs count written entries toward the commit and fsync only
    /// on a timer that does not come during a test.
    async fn open_relaxed(&mut self, n: u32, relaxed: &[&str]) {
        for broker in BROKERS {
            let config = if relaxed.contains(&broker) {
                let root = self.root.path().join(broker);
                std::fs::create_dir_all(&root).expect("root");
                let begun =
                    felix_storage::run_state::begin(&root, true, None, None, || false, || [7; 16]);
                begun.expect("a relaxed run");
                LogConfig {
                    fsync_mode: FsyncMode::Periodic {
                        interval: Duration::from_secs(3600),
                    },
                    ..log_config()
                }
            } else {
                log_config()
            };
            let config = LogConfig {
                segment_size_bytes: self.segment_bytes.unwrap_or(config.segment_size_bytes),
                ..config
            };
            let log = open_log(self.root.path(), broker, n, config);
            self.logs.insert((broker.into(), n), log.clone());
            self.runtime(broker)
                .open(group(n), 1, log)
                .await
                .expect("open");
        }
    }

    /// Open group `n` and form it. The first member told stands at once
    /// and is elected before the others are told, so no vote splits and a
    /// test that forms many groups does not wait out an election timeout,
    /// and a storm of vote fsyncs, for each.
    async fn form(&mut self, n: u32) {
        self.form_relaxed(n, &[]).await;
    }

    /// As [`Self::form`], with [`Self::open_relaxed`]'s `relaxed` brokers.
    async fn form_relaxed(&mut self, n: u32, relaxed: &[&str]) {
        self.open_relaxed(n, relaxed).await;
        for runtime in self.runtimes() {
            runtime
                .initialize(&shard(n), members())
                .await
                .expect("initialize");
            self.elected(n).await;
        }
    }

    fn statuses(&self, n: u32) -> Vec<GroupStatus> {
        self.runtimes()
            .iter()
            .filter_map(|runtime| runtime.status(&shard(n)))
            .collect()
    }

    /// The member every reachable member of group `n` follows, once they
    /// agree on one.
    fn leader(&self, n: u32) -> Option<MemberId> {
        let cut = self.net.cut.lock().clone();
        let statuses: Vec<_> = self
            .statuses(n)
            .into_iter()
            .filter(|status| !cut.contains(&*status.member.broker))
            .collect();
        let leader = statuses
            .iter()
            .find(|status| status.role == Role::Leader)?
            .member
            .clone();
        statuses
            .iter()
            .all(|status| status.leader.as_ref() == Some(&leader))
            .then_some(leader)
    }

    async fn elected(&self, n: u32) -> MemberId {
        let deadline = tokio::time::Instant::now() + PATIENCE;
        loop {
            if let Some(leader) = self.leader(n) {
                return leader;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "group {n} has no leader: {:#?}",
                self.statuses(n)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Wait until every member of group `n` knows `index` committed.
    async fn committed_everywhere(&self, n: u32, index: u64) {
        let deadline = tokio::time::Instant::now() + PATIENCE;
        loop {
            let statuses = self.statuses(n);
            if statuses
                .iter()
                .all(|status| status.committed >= Some(index))
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "group {n} has not committed {index} everywhere: {statuses:#?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Commit one record through group `n`'s leader, whoever that is by
    /// the time it is written. Returns the record's index.
    async fn write(&self, n: u32, payload: &'static [u8]) -> u64 {
        let deadline = tokio::time::Instant::now() + PATIENCE;
        loop {
            let leader = self.elected(n).await;
            let member = self
                .runtime(&leader.broker)
                .group(&shard(n))
                .expect("group");
            let command = Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: 1_700_000_000,
                payload: Bytes::from_static(payload),
                producer: None,
                expected: None,
                trim: None,
                commit: false,
                group: false,
                publisher: None,
                headers: None,
                written: None,
            };
            match member.raft().client_write(command).await {
                Ok(written) => return written.log_id.index,
                Err(err) if tokio::time::Instant::now() < deadline => {
                    tracing::debug!(error = %err, "the write found no leader, trying again");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(err) => panic!("no write went through: {err}"),
            }
        }
    }

    /// Commit at least `count` records through group `n`, many at a time
    /// so they share fsyncs. Returns the last one's index.
    async fn write_many(&self, n: u32, count: u64) -> u64 {
        let first = self.write(n, b"record").await;
        let leader = self.elected(n).await;
        let member = self
            .runtime(&leader.broker)
            .group(&shard(n))
            .expect("group");
        let mut last = first;
        for _ in 0..count.div_ceil(100) {
            let writes = (0..100).map(|_| {
                member.raft().client_write(Command {
                    offset_rule: false,
                    packed: 0,
                    timestamp_micros: 1_700_000_000,
                    payload: Bytes::from_static(b"record"),
                    producer: None,
                    expected: None,
                    trim: None,
                    commit: false,
                    group: false,
                    publisher: None,
                    headers: None,
                    written: None,
                })
            });
            for written in futures::future::join_all(writes)
                .await
                .into_iter()
                .flatten()
            {
                last = last.max(written.log_id.index);
            }
        }
        // Whatever a change of leader refused.
        while last < first + count {
            last = self.write(n, b"record").await;
        }
        last
    }

    /// Have `broker`'s member of group `n` take a snapshot that covers
    /// `index`, and give any purge that follows time to run.
    async fn snapshot(&self, broker: &str, n: u32, index: u64) {
        use openraft::async_runtime::watch::WatchReceiver;
        let member = self.runtime(broker).group(&shard(n)).expect("group");
        // Asked again until it covers the index: the first may be taken
        // before the member has applied it.
        let deadline = tokio::time::Instant::now() + PATIENCE;
        loop {
            member.raft().trigger().snapshot().await.expect("snapshot");
            tokio::time::sleep(Duration::from_millis(50)).await;
            let covered = member.raft().metrics().borrow_watched().snapshot;
            if covered.is_some_and(|covered| covered.index >= index) {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "no snapshot");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    /// The entry `broker`'s member of group `n` has purged its log up to.
    fn purged(&self, broker: &str, n: u32) -> Option<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        let member = self.runtime(broker).group(&shard(n)).expect("group");
        let purged = member.raft().metrics().borrow_watched().purged;
        purged.map(|purged| purged.index)
    }

    /// The last entry `broker`'s member of group `n` has applied.
    fn last_applied(&self, broker: &str, n: u32) -> Option<LogPoint> {
        use openraft::async_runtime::watch::WatchReceiver;
        let member = self.runtime(broker).group(&shard(n)).expect("group");
        let applied = member.raft().metrics().borrow_watched().last_applied;
        applied.map(|id| LogPoint {
            term: **id.committed_leader_id(),
            index: Index::new(id.index),
        })
    }

    /// The directory of `broker`'s copy of shard `n`.
    fn dir(&self, broker: &str, n: u32) -> std::path::PathBuf {
        self.root.path().join(broker).join(n.to_string())
    }

    /// Stop every broker and close every log, as a process exit does.
    async fn stop(&mut self) {
        for runtime in self.runtimes() {
            runtime.shutdown().await;
        }
        self.net.brokers.lock().clear();
        for (_, log) in self.logs.drain() {
            log.close().await.expect("close");
        }
    }
}

/// Tells `target` to whichever member leads `shard`, for its term, and
/// again after every leader change, as a broker does. Stops when dropped.
struct Telling(tokio::task::JoinHandle<()>);

impl Telling {
    fn start(runtimes: Vec<GroupRuntime>, shard: ShardKey, target: Target) -> Self {
        Self(tokio::spawn(async move {
            loop {
                for runtime in &runtimes {
                    if let Some(status) = runtime.status(&shard)
                        && status.role == Role::Leader
                    {
                        runtime.retarget(&shard, target.clone(), status.term);
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }))
    }
}

impl Drop for Telling {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Poll `check` until it answers.
async fn eventually<T>(mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        if let Some(found) = check() {
            return found;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "it did not happen in {PATIENCE:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_groups_elect_and_replicate() {
    const GROUPS: u32 = 12;
    let mut cluster = Cluster::new(true);
    for n in 0..GROUPS {
        cluster.form(n).await;
    }
    assert_eq!(cluster.runtime("a").groups(), GROUPS as usize);

    for n in 0..GROUPS {
        cluster.elected(n).await;
        cluster.write(n, b"first").await;
        let last = cluster.write(n, b"second").await;
        // Every copy holds both records and knows them committed.
        cluster.committed_everywhere(n, last).await;
        for broker in BROKERS {
            let log = &cluster.logs[&(broker.to_string(), n)];
            assert!(log.tail_offset().await.expect("tail") > last, "{broker}");
            // A follower can hear of the commit before its own flush ends.
            eventually(|| (log.durable_offset() > last).then_some(())).await;
        }
    }
    cluster.stop().await;
}

/// Every member is told the first set, as the control plane tells them. Told
/// together they each stand, the votes split, and a later round elects one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_told_together_elect_one_leader() {
    let mut cluster = Cluster::new(true);
    cluster.open(0).await;
    let [a, b, c] = BROKERS.map(|broker| cluster.runtime(broker));
    let key = shard(0);
    let (a, b, c) = tokio::join!(
        a.initialize(&key, members()),
        b.initialize(&key, members()),
        c.initialize(&key, members()),
    );
    for told in [a, b, c] {
        told.expect("initialize");
    }
    cluster.elected(0).await;
    cluster.write(0, b"record").await;
    cluster.stop().await;
}

/// **The broker that forms a group hands its first leadership on.** The
/// lowest broker of a set forms every group of that set, so without this it
/// would lead them all. Its first term is handed to placement's leader as
/// soon as that member holds the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_broker_that_forms_a_group_hands_its_first_leadership_on() {
    let mut cluster = Cluster::new(true);
    cluster.open(0).await;
    let key = shard(0);
    let to = MemberId::new("c", 1);
    // Told before the group forms, as the broker's first pass does.
    for runtime in cluster.runtimes() {
        assert!(runtime.prefer(&key, "c"));
    }
    let a = cluster.runtime("a");
    a.initialize(&key, members()).await.expect("initialize");
    eventually(|| (cluster.leader(0)? == to).then_some(())).await;
    cluster.write(0, b"record").await;
    assert_eq!(cluster.leader(0), Some(to));
    cluster.stop().await;
}

/// Placement pacing short enough for a test.
fn quick_placement() -> RuntimeConfig {
    RuntimeConfig {
        placement: Placement {
            settle: Duration::from_secs(1),
            led_min: Duration::from_secs(2),
            backoff: Duration::from_secs(5),
            backoff_cap: Duration::from_secs(20),
            ..Placement::default()
        },
        ..timers()
    }
}

fn prefer_everywhere(cluster: &Cluster, n: u32, broker: &str) {
    for runtime in cluster.runtimes() {
        runtime.prefer(&shard(n), broker);
    }
}

/// Take `broker` down, as far as the others can tell, or bring it back.
fn down(cluster: &Cluster, broker: &str, down: bool) {
    for set in [&cluster.net.cut, &cluster.net.muted] {
        match down {
            true => set.lock().insert(broker.into()),
            false => set.lock().remove(broker),
        };
    }
}

/// **A placement change moves the leader**, while the followers still hear
/// the old one: the target campaigns past their pre-vote check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_placement_change_moves_the_leader() {
    let mut cluster = Cluster::with(quick_placement(), true);
    cluster.form(0).await;
    let first = cluster.elected(0).await;
    let to = BROKERS
        .into_iter()
        .find(|broker| *broker != &*first.broker)
        .expect("another broker");
    cluster.write(0, b"before").await;
    prefer_everywhere(&cluster, 0, to);
    eventually(|| (cluster.leader(0)?.broker.as_ref() == to).then_some(())).await;
    cluster.write(0, b"after").await;
    assert_eq!(
        cluster.leader(0).map(|leader| leader.broker),
        Some(to.into())
    );
    cluster.stop().await;
}

/// **Leadership returns to placement's leader** once it is back and caught
/// up, after the group elected another while it was away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leadership_returns_to_placement_once_back() {
    let mut cluster = Cluster::with(quick_placement(), true);
    cluster.form(0).await;
    prefer_everywhere(&cluster, 0, "b");
    let b = MemberId::new("b", 1);
    eventually(|| (cluster.leader(0)? == b).then_some(())).await;

    down(&cluster, "b", true);
    let other = eventually(|| cluster.leader(0).filter(|leader| *leader != b)).await;
    cluster.write(0, b"while b is away").await;
    // Nothing moves while placement's leader is away.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(cluster.leader(0), Some(other));

    down(&cluster, "b", false);
    eventually(|| (cluster.leader(0)? == b).then_some(())).await;
    cluster.write(0, b"b is back").await;
    cluster.stop().await;
}

/// **A target that cannot catch up never gets a transfer**: the leader
/// keeps its term instead of closing the shard and ending it again and
/// again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_that_cannot_catch_up_gets_no_transfer() {
    let mut cluster = Cluster::with(quick_placement(), true);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let to = BROKERS
        .into_iter()
        .find(|broker| *broker != &*leader.broker)
        .expect("another broker");
    let key = shard(0);
    let term = cluster
        .runtime(&leader.broker)
        .status(&key)
        .expect("status")
        .term;
    // Its appends never arrive, and it answers nothing. Preferred once the
    // leader counts it silent; a member that went away just now still
    // looks live, and is asked at most once per backoff.
    down(&cluster, to, true);
    cluster.write(0, b"not on the target").await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    prefer_everywhere(&cluster, 0, to);
    tokio::time::sleep(Duration::from_secs(20)).await;
    let status = cluster
        .runtime(&leader.broker)
        .status(&key)
        .expect("status");
    assert_eq!((status.role, status.term), (Role::Leader, term));
    cluster.stop().await;
}

/// **A broker's placement transfers are bounded**: with many groups to
/// hand back at once, no broker has more than its permits in flight, and
/// every group still gets there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_transfers_are_bounded_per_broker() {
    const GROUPS: u32 = 8;
    const PERMITS: usize = 2;
    let mut config = quick_placement();
    config.placement.permits = PERMITS;
    let mut cluster = Cluster::with(config, true);
    for n in 0..GROUPS {
        cluster.form(n).await;
        prefer_everywhere(&cluster, n, "b");
    }
    let b = MemberId::new("b", 1);
    let all_on_b = |cluster: &Cluster| (0..GROUPS).all(|n| cluster.leader(n).as_ref() == Some(&b));
    eventually(|| all_on_b(&cluster).then_some(())).await;

    // b goes away and comes back: every group is handed back to it.
    down(&cluster, "b", true);
    eventually(|| {
        (0..GROUPS)
            .all(|n| cluster.leader(n).is_some_and(|l| l != b))
            .then_some(())
    })
    .await;
    down(&cluster, "b", false);
    eventually(|| all_on_b(&cluster).then_some(())).await;
    for runtime in cluster.runtimes() {
        assert!(runtime.placed_transfers_peak() <= PERMITS);
    }
    assert!(cluster.runtime("a").placed_transfers_peak() > 0);
    cluster.stop().await;
}

/// openraft's own election timer stays off until the ticker sees the
/// leader is gone, so without the ticker nobody stands. Forming a group
/// needs no timer: the member told to form it stands at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_the_ticker_no_timeout_is_noticed() {
    let mut cluster = Cluster::new(false);
    cluster.open(0).await;
    cluster
        .runtime("a")
        .initialize(&shard(0), members())
        .await
        .expect("initialize");
    let first = cluster.elected(0).await;
    assert_eq!(first, MemberId::new("a", 1));
    let term = cluster.statuses(0)[0].term;

    // The leader is gone, and nobody looks at the clock.
    cluster.net.cut.lock().insert("a".into());
    tokio::time::sleep(timers().election_max * 3).await;
    for broker in ["b", "c"] {
        let status = cluster.runtime(broker).status(&shard(0)).expect("status");
        assert_eq!(status.role, Role::Follower, "{status:?}");
        assert_eq!(status.term, term, "{status:?}");
        // The status names no leader once the member stops hearing it, but
        // openraft itself has noticed nothing.
        let group = cluster.runtime(broker).group(&shard(0)).expect("group");
        let named = {
            use openraft::async_runtime::watch::WatchReceiver;
            group
                .raft()
                .metrics()
                .borrow_watched()
                .current_leader
                .clone()
        };
        assert_eq!(named.as_ref(), Some(&first), "{status:?}");
    }

    for broker in ["b", "c"] {
        cluster.runtime(broker).start_ticker();
    }
    let second = cluster.elected(0).await;
    assert_ne!(second, first);
    cluster.stop().await;
}

/// The member that forms a group asks the others first. Only answers of
/// "no vote, no entry" from every one of them let it form; silence does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_blank_needs_a_blank_answer_from_every_other_member() {
    let mut cluster = Cluster::new(false);
    cluster.open(0).await;
    let (a, key) = (cluster.runtime("a"), shard(0));
    let within = Duration::from_secs(5);
    a.peers_blank(&key, &members(), within)
        .await
        .expect("every member is blank");
    // The question is a pre-vote: it leaves the members asked as they were.
    for status in cluster.statuses(0) {
        assert_eq!(status.term, 0, "{status:?}");
    }

    cluster.net.cut.lock().insert("c".into());
    match a.peers_blank(&key, &members(), within).await {
        Err(NotBlank::Unanswered(member, _)) => assert_eq!(member, MemberId::new("c", 1)),
        other => panic!("a silent member counted as blank: {other:?}"),
    }
    cluster.net.cut.lock().clear();

    a.initialize(&key, members()).await.expect("initialize");
    cluster.elected(0).await;
    cluster.write(0, b"record").await;
    let b = cluster.runtime("b");
    match b.peers_blank(&key, &members(), within).await {
        Err(NotBlank::Formed(_)) => {}
        other => panic!("a formed group looked blank: {other:?}"),
    }
    cluster.stop().await;
}

/// A vote alone and an entry alone each mean a group reached the member.
/// A member can hold a vote and no entry after granting one in an election
/// that never got as far as an append.
#[test]
fn a_vote_or_an_entry_alone_is_not_blank() {
    use openraft::raft::VoteResponse;
    use openraft::type_config::alias::LogIdOf;
    let vote = |term: u64| {
        let leader = LeaderIdOf::<ShardTypes>::new(term, MemberId::new("a", 1));
        <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leader, false)
    };
    let answer = |term: u64, entry: bool| {
        let last = entry.then(|| LogIdOf::<ShardTypes>::new(1_u64.into(), 1));
        VoteResponse::<ShardTypes>::new(vote(term), last, false)
    };

    assert!(runtime::blank(&answer(0, false)));
    assert!(!runtime::blank(&answer(1, false)), "a vote alone");
    assert!(!runtime::blank(&answer(0, true)), "an entry alone");
    assert!(!runtime::blank(&answer(1, true)));
}

/// The ticker asks a group for a timer check only when its timer can have
/// run out: a leader once per heartbeat, a follower that hears its leader
/// never.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_group_whose_timer_is_due_is_ticked() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let ticks = |cluster: &Cluster| -> HashMap<MemberId, u64> {
        cluster
            .statuses(0)
            .into_iter()
            .map(|status| (status.member, status.ticks))
            .collect()
    };

    // A group just written to is not idle.
    cluster.write(0, b"record").await;
    let window = Duration::from_secs(3);
    let before = ticks(&cluster);
    tokio::time::sleep(window).await;
    let after = ticks(&cluster);
    assert_eq!(
        cluster.leader(0),
        Some(leader.clone()),
        "the leader changed"
    );

    let every_interval = (window.as_millis() / timers().tick.as_millis()) as u64;
    for (member, after) in after {
        let sent = after - before[&member];
        if member == leader {
            // One per heartbeat, 12 here, and far from one per interval.
            assert!((8..=20).contains(&sent), "{member}: {sent} checks");
        } else {
            assert!(sent <= 3, "{member}: {sent} checks of {every_interval}");
        }
    }
    cluster.stop().await;
}

fn pace() -> (super::group::Pace, super::group::Timers) {
    let millis = |duration: Duration| duration.as_millis() as u64;
    let config = timers();
    let timers = super::group::Timers {
        started: tokio::time::Instant::now(),
        tick: millis(config.tick),
        heartbeat: millis(config.heartbeat),
        peer_deadline: config.peer_deadline(),
        idle_heartbeat: millis(config.idle_heartbeat),
        idle_after: millis(config.idle_after),
        election_min: millis(config.election_min),
        election_max: millis(config.election_max),
        lease: millis(config.lease),
        max_elections_at_once: config.max_elections_at_once,
        commit_hold: config.commit_hold,
    };
    let pace = super::group::Pace::new(timers, &group(0), &MemberId::new("a", 1));
    (pace, timers)
}

/// A busy group heartbeats every 200 ms and an idle one every 2 s, and a
/// follower of an idle leader waits three of those before it may stand.
#[tokio::test(start_paused = true)]
async fn a_busy_group_beats_at_200_ms_and_an_idle_one_at_2_s() {
    let (pace, timers) = pace();
    let [b, c] = ["b", "c"].map(|broker| MemberId::new(broker, 1));
    let later = |millis: u64| tokio::time::advance(Duration::from_millis(millis));

    let entry = pace.sending(&b, true);
    pace.answered(&b, &entry);
    pace.answered(&c, &pace.sending(&c, true));
    assert_eq!(pace.leader_gap(timers.now()), 200);

    later(timers.idle_after - timers.heartbeat).await;
    pace.answered(&b, &pace.sending(&b, false));
    pace.answered(&c, &pace.sending(&c, false));
    later(timers.heartbeat).await;
    let (to_b, to_c) = (pace.sending(&b, false), pace.sending(&c, false));
    assert_eq!((to_b.gap, to_c.gap), (2000, 2000));
    pace.answered(&b, &to_b);
    pace.answered(&c, &to_c);
    assert_eq!(pace.leader_gap(timers.now()), 2000);

    pace.followed(Some(2000));
    let wait = pace.follower_wait();
    assert!((6000..6000 + timers.election_max).contains(&wait), "{wait}");
}

/// A re-elected leader has not waited through the silence that built up
/// while it was a follower, so a peer that answered before is still live,
/// and one that stays quiet for a window of its own reign is not.
#[tokio::test(start_paused = true)]
async fn a_new_leader_counts_a_peer_live_for_a_window_of_its_own() {
    let (pace, timers) = pace();
    let b = MemberId::new("b", 1);
    let later = |millis: u64| tokio::time::advance(Duration::from_millis(millis));

    pace.answered(&b, &pace.sending(&b, true));
    assert!(pace.live(1).contains(&b));

    let window = timers
        .silent()
        .max(2 * timers.idle_heartbeat + timers.election_min);
    later(window + 1).await;
    assert!(!pace.live(1).contains(&b), "silent through its own reign");
    assert!(pace.live(2).contains(&b), "a new reign has not waited yet");
    assert!(pace.live(2).contains(&b));

    later(window + 1).await;
    assert!(!pace.live(2).contains(&b));
}

/// The leader's side of the idle rule: it slows down only once every
/// follower has answered a heartbeat that named the idle gap, an entry
/// voids those answers, and a follower long silent no longer counts.
#[tokio::test(start_paused = true)]
async fn a_leader_slows_down_only_once_its_followers_know() {
    let (pace, timers) = pace();
    let [b, c] = ["b", "c"].map(|broker| MemberId::new(broker, 1));
    let (short, idle) = (timers.heartbeat, timers.idle_heartbeat);
    let later = |millis: u64| tokio::time::advance(Duration::from_millis(millis));

    // A new leader's first entry.
    let entry = pace.sending(&b, true);
    assert_eq!(entry.gap, short);
    pace.answered(&b, &entry);
    pace.answered(&c, &pace.sending(&c, true));
    assert_eq!(pace.leader_gap(timers.now()), short);

    // Idle: the heartbeats name the idle gap, at the short interval until
    // both followers have answered one.
    later(timers.idle_after - short).await;
    pace.answered(&b, &pace.sending(&b, false));
    pace.answered(&c, &pace.sending(&c, false));
    later(short).await;
    let to_b = pace.sending(&b, false);
    let to_c = pace.sending(&c, false);
    assert_eq!((to_b.gap, to_c.gap), (idle, idle));
    assert_eq!(pace.leader_gap(timers.now()), short);
    pace.answered(&b, &to_b);
    assert_eq!(pace.leader_gap(timers.now()), short, "c has not heard");
    pace.answered(&c, &to_c);
    assert_eq!(pace.leader_gap(timers.now()), idle);

    // A heartbeat c does not take: c may have restarted and forgotten the
    // gap, so the leader is fast again until c answers.
    let _lost = pace.sending(&c, false);
    pace.unanswered(&c);
    assert_eq!(pace.leader_gap(timers.now()), short, "c may have forgotten");
    pace.answered(&c, &pace.sending(&c, false));
    assert_eq!(pace.leader_gap(timers.now()), idle);

    // An entry: short again at once, and the old answers count for nothing
    // when the group next goes idle.
    later(10_000).await;
    let entry = pace.sending(&b, true);
    assert_eq!(entry.gap, short);
    pace.answered(&b, &entry);
    pace.answered(&c, &pace.sending(&c, true));
    assert_eq!(pace.leader_gap(timers.now()), short);
    // Heartbeats at the short gap, answered, until the group is idle again.
    later(timers.idle_after - short).await;
    pace.answered(&b, &pace.sending(&b, false));
    pace.answered(&c, &pace.sending(&c, false));
    later(short).await;
    assert_eq!(pace.leader_gap(timers.now()), short, "nobody has heard yet");
    pace.answered(&b, &pace.sending(&b, false));

    // c never answers. Once it has been silent for 5 s it stops holding
    // the leader back.
    later(timers.election_min + 2 * timers.election_max).await;
    pace.answered(&b, &pace.sending(&b, false));
    assert_eq!(pace.leader_gap(timers.now()), idle);
}

/// A resend naming the short gap, then a heartbeat naming the idle one. The
/// follower answers the heartbeat first and handles the resend last, once
/// its fsync ends. The resend's gap must not overwrite the heartbeat's,
/// which the leader has slowed down on (#2595).
#[tokio::test(start_paused = true)]
async fn a_short_gap_append_handled_after_a_later_heartbeat_is_not_stored() {
    let (leader, timers) = pace();
    let [b, c] = ["b", "c"].map(|broker| MemberId::new(broker, 1));
    let follower = super::group::Pace::new(timers, &group(0), &b);
    let (short, idle) = (timers.heartbeat, timers.idle_heartbeat);
    let later = |millis: u64| tokio::time::advance(Duration::from_millis(millis));

    let entry = leader.sending(&b, true);
    follower.took(1, entry.gap, entry.seq);
    leader.answered(&b, &entry);
    leader.answered(&c, &leader.sending(&c, true));

    later(timers.idle_after - 1).await;
    let resend = leader.sending(&b, false);
    assert_eq!(resend.gap, short);
    later(1).await;
    let heartbeat = leader.sending(&b, false);
    assert_eq!(heartbeat.gap, idle);
    leader.answered(&c, &leader.sending(&c, false));

    follower.took(1, heartbeat.gap, heartbeat.seq);
    leader.answered(&b, &heartbeat);
    follower.took(1, resend.gap, resend.seq);
    leader.answered(&b, &resend);
    assert_eq!(leader.leader_gap(timers.now()), idle);
    let wait = follower.follower_wait();
    assert!(
        idle < wait,
        "leader silent for {idle} ms, follower waits {wait} ms"
    );
}

/// A resend naming the short gap spends long enough in transit that the
/// leader stops waiting for it and slows down on the next idle heartbeat.
/// The resend then reaches the follower and is handled at once, well inside
/// its deadline as the follower counts it. Its gap must not overwrite the
/// heartbeat's (#2600).
#[tokio::test(start_paused = true)]
async fn a_short_gap_append_late_in_transit_is_not_stored() {
    let (leader, timers) = pace();
    let b = MemberId::new("b", 1);
    let follower = super::group::Pace::new(timers, &group(0), &b);
    let (short, idle) = (timers.heartbeat, timers.idle_heartbeat);
    let later = |millis: u64| tokio::time::advance(Duration::from_millis(millis));

    let entry = leader.sending(&b, true);
    follower.took(1, entry.gap, entry.seq);
    leader.answered(&b, &entry);

    later(timers.idle_after - 1).await;
    let resend = leader.sending(&b, false);
    assert_eq!(resend.gap, short);
    later(short).await;
    leader.unanswered(&b);

    let heartbeat = leader.sending(&b, false);
    assert_eq!(heartbeat.gap, idle);
    follower.took(1, heartbeat.gap, heartbeat.seq);
    leader.answered(&b, &heartbeat);
    assert_eq!(leader.leader_gap(timers.now()), idle);

    follower.took(1, resend.gap, resend.seq);
    let wait = follower.follower_wait();
    assert!(
        idle < wait,
        "leader silent for {idle} ms, follower waits {wait} ms"
    );
}

/// A new leader numbers its appends on its own clock. Its first append is
/// stored even when its number is below the old leader's last one.
#[tokio::test(start_paused = true)]
async fn a_new_terms_gap_is_stored_whatever_its_number() {
    let (_, timers) = pace();
    let b = MemberId::new("b", 1);
    let follower = super::group::Pace::new(timers, &group(0), &b);
    follower.took(1, timers.idle_heartbeat, u64::MAX);
    let patient = follower.follower_wait();
    follower.took(2, timers.heartbeat, 0);
    assert!(
        follower.follower_wait() < patient,
        "the new leader's short gap was dropped"
    );
}

/// A leader numbers its sends in the order it picks their gaps, across
/// peers.
#[tokio::test(start_paused = true)]
async fn a_leaders_sends_are_numbered_in_order() {
    let (leader, _) = pace();
    let [b, c] = ["b", "c"].map(|broker| MemberId::new(broker, 1));
    let first = leader.sending(&b, false);
    let second = leader.sending(&c, true);
    let third = leader.sending(&b, false);
    assert!(first.seq < second.seq && second.seq < third.seq);
}

/// A transport that never answers.
struct Stalls;

#[async_trait]
impl RaftTransport for Stalls {
    async fn send(&self, _: RaftRequest) -> Result<RaftReply, Refused> {
        std::future::pending().await
    }
}

/// openraft drops an append it stops waiting for. That counts as
/// unanswered, so the leader still slows down on the next idle heartbeat.
#[tokio::test(start_paused = true)]
async fn a_dropped_append_does_not_keep_its_leader_fast() {
    use openraft::network::RPCOption;
    use openraft::raft::AppendEntriesRequest;
    use openraft_multi::GroupRouter;
    let (pace, timers) = pace();
    let pace = Arc::new(pace);
    let router = super::network::Router::new(
        Arc::new(Stalls),
        Arc::clone(&pace),
        Arc::new(super::lease::Lease::new(Duration::from_secs(1))),
        Arc::new(super::written::Reports::new()),
        Arc::new(super::reach::Reach::new(
            tokio::time::Instant::now(),
            Duration::from_secs(1),
        )),
        Arc::new(super::reach::Refusals::new(group(0))),
        0,
        Arc::new(self::timers().raft(ShardKind::Stream).expect("timers")),
        Arc::default(),
    );
    let b = MemberId::new("b", 1);
    pace.answered(&b, &pace.sending(&b, true));

    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(
        LeaderIdOf::<ShardTypes>::new(2, MemberId::new("a", 1)),
        true,
    );
    let append = AppendEntriesRequest {
        vote,
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    };
    let call = router.append_entries(
        b.clone(),
        group(0),
        append,
        RPCOption::new(Duration::from_secs(1)),
    );
    tokio::time::timeout(Duration::from_millis(10), call)
        .await
        .expect_err("b never answers");

    tokio::time::advance(Duration::from_millis(timers.idle_after)).await;
    let heartbeat = pace.sending(&b, false);
    assert_eq!(heartbeat.gap, timers.idle_heartbeat);
    pace.answered(&b, &heartbeat);
    assert_eq!(pace.leader_gap(timers.now()), timers.idle_heartbeat);
}

/// A transport that counts what it is asked to send and answers nothing.
#[derive(Default)]
struct Counts(std::sync::atomic::AtomicUsize);

#[async_trait]
impl RaftTransport for Counts {
    async fn send(&self, _: RaftRequest) -> Result<RaftReply, Refused> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Err(Refused::Unreachable("counted".into()))
    }
}

/// A log line's bytes, for a test to read back.
#[derive(Clone, Default)]
struct Captured(Arc<parking_lot::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

/// A snapshot over the cap a member takes is not sent: the member would
/// refuse its first piece on every retry. The leader counts it and logs
/// the group and member once a minute, not on every retry.
#[tokio::test(start_paused = true)]
async fn a_snapshot_over_the_cap_is_not_sent_and_is_surfaced() {
    use openraft::errors::StreamingError;
    use openraft::network::RPCOption;
    use openraft::storage::Snapshot;
    use openraft_multi::GroupRouter;
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _local = ::metrics::set_default_local_recorder(&recorder);
    let logs = Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_ansi(false)
        .finish();
    let _logging = tracing::subscriber::set_default(subscriber);

    let (pace, _) = pace();
    let sent = Arc::new(Counts::default());
    let router = super::network::Router::new(
        Arc::clone(&sent) as Arc<dyn RaftTransport>,
        Arc::new(pace),
        Arc::new(super::lease::Lease::new(Duration::from_secs(1))),
        Arc::new(super::written::Reports::new()),
        Arc::new(super::reach::Reach::new(
            tokio::time::Instant::now(),
            Duration::from_secs(1),
        )),
        Arc::new(super::reach::Refusals::new(group(0))),
        0,
        Arc::new(self::timers().raft(ShardKind::Cache).expect("timers")),
        Arc::new(super::install::Unsendable::capped(16)),
    );
    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(
        LeaderIdOf::<ShardTypes>::new(2, MemberId::new("a", 1)),
        true,
    );
    let send = |len: usize| {
        let snapshot = Snapshot {
            meta: Default::default(),
            snapshot: super::machine::SnapshotData {
                bytes: Bytes::from(vec![0; len]),
                restored: None,
            },
        };
        router.full_snapshot(
            MemberId::new("b", 1),
            group(0),
            vote.clone(),
            snapshot,
            std::future::pending(),
            RPCOption::new(Duration::from_secs(1)),
        )
    };
    for _ in 0..2 {
        let refused = send(17).await.expect_err("over the cap");
        assert!(
            matches!(refused, StreamingError::Unreachable(_)),
            "{refused}"
        );
    }
    assert_eq!(sent.0.load(std::sync::atomic::Ordering::Relaxed), 0);
    let rendered = metrics.render();
    assert!(
        rendered.contains(&format!("{} 2", super::install::UNSENDABLE_TOTAL)),
        "{rendered}"
    );
    let logged = String::from_utf8(logs.0.lock().clone()).expect("utf-8");
    assert_eq!(logged.matches("over the cap").count(), 1, "{logged}");
    assert!(logged.contains(&group(0).to_string()), "{logged}");
    assert!(logged.contains("member=b#1"), "{logged}");

    // One that fits is sent.
    send(16).await.expect_err("the transport answers nothing");
    assert_eq!(sent.0.load(std::sync::atomic::Ordering::Relaxed), 1);
}

/// A transport whose answer to this group is always `Slow`.
struct AlwaysSlow;

#[async_trait]
impl RaftTransport for AlwaysSlow {
    async fn send(&self, _: RaftRequest) -> Result<RaftReply, Refused> {
        Err(Refused::Slow(Box::new(super::network::Addressee {
            group: group(0),
            to: MemberId::new("b", 1),
        })))
    }
}

/// A group cut as `Slow` is late, not unreachable. An `Unreachable` error
/// ranks past openraft's backoff threshold and would stall the group's
/// replication to a broker that is up.
#[tokio::test(start_paused = true)]
async fn a_slow_answer_does_not_make_openraft_back_off() {
    use openraft::errors::RPCError;
    use openraft::network::RPCOption;
    use openraft::raft::AppendEntriesRequest;
    use openraft_multi::GroupRouter;
    let (pace, _) = pace();
    let router = super::network::Router::new(
        Arc::new(AlwaysSlow),
        Arc::new(pace),
        Arc::new(super::lease::Lease::new(Duration::from_secs(1))),
        Arc::new(super::written::Reports::new()),
        Arc::new(super::reach::Reach::new(
            tokio::time::Instant::now(),
            Duration::from_secs(1),
        )),
        Arc::new(super::reach::Refusals::new(group(0))),
        0,
        Arc::new(self::timers().raft(ShardKind::Stream).expect("timers")),
        Arc::default(),
    );
    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(
        LeaderIdOf::<ShardTypes>::new(2, MemberId::new("a", 1)),
        true,
    );
    let append = AppendEntriesRequest {
        vote,
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    };
    let error = router
        .append_entries(
            MemberId::new("b", 1),
            group(0),
            append,
            RPCOption::new(Duration::from_secs(1)),
        )
        .await
        .expect_err("slow is an error");
    assert!(
        matches!(error, RPCError::Network(_)),
        "a slow answer must rank low, got {error:?}"
    );
}

/// A requester to a broker that answers nothing: a call sent while `hang` is
/// set never returns, and every other call finds this broker's in-flight
/// budget full.
struct HungThenBusy(Arc<std::sync::atomic::AtomicBool>);

impl crate::peer::PeerRequester for HungThenBusy {
    async fn request(
        &self,
        node_id: &str,
        _addr: std::net::SocketAddr,
        _message: felix_wire::internal::InternalMessage,
    ) -> Result<felix_wire::internal::InternalMessage, crate::peer::PeerError> {
        if self.0.load(std::sync::atomic::Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        Err(crate::peer::PeerError::Busy {
            node_id: node_id.into(),
            detail: "full".into(),
        })
    }

    async fn capabilities(
        &self,
        _node_id: &str,
        _addr: std::net::SocketAddr,
    ) -> Result<felix_wire::internal::PeerCapabilities, crate::peer::PeerError> {
        Ok(felix_wire::internal::PeerCapabilities::RAFT)
    }

    async fn raft_offer(
        &self,
        _node_id: &str,
        _addr: std::net::SocketAddr,
    ) -> Result<crate::peer::RaftOffer, crate::peer::PeerError> {
        Ok(crate::peer::RaftOffer {
            capabilities: felix_wire::internal::PeerCapabilities::RAFT,
            layouts: Some(super::wire::LAYOUTS),
        })
    }
}

/// A black-holed broker fills this broker's budget, so later appends are
/// never sent. Those must not count as answers, or the timeouts of the
/// appends stuck in flight never add up to the broker being down.
#[tokio::test(start_paused = true)]
async fn a_full_local_budget_does_not_hide_a_hung_peer_from_the_down_count() {
    use openraft::errors::RPCError;
    use openraft::network::RPCOption;
    use openraft::raft::AppendEntriesRequest;
    use openraft_multi::GroupRouter;
    let (pace, _) = pace();
    let hang = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let reach = Arc::new(super::reach::Reach::new(
        tokio::time::Instant::now(),
        Duration::from_secs(1),
    ));
    let addresses: Arc<dyn super::peer::PeerAddresses> =
        Arc::new(|_: &str| Some("127.0.0.1:1".parse().expect("addr")));
    let router = Arc::new(super::network::Router::new(
        Arc::new(super::peer::PeerTransport::new(
            HungThenBusy(Arc::clone(&hang)),
            addresses,
        )),
        Arc::new(pace),
        Arc::new(super::lease::Lease::new(Duration::from_secs(1))),
        Arc::new(super::written::Reports::new()),
        Arc::clone(&reach),
        Arc::new(super::reach::Refusals::new(group(0))),
        0,
        Arc::new(self::timers().raft(ShardKind::Stream).expect("timers")),
        Arc::default(),
    ));
    let append = |router: Arc<super::network::Router>| {
        tokio::spawn(async move {
            let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(
                LeaderIdOf::<ShardTypes>::new(2, MemberId::new("a", 1)),
                true,
            );
            let append = AppendEntriesRequest {
                vote,
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: None,
            };
            router
                .append_entries(
                    MemberId::new("b", 1),
                    group(0),
                    append,
                    RPCOption::new(Duration::from_secs(1)),
                )
                .await
        })
    };
    // One append in flight at the start and one sent later, each hanging
    // until its deadline, with unsent appends between them every 100 ms.
    let first = append(Arc::clone(&router));
    tokio::task::yield_now().await;
    hang.store(false, std::sync::atomic::Ordering::SeqCst);
    let mut later = None;
    for tick in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if tick == 11 {
            hang.store(true, std::sync::atomic::Ordering::SeqCst);
            later = Some(append(Arc::clone(&router)));
            tokio::task::yield_now().await;
            hang.store(false, std::sync::atomic::Ordering::SeqCst);
        } else {
            let error = append(Arc::clone(&router))
                .await
                .expect("join")
                .expect_err("not sent");
            assert!(
                matches!(error, RPCError::Network(_)),
                "an unsent append must not back openraft off, got {error:?}"
            );
        }
    }
    first.await.expect("join").expect_err("timed out");
    later
        .expect("sent")
        .await
        .expect("join")
        .expect_err("timed out");
    assert!(
        reach.down("b"),
        "unsent appends kept resetting the failures of a peer that answers nothing"
    );
}

/// Sending an entry again, to a member that did not take it or one catching
/// up, does not make an idle group busy. Only an entry no append has
/// carried before does (#2567).
#[tokio::test(start_paused = true)]
async fn only_an_entry_sent_for_the_first_time_makes_a_group_busy() {
    use openraft::type_config::alias::LogIdOf;
    let (pace, timers) = pace();
    let [b, c] = ["b", "c"].map(|broker| MemberId::new(broker, 1));
    let entry = |term: u64, index: u64| LogIdOf::<ShardTypes>::new(term.into(), index);
    assert!(pace.new_entries(&entry(1, 1)));
    let sent = pace.sending(&b, true);
    pace.answered(&b, &sent);
    assert!(!pace.new_entries(&entry(1, 1)), "the same entry to c");
    let _lost = pace.sending(&c, false);
    pace.unanswered(&c);

    // Past the idle wait and c's silence, b answers an idle heartbeat.
    tokio::time::advance(Duration::from_millis(
        timers.election_min + 2 * timers.election_max,
    ))
    .await;
    pace.answered(&b, &pace.sending(&b, false));
    assert_eq!(pace.leader_gap(timers.now()), timers.idle_heartbeat);

    // The retry to c carries the same entry: still idle.
    assert!(!pace.new_entries(&entry(1, 1)));
    let retry = pace.sending(&c, false);
    assert_eq!(retry.gap, timers.idle_heartbeat);
    pace.unanswered(&c);
    assert_eq!(pace.leader_gap(timers.now()), timers.idle_heartbeat);

    // A later entry, or one at a lower index under a later term, is new.
    assert!(pace.new_entries(&entry(1, 2)));
    assert!(pace.new_entries(&entry(2, 2)));
    assert!(!pace.new_entries(&entry(1, 3)));
}

/// The follower's side: it waits by the gap its leader last named, three
/// idle heartbeats at least, and a vote or a short gap ends the long wait.
#[tokio::test(start_paused = true)]
async fn a_follower_waits_by_the_gap_its_leader_named() {
    let (pace, timers) = pace();
    assert_eq!(pace.follower_wait(), timers.election_min);
    pace.followed(Some(timers.idle_heartbeat));
    let patient = pace.follower_wait();
    assert!(patient >= 3 * timers.idle_heartbeat, "{patient}");
    assert!(patient < 3 * timers.idle_heartbeat + timers.election_max);
    // An append from a build that names no gap is taken as the short one.
    pace.followed(Some(0));
    assert_eq!(pace.follower_wait(), timers.election_min);
    pace.followed(Some(timers.idle_heartbeat));
    pace.voted();
    assert_eq!(pace.follower_wait(), timers.election_min);
}

/// The gap comes from a peer. Whatever it says, a follower waits no longer
/// than it would for the idle gap it names itself.
#[tokio::test(start_paused = true)]
async fn a_gap_from_the_wire_is_held_to_the_idle_interval() {
    let (pace, timers) = pace();
    pace.followed(Some(timers.idle_heartbeat));
    let longest = pace.follower_wait();
    for huge in [timers.idle_heartbeat + 1, u64::MAX / 3 + 1, u64::MAX] {
        pace.followed(Some(huge));
        assert_eq!(pace.follower_wait(), longest, "a gap of {huge}");
    }
}

/// A follower that restarts forgets the idle gap and stands as soon as
/// openraft lets it. Its leader finds out from the first heartbeat the
/// follower does not take, and heartbeats fast again, so losing the next
/// ones costs the leader nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_follower_that_misses_idle_heartbeats_does_not_stand() {
    use std::sync::atomic::Ordering::Relaxed;
    // The follower may stand 3.8 s after it starts. Two lost heartbeats at
    // the idle interval would leave it unheard for almost 6 s.
    let idle = RuntimeConfig {
        idle_after: Duration::from_secs(1),
        election_min: Duration::from_millis(1800),
        ..timers()
    };
    let mut cluster = Cluster::with(idle, true);
    cluster.form(0).await;
    let last = cluster.write(0, b"record").await;
    cluster.committed_everywhere(0, last).await;
    let leader = cluster.elected(0).await;
    let term = cluster.statuses(0)[0].term;
    let follower = *BROKERS
        .iter()
        .find(|broker| ***broker != *leader.broker)
        .expect("a follower");
    let checks = |cluster: &Cluster| -> u64 {
        let status = cluster.runtime(&leader.broker).status(&shard(0));
        status.expect("group").ticks
    };

    // Idle, and slow. Restart the follower just after a heartbeat.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let seen = checks(&cluster);
    while checks(&cluster) == seen {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let runtime = cluster.runtime(follower);
    assert!(runtime.close(&shard(0)).await);
    let log = cluster
        .logs
        .remove(&(follower.to_string(), 0))
        .expect("log");
    log.close().await.expect("close");
    let log = open_log(cluster.root.path(), follower, 0, log_config());
    cluster.logs.insert((follower.into(), 0), log.clone());
    *cluster.net.lose_idle_to.lock() = Some(follower.into());
    cluster.net.lose_idle.store(2, Relaxed);
    runtime.open(group(0), 1, log).await.expect("reopen");

    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(cluster.net.lost_idle.load(Relaxed), 2);
    assert_eq!(cluster.leader(0), Some(leader), "the leader changed");
    for status in cluster.statuses(0) {
        assert_eq!(status.term, term, "{}: an election ran", status.member);
    }
    cluster.stop().await;
}

/// A group with no writes heartbeats at the idle interval, and a write
/// brings the short one back. The first idle heartbeats are lost on the way:
/// the leader stays fast until its followers have heard, so nobody stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_group_heartbeats_slowly_until_it_is_written_to() {
    use std::sync::atomic::Ordering::Relaxed;
    let idle = RuntimeConfig {
        idle_after: Duration::from_secs(1),
        ..timers()
    };
    let mut cluster = Cluster::with(idle, true);
    cluster.net.lose_idle.store(6, Relaxed);
    cluster.form(0).await;
    cluster.write(0, b"record").await;
    let leader = cluster.elected(0).await;
    let term = cluster.statuses(0)[0].term;
    let checks = |cluster: &Cluster| -> u64 {
        let status = cluster.runtime(&leader.broker).status(&shard(0));
        status.expect("group").ticks
    };

    // Idle after a second, slow once the lost messages have been resent.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(cluster.net.lost_idle.load(Relaxed), 6);
    // About 2 s apart (the idle heartbeat plus a tick), so 7 s holds 3 or
    // 4; the short interval would make about 35. The upper bound leaves room
    // for a beat or two made fast by a heartbeat that timed out under load.
    let window = Duration::from_secs(7);
    let before = checks(&cluster);
    tokio::time::sleep(window).await;
    let slow = checks(&cluster) - before;
    assert!((2..=8).contains(&slow), "{slow} checks while idle");

    // Write a little after a slow check, once the ticker has seen that the
    // next is a whole idle interval away and has stopped looking at the
    // group. The write has to bring the next check forward all the same.
    let seen = checks(&cluster);
    while checks(&cluster) == seen {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(3 * timers().tick).await;
    let before = checks(&cluster);
    cluster.write(0, b"record").await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let soon = checks(&cluster) - before;
    assert!(soon >= 1, "no check within 600 ms of a write");
    tokio::time::sleep(Duration::from_millis(600)).await;
    let fast = checks(&cluster) - before;
    assert!(fast >= 3, "{fast} checks after a write");

    assert_eq!(
        cluster.leader(0),
        Some(leader.clone()),
        "the leader changed"
    );
    for status in cluster.statuses(0) {
        assert_eq!(status.term, term, "{}: an election ran", status.member);
    }
    cluster.stop().await;
}

/// Many groups formed in the same moment all elect: a round of votes, each
/// with its own fsyncs, does not outlast the election timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg_attr(
    target_os = "macos",
    ignore = "creating and renaming the vote files is too slow there (#2317)"
)]
async fn many_groups_told_at_once_all_elect() {
    const GROUPS: u32 = 40;
    let mut cluster = Cluster::new(true);
    for n in 0..GROUPS {
        cluster.open(n).await;
    }
    let told = (0..GROUPS).flat_map(|n| {
        cluster
            .runtimes()
            .into_iter()
            .map(move |runtime| async move {
                runtime
                    .initialize(&shard(n), members())
                    .await
                    .expect("initialize");
            })
    });
    futures::future::join_all(told).await;
    let settle = Duration::from_secs(30);
    let all = async {
        for n in 0..GROUPS {
            cluster.elected(n).await;
            cluster.write(n, b"record").await;
        }
    };
    let started = std::time::Instant::now();
    let settled = tokio::time::timeout(settle, all).await;
    let terms: Vec<u64> = (0..GROUPS)
        .flat_map(|n| cluster.statuses(n))
        .map(|status| status.term)
        .collect();
    let led = (0..GROUPS).filter(|n| cluster.leader(*n).is_some()).count();
    let loads: Vec<_> = cluster
        .runtimes()
        .iter()
        .map(|runtime| runtime.election_load())
        .collect();
    println!(
        "told at once: {led} of {GROUPS} led after {:?}, highest term {:?}, {loads:?}",
        started.elapsed(),
        terms.iter().max()
    );
    assert!(
        settled.is_ok(),
        "{led} of {GROUPS} groups led after {:?}, highest term {:?}",
        started.elapsed(),
        terms.iter().max()
    );
    cluster.stop().await;
}

/// Groups formed at once on a broker with a bound of three: no more than
/// three of its members stand at any moment, and every group still elects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broker_bounds_the_elections_it_starts() {
    const GROUPS: u32 = 30;
    const BOUND: usize = 3;
    let config = RuntimeConfig {
        max_elections_at_once: BOUND,
        ..timers()
    };
    let mut cluster = Cluster::with(config, true);
    for n in 0..GROUPS {
        cluster.open(n).await;
    }
    let told = (0..GROUPS).flat_map(|n| {
        cluster
            .runtimes()
            .into_iter()
            .map(move |runtime| async move {
                runtime
                    .initialize(&shard(n), members())
                    .await
                    .expect("initialize");
            })
    });
    futures::future::join_all(told).await;
    let runtimes = cluster.runtimes();
    let (mut most, mut first) = (0, 0);
    let all = async {
        loop {
            for runtime in &runtimes {
                // The ticker's count, not members with the timer on: a
                // leader turns its own timer on outside the bound, and one
                // just deposed keeps it on until it hears the new leader.
                let load = runtime.election_load();
                let standing = load.in_flight;
                // The limit stays at the bound until 8 elections have won,
                // and one load is a single reading of both.
                if load.won < 8 {
                    first = first.max(standing);
                }
                most = most.max(standing);
            }
            if (0..GROUPS).all(|n| cluster.leader(n).is_some()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(PATIENCE, all)
        .await
        .expect("every group elects");
    assert!(
        first <= BOUND,
        "{first} members stood at once before 8 elections won"
    );
    // After that the limit may probe up to four times the bound.
    let ceiling = BOUND * 4;
    assert!(
        most <= ceiling,
        "{most} members stood at once on one broker"
    );
    for runtime in &runtimes {
        let load = runtime.election_load();
        assert!(load.peak <= ceiling, "{load:?}");
    }
    assert!(
        runtimes
            .iter()
            .any(|runtime| runtime.election_load().peak >= BOUND),
        "the bound was never reached"
    );
    cluster.stop().await;
}

/// An append is reported written, then flushed, at the entry's index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_is_reported_written_and_flushed() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let runtime = cluster.runtime(&leader.broker);
    let mut positions = runtime.log_positions(&shard(0)).expect("group");
    let index = cluster.write(0, b"record").await;
    let flushed = positions
        .wait_for(|at| {
            at.flushed
                .is_some_and(|flushed| flushed.index >= Index::new(index))
        })
        .await
        .expect("open")
        .to_owned();
    let written = flushed.written.expect("written before it is flushed");
    assert!(written.index >= Index::new(index));
    cluster.committed_everywhere(0, index).await;
    // openraft counts a follower's entry toward its local commit once the
    // append is accepted, which can be before the log has written it.
    eventually(|| {
        cluster
            .statuses(0)
            .iter()
            .all(|status| {
                status
                    .flushed
                    .is_some_and(|at| at.index >= Index::new(index))
            })
            .then_some(())
    })
    .await;
    for status in cluster.statuses(0) {
        let term = status.term;
        assert_eq!(
            status.written,
            Some(LogPoint {
                term,
                index: Index::new(index)
            })
        );
        assert_eq!(status.flushed, status.written, "{}", status.member);
    }
    cluster.stop().await;
}

/// The threads `follow_commits` passes have run on, in any test.
static FOLLOWED_ON: parking_lot::Mutex<Vec<String>> = parking_lot::Mutex::new(Vec::new());

pub(super) fn followed_on(thread: Option<&str>) {
    FOLLOWED_ON
        .lock()
        .push(thread.unwrap_or("unnamed").to_owned());
}

/// With group threads, each group's openraft core and the tasks it spawns
/// run on the group's thread, and a write still commits everywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_groups_core_runs_on_its_group_thread() {
    let threads = RuntimeConfig {
        group_threads: 2,
        ..timers()
    };
    let mut cluster = Cluster::with(threads, true);
    for n in 0..3 {
        cluster.form(n).await;
    }
    let leader = cluster.elected(0).await;
    let runtime = cluster.runtime(&leader.broker);
    assert_eq!(runtime.group_thread_loads(), vec![2, 1]);
    let group = runtime.group(&shard(0)).expect("group");
    let core = group
        .raft()
        .with_raft_state(|_| std::thread::current().name().map(str::to_owned))
        .await
        .expect("core");
    let task = group
        .runtime()
        .spawn(async { std::thread::current().name().map(str::to_owned) })
        .await
        .expect("task");
    for on in [core, task] {
        assert!(
            on.as_deref()
                .is_some_and(|name| name.starts_with("felix-raft-group-")),
            "ran on {on:?}"
        );
    }
    let thread = group.runtime().clone();
    drop(group);
    let index = cluster.write(0, b"record").await;
    cluster.committed_everywhere(0, index).await;
    cluster.stop().await;
    assert_eq!(runtime.group_thread_loads(), vec![0, 0]);
    // Shutdown stops the threads, though `runtime` is still held.
    eventually(|| {
        let spawned = thread.spawn(async {});
        futures::FutureExt::now_or_never(spawned)
            .is_some_and(|ran| ran.is_err())
            .then_some(())
    })
    .await;
}

/// A proposer's token comes back from the leader's own append with the
/// record's index and term, while the record cannot commit: both followers
/// are cut off, so `client_write` has nothing to answer with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_proposed_record_is_reported_written_before_it_commits() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let before = cluster.write(0, b"committed").await;
    cluster.committed_everywhere(0, before).await;
    let leader = cluster.elected(0).await;
    let runtime = cluster.runtime(&leader.broker);
    let member = runtime.group(&shard(0)).expect("group");
    let term = runtime.status(&shard(0)).expect("status").term;

    for broker in BROKERS.iter().filter(|broker| **broker != &*leader.broker) {
        cluster.net.cut.lock().insert((*broker).into());
    }
    let (token, written) = WrittenToken::channel();
    let command = Command {
        offset_rule: false,
        packed: 0,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        timestamp_micros: 1_700_000_000,
        payload: Bytes::from_static(b"proposed"),
        producer: None,
        written: Some(token),
        headers: None,
        publisher: None,
    };
    let raft = member.raft().clone();
    let mut write = tokio::spawn(async move { raft.client_write(command).await });

    let at = tokio::time::timeout(PATIENCE, written)
        .await
        .expect("the token resolves")
        .expect("written");
    assert_eq!(
        at,
        felix_storage::raft_log::WrittenPoint {
            point: LogPoint {
                term,
                index: Index::new(before + 1)
            },
            base_offset: before + 1,
            next_offset: before + 2,
        }
    );
    let at = at.point;
    let status = runtime.status(&shard(0)).expect("status");
    assert_eq!(status.committed, Some(before));
    assert!(
        status
            .written
            .is_some_and(|written| written.index >= at.index)
    );
    // A leader deposed meanwhile refuses the write. It never reports it done.
    assert!(
        !matches!(
            futures::FutureExt::now_or_never(&mut write),
            Some(Ok(Ok(_)))
        ),
        "the write was answered with no follower reachable"
    );
    cluster.net.cut.lock().clear();
    write.abort();
    cluster.stop().await;
}

/// The token is not part of what a peer is sent.
#[test]
fn a_commands_token_is_not_serialized() {
    let (token, _written) = WrittenToken::channel();
    let command = Command {
        offset_rule: false,
        packed: 0,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        timestamp_micros: 7,
        payload: Bytes::from_static(b"p"),
        producer: None,
        written: Some(token),
        headers: None,
        publisher: None,
    };
    let sent = serde_json::to_value(&command).expect("json");
    assert_eq!(
        sent.as_object().expect("object").keys().collect::<Vec<_>>(),
        [
            "commit",
            "expected",
            "group",
            "headers",
            "payload",
            "producer",
            "publisher",
            "timestamp_micros",
            "trim"
        ]
    );
    let received: Command = serde_json::from_value(sent).expect("json");
    assert!(received.written.is_none());
    assert_eq!(received, command);
}

/// A group whose queue is full takes no timer check. Its checks are dropped
/// and counted, and the other groups on the broker still get theirs.
///
/// The core is parked by blocking its thread, which with group threads
/// would also stop the groups placed beside it. With at least as many
/// threads as groups, the stuck one has its thread to itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stuck_group_does_not_hold_up_the_rest() {
    let threads = match test_group_threads() {
        0 => 0,
        _ => 4,
    };
    let config = RuntimeConfig {
        group_threads: threads,
        ..timers()
    };
    let mut cluster = Cluster::with(config, false);
    cluster.open(0).await;
    let stuck = cluster.runtime("a").group(&shard(0)).expect("group");

    // Park the group's core, then fill its queue, so a timer check waits.
    let (release, parked) = std::sync::mpsc::channel::<()>();
    stuck
        .raft()
        .external_request(move |_| {
            let _ = parked.recv();
        })
        .await
        .expect("park");
    // openraft's default queue length, which the runtime does not change.
    let queue = stuck.raft().config().api_channel_size.unwrap_or(65536);
    for _ in 0..queue {
        stuck.raft().trigger().tick().await.expect("fill");
    }
    assert_eq!(
        cluster
            .runtime("a")
            .status(&shard(0))
            .expect("status")
            .dropped_ticks,
        0
    );

    for runtime in cluster.runtimes() {
        runtime.start_ticker();
    }
    for n in 1..4 {
        cluster.form(n).await;
    }
    for n in 1..4 {
        cluster.elected(n).await;
        cluster.write(n, b"record").await;
    }
    // Wait on the ticker, not on how long the writes took: in a slow build
    // they can finish before its first deadline has passed.
    let stuck_dropped = || {
        let status = cluster.runtime("a").status(&shard(0)).expect("status");
        (status.dropped_ticks > 0).then_some(())
    };
    eventually(stuck_dropped).await;
    // And while it stays stuck, the ticker goes on to later intervals: each
    // other group's leader is checked again.
    let ticks = |n: u32| -> u64 {
        let statuses = cluster
            .runtimes()
            .into_iter()
            .map(|runtime| runtime.status(&shard(n)));
        statuses.map(|status| status.expect("status").ticks).sum()
    };
    let before: Vec<u64> = (1..4).map(ticks).collect();
    eventually(|| {
        (1..4)
            .zip(&before)
            .all(|(n, was)| ticks(n) > *was)
            .then_some(())
    })
    .await;

    release.send(()).expect("release");
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_stops_every_group_and_refuses_new_ones() {
    let mut cluster = Cluster::new(true);
    for n in 0..4 {
        cluster.form(n).await;
    }
    cluster.elected(0).await;
    let runtime = cluster.runtime("a");
    let spare = open_log(cluster.root.path(), "a", 9, log_config());

    cluster.stop().await;

    assert_eq!(runtime.groups(), 0);
    assert_eq!(runtime.status(&shard(0)), None);
    assert!(!runtime.close(&shard(0)).await);
    assert!(matches!(
        runtime.open(group(9), 1, spare).await,
        Err(OpenError::Closed)
    ));
    // Every group's tasks are gone: nothing else still holds the transport.
    drop(runtime);
    let net = Arc::clone(&cluster.net);
    eventually(|| (Arc::strong_count(&net) == 2).then_some(())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_one_group_leaves_the_others() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    cluster.form(1).await;
    cluster.elected(0).await;

    let runtime = cluster.runtime("a");
    assert!(runtime.close(&shard(0)).await);
    assert!(!runtime.close(&shard(0)).await);
    assert_eq!(runtime.groups(), 1);
    assert_eq!(runtime.status(&shard(0)), None);

    // The other two members of group 0 still make a majority.
    cluster.write(0, b"without a").await;
    cluster.write(1, b"untouched").await;

    // The log is the caller's: close it, and the shard can be opened again.
    let log = cluster.logs.remove(&("a".to_string(), 0)).expect("log");
    log.close().await.expect("close");
    let log = open_log(cluster.root.path(), "a", 0, log_config());
    cluster.logs.insert(("a".into(), 0), log.clone());
    runtime.open(group(0), 1, log).await.expect("reopen");
    let last = cluster.write(0, b"with a again").await;
    eventually(|| (runtime.status(&shard(0))?.committed >= Some(last)).then_some(())).await;
    cluster.stop().await;
}

/// `holds`, `hears_leader` and `leader_hint` answer as the status would, for a member that
/// is missing, running, stopped in place, or closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn holds_and_hears_leader_agree_with_status() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    cluster.form(1).await;
    let leader = cluster.elected(0).await;
    let runtime = cluster.runtime(&leader.broker);
    let agrees = |n| {
        let status = runtime.status(&shard(n));
        runtime.holds(&shard(n)) == status.is_some()
            && runtime.hears_leader(&shard(n))
                == status.as_ref().map(|status| status.leader.is_some())
            && runtime.group(&shard(n)).map(|group| group.leader_hint())
                == status.map(|status| (status.leader_hint, status.term))
    };

    assert!(!runtime.holds(&shard(7)));
    assert_eq!(runtime.hears_leader(&shard(7)), None);
    assert!(runtime.holds(&shard(0)));
    eventually(|| (runtime.hears_leader(&shard(0)) == Some(true)).then_some(())).await;
    assert!(agrees(0));

    // Stopped under the registry: still held, as the status still says.
    let stopped = runtime.group(&shard(1)).expect("group");
    stopped.raft().shutdown().await.expect("shutdown");
    eventually(|| (stopped.status().role == Role::Stopped).then_some(())).await;
    assert!(runtime.holds(&shard(1)));
    // Whether it still hears a leader is time-based, so only its presence is checked.
    assert!(runtime.status(&shard(1)).is_some());
    assert!(runtime.hears_leader(&shard(1)).is_some());

    assert!(runtime.close(&shard(0)).await);
    assert!(!runtime.holds(&shard(0)));
    assert_eq!(runtime.hears_leader(&shard(0)), None);
    assert!(agrees(0));
    drop(stopped);
    cluster.stop().await;
}

/// A close holds the shard until its member has stopped. An open that
/// races it is refused, so two members never run on one log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_that_races_a_close_is_refused_until_the_member_stops() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let runtime = cluster.runtime("a");
    let closing = runtime.group(&shard(0)).expect("group");

    // Park the member's core, so it cannot stop until released. Wait until
    // the core is in it: a shutdown sent before then stops the member first.
    let (release, parked) = std::sync::mpsc::channel::<()>();
    let (in_park, entered) = std::sync::mpsc::channel::<()>();
    closing
        .raft()
        .external_request(move |_| {
            let _ = in_park.send(());
            let _ = parked.recv();
        })
        .await
        .expect("park");
    eventually(|| entered.try_recv().ok()).await;
    let close = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.close(&shard(0)).await }
    });
    eventually(|| runtime.status(&shard(0)).is_none().then_some(())).await;
    assert!(!runtime.holds(&shard(0)), "a closing member is not held");

    let log = cluster.logs[&("a".to_string(), 0)].clone();
    for _ in 0..20 {
        let opened = runtime.open(group(0), 1, log.clone()).await;
        assert!(
            matches!(opened, Err(OpenError::Closing)),
            "a second member started while the first was still running: {opened:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!close.is_finished());
    assert_ne!(closing.status().role, Role::Stopped);

    // A caller that gave up on its close and tries again waits for the same
    // stop. Told "no group" now, it would close the log under a member that
    // can still write.
    let retried = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.close(&shard(0)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !retried.is_finished(),
        "a retried close returned while the member was still running"
    );

    release.send(()).expect("release");
    assert!(retried.await.expect("retried close"));
    assert_eq!(closing.status().role, Role::Stopped);
    assert!(close.await.expect("close"));
    drop(closing);

    let log = cluster.logs.remove(&("a".to_string(), 0)).expect("log");
    log.close().await.expect("close");
    let log = open_log(cluster.root.path(), "a", 0, log_config());
    cluster.logs.insert(("a".into(), 0), log.clone());
    runtime.open(group(0), 1, log).await.expect("reopen");
    let last = cluster.write(0, b"with a again").await;
    eventually(|| (runtime.status(&shard(0))?.committed >= Some(last)).then_some(())).await;
    cluster.stop().await;
}

/// A ticker that panics is started again, and counted. Without one no group
/// on the broker would heartbeat or notice a timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ticker_that_panics_is_started_again() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let term = cluster.statuses(0)[0].term;
    let runtime = cluster.runtime(&leader.broker);
    let checks = || runtime.status(&shard(0)).expect("group").ticks;
    assert_eq!(runtime.ticker_restarts(), 0);

    runtime.trip_ticker();
    eventually(|| (runtime.ticker_restarts() == 1).then_some(())).await;
    let before = checks();
    eventually(|| (checks() >= before + 3).then_some(())).await;

    // The leader went on heartbeating soon enough to keep its followers.
    tokio::time::sleep(Duration::from_secs(5)).await;
    cluster.write(0, b"record").await;
    assert_eq!(cluster.leader(0), Some(leader), "the leader changed");
    for status in cluster.statuses(0) {
        assert_eq!(status.term, term, "{}: an election ran", status.member);
    }
    assert_eq!(runtime.ticker_restarts(), 1);
    cluster.stop().await;
}

/// A restarted broker's members come back from their logs: the vote, the
/// entries and the membership. Nobody forms the group again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_brokers_resume_from_their_logs() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    cluster.write(0, b"before").await;
    let last = cluster.write(0, b"the restart").await;
    cluster.committed_everywhere(0, last).await;
    let term = cluster.statuses(0)[0].term;

    cluster.stop().await;
    cluster.start(true);
    cluster.open(0).await;

    // What each member read back from its log, before a leader elected
    // after the restart adds an entry.
    for runtime in cluster.runtimes() {
        let status = eventually(|| {
            runtime
                .status(&shard(0))
                .filter(|status| status.last_index.is_some())
        })
        .await;
        assert!(status.last_index >= Some(last), "{status:?}");
        assert!(status.term >= term, "{status:?}");
    }
    cluster.elected(0).await;
    let next = cluster.write(0, b"after").await;
    assert!(next > last);
    // Forming it again is refused quietly: the members are past that.
    cluster
        .runtime("a")
        .initialize(&shard(0), members())
        .await
        .expect("initialize");
    assert!(cluster.statuses(0).iter().all(|status| status.term >= term));
    cluster.stop().await;
}

/// **A member whose broker has not registered votes but does not lead.** A
/// broker started from its control-plane view serves no client until it
/// registers, so a group it led would serve nobody. All three restart, and
/// the old leader and one follower are unregistered: the old leader does not
/// take its leadership back, the one registered member is elected, which
/// needs a vote from an unregistered one, and once they register they stand
/// again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_of_an_unregistered_broker_votes_but_does_not_lead() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let last = cluster.write(0, b"before").await;
    cluster.committed_everywhere(0, last).await;
    let old = cluster.elected(0).await;
    let registered_one = *BROKERS
        .iter()
        .rfind(|broker| **broker != &*old.broker)
        .expect("a follower");

    cluster.stop().await;
    cluster.start(true);
    let registered = tokio_util::sync::CancellationToken::new();
    for broker in BROKERS {
        if broker != registered_one {
            cluster.runtime(broker).stand_after(registered.clone());
        }
    }
    cluster.open(0).await;
    let leader = cluster.elected(0).await;
    assert_eq!(
        &*leader.broker, registered_one,
        "an unregistered broker's member led"
    );
    let next = cluster.write(0, b"after").await;
    assert!(next > last);

    registered.cancel();
    down(&cluster, registered_one, true);
    eventually(|| {
        cluster
            .leader(0)
            .filter(|leader| &*leader.broker != registered_one)
    })
    .await;
    cluster.stop().await;
}

/// **An unregistered broker forms no group.** Forming one elects the member
/// that forms it, so it waits until the broker has registered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_of_an_unregistered_broker_forms_no_group() {
    let mut cluster = Cluster::new(true);
    let registered = tokio_util::sync::CancellationToken::new();
    cluster.runtime("a").stand_after(registered.clone());
    cluster.open(0).await;
    let formed = cluster.runtime("a").initialize(&shard(0), members()).await;
    assert!(
        matches!(formed, Err(InitializeError::Raft(_))),
        "an unregistered broker formed a group: {formed:?}"
    );
    assert!(cluster.statuses(0).iter().all(|status| status.term == 0));

    registered.cancel();
    cluster
        .runtime("a")
        .initialize(&shard(0), members())
        .await
        .expect("initialize");
    cluster.elected(0).await;
    cluster.stop().await;
}

/// **A restarted member's log still holds each record's publisher and
/// headers.** They live in the entry itself, so a member that reopens its log
/// serves them to a history read as it did before the restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_member_reads_back_publisher_and_headers() {
    use felix_storage::log::ReadRange;

    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let member = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    let publisher = Bytes::from_static(b"svc-orders");
    let headers = Bytes::from_static(b"\x00\x01k\x00\x01v");
    let command = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 1_700_000_000,
        payload: Bytes::from_static(b"headered"),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: Some(publisher.clone()),
        headers: Some(Box::new(headers.clone())),
        written: None,
    };
    let at = member
        .raft()
        .client_write(command)
        .await
        .expect("write")
        .log_id
        .index;
    cluster.committed_everywhere(0, at).await;

    cluster.stop().await;
    cluster.start(true);
    cluster.open(0).await;
    cluster.elected(0).await;
    for ((broker, _), log) in &cluster.logs {
        let range = ReadRange {
            start: at,
            max_bytes: 1 << 20,
        };
        let page = log.read_range(range).await.expect("read");
        let record = &page.records[0];
        assert_eq!(record.offset, at, "{broker}");
        assert_eq!(record.publisher.as_ref(), Some(&publisher), "{broker}");
        assert_eq!(record.headers.as_deref(), Some(&headers), "{broker}");
    }
    cluster.stop().await;
}

/// A snapshot holds the applied id and the membership and takes nothing
/// from the log, however long the log is. A member that restarts on one
/// still has its entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_keeps_the_log() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    // More than openraft keeps under a snapshot unless told otherwise.
    let last = cluster.write_many(0, 1200).await;
    cluster.committed_everywhere(0, last).await;

    for broker in BROKERS {
        cluster.snapshot(broker, 0, last).await;
    }
    for broker in BROKERS {
        assert_eq!(cluster.purged(broker, 0), None, "{broker} purged its log");
    }
    for log in cluster.logs.values() {
        assert_eq!(log.base_offset(), 0, "a snapshot purged the log");
    }

    cluster.stop().await;
    cluster.start(true);
    cluster.open(0).await;
    cluster.elected(0).await;
    let next = cluster.write(0, b"after").await;
    assert!(next > last);
    for broker in BROKERS {
        assert_eq!(cluster.purged(broker, 0), None, "{broker} purged its log");
    }
    for log in cluster.logs.values() {
        assert_eq!(log.base_offset(), 0);
    }
    cluster.stop().await;
}

/// A snapshot has no records in it, so a member that installed one from
/// ahead of its log would purge records it was never sent. A member far
/// behind refuses the snapshot and catches up from its leader's log, which
/// the leader's own snapshot left whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_behind_keeps_its_log_and_is_sent_every_record() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let first = cluster.write(0, b"record").await;
    cluster.committed_everywhere(0, first).await;
    let leader = cluster.elected(0).await;
    let behind = *BROKERS
        .iter()
        .find(|broker| ***broker != *leader.broker)
        .expect("a follower");

    cluster.net.cut.lock().insert(behind.into());
    let last = cluster.write_many(0, 1200).await;
    let leader = cluster.elected(0).await;
    cluster.snapshot(&leader.broker, 0, last).await;
    let leading = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    let snapshot = leading.raft().get_snapshot().await.expect("read");
    let meta = snapshot.expect("snapshot").meta;
    assert!(meta.last_log_id.is_some_and(|id| id.index >= last));
    assert_eq!(cluster.purged(&leader.broker, 0), None, "the leader purged");

    let log = cluster.logs[&(behind.to_string(), 0)].clone();
    let held = log.tail_offset().await.expect("tail");
    let term = leading.status().term;
    let leads = LeaderIdOf::<ShardTypes>::new(term, leader.clone());
    let request = RaftRequest {
        group: group(0),
        reform_epoch: 0,
        to: MemberId::new(behind, 1),
        beat: super::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: Request::Snapshot {
            vote: <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leads, true),
            meta,
            data_len: 0,
            offset: 0,
            data: Bytes::new(),
        },
    };
    let answer = cluster.runtime(behind).handle_unchecked(request).await;
    assert!(matches!(answer, Err(Refused::NoSnapshots(_))));
    let tail = log.tail_offset().await.expect("tail");
    assert_eq!((log.base_offset(), tail), (0, held));

    cluster.net.cut.lock().clear();
    cluster.committed_everywhere(0, last).await;
    for broker in BROKERS {
        assert_eq!(cluster.purged(broker, 0), None, "{broker} purged its log");
    }
    for log in cluster.logs.values() {
        assert_eq!(log.base_offset(), 0, "a member is missing records");
    }
    cluster.stop().await;
}

/// A follower far behind must catch up over a 1 Gbit/s link. Each append
/// has one heartbeat interval before the leader gives up on it, and the
/// leader cuts the next the same way, so an append that cannot cross the
/// link and be fsynced in that time is never acknowledged. The log reader
/// already hands openraft about 4 MiB at a time; `wire::fit` is the bound
/// that holds whatever the reader does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_far_behind_catches_up_over_a_gigabit_link() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let first = cluster.write(0, b"record").await;
    cluster.committed_everywhere(0, first).await;
    let leader = cluster.elected(0).await;
    let behind = *BROKERS
        .iter()
        .find(|broker| ***broker != *leader.broker)
        .expect("a follower");

    cluster.net.cut.lock().insert(behind.into());
    let member = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    let record = Bytes::from(vec![7u8; 1024 * 1024]);
    let mut last = first;
    for _ in 0..48 {
        let command = Command {
            offset_rule: false,
            packed: 0,
            timestamp_micros: 1_700_000_000,
            payload: record.clone(),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
        };
        last = member
            .raft()
            .client_write(command)
            .await
            .expect("write")
            .log_id
            .index;
    }

    cluster
        .net
        .gigabit
        .store(true, std::sync::atomic::Ordering::Relaxed);
    cluster.net.cut.lock().clear();
    tokio::time::timeout(
        Duration::from_secs(60),
        cluster.committed_everywhere(0, last),
    )
    .await
    .expect("the follower did not catch up");
    cluster.stop().await;
}

/// The check is `RaftLog::new`'s. This pins that the runtime opens every
/// log through it, and that a refused open leaves the shard free.
#[tokio::test]
async fn a_log_that_does_not_fsync_on_commit_gets_no_group() {
    let cluster = Cluster::new(false);
    let runtime = cluster.runtime("a");
    let relaxed = LogConfig {
        fsync_mode: FsyncMode::Periodic {
            interval: Duration::from_millis(5),
        },
        ..log_config()
    };
    let log = open_log(cluster.root.path(), "a", 0, relaxed);
    let err = runtime
        .open(group(0), 1, log.clone())
        .await
        .expect_err("a relaxed log was opened");
    assert!(
        matches!(&err, OpenError::Log(err) if err.kind() == std::io::ErrorKind::InvalidData),
        "{err}"
    );
    assert_eq!(runtime.groups(), 0);

    log.close().await.expect("close");
    let log = open_log(cluster.root.path(), "a", 0, log_config());
    runtime.open(group(0), 1, log).await.expect("open");
    assert!(matches!(
        runtime
            .open(
                group(0),
                1,
                open_log(cluster.root.path(), "a", 1, log_config())
            )
            .await,
        Err(OpenError::AlreadyOpen)
    ));
    runtime.shutdown().await;
}

/// The ticker visits groups in shard order whatever order they opened and
/// closed in, so a simulation seed replays its run.
#[tokio::test]
async fn the_ticker_visits_groups_in_shard_order() {
    let cluster = Cluster::new(false);
    let runtime = cluster.runtime("a");
    for n in [7, 2, 9, 0, 5, 3, 8, 1] {
        let log = open_log(cluster.root.path(), "a", n, log_config());
        runtime.open(group(n), 1, log).await.expect("open");
    }
    assert!(runtime.close(&shard(5)).await);
    let want: Vec<_> = [0, 1, 2, 3, 7, 8, 9].map(shard).into();
    assert_eq!(runtime.ticked_shards(), want);
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_member_forms_a_group_only_from_a_set_that_names_it() {
    let mut cluster = Cluster::new(false);
    cluster.open(0).await;
    let runtime = cluster.runtime("a");
    let others: BTreeSet<_> = [MemberId::new("b", 1), MemberId::new("c", 1)].into();
    assert!(matches!(
        runtime.initialize(&shard(0), others).await,
        Err(InitializeError::NotAMember(member)) if member == MemberId::new("a", 1)
    ));
    assert!(matches!(
        runtime.initialize(&shard(7), members()).await,
        Err(InitializeError::NoSuchGroup)
    ));
    cluster.stop().await;
}

/// Another copy of the shard, or another epoch of its group, is another
/// member. A message for one never reaches the member that is here.
#[tokio::test]
async fn a_message_for_another_member_is_refused() {
    let mut cluster = Cluster::new(false);
    cluster.open(0).await;
    let runtime = cluster.runtime("a");
    let vote = || {
        let candidate = LeaderIdOf::<ShardTypes>::new(5, MemberId::new("b", 1));
        let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(candidate, false);
        Request::Vote(VoteRequest::new(vote, None))
    };
    let request = |group: GroupId, to: MemberId| RaftRequest {
        group,
        reform_epoch: 0,
        to,
        beat: super::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: vote(),
    };

    let wiped = request(group(0), MemberId::new("a", 2));
    let reformed = request(GroupId::new(shard(0), 1), MemberId::new("a", 1));
    let unopened = request(group(3), MemberId::new("a", 1));
    // Another copy of the group is refused with the copy that is here.
    assert!(matches!(
        runtime.handle_unchecked(wiped).await,
        Err(Refused::OtherCopy(_, 1))
    ));
    for other in [reformed, unopened] {
        let what = format!("{other:?}");
        assert!(
            matches!(
                runtime.handle_unchecked(other).await,
                Err(Refused::NoSuchMember(_))
            ),
            "{what}"
        );
    }
    assert_eq!(runtime.status(&shard(0)).expect("status").term, 0);

    runtime
        .handle_unchecked(request(group(0), MemberId::new("a", 1)))
        .await
        .expect("handled");
    eventually(|| (runtime.status(&shard(0))?.term == 5).then_some(())).await;
    cluster.stop().await;
}

/// A vote the sender stopped waiting for is still granted once the member
/// takes it, and granting it pushes the member's election back (#2405).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vote_answered_past_the_deadline_still_restarts_the_timer() {
    let mut cluster = Cluster::new(false);
    cluster.open(0).await;
    let runtime = cluster.runtime("a");
    let member = runtime.group(&shard(0)).expect("group");
    assert_eq!(member.due_at(), 0);

    // Park the core so the vote cannot be answered before the deadline.
    let (release, parked) = std::sync::mpsc::channel::<()>();
    member
        .raft()
        .external_request(move |_| {
            let _ = parked.recv();
        })
        .await
        .expect("park");
    let candidate = LeaderIdOf::<ShardTypes>::new(5, MemberId::new("b", 1));
    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(candidate, false);
    let request = RaftRequest {
        group: group(0),
        reform_epoch: 0,
        to: MemberId::new("a", 1),
        beat: super::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_millis(50),
        body: Request::Vote(VoteRequest::new(vote, None)),
    };
    let answered =
        tokio::time::timeout(Duration::from_millis(50), runtime.handle_unchecked(request)).await;
    assert!(answered.is_err(), "the parked member answered");

    release.send(()).expect("release");
    eventually(|| (runtime.status(&shard(0))?.term == 5).then_some(())).await;
    let election_min = cluster.timers.election_min.as_millis() as u64;
    eventually(|| (member.due_at() >= election_min).then_some(())).await;
    cluster.stop().await;
}

/// A follower back from a cut takes the entries it missed within about a
/// heartbeat. Each comes back just after its fourth refused append, when
/// openraft's default delays would make it wait a second more (#2543).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_healed_cut_commits_within_about_a_heartbeat() {
    // No follower stands while it is cut.
    let patient = RuntimeConfig {
        election_min: Duration::from_secs(10),
        election_max: Duration::from_secs(20),
        ..timers()
    };
    let mut cluster = Cluster::with(patient, true);
    cluster.form(0).await;
    let before = cluster.write(0, b"committed").await;
    cluster.committed_everywhere(0, before).await;
    let leader = cluster.elected(0).await;
    let member = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");

    for broker in BROKERS.iter().filter(|broker| **broker != &*leader.broker) {
        cluster.net.heal_after.lock().insert((*broker).into(), 4);
        cluster.net.cut.lock().insert((*broker).into());
    }
    let raft = member.raft().clone();
    let write = tokio::spawn(async move {
        raft.client_write(Command {
            offset_rule: false,
            packed: 0,
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from_static(b"after the cut"),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
        })
        .await
    });
    let written = tokio::time::timeout(PATIENCE, write)
        .await
        .expect("answered")
        .expect("task")
        .expect("committed");
    let healed = cluster.net.healed.lock().expect("a follower came back");
    let took = healed.elapsed();
    eprintln!("heal to first commit: {took:?}");
    assert_eq!(written.log_id.index, before + 1);
    assert_eq!(
        leader,
        cluster.elected(0).await,
        "the leader changed, so this measured an election"
    );
    assert!(
        took < Duration::from_millis(900),
        "the first commit after the cut took {took:?}"
    );
    cluster.stop().await;
}

/// The group a dead broker's ticker heartbeats at the short gap is the last
/// one whose append to it failed. A failed vote from a group that does not
/// lead must not take that place, or the heartbeat finds nothing to send.
#[tokio::test]
async fn a_failed_vote_does_not_replace_the_scout() {
    use openraft::network::RPCOption;
    use openraft::raft::AppendEntriesRequest;
    use openraft_multi::GroupRouter;
    let reach = Arc::new(super::reach::Reach::new(
        tokio::time::Instant::now(),
        Duration::from_secs(1),
    ));
    let config = Arc::new(timers().raft(ShardKind::Stream).expect("timers"));
    let router = |id: GroupId| {
        let (pace, _) = pace();
        super::network::Router::new(
            Arc::new(Net::default()),
            Arc::new(pace),
            Arc::new(super::lease::Lease::new(Duration::from_secs(1))),
            Arc::new(super::written::Reports::new()),
            Arc::clone(&reach),
            Arc::new(super::reach::Refusals::new(id)),
            0,
            Arc::clone(&config),
            Arc::default(),
        )
    };
    let option = || RPCOption::new(Duration::from_secs(1));
    let (leading, standing) = (router(group(0)), router(group(1)));
    let b = MemberId::new("b", 1);

    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(
        LeaderIdOf::<ShardTypes>::new(2, MemberId::new("a", 1)),
        false,
    );
    let append = AppendEntriesRequest {
        vote: vote.clone(),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    };
    leading
        .append_entries(b.clone(), group(0), append, option())
        .await
        .expect_err("b is down");
    let peer = Arc::clone(&reach.peers()["b"]);
    assert_eq!(peer.scout(), Some(group(0)));

    standing
        .vote(
            b.clone(),
            group(1),
            VoteRequest::new(vote.clone(), None),
            option(),
        )
        .await
        .expect_err("b is down");
    standing
        .pre_vote(b, group(1), VoteRequest::new(vote, None), option())
        .await
        .expect_err("b is down");
    assert_eq!(peer.scout(), Some(group(0)), "a vote took the scout");
}

/// A broker that is down costs each group about an idle heartbeat's calls:
/// retrying an entry it missed neither keeps the group at the short
/// heartbeat nor goes on once a second. It still catches up as soon as it
/// is back (#2567).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_broker_costs_each_group_about_an_idle_heartbeat() {
    use std::sync::atomic::Ordering::Relaxed;
    const GROUPS: u32 = 6;
    let mut cluster = Cluster::new(true);
    for n in 0..GROUPS {
        cluster.form(n).await;
    }
    let dead = "c";
    // Muted too: its members stand while it is cut, and their vote requests
    // would depose leaders inside the window.
    cluster.net.muted.lock().insert(dead.into());
    cluster.net.cut.lock().insert(dead.into());
    let mut written = Vec::new();
    for n in 0..GROUPS {
        written.push(cluster.write(n, b"missed").await);
    }
    // Past the silence after which the dead broker no longer holds its
    // leaders at the short gap, and past openraft's first few delays.
    tokio::time::sleep(Duration::from_secs(10)).await;
    let window = Duration::from_secs(10);
    let before = cluster.net.cut_calls.load(Relaxed);
    tokio::time::sleep(window).await;
    let calls = cluster.net.cut_calls.load(Relaxed) - before;
    // Less the one group's heartbeat each short gap that finds the broker
    // back, which costs the same whatever the number of groups.
    let scout = window.as_secs_f64() / timers().heartbeat.as_secs_f64();
    let per_group = (calls as f64 - scout) / window.as_secs_f64() / f64::from(GROUPS);
    eprintln!("{per_group:.2} calls a second per group to the dead broker");
    // An idle heartbeat is 0.5 a second and a retry every 10 s adds 0.1.
    // Without either half of the fix it is 1.5 or more, and about five
    // without both: a heartbeat every 200 ms and a retry every second.
    assert!(per_group < 0.9, "{per_group:.2} calls a second per group");

    cluster.net.cut.lock().remove(dead);
    cluster.net.muted.lock().remove(dead);
    let healed = tokio::time::Instant::now();
    let returned = cluster.runtime(dead);
    for (n, index) in (0..GROUPS).zip(written) {
        eventually(|| {
            let last = returned.status(&shard(n))?.last_index;
            (last >= Some(index)).then_some(())
        })
        .await;
    }
    // The first answer from the broker, within an idle heartbeat (2 s),
    // ends every group's wait, on real timers: `eventually` bounds it, and
    // the prompt answer has a test of its own below.
    eprintln!("caught up {:?} after the heal", healed.elapsed());
    cluster.stop().await;
}

/// A member that hears nobody, and is heard by nobody, keeps its term: its
/// pre-votes are lost, so it never stands. Back on the network, it follows
/// the leader it left instead of deposing it with a higher term (#2630).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_off_member_keeps_its_term_and_does_not_depose_the_leader_on_return() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    // Every member has heard the leader's term.
    let written = cluster.write(0, b"heard").await;
    cluster.committed_everywhere(0, written).await;
    let leader = cluster.elected(0).await;
    let term = cluster
        .runtime(&leader.broker)
        .status(&shard(0))
        .expect("status")
        .term;
    let alone = BROKERS
        .into_iter()
        .find(|broker| *broker != &*leader.broker)
        .expect("a follower");
    cluster.net.muted.lock().insert(alone.into());
    cluster.net.cut.lock().insert(alone.into());
    // Several election timeouts (1 to 2 s each).
    tokio::time::sleep(timers().election_max * 4).await;
    let status = cluster.runtime(alone).status(&shard(0)).expect("status");
    assert_eq!(status.term, term, "{alone}'s term while cut off");
    // openraft still names the leader at that term; the member does not
    // count on one it has not heard within its wait.
    eventually(|| {
        let status = cluster.runtime(alone).status(&shard(0)).expect("status");
        status.leader.is_none().then_some(())
    })
    .await;

    cluster.net.cut.lock().clear();
    cluster.net.muted.lock().clear();
    tokio::time::sleep(timers().election_max * 2).await;
    assert_eq!(cluster.elected(0).await, leader);
    let status = cluster
        .runtime(&leader.broker)
        .status(&shard(0))
        .expect("status");
    assert_eq!(status.term, term, "the leader was deposed");
    cluster.stop().await;
}

/// openraft never steps a leader down for a lost majority. Its status
/// names no leader once no majority answered it within its followers'
/// wait, and still hints at itself (#2630).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_no_majority_answers_names_no_leader() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let written = cluster.write(0, b"heard").await;
    cluster.committed_everywhere(0, written).await;
    let leader = cluster.elected(0).await;
    cluster.net.cut.lock().insert(leader.broker.to_string());
    cluster.net.muted.lock().insert(leader.broker.to_string());
    let status = eventually(|| {
        let status = cluster.runtime(&leader.broker).status(&shard(0))?;
        status.leader.is_none().then_some(status)
    })
    .await;
    assert_eq!(status.role, Role::Leader, "{status:?}");
    assert_eq!(status.leader_hint.as_ref(), Some(&leader), "{status:?}");
    cluster.stop().await;
}

/// A leader whose appends are all lost still answers pre-votes, and refuses
/// them for its longer log. Its refusal names its vote committed, while the
/// followers hold that vote uncommitted, never having heard an append. Read
/// as openraft compares it, that refusal ended a follower's round whenever
/// it came before the other follower's grant, on every retry (#2889). Here
/// every grant comes after the refusals, and a later term still elects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_loses_its_appends_does_not_stall_the_next_election() {
    use std::sync::atomic::Ordering::Relaxed;
    // a stands first, so b and c both vote for it and never commit that
    // vote. One that stood itself would hold its own vote, which the
    // leader's refusal does not match.
    let slower = RuntimeConfig {
        election_min: Duration::from_secs(3),
        election_max: Duration::from_secs(4),
        ..timers()
    };
    let own = HashMap::from([("b", slower.clone()), ("c", slower)]);
    let mut cluster = Cluster::with_own(timers(), own, true);
    cluster.open(0).await;
    cluster.net.lose_appends.store(true, Relaxed);
    cluster.net.late_pre_vote_grants.store(true, Relaxed);
    // All three at once, a first. Forming a group elects the member that
    // forms it, and `initialize` returns only once the membership is
    // flushed, so one at a time lets a's vote reach b or c before its own
    // initialize. That member refuses it, and with every append lost it
    // never learns the membership and never stands.
    let (runtimes, key) = (cluster.runtimes(), shard(0));
    let init = |n: usize| runtimes[n].initialize(&key, members());
    let (a, b, c) = tokio::join!(init(0), init(1), init(2));
    for result in [a, b, c] {
        result.expect("initialize");
    }
    let leads = |cluster: &Cluster, above: u64| {
        let statuses = cluster.statuses(0).into_iter();
        let mut leaders = statuses.filter(|status| status.role == Role::Leader);
        leaders.find(|status| status.term > above)
    };
    let elected = eventually(|| leads(&cluster, 0)).await;
    assert_eq!(&*elected.member.broker, "a", "{elected:?}");
    // b and c stand within about 6 s of their last message, so a later
    // term well inside this is the stall gone. With it every round failed.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let later = loop {
        if let Some(later) = leads(&cluster, elected.term) {
            break later;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no leader above term {} in 60 s: {:?}",
            elected.term,
            cluster.statuses(0)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(later.term > elected.term);
    cluster.stop().await;
}

/// The candidate reads a refusal's vote uncommitted, and nothing else in
/// the answer changes.
#[test]
fn a_pre_vote_refusal_names_its_vote_uncommitted() {
    use openraft::raft::VoteResponse;
    let leader = LeaderIdOf::<ShardTypes>::new(2, MemberId::new("a", 1));
    let vote =
        |committed| <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leader.clone(), committed);
    let answer = |committed, granted| VoteResponse::new(vote(committed), None, granted);
    let read = super::network::pre_vote_answer(answer(true, false));
    assert_eq!(read.vote, vote(false));
    assert!(!read.vote_granted);
    for (committed, granted) in [(true, true), (false, false), (false, true)] {
        let read = super::network::pre_vote_answer(answer(committed, granted));
        assert_eq!(read.vote, vote(committed), "{committed} {granted}");
        assert_eq!(read.vote_granted, granted);
    }
}

/// openraft refuses a pre-vote only inside its 2 s lease, which ends just
/// before each idle heartbeat. A follower that heard its leader within its
/// own wait, and a leader a majority answered within its followers' wait,
/// refuse one past that lease too (#2630). Once a follower grants one, its
/// own timer is left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_group_refuses_a_pre_vote_past_the_openraft_lease() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let written = cluster.write(0, b"heard").await;
    cluster.committed_everywhere(0, written).await;
    let leader = cluster.elected(0).await;
    let leading = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    // Idle: every follower took a heartbeat naming the idle gap.
    eventually(|| (leading.leader_gap() > 1000).then_some(())).await;
    let [follower, candidate] = {
        let mut others = BROKERS
            .into_iter()
            .filter(|broker| *broker != &*leader.broker);
        [others.next().expect("b"), others.next().expect("c")]
    };
    // Neither hears the leader, and neither can stand.
    for broker in [follower, candidate] {
        cluster.net.cut.lock().insert(broker.into());
        cluster.net.muted.lock().insert(broker.into());
    }
    let following = cluster.runtime(follower).group(&shard(0)).expect("group");
    let acked = || {
        use openraft::Instant as _;
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = leading.raft().metrics();
        let acked = metrics.borrow_watched().last_quorum_acked;
        acked.expect("a majority answered").elapsed()
    };
    // Ages are read rather than slept for, so a slow runner shifts the
    // checks instead of breaking them. 3 s is past openraft's 2 s lease.
    let past_lease = Duration::from_secs(3);
    eventually(|| {
        (following.led_age().0 >= past_lease.as_millis() as u64 && acked() >= past_lease)
            .then_some(())
    })
    .await;

    let status = leading.status();
    let last = {
        use openraft::async_runtime::watch::WatchReceiver;
        leading.raft().metrics().borrow_watched().last_applied
    };
    let last = last.expect("an applied entry");
    let stands = LeaderIdOf::<ShardTypes>::new(status.term + 1, MemberId::new(candidate, 1));
    let pre_vote = |to: &str| RaftRequest {
        group: group(0),
        reform_epoch: 0,
        to: MemberId::new(to, 1),
        beat: super::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: Request::PreVote(VoteRequest::new(
            <VoteOf<ShardTypes> as RaftVote>::from_leader_id(stands.clone(), false),
            Some(last),
        )),
    };
    let refused = |answer: &Result<RaftReply, Refused>| {
        // An answer, not a drop: a dropped call counts the broker as down.
        matches!(
            answer,
            Ok(RaftReply(super::network::Reply::Vote(vote))) if !vote.vote_granted
        )
    };
    // Each refusal must hold while the age read after the answer is still
    // inside the wait, about 3 s after the checks start.
    let answer = cluster
        .runtime(follower)
        .handle_unchecked(pre_vote(follower))
        .await;
    let (age, wait) = following.led_age();
    assert!(
        age < wait,
        "the check came {age} ms after the take, past {wait} ms"
    );
    assert!(
        refused(&answer),
        "{follower} did not refuse a pre-vote {age} ms after its leader"
    );
    let answer = cluster
        .runtime(&leader.broker)
        .handle_unchecked(pre_vote(&leader.broker))
        .await;
    let age = acked();
    assert!(
        age < Duration::from_secs(6),
        "the check came {age:?} after the ack"
    );
    assert!(
        refused(&answer),
        "the leader did not refuse a pre-vote {age:?} after its ack"
    );

    // Past the follower's wait it grants one, which promises nothing: its
    // own election timer runs on.
    let heard = following.heard();
    loop {
        let answer = cluster
            .runtime(follower)
            .handle_unchecked(pre_vote(follower))
            .await;
        if matches!(
            answer,
            Ok(RaftReply(super::network::Reply::Vote(ref vote))) if vote.vote_granted
        ) {
            break;
        }
        let (age, wait) = following.led_age();
        assert!(
            age < wait + 5000,
            "{follower} refused a pre-vote {age} ms after its leader"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(following.heard(), heard, "a pre-vote restarted the timer");
    cluster.stop().await;
}

/// A transfer to a target that never stands expires, and the old leader
/// stands. The other follower took the transfer, so it no longer counts on
/// that leader and grants the pre-vote at once, rather than refusing it
/// for its whole idle wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_group_elects_soon_after_a_transfer_to_a_dead_target() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let written = cluster.write(0, b"heard").await;
    cluster.committed_everywhere(0, written).await;
    let leader = cluster.elected(0).await;
    let leading = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    eventually(|| (leading.leader_gap() > 1000).then_some(())).await;
    let [target, other] = {
        let mut others = BROKERS
            .into_iter()
            .filter(|broker| *broker != &*leader.broker);
        [others.next().expect("b"), others.next().expect("c")]
    };
    cluster.net.cut.lock().insert(target.into());
    cluster.net.muted.lock().insert(target.into());
    let term = leading
        .transfer(MemberId::new(target, 1))
        .await
        .expect("it leads");

    // The old leader's pre-vote at expiry is granted by the other follower.
    let last = {
        use openraft::async_runtime::watch::WatchReceiver;
        leading.raft().metrics().borrow_watched().last_applied
    };
    let stands = LeaderIdOf::<ShardTypes>::new(term + 1, leader.clone());
    let pre_vote = || RaftRequest {
        group: group(0),
        reform_epoch: 0,
        to: MemberId::new(other, 1),
        beat: super::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: Request::PreVote(VoteRequest::new(
            <VoteOf<ShardTypes> as RaftVote>::from_leader_id(stands.clone(), false),
            last,
        )),
    };
    let asked = tokio::time::Instant::now();
    loop {
        let answer = cluster.runtime(other).handle_unchecked(pre_vote()).await;
        if matches!(
            answer,
            Ok(RaftReply(super::network::Reply::Vote(ref vote))) if vote.vote_granted
        ) {
            break;
        }
        // Without the transfer forgetting the leader, the refusal lasts
        // the 6 s idle wait from a heartbeat at most 2 s old.
        assert!(
            asked.elapsed() < Duration::from_secs(2),
            "{other} refused the old leader's pre-vote after the transfer"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cluster.stop().await;
}

/// A group whose entry waits on brokers that are down stays at the short
/// heartbeat, so the first of them back takes the entry within about one,
/// not within an idle heartbeat (#2567).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_waiting_on_dead_brokers_commits_within_about_a_heartbeat_of_one_back() {
    // b and c do not stand while they are cut.
    let patient = RuntimeConfig {
        election_min: Duration::from_secs(20),
        election_max: Duration::from_secs(40),
        ..timers()
    };
    let own = HashMap::from([("b", patient.clone()), ("c", patient)]);
    let mut cluster = Cluster::with_own(timers(), own, true);
    cluster.form(0).await;
    let before = cluster.write(0, b"committed").await;
    cluster.committed_everywhere(0, before).await;
    let leader = cluster.elected(0).await;
    assert_eq!(&*leader.broker, "a");
    let member = cluster.runtime("a").group(&shard(0)).expect("group");

    for broker in ["b", "c"] {
        cluster.net.cut.lock().insert(broker.into());
    }
    let raft = member.raft().clone();
    let write = tokio::spawn(async move {
        raft.client_write(Command {
            offset_rule: false,
            packed: 0,
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from_static(b"while b and c are down"),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
        })
        .await
    });
    // Past the idle wait and the silence after which b and c no longer
    // hold the leader at the short gap.
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert!(!write.is_finished(), "committed with b and c down");

    *cluster.net.heal_after_beat.lock() = Some("c".into());
    let written = tokio::time::timeout(PATIENCE, write)
        .await
        .expect("answered")
        .expect("task")
        .expect("committed");
    let healed = cluster.net.healed_after_beat.lock().expect("c came back");
    let took = healed.elapsed();
    eprintln!("c back to the commit: {took:?}");
    assert_eq!(written.log_id.index, before + 1);
    assert_eq!(
        leader,
        cluster.elected(0).await,
        "this measured an election"
    );
    // A heartbeat is 200 ms. At the idle one it took up to 2 s.
    assert!(
        took < Duration::from_millis(1500),
        "the commit took {took:?} after c was back"
    );
    cluster.stop().await;
}

/// A broker that was down gets what it missed within about a heartbeat of
/// coming back, even from a group with nothing left to commit, which
/// heartbeats only every idle gap: one group heartbeats to a broker that is
/// down at the short gap, and its first answer has every group retry it.
/// One group, so no other group's heartbeat finds the broker first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_group_catches_a_broker_up_within_about_a_heartbeat_of_it_coming_back() {
    // Neither b nor c stands while c is cut.
    let patient = RuntimeConfig {
        election_min: Duration::from_secs(20),
        election_max: Duration::from_secs(40),
        ..timers()
    };
    let own = HashMap::from([("b", patient.clone()), ("c", patient)]);
    let mut cluster = Cluster::with_own(timers(), own, true);
    cluster.form(0).await;
    assert_eq!(&*cluster.elected(0).await.broker, "a");
    cluster.net.cut.lock().insert("c".into());
    let missed = cluster.write(0, b"missed").await;
    // Past the idle wait and c's silence: the group heartbeats every 2 s.
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert!(
        cluster
            .runtime("a")
            .group(&shard(0))
            .expect("group")
            .leader_gap()
            > 1000
    );

    *cluster.net.heal_after_beat.lock() = Some("c".into());
    let returned = cluster.runtime("c");
    eventually(|| {
        let last = returned.status(&shard(0))?.last_index;
        (last >= Some(missed)).then_some(())
    })
    .await;
    let healed = cluster.net.healed_after_beat.lock().expect("c came back");
    let took = healed.elapsed();
    eprintln!("c back to caught up: {took:?}");
    assert!(
        took < Duration::from_millis(1500),
        "c caught up {took:?} after it was back"
    );
    cluster.stop().await;
}

/// How long a group's first write takes to commit after its late members
/// open. A broker back from a restart opens its groups in two waves. Its
/// first answers end the early wave's backoff, but the late wave's members
/// are not open yet and refuse, so each is retried on its own member's first
/// answer. Each opens just after its fourth refused append, when openraft's
/// delays alone would make it wait a second more (#2543). `wake` off leaves
/// the retry to those delays.
async fn late_open_to_first_commit(wake: bool) -> Duration {
    let patient = RuntimeConfig {
        election_min: Duration::from_secs(10),
        election_max: Duration::from_secs(20),
        ..timers()
    };
    let mut cluster = Cluster::with(patient, true);
    for n in [0, 1] {
        cluster.form(n).await;
        let index = cluster.write(n, b"committed").await;
        cluster.committed_everywhere(n, index).await;
    }
    let leader = cluster.elected(0).await;
    assert_eq!(leader.broker, cluster.elected(1).await.broker);
    cluster
        .runtime(&leader.broker)
        .reach()
        .no_wake
        .store(!wake, std::sync::atomic::Ordering::Relaxed);

    for broker in BROKERS.iter().filter(|broker| **broker != &*leader.broker) {
        cluster.net.heal_after.lock().insert((*broker).into(), 4);
        cluster.net.closed.lock().insert(((*broker).into(), 1), 4);
        cluster.net.cut.lock().insert((*broker).into());
    }
    let writes: Vec<_> = [0, 1]
        .map(|n| {
            let raft = cluster
                .runtime(&leader.broker)
                .group(&shard(n))
                .expect("group")
                .raft()
                .clone();
            tokio::spawn(async move {
                raft.client_write(Command {
                    offset_rule: false,
                    packed: 0,
                    timestamp_micros: 1_700_000_000,
                    payload: Bytes::from_static(b"after the restart"),
                    producer: None,
                    expected: None,
                    trim: None,
                    commit: false,
                    group: false,
                    publisher: None,
                    headers: None,
                    written: None,
                })
                .await
            })
        })
        .into_iter()
        .collect();
    for write in writes {
        tokio::time::timeout(PATIENCE, write)
            .await
            .expect("answered")
            .expect("task")
            .expect("committed");
    }
    let opened = cluster.net.opened.lock().expect("a late member opened");
    let took = opened.elapsed();
    assert_eq!(
        leader,
        cluster.elected(1).await,
        "this measured an election"
    );
    cluster.stop().await;
    took
}

/// The late wave commits as its members open, not when openraft's backoff
/// next fires. The backoff is a timer of about `CEILING`, so the same run
/// without the wake is the yardstick: a busy runner stretches both runs, and
/// an absolute bound under `CEILING` cannot tell a slow runner from a
/// missing wake.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_that_opens_late_after_a_restart_commits_within_about_a_heartbeat() {
    let without = late_open_to_first_commit(false).await;
    let with = late_open_to_first_commit(true).await;
    eprintln!("late open to first commit: {with:?} with the wake, {without:?} without it");
    // A timer never fires early, so the control did wait out the backoff.
    assert!(
        without >= CEILING * 9 / 10,
        "without the wake it took {without:?}, so the comparison measures nothing"
    );
    assert!(
        with + CEILING / 4 < without,
        "the late wave's first commit took {with:?} with the wake and {without:?} without it"
    );
}

/// A follower that answers every other call after its deadline, over a few
/// seconds of steady writes: the calls to it, the walks its leader started,
/// and how long the window took.
async fn calls_to_a_flaky_peer() -> (u32, usize, Duration) {
    use std::sync::atomic::Ordering::Relaxed;
    let patient = RuntimeConfig {
        election_min: Duration::from_secs(10),
        election_max: Duration::from_secs(20),
        // A late answer costs one heartbeat, so the few seconds below hold
        // enough calls to compare.
        max_peer_deadline: timers().heartbeat,
        ..timers()
    };
    let mut cluster = Cluster::with(patient, true);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let runtime = cluster.runtime(&leader.broker);
    let flaky = *BROKERS
        .iter()
        .find(|broker| **broker != &*leader.broker)
        .expect("a follower");
    // Alternating answers never leave the peer down for a streak, so
    // whether it goes down is up to how the calls interleave. Cut it off
    // until it is marked down, then let it answer every other call, and do
    // that again and again: it comes back many times per `CEILING`.
    *cluster.net.flaky.lock() = Some(flaky.into());
    let reach = runtime.reach();
    let started = tokio::time::Instant::now();
    let until = started + Duration::from_secs(4);
    let mut returns = 0;
    while tokio::time::Instant::now() < until {
        cluster.net.flaky_all.store(true, Relaxed);
        let cut = tokio::time::Instant::now();
        while !reach.down(flaky) {
            assert!(
                cut.elapsed() < PATIENCE,
                "the peer was never marked down, so it cannot come back"
            );
            cluster.write(0, b"steady").await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        cluster.net.flaky_all.store(false, Relaxed);
        while reach.down(flaky) {
            assert!(cut.elapsed() < PATIENCE, "the peer never came back");
            cluster.write(0, b"steady").await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        returns += 1;
    }
    eprintln!("the peer came back {returns} times");
    *cluster.net.flaky.lock() = None;
    let walks = reach.walks.load(Relaxed);
    let took = started.elapsed();
    let calls = cluster.net.flaky_calls.load(Relaxed);
    assert_eq!(leader, cluster.elected(0).await, "the leader changed");
    cluster.stop().await;
    (calls, walks, took)
}

/// A peer that answers every other call too late keeps coming back, and
/// the wake walks it at most once per `CEILING` (#2543). Each walk lets
/// each group's stream to it retry once ahead of openraft's backoff.
///
/// This counts walks. A call total depends on how far openraft's own
/// backoff grows, which depends on how the late answers interleave: a busy
/// runner moved the total of a run without the wake from 35 to 23 (#3573).
/// The ticker checks walks against its own clock, so load only makes them
/// fewer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_timing_out_every_other_call_is_walked_at_most_once_per_ceiling() {
    let (calls, walks, took) = calls_to_a_flaky_peer().await;
    eprintln!("calls to the flaky peer: {calls} in {took:?}, {walks} walks");
    assert!(calls > 10, "the peer was called {calls} times");
    assert!(
        walks >= 1,
        "the peer never came back, so this measured nothing"
    );
    let most = (took.as_millis() / CEILING.as_millis()) as usize + 1;
    assert!(walks <= most, "{walks} walks in {took:?}");
}

#[test]
fn the_timers_must_make_sense() {
    assert!(RuntimeConfig::default().raft(ShardKind::Stream).is_ok());
    assert!(RuntimeConfig::default().raft(ShardKind::Cache).is_ok());
    let zero_tick = RuntimeConfig {
        tick: Duration::ZERO,
        ..RuntimeConfig::default()
    };
    assert!(zero_tick.raft(ShardKind::Stream).is_err());
    let heartbeat_past_election = RuntimeConfig {
        heartbeat: Duration::from_secs(3),
        ..RuntimeConfig::default()
    };
    assert!(heartbeat_past_election.raft(ShardKind::Stream).is_err());
}

/// A call's deadline is under the shortest election timeout by a heartbeat
/// whatever it is set to, and never under the heartbeat, which is how long
/// openraft waited.
#[test]
fn a_calls_deadline_is_under_the_election_timeout_and_no_less_than_the_heartbeat() {
    let shipped = RuntimeConfig::default();
    assert_eq!(shipped.peer_deadline(), Duration::from_millis(800));
    let patient = RuntimeConfig {
        election_min: Duration::from_secs(10),
        election_max: Duration::from_secs(20),
        ..RuntimeConfig::default()
    };
    assert_eq!(patient.peer_deadline(), Duration::from_millis(800));
    let quick = RuntimeConfig {
        election_min: Duration::from_millis(600),
        ..RuntimeConfig::default()
    };
    assert_eq!(quick.peer_deadline(), Duration::from_millis(400));
    let long = RuntimeConfig {
        max_peer_deadline: Duration::from_secs(5),
        ..RuntimeConfig::default()
    };
    assert_eq!(long.peer_deadline(), Duration::from_millis(800));
    let close = RuntimeConfig {
        heartbeat: Duration::from_millis(700),
        ..RuntimeConfig::default()
    };
    assert_eq!(close.peer_deadline(), close.heartbeat);
    for timers in [shipped, patient, quick, long, close] {
        let raft = timers.raft(ShardKind::Stream).expect("timers");
        assert!(raft.heartbeat_interval < raft.election_timeout_min);
        assert!(raft.heartbeat_interval >= timers.heartbeat.as_millis() as u64);
    }
}

#[test]
fn group_threads_are_one_per_four_cores_and_none_under_eight() {
    assert_eq!(runtime::group_threads_for(1), 0);
    assert_eq!(runtime::group_threads_for(3), 0);
    assert_eq!(runtime::group_threads_for(4), 0);
    assert_eq!(runtime::group_threads_for(7), 0);
    assert_eq!(runtime::group_threads_for(8), 2);
    assert_eq!(runtime::group_threads_for(16), 4);
    assert_eq!(runtime::group_threads_for(64), 8);
    assert_eq!(
        RuntimeConfig::default().group_threads,
        runtime::default_group_threads()
    );
}

#[test]
fn cache_threads_match_group_threads_and_one_from_four_cores() {
    for cores in [1, 3] {
        assert_eq!(runtime::cache_threads_for(cores), 0, "{cores} cores");
    }
    for cores in 4..8 {
        assert_eq!(runtime::cache_threads_for(cores), 1, "{cores} cores");
    }
    for cores in [8, 16, 64] {
        assert_eq!(
            runtime::cache_threads_for(cores),
            runtime::group_threads_for(cores),
            "{cores} cores"
        );
    }
    assert_eq!(
        RuntimeConfig::default().cache_threads,
        runtime::default_cache_threads()
    );
}

#[test]
fn the_default_timers_are_the_designs() {
    let raft = RuntimeConfig::default()
        .raft(ShardKind::Stream)
        .expect("timers");
    assert_eq!(RuntimeConfig::default().tick, Duration::from_millis(50));
    assert_eq!(
        RuntimeConfig::default().heartbeat,
        Duration::from_millis(200)
    );
    // openraft's interval is only the deadline of an append or a heartbeat.
    assert_eq!(raft.heartbeat_interval, 800);
    assert_eq!(
        RuntimeConfig::default().idle_heartbeat,
        Duration::from_secs(2)
    );
    assert_eq!(RuntimeConfig::default().idle_after, Duration::from_secs(5));
    assert_eq!(raft.election_timeout_min, 1000);
    assert_eq!(raft.election_timeout_max, 2000);
    assert!(!raft.enable_tick);
    // openraft's election timer starts only once the pace releases it.
    assert!(!raft.enable_elect);
    assert_eq!(raft.allow_log_reversion, Some(false));
}

#[test]
fn a_membership_round_trips_through_its_record() {
    let voter = |broker: &str| MemberId::new(broker, 1);
    let joint = vec![
        BTreeSet::from([voter("a"), voter("b"), voter("c")]),
        BTreeSet::from([voter("a"), voter("b"), voter("d")]),
    ];
    let version = TargetVersion {
        incarnation: 1,
        counter: 7,
    };
    let membership = Membership::new(joint, [voter("e")].into(), version);

    let payload = ShardCodec.encode_membership(&membership).expect("encode");
    let read = ShardCodec.decode_membership(&payload).expect("decode");
    assert_eq!(read, membership);
    assert_eq!(read.version(), version);
    let stored: StoredMembership = serde_json::from_slice(&payload).expect("json");
    assert_eq!(stored.learners, BTreeSet::from([voter("e")]));

    let text = String::from_utf8(payload.to_vec()).expect("utf8");
    let newer = text.replace("\"version\":2", "\"version\":3");
    assert_ne!(newer, text);
    assert!(ShardCodec.decode_membership(newer.as_bytes()).is_err());
    // Layout 1 never held a version, so one that names a version is not
    // layout 1.
    let older = text.replace("\"version\":2", "\"version\":1");
    assert!(ShardCodec.decode_membership(older.as_bytes()).is_err());
    // Layout 2 always names its version. None is not the zero version.
    let mut bare: serde_json::Value = serde_json::from_slice(&payload).expect("json");
    let fields = bare.as_object_mut().expect("an object");
    fields.remove("target").expect("a target");
    let bare = bare.to_string();
    assert!(ShardCodec.decode_membership(bare.as_bytes()).is_err());
}

#[test]
fn a_membership_stored_before_versions_reads_as_the_zero_version() {
    let voter = |broker: &str| MemberId::new(broker, 1);
    let stored = r#"{"version":1,"voters":[[{"broker":"a","copy":1},{"broker":"b","copy":1}]],"learners":[{"broker":"c","copy":1}]}"#;
    let read = ShardCodec
        .decode_membership(stored.as_bytes())
        .expect("decode");
    let voters = BTreeSet::from([voter("a"), voter("b")]);
    let want = Membership::new(vec![voters], [voter("c")].into(), TargetVersion::default());
    assert_eq!(read, want);
}

/// A group write is stored with the log's group mark and reads back as one.
/// It holds no client record, and it is never stored with a producer, a
/// publisher or headers, or as a commit or a trim.
#[test]
fn a_group_write_round_trips_through_its_record() {
    let group = || Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 9,
        payload: Bytes::from_static(b"an encoded group entry"),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: true,
        publisher: None,
        headers: None,
        written: None,
    };
    let record = ShardCodec.encode_data(&group()).expect("encode");
    assert_eq!(record.mark, felix_storage::log::RecordMark::Group);
    assert!(!record.mark.is_data());
    let read = ShardCodec
        .decode_data(felix_storage::log::LogRecord {
            offset: 4,
            timestamp_micros: record.timestamp_micros,
            checksum: 0,
            payload: record.payload,
            mark: record.mark,
            publisher: None,
            headers: None,
            generation: 3,
        })
        .expect("decode");
    assert_eq!(read, group());
    assert!(!read.holds_record_at(4));
    let forged = felix_storage::log::LogRecord {
        offset: 4,
        timestamp_micros: 9,
        checksum: 0,
        payload: Bytes::from_static(b"x"),
        mark: felix_storage::log::RecordMark::Group,
        publisher: Some(Bytes::from_static(b"alice")),
        headers: None,
        generation: 3,
    };
    ShardCodec.decode_data(forged).expect_err("refused");
    let producer = types::ProducerMark {
        producer_id: 1,
        sequence: 1,
    };
    let refusals: [fn(&mut Command, types::ProducerMark); 6] = [
        |c, _| c.commit = true,
        |c, _| c.trim = Some(3),
        |c, p| c.producer = Some(p),
        |c, _| c.expected = Some(4),
        |c, _| c.publisher = Some(Bytes::from_static(b"alice")),
        |c, _| c.headers = Some(Box::new(Bytes::from_static(b"h"))),
    ];
    for refuse in refusals {
        let mut command = group();
        refuse(&mut command, producer);
        ShardCodec.encode_data(&command).expect_err("refused");
    }
}

#[test]
fn a_member_id_round_trips_through_the_ballot() {
    for member in [MemberId::new("broker-1", 7), MemberId::new("odd#name", 0)] {
        let named = ShardCodec.encode_node_id(&member);
        assert_eq!(ShardCodec.decode_node_id(&named).expect("decode"), member);
    }
    assert!(ShardCodec.decode_node_id("broker-1").is_err());
    assert!(ShardCodec.decode_node_id("broker-1#x").is_err());
}

/// A dropped timer check is counted on the group and in one counter for the
/// broker, with no label per group.
#[test]
fn a_dropped_tick_is_counted_for_the_broker() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = ::metrics::set_default_local_recorder(&recorder);
    let count = std::sync::atomic::AtomicU64::new(0);
    drop(super::group::Dropped(Some(&count)));
    drop(super::group::Dropped(Some(&count)));
    // A check the group took is not counted.
    drop(super::group::Dropped(None));
    assert_eq!(count.load(std::sync::atomic::Ordering::Relaxed), 2);
    let rendered = handle.render();
    assert!(
        rendered.contains(&format!("{} 2", super::group::DROPPED_TICKS_TOTAL)),
        "{rendered}"
    );
}

/// **A conditional record is kept only at its expected offset, and a stored
/// record of a longer batch is never read back as a command.** A batch of
/// more than one record is one batch entry, so a log that holds one record
/// of it alone is refused rather than serve part of a batch as all of it.
#[test]
fn a_stored_batch_record_is_refused_and_a_conditional_record_kept_at_its_offset() {
    use felix_storage::log::{LogRecord, ProducerBatch, RecordMark};
    let conditional = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 9,
        payload: Bytes::from_static(b"b"),
        producer: None,
        expected: Some(10),
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    };
    assert!(!conditional.blank_at(10));
    assert!(conditional.blank_at(11));
    assert!(conditional.blank_at(9));
    let stored = |mark| LogRecord {
        offset: 11,
        timestamp_micros: 9,
        checksum: 0,
        payload: Bytes::from_static(b"b"),
        mark,
        publisher: None,
        headers: None,
        generation: 3,
    };
    let pieces = [
        RecordMark::Opens(ProducerBatch {
            producer_id: 1,
            sequence: 1,
            len: 3,
        }),
        RecordMark::Continues,
    ];
    for mark in pieces {
        let err = ShardCodec.decode_data(stored(mark)).expect_err("refused");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData, "{mark:?}");
    }
    // A batch of one keeps its own mark.
    let one = RecordMark::Opens(ProducerBatch {
        producer_id: 1,
        sequence: 1,
        len: 1,
    });
    let read = ShardCodec.decode_data(stored(one)).expect("decode");
    assert_eq!(
        read.producer,
        Some(types::ProducerMark {
            producer_id: 1,
            sequence: 1,
        })
    );
    assert_eq!(ShardCodec.encode_data(&read).expect("encode").mark, one);
}

/// **A leader reports how far it has replicated to each other member**, for
/// `felixctl inspect shard`, and a member it stops hearing from is not live.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_reports_its_replication_to_each_member() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let last = cluster.write(0, b"record").await;
    cluster.committed_everywhere(0, last).await;
    let key = shard(0);
    let leading = cluster.runtime(&leader.broker);
    let others: BTreeSet<&str> = BROKERS
        .into_iter()
        .filter(|broker| *broker != &*leader.broker)
        .collect();

    let followers = eventually(|| {
        let followers = leading.followers(&key)?;
        followers
            .iter()
            .all(|f| f.live && f.matched.is_some_and(|at| at >= last))
            .then_some(followers)
    })
    .await;
    let named: BTreeSet<&str> = followers.iter().map(|f| &*f.member.broker).collect();
    assert_eq!(named, others);
    assert!(followers.iter().all(|f| f.voter), "{followers:?}");
    for broker in &others {
        assert_eq!(cluster.runtime(broker).followers(&key), None, "{broker}");
    }

    let gone = *others.iter().next().expect("a follower");
    down(&cluster, gone, true);
    eventually(|| {
        let followers = leading.followers(&key)?;
        followers
            .iter()
            .any(|f| &*f.member.broker == gone && !f.live)
            .then_some(())
    })
    .await;
    down(&cluster, gone, false);
    cluster.stop().await;
}

/// **Graceful stop waits for a leader's tail to reach a voting follower.**
/// When every follower is unreachable after a write enters the leader's log,
/// `wait_followers_caught_up` waits until a follower reconnects and catches up
/// to that tail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wait_followers_caught_up_waits_for_a_lagging_follower_to_receive_the_tail() {
    let mut cluster = Cluster::new(true);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let first = cluster.write(0, b"before").await;
    cluster.committed_everywhere(0, first).await;

    let key = shard(0);
    let leading = cluster.runtime(&leader.broker);
    let others: Vec<&str> = BROKERS
        .into_iter()
        .filter(|broker| *broker != &*leader.broker)
        .collect();
    assert_eq!(others.len(), 2);

    // Already caught up: returns immediately.
    tokio::time::timeout(Duration::from_secs(2), leading.wait_followers_caught_up())
        .await
        .expect("caught-up followers should not block");

    // Cut both followers off and append a record to the leader's log so the
    // leader's tail is ahead of every follower.
    for broker in &others {
        down(&cluster, broker, true);
    }
    let write_runtime = leading.clone();
    let write_key = key.clone();
    let write_task = tokio::spawn(async move {
        write_runtime
            .write_unchecked(&write_key, vec![(Bytes::from_static(b"tail"), None)])
            .await
    });
    let expected_tail = eventually(|| {
        let last = leading.status(&key)?.last_index?;
        (last > first).then_some(last)
    })
    .await;

    // While both followers remain unreachable, wait_followers_caught_up must
    // stay pending instead of returning early.
    let wait_runtime = leading.clone();
    let mut wait_task = tokio::spawn(async move {
        wait_runtime.wait_followers_caught_up().await;
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut wait_task)
            .await
            .is_err(),
        "wait_followers_caught_up returned while no follower had the leader's tail"
    );

    // Reconnect one follower: replication ships the tail and the wait completes.
    down(&cluster, others[0], false);
    tokio::time::timeout(Duration::from_secs(10), wait_task)
        .await
        .expect("wait_followers_caught_up timed out after healing a follower")
        .expect("wait task panicked");
    let written = tokio::time::timeout(Duration::from_secs(10), write_task)
        .await
        .expect("write timed out after healing a follower")
        .expect("write task panicked")
        .expect("write failed");
    assert_eq!(written.len(), 1);
    assert!(
        cluster
            .runtime(others[0])
            .status(&key)
            .and_then(|s| s.last_index)
            .is_some_and(|last| last >= expected_tail),
        "healed follower did not hold the leader's tail"
    );

    down(&cluster, others[1], false);
    cluster.stop().await;
}
