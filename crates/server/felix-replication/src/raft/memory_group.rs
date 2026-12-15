//! A memory group: the single-voter Raft group an in-memory stream shard
//! runs as, over a [`MemLog`].
//!
//! It is replaceable. The control plane places an in-memory shard again when
//! its owner is lost, and nothing inside Raft stops the old group, so the
//! group admits a write, answers one and takes a new reader only while the
//! broker's control-plane lease holds ([`BrokerLease`]). The lease is read at
//! admission and again at the answer: a write admitted under the lease and
//! answered after it lapsed would otherwise be acknowledged while a
//! successor may already serve.
//!
//! It has one voter for good. It is formed with openraft's `initialize` from
//! this member alone, refuses every membership change, sends no message and
//! is sent none. openraft starts every group at term 0, so the group carries
//! the assignment's generation beside the term and reports that.
//!
//! It runs no driver, no ticker and no background snapshot: a single voter
//! has nobody to replicate to and nothing to elect after its first term.
//!
//! Its writes skip openraft. openraft forms the group and writes its first
//! two entries; once it has applied them, the group holds its log for direct
//! writes and openraft proposes nothing more. The writer's task then appends
//! the entries openraft's leader would, at the next indexes, and marks them
//! committed and applied in the same step. The log refuses openraft's
//! appends from then on, so an index is never taken twice, and it keeps
//! the committed and applied marks openraft reads when it starts, so an
//! openraft started over the log carries on at the next index.
//! A cache shard's writes and a stream shard's consumer-group writes are the
//! exception: they are applied to the group's state and never appended,
//! since nothing reads them back (`cache.rs`, `groups.rs`).
//! The design is in `docs/memory-groups-design.md`.

mod alone;
mod cache;
mod groups;
mod machine;

use felix_storage::log::Index;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use felix_storage::raft_log::LogPoint;
use felix_storage::raft_log::memory::MemLog;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::entry::RaftPayload;
use openraft::storage::RaftLogStorage;
use openraft::type_config::alias::{PayloadOf, WatchReceiverOf};
use openraft::{Config, Raft, RaftMetrics, ServerState, SnapshotPolicy};

use super::propose::{Clock, Record};
use super::runtime::OpenError;
use super::types::{Command, GroupId, MemberId, ShardTypes};
use crate::ShardKind;
use crate::engine::CommitError;
use alone::{NoPeers, OneVoterLog};
use machine::MemoryMachine;

/// How long an open waits for the group's only member to elect itself. It
/// needs no other member, so this is only a bound on a stuck runtime.
const LEADS_WITHIN: Duration = Duration::from_secs(10);

/// The broker's control-plane lease, as a memory group reads it.
///
/// The broker service implements it over its heartbeat clock; a trait so
/// this crate does not depend on the service.
pub trait BrokerLease: Send + Sync {
    /// Whether the lease holds now, read against the clock. A broker
    /// suspended past its expiry must answer false here.
    fn holds(&self) -> bool;
}

/// Why a memory group does not serve a new reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MemoryRefusal {
    /// This broker holds no memory group for the shard.
    #[error("this broker holds no memory group for the shard")]
    NoGroup,
    /// The broker's control-plane lease has lapsed, so a successor may
    /// already serve the shard elsewhere.
    #[error("this broker's control-plane lease has lapsed")]
    LeaseLapsed,
    /// The group is closing or has stopped.
    #[error("the memory group has stopped")]
    Stopped,
}

pub(crate) struct MemoryGroup {
    pub(crate) id: GroupId,
    /// The assignment's generation: what dispatch reports and a forwarded
    /// write must carry. Never the Raft term.
    generation: AtomicU64,
    raft: Raft<ShardTypes, MemoryMachine>,
    /// openraft's metrics, kept rather than cloned from `raft` at each
    /// admission: a clone and its drop are atomics every writer shares.
    metrics: WatchReceiverOf<ShardTypes, RaftMetrics<ShardTypes>>,
    /// Held for direct writes once the group is open.
    log: MemLog<ShardTypes>,
    #[cfg(test)]
    member: MemberId,
    #[cfg(test)]
    machine: MemoryMachine,
    lease: Arc<dyn BrokerLease>,
    /// Set first by a close, so a write admitted before it is refused at its
    /// answer.
    stopped: AtomicBool,
    /// Held by an ordered write from before its append until its fanout is
    /// done, so subscribers see the group's writes in log order.
    order: Arc<tokio::sync::Mutex<()>>,
    /// A cache shard's state. `None` for a stream shard.
    cache: Option<cache::MemoryCache>,
    /// A stream shard's consumer groups. `None` for a cache shard.
    groups: Option<super::machine::Groups>,
}

/// An ordered write that is in the group's log: committed and applied.
/// Holds the group's write order until dropped, so the next write is
/// appended only once this one's fanout is done.
pub struct MemoryWrite {
    group: Arc<MemoryGroup>,
    point: LogPoint,
    _order: tokio::sync::OwnedMutexGuard<()>,
}

impl MemoryWrite {
    /// The write's last entry.
    pub fn point(&self) -> LogPoint {
        self.point
    }

    /// Whether the write may be acknowledged now: the broker's lease holds
    /// and the group has not begun to close. Call it right before the answer
    /// goes out. A refusal means the write is in the log, so the outcome is
    /// unknown.
    pub fn answer(&self) -> Result<(), CommitError> {
        self.group.answer()
    }
}

impl std::fmt::Debug for MemoryWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryWrite")
            .field("point", &self.point)
            .finish_non_exhaustive()
    }
}

impl MemoryGroup {
    /// Form the group from `member` alone and wait until it leads. `keep`
    /// bounds the applied entries its log holds. A cache shard's group
    /// stamps its writes by `clock`.
    pub(crate) async fn open(
        id: GroupId,
        member: MemberId,
        generation: u64,
        keep: NonZeroUsize,
        lease: Arc<dyn BrokerLease>,
        clock: Clock,
    ) -> Result<Self, OpenError> {
        let log = MemLog::new(keep);
        let machine = MemoryMachine::new(log.clone());
        let storage = OneVoterLog::new(log.clone(), member.clone());
        let config = Arc::new(config()?);
        let raft = Raft::new(member.clone(), config, NoPeers, storage, machine.clone())
            .await
            .map_err(|err| OpenError::Raft(err.to_string()))?;
        let opened = async {
            raft.initialize(BTreeSet::from([member.clone()]))
                .await
                .map_err(|err| err.to_string())?;
            // Elections are off: nothing would ever stand otherwise.
            raft.trigger()
                .elect(false)
                .await
                .map_err(|err| err.to_string())?;
            raft.wait(Some(LEADS_WITHIN))
                .state(ServerState::Leader, "a memory group leads")
                .await
                .map_err(|err| err.to_string())?;
            hold_for_direct(&raft, &log, &member).await
        };
        if let Err(err) = opened.await {
            let _ = raft.shutdown().await;
            return Err(OpenError::Raft(err));
        }
        let cache = (id.shard.kind == ShardKind::Cache).then(|| cache::MemoryCache::new(clock));
        let groups = (id.shard.kind == ShardKind::Stream).then(super::machine::Groups::default);
        Ok(Self {
            id,
            generation: AtomicU64::new(generation),
            metrics: raft.metrics(),
            raft,
            log,
            #[cfg(test)]
            member,
            #[cfg(test)]
            machine,
            lease,
            stopped: AtomicBool::new(false),
            order: Arc::default(),
            cache,
            groups,
        })
    }

    /// The generation this group serves at.
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Whether a new reader may be served, and at which generation. Reads
    /// the lease, so a lapsed group takes no subscriber that would then hang.
    pub(crate) fn serves_reads(&self) -> Result<u64, MemoryRefusal> {
        if self.stopped.load(Ordering::Acquire) || !self.leads() {
            return Err(MemoryRefusal::Stopped);
        }
        if !self.lease.holds() {
            return Err(MemoryRefusal::LeaseLapsed);
        }
        Ok(self.generation())
    }

    /// The same owner was assigned the shard again at `generation`: keep the
    /// group and serve at it. False, and nothing changes, unless it is above
    /// the current one.
    pub(crate) fn continue_to(&self, generation: u64) -> bool {
        self.generation.fetch_max(generation, Ordering::AcqRel) < generation
    }

    /// Write `records` and answer once they are applied, which at one voter
    /// is once they are in the log. `generation` is the one the caller was
    /// routed at; zero takes any. Returns the batch's last entry.
    ///
    /// The log keeps only its newest entries, so only the records it keeps
    /// are taken from `records`; a lazy iterator builds no others.
    ///
    /// The batch is appended on the caller's task, without openraft, at
    /// consecutive indexes in one step, so concurrent batches never
    /// interleave or share an index. Once appended it is committed and
    /// applied; it is acknowledged only if the lease still holds and the
    /// group has not begun to close.
    pub(crate) async fn write<R>(
        &self,
        generation: u64,
        records: R,
    ) -> Result<LogPoint, CommitError>
    where
        R: IntoIterator<Item = Record>,
        R::IntoIter: ExactSizeIterator + DoubleEndedIterator,
    {
        let records = records.into_iter();
        if records.len() == 0 {
            return Err(not_appended("it held no record"));
        }
        self.admit(generation)?;
        let written = self
            .log
            .append_direct(records.map(payload))
            .map_err(|_| not_appended("the memory group's log is not held for its writes"))?;
        self.answer()?;
        Ok(LogPoint {
            term: written.leader_id.term,
            index: Index::new(written.index),
        })
    }

    /// [`Self::write`], holding the group's write order from before the
    /// append until the returned [`MemoryWrite`] drops, and without the
    /// answer check: the caller fans the write out under the order, then asks
    /// [`MemoryWrite::answer`] right before it acknowledges.
    pub(crate) async fn write_in_order<R>(
        self: Arc<Self>,
        generation: u64,
        records: R,
    ) -> Result<MemoryWrite, CommitError>
    where
        R: IntoIterator<Item = Record>,
        R::IntoIter: ExactSizeIterator + DoubleEndedIterator,
    {
        let records = records.into_iter();
        if records.len() == 0 {
            return Err(not_appended("it held no record"));
        }
        // Taken before the admission check, so a close that begins while
        // this waits is seen and nothing is appended.
        let order = Arc::clone(&self.order).lock_owned().await;
        self.admit(generation)?;
        let written = self
            .log
            .append_direct(records.map(payload))
            .map_err(|_| not_appended("the memory group's log is not held for its writes"))?;
        Ok(MemoryWrite {
            point: LogPoint {
                term: written.leader_id.term,
                index: Index::new(written.index),
            },
            group: self,
            _order: order,
        })
    }

    /// Wait until no ordered write holds the group's order: every write
    /// appended so far has finished its fanout.
    pub(crate) async fn quiesce(&self) {
        drop(self.order.lock().await);
    }

    /// Stop admitting and answering. A write already admitted is refused at
    /// its answer.
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        if let Some(cache) = &self.cache {
            cache.stop();
        }
    }

    /// [`Self::stop`], then stop openraft.
    pub(crate) async fn shutdown(&self) {
        self.stop();
        let _ = self.raft.shutdown().await;
    }

    pub(crate) fn stopping(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// The group's Raft term. Stays inside the engine; see [`Self::generation`].
    #[cfg(test)]
    pub(crate) fn term(&self) -> u64 {
        self.raft.metrics().borrow_watched().current_term
    }

    #[cfg(test)]
    pub(crate) fn raft(&self) -> &Raft<ShardTypes, MemoryMachine> {
        &self.raft
    }

    #[cfg(test)]
    pub(crate) fn log(&self) -> &MemLog<ShardTypes> {
        &self.log
    }

    /// Stop this group's openraft and start another over the same log and
    /// state machine, with the log given back to it, as openraft would
    /// start after a restart. Nothing in the broker does this; it shows that
    /// what openraft reads when it starts matches the direct writes.
    #[cfg(test)]
    pub(crate) async fn reopen_openraft(&self) -> Raft<ShardTypes, MemoryMachine> {
        let _ = self.raft.shutdown().await;
        self.log.release_to_openraft();
        let storage = OneVoterLog::new(self.log.clone(), self.member.clone());
        Raft::new(
            self.member.clone(),
            Arc::new(config().expect("config")),
            NoPeers,
            storage,
            self.machine.clone(),
        )
        .await
        .expect("reopened")
    }

    /// The voters and learners of the membership in force.
    #[cfg(test)]
    pub(crate) fn members(&self) -> BTreeSet<MemberId> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let membership = metrics.membership_config.membership();
        membership
            .voter_ids()
            .chain(membership.learner_ids())
            .collect()
    }

    /// The admission check, before anything is proposed.
    fn admit(&self, generation: u64) -> Result<(), CommitError> {
        if self.stopped.load(Ordering::Acquire) || !self.leads() {
            return Err(not_appended("the memory group has stopped"));
        }
        // A broker with stale routes may forward to a group a newer or older
        // assignment opened.
        if generation != 0 && generation != self.generation() {
            return Err(not_appended(
                "it was routed at another generation than the memory group serves",
            ));
        }
        if !self.lease.holds() {
            return Err(not_appended("this broker's control-plane lease has lapsed"));
        }
        Ok(())
    }

    /// The answer check. The write is in the log, but if the lease lapsed
    /// meanwhile a successor may serve, so it is not acknowledged.
    /// The close is read last, so a close that begins while the lease is
    /// read is still seen.
    fn answer(&self) -> Result<(), CommitError> {
        if !self.lease.holds() {
            return Err(unanswered("this broker's control-plane lease lapsed"));
        }
        if self.stopped.load(Ordering::Acquire) {
            return Err(unanswered("the memory group stopped"));
        }
        Ok(())
    }

    fn leads(&self) -> bool {
        let metrics = self.metrics.borrow_watched();
        metrics.state == ServerState::Leader && metrics.running_state.is_ok()
    }
}

/// openraft's config for a memory group: no timers at all, and channels
/// sized for one writer's traffic.
fn config() -> Result<Config, OpenError> {
    Config {
        cluster_name: "felix-memory".into(),
        enable_tick: false,
        enable_heartbeat: false,
        enable_elect: false,
        snapshot_policy: SnapshotPolicy::Never,
        // Restarted over its log, it waits to be asked before it elects.
        enable_leader_restore: Some(false),
        // The log drops applied entries itself; openraft never purges.
        max_in_snapshot_log_to_keep: u64::MAX,
        api_channel_size: Some(256),
        api_batch_capacity: Some(64),
        notification_channel_size: Some(256),
        state_machine_channel_size: Some(64),
        log_stage_capacity: Some(1),
        enable_pre_vote: Some(false),
        ..Config::default()
    }
    .validate()
    .map_err(|err| OpenError::Raft(err.to_string()))
}

/// Hand the log to direct writes, once openraft has applied what it wrote
/// to form the group and take office. The group must have exactly this one
/// voter: direct writes count this member alone as the majority.
async fn hold_for_direct(
    raft: &Raft<ShardTypes, MemoryMachine>,
    log: &MemLog<ShardTypes>,
    me: &MemberId,
) -> Result<(), String> {
    let last = log
        .clone()
        .get_log_state()
        .await
        .map_err(|err| err.to_string())?
        .last_log_id
        .map(|last| last.index);
    let metrics = raft
        .wait(Some(LEADS_WITHIN))
        .applied_index(last, "a memory group applied its first term")
        .await
        .map_err(|err| err.to_string())?;
    let membership = metrics.membership_config.membership();
    let members: Vec<_> = membership
        .voter_ids()
        .chain(membership.learner_ids())
        .collect();
    if members != [me.clone()] {
        return Err(format!(
            "a memory group must have only {me} as a member, not {members:?}"
        ));
    }
    log.hold_for_direct().map_err(|err| err.to_string())
}

/// The payload openraft's leader stores for a client write: `client_write`
/// builds it with the same call.
pub(super) fn payload(record: Record) -> PayloadOf<ShardTypes> {
    PayloadOf::<ShardTypes>::normal(command(record))
}

pub(super) fn command(record: Record) -> Command {
    Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: record.timestamp_micros,
        payload: record.payload,
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: record.headers.map(Box::new),
        written: None,
        cond: None,
    }
}

fn not_appended(detail: &'static str) -> CommitError {
    CommitError::NotAppended {
        what: "write",
        detail,
    }
}

/// The write may be in the log, so the client is told the outcome is unknown.
fn unanswered(detail: &'static str) -> CommitError {
    CommitError::LeadershipLost {
        what: "write",
        detail,
    }
}

#[cfg(test)]
mod tests;
