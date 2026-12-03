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
//! The design is in `docs/memory-groups-design.md`.

mod alone;
mod machine;

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use felix_storage::raft_log::LogPoint;
use felix_storage::raft_log::memory::MemLog;
use futures::StreamExt;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::error::ClientWriteError;
use openraft::raft::WriteOption;
use openraft::{Config, Raft, ServerState, SnapshotPolicy};

use super::propose::Record;
use super::runtime::OpenError;
use super::types::{Command, GroupId, MemberId, ShardTypes};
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
    lease: Arc<dyn BrokerLease>,
    /// Set first by a close, so a write admitted before it is refused at its
    /// answer.
    stopped: AtomicBool,
}

impl MemoryGroup {
    /// Form the group from `member` alone and wait until it leads. `keep`
    /// bounds the applied entries its log holds.
    pub(crate) async fn open(
        id: GroupId,
        member: MemberId,
        generation: u64,
        keep: NonZeroUsize,
        lease: Arc<dyn BrokerLease>,
    ) -> Result<Self, OpenError> {
        let log = MemLog::new(keep);
        let machine = MemoryMachine::new(log.clone());
        let storage = OneVoterLog::new(log, member.clone());
        let config = Arc::new(config()?);
        let raft = Raft::new(member.clone(), config, NoPeers, storage, machine)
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
            Ok::<_, String>(())
        };
        if let Err(err) = opened.await {
            let _ = raft.shutdown().await;
            return Err(OpenError::Raft(err));
        }
        Ok(Self {
            id,
            generation: AtomicU64::new(generation),
            raft,
            lease,
            stopped: AtomicBool::new(false),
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
    /// The batch goes to openraft as one message, which appends all of it at
    /// consecutive indexes or none of it, so concurrent batches never
    /// interleave. A caller that stops waiting after that leaves the whole
    /// batch written and unanswered.
    pub(crate) async fn write(
        &self,
        generation: u64,
        records: Vec<Record>,
    ) -> Result<LogPoint, CommitError> {
        if records.is_empty() {
            return Err(not_appended("it held no record"));
        }
        self.admit(generation)?;
        let mut results = self
            .raft
            .client_write_many(records.into_iter().map(command), WriteOption::default())
            .await
            // Not submitted: openraft had stopped.
            .map_err(|_| not_appended("the memory group has stopped"))?;
        let mut last = None;
        while let Some(result) = results.next().await {
            match result {
                Ok(Ok(written)) => {
                    last = Some(LogPoint {
                        term: written.log_id.leader_id.term,
                        index: written.log_id.index,
                    });
                }
                Ok(Err(err)) => return Err(refused(&err, last.is_some())),
                Err(_) => return Err(unanswered("the memory group stopped")),
            }
        }
        self.answer()?;
        last.ok_or_else(|| unanswered("the memory group stopped"))
    }

    /// Stop admitting and answering. A write already admitted is refused at
    /// its answer.
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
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
        if self.stopped.load(Ordering::Acquire) {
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
    fn answer(&self) -> Result<(), CommitError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(unanswered("the memory group stopped"));
        }
        if !self.lease.holds() {
            return Err(unanswered("this broker's control-plane lease lapsed"));
        }
        Ok(())
    }

    fn leads(&self) -> bool {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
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

fn command(record: Record) -> Command {
    Command {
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

/// What an entry's refusal means for its batch. openraft refuses a batch
/// whole with `ForwardToLeader` before appending any of it; a refusal after
/// an entry of the batch was applied leaves that entry written, so the
/// outcome is unknown.
fn refused(err: &ClientWriteError<ShardTypes>, applied_before: bool) -> CommitError {
    match err {
        ClientWriteError::ForwardToLeader(_) if !applied_before => {
            not_appended("the memory group does not lead")
        }
        _ => unanswered("the memory group stopped"),
    }
}

#[cfg(test)]
mod tests;
