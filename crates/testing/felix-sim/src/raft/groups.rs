//! Consumer groups beside the publish workload: clients that poll, ack, nack
//! and extend a group of each shard while the nemesis moves its leader, and a
//! drain after the heal. What they saw goes into the history's group
//! operations, for the group rules (`felix_cluster::history::checker`).
//!
//! The reader is the broker's own `RaftGroups`, over this member's engine as
//! the service builds it (`shards/raft/groups.rs`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use felix_broker::{
    BrokerError, Claimed, ClaimsSetting, FreshGroups, GroupConsensus, GroupEntry, GroupKey,
    NotReadable, Proposed, RaftGroups, ShardGroups, StreamLog,
};
use felix_cluster::history::group::{
    ClaimTerms, Delivered, Drained, GroupAction, GroupName, GroupOp, GroupOutcome, Settle,
};
use felix_cluster::history::rng::Rng;
use felix_replication::engine::{CommitError, HandOver, WriteFence, Written};
use felix_replication::raft::{GroupWriteError, RaftEngine, RaftShard};
use felix_replication::{ShardKey, ShardKind};
use parking_lot::{Mutex, RwLock};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::opens::Opens;
use super::{ANSWER, NAMESPACE, Sim, TENANT, list, stream};

/// How long a claim stands before the record is handed out again, short
/// enough that lapses happen inside a run.
pub(super) const VISIBILITY: Duration = Duration::from_secs(2);
/// Hand-outs before a record is dead-lettered.
pub(super) const MAX_ATTEMPTS: u32 = 5;
/// Records a poll takes.
const POLL_MAX: usize = 3;
/// Share of a clean run's polls aimed at a leader that was deposed, when
/// there is one.
const DEPOSED_POLLS: u64 = 10;
/// Share of a client's polls that follow a drop of the member's trackers, when
/// the run forgets claims mid term.
const FORGET_PERCENT: u64 = 25;
/// Polls the drain makes before it gives up on a group.
const DRAIN_ROUNDS: usize = 120;

/// A term this member leads, as the service's `Lead` keeps it.
struct Lead {
    term: u64,
}

/// What the service's `Leading` does with the engine's calls: the terms this
/// member leads, the groups' step-down when a term is lost, and their
/// hand-over before a planned transfer. The step-down and hand-over are the
/// broker's own `RaftGroups` code.
pub(super) struct Leads {
    opens: Arc<Opens>,
    terms: Arc<Mutex<BTreeMap<ShardKey, Lead>>>,
    node: OnceLock<Node>,
}

struct Node {
    engine: RaftEngine,
    groups: Weak<RaftGroups<GroupsOnRaft>>,
}

impl Leads {
    pub(super) fn new(opens: Arc<Opens>) -> Self {
        Self {
            opens,
            terms: Arc::default(),
            node: OnceLock::new(),
        }
    }

    /// Give the fence the member it acts for, once the member is built.
    pub(super) fn attach(&self, engine: RaftEngine, groups: &Arc<RaftGroups<GroupsOnRaft>>) {
        let _ = self.node.set(Node {
            engine,
            groups: Arc::downgrade(groups),
        });
    }

    /// The term `key` was led in is lost: stop serving it and drop its
    /// groups' trackers. Whether this member led that term.
    pub(super) fn step_down(&self, key: &ShardKey, term: u64) -> bool {
        let mut terms = self.terms.lock();
        if !terms.get(key).is_some_and(|lead| lead.term <= term) {
            return false;
        }
        terms.remove(key);
        drop(terms);
        if let Some(groups) = self.node.get().and_then(|node| node.groups.upgrade()) {
            groups.step_down(&group_of(key), term);
        }
        true
    }

    /// The term served for `shard`: one the engine opened here and has not
    /// since reported lost. The service also waits for the stream to reach the
    /// committed tail, which the simulation's stream follows as it commits.
    fn serving(&self, shard: &ShardKey) -> Option<u64> {
        let term = self.terms.lock().get(shard)?.term;
        let node = self.node.get()?;
        let open = node.engine.shard(shard)?.open_term();
        (open == Some(term)).then_some(term)
    }
}

impl WriteFence for Leads {
    fn quiesced(&self, _key: &ShardKey) -> bool {
        true
    }

    fn opened(&self, key: &ShardKey, term: u64) {
        let mut terms = self.terms.lock();
        if terms.get(key).is_none_or(|lead| lead.term < term) {
            terms.insert(key.clone(), Lead { term });
        }
    }

    fn deposed(&self, key: &ShardKey, term: u64) {
        self.step_down(key, term);
    }

    fn handing_over(&self, key: &ShardKey, term: u64, deadline: std::time::Instant) -> HandOver {
        let groups = self.node.get().and_then(|node| node.groups.upgrade());
        let (key, opens) = (key.clone(), Arc::clone(&self.opens));
        Box::pin(async move {
            let Some(groups) = groups else {
                return Box::new(()) as Box<dyn Send>;
            };
            let (fenced, flushed) = groups.hand_over(&group_of(&key), term, deadline).await;
            // A flush that missed claims leaves them to be redelivered, as
            // after a crash.
            opens.flushed(flushed.is_ok());
            Box::new(fenced) as Box<dyn Send>
        })
    }
}

/// A shard's groups as this member's Raft group decides them.
pub(super) struct GroupsOnRaft {
    engine: RaftEngine,
    leads: Arc<Leads>,
    /// Serve from this member's applied state with no read index, as a
    /// deposed leader that has not heard of the new term would. Only the
    /// test that shows the group rules catch it turns this on.
    stale: bool,
    /// Stands in for the wall clock, so a run repeats.
    stamp: AtomicU64,
}

impl GroupsOnRaft {
    pub(super) fn new(engine: RaftEngine, leads: Arc<Leads>, stale: bool) -> Self {
        Self {
            engine,
            leads,
            stale,
            stamp: AtomicU64::new(1),
        }
    }

    fn serving(&self, shard: &ShardKey) -> Result<u64, BrokerError> {
        self.leads
            .serving(shard)
            .ok_or(BrokerError::StateNotReadable(NotReadable::Refused))
    }

    /// `shard`'s member here, refused as the service refuses one it lacks.
    fn member(&self, shard: &ShardKey) -> Result<RaftShard, BrokerError> {
        self.engine
            .shard(shard)
            .ok_or(BrokerError::StateNotReadable(NotReadable::Refused))
    }
}

impl GroupConsensus for GroupsOnRaft {
    async fn fresh(
        &self,
        key: &GroupKey,
        deadline: std::time::Instant,
    ) -> felix_broker::Result<FreshGroups> {
        let shard = shard_of(key);
        let term = self.serving(&shard)?;
        let member = self.member(&shard)?;
        if !self.stale {
            within(deadline, member.confirm_read(term)).await?;
        }
        let groups = member
            .groups()
            .ok_or(BrokerError::StateNotReadable(NotReadable::Refused))?;
        Ok(FreshGroups { term, groups })
    }

    fn leading(&self, key: &GroupKey) -> Option<FreshGroups> {
        let shard = shard_of(key);
        let term = self.serving(&shard).ok()?;
        let groups = self.engine.shard(&shard)?.groups()?;
        Some(FreshGroups { term, groups })
    }

    fn folded(&self, key: &GroupKey) -> Option<Arc<RwLock<ShardGroups>>> {
        self.engine.shard(&shard_of(key))?.groups()
    }

    async fn caught_up(
        &self,
        key: &GroupKey,
        term: u64,
        deadline: std::time::Instant,
    ) -> felix_broker::Result<()> {
        let shard = shard_of(key);
        if self.serving(&shard)? != term {
            return Err(BrokerError::StateNotReadable(NotReadable::Refused));
        }
        if self.stale {
            return Ok(());
        }
        let member = self.member(&shard)?;
        within(deadline, member.applied_own_term(term)).await
    }

    async fn propose(
        &self,
        key: &GroupKey,
        term: u64,
        entries: &[GroupEntry],
    ) -> felix_broker::Result<Proposed> {
        let stamp = self.stamp.fetch_add(1, Ordering::Relaxed);
        let written = self
            .member(&shard_of(key))?
            .propose_groups(term, stamp, entries)
            .await
            .map_err(proposal_error)?;
        Ok(Proposed {
            term: written.generation,
            index: written.index.unwrap_or(written.end - 1),
            end: written.end,
        })
    }

    async fn applied(
        &self,
        key: &GroupKey,
        proposed: Proposed,
        deadline: std::time::Instant,
    ) -> felix_broker::Result<()> {
        let written = Written {
            first: proposed.end,
            end: proposed.end,
            generation: proposed.term,
            index: Some(proposed.index),
        };
        // The deadline is on tokio's paused clock, not the system's.
        let timeout = deadline.saturating_duration_since(Instant::now().into_std());
        self.member(&shard_of(key))?
            .await_commit(written, timeout)
            .await
            .map_err(broker_error)
    }
}

async fn within(
    deadline: std::time::Instant,
    work: impl Future<Output = Result<(), CommitError>>,
) -> felix_broker::Result<()> {
    match tokio::time::timeout_at(deadline.into(), work).await {
        Ok(done) => done.map_err(broker_error),
        Err(_) => Err(BrokerError::ProposalsStalled {
            waited: Duration::ZERO,
        }),
    }
}

fn broker_error(err: CommitError) -> BrokerError {
    match err {
        CommitError::TimedOut { timeout, .. } => BrokerError::ProposalsStalled { waited: timeout },
        _ => BrokerError::StateNotReadable(NotReadable::Refused),
    }
}

fn proposal_error(err: GroupWriteError) -> BrokerError {
    if !err.may_commit {
        return broker_error(err.error);
    }
    BrokerError::WriteUnsettled {
        timed_out: matches!(err.error, CommitError::TimedOut { .. }),
        detail: err.error.to_string(),
    }
}

fn shard_of(key: &GroupKey) -> ShardKey {
    ShardKey {
        tenant_id: key.tenant_id.clone(),
        namespace: key.namespace.clone(),
        stream: key.stream.clone(),
        shard: key.shard,
        kind: ShardKind::Stream,
    }
}

/// The shard of `key` as a group key, for `RaftGroups::step_down` and
/// `hand_over`, which read no group from it.
fn group_of(key: &ShardKey) -> GroupKey {
    GroupKey {
        tenant_id: key.tenant_id.clone(),
        namespace: key.namespace.clone(),
        stream: key.stream.clone(),
        shard: key.shard,
        group: String::new(),
    }
}

fn group_key(shard: u32) -> GroupKey {
    GroupKey {
        tenant_id: TENANT.into(),
        namespace: NAMESPACE.into(),
        stream: stream(shard),
        shard: 0,
        group: "g".into(),
    }
}

fn name(shard: u32) -> GroupName {
    GroupName {
        list: list(shard),
        group: "g".into(),
    }
}

fn deadline() -> std::time::Instant {
    (Instant::now() + ANSWER).into_std()
}

/// How a write ended, as far as the client can tell. A refusal that names a
/// lapsed or unknown claim wrote nothing. Anything else may have committed.
fn outcome(result: &felix_broker::Result<()>) -> GroupOutcome {
    match result {
        Ok(()) => GroupOutcome::Ok,
        Err(BrokerError::GroupClaimLapsed { .. } | BrokerError::GroupOffsetNotHandedOut { .. }) => {
            GroupOutcome::Fail
        }
        Err(_) => GroupOutcome::Info,
    }
}

impl Sim {
    /// One client of `shard`'s group. It polls mostly the leader, and
    /// finishes each record it was handed: acks most, nacks some, extends
    /// some, and lets a few lapse.
    pub(super) async fn group_client(
        self: Arc<Self>,
        shard: u32,
        mut rng: Rng,
        stop: CancellationToken,
    ) {
        let process = self.next_process.fetch_add(1, Ordering::Relaxed);
        while !stop.is_cancelled() {
            let pause = if self.stale_groups {
                (Duration::from_millis(300), Duration::from_millis(900))
            } else {
                (Duration::from_millis(20), Duration::from_millis(150))
            };
            tokio::time::sleep(rng.between(pause.0, pause.1)).await;
            let member = if self.stale_groups {
                match self.stale_target(shard, &mut rng) {
                    Some(member) => member,
                    None => continue,
                }
            } else {
                // Some polls go to a leader that was deposed, which has to
                // refuse: a read index that stops doing so shows in a clean run.
                let deposed = rng.percent(DEPOSED_POLLS).then(|| self.deposed(shard));
                match (deposed.flatten(), self.leader(shard)) {
                    (Some(deposed), _) => {
                        self.deposed_polls.fetch_add(1, Ordering::Relaxed);
                        deposed
                    }
                    (None, Some(leader)) if !rng.percent(15) => leader,
                    _ => rng.below(self.members.len() as u64) as usize,
                }
            };
            if self.forget_claims && rng.percent(FORGET_PERCENT) {
                self.forget_claims_of(member, shard);
            }
            let max = if self.stale_groups { 1 } else { POLL_MAX };
            let Some(claimed) = self.group_poll(process, member, shard, max).await else {
                continue;
            };
            for record in claimed {
                // The leader may have changed since the poll.
                let at = match self.leader(shard) {
                    Some(leader) if rng.percent(20) => leader,
                    _ => member,
                };
                match rng.below(100) {
                    0..60 => {
                        self.group_ack(process, at, shard, record.offset).await;
                    }
                    60..75 => {
                        self.group_nack(process, at, shard, &record).await;
                    }
                    75..90 => {
                        self.group_extend(process, at, shard, &record).await;
                        self.group_ack(process, at, shard, record.offset).await;
                    }
                    // A lapsed claim at the cut-off leader would make its next
                    // poll a redelivery, which has to write and so cannot be
                    // served stale. The stale run leaves none.
                    _ if self.stale_groups => {
                        self.group_ack(process, at, shard, record.offset).await;
                    }
                    _ => {}
                }
            }
        }
    }

    /// Drop `member`'s trackers of `shard` while its term stands, as a tracker
    /// dropped after a refused proposal would be.
    fn forget_claims_of(&self, member: usize, shard: u32) {
        let at = self.at(member);
        let key = super::key(shard);
        if let Some(term) = at.engine.shard(&key).and_then(|raft| raft.open_term()) {
            at.groups.step_down(&group_of(&key), term);
        }
    }

    /// Where a client of the stale run polls. It leaves a leader that is cut
    /// off alone until a successor serves the group, then asks the cut-off
    /// leader about half the time, as a client that never heard of the
    /// change would, so a stale answer lands after the successor's acks.
    /// Polls are one record at a time and slow, so records are left that the
    /// cut-off leader has not handed out when it is cut off.
    fn stale_target(&self, shard: u32, rng: &mut Rng) -> Option<usize> {
        let leader = self.leader(shard)?;
        if let Some(deposed) = self.deposed(shard) {
            return Some(if rng.percent(50) { deposed } else { leader });
        }
        let cut_off = self.links.is_cut_off(leader, self.members.len());
        (!cut_off).then_some(leader)
    }

    /// Poll `member`, and record what it handed out. `None` when it refused.
    async fn group_poll(
        &self,
        process: usize,
        member: usize,
        shard: u32,
        max: usize,
    ) -> Option<Vec<Claimed>> {
        let at = self.at(member);
        let (group, log, bound) = (
            group_key(shard),
            self.group_log(&at, shard),
            super::key(shard),
        );
        let committed = || {
            at.engine
                .shard(&bound)
                .map(|raft| raft.read_bound())
                .ok_or(BrokerError::StateNotReadable(NotReadable::Refused))
        };
        let invoke = self.now();
        let claims = self.groups?;
        let polled = at
            .groups
            .poll_below(
                &group,
                &log,
                committed,
                max,
                Instant::now().into_std(),
                None,
                None,
                claims,
                deadline(),
            )
            .await;
        let claimed = polled.ok()?;
        // A member whose power went out answers no one.
        if self.disks.power() && at.down.is_cancelled() {
            return None;
        }
        let delivered = claimed
            .iter()
            .map(|c| Delivered {
                offset: c.offset,
                attempts: c.attempts,
                term: c.term,
            })
            .collect();
        self.record_group(process, invoke, shard, GroupAction::Poll { delivered });
        Some(claimed)
    }

    pub(super) async fn group_ack(&self, process: usize, member: usize, shard: u32, offset: u64) {
        let at = self.at(member);
        let (group, log) = (group_key(shard), self.group_log(&at, shard));
        let invoke = self.now();
        let settled = async {
            let tail = log.tail_offset().await?;
            at.groups
                .inherit_below(&group, tail, offset, deadline())
                .await?;
            at.groups.ack(&group, offset, deadline()).await
        }
        .await;
        self.record_settle(process, invoke, shard, offset, Settle::Ack, &settled);
    }

    async fn group_nack(&self, process: usize, member: usize, shard: u32, record: &Claimed) {
        let at = self.at(member);
        let invoke = self.now();
        let settled = at
            .groups
            .nack_after(
                &group_key(shard),
                record.offset,
                Some(record.attempts),
                Duration::ZERO,
                Instant::now().into_std(),
                deadline(),
            )
            .await;
        self.record_settle(
            process,
            invoke,
            shard,
            record.offset,
            Settle::Nack,
            &settled,
        );
    }

    async fn group_extend(&self, process: usize, member: usize, shard: u32, record: &Claimed) {
        let at = self.at(member);
        let invoke = self.now();
        let settled = at
            .groups
            .extend(
                &group_key(shard),
                record.offset,
                record.attempts,
                VISIBILITY,
                Instant::now().into_std(),
                deadline(),
            )
            .await;
        self.record_settle(
            process,
            invoke,
            shard,
            record.offset,
            Settle::Extend,
            &settled,
        );
    }

    fn group_log(&self, at: &super::Member, shard: u32) -> StreamLog {
        StreamLog::from_frames(at.logs[shard as usize].clone())
    }

    fn record_settle(
        &self,
        process: usize,
        invoke: u64,
        shard: u32,
        offset: u64,
        settle: Settle,
        settled: &felix_broker::Result<()>,
    ) {
        let action = GroupAction::Settle {
            offset,
            settle,
            outcome: outcome(settled),
        };
        self.record_group(process, invoke, shard, action);
    }

    fn record_group(&self, process: usize, invoke: u64, shard: u32, action: GroupAction) {
        let op = GroupOp {
            process,
            invoke,
            complete: self.now(),
            group: name(shard),
            action,
        };
        self.history.lock().groups.ops.push(op);
    }

    /// After the heal and with the writers stopped: poll each group through
    /// its leader and ack everything, until nothing is owed or in flight.
    /// A group that does not drain is a finding, and is left undrained so
    /// the no-loss rule does not judge it.
    pub(super) async fn drain_groups(&self) {
        let Some(claims) = self.groups else {
            return;
        };
        for shard in 0..self.shards {
            self.history.lock().groups.claims.insert(
                name(shard),
                ClaimTerms {
                    durable: claims == ClaimsSetting::Durable,
                    visibility: VISIBILITY.as_nanos() as u64,
                    // One clock serves every member, so there is no lag.
                    slack: 0,
                },
            );
        }
        let process = self.next_process.fetch_add(1, Ordering::Relaxed);
        for shard in 0..self.shards {
            if self.is_closed(shard) {
                continue;
            }
            match self.drain_group(process, shard).await {
                Some(drained) => {
                    let mut history = self.history.lock();
                    history.groups.drained.insert(name(shard), drained);
                }
                None => self.finding(format!(
                    "{}: the group did not drain within {DRAIN_ROUNDS} polls",
                    list(shard)
                )),
            }
        }
    }

    async fn drain_group(&self, process: usize, shard: u32) -> Option<Drained> {
        for _ in 0..DRAIN_ROUNDS {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let Some(member) = self.leader(shard) else {
                continue;
            };
            let Some(claimed) = self.group_poll(process, member, shard, 50).await else {
                continue;
            };
            for record in &claimed {
                self.group_ack(process, member, shard, record.offset).await;
            }
            if !claimed.is_empty() {
                continue;
            }
            let at = self.at(member);
            let group = group_key(shard);
            let Ok(snapshot) = at.groups.describe(&group, deadline()).await else {
                continue;
            };
            if snapshot.in_flight > 0 || snapshot.owed > 0 {
                continue;
            }
            let Ok(dead) = at.groups.dead_letters(&group, deadline()).await else {
                continue;
            };
            return Some(Drained {
                dead_letters: dead.into_iter().collect(),
                trimmed_below: 0,
            });
        }
        None
    }
}
