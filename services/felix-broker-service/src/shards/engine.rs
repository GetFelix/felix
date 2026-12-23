//! Which replication engine a shard's writes and reads go to.

use std::sync::Arc;
use std::time::Duration;

use felix_replication::engine::{CommitError, Unreadable};

use super::ShardKey;
use super::routing::IngressRouter;

mod local;

/// The engine this broker runs, read against how it serves each shard. What
/// the stream write and read paths hold in place of the router.
///
/// A shard a Raft member runs here ([`StreamEngine::raft`]) is written
/// through [`StreamEngine::publish_on_raft`] and read up to its commit
/// index. Any other shard has no follower to wait on: an in-memory stream
/// shard, or a shard of a standalone broker without durable storage. Those
/// answer from how this broker serves them (`local`).
pub struct StreamEngine {
    local: local::Local<IngressRouter>,
    /// The fleet's features, for the paths that wait for one. `None` outside
    /// a cluster.
    fleet: Option<Arc<felix_common::fleet::FleetGate>>,
    raft: std::sync::OnceLock<Arc<super::raft::RaftShards>>,
}

impl StreamEngine {
    /// `serving` is `None` outside a cluster.
    pub fn new(serving: Option<Arc<IngressRouter>>) -> Self {
        Self {
            local: local::Local::new(serving),
            fleet: None,
            raft: std::sync::OnceLock::new(),
        }
    }

    /// Read the fleet's features from `fleet`.
    pub fn with_fleet(mut self, fleet: Arc<felix_common::fleet::FleetGate>) -> Self {
        self.fleet = Some(fleet);
        self
    }

    /// The shard routing this broker serves by, in a cluster.
    pub fn serving(&self) -> Option<&Arc<IngressRouter>> {
        self.local.serving()
    }

    /// Whether the fleet has enabled `feature`. False outside a cluster.
    pub fn fleet_supports(&self, feature: felix_common::fleet::FleetFeature) -> bool {
        self.fleet
            .as_ref()
            .is_some_and(|fleet| fleet.supports(feature))
    }

    /// Send the shards `raft` holds to their groups. Only the first call
    /// counts.
    pub(crate) fn set_raft(&self, raft: Arc<super::raft::RaftShards>) {
        let _ = self.raft.set(raft);
    }

    /// `shard`'s Raft group on this broker, looked up once: what its writes
    /// and reads go through. `None` when no Raft member runs it here.
    pub fn raft(&self, shard: &ShardKey) -> Option<felix_replication::raft::RaftShard> {
        self.raft.get()?.shard_for(shard)
    }

    /// The term this broker leads `shard`'s Raft group in and may take its
    /// writes at, as the member serves it (`RaftShard::open_term`).
    pub fn raft_term(&self, shard: &ShardKey) -> Option<u64> {
        self.raft.get()?.leading(shard)
    }

    /// This broker's member of `shard`'s Raft group as it last saw the group,
    /// for `shard_inspect`.
    pub(crate) fn raft_view(&self, shard: &ShardKey) -> Option<felix_wire::InspectedRaft> {
        {
            use felix_replication::raft::Role;
            let shards = self.raft.get()?;
            let stopped = shards
                .stopped_copy(shard)
                .map(|stopped| felix_wire::InspectedStop {
                    term: stopped.term,
                    error: stopped.error,
                });
            // A stopped copy is closed until it reopens, and still reported.
            let Some((raft, status)) = self.raft(shard).and_then(|raft| {
                let status = raft.status()?;
                Some((raft, status))
            }) else {
                let stopped = stopped?;
                return Some(felix_wire::InspectedRaft {
                    role: "stopped".to_string(),
                    term: stopped.term,
                    leader: None,
                    last_index: None,
                    committed: None,
                    voters: Vec::new(),
                    stopped: Some(stopped),
                });
            };
            let voters = raft.voters().unwrap_or_default();
            Some(felix_wire::InspectedRaft {
                role: match status.role {
                    Role::Leader => "leader",
                    Role::Candidate => "candidate",
                    Role::Follower => "follower",
                    Role::Learner => "learner",
                    Role::Stopped => "stopped",
                }
                .to_string(),
                term: status.term,
                leader: status.leader.map(|member| member.broker.to_string()),
                last_index: status.last_index,
                committed: status.committed,
                voters: voters
                    .into_iter()
                    .map(|member| member.broker.to_string())
                    .collect(),
                stopped,
            })
        }
    }

    /// Why this broker's copy of `shard` could not be opened, for
    /// `shard_inspect`.
    pub(crate) fn open_failure(&self, shard: &ShardKey) -> Option<String> {
        self.raft.get()?.open_failure(shard)
    }

    /// The leader's account of each other member of `shard`'s Raft group,
    /// for `shard_inspect`. `None` unless this broker's member leads it.
    pub(crate) fn raft_replicas(
        &self,
        shard: &ShardKey,
    ) -> Option<Vec<felix_wire::InspectedReplica>> {
        {
            let followers = self.raft(shard)?.followers()?;
            Some(
                followers
                    .into_iter()
                    .map(|follower| felix_wire::InspectedReplica {
                        node_id: follower.member.broker.to_string(),
                        role: if follower.voter {
                            "follower"
                        } else {
                            "learner"
                        }
                        .to_string(),
                        // Raft tracks entries, not stream offsets, so neither
                        // is reported here; the member's own view has its tail.
                        next_offset: None,
                        lag: None,
                        fence: None,
                        // A member that has not answered this leader yet
                        // is stalled, as on the hybrid.
                        state: if follower.live && follower.matched.is_some() {
                            "shipping"
                        } else {
                            "stalled"
                        }
                        .to_string(),
                        halted: None,
                    })
                    .collect(),
            )
        }
    }

    /// The consumer groups of `shard`, when a Raft member or a memory group
    /// runs it here.
    pub(crate) fn raft_groups(&self, shard: &ShardKey) -> Option<GroupsHere<'_>> {
        let raft = self.raft.get()?;
        let in_memory = raft.memory().serves(shard);
        (in_memory || raft.holds(shard)).then(|| GroupsHere {
            groups: raft.groups(),
            in_memory,
        })
    }
}

/// A shard's consumer groups on this broker, from [`StreamEngine::raft_groups`].
pub(crate) struct GroupsHere<'a> {
    pub(crate) groups: &'a Arc<super::raft::RaftGroups>,
    /// Kept by the shard's memory group: no log, and lost with the group.
    pub(crate) in_memory: bool,
}

impl StreamEngine {
    /// Confirm by a read-index round that this broker still leads `shard`'s
    /// Raft group in `term`, before a read of the shard's state takes its
    /// value. `None` when no Raft member runs it here.
    pub async fn confirm_raft_read(
        &self,
        shard: &ShardKey,
        term: u64,
    ) -> Option<Result<(), CommitError>> {
        {
            let raft = self.raft(shard)?;
            Some(raft.confirm_read(term).await)
        }
    }
}

/// Leave every durable shard on `broker` to its engine. Each one, with its
/// cache entries, counters and consumer groups, lives in a Raft group's log,
/// so neither the broker nor a store may open a log for one by itself: what
/// it wrote would be served by nothing, and its directory would keep the
/// group from claiming the shard. Call it before the first stream or cache
/// is registered.
pub(crate) fn leave_stores_to_engines(broker: &felix_broker::Broker) {
    broker.leave_durable_streams_to_engines();
    if let Some(cache) = broker.cache().as_log_cache() {
        cache.leave_to_engines();
    }
    if let Some(counters) = broker.counters() {
        counters.leave_to_engines();
    }
}

/// A publish to a Raft shard refused with nothing proposed.
#[derive(Debug, thiserror::Error)]
pub enum RaftRefusal {
    /// The term routing admitted the write at is not one this broker serves
    /// now: it was deposed, or leads a newer term it has not opened yet.
    #[error("this broker does not serve the shard's Raft term {term}; retry")]
    NotLeading { term: u64 },
    #[error(transparent)]
    Broker(#[from] felix_broker::BrokerError),
}

impl RaftRefusal {
    /// As the client is answered: a term that moved is the shard not ready
    /// here, which a client retries after resolving the route again.
    pub(crate) fn into_anyhow(self) -> anyhow::Error {
        match self {
            Self::NotLeading { .. } => {
                crate::serving::quic::client_error::ClientError::unavailable(
                    &super::routing::Reason::NotReady,
                    self.to_string(),
                )
                .into()
            }
            Self::Broker(err) => err.into(),
        }
    }
}

/// A batch proposed to a Raft shard, or an empty one, which proposes nothing.
pub struct RaftPublish(Option<felix_broker::ProposedPublish<CommitError>>);

/// A shard's Raft group as one lookup found it ([`StreamEngine::raft_shard`]).
/// Held past a close or a re-form of the shard, it refuses every publish
/// as finding no group would.
#[derive(Clone)]
pub(crate) struct RaftShard(felix_replication::raft::RaftShard);

impl RaftShard {
    /// The incarnation of the stream or cache this group belongs to.
    pub(crate) fn incarnation(&self) -> u64 {
        self.0.incarnation()
    }

    /// The term this broker serves the group in, as [`StreamEngine::raft_term`]
    /// answers it, but never another group's.
    pub(crate) fn open_term(&self) -> Option<u64> {
        self.0.open_term()
    }

    /// The group itself, for cache operations.
    pub(crate) fn group(&self) -> &felix_replication::raft::RaftShard {
        &self.0
    }
}

impl RaftPublish {
    /// Arm no deadline for the answer: the caller answers a publish still
    /// unsettled after `timeout` with [`Self::timed_out`] itself, as
    /// [`Self::complete`] otherwise would. Saves a timer per publish.
    pub fn without_deadline(self) -> Self {
        Self(self.0.map(felix_broker::ProposedPublish::without_deadline))
    }

    /// What [`Self::complete`] answers a publish not committed within the
    /// `timeout` it was proposed with.
    pub fn timed_out(timeout: Duration) -> CommitError {
        CommitError::TimedOut {
            what: "batch",
            timeout,
        }
    }

    /// Wait for the acknowledgement. Returns the first record's offset.
    pub async fn complete(self) -> Result<Option<u64>, CommitError> {
        Ok(self.complete_offsets().await?.map(|(first, _)| first))
    }

    /// [`Self::complete`], returning the first and the last record's offsets.
    pub async fn complete_offsets(self) -> Result<Option<(u64, u64)>, CommitError> {
        match self.0 {
            Some(proposed) => Ok(proposed.complete().await?.offsets),
            None => Ok(None),
        }
    }

    /// [`Self::complete`], handing the answer to `answered` and then
    /// finishing the batch's delivery on this task rather than one spawned
    /// for it.
    pub async fn complete_then(self, answered: impl FnOnce(Result<Option<u64>, CommitError>)) {
        match self.0 {
            Some(proposed) => {
                proposed
                    .complete_then(|outcome| {
                        answered(outcome.map(|o| o.offsets.map(|(first, _)| first)));
                    })
                    .await;
            }
            None => answered(Ok(None)),
        }
    }
}

/// A head trim on its way to an answer from a Raft shard.
pub struct RaftTrim(felix_broker::ProposedTrim<CommitError>);

impl RaftTrim {
    /// Wait for the trim's commit and its floor in the replay ring.
    pub async fn complete(
        self,
    ) -> Result<felix_broker::TrimOutcome, felix_broker::TrimFailed<CommitError>> {
        self.0.complete().await
    }
}

/// An idempotent batch on its way to an answer from a Raft shard.
pub struct RaftIdempotentPublish(felix_replication::raft::IdempotentPublish);

impl RaftIdempotentPublish {
    /// Wait for the commit of the batch, or of the one the log already
    /// held under its sequence. Returns the first and the last record's
    /// offsets. A batch a leader change cut can have other records between
    /// them.
    pub async fn complete(self) -> Result<Option<(u64, u64)>, CommitError> {
        Ok(self.complete_outcome().await?.outcome.offsets)
    }

    /// [`Self::complete`], saying whether the log already held the batch.
    pub async fn complete_outcome(self) -> Result<felix_broker::IdempotentOutcome, CommitError> {
        self.0.complete().await
    }

    /// [`Self::complete`], handing the answer to `answered` and then
    /// finishing the batch's delivery on this task rather than one spawned
    /// for it.
    pub async fn complete_then(
        self,
        answered: impl FnOnce(Result<Option<(u64, u64)>, CommitError>),
    ) {
        self.0
            .complete_then(|outcome| answered(outcome.map(|outcome| outcome.outcome.offsets)))
            .await;
    }
}

impl StreamEngine {
    /// Whether a Raft group runs `shard` on this broker.
    pub fn on_raft(&self, shard: &ShardKey) -> bool {
        self.raft.get().is_some_and(|raft| raft.holds(shard))
    }

    /// Where a request for `key` goes on a broker with no ingress router,
    /// which is a standalone one: the Raft group's answer when a group runs
    /// the shard here, `None` for a shard that is simply local.
    pub(crate) fn standalone_dispatch(&self, key: &ShardKey) -> Option<super::routing::Dispatch> {
        if self.serving().is_some() {
            return None;
        }
        {
            use super::routing::EngineShards;
            // A single voter forwards nowhere, so no broker has an address.
            self.raft.get()?.dispatch(key, &|_| None)
        }
    }

    /// Whether a memory group serves `shard` on this broker.
    pub(crate) fn serves_in_memory(&self, shard: &ShardKey) -> bool {
        self.raft
            .get()
            .is_some_and(|raft| raft.memory().serves(shard))
    }

    /// The incarnation `shard`'s memory group here serves, if one does.
    pub(crate) fn memory_incarnation(&self, shard: &ShardKey) -> Option<u64> {
        self.raft.get()?.memory().incarnation(shard)
    }

    /// The runtime holding `shard`'s memory group, when one serves it here.
    pub(crate) fn memory_runtime(
        &self,
        shard: &ShardKey,
    ) -> Option<&felix_replication::raft::GroupRuntime> {
        let raft = self.raft.get()?;
        raft.memory().serves(shard).then(|| raft.runtime())
    }

    /// [`Self::standalone_dispatch`] for a write: an in-memory stream
    /// registered since the feed's last pass has its memory group opened
    /// here, so its first write is served rather than refused. Every
    /// front-end's standalone write goes through this.
    pub(crate) async fn standalone_dispatch_write(
        &self,
        key: &ShardKey,
    ) -> Option<super::routing::Dispatch> {
        if self.serving().is_some() {
            return None;
        }
        if let Some(dispatch) = self.standalone_dispatch(key) {
            return Some(dispatch);
        }
        let generation = self.raft.get()?.serve_alone_in_memory(key).await?;
        Some(super::routing::Dispatch::Local { generation })
    }

    /// Pass a write to an in-memory shard through the shard's memory group,
    /// routed at `generation`. The group refuses it unless it serves the
    /// shard at that generation and the broker's lease holds.
    ///
    /// The returned turn holds the group's write order: keep it until the
    /// write's fanout is done, so subscribers see writes in log order, and
    /// pass the answer through [`MemoryTurn::answer`].
    ///
    /// A write with no memory group here is refused, so nothing is acked
    /// outside a group's order and lease check.
    pub(crate) async fn write_in_memory(
        &self,
        shard: Option<&ShardKey>,
        generation: u64,
        payloads: &[bytes::Bytes],
        headers: Option<&[Option<bytes::Bytes>]>,
    ) -> Result<MemoryTurn, CommitError> {
        let Some(raft) = self.raft.get() else {
            return Err(CommitError::NotAppended {
                what: "write",
                detail: "this broker runs no memory groups",
            });
        };
        let Some(shard) = shard else {
            return Err(CommitError::NotAppended {
                what: "write",
                detail: "the write names no shard",
            });
        };
        // Nothing reads these records back, so they carry no time. Built
        // lazily: the group's log keeps only its newest few, and a record it
        // does not keep is never built.
        let records = (0..payloads.len()).map(|at| felix_replication::raft::Record {
            timestamp_micros: 0,
            payload: payloads[at].clone(),
            headers: headers
                .and_then(|headers| headers.get(at))
                .cloned()
                .flatten(),
        });
        if raft.memory().serves(shard) {
            let write = raft
                .runtime()
                .write_memory_in_order(shard, generation, records)
                .await?;
            return Ok(MemoryTurn { write });
        }
        // Not served here: never opened, or its group is closing, and a
        // write that slipped in would bypass the order and the close's
        // wait. Nothing is appended.
        Err(CommitError::NotAppended {
            what: "write",
            detail: "no memory group serves the shard here",
        })
    }

    /// Whether this broker runs stream shards on Raft groups. Another
    /// broker's shard it forwards to may be on one too.
    pub fn runs_raft(&self) -> bool {
        self.raft.get().is_some()
    }

    /// Refuse `what` on a shard a Raft group runs here. Its log takes plain
    /// publishes only, and the hybrid's fence never opens for it.
    pub fn refuse_on_raft(
        &self,
        shard: &ShardKey,
        what: &'static str,
    ) -> Result<(), felix_broker::BrokerError> {
        if self.on_raft(shard) {
            return Err(felix_broker::BrokerError::NotOnEngineStream { what });
        }
        Ok(())
    }

    /// `shard`'s Raft group on this broker, looked up once.
    /// [`Self::publish_to_raft`] given it looks the shard up no more. `None`
    /// when no Raft member runs it here.
    pub(crate) fn raft_shard(&self, shard: &ShardKey) -> Option<RaftShard> {
        self.raft(shard).map(RaftShard)
    }

    /// Propose a plain publish to `shard`'s Raft group, at the `term`
    /// routing answered. `None` when no Raft member runs it here.
    ///
    /// Call it in the shard's publish order: the batch takes its offsets
    /// and its place in the delivery order here. [`RaftPublish::complete`]
    /// answers a `Quorum` stream's publisher at the commit when the stream
    /// fsyncs on commit, and otherwise once a majority of the voters has
    /// written the batch, if that is first. A `Leader` stream's publisher is answered once the
    /// batch is on this leader's log, while the group's leader lease holds,
    /// and at the commit while it does not. Subscribers get the batch at
    /// its commit either way. No write waits on this broker's lease.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_on_raft(
        &self,
        broker: &felix_broker::Broker,
        handle: &felix_broker::StreamHandle,
        shard: &ShardKey,
        term: u64,
        payloads: Vec<bytes::Bytes>,
        attribution: felix_broker::Attribution,
        timeout: Duration,
    ) -> Option<Result<RaftPublish, RaftRefusal>> {
        let raft = self.raft_shard(shard)?;
        Some(self.publish_to_raft(&raft, broker, handle, term, payloads, attribution, timeout))
    }

    /// [`Self::publish_on_raft`] to the group [`Self::raft_shard`] found.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_to_raft(
        &self,
        raft: &RaftShard,
        broker: &felix_broker::Broker,
        handle: &felix_broker::StreamHandle,
        term: u64,
        payloads: Vec<bytes::Bytes>,
        attribution: felix_broker::Attribution,
        timeout: Duration,
    ) -> Result<RaftPublish, RaftRefusal> {
        {
            use felix_replication::raft::{AckAt, AnswerAt};
            // A term is served only once its stream is at the committed
            // tail, and only the term the write was routed at. The group
            // can move on between this check and the proposal, so the term
            // goes with the batch and one written at another is given up.
            if raft.0.open_term() != Some(term) {
                return Err(RaftRefusal::NotLeading { term });
            }
            if payloads.is_empty() {
                return Ok(RaftPublish(None));
            }
            let ack = broker.durable_storage().map_or(AckAt::Flushed, |storage| {
                AckAt::for_fsync(&storage.config().fsync_mode)
            });
            // A `Quorum` stream not fsynced on commit is answered once a
            // majority has written the batch, the hybrid's periodic promise.
            // A copy that lost its unsynced tail to a failed flush (#2469) or
            // a power cut (#2423) restarts under a new copy id and does not
            // vote with its cut log, so the batch is lost only if a majority
            // of copies each lose their unsynced tail that way.
            let answer = match (handle.consistency(), ack) {
                (felix_broker::ConsistencyLevel::Leader, _) => AnswerAt::Lease,
                (felix_broker::ConsistencyLevel::Quorum, AckAt::Written) => AnswerAt::Majority,
                (felix_broker::ConsistencyLevel::Quorum, AckAt::Flushed) => AnswerAt::Commit,
            };
            let proposed = raft.0.publish_with(
                broker,
                handle,
                Some(term),
                payloads,
                attribution,
                ack,
                answer,
                timeout,
            );
            proposed
                .map(|proposed| RaftPublish(Some(proposed)))
                .map_err(RaftRefusal::Broker)
        }
    }
}

impl StreamEngine {
    /// Propose a conditional publish to `shard`'s Raft group, at the `term`
    /// routing answered: one record, written only at offset `expected`.
    /// `None` when no Raft member runs it here.
    ///
    /// The leader appends it only if its log ends right before `expected`.
    /// A refused publish appends nothing, takes no offset, and is answered
    /// [`CommitError::OffsetMismatch`] with the shard's next offset. Either
    /// answer waits for a commit, whatever the stream's level. A blank at
    /// the append is only a backstop behind that check.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_at_on_raft(
        &self,
        broker: &felix_broker::Broker,
        handle: &felix_broker::StreamHandle,
        shard: &ShardKey,
        term: u64,
        payloads: Vec<bytes::Bytes>,
        attribution: felix_broker::Attribution,
        expected: u64,
        timeout: Duration,
    ) -> Option<Result<RaftPublish, RaftRefusal>> {
        {
            use felix_replication::raft::AckAt;
            let raft = self.raft_shard(shard)?.0;
            // As for a plain publish: only the term the write was routed at.
            if raft.open_term() != Some(term) {
                return Some(Err(RaftRefusal::NotLeading { term }));
            }
            let ack = broker.durable_storage().map_or(AckAt::Flushed, |storage| {
                AckAt::for_fsync(&storage.config().fsync_mode)
            });
            let proposed = raft.publish_at(
                broker,
                handle,
                Some(term),
                payloads,
                attribution,
                expected,
                ack,
                timeout,
            );
            Some(
                proposed
                    .map(|proposed| RaftPublish(Some(proposed)))
                    .map_err(RaftRefusal::Broker),
            )
        }
    }
}

impl StreamEngine {
    /// Propose an atomic commit to `shard`'s Raft group, at the `term`
    /// routing answered: `event` and `ops` as one entry, only at offset
    /// `expected` when there is one. `None` when no Raft member runs it here.
    ///
    /// A refused commit appends nothing and takes no offset, as a
    /// conditional publish does. Either answer waits for a commit.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_on_raft(
        &self,
        broker: &felix_broker::Broker,
        handle: &felix_broker::StreamHandle,
        shard: &ShardKey,
        term: u64,
        event: bytes::Bytes,
        ops: Vec<felix_broker::StateOp>,
        publisher: Option<bytes::Bytes>,
        expected: Option<u64>,
        timeout: Duration,
    ) -> Option<Result<RaftPublish, RaftRefusal>> {
        {
            use felix_replication::raft::AckAt;
            let raft = self.raft_shard(shard)?.0;
            if raft.open_term() != Some(term) {
                return Some(Err(RaftRefusal::NotLeading { term }));
            }
            let ack = broker.durable_storage().map_or(AckAt::Flushed, |storage| {
                AckAt::for_fsync(&storage.config().fsync_mode)
            });
            let proposed = raft.commit_at(
                broker,
                handle,
                Some(term),
                event,
                ops,
                publisher,
                expected,
                ack,
                timeout,
            );
            Some(
                proposed
                    .map(|proposed| RaftPublish(Some(proposed)))
                    .map_err(RaftRefusal::Broker),
            )
        }
    }
}

impl StreamEngine {
    /// Propose a head trim to `shard`'s Raft group, at the `term` routing
    /// answered: hide the shard below `before`, only if its next offset is
    /// `expected`. `None` when no Raft member runs it here.
    ///
    /// Checked and answered as on the hybrid: a refused trim appends nothing
    /// and takes no offset, as a conditional publish does. The answer waits
    /// for a commit, and a kept trim also for its floor to reach this
    /// broker's replay ring.
    #[allow(clippy::too_many_arguments)]
    pub async fn trim_at_on_raft(
        &self,
        broker: &felix_broker::Broker,
        handle: &felix_broker::StreamHandle,
        shard: &ShardKey,
        term: u64,
        before: u64,
        expected: u64,
        headers: bytes::Bytes,
        timeout: Duration,
    ) -> Option<Result<RaftTrim, RaftRefusal>> {
        {
            use felix_replication::raft::AckAt;
            let raft = self.raft_shard(shard)?.0;
            if raft.open_term() != Some(term) {
                return Some(Err(RaftRefusal::NotLeading { term }));
            }
            let ack = broker.durable_storage().map_or(AckAt::Flushed, |storage| {
                AckAt::for_fsync(&storage.config().fsync_mode)
            });
            let proposed = raft
                .trim_at(
                    broker,
                    handle,
                    Some(term),
                    before,
                    expected,
                    headers,
                    ack,
                    timeout,
                )
                .await;
            Some(proposed.map(RaftTrim).map_err(RaftRefusal::Broker))
        }
    }
}

impl StreamEngine {
    /// Propose an idempotent producer's batch to `shard`'s Raft group, at
    /// the `term` routing answered. `None` when no Raft member runs it here.
    ///
    /// The sequence is checked against this broker's log, which holds what
    /// every earlier leader committed, and a batch it already holds is
    /// answered with where it landed. `turn` is the producer's
    /// (`Broker::producer_turn`), first polled in the shard's publish order.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_idempotent_on_raft(
        &self,
        broker: &felix_broker::Broker,
        handle: &felix_broker::StreamHandle,
        shard: &ShardKey,
        term: u64,
        turn: felix_broker::ProducerTurn,
        sequence: u64,
        reuse: felix_broker::SequenceReuse,
        payloads: Vec<bytes::Bytes>,
        attribution: felix_broker::Attribution,
        timeout: Duration,
    ) -> Option<Result<RaftIdempotentPublish, RaftRefusal>> {
        let raft = self.raft_shard(shard)?;
        Some(self.publish_idempotent_to_raft(
            &raft,
            broker,
            handle,
            term,
            turn,
            sequence,
            reuse,
            payloads,
            attribution,
            timeout,
        ))
    }

    /// [`Self::publish_idempotent_on_raft`] to the group
    /// [`Self::raft_shard`] found.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_idempotent_to_raft(
        &self,
        raft: &RaftShard,
        broker: &felix_broker::Broker,
        handle: &felix_broker::StreamHandle,
        term: u64,
        turn: felix_broker::ProducerTurn,
        sequence: u64,
        reuse: felix_broker::SequenceReuse,
        payloads: Vec<bytes::Bytes>,
        attribution: felix_broker::Attribution,
        timeout: Duration,
    ) -> Result<RaftIdempotentPublish, RaftRefusal> {
        // As for a plain publish: only the term the write was routed at.
        if raft.open_term() != Some(term) {
            return Err(RaftRefusal::NotLeading { term });
        }
        let proposed = raft.0.publish_idempotent(
            broker,
            handle,
            term,
            turn,
            sequence,
            payloads,
            attribution,
            reuse,
            timeout,
        );
        proposed
            .map(RaftIdempotentPublish)
            .map_err(RaftRefusal::Broker)
    }
}

impl StreamEngine {
    /// [`Self::publish_idempotent_on_raft`] for a producer that numbers
    /// records, not batches (Kafka, and MQTT on Raft): `payloads` are
    /// records `first_sequence..`, each its own one-record batch, proposed
    /// together under one turn. `reuse` says how a held record whose payload
    /// differs is answered. `None` when no Raft member runs it here.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_records_idempotent_on_raft(
        &self,
        broker: &felix_broker::Broker,
        handle: &felix_broker::StreamHandle,
        shard: &ShardKey,
        term: u64,
        turn: felix_broker::ProducerTurn,
        first_sequence: u64,
        payloads: Vec<bytes::Bytes>,
        attribution: felix_broker::Attribution,
        reuse: felix_broker::SequenceReuse,
        timeout: Duration,
    ) -> Option<Result<RaftIdempotentPublish, RaftRefusal>> {
        let raft = self.raft_shard(shard)?;
        Some(self.publish_records_idempotent_to_raft(
            &raft,
            broker,
            handle,
            term,
            turn,
            first_sequence,
            payloads,
            attribution,
            reuse,
            timeout,
        ))
    }

    /// [`Self::publish_records_idempotent_on_raft`] to the group
    /// [`Self::raft_shard`] found.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_records_idempotent_to_raft(
        &self,
        raft: &RaftShard,
        broker: &felix_broker::Broker,
        handle: &felix_broker::StreamHandle,
        term: u64,
        turn: felix_broker::ProducerTurn,
        first_sequence: u64,
        payloads: Vec<bytes::Bytes>,
        attribution: felix_broker::Attribution,
        reuse: felix_broker::SequenceReuse,
        timeout: Duration,
    ) -> Result<RaftIdempotentPublish, RaftRefusal> {
        if raft.open_term() != Some(term) {
            return Err(RaftRefusal::NotLeading { term });
        }
        let proposed = raft.0.publish_records_idempotent(
            broker,
            handle,
            term,
            turn,
            first_sequence,
            payloads,
            attribution,
            reuse,
            timeout,
        );
        proposed
            .map(RaftIdempotentPublish)
            .map_err(RaftRefusal::Broker)
    }
}

impl Default for StreamEngine {
    /// For tests only: a standalone broker's engine, with no router, so a
    /// `Quorum` wait has nothing to wait on and returns at once.
    fn default() -> Self {
        Self::new(None)
    }
}

impl StreamEngine {
    /// How far the broker core's readers of stream `shard` (subscribe fanout,
    /// cursor replay) may see. A Raft shard's is its commit index. Any other
    /// shard's is refused once this broker stops serving it, and, for one
    /// placed with followers, once its lease lapses.
    pub fn committed_bound(&self, shard: &ShardKey) -> felix_broker::ReadBound {
        // Asked once per publish, before the broker releases the batch: one
        // lookup, not one to pick the engine and one to read it.
        if let Some(raft) = self.raft_shard(shard) {
            return felix_broker::ReadBound::Committed(raft.0.read_bound());
        }
        self.local.committed_bound(shard)
    }
}

impl StreamEngine {
    /// Whether the batch in `outcome`, written to a shard no Raft member
    /// runs here, may be acknowledged. It never waits: such a shard has no
    /// follower to wait on. Ok for a stream that does not acknowledge by
    /// its replicas, or when `shard` is `None`. An error means this broker
    /// cannot say the batch is committed, not that it is lost. A Raft
    /// shard's publish waits through its `RaftShard` instead.
    pub fn check_acknowledgeable(
        &self,
        handle: &felix_broker::StreamHandle,
        shard: Option<&ShardKey>,
        outcome: &felix_broker::PublishOutcome,
    ) -> anyhow::Result<()> {
        // An in-memory publish takes no offset, so there is nothing to
        // commit: it was acknowledged when it was enqueued.
        if outcome.offsets.is_none() {
            return Ok(());
        }
        Ok(self
            .local
            .check_acknowledgeable(handle.consistency(), shard, outcome.offsets)?)
    }

    /// The end of what a reader of durable shard `shard` may see, or `None`
    /// when its reads are not bounded by replication. On a broker that runs
    /// Raft a shard with no group here is not readable at any level.
    pub fn read_bound(
        &self,
        consistency: Option<felix_broker::ConsistencyLevel>,
        shard: &ShardKey,
    ) -> Result<Option<u64>, Unreadable> {
        // One bound for every level: nothing above the commit index is read.
        if let Some(raft) = self.raft_shard(shard) {
            return Ok(Some(raft.0.read_bound()));
        }
        // The group is closed or not open yet, and only it knows what is
        // committed: the log may hold entries a later leader cuts.
        if self.runs_raft() {
            return Err(Unreadable::NotServed);
        }
        self.local.read_bound(consistency, shard)
    }

    /// `end`, a bound of `shard`, less the offsets just below it that hold
    /// no record. See `felix_broker::ReadBounds::records_end`.
    pub fn records_end(&self, shard: &ShardKey, end: u64) -> u64 {
        if let Some(raft) = self.raft(shard) {
            return raft.records_end(end);
        }
        end
    }
}

/// [`StreamEngine::committed_bound`] as the broker core asks for it
/// (`felix_broker::ReadBounds`).
pub struct CommittedReads {
    engine: Arc<StreamEngine>,
}

impl CommittedReads {
    pub fn new(engine: Arc<StreamEngine>) -> Self {
        Self { engine }
    }
}

impl std::fmt::Debug for CommittedReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommittedReads").finish_non_exhaustive()
    }
}

impl felix_broker::ReadBounds for CommittedReads {
    fn stream_bound(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> felix_broker::ReadBound {
        self.engine
            .committed_bound(&stream_key(tenant_id, namespace, stream, shard))
    }

    fn records_end(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        end: u64,
    ) -> u64 {
        self.engine
            .records_end(&stream_key(tenant_id, namespace, stream, shard), end)
    }
}

fn stream_key(tenant_id: &str, namespace: &str, stream: &str, shard: u32) -> ShardKey {
    ShardKey {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: stream.to_string(),
        shard,
        kind: felix_replication::ShardKind::Stream,
    }
}

/// A write to an in-memory shard that its memory group has taken, from
/// [`StreamEngine::write_in_memory`].
#[must_use = "held until the write's fanout is done"]
pub(crate) struct MemoryTurn {
    /// The group's write order, and the check its answer must pass.
    write: felix_replication::raft::MemoryWrite,
}

impl MemoryTurn {
    /// `result`, refused if the memory group can no longer stand behind the
    /// answer (the broker's lease lapsed or the group moved on).
    pub(crate) fn answer<T, E: From<CommitError>>(&self, result: Result<T, E>) -> Result<T, E> {
        result.and_then(|value| self.write.answer().map(|()| value).map_err(E::from))
    }

    /// The memory group's answer check alone, for a path that answers
    /// without a result to pass through [`Self::answer`].
    pub(crate) fn answer_lease(&self) -> Result<(), CommitError> {
        self.write.answer()
    }
}
