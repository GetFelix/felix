//! Getting a Raft shard's records to its subscribers: committed records
//! only, from the publisher's own batch on the leader and from the log on
//! a follower. See `docs/per-shard-raft.md`, "Delivering committed records".
//!
//! Nothing is decoded from the log for fanout. The state machine applies an
//! entry by moving the commit table, and the broker's commit hold releases
//! the batch the publisher handed in once the engine says it committed.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use felix_broker::{
    Attribution, Broker, BrokerError, CommitRecord, IdempotentOutcome, IdempotentProposal,
    LogDelivery, ProducerTurn, ProposalCommitted, ProposalFailed, ProposedPublish, ProposedTrim,
    PublishOutcome, ReadBound, SequenceReuse, StateOp, StreamHandle,
};
use futures::future::BoxFuture;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::commit::SkipClaim;
use super::engine::{
    RaftEngine, admit_local_ack_on, await_commit_on, await_quorum_on, claim_skips_on, propose_to,
};
use super::group::Group;
use super::propose::{AckAt, AnswerAt, Batch, Heard, Record, Sequenced, Unacknowledged};
use crate::engine::{CommitError, Written};
use crate::{ShardKey, ShardKind};

/// How soon a follower's delivery from the log that had to wait looks again.
const LOG_RECHECK: Duration = Duration::from_millis(100);

/// The longest a failing delivery from the log waits before trying again.
const LOG_RETRY_MAX: Duration = Duration::from_secs(5);

/// Failed deliveries from the log in a row after which the stream's
/// subscribers are ended, so their clients resubscribe where the log reads.
const LOG_FAILURES_TO_END: u32 = 5;

/// `payloads` as records stamped `timestamp_micros`, each with its headers
/// block when `headers` has one per record.
fn with_headers(
    payloads: Vec<Bytes>,
    headers: Option<Vec<Option<Bytes>>>,
    timestamp_micros: u64,
) -> Vec<Record> {
    let mut headers = headers.unwrap_or_default().into_iter();
    payloads
        .into_iter()
        .map(|payload| Record {
            timestamp_micros,
            payload,
            headers: headers.next().flatten(),
        })
        .collect()
}

/// A stream batch on its way to its commit, as the broker waits on it.
type Settling = BoxFuture<'static, Result<ProposalCommitted, ProposalFailed<CommitError>>>;

const OTHER_TERM: &str = "the batch was written at a later term than it was admitted at";

/// A Raft shard's group on this broker, looked up once
/// ([`RaftEngine::shard`]) so a publish to it does no further lookup.
/// Cheap to clone. Held past a close or a re-form of the shard, it refuses
/// every publish as a broker holding no member would.
#[derive(Clone)]
pub struct RaftShard {
    engine: RaftEngine,
    group: Arc<Group>,
}

impl RaftShard {
    /// [`RaftEngine::read_bound`] of this shard.
    pub fn read_bound(&self) -> u64 {
        self.group.read_bound()
    }

    /// [`RaftEngine::publish_with`] to this shard.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_with(
        &self,
        broker: &Broker,
        stream: &StreamHandle,
        term: Option<u64>,
        payloads: Vec<Bytes>,
        attribution: Attribution,
        ack: AckAt,
        answer: AnswerAt,
        timeout: Duration,
    ) -> Result<ProposedPublish<CommitError>, BrokerError> {
        self.engine.publish_on(
            Some(Arc::clone(&self.group)),
            broker,
            stream,
            term,
            payloads,
            attribution,
            ack,
            answer,
            timeout,
        )
    }
}

impl RaftEngine {
    /// Publish `payloads` to `shard` through `broker`'s stream handle
    /// `stream`. The batch is proposed in the stream's delivery order and
    /// reaches its subscribers once it is committed under the term that
    /// wrote it, after every batch proposed before it.
    ///
    /// [`ProposedPublish::complete`] returns at that point, with the
    /// engine's error, or with [`CommitError::TimedOut`] after `timeout`.
    /// With [`AnswerAt::Lease`] it returns earlier, once the batch is on
    /// this leader's log, if the leader lease holds then and the stream had
    /// fewer than [`felix_broker::ANSWERED_AHEAD`] batches waiting for a
    /// commit, none of them for a quarter of `timeout`. Delivery does not
    /// move: such a batch is acknowledged before its commit is known, and
    /// is lost if this broker stops leading before it commits. If the
    /// lease does not hold, it is answered as [`AnswerAt::Majority`] is
    /// under [`AckAt::Written`], and at the commit under [`AckAt::Flushed`].
    /// [`AnswerAt::Majority`] returns early the same way, under the same
    /// limits, once a majority of the voters has written the batch.
    /// A timeout leaves the batch in its place: it is still delivered if it
    /// commits, and the batches behind it wait for it. Only a lost
    /// leadership or a stopped group gives the place up. Such a batch may
    /// still have committed; live subscribers then see its offsets as a
    /// drop, and a reader resuming below it is served from the log.
    ///
    /// [`BrokerError::ProposalsStalled`], with nothing proposed, while the
    /// oldest batch still waiting for its commit has waited past `timeout`.
    ///
    /// `term` is the term the caller was admitted at, and the batch is
    /// written only while this broker leads it. A broker deposed and
    /// elected again after the caller looked writes nothing: the stream
    /// may not be at the new term's committed tail yet. `None` takes any
    /// term.
    #[allow(clippy::too_many_arguments)]
    pub fn publish(
        &self,
        broker: &Broker,
        stream: &StreamHandle,
        shard: &ShardKey,
        term: Option<u64>,
        payloads: Vec<Bytes>,
        ack: AckAt,
        answer: AnswerAt,
        timeout: Duration,
    ) -> Result<ProposedPublish<CommitError>, BrokerError> {
        self.publish_with(
            broker,
            stream,
            shard,
            term,
            payloads,
            Attribution::default(),
            ack,
            answer,
            timeout,
        )
    }

    /// [`Self::publish`] with the batch's publisher and its records'
    /// headers, stored in each entry as the hybrid stores them in each
    /// record, and so read back by every member, after a restart and by
    /// history reads. What is stored is what
    /// [`Broker::admit_attribution`] lets through: headers it refuses
    /// refuse the publish with nothing proposed.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_with(
        &self,
        broker: &Broker,
        stream: &StreamHandle,
        shard: &ShardKey,
        term: Option<u64>,
        payloads: Vec<Bytes>,
        attribution: Attribution,
        ack: AckAt,
        answer: AnswerAt,
        timeout: Duration,
    ) -> Result<ProposedPublish<CommitError>, BrokerError> {
        self.publish_on(
            self.looked_up(shard),
            broker,
            stream,
            term,
            payloads,
            attribution,
            ack,
            answer,
            timeout,
        )
    }

    /// `shard`'s group on this broker, looked up once for the publishes
    /// [`RaftShard::publish_with`] makes. `None` when it holds no member.
    pub fn shard(&self, shard: &ShardKey) -> Option<RaftShard> {
        Some(RaftShard {
            engine: self.clone(),
            group: self.looked_up(shard)?,
        })
    }

    /// [`Self::publish_with`] on `group`, the shard's group as one lookup
    /// found it. Every later step uses it, and refuses as a missing group
    /// does once the registry no longer holds it open.
    #[allow(clippy::too_many_arguments)]
    fn publish_on(
        &self,
        group: Option<Arc<Group>>,
        broker: &Broker,
        stream: &StreamHandle,
        term: Option<u64>,
        payloads: Vec<Bytes>,
        attribution: Attribution,
        ack: AckAt,
        answer: AnswerAt,
        timeout: Duration,
    ) -> Result<ProposedPublish<CommitError>, BrokerError> {
        let attribution = broker.admit_attribution(&payloads, attribution)?;
        let records = payloads.clone();
        let (on_lease, answered) = oneshot::channel();
        let (on_lease, on_majority) = match answer {
            AnswerAt::Commit => (None, None),
            AnswerAt::Lease => (Some((ack, on_lease)), None),
            AnswerAt::Majority => (None, Some((ack, on_lease))),
        };
        // A leader cut off from its majority is not deposed, and every batch
        // it is handed waits, payload in hand, until the partition heals.
        // Refusing once the oldest has waited out its timeout bounds them.
        let proposed = broker.propose_publish_with(
            stream,
            payloads,
            attribution.clone(),
            timeout,
            self.proposer(
                group,
                term,
                records,
                attribution,
                None,
                None,
                false,
                ack,
                on_lease,
                on_majority,
                timeout,
                None,
            ),
        )?;
        // The early answers share `answer_at`'s pacing: a publisher answered
        // before the commit comes back for more, and is slowed to the
        // commit's pace once too many batches, or too old a one, wait for it.
        let proposed = match answer {
            AnswerAt::Lease | AnswerAt::Majority => proposed.answer_at(answered),
            AnswerAt::Commit => proposed,
        };
        Ok(
            proposed.answer_within(timeout, move || CommitError::TimedOut {
                what: "batch",
                timeout,
            }),
        )
    }

    /// [`Self::publish`] for a conditional publish, written only if it lands
    /// at offset `expected`. No record is refused with nothing proposed, and
    /// so are several until the broker allows conditional batches
    /// (`Broker::allow_raft_conditional_batches_when`); each record of a batch
    /// is then a piece kept only at `expected` plus its place.
    ///
    /// The batch is sent as a call of its own, appended only if the leader's
    /// last log id is the entry right before `expected` in the term it is
    /// sent at. openraft checks that as it appends, so an entry openraft or
    /// another writer puts ahead of the record cannot move it off its
    /// offset. A refused publish appends nothing and takes no offset. It is
    /// answered with [`CommitError::OffsetMismatch`], carrying the shard's
    /// next offset, once the entry the leader's log ended at commits, or
    /// [`CommitError::NotAppended`] if this broker stops leading first or
    /// the deadline passes. Behind that, the leader's log still stores a
    /// blank in place of a record written off `expected`, which the
    /// precondition makes unreachable. The record carries `attribution` as
    /// [`Self::publish_with`] stores it.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_at(
        &self,
        broker: &Broker,
        stream: &StreamHandle,
        shard: &ShardKey,
        term: Option<u64>,
        payloads: Vec<Bytes>,
        attribution: Attribution,
        expected: u64,
        ack: AckAt,
        timeout: Duration,
    ) -> Result<ProposedPublish<CommitError>, BrokerError> {
        let refused = Arc::new(AtomicBool::new(false));
        let attribution = broker.admit_attribution(&payloads, attribution)?;
        let records = payloads.clone();
        let proposed = broker.propose_publish_at(
            stream,
            payloads,
            attribution.clone(),
            expected,
            timeout,
            |tail| CommitError::OffsetMismatch { tail },
            self.proposer(
                self.looked_up(shard),
                term,
                records,
                attribution,
                Some(expected),
                None,
                false,
                ack,
                None,
                None,
                timeout,
                Some(refused.clone()),
            ),
        )?;
        Ok(proposed.answer_within(timeout, move || timed_out(&refused, "batch", timeout)))
    }

    /// Commit `event` and `ops` as one entry: an atomic commit, with the
    /// hybrid's guarantee that every reader sees all of it or none of it.
    ///
    /// The entry's record is the commit record, stored with the commit mark
    /// on every member, so a member's state view is rebuilt from its own
    /// log after a restart or a catch-up, and a follower's delivery applies
    /// the state updates with the event. With `expected`, it is decided as
    /// [`Self::publish_at`] decides: off its offset nothing is appended and
    /// the answer is [`CommitError::OffsetMismatch`]. The answer waits for
    /// the commit.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_at(
        &self,
        broker: &Broker,
        stream: &StreamHandle,
        shard: &ShardKey,
        term: Option<u64>,
        event: Bytes,
        ops: Vec<StateOp>,
        publisher: Option<Bytes>,
        expected: Option<u64>,
        ack: AckAt,
        timeout: Duration,
    ) -> Result<ProposedPublish<CommitError>, BrokerError> {
        let refused = Arc::new(AtomicBool::new(false));
        let attribution = broker.admit_attribution(
            std::slice::from_ref(&event),
            Attribution {
                publisher,
                headers: None,
            },
        )?;
        let record = CommitRecord { event, ops };
        let stored = record.encode();
        let proposed = broker.propose_commit(
            stream,
            record.event,
            record.ops.into(),
            attribution.clone(),
            expected,
            timeout,
            |tail| CommitError::OffsetMismatch { tail },
            self.proposer(
                self.looked_up(shard),
                term,
                vec![stored],
                attribution,
                expected,
                None,
                true,
                ack,
                None,
                None,
                timeout,
                Some(refused.clone()),
            ),
        )?;
        Ok(proposed.answer_within(timeout, move || timed_out(&refused, "commit", timeout)))
    }

    /// Hide the shard's records below `before`, only if its next offset is
    /// `expected`: a head trim, with the hybrid's checks and answers
    /// ([`Broker::propose_trim_at`]).
    ///
    /// The trim is one entry, its record the headers, conditional on the
    /// shard's next offset as [`Self::publish_at`] is: off `expected`
    /// nothing is appended, and the answer is
    /// [`CommitError::OffsetMismatch`] with the shard's next offset. Committed,
    /// the entry sets the floor on every member's log, which deletes
    /// nothing below it until openraft purges the log. Answered once the
    /// floor is in this broker's replay ring.
    #[allow(clippy::too_many_arguments)]
    pub async fn trim_at(
        &self,
        broker: &Broker,
        stream: &StreamHandle,
        shard: &ShardKey,
        term: Option<u64>,
        before: u64,
        expected: u64,
        headers: Bytes,
        ack: AckAt,
        timeout: Duration,
    ) -> Result<ProposedTrim<CommitError>, BrokerError> {
        let refused = Arc::new(AtomicBool::new(false));
        let proposed = broker
            .propose_trim_at(
                stream,
                before,
                expected,
                headers.clone(),
                timeout,
                |tail| CommitError::OffsetMismatch { tail },
                self.proposer(
                    self.looked_up(shard),
                    term,
                    vec![headers],
                    Attribution::default(),
                    Some(expected),
                    Some(before),
                    false,
                    ack,
                    None,
                    None,
                    timeout,
                    Some(refused.clone()),
                ),
            )
            .await?;
        Ok(proposed.answer_within(timeout, move || timed_out(&refused, "trim", timeout)))
    }

    /// Hide the shard's records below `before` wherever the trim lands
    /// ([`Broker::propose_trim_below`]): for a `before` at or below the
    /// tail, which no index the entry can take is below. Retention's cut is
    /// one. Never stored as a blank, so a busy shard cannot keep refusing it.
    #[allow(clippy::too_many_arguments)]
    pub async fn trim_below(
        &self,
        broker: &Broker,
        stream: &StreamHandle,
        shard: &ShardKey,
        term: Option<u64>,
        before: u64,
        headers: Bytes,
        ack: AckAt,
        timeout: Duration,
    ) -> Result<ProposedTrim<CommitError>, BrokerError> {
        let proposed = broker
            .propose_trim_below(
                stream,
                before,
                headers.clone(),
                timeout,
                self.proposer(
                    self.looked_up(shard),
                    term,
                    vec![headers],
                    Attribution::default(),
                    None,
                    Some(before),
                    false,
                    ack,
                    None,
                    None,
                    timeout,
                    None,
                ),
            )
            .await?;
        Ok(
            proposed.answer_within(timeout, move || CommitError::TimedOut {
                what: "trim",
                timeout,
            }),
        )
    }

    /// What [`Broker::propose_publish`] is handed to queue a stream batch.
    #[allow(clippy::too_many_arguments)]
    fn proposer(
        &self,
        group: Option<Arc<Group>>,
        term: Option<u64>,
        records: Vec<Bytes>,
        attribution: Attribution,
        expected: Option<u64>,
        trim: Option<u64>,
        commit: bool,
        ack: AckAt,
        on_lease: Option<(AckAt, oneshot::Sender<u64>)>,
        on_majority: Option<(AckAt, oneshot::Sender<u64>)>,
        timeout: Duration,
        refused: Option<Arc<AtomicBool>>,
    ) -> impl FnOnce(u64) -> Settling + use<> {
        // A conditional batch is sent expecting the leader's last log id,
        // which names a term: the one this member has the shard open in, when
        // the caller named none.
        let term = match expected {
            Some(_) => term.or_else(|| group.as_ref().and_then(|group| group.open_term())),
            None => term,
        };
        move |timestamp_micros| {
            let Attribution { publisher, headers } = attribution;
            let records = with_headers(records, headers, timestamp_micros);
            // Answered at the commit, which covers the flush
            // ([`AckAt::Flushed`]), the publisher is woken once, by
            // openraft's answer at the apply. A wait for the write or the
            // flush first is one more wake each.
            let (ack, heard) = match (&on_lease, &on_majority) {
                (None, None) => (AckAt::Written, Heard::Applied),
                _ => (ack, Heard::Written),
            };
            let batch = Batch {
                records,
                ack,
                term,
                producer: None,
                expected,
                trim,
                commit,
                publisher,
            };
            let skips = claim_skips_on(group.as_ref());
            let written = propose_to(group.as_ref(), batch, heard);
            let batch = Proposed {
                skips,
                group,
                term,
                timeout,
                on_lease,
                on_majority,
                refused,
            };
            Box::pin(settled(batch, written))
        }
    }

    /// [`Self::publish`] for an idempotent producer's batch, which is
    /// written once however many times it arrives, on whichever member
    /// leads when it does.
    ///
    /// The records are stored with the producer's id and sequence, so each
    /// member's log knows every producer's place, and a leader elected
    /// later answers a re-send from its own log. The sequence is checked
    /// against this broker's log as the hybrid checks it
    /// ([`Broker::claim_batch_idempotent`]), with the same refusals. A
    /// batch the log holds is answered with where it landed, once that is
    /// committed, and nothing is written.
    ///
    /// The producer's batches go in one at a time. `turn` is the
    /// producer's ([`Broker::producer_turn`]), and it is held until the
    /// batch is on this broker's log, which is when the log can answer for
    /// it. `term` is required. A batch that could still be written after
    /// the broker stopped leading the term would be missed by the check of
    /// its own re-send.
    ///
    /// A new batch goes to the group as one write, so a lapsed lease
    /// refuses all of it or none. One the log already holds the start of,
    /// which only a leader that stopped partway
    /// leaves, is finished: the records the log does not hold are written
    /// as pieces of it, and the answer runs from the start's first offset.
    /// It is answered at its commit, on a `Leader` stream too: never on
    /// the lease.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_idempotent(
        &self,
        broker: &Broker,
        stream: &StreamHandle,
        shard: &ShardKey,
        term: u64,
        turn: ProducerTurn,
        sequence: u64,
        payloads: Vec<Bytes>,
        attribution: Attribution,
        reuse: SequenceReuse,
        timeout: Duration,
    ) -> Result<IdempotentPublish, BrokerError> {
        let producer_id = turn.producer_id();
        let attribution = broker.admit_attribution(&payloads, attribution)?;
        let publisher = attribution.publisher.clone();
        let proposal = broker.propose_idempotent(
            stream,
            turn,
            sequence,
            payloads,
            attribution,
            reuse,
            timeout,
            |timestamp_micros, turn, owed| {
                let producer = Sequenced {
                    producer_id,
                    sequence,
                    position: owed.position,
                    len: owed.len,
                    per_record: false,
                };
                let records = with_headers(owed.payloads, owed.headers, timestamp_micros);
                self.propose_sequenced(shard, term, timeout, publisher, turn, producer, records)
            },
        )?;
        Ok(self.idempotent_answer(shard, term, timeout, proposal))
    }

    /// [`Self::publish_idempotent`] for a producer that numbers records,
    /// not batches (Kafka): `payloads` are records `first_sequence..`, each
    /// a one-record batch of its own, checked and proposed together under
    /// one turn ([`Broker::propose_records_idempotent`]). Their entries are
    /// the ones a call per record would write, so a leader change that cuts
    /// them leaves whole batches, and the re-send writes only the rest.
    /// `reuse` says how a held record whose payload differs is answered.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_records_idempotent(
        &self,
        broker: &Broker,
        stream: &StreamHandle,
        shard: &ShardKey,
        term: u64,
        turn: ProducerTurn,
        first_sequence: u64,
        payloads: Vec<Bytes>,
        attribution: Attribution,
        reuse: SequenceReuse,
        timeout: Duration,
    ) -> Result<IdempotentPublish, BrokerError> {
        let producer_id = turn.producer_id();
        let attribution = broker.admit_attribution(&payloads, attribution)?;
        let publisher = attribution.publisher.clone();
        let proposal = broker.propose_records_idempotent(
            stream,
            turn,
            first_sequence,
            payloads,
            attribution,
            reuse,
            timeout,
            |timestamp_micros, turn, owed| {
                let producer = Sequenced {
                    producer_id,
                    sequence: owed.sequence,
                    position: 0,
                    len: 1,
                    per_record: true,
                };
                let records = with_headers(owed.payloads, owed.headers, timestamp_micros);
                self.propose_sequenced(shard, term, timeout, publisher, turn, producer, records)
            },
        )?;
        Ok(self.idempotent_answer(shard, term, timeout, proposal))
    }

    /// Queue an idempotent producer's `records`, marked `producer`, and give
    /// up `turn` once they are on this broker's log or given up on.
    #[allow(clippy::too_many_arguments)]
    fn propose_sequenced(
        &self,
        shard: &ShardKey,
        term: u64,
        timeout: Duration,
        publisher: Option<Bytes>,
        turn: ProducerTurn,
        producer: Sequenced,
        records: Vec<Record>,
    ) -> impl Future<Output = Result<ProposalCommitted, ProposalFailed<CommitError>>> + use<> {
        // The answer waits for the commit whatever this says. Written is
        // when the log knows the batch, so the producer's next one is not
        // held for the fsync.
        let batch = Batch {
            records,
            ack: AckAt::Written,
            term: Some(term),
            producer: Some(producer),
            expected: None,
            trim: None,
            commit: false,
            publisher,
        };
        let group = self.looked_up(shard);
        let skips = claim_skips_on(group.as_ref());
        let written = propose_to(group.as_ref(), batch, Heard::Written);
        // On a task of its own, so the turn is given up when the batch is
        // written whether or not its publisher has started waiting.
        let written = self.group_runtime(shard).spawn(async move {
            let written = written.await;
            drop(turn);
            written
        });
        let written = async move {
            let stopped = |_| Err(super::propose::stopped().into());
            written.await.unwrap_or_else(stopped)
        };
        let batch = Proposed {
            skips,
            group,
            term: Some(term),
            timeout,
            on_lease: None,
            on_majority: None,
            refused: None,
        };
        settled(batch, written)
    }

    /// What an idempotent publish waits on: the commit of what it proposed,
    /// or of what the log held.
    fn idempotent_answer(
        &self,
        shard: &ShardKey,
        term: u64,
        timeout: Duration,
        proposal: IdempotentProposal<CommitError>,
    ) -> IdempotentPublish {
        let timed_out = move || CommitError::TimedOut {
            what: "batch",
            timeout,
        };
        IdempotentPublish(match proposal {
            IdempotentProposal::Proposed(proposed) => {
                Answer::Proposed(proposed.answer_within(timeout, timed_out))
            }
            IdempotentProposal::Empty => Answer::Empty,
            IdempotentProposal::Held { first, last } => {
                // Below the bound it is committed, whoever wrote it.
                // Above, this term wrote it: a term is served only once
                // every earlier entry is applied.
                let committed = match self.read_bound(shard) {
                    Ok(bound) if bound > last => None,
                    _ => {
                        let written = Written {
                            first,
                            end: last + 1,
                            generation: term,
                            index: None,
                        };
                        Some(self.await_commit(shard, written, timeout))
                    }
                };
                Answer::Held {
                    offsets: (first, last),
                    committed: Box::pin(async move {
                        match committed {
                            Some(committed) => committed.await,
                            None => Ok(()),
                        }
                    }),
                }
            }
        })
    }

    /// Serve `stream`'s readers each time `shard`'s commit index moves here:
    /// held batches the bound now covers are released, a broker that does
    /// not lead the shard delivers the newly committed records to its
    /// subscribers from the log, and readers waiting at the bound (history
    /// reads) look again. Ends when the group stops or the stream closes.
    /// `None` when this broker holds no member of the shard.
    ///
    /// Runs on the broker runtime, not the group's thread: one pass can fan
    /// out a page of records to many subscribers without yielding, and the
    /// releases it starts run where it does.
    pub fn follow_commits(&self, shard: &ShardKey, stream: StreamHandle) -> Option<JoinHandle<()>> {
        let mut commits = self.commits(shard)?;
        Some(self.home_runtime().spawn(async move {
            let mut failures = 0u32;
            loop {
                #[cfg(test)]
                super::tests::followed_on(std::thread::current().name());
                stream.release_committed();
                stream.appended().notify_waiters();
                let recheck = match stream.deliver_from_log().await {
                    Ok(LogDelivery::CaughtUp) => {
                        failures = 0;
                        None
                    }
                    Ok(LogDelivery::Waiting) => Some(LOG_RECHECK),
                    Err(err) => {
                        failures = failures.saturating_add(1);
                        tracing::warn!(error = %err, failures, "could not deliver a shard's committed records from its log");
                        // Subscribers left here would wait, told nothing.
                        if failures == LOG_FAILURES_TO_END {
                            stream.end_subscribers();
                        }
                        if !stream.is_active() {
                            return;
                        }
                        // Not woken early by commits: they keep moving.
                        let backoff = LOG_RECHECK.saturating_mul(1 << failures.min(6));
                        tokio::time::sleep(backoff.min(LOG_RETRY_MAX)).await;
                        continue;
                    }
                };
                if !stream.is_active() {
                    return;
                }
                // A pass that had to wait is not told when it may go on: a
                // deposed term's batches settle without the commit index
                // moving.
                let moved = match recheck {
                    None => commits.changed().await,
                    Some(after) => tokio::time::timeout(after, commits.changed())
                        .await
                        .unwrap_or(Ok(())),
                };
                if moved.is_err() {
                    return;
                }
            }
        }))
    }
}

/// An idempotent batch on its way to an answer. See
/// [`RaftEngine::publish_idempotent`].
#[must_use = "an idempotent publish reports its outcome only through `complete`"]
pub struct IdempotentPublish(Answer);

enum Answer {
    Proposed(ProposedPublish<CommitError>),
    /// A batch of no records: nothing to wait for.
    Empty,
    Held {
        offsets: (u64, u64),
        committed: BoxFuture<'static, Result<(), CommitError>>,
    },
}

impl IdempotentPublish {
    /// Wait until the batch is committed: the one just proposed, or the
    /// one the log held. A duplicate reports the offsets its first arrival
    /// was given. Reports no subscribers: the fanout runs after this.
    pub async fn complete(self) -> Result<IdempotentOutcome, CommitError> {
        match self.0 {
            Answer::Proposed(proposed) => Ok(IdempotentOutcome {
                outcome: proposed.complete().await?,
                duplicate: false,
            }),
            Answer::Empty => Ok(IdempotentOutcome {
                outcome: PublishOutcome {
                    subscribers: 0,
                    offsets: None,
                },
                duplicate: false,
            }),
            Answer::Held { offsets, committed } => {
                committed.await?;
                Ok(IdempotentOutcome {
                    outcome: PublishOutcome {
                        subscribers: 0,
                        offsets: Some(offsets),
                    },
                    duplicate: true,
                })
            }
        }
    }

    /// [`Self::complete`], handing the answer to `answered` and then
    /// finishing the batch's delivery on this task rather than one spawned
    /// for it.
    pub async fn complete_then(
        self,
        answered: impl FnOnce(Result<IdempotentOutcome, CommitError>),
    ) {
        match self.0 {
            Answer::Proposed(proposed) => {
                proposed
                    .complete_then(|outcome| {
                        answered(outcome.map(|outcome| IdempotentOutcome {
                            outcome,
                            duplicate: false,
                        }));
                    })
                    .await;
            }
            answer => answered(Self(answer).complete().await),
        }
    }
}

/// A batch handed to the group, as [`settled`] follows it.
pub(super) struct Proposed {
    /// Taken before the proposal, held until its skip count is read.
    pub(super) skips: Option<SkipClaim>,
    /// The shard's group as the publish looked it up.
    pub(super) group: Option<Arc<Group>>,
    pub(super) term: Option<u64>,
    pub(super) timeout: Duration,
    /// Told the batch's end if it may be acknowledged on the lease, and
    /// otherwise as `on_majority` is under [`AckAt::Written`].
    pub(super) on_lease: Option<(AckAt, oneshot::Sender<u64>)>,
    /// Told the batch's end once a majority of the voters has written it,
    /// as far as the [`AckAt`] asks.
    pub(super) on_majority: Option<(AckAt, oneshot::Sender<u64>)>,
    /// A conditional batch's: set once openraft refused it, so a deadline
    /// that passes while its answer waits says nothing was written.
    pub(super) refused: Option<Arc<AtomicBool>>,
}

/// What the broker is told of a proposed batch: committed and where, or
/// why not and how far it is known written.
pub(super) async fn settled(
    batch: Proposed,
    written: impl Future<Output = Result<Written, Unacknowledged>>,
) -> Result<ProposalCommitted, ProposalFailed<CommitError>> {
    let Proposed {
        skips,
        group,
        term,
        timeout,
        on_lease,
        on_majority,
        refused,
    } = batch;
    // A batch written in part or in whole may commit. Readers resuming
    // below its end go to the log, or they would join live above records
    // that are in it.
    let written = match written.await {
        Ok(written) => written,
        Err(unacked) => {
            return Err(match unacked.written_end {
                Some(end) => ProposalFailed::written(unacked.error, end),
                None => match unacked.told() {
                    CommitError::OffsetMismatch { tail } => {
                        mismatched(group.as_ref(), term, tail, refused.as_deref()).await
                    }
                    // Nothing was appended, so the publisher hears at once, not
                    // behind an earlier batch that may never settle.
                    refused @ CommitError::NotAppended { .. } => ProposalFailed::refused(refused),
                    unknown => ProposalFailed::unwritten(unknown),
                },
            });
        }
    };
    // openraft refuses the write at another term. Should one land all the
    // same, it is not delivered.
    if term.is_some_and(|term| term != written.generation) {
        let moved = super::propose::lost(OTHER_TERM);
        return Err(ProposalFailed::written(moved, written.end));
    }
    // The lease is asked only now, with the batch on this log under the
    // term it names. A refusal answers the publisher where a `Quorum` one
    // would be: a `Leader` write never waits longer than a `Quorum` one.
    let on_majority = match on_lease {
        Some((_, on_lease)) if admit_local_ack_on(group.as_ref(), written).is_ok() => {
            let _ = on_lease.send(written.end);
            None
        }
        Some((AckAt::Written, on_lease)) => Some((AckAt::Written, on_lease)),
        Some((AckAt::Flushed, _)) | None => on_majority,
    };
    // Beside the commit, never in front of it: delivery still waits for
    // the commit. A batch of this term on a majority is in every later
    // leader's log, since a voter refuses a candidate whose log is behind
    // its own (openraft `handle_vote_req`, engine_impl.rs:448 at the pinned
    // rev). See `docs/per-shard-raft.md`, "`Quorum` on a `Periodic` stream".
    let majority = async {
        if let Some((ack, on_majority)) = on_majority
            && await_quorum_on(group.as_ref(), written, ack, timeout)
                .await
                .is_ok()
        {
            let _ = on_majority.send(written.end);
        }
        std::future::pending::<()>().await;
    };
    // No deadline: the publisher's own wait is bounded by `answer_within` or
    // by its caller. Delivery is not: a batch skipped here and committed
    // later would reach no live subscriber, while the one behind it did.
    let committed = await_commit_on(group.as_ref(), written);
    let committed = tokio::select! {
        biased;
        committed = committed => committed,
        () = majority => unreachable!("the majority wait never ends"),
    };
    committed.map_err(|err| ProposalFailed::written(err, written.end))?;
    // Everything below the batch is applied, and the claim, taken before
    // the proposal, kept its count. The batch starts where the engine says:
    // past the offset-rule marker a trim takes no offset, so its end is not
    // its record count above its start.
    let first = written.first;
    let skipped_before = skips.map_or(0, |claim| claim.skipped_before(first));
    Ok(ProposalCommitted {
        first,
        end: written.end,
        skipped_before,
    })
}

/// A conditional batch openraft refused because the leader's log did not
/// end right before its offset. Nothing was appended. `after` is one past
/// the index of the entry the log ended at. The refusal is answered
/// [`CommitError::OffsetMismatch`] with the offset after that entry, and
/// only once the entry commits in the term the batch was sent at: a refusal
/// is never reported on the strength of an entry a later leader cuts. If
/// this member stops leading that term first, or its log cannot say where
/// the entry ends, it is [`CommitError::NotAppended`]: nothing was written
/// either way.
async fn mismatched(
    group: Option<&Arc<Group>>,
    term: Option<u64>,
    after: u64,
    refused: Option<&AtomicBool>,
) -> ProposalFailed<CommitError> {
    if let Some(refused) = refused {
        refused.store(true, Ordering::Release);
    }
    let Some(met) = term.and_then(|term| mismatch_wait(group.is_some(), term, after)) else {
        return ProposalFailed::refused(unsettled(MISMATCH_UNSETTLED));
    };
    let end_of = group.map(|group| move |index| group.offset_after_entry(index));
    match settle_mismatch(await_commit_on(group, met), end_of, after).await {
        Ok(tail) => ProposalFailed::refused(CommitError::OffsetMismatch { tail }),
        Err(error) => ProposalFailed::refused(error),
    }
}

/// The wait for the entry a mismatch met, one before `after`, in `term`.
/// A group with a log waits by index: openraft checks the precondition
/// against entries still queued for its log, so where the entry ends is
/// read only once it commits. Without a log (a memory group) offsets are
/// indexes.
pub(super) fn mismatch_wait(has_log: bool, term: u64, after: u64) -> Option<Written> {
    let index = after.checked_sub(1)?;
    Some(match has_log {
        true => Written {
            first: 0,
            end: 0,
            generation: term,
            index: Some(index),
        },
        false => Written {
            first: after,
            end: after,
            generation: term,
            index: None,
        },
    })
}

/// The offset a mismatch names once `committed`, the wait for the entry
/// before `after`, ends: where `end_of` reads that entry ending in the log,
/// or `after` without a log.
pub(super) async fn settle_mismatch(
    committed: impl Future<Output = Result<(), CommitError>>,
    end_of: Option<impl FnOnce(u64) -> Option<u64>>,
    after: u64,
) -> Result<u64, CommitError> {
    // Committed, so the entry is in the log before its end is read.
    if committed.await.is_err() {
        return Err(unsettled(MISMATCH_UNSETTLED));
    }
    let Some(end_of) = end_of else {
        return Ok(after);
    };
    after
        .checked_sub(1)
        .and_then(end_of)
        .ok_or_else(|| unsettled(MISMATCH_UNREAD))
}

fn unsettled(detail: &'static str) -> CommitError {
    CommitError::NotAppended {
        what: "write",
        detail,
    }
}

const MISMATCH_UNREAD: &str = "the shard's next offset was not the expected one, and its log no longer says where the entry there ends, so nothing was written";

const MISMATCH_UNSETTLED: &str = "the shard's next offset was not the expected one, but the entry there did not commit while this broker led, so nothing was written";

/// A conditional write's answer when its deadline passes: unknown, unless
/// openraft refused it, which wrote nothing.
fn timed_out(refused: &AtomicBool, what: &'static str, timeout: Duration) -> CommitError {
    match refused.load(Ordering::Acquire) {
        true => CommitError::NotAppended {
            what,
            detail: MISMATCH_UNSETTLED,
        },
        false => CommitError::TimedOut { what, timeout },
    }
}

/// [`RaftEngine::read_bound`] as the broker core asks for it, for streams
/// whose handles are [`StreamHandle::bound_every_level`].
#[derive(Clone)]
pub struct RaftReads {
    engine: RaftEngine,
}

impl RaftReads {
    pub fn new(engine: RaftEngine) -> Self {
        Self { engine }
    }
}

impl std::fmt::Debug for RaftReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftReads").finish_non_exhaustive()
    }
}

impl felix_broker::ReadBounds for RaftReads {
    fn stream_bound(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> ReadBound {
        let key = ShardKey {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
            kind: ShardKind::Stream,
        };
        match self.engine.read_bound(&key) {
            Ok(bound) => ReadBound::Committed(bound),
            Err(_) => ReadBound::Refused,
        }
    }

    fn records_end(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        end: u64,
    ) -> u64 {
        let key = ShardKey {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
            kind: ShardKind::Stream,
        };
        self.engine.records_end(&key, end)
    }
}
