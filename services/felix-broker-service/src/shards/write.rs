//! Writes to a stream shard's Raft group.
//!
//! Every front end proposes through [`RaftShard::write`], or
//! [`StreamEngine::write`] when it has not looked the group up: the QUIC
//! publish worker, direct publishes, forwards from other brokers, Kafka, MQTT
//! and the offset-bearing requests of `serving::commit_ops`. Whatever is
//! written, this module checks the term it was routed at, picks the point it
//! is answered at, and says why a write was not acknowledged
//! ([`WriteFailure`]).

use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use felix_broker::{
    Attribution, Broker, BrokerError, ConsistencyLevel, IdempotentOutcome, ProducerTurn,
    ProposedPublish, SequenceReuse, StateOp, StorageLimit, StreamHandle, TrimFailed, TrimOutcome,
};
use felix_replication::engine::CommitError;
use felix_replication::raft::{AckAt, AnswerAt, IdempotentPublish};
use felix_wire::internal::ErrorCode as PeerCode;
use futures::future::Either;

use super::ShardKey;
use super::engine::{RaftShard, StreamEngine};
use super::routing::Reason;
use crate::serving::quic::client_error::ClientError;

/// Where a write goes and how long its answer may take.
pub(crate) struct WriteAt<'a> {
    pub(crate) broker: &'a Broker,
    pub(crate) handle: &'a StreamHandle,
    /// The term routing answered. The write is refused at any other.
    pub(crate) term: u64,
    pub(crate) timeout: Duration,
}

/// What to write. Records take their offsets, and their place in the
/// stream's delivery order, when they are proposed, so propose in the
/// shard's publish order.
pub(crate) enum ShardWrite {
    /// Answered as the stream's consistency asks: see [`answer_at`].
    /// Subscribers get the batch at its commit either way.
    Plain {
        payloads: Vec<Bytes>,
        attribution: Attribution,
    },
    /// An idempotent producer's batch. The sequence is checked against this
    /// broker's log, which holds what every earlier leader committed, and a
    /// batch it already holds is answered with where it landed. `turn` is
    /// the producer's (`Broker::producer_turn`), first polled in the shard's
    /// publish order. Answered at the commit.
    Idempotent {
        turn: ProducerTurn,
        sequence: u64,
        reuse: SequenceReuse,
        payloads: Vec<Bytes>,
        attribution: Attribution,
    },
    /// [`Self::Idempotent`] for a producer that numbers records, not batches
    /// (Kafka and MQTT): `payloads` are records `first_sequence..`, each its
    /// own one-record batch, proposed together under one turn.
    IdempotentRecords {
        turn: ProducerTurn,
        first_sequence: u64,
        reuse: SequenceReuse,
        payloads: Vec<Bytes>,
        attribution: Attribution,
    },
    /// Written only if the shard's next offset is `expected`. A refusal
    /// appends nothing, takes no offset and is [`CommitError::OffsetMismatch`]
    /// with the shard's next offset. Either answer waits for a commit,
    /// whatever the stream's level.
    Conditional {
        payloads: Vec<Bytes>,
        attribution: Attribution,
        expected: u64,
    },
    /// An atomic commit: `event` and `ops` as one entry. With `expected` it
    /// is conditional as [`Self::Conditional`] is.
    Commit {
        event: Bytes,
        ops: Vec<StateOp>,
        publisher: Option<Bytes>,
        expected: Option<u64>,
    },
}

/// A head trim: hide the shard's records below `before`, only if its next
/// offset is `expected`.
pub(crate) struct HeadTrim {
    pub(crate) before: u64,
    pub(crate) expected: u64,
    pub(crate) headers: Bytes,
}

impl RaftShard {
    /// Propose `write` to this group. An error is a refusal with nothing
    /// proposed; [`Proposed`] says how the write ends.
    pub(crate) fn write(
        &self,
        at: WriteAt<'_>,
        write: ShardWrite,
    ) -> Result<Proposed, WriteFailure> {
        self.write_holding(at, write, ())
    }

    /// [`Self::write`], dropping `hold` once a plain publish is written on
    /// this leader's log, refused, lost, or stopped. Other write kinds drop
    /// `hold` before returning.
    pub(crate) fn write_holding<H: Send + 'static>(
        &self,
        at: WriteAt<'_>,
        write: ShardWrite,
        hold: H,
    ) -> Result<Proposed, WriteFailure> {
        self.check_term_and_incarnation(at.term, at.handle)?;
        let WriteAt {
            broker,
            handle,
            term,
            timeout,
        } = at;
        let group = self.group();
        let proposed = match write {
            ShardWrite::Plain { payloads, .. } if payloads.is_empty() => Pending::Nothing,
            ShardWrite::Plain {
                payloads,
                attribution,
            } => {
                let ack = ack_at(broker);
                Pending::Batch(group.publish_with_hold(
                    broker,
                    handle,
                    Some(term),
                    payloads,
                    attribution,
                    ack,
                    answer_at(handle.consistency(), ack),
                    timeout,
                    hold,
                )?)
            }
            ShardWrite::Idempotent {
                turn,
                sequence,
                reuse,
                payloads,
                attribution,
            } => Pending::Idempotent(group.publish_idempotent(
                broker,
                handle,
                term,
                turn,
                sequence,
                payloads,
                attribution,
                reuse,
                timeout,
            )?),
            ShardWrite::IdempotentRecords {
                turn,
                first_sequence,
                reuse,
                payloads,
                attribution,
            } => Pending::Idempotent(group.publish_records_idempotent(
                broker,
                handle,
                term,
                turn,
                first_sequence,
                payloads,
                attribution,
                reuse,
                timeout,
            )?),
            ShardWrite::Conditional {
                payloads,
                attribution,
                expected,
            } => Pending::Batch(group.publish_at(
                broker,
                handle,
                Some(term),
                payloads,
                attribution,
                expected,
                ack_at(broker),
                timeout,
            )?),
            ShardWrite::Commit {
                event,
                ops,
                publisher,
                expected,
            } => Pending::Batch(group.commit_at(
                broker,
                handle,
                Some(term),
                event,
                ops,
                publisher,
                expected,
                ack_at(broker),
                timeout,
            )?),
        };
        Ok(Proposed(proposed))
    }

    /// Trim the shard's head and wait until the trim is committed and its
    /// floor is in this broker's replay ring. Apart from [`Self::write`]
    /// because proposing one waits, and no publish may.
    ///
    /// A refused trim appends nothing and takes no offset, as a conditional
    /// publish does. [`WriteFailure::Broker`] can also come after the
    /// commit, when the floor did not reach the ring in time.
    pub(crate) async fn trim(
        &self,
        at: WriteAt<'_>,
        trim: HeadTrim,
    ) -> Result<TrimOutcome, WriteFailure> {
        self.check_term_and_incarnation(at.term, at.handle)?;
        let expected = trim.expected;
        let proposed = self
            .group()
            .trim_at(
                at.broker,
                at.handle,
                Some(at.term),
                trim.before,
                expected,
                trim.headers,
                ack_at(at.broker),
                at.timeout,
            )
            .await?;
        let trimmed = proposed.complete().await;
        trimmed.map_err(|failed| trim_failed(failed, expected))
    }

    /// A term is served only once its stream is at the committed tail, and
    /// only the term and incarnation the write was routed at. The group can
    /// move on between this check and the proposal, so the term goes with the
    /// write and one that lands at another is given up.
    fn check_term_and_incarnation(
        &self,
        term: u64,
        handle: &StreamHandle,
    ) -> Result<(), WriteFailure> {
        if self.open_term() != Some(term) {
            return Err(WriteFailure::NotLeading(NotLeading { term }));
        }
        if !handle.is_active() {
            return Err(WriteFailure::Broker(
                felix_broker::BrokerError::StreamHandleInactive(handle.id()),
            ));
        }
        if self.incarnation() != handle.incarnation() {
            return Err(WriteFailure::NotLeading(NotLeading { term }));
        }
        Ok(())
    }
}

impl StreamEngine {
    /// [`RaftShard::write`] to the group that runs `shard` here. With none,
    /// the write is refused as [`NotLeading`]: the group closed since the
    /// write was routed.
    pub(crate) fn write(
        &self,
        shard: &ShardKey,
        at: WriteAt<'_>,
        write: ShardWrite,
    ) -> Result<Proposed, WriteFailure> {
        self.write_holding(shard, at, write, ())
    }

    /// [`RaftShard::write_holding`] to the group that runs `shard` here.
    pub(crate) fn write_holding<H: Send + 'static>(
        &self,
        shard: &ShardKey,
        at: WriteAt<'_>,
        write: ShardWrite,
        hold: H,
    ) -> Result<Proposed, WriteFailure> {
        let raft = self.raft_shard(shard).ok_or(NotLeading { term: at.term })?;
        raft.write_holding(at, write, hold)
    }

    /// [`RaftShard::trim`] on the group that runs `shard` here, refused as
    /// [`Self::write`] is with none.
    pub(crate) async fn trim(
        &self,
        shard: &ShardKey,
        at: WriteAt<'_>,
        trim: HeadTrim,
    ) -> Result<TrimOutcome, WriteFailure> {
        let raft = self.raft_shard(shard).ok_or(NotLeading { term: at.term })?;
        raft.trim(at, trim).await
    }
}

/// How far a voter must have a write before it counts toward an answer: as
/// far as the broker's fsync mode promises.
fn ack_at(broker: &Broker) -> AckAt {
    broker.durable_storage().map_or(AckAt::Flushed, |storage| {
        AckAt::for_fsync(&storage.config().fsync_mode)
    })
}

/// When a plain publish is answered. A `Leader` stream's is once it is on
/// this leader's log, while the group's leader lease holds, and at the commit
/// while it does not. A `Quorum` stream's is at the commit when the stream
/// fsyncs on commit.
///
/// A `Quorum` stream not fsynced on commit is answered once a majority has
/// written the batch. A copy that lost its unsynced tail to a failed flush
/// (#2469) or a power cut (#2423) restarts under a new copy id and does not
/// vote with its cut log, so the batch is lost only if a majority of copies
/// each lose their unsynced tail that way.
fn answer_at(consistency: ConsistencyLevel, ack: AckAt) -> AnswerAt {
    match (consistency, ack) {
        (ConsistencyLevel::Leader, _) => AnswerAt::Lease,
        (ConsistencyLevel::Quorum, AckAt::Written) => AnswerAt::Majority,
        (ConsistencyLevel::Quorum, AckAt::Flushed) => AnswerAt::Commit,
    }
}

/// A trim has a timeout of its own, naming the offset it was proposed at,
/// not a quorum's.
fn trim_failed(failed: TrimFailed<CommitError>, expected: u64) -> WriteFailure {
    WriteFailure::Broker(match failed {
        TrimFailed::Engine(CommitError::TimedOut { .. }) => {
            BrokerError::TrimTimedOut { offset: expected }
        }
        TrimFailed::Engine(err) => return WriteFailure::Engine(err),
        TrimFailed::Broker(err) => err,
    })
}

/// A write handed to the shard's group, on its way to an answer.
#[must_use = "a proposed write reports its outcome only through `complete`"]
pub(crate) struct Proposed(Pending);

enum Pending {
    /// An empty batch, which proposes nothing.
    Nothing,
    Batch(ProposedPublish<CommitError>),
    Idempotent(IdempotentPublish),
}

impl Proposed {
    /// Arm no deadline for a plain publish's answer: the caller answers one
    /// still unsettled after `timeout` with [`Self::timed_out`] itself, as
    /// [`Self::complete`] otherwise would. Saves a timer per publish.
    pub(crate) fn without_deadline(self) -> Self {
        Self(match self.0 {
            Pending::Batch(proposed) => Pending::Batch(proposed.without_deadline()),
            pending => pending,
        })
    }

    /// What [`Self::complete`] answers a publish not committed within the
    /// `timeout` it was proposed with.
    pub(crate) fn timed_out(timeout: Duration) -> WriteFailure {
        WriteFailure::Engine(CommitError::TimedOut {
            what: "batch",
            timeout,
        })
    }

    /// Wait for the acknowledgement. A write that failed may still commit,
    /// unless its [`CommitError`] says otherwise.
    pub(crate) async fn complete(self) -> Result<Written, WriteFailure> {
        match self.0 {
            Pending::Nothing => Ok(Written::NOTHING),
            Pending::Batch(proposed) => Ok(Written::once(proposed.complete().await?.offsets)),
            Pending::Idempotent(proposed) => Ok(proposed.complete().await?.into()),
        }
    }

    /// [`Self::complete`], handing the answer to `answered` and then
    /// finishing the batch's delivery on this task rather than one spawned
    /// for it.
    ///
    /// Not an `async fn`: this is spawned per publish, and awaiting the
    /// group's future here would store the write in the task twice.
    pub(crate) fn complete_then(
        self,
        answered: impl FnOnce(Result<Written, WriteFailure>) + Send,
    ) -> impl Future<Output = ()> + Send {
        match self.0 {
            Pending::Nothing => {
                answered(Ok(Written::NOTHING));
                Either::Left(std::future::ready(()))
            }
            Pending::Batch(proposed) => {
                Either::Right(Either::Left(proposed.complete_then(|outcome| {
                    answered(match outcome {
                        Ok(outcome) => Ok(Written::once(outcome.offsets)),
                        Err(err) => Err(err.into()),
                    });
                })))
            }
            Pending::Idempotent(proposed) => {
                Either::Right(Either::Right(proposed.complete_then(|outcome| {
                    answered(match outcome {
                        Ok(outcome) => Ok(outcome.into()),
                        Err(err) => Err(err.into()),
                    });
                })))
            }
        }
    }

    /// [`Self::complete_then`] with an async answer callback so callers whose
    /// reply is written asynchronously can answer before releasing fanout
    /// inline on the same task.
    pub(crate) async fn complete_then_async<F, Fut>(self, answered: F)
    where
        F: FnOnce(Result<Written, WriteFailure>) -> Fut + Send,
        Fut: Future<Output = ()> + Send,
    {
        match self.0 {
            Pending::Nothing => answered(Ok(Written::NOTHING)).await,
            Pending::Batch(proposed) => {
                proposed
                    .complete_then_async(|outcome| {
                        answered(match outcome {
                            Ok(outcome) => Ok(Written::once(outcome.offsets)),
                            Err(err) => Err(err.into()),
                        })
                    })
                    .await;
            }
            Pending::Idempotent(proposed) => {
                proposed
                    .complete_then_async(|outcome| {
                        answered(match outcome {
                            Ok(outcome) => Ok(outcome.into()),
                            Err(err) => Err(err.into()),
                        })
                    })
                    .await;
            }
        }
    }
}

/// Where an acknowledged write landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Written {
    /// The first and the last record's offsets. `None` for an empty batch.
    /// An idempotent batch a leader change cut can have other records
    /// between them.
    pub(crate) offsets: Option<(u64, u64)>,
    /// The log already held the idempotent batch; nothing was written.
    pub(crate) duplicate: bool,
}

impl Written {
    const NOTHING: Self = Self::once(None);

    const fn once(offsets: Option<(u64, u64)>) -> Self {
        Self {
            offsets,
            duplicate: false,
        }
    }

    /// The first record's offset.
    pub(crate) fn first(&self) -> Option<u64> {
        self.offsets.map(|(first, _)| first)
    }
}

impl From<IdempotentOutcome> for Written {
    fn from(answered: IdempotentOutcome) -> Self {
        Self {
            offsets: answered.outcome.offsets,
            duplicate: answered.duplicate,
        }
    }
}

/// Why a write was not acknowledged. Each protocol answers it in its own
/// terms: [`Self::client_error`] for a Felix client, [`Self::peer_code`] for
/// the broker that forwarded the write.
#[derive(Debug, thiserror::Error)]
pub(crate) enum WriteFailure {
    /// Nothing was proposed.
    #[error(transparent)]
    NotLeading(#[from] NotLeading),
    /// The broker refused the write with nothing proposed. A trim's can also
    /// come after it was: see [`RaftShard::trim`].
    #[error(transparent)]
    Broker(#[from] BrokerError),
    /// The group's answer for a write it was handed. Unless the variant says
    /// otherwise the write may still commit.
    #[error(transparent)]
    Engine(#[from] CommitError),
}

/// The term routing admitted a request at is not one this broker serves now:
/// it was deposed, leads a newer term it has not opened yet, or no longer has
/// the shard's group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("this broker does not serve the shard's Raft term {term}; retry")]
pub(crate) struct NotLeading {
    pub(crate) term: u64,
}

impl NotLeading {
    /// As the client is answered: the shard is not ready here, which a client
    /// retries after resolving the route again.
    pub(crate) fn client_error(self) -> ClientError {
        ClientError::unavailable(&Reason::NotReady, self.to_string())
    }
}

impl WriteFailure {
    /// As the client is answered.
    pub(crate) fn client_error(self) -> ClientError {
        ClientError::from_anyhow(&self.into_anyhow())
    }

    /// For a publish reply, which carries the error itself and is classified
    /// by [`ClientError::from_anyhow`] where it is written out.
    pub(crate) fn into_anyhow(self) -> anyhow::Error {
        match self {
            Self::NotLeading(refused) => refused.client_error().into(),
            Self::Broker(err) => err.into(),
            Self::Engine(err) => err.into(),
        }
    }

    /// The code for a broker that forwarded the write. It sends a write again
    /// on a retryable one. `sequenced` says the forward names its producer's
    /// sequence, so it can be sent again even when its outcome is unknown.
    /// `storage_codes` says every peer knows the codes of a storage refusal;
    /// until then it is `Unavailable`, which is true and costs the re-sends.
    pub(crate) fn peer_code(&self, sequenced: bool, storage_codes: bool) -> PeerCode {
        match self {
            Self::Broker(BrokerError::StorageRefused { limit }) if storage_codes => {
                storage_code(*limit)
            }
            Self::NotLeading(_) => PeerCode::Unavailable,
            // The forwarder saw a finalize this broker has not, and answers
            // `feature_not_enabled`.
            Self::Broker(BrokerError::RecordHeadersNotEnabled { .. }) => PeerCode::UnsupportedKind,
            // Answered `Unavailable` it would be sent again, and
            // `UnsupportedKind` would be read as an owner too old for the
            // request.
            Self::Broker(err) if sequenced && permanent(err) => PeerCode::StorageFailed,
            Self::Broker(_) => PeerCode::Unavailable,
            // Refused before any entry was appended: safe to retry whether or not
            // the forward carries a producer sequence, and never a storage fault.
            Self::Engine(CommitError::NotAppended { .. }) => PeerCode::Unavailable,
            Self::Engine(CommitError::LeadershipLost { .. }) if sequenced => {
                PeerCode::LeadershipLost
            }
            Self::Engine(CommitError::TooLarge { .. } | CommitError::TooManyRecords { .. }) => {
                PeerCode::TooLarge
            }
            Self::Engine(_) => PeerCode::StorageFailed,
        }
    }
}

/// The code a peer is told a storage refusal by, once the fleet has finalized
/// `storage_refusals`.
pub(crate) fn storage_code(limit: StorageLimit) -> PeerCode {
    match limit {
        StorageLimit::Tenant | StorageLimit::Namespace => PeerCode::StorageQuota,
        StorageLimit::Disk => PeerCode::DiskLow,
    }
}

/// A refusal of a sequence or batch that sending it again cannot change.
fn permanent(err: &BrokerError) -> bool {
    matches!(
        err,
        BrokerError::SequenceGap { .. }
            | BrokerError::UnknownProducer { .. }
            | BrokerError::SequenceExpired { .. }
            | BrokerError::SequenceReused { .. }
            | BrokerError::NotOnEngineStream { .. }
    )
}

#[cfg(test)]
mod tests;
