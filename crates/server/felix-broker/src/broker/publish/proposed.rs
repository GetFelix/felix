//! A publish whose offsets the shard's engine gives it: a shard on Raft,
//! where openraft makes each record the next log index.
//!
//! The batch is never read back. The engine writes and commits it, and the
//! records the publisher handed in are what joins the commit hold and is
//! fanned out, in one shared envelope, once the engine says they are
//! committed. A record a later leader cut was never committed, so no
//! subscriber has it. See `docs/per-shard-raft.md`, "Delivering committed
//! records".

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use felix_storage::CommitTurn;
use felix_storage::disk_log::ProducerSequence;
use felix_storage::log::PayloadDigest;
use tokio::sync::oneshot;

use super::completion::release_inline;
use super::{PublishOutcome, SequenceReuse};
use crate::broker::Broker;
use crate::broker::shards::StreamHandle;
use crate::commit::StateOp;
use crate::error::{BrokerError, Result};
use crate::stream::{HeldBatch, TrimRecord};

type Committing<E> =
    Pin<Box<dyn Future<Output = std::result::Result<ProposalCommitted, ProposalFailed<E>>> + Send>>;
type Finishing<E> = Pin<Box<dyn Future<Output = Finished<E>> + Send>>;
type Releasing = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Where a batch's `finish` left it.
struct Finished<E> {
    /// `Err(None)`: the error went to the publisher through the refusal
    /// channel, before the batch's turn.
    outcome: std::result::Result<PublishOutcome, Option<E>>,
    /// The stream whose release the batch started, left to run after the
    /// answer.
    release: Option<StreamHandle>,
    /// A commit's answer waits for this: its state updates in the view.
    in_view: Option<oneshot::Receiver<()>>,
}

impl Broker {
    /// Hand `payloads` to the shard's engine and take the batch's place in
    /// the shard's delivery order.
    ///
    /// `propose` is called once, with the time to stamp every record, while
    /// the place is held. It must queue the batch with the engine before it
    /// returns, because the order of these calls is taken as the order of
    /// the batches' offsets. Its future resolves once the engine has
    /// committed the batch under the leader that wrote it, or to the
    /// engine's error ([`ProposalFailed`]), which delivers nothing. It must
    /// not resolve to an
    /// error while the batch may still commit (a timeout): the batches
    /// behind it would go out while it never did. Bound the publisher's
    /// wait with [`ProposedPublish::answer_within`] instead.
    ///
    /// [`BrokerError::ProposalsStalled`], with `propose` not called, while
    /// the oldest batch the engine has not settled has waited longer than
    /// `stalled_after`.
    ///
    /// The batch is delivered from `payloads` as they are, after every batch
    /// handed over before it. Finish it with [`ProposedPublish::complete`];
    /// one dropped on the way still delivers, on a task of its own, so the
    /// batches behind it are not held up.
    pub fn propose_publish<F, E>(
        &self,
        handle: &StreamHandle,
        payloads: Vec<Bytes>,
        stalled_after: Duration,
        propose: impl FnOnce(u64) -> F,
    ) -> Result<ProposedPublish<E>>
    where
        F: Future<Output = std::result::Result<ProposalCommitted, ProposalFailed<E>>>
            + Send
            + 'static,
        E: Send + 'static,
    {
        self.propose_publish_with(
            handle,
            payloads,
            Attribution::default(),
            stalled_after,
            propose,
        )
    }

    /// [`Self::propose_publish`] for records with a publisher or headers,
    /// as [`Self::admit_attribution`] let them through. They are delivered
    /// with the batch, so `propose` must store the same on every record.
    pub fn propose_publish_with<F, E>(
        &self,
        handle: &StreamHandle,
        payloads: Vec<Bytes>,
        attribution: Attribution,
        stalled_after: Duration,
        propose: impl FnOnce(u64) -> F,
    ) -> Result<ProposedPublish<E>>
    where
        F: Future<Output = std::result::Result<ProposalCommitted, ProposalFailed<E>>>
            + Send
            + 'static,
        E: Send + 'static,
    {
        self.propose(
            handle,
            payloads,
            attribution,
            None,
            None,
            None,
            stalled_after,
            propose,
        )
    }

    /// What a batch on an engine log may store of its publisher and
    /// headers, as the hybrid's [`Self::claim_publish`] decides it: the
    /// publisher only when [`Self::records_publishers`] says so, and
    /// headers refused with [`BrokerError::RecordHeadersNotEnabled`] rather
    /// than dropped. Both also wait for [`Self::allow_raft_record_headers_when`]:
    /// a member that predates them would refuse the entry.
    pub fn admit_attribution(
        &self,
        payloads: &[Bytes],
        attribution: Attribution,
    ) -> Result<Attribution> {
        let Attribution { publisher, headers } = attribution;
        let headers = super::usable_headers(payloads, headers.as_deref())?.map(<[_]>::to_vec);
        let raft = self.raft_record_headers_allowed();
        if headers.is_some() {
            if !self.records_headers() {
                return Err(BrokerError::RecordHeadersNotEnabled {
                    feature: felix_common::fleet::RECORD_HEADERS.name(),
                });
            }
            if !raft {
                return Err(BrokerError::RecordHeadersNotEnabled {
                    feature: felix_common::fleet::RAFT_RECORD_HEADERS.name(),
                });
            }
        }
        Ok(Attribution {
            publisher: publisher.filter(|_| raft && self.records_publishers()),
            headers,
        })
    }

    /// [`Self::propose_publish`] for a conditional publish: one record that
    /// must be written at offset `expected`.
    ///
    /// `propose` must keep the record off any offset other than `expected`.
    /// An engine that refuses it before appending fails it with
    /// [`ProposalFailed::refused`]: it takes no offset and is answered with
    /// that error. One that stores a blank in place of the record commits
    /// it, and [`ProposedPublish::complete`] answers it with `mismatch`
    /// given the offset after the blank. Either way the batch is never
    /// delivered. See `docs/per-shard-raft.md`, "Conditional publishes".
    ///
    /// Several records must land at `expected` and the offsets after it, all
    /// or none: each is a conditional piece naming its place, so a cut
    /// prefix is skipped by every reader (`felix_storage::log::conditional`).
    ///
    /// No record is [`BrokerError::EmptyConditionalPublish`], and more than
    /// one is [`BrokerError::NotOnEngineStream`] until
    /// [`Self::allow_raft_conditional_batches_when`] allows them, with
    /// `propose` not called.
    #[allow(clippy::too_many_arguments)]
    pub fn propose_publish_at<F, E>(
        &self,
        handle: &StreamHandle,
        payload: Vec<Bytes>,
        attribution: Attribution,
        expected: u64,
        stalled_after: Duration,
        mismatch: impl FnOnce(u64) -> E + Send + 'static,
        propose: impl FnOnce(u64) -> F,
    ) -> Result<ProposedPublish<E>>
    where
        F: Future<Output = std::result::Result<ProposalCommitted, ProposalFailed<E>>>
            + Send
            + 'static,
        E: Send + 'static,
    {
        if payload.is_empty() {
            return Err(BrokerError::EmptyConditionalPublish);
        }
        if payload.len() != 1 && !self.raft_conditional_batches_allowed() {
            return Err(BrokerError::NotOnEngineStream {
                what: SEVERAL_CONDITIONAL,
            });
        }
        let expected = Expected {
            offset: expected,
            mismatch: Box::new(mismatch),
        };
        self.propose(
            handle,
            payload,
            attribution,
            Some(expected),
            None,
            None,
            stalled_after,
            propose,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::broker) fn propose<F, E>(
        &self,
        handle: &StreamHandle,
        payloads: Vec<Bytes>,
        attribution: Attribution,
        expected: Option<Expected<E>>,
        trim: Option<HeldTrim>,
        commit: Option<Arc<[StateOp]>>,
        stalled_after: Duration,
        propose: impl FnOnce(u64) -> F,
    ) -> Result<ProposedPublish<E>>
    where
        F: Future<Output = std::result::Result<ProposalCommitted, ProposalFailed<E>>>
            + Send
            + 'static,
        E: Send + 'static,
    {
        let state = &handle.state;
        if !state.active.load(std::sync::atomic::Ordering::Acquire) {
            return Err(BrokerError::StreamHandleInactive(handle.id()));
        }
        if payloads.is_empty() {
            return Ok(ProposedPublish {
                finishing: None,
                releasing: None,
                refusal: None,
                count: 0,
                answer_early: false,
                answer_at: None,
                answer_within: None,
                batch_first: None,
            });
        }
        let timestamp_micros = crate::append_time_now();
        let handed = state
            .proposals
            .hand_over(stalled_after, || {
                Box::pin(propose(timestamp_micros)) as Committing<E>
            })
            .map_err(|waited| BrokerError::ProposalsStalled { waited })?;
        let (refuse, refusal) = oneshot::channel();
        Ok(ProposedPublish {
            releasing: None,
            refusal: Some(refusal),
            count: payloads.len() as u64,
            // Whether the record landed where expected is known from where
            // it was written, but the answer waits for the commit so it is
            // the group's outcome.
            answer_early: handed.answer_early && expected.is_none(),
            answer_at: None,
            finishing: Some(Box::pin(finish(
                handle.clone(),
                payloads,
                attribution,
                timestamp_micros,
                expected,
                trim,
                commit,
                handed.queued,
                handed.turn,
                refuse,
            ))),
            answer_within: None,
            batch_first: None,
        })
    }
}

impl Broker {
    /// `producer_id`'s turn on the stream, for [`Self::propose_idempotent`].
    ///
    /// The future takes its place behind the producer's earlier batches
    /// when it is first polled, so poll it once in the stream's publish
    /// order. The rest of the wait needs no order kept, and holds up no
    /// other producer's batch.
    pub fn producer_turn(
        &self,
        handle: &StreamHandle,
        producer_id: u64,
    ) -> impl Future<Output = ProducerTurn> + Send + 'static {
        let turn = handle.state.producers.serialise(producer_id);
        async move {
            ProducerTurn {
                producer_id,
                _held: turn.lock_owned().await,
            }
        }
    }

    /// [`Self::propose_publish`] for an idempotent producer's batch: the
    /// sequence is checked against the stream's log first, as
    /// [`Self::claim_batch_idempotent`] checks it, and only the producer's
    /// next batch is handed to the engine.
    ///
    /// The log learns a batch when the engine writes it, not when it is
    /// handed over. So the producer's batches take turns: `turn` is the
    /// producer's ([`Self::producer_turn`]), and `propose` is given it and
    /// must drop it once the engine has written the batch to this broker's
    /// log or given up on it, whether or not the future it returns is
    /// polled by then.
    ///
    /// `propose` is also given the records to write ([`OwedRecords`]) and
    /// must store each with the producer's id, the sequence, its place in
    /// the batch and the batch's length.
    ///
    /// A batch the log already holds is [`IdempotentProposal::Held`], with
    /// nothing handed over. Its record may not be committed yet; the
    /// caller answers once it is.
    ///
    /// A new batch of several records is handed over whole, so the engine
    /// admits or refuses it as one write. A leader change can still leave
    /// only its start in the next leader's log; the re-send finishes it, as
    /// below.
    ///
    /// A batch the log holds part of (a leader stopped partway) is never
    /// written again whole. A re-send whose start differs from the records
    /// held is refused with [`BrokerError::SequenceReused`] whatever `reuse`
    /// is, only the records the log does not hold are handed
    /// to `propose`, and the answer's first offset is the start's. When
    /// the log cannot tell what it holds of the batch, the re-send is
    /// refused with [`BrokerError::SequenceExpired`]. See
    /// `docs/per-shard-raft.md`, "Idempotent publishes".
    #[allow(clippy::too_many_arguments)]
    pub fn propose_idempotent<F, E>(
        &self,
        handle: &StreamHandle,
        turn: ProducerTurn,
        sequence: u64,
        mut payloads: Vec<Bytes>,
        mut attribution: Attribution,
        reuse: SequenceReuse,
        stalled_after: Duration,
        propose: impl FnOnce(u64, ProducerTurn, OwedRecords) -> F,
    ) -> Result<IdempotentProposal<E>>
    where
        F: Future<Output = std::result::Result<ProposalCommitted, ProposalFailed<E>>>
            + Send
            + 'static,
        E: Send + 'static,
    {
        let Some(log) = &handle.state.durable else {
            return Err(BrokerError::Storage(
                "an idempotent batch was proposed on a stream with no log".to_string(),
            ));
        };
        let producer_id = turn.producer_id;
        let len = payloads.len();
        let mut position = 0;
        let mut batch_first = None;
        // Asked first: the log's place for the producer does not count a
        // batch it holds only part of, and would call this one new.
        if let Some(unfinished) = log.producer_unfinished(producer_id, sequence) {
            let held = unfinished.held as usize;
            let Some(first) = unfinished.first else {
                return Err(BrokerError::SequenceExpired { sequence });
            };
            if unfinished.len as usize != len || held >= len {
                return Err(BrokerError::SequenceExpired { sequence });
            }
            // Whatever `reuse` says: writing the rest of other payloads
            // after this start would make one batch of two.
            match unfinished.digest {
                Some(start) if start == PayloadDigest::of(&payloads[..held]) => {}
                Some(_) => return Err(BrokerError::SequenceReused { sequence }),
                None => return Err(BrokerError::SequenceExpired { sequence }),
            }
            payloads.drain(..held);
            if let Some(headers) = &mut attribution.headers {
                headers.drain(..held.min(headers.len()));
            }
            // A rest with no block is stored, and so read back, without any.
            if attribution
                .headers
                .as_ref()
                .is_some_and(|headers| headers.iter().all(Option::is_none))
            {
                attribution.headers = None;
            }
            position = unfinished.held;
            batch_first = Some(first);
        } else {
            match log.producer_sequence(producer_id, sequence) {
                ProducerSequence::Held {
                    first,
                    last,
                    digest,
                } => {
                    reuse.check(sequence, digest, &payloads)?;
                    return Ok(IdempotentProposal::Held { first, last });
                }
                ProducerSequence::Unknown if sequence != 0 => {
                    return Err(BrokerError::UnknownProducer { producer_id });
                }
                ProducerSequence::Gap { expected } => {
                    return Err(BrokerError::SequenceGap { expected });
                }
                // An open batch is unfinished, and the producer's turn
                // keeps one from opening between the two looks.
                ProducerSequence::Expired | ProducerSequence::Partial { .. } => {
                    return Err(BrokerError::SequenceExpired { sequence });
                }
                ProducerSequence::Retired => {
                    return Err(BrokerError::SequenceExpired { sequence });
                }
                ProducerSequence::Unknown | ProducerSequence::Next => {}
            }
        }
        let owed = OwedRecords {
            payloads: payloads.clone(),
            headers: attribution.headers.clone(),
            position,
            len: len as u32,
        };
        let mut proposed = self.propose_publish_with(
            handle,
            payloads,
            attribution,
            stalled_after,
            |timestamp_micros| propose(timestamp_micros, turn, owed),
        )?;
        proposed.batch_first = batch_first;
        Ok(IdempotentProposal::Proposed(proposed))
    }
}

/// The records [`Broker::propose_idempotent`] hands to the engine: a whole
/// batch, or the rest of one the log holds the start of.
pub struct OwedRecords {
    pub payloads: Vec<Bytes>,
    /// Each record's headers block, when any has one.
    pub headers: Option<Vec<Option<Bytes>>>,
    /// The first record's place in the producer's batch. Zero for a whole
    /// batch.
    pub position: u32,
    /// Records in the producer's whole batch.
    pub len: u32,
}

/// A batch's publisher and each record's key and headers block, for a
/// shard whose engine stores them in its own entries.
#[derive(Debug, Clone, Default)]
pub struct Attribution {
    pub publisher: Option<Bytes>,
    /// One per record when set.
    pub headers: Option<Vec<Option<Bytes>>>,
}

/// What [`Broker::propose_publish_at`] refuses.
const SEVERAL_CONDITIONAL: &str = "conditional publishes of more than one record";

/// The offset a conditional publish must land at, and its answer when it
/// does not.
pub(in crate::broker) struct Expected<E> {
    pub(in crate::broker) offset: u64,
    pub(in crate::broker) mismatch: Box<dyn FnOnce(u64) -> E + Send>,
}

/// A producer's turn on a stream. While it is held, no other batch of the
/// producer is checked against the log. See [`Broker::propose_idempotent`].
pub struct ProducerTurn {
    producer_id: u64,
    _held: tokio::sync::OwnedMutexGuard<()>,
}

impl ProducerTurn {
    pub fn producer_id(&self) -> u64 {
        self.producer_id
    }
}

/// What [`Broker::propose_idempotent`] did with a batch.
#[must_use = "a proposed publish reports its outcome only through `complete`"]
pub enum IdempotentProposal<E: Send + 'static> {
    /// The log already holds the batch at these offsets, inclusive. Nothing
    /// was handed to the engine.
    Held { first: u64, last: u64 },
    /// The batch had no records (Kafka admits one). Nothing was handed to
    /// the engine and the producer's state is unchanged.
    Empty,
    /// The batch was new and is on its way.
    Proposed(ProposedPublish<E>),
}

/// Where an engine committed a proposed batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProposalCommitted {
    /// The batch's first offset, `end` when it took none: past the
    /// offset-rule marker a trim takes none, so `end` less the batch's
    /// record count is not where it starts.
    pub first: u64,
    /// One past the batch's last offset.
    pub end: u64,
    /// How many offsets just below the batch hold no record (a leader's
    /// blank entry, a membership change). Subscribers are told they were
    /// skipped, so the jump is not read as a drop.
    pub skipped_before: u64,
}

/// An engine gave up on a batch it was handed.
#[derive(Debug)]
pub struct ProposalFailed<E> {
    pub error: E,
    /// One past the batch's last offset, if the engine wrote it. The batch
    /// may still commit, so readers resuming here start above it and read
    /// it from the log.
    pub written_end: Option<u64>,
    /// The engine refused the batch before writing any of it, so none of it
    /// can commit. Its publisher is answered at once, not at its turn.
    pub refused: bool,
}

impl<E> ProposalFailed<E> {
    /// No record of the batch is known written. It may still be.
    pub fn unwritten(error: E) -> Self {
        Self {
            error,
            written_end: None,
            refused: false,
        }
    }

    /// The engine refused the batch before writing any of it.
    pub fn refused(error: E) -> Self {
        Self {
            error,
            written_end: None,
            refused: true,
        }
    }

    /// The engine wrote the batch up to `end` and cannot say it committed.
    pub fn written(error: E, end: u64) -> Self {
        Self {
            error,
            written_end: Some(end),
            refused: false,
        }
    }
}

/// A batch handed to the shard's engine, on its way to its subscribers.
///
/// Dropped before [`Self::complete`] finishes, the rest runs on a task of
/// its own.
#[must_use = "a proposed publish reports its outcome only through `complete`"]
pub struct ProposedPublish<E: Send + 'static> {
    finishing: Option<Finishing<E>>,
    /// The stream's release, which the batch started and its answer did not
    /// wait for. Run by `complete_then`, or on a task.
    releasing: Option<Releasing>,
    /// Sent the engine's refusal of a batch it wrote none of.
    refusal: Option<oneshot::Receiver<E>>,
    /// How many records the batch holds.
    count: u64,
    /// The stream had little enough waiting for a commit when this batch
    /// was handed over for [`Self::answer_at`] to apply.
    answer_early: bool,
    answer_at: Option<oneshot::Receiver<u64>>,
    answer_within: Option<AnswerWithin<E>>,
    /// Where the batch starts when these records are only the rest of it:
    /// the first offset of the start an earlier leader wrote.
    pub(super) batch_first: Option<u64>,
}

type AnswerWithin<E> = (Duration, Box<dyn FnOnce() -> E + Send>);

impl<E: Send + 'static> ProposedPublish<E> {
    /// Answer [`Self::complete`] as soon as `written` is sent the batch's
    /// end (one past its last offset), without waiting for the commit: an
    /// acknowledgement on the leader's own log. Delivery does not move. The
    /// batch still goes out only once the engine commits it, in its place,
    /// and not at all if the engine gives up on it, though its publisher
    /// was answered. A sender dropped unsent leaves the answer at the
    /// commit.
    ///
    /// The answer also stays at the commit when the stream already had
    /// [`crate::ANSWERED_AHEAD`] batches waiting for theirs at the hand-over, or
    /// its oldest had waited a quarter of `stalled_after`. A publisher that
    /// outruns the engine's commits is then slowed to their pace, instead
    /// of piling batches up until `propose_publish` refuses the next.
    pub fn answer_at(mut self, written: oneshot::Receiver<u64>) -> Self {
        if self.answer_early {
            self.answer_at = Some(written);
        }
        self
    }

    /// Answer [`Self::complete`] with `timed_out` if the batch is not
    /// committed within `timeout`. The batch keeps its place and is still
    /// delivered if it commits.
    pub fn answer_within(
        mut self,
        timeout: Duration,
        timed_out: impl FnOnce() -> E + Send + 'static,
    ) -> Self {
        self.answer_within = Some((timeout, Box::new(timed_out)));
        self
    }

    /// Undo [`Self::answer_within`]: the caller bounds its own wait for the
    /// answer and arms no timer here for it.
    pub fn without_deadline(mut self) -> Self {
        self.answer_within = None;
        self
    }

    /// Wait until the batch is committed and queued for delivery behind
    /// every batch handed over before it, not for its fanout, or until
    /// [`Self::answer_at`] says it may be answered. Reports its offsets and
    /// no subscribers. The offsets of a batch finished
    /// after a leader stopped partway run from the start's first record to
    /// the last one written now, and are not one run: other records lie
    /// between its pieces.
    pub async fn complete(mut self) -> std::result::Result<PublishOutcome, E> {
        self.answer().await
    }

    /// [`Self::complete`], handing the answer to `answered` as soon as it
    /// is known, then finishing the batch on this task, its fanout included
    /// when nothing else was held. [`Self::complete`] leaves that to a task
    /// spawned for it, one more wakeup per publish. Under
    /// [`Self::answer_within`], a batch answered before it is committed is
    /// finished on a task instead, so this returns with the answer.
    pub async fn complete_then(
        mut self,
        answered: impl FnOnce(std::result::Result<PublishOutcome, E>),
    ) {
        let bounded = self.answer_within.is_some();
        answered(self.answer().await);
        // A caller that bounded its wait is not held past it by a commit
        // still to come: `Drop` finishes the batch on a task.
        if bounded && self.finishing.is_some() {
            return;
        }
        // Each is left in place while it runs: dropped part way, `Drop`
        // hands it to a task, since a release cut short ends the stream's
        // delivery.
        if let Some(finishing) = self.finishing.as_mut() {
            let finished = finishing.await;
            self.finishing = None;
            self.releasing = finished.release.map(releasing);
        }
        if let Some(releasing) = self.releasing.as_mut() {
            releasing.await;
            self.releasing = None;
        }
    }

    async fn answer(&mut self) -> std::result::Result<PublishOutcome, E> {
        if self.finishing.is_none() {
            return Ok(PublishOutcome {
                subscribers: 0,
                offsets: None,
            });
        }
        let count = self.count;
        let written = self.answer_at.take();
        // The batch's offsets, if the engine says it may be answered where
        // it was written.
        let written = async move {
            let end = written?.await.ok()?;
            Some((end.checked_sub(count)?, end - 1))
        };
        let mut refusal = self.refusal.take();
        let finishing_slot = &mut self.finishing;
        let release_slot = &mut self.releasing;
        let answered = async {
            let refused = async {
                match refusal.as_mut() {
                    Some(refusal) => refusal.await.ok(),
                    None => None,
                }
            };
            let done = tokio::select! {
                biased;
                // First: this is what sends `written` and the refusal, and a
                // commit that is already known wins.
                done = finishing_slot.as_mut().expect("checked above") => done,
                Some(offsets) = written => return Err(Early::Written(offsets)),
                // Held no offset, so nothing waits on its answer: the turn
                // is still taken behind the earlier batches, on a task.
                Some(error) = refused => return Err(Early::Refused(error)),
            };
            // Cleared with the release moved into its slot, in one step: a
            // drop while the view applies must neither poll the finished
            // `finishing` again nor lose the release.
            *finishing_slot = None;
            *release_slot = done.release.map(releasing);
            if let Some(in_view) = done.in_view {
                in_view_driving(in_view, release_slot).await;
            }
            Ok(done.outcome)
        };
        let answered = match self.answer_within.take() {
            None => answered.await,
            Some((timeout, timed_out)) => {
                #[cfg(any(test, feature = "test-support"))]
                crate::timer_probe::note_armed();
                let answered = tokio::time::timeout(timeout, answered).await;
                match answered {
                    Ok(answered) => answered,
                    // `Drop` finishes the batch on a task.
                    Err(_) => return Err(timed_out()),
                }
            }
        };
        let batch_first = self.batch_first;
        let outcome = match answered {
            Ok(outcome) => outcome.map_err(|error| {
                error
                    .or_else(|| refusal.and_then(|mut refusal| refusal.try_recv().ok()))
                    .expect("a refusal sent is held until received")
            }),
            // Not committed yet. `Drop` runs the rest on a task.
            Err(Early::Written(offsets)) => Ok(PublishOutcome {
                subscribers: 0,
                offsets: Some(offsets),
            }),
            Err(Early::Refused(error)) => Err(error),
        };
        outcome.map(|mut outcome| {
            if let (Some(first), Some((_, last))) = (batch_first, outcome.offsets) {
                outcome.offsets = Some((first, last));
            }
            outcome
        })
    }
}

/// How [`ProposedPublish::complete`] was answered before the batch's turn.
enum Early<E> {
    Written((u64, u64)),
    Refused(E),
}

impl<E: Send + 'static> Drop for ProposedPublish<E> {
    fn drop(&mut self) {
        if self.finishing.is_none() && self.releasing.is_none() {
            return;
        }
        // Outside a runtime the process is going down, and nothing is left
        // to deliver to.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let releasing = self.releasing.take();
        let finishing = self.finishing.take();
        // A pending release always runs, exactly once.
        runtime.spawn(async move {
            if let Some(finishing) = finishing
                && let Some(handle) = finishing.await.release
            {
                release_inline(&handle).await;
            }
            if let Some(releasing) = releasing {
                releasing.await;
            }
        });
    }
}

/// The release a finished batch started, to run after its answer.
fn releasing(handle: StreamHandle) -> Releasing {
    Box::pin(async move { release_inline(&handle).await })
}

/// Wait for a commit's state updates to reach the view, driving the
/// release its batch started meanwhile, since that release is what appends
/// it. Returns once the batch is appended: the release yields there, and
/// the rest of it runs after the answer.
async fn in_view_driving(mut in_view: oneshot::Receiver<()>, release: &mut Option<Releasing>) {
    if let Some(running) = release.as_mut() {
        let ended = tokio::select! {
            biased;
            _ = &mut in_view => return,
            () = running => true,
        };
        if ended {
            *release = None;
        }
    }
    let _ = in_view.await;
}

/// Wait for the commit, then for the turn of the batch handed over before
/// this one, and join the hold. The turn is released however this ends.
///
/// A batch the engine gave up on still takes its turn, as a gap: its
/// records may have committed, so the replay ring restarts above it and a
/// reader resuming below it reads the log, never a ring that skips it. One
/// it refused before appending any of it takes its turn holding nothing.
/// A trim's floor, and who is told once it reaches the ring.
pub(in crate::broker) struct HeldTrim {
    pub(in crate::broker) before: u64,
    pub(in crate::broker) applied: oneshot::Sender<()>,
}

#[allow(clippy::too_many_arguments)]
async fn finish<E>(
    handle: StreamHandle,
    payloads: Vec<Bytes>,
    attribution: Attribution,
    timestamp_micros: u64,
    expected: Option<Expected<E>>,
    trim: Option<HeldTrim>,
    commit: Option<Arc<[StateOp]>>,
    committed: Committing<E>,
    turn: CommitTurn<'static>,
    refuse: oneshot::Sender<E>,
) -> Finished<E> {
    // A refusal is answered before the turn: the batch took no offset, so
    // an earlier batch that never settles must not hold it. The turn below
    // is still taken, so the hold and the settle order are unchanged.
    let committed = committed.await.map_err(|failed| ProposalFailed {
        error: match failed.refused {
            true => refuse.send(failed.error).err(),
            false => Some(failed.error),
        },
        written_end: failed.written_end,
        refused: failed.refused,
    });
    let count = payloads.len() as u64;
    // Where the engine says the batch starts. It took at most one offset
    // per record.
    let first_offset = match &committed {
        Ok(at) if at.first <= at.end && at.end - at.first <= count => Some(at.first),
        _ => None,
    };
    // Off its offset, the leader's log stored a blank, which followers copy.
    // Its outcome is known, so it is held as a blank, not a gap: nothing is
    // sent and the replay ring stays.
    let missed = match (&committed, &expected) {
        (Ok(at), Some(expected)) if first_offset != Some(expected.offset) => Some(at.end),
        _ => None,
    };
    if let (Ok(at), None) = (&committed, first_offset) {
        tracing::error!(
            first = at.first,
            end = at.end,
            count,
            "an engine's committed batch does not fit its records"
        );
    }
    // Never reset, so a wait cannot be refused.
    let _ = turn.wait().await;
    let state = &handle.state;
    // A commit is answered once its state updates are in the view, so the
    // writer's next state read has them. Dropped unsent if a reset took the
    // view, which a read then rebuilds from the log.
    let (mut applied, in_view) = match commit {
        Some(_) => {
            let (applied, in_view) = oneshot::channel();
            (Some(applied), Some(in_view))
        }
        None => (None, None),
    };
    let batch = match (&committed, first_offset) {
        // Past the offset-rule marker a blank takes no offset, so it holds
        // and moves nothing, as a refused batch does.
        (Ok(at), Some(first_offset)) if missed.is_some() => match at.end - first_offset {
            0 => HeldBatch::refused(),
            taken => HeldBatch::blank(first_offset, taken),
        },
        (Ok(at), Some(first_offset)) if let Some(trim) = trim => HeldBatch {
            payloads,
            first_offset,
            trim: Some(TrimRecord {
                floor: trim.before,
                taken: at.end - first_offset,
            }),
            ring_applied: Some(trim.applied),
            skipped_before: at.skipped_before,
            gap: false,
            ..HeldBatch::gap(None)
        },
        (Ok(at), Some(first_offset)) => HeldBatch {
            payloads,
            publisher: attribution.publisher,
            record_headers: attribution.headers.map(Into::into),
            timestamp_micros: Some(timestamp_micros),
            first_offset,
            commit,
            trim: None,
            ring_applied: applied.take(),
            skipped_before: at.skipped_before,
            skip_reason: felix_wire::SkipReason::Removed,
            gap: false,
            gap_end: None,
            blanks: 0,
            refused: false,
        },
        // Refused before anything was appended: no offset to hold, and no
        // record a resuming reader could miss in the ring.
        (Err(failed), _) if failed.refused && failed.written_end.is_none() => HeldBatch::refused(),
        (Err(failed), _) => HeldBatch::gap(failed.written_end),
        (Ok(at), None) => HeldBatch::gap(Some(at.end)),
    };
    // Any other batch never reaches the view: the wait ends at once.
    drop(applied);
    // Every batch joins the hold, whose one release appends and fans out in
    // offset order, so the turn goes without waiting on the fanout. Joined
    // before it settles: a pass over the log checks the order and then the
    // hold, and must find the batch in one of them.
    // Waited for with the turn held, so the batches behind wait too, as
    // they did when the fanout ran under the turn.
    state.held.room().await;
    let start = state.held.push(batch);
    state.proposals.settled();
    drop(turn);
    let outcome = match (committed, missed, expected) {
        (Err(failed), _, _) => Err(failed.error),
        (Ok(_), Some(tail), Some(expected)) => Err(Some((expected.mismatch)(tail))),
        (Ok(_), _, _) => Ok(PublishOutcome {
            subscribers: 0,
            offsets: first_offset.map(|first| (first, first + count - 1)),
        }),
    };
    // Nothing else was held, so the publisher's task releases the batch
    // once it is answered, rather than wake a task for it.
    Finished {
        in_view: in_view.filter(|_| outcome.is_ok()),
        outcome,
        release: start.then_some(handle),
    }
}

#[cfg(test)]
mod tests;
