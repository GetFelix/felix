//! The publish path: claim offsets and a place in the commit order, make the
//! batch durable, append it to the replay ring, then fan it out.
//!
//! The order is the design. Offsets are consumed before the durability wait so
//! a batch holds its place from the moment it has one, and fanout comes only
//! after the batch is durable.

mod completion;
mod per_record;
mod proposed;

pub use completion::LogDelivery;
pub(crate) use completion::{deliver_from_log, spawn_release};

pub use per_record::{OwedSequences, RECORD_SEQUENCE_WRAP, RecordsClaim};
pub use proposed::{
    Attribution, IdempotentProposal, OwedRecords, ProducerTurn, ProposalCommitted, ProposalFailed,
    ProposedPublish, encoded_stream_entry_bytes,
};
pub(in crate::broker) use proposed::{Expected, HeldCommit, HeldTrim};

use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;

use felix_storage::disk_log::ProducerSequence;
use felix_storage::log::{PayloadDigest, RecordMark};

use super::Broker;
use super::shards::StreamHandle;
use crate::error::{BrokerError, Result};
use crate::stream::Sequenced;
use crate::telemetry::{t_histogram, t_now_if, t_should_sample};
use crate::timings;

impl Broker {
    /// Publish one payload to a single-shard stream.
    ///
    /// Shard 0 by construction: a caller with a routing key resolves the shard
    /// first and uses [`Broker::publish_batch`].
    pub async fn publish(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        payload: Bytes,
    ) -> Result<usize> {
        let payloads = [payload];
        self.publish_batch(tenant_id, namespace, stream, 0, &payloads)
            .await
    }

    /// Publish a batch to one shard, resolving the stream by name.
    pub async fn publish_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        payloads: &[Bytes],
    ) -> Result<usize> {
        let sample = t_should_sample();
        let lookup_start = t_now_if(sample);
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        if let Some(start) = lookup_start {
            let lookup_ns = start.elapsed().as_nanos() as u64;
            timings::record_lookup_ns(lookup_ns);
            t_histogram!("broker_publish_lookup_ns").record(lookup_ns as f64);
        }
        self.publish_batch_to_handle(&handle, payloads).await
    }

    /// Publish a batch through a handle resolved earlier.
    pub async fn publish_batch_to_handle(
        &self,
        handle: &StreamHandle,
        payloads: &[Bytes],
    ) -> Result<usize> {
        Ok(self
            .publish_batch_with_outcome(handle, payloads, None, None)
            .await?
            .subscribers)
    }

    /// Persist, append and fan out one batch, and report the log offsets it
    /// was assigned.
    ///
    /// Same path as [`Self::publish_batch_to_handle`]; the offsets are what a
    /// forwarding broker relays to the requester, which cannot see this log.
    ///
    /// The two phases back to back. A caller that needs the claim ordered
    /// against other publishes while the flushes overlap should call
    /// [`Broker::claim_publish`] and [`Broker::complete_publish`] itself.
    pub async fn publish_batch_with_outcome(
        &self,
        handle: &StreamHandle,
        payloads: &[Bytes],
        publisher: Option<&Bytes>,
        headers: Option<&[Option<Bytes>]>,
    ) -> Result<PublishOutcome> {
        let claimed = self
            .claim_publish(handle, payloads, publisher, headers)
            .await?;
        self.complete_publish(claimed).await
    }

    /// Claim this batch's offsets and its place in the commit order.
    ///
    /// Split out of [`Broker::publish_batch_with_outcome`] so a caller that
    /// must preserve arrival order can do *this* part serially and let the
    /// durability wait overlap. That wait is a device flush under
    /// `FsyncMode::OnCommit` -- hundreds of microseconds against the handful
    /// this costs -- and group commit only has something to coalesce when
    /// several of them are in flight at once (#535).
    ///
    /// Offsets are consumed here, so the order calls return in *is* the order
    /// records land on disk. Complete every claim: dropping one releases its
    /// commit range, but the offsets it consumed stay consumed.
    ///
    /// `publisher` is the principal publishing the batch. Subscribers of an
    /// in-memory stream are told it; a durable stream stores it with each
    /// record only when [`Broker::records_publishers`] says so, and its
    /// subscribers are told only what was stored.
    ///
    /// `headers` is each record's key and headers block (see
    /// `felix_wire::RecordHeaders`), one per payload, or `None` when no record
    /// has one. A durable stream stores them and subscribers are told what was
    /// stored; a broker that does not accept headers refuses the publish with
    /// [`BrokerError::RecordHeadersNotEnabled`] rather than drop them.
    pub async fn claim_publish(
        &self,
        handle: &StreamHandle,
        payloads: &[Bytes],
        publisher: Option<&Bytes>,
        headers: Option<&[Option<Bytes>]>,
    ) -> Result<ClaimedPublish> {
        Ok(self
            .claim(handle, payloads, Append::Plain, publisher, headers)
            .await?
            .expect("a plain append always claims"))
    }

    /// [`Broker::claim_publish`], only if the batch would start at exactly
    /// `expected`: the shard's next offset when it is written.
    ///
    /// The check is made where the offsets are assigned, under the log's
    /// append lock, so of two claims expecting the same offset exactly one is
    /// written. A refusal is [`BrokerError::OffsetMismatch`] with the tail it
    /// was checked against; it writes nothing, consumes no offset and claims
    /// no place in the commit order, so it holds up nothing behind it. A
    /// stream with no log has no offsets to compare, and is refused with
    /// [`BrokerError::ExpectedOffsetNeedsDurableStream`].
    pub async fn claim_publish_at(
        &self,
        handle: &StreamHandle,
        payloads: &[Bytes],
        expected: u64,
        publisher: Option<&Bytes>,
    ) -> Result<ClaimedPublish> {
        if payloads.is_empty() {
            return Err(BrokerError::EmptyConditionalPublish);
        }
        Ok(self
            .claim(handle, payloads, Append::At(expected), publisher, None)
            .await?
            .expect("a conditional append claims or is refused"))
    }

    /// [`Broker::claim_publish_at`] and [`Broker::complete_publish`] back to
    /// back.
    pub async fn publish_batch_at(
        &self,
        handle: &StreamHandle,
        payloads: &[Bytes],
        expected: u64,
        publisher: Option<&Bytes>,
    ) -> Result<PublishOutcome> {
        let claimed = self
            .claim_publish_at(handle, payloads, expected, publisher)
            .await?;
        self.complete_publish(claimed).await
    }

    /// [`Broker::claim_publish`], writing the records as `append` says. `None`
    /// only for [`Append::Continuing`] whose batch is no longer open.
    pub(super) async fn claim(
        &self,
        handle: &StreamHandle,
        payloads: &[Bytes],
        append: Append<'_>,
        publisher: Option<&Bytes>,
        headers: Option<&[Option<Bytes>]>,
    ) -> Result<Option<ClaimedPublish>> {
        if !handle.state.active.load(Ordering::Acquire) {
            return Err(BrokerError::StreamHandleInactive(handle.id()));
        }
        // Its engine gives records their offsets. One taken here would be
        // an entry the group never agreed on.
        handle.state.refuse_on_engine_log(append.what())?;
        let headers = usable_headers(payloads, headers)?;
        // Refused, not dropped: the client would think they were kept. An
        // in-memory stream stores nothing, so it has nothing to gate.
        if headers.is_some() && handle.state.durable.is_some() && !self.records_headers() {
            return Err(BrokerError::RecordHeadersNotEnabled {
                feature: felix_common::fleet::RECORD_HEADERS.name(),
            });
        }
        // Before the offsets are consumed, so a crash cannot leave a record
        // with headers in a directory that does not say so.
        if headers.is_some() && handle.state.durable.is_some() {
            self.mark_headers_stored().await?;
        }

        // What subscribers are told is what replay will find: on a durable
        // stream, only a publisher the log stores.
        let publisher = match handle.state.durable {
            Some(_) => publisher.filter(|_| self.records_publishers()),
            None => publisher,
        };
        let sample = t_should_sample();
        let mut claimed = ClaimedPublish {
            handle: handle.clone(),
            payloads: payloads.to_vec(),
            publisher: publisher.cloned(),
            record_headers: headers.map(Arc::from),
            timestamp_micros: None,
            commit: None,
            trim: None,
            durable: None,
            sample,
        };
        if payloads.is_empty() {
            return Ok(Some(claimed));
        }
        if handle.state.durable.is_none() && append.expected().is_some() {
            return Err(BrokerError::ExpectedOffsetNeedsDurableStream);
        }

        if let Some(durable) = &handle.state.durable {
            let durable_start = t_now_if(sample);
            // Offsets are consumed here. The commit order has to be claimed
            // against them immediately, before the durability wait, because
            // from this point the records exist on disk and everything
            // behind them queues on this range. Claiming it only after a
            // *successful* wait stranded the stream: a failed or cancelled
            // publish abandoned its range, and every later publish waited
            // on a turn that could never arrive. The log claims it where it
            // assigns the offsets, so a publish cancelled before this returns
            // still releases it.
            let order = &handle.state.commit_sequencer;
            // Taken here rather than in the log so live delivery reports the
            // time replay will read back.
            let timestamp_micros = crate::durable::append_time_now();
            claimed.timestamp_micros = Some(timestamp_micros);
            let publishers = match publisher {
                Some(publisher) => vec![Some(publisher.clone()); payloads.len()],
                None => Vec::new(),
            };
            // Before the append, so a trim checked after this refuses.
            let commit =
                matches!(append, Append::Commit { .. }).then(|| handle.state.commits.begin());
            let (pending, turn) = match append {
                Append::Plain => {
                    durable
                        .begin_append(payloads, &publishers, headers, timestamp_micros, order)
                        .await?
                }
                Append::Marked(marks) => {
                    durable
                        .begin_append_marked(
                            payloads,
                            marks,
                            &publishers,
                            headers,
                            timestamp_micros,
                            order,
                        )
                        .await?
                }
                Append::At(expected) => durable
                    .begin_append_if(
                        expected,
                        payloads,
                        &[],
                        &publishers,
                        headers,
                        timestamp_micros,
                        order,
                    )
                    .await?
                    .map_err(|tail| BrokerError::OffsetMismatch { expected, tail })?,
                Append::Commit {
                    record,
                    expected: None,
                } => {
                    durable
                        .begin_append_marked(
                            std::slice::from_ref(record),
                            &[RecordMark::Commit],
                            &publishers,
                            None,
                            timestamp_micros,
                            order,
                        )
                        .await?
                }
                Append::Commit {
                    record,
                    expected: Some(expected),
                } => durable
                    .begin_append_if(
                        expected,
                        std::slice::from_ref(record),
                        &[RecordMark::Commit],
                        &publishers,
                        None,
                        timestamp_micros,
                        order,
                    )
                    .await?
                    .map_err(|tail| BrokerError::OffsetMismatch { expected, tail })?,
                Append::Trim { before, expected } => {
                    // The hybrid's trim record takes its one offset.
                    claimed.trim = Some(crate::stream::TrimRecord {
                        floor: before,
                        taken: 1,
                    });
                    durable
                        .begin_trim_if(
                            expected,
                            before,
                            payloads[0].clone(),
                            timestamp_micros,
                            order,
                        )
                        .await?
                        .map_err(|tail| BrokerError::OffsetMismatch { expected, tail })?
                }
                Append::Continuing {
                    producer_id,
                    sequence,
                } => match durable
                    .continue_batch(
                        producer_id,
                        sequence,
                        payloads,
                        &publishers,
                        headers,
                        timestamp_micros,
                        order,
                    )
                    .await?
                {
                    Some(claimed) => claimed,
                    None => return Ok(None),
                },
            };
            if let Some(commit) = commit {
                commit.landed();
            }
            claimed.durable = Some(ClaimedDurable {
                pending,
                turn,
                durable_start,
            });
        }
        Ok(Some(claimed))
    }

    /// Make a [`ClaimedPublish`] durable, then append and fan it out.
    ///
    /// Safe to run concurrently with other completions on the same stream:
    /// the commit turn claimed in [`Broker::claim_publish`] is what keeps disk
    /// order, cursor order and delivery order in agreement, so overlapping the
    /// flushes does not disturb what anybody observes.
    ///
    /// Cancelling the returned future does not cancel the batch: once its
    /// offsets are claimed its records exist, so the ring append and fanout
    /// finish on a detached task. See `publish/completion.rs`.
    pub async fn complete_publish(&self, claimed: ClaimedPublish) -> Result<PublishOutcome> {
        self.complete_claimed(claimed, None).await
    }

    /// [`Self::complete_publish`], telling `answer` the outcome as soon as
    /// the batch is durable and in the replay ring, before it is handed to
    /// subscribers.
    ///
    /// The publisher's answer then neither waits for nor queues behind the
    /// work of waking every subscriber. Delivery order is unchanged: the batch
    /// keeps its commit turn until its fanout is done, and a later batch
    /// waits for that. The outcome `answer` is given counts no subscribers.
    pub async fn complete_publish_answering(
        &self,
        claimed: ClaimedPublish,
        answer: impl FnOnce(Result<PublishOutcome>),
    ) {
        let send_start = t_now_if(claimed.sample);
        completion::Finisher::new(completion::Completion::new(
            claimed,
            None,
            self.log_capacity,
        ))
        .run_answering(answer)
        .await;
        if let Some(start) = send_start {
            let send_ns = start.elapsed().as_nanos() as u64;
            timings::record_send_ns(send_ns);
            t_histogram!("broker_publish_send_ns").record(send_ns as f64);
        }
    }

    /// [`Self::complete_publish`], telling `ring_applied` once a trim's floor
    /// reaches the ring, which on a `Quorum` stream is after the answer. It is
    /// dropped untold if a reset superseded the trim first.
    pub(super) async fn complete_claimed(
        &self,
        claimed: ClaimedPublish,
        ring_applied: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Result<PublishOutcome> {
        let send_start = t_now_if(claimed.sample);
        let outcome = completion::Finisher::new(completion::Completion::new(
            claimed,
            ring_applied,
            self.log_capacity,
        ))
        .run()
        .await;
        if let Some(start) = send_start {
            let send_ns = start.elapsed().as_nanos() as u64;
            timings::record_send_ns(send_ns);
            t_histogram!("broker_publish_send_ns").record(send_ns as f64);
        }
        outcome
    }

    /// A producer id no other producer of this broker holds.
    ///
    /// Random rather than counted, so ids from two brokers, or from one
    /// broker across a restart, do not collide with each other's sequences.
    pub fn new_producer_id(&self) -> u64 {
        use std::hash::{BuildHasher, Hasher};
        let mut hasher = self.producer_ids.build_hasher();
        hasher.write_u64(
            self.producer_id_counter
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        );
        hasher.write_u128(
            felix_common::clock::system_time()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|since| since.as_nanos())
                .unwrap_or(0),
        );
        // Zero is reserved for "no producer" in places that carry the id
        // beside an optional; never hand it out.
        hasher.finish().max(1)
    }

    /// Publish a batch that is appended once however many times it arrives.
    ///
    /// `sequence` is this producer's count of batches on this shard, from
    /// zero. The next expected is appended; one already appended is answered
    /// with where it landed and nothing is written; a gap, a producer this
    /// shard does not know, or a sequence older than it remembers is refused
    /// with the matching [`BrokerError`], and nothing is written then either.
    ///
    /// A batch under a sequence already held is checked against a digest of
    /// the held batch's payloads; `reuse` says what one that differs gets.
    /// A batch held without a digest (known only from a snapshot written
    /// before digests were kept) is taken to match.
    ///
    /// On a durable stream the log is what knows, so the answer is the same
    /// on any replica that holds the batch. See `stream/producers.rs`.
    pub async fn publish_batch_idempotent(
        &self,
        handle: &StreamHandle,
        producer_id: u64,
        sequence: u64,
        payloads: &[Bytes],
        reuse: SequenceReuse,
    ) -> Result<IdempotentOutcome> {
        let claimed = self
            .claim_batch_idempotent(handle, producer_id, sequence, payloads, reuse, None, None)
            .await?;
        self.complete_idempotent(claimed).await
    }

    /// The ordered half of [`Self::publish_batch_idempotent`]: the sequence
    /// check and, when the batch is new, the append that takes its offsets.
    ///
    /// Once this returns, the log answers the batch's sequence as held, so the
    /// producer's next batch can be checked and claimed without waiting for
    /// this one's flush. [`Self::complete_idempotent`] does the rest, and the
    /// commit sequencer keeps its answer behind every earlier claim's.
    // One parameter per part of a record, as `claim` has.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_batch_idempotent(
        &self,
        handle: &StreamHandle,
        producer_id: u64,
        sequence: u64,
        payloads: &[Bytes],
        reuse: SequenceReuse,
        publisher: Option<&Bytes>,
        headers: Option<&[Option<Bytes>]>,
    ) -> Result<IdempotentClaim> {
        let Some(log) = &handle.state.durable else {
            return self
                .publish_idempotent_in_memory(
                    handle,
                    producer_id,
                    sequence,
                    payloads,
                    reuse,
                    publisher,
                    headers,
                )
                .await
                .map(IdempotentClaim::Done);
        };
        let headers = usable_headers(payloads, headers)?;
        // The turn serialises this producer's batches, so two re-sends of one
        // sequence cannot both find it unwritten. Held across the append for
        // that reason; the log sees the batch the moment it is written.
        let turn = handle.state.producers.serialise(producer_id);
        let _turn = turn.lock().await;
        loop {
            match log.producer_sequence(producer_id, sequence) {
                ProducerSequence::Held {
                    first,
                    last,
                    digest,
                } => {
                    reuse.check(sequence, digest, payloads)?;
                    return Ok(IdempotentClaim::Held {
                        handle: handle.clone(),
                        first,
                        last,
                    });
                }
                ProducerSequence::Unknown if sequence != 0 => {
                    return Err(BrokerError::UnknownProducer { producer_id });
                }
                ProducerSequence::Unknown | ProducerSequence::Next => {
                    let marks: Vec<RecordMark> =
                        RecordMark::for_batch(producer_id, sequence, payloads.len()).collect();
                    let claimed = self
                        .claim(handle, payloads, Append::Marked(&marks), publisher, headers)
                        .await?
                        .expect("a marked append always claims");
                    return Ok(IdempotentClaim::Appended {
                        claimed: Box::new(claimed),
                        offsets: None,
                    });
                }
                // The log holds the start of this batch and nothing after it:
                // its leader stopped partway. Writing the rest finishes it
                // without writing the start twice.
                ProducerSequence::Partial {
                    first,
                    held,
                    len,
                    digest,
                } => {
                    if payloads.len() != len as usize {
                        return Err(BrokerError::SequenceExpired { sequence });
                    }
                    // Finishing a different batch's start with this one's rest
                    // would write a batch nobody sent.
                    reuse.check(sequence, digest, &payloads[..held as usize])?;
                    let append = Append::Continuing {
                        producer_id,
                        sequence,
                    };
                    let Some(claimed) = self
                        .claim(
                            handle,
                            &payloads[held as usize..],
                            append,
                            publisher,
                            headers.map(|headers| &headers[held as usize..]),
                        )
                        .await?
                    else {
                        // Something landed after it since it was classified,
                        // so it can no longer be finished; ask again.
                        continue;
                    };
                    return Ok(IdempotentClaim::Appended {
                        claimed: Box::new(claimed),
                        offsets: Some((first, first + u64::from(len) - 1)),
                    });
                }
                ProducerSequence::Gap { expected } => {
                    return Err(BrokerError::SequenceGap { expected });
                }
                ProducerSequence::Expired | ProducerSequence::Retired => {
                    return Err(BrokerError::SequenceExpired { sequence });
                }
            }
        }
    }

    /// Finish what [`Self::claim_batch_idempotent`] started: wait for the
    /// batch to be as durable as a fresh append would be, and fan it out if
    /// it is new.
    pub async fn complete_idempotent(&self, claimed: IdempotentClaim) -> Result<IdempotentOutcome> {
        match claimed {
            IdempotentClaim::Done(outcome) => Ok(outcome),
            IdempotentClaim::Held {
                handle,
                first,
                last,
            } => {
                // Its writer may have been cancelled before waiting, or be a
                // leader that is gone: vouch for it only once it is as
                // durable here as a fresh append would be.
                if let Some(log) = &handle.state.durable {
                    log.wait_durable(last + 1).await?;
                }
                Ok(IdempotentOutcome {
                    outcome: PublishOutcome {
                        subscribers: 0,
                        offsets: Some((first, last)),
                    },
                    duplicate: true,
                })
            }
            IdempotentClaim::Appended { claimed, offsets } => {
                let outcome = self.complete_publish(*claimed).await?;
                Ok(IdempotentOutcome {
                    outcome: PublishOutcome {
                        subscribers: outcome.subscribers,
                        offsets: offsets.or(outcome.offsets),
                    },
                    duplicate: false,
                })
            }
        }
    }

    /// The same contract for a stream with no log: the sequences are kept in
    /// memory, and last as long as this leader does.
    #[allow(clippy::too_many_arguments)]
    async fn publish_idempotent_in_memory(
        &self,
        handle: &StreamHandle,
        producer_id: u64,
        sequence: u64,
        payloads: &[Bytes],
        reuse: SequenceReuse,
        publisher: Option<&Bytes>,
        headers: Option<&[Option<Bytes>]>,
    ) -> Result<IdempotentOutcome> {
        let producers = &handle.state.producers;
        let turn = producers.turn(producer_id, sequence)?;
        let _turn = turn.lock().await;
        match producers.classify(producer_id, sequence)? {
            Sequenced::Duplicate(outcome, digest) => {
                reuse.check(sequence, Some(digest), payloads)?;
                Ok(IdempotentOutcome {
                    outcome,
                    duplicate: true,
                })
            }
            Sequenced::Append => {
                let digest = PayloadDigest::of(payloads);
                let outcome = self
                    .publish_batch_with_outcome(handle, payloads, publisher, headers)
                    .await?;
                producers.remember(producer_id, sequence, outcome, digest);
                Ok(IdempotentOutcome {
                    outcome,
                    duplicate: false,
                })
            }
        }
    }
}

/// `headers` if it holds a block, else `None`, so a batch where no record has
/// headers is the plain batch. One entry per payload, or it is not a batch's
/// headers at all.
fn usable_headers<'a>(
    payloads: &[Bytes],
    headers: Option<&'a [Option<Bytes>]>,
) -> Result<Option<&'a [Option<Bytes>]>> {
    let Some(headers) = headers.filter(|headers| headers.iter().any(Option::is_some)) else {
        return Ok(None);
    };
    if headers.len() != payloads.len() {
        return Err(BrokerError::Storage(format!(
            "{} header blocks for {} records",
            headers.len(),
            payloads.len()
        )));
    }
    Ok(Some(headers))
}

/// How [`Broker::claim`] writes a batch to a durable log.
pub(super) enum Append<'a> {
    Plain,
    /// Only if the batch starts at exactly this offset.
    At(u64),
    /// With a producer mark per record.
    Marked(&'a [RecordMark]),
    /// One commit record holding the batch's single event, only at
    /// `expected` when there is one.
    Commit {
        record: &'a Bytes,
        expected: Option<u64>,
    },
    /// The rest of a producer batch the log holds the start of.
    Continuing {
        producer_id: u64,
        sequence: u64,
    },
    /// A trim record asking that reads below `before` be refused, its one
    /// payload the caller's headers, only at `expected`.
    Trim {
        before: u64,
        expected: u64,
    },
}

impl Append<'_> {
    /// The kind of write, for refusing it by name.
    fn what(&self) -> &'static str {
        match self {
            Self::Plain => "publishes outside its group",
            Self::At(_) => "conditional publishes",
            Self::Marked(_) | Self::Continuing { .. } => "idempotent publishes",
            Self::Commit { .. } => "atomic commits",
            Self::Trim { .. } => "head trims",
        }
    }

    /// The offset this append must start at, if it is conditional.
    fn expected(&self) -> Option<u64> {
        match self {
            Self::At(expected) => Some(*expected),
            Self::Commit { expected, .. } => *expected,
            Self::Trim { expected, .. } => Some(*expected),
            Self::Plain | Self::Marked(_) | Self::Continuing { .. } => None,
        }
    }
}

/// What a publish did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishOutcome {
    /// Subscribers the batch was enqueued to.
    pub subscribers: usize,
    /// First and last log offset, inclusive. `None` for an ephemeral stream,
    /// which has no log and therefore no offsets to report.
    pub offsets: Option<(u64, u64)>,
}

/// A publish that has consumed its offsets and taken its place in the commit
/// order, but is not yet durable.
///
/// The point of the split is that the first half must be ordered and the second
/// half must not be: claiming is a few microseconds of offset arithmetic, while
/// completing waits on a device flush. Holding a claim does not hold the log --
/// other publishes claim and complete freely around it -- so several
/// completions overlap and group commit has something to coalesce (#535).
///
/// Complete it. Dropping a claim without completing it releases its commit
/// range so later publishes are not stranded, but the offsets it consumed are
/// gone either way; once [`Broker::complete_publish`] has started, the batch
/// finishes even if its caller goes away.
/// An idempotent batch whose sequence has been checked and, if it was new,
/// whose offsets are taken. See [`Broker::claim_batch_idempotent`].
pub enum IdempotentClaim {
    /// Answered already: a stream with no log decides in one step.
    Done(IdempotentOutcome),
    /// The log already holds it at these offsets.
    Held {
        handle: StreamHandle,
        first: u64,
        last: u64,
    },
    /// Appended here; `offsets` overrides the claim's own when the batch
    /// finished one a stopped leader had started.
    Appended {
        claimed: Box<ClaimedPublish>,
        offsets: Option<(u64, u64)>,
    },
}

pub struct ClaimedPublish {
    handle: StreamHandle,
    payloads: Vec<Bytes>,
    /// Who published the batch, as its subscribers are told.
    publisher: Option<Bytes>,
    /// Each record's headers block, as its subscribers are told, when any
    /// record has one.
    record_headers: Option<Arc<[Option<Bytes>]>>,
    /// When a durable batch was appended. `None` on an in-memory stream.
    timestamp_micros: Option<u64>,
    /// A commit's state updates; `payloads` is then its one event.
    commit: Option<Arc<[crate::commit::StateOp]>>,
    /// A trim record; `payloads` is then its headers, which no reader is
    /// given.
    trim: Option<crate::stream::TrimRecord>,
    durable: Option<ClaimedDurable>,
    sample: bool,
}

impl ClaimedPublish {
    /// Carry a commit's state updates to where its event reaches readers.
    pub(super) fn set_commit(&mut self, ops: Arc<[crate::commit::StateOp]>) {
        self.commit = Some(ops);
    }

    /// The first offset this batch consumed, on a durable stream.
    pub fn first_offset(&self) -> Option<u64> {
        self.durable.as_ref().map(|d| d.pending.first_offset())
    }
}

struct ClaimedDurable {
    pending: felix_storage::disk_log::PendingAppend,
    turn: felix_storage::CommitTurn<'static>,
    durable_start: Option<std::time::Instant>,
}

/// What an idempotent publish did: the batch's outcome, and whether that
/// outcome is from this call or from the batch's first arrival.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdempotentOutcome {
    pub outcome: PublishOutcome,
    /// The batch had already been appended; nothing was written this time.
    pub duplicate: bool,
}

/// What an idempotent batch gets when its sequence already holds a batch with
/// different payloads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SequenceReuse {
    /// Refused with [`BrokerError::SequenceReused`], and nothing written.
    Refuse,
    /// Answered as a duplicate of the batch held, and nothing written: its
    /// records are reported written when they are not. Only for a client that
    /// cannot read the refusal, which got this answer before digests existed.
    AnswerDuplicate,
}

impl SequenceReuse {
    /// Refuse `payloads` if asked to and `held`, the digest of the batch
    /// already under `sequence`, says they differ from it.
    fn check(self, sequence: u64, held: Option<PayloadDigest>, payloads: &[Bytes]) -> Result<()> {
        if self == Self::Refuse
            && let Some(held) = held
            && held != PayloadDigest::of(payloads)
        {
            return Err(BrokerError::SequenceReused { sequence });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
