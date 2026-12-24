//! A head trim on a shard whose engine gives it its offset: a shard on Raft.
//!
//! The checks are the hybrid's, and so are the answers. The trim record is
//! one entry, conditional on landing at `expected` exactly as a conditional
//! publish is, except retention's ([`Broker::propose_trim_below`]), and its
//! floor reaches the replay ring in the entry's turn.
//! See `docs/per-shard-raft.md`, "Head trims".

use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::oneshot;

use super::{TrimOutcome, await_committed, refuse_commit_stream};
use crate::broker::Broker;
use crate::broker::publish::{Expected, HeldTrim};
use crate::broker::shards::StreamHandle;
use crate::broker::subscribe::await_pending_trim;
use crate::durable::StreamLog;
use crate::error::{BrokerError, Result};
use crate::{ProposalCommitted, ProposalFailed, ProposedPublish};

impl Broker {
    /// [`Self::trim_before_at`] for a shard whose engine writes its log.
    ///
    /// Refused with nothing proposed until the node allows Raft trims
    /// ([`Broker::allow_raft_head_trims_when`]), and as the hybrid refuses:
    /// `before` past
    /// `expected` is [`BrokerError::TrimPastTail`], a tail other than
    /// `expected` is [`BrokerError::OffsetMismatch`], and a stream holding
    /// atomic commits is [`BrokerError::TrimOnCommitStream`], or
    /// [`BrokerError::TrimBehindCommit`] while one is in flight. A trim at or
    /// below the current floor writes nothing and answers with the floor.
    ///
    /// Otherwise `propose` is handed one record, the headers, and must
    /// queue it as a trim to `before` that lands only at `expected`, as
    /// [`Self::propose_publish_at`] does. A tail that moved after the check
    /// is caught when the trim is appended: the engine refuses it with
    /// nothing appended, or, as a backstop, stores a blank answered with
    /// `mismatch`. [`ProposedTrim::complete`] answers once the floor is in
    /// the ring.
    #[allow(clippy::too_many_arguments)]
    pub async fn propose_trim_at<F, E>(
        &self,
        handle: &StreamHandle,
        before: u64,
        expected: u64,
        headers: Bytes,
        stalled_after: Duration,
        mismatch: impl FnOnce(u64) -> E + Send + 'static,
        propose: impl FnOnce(u64) -> F,
    ) -> Result<ProposedTrim<E>>
    where
        F: Future<Output = std::result::Result<ProposalCommitted, ProposalFailed<E>>>
            + Send
            + 'static,
        E: Send + 'static,
    {
        let Some(log) = &handle.state.durable else {
            return Err(BrokerError::TrimNeedsDurableStream);
        };
        // A member that predates trim entries refuses one, and replication
        // to it stops there for good.
        if !self.raft_head_trims_allowed() {
            return Err(BrokerError::HeadTrimNotEnabled {
                feature: felix_common::fleet::RAFT_HEAD_TRIM.name(),
            });
        }
        if before > expected {
            return Err(BrokerError::TrimPastTail {
                before,
                offset: expected,
            });
        }
        settle_pending_trims(handle, log).await?;
        // Read in the hybrid's order: the floor only rises, so if the tail
        // is still `expected` after it, the no-op answer held then.
        let floor = log.head_trim().map_or(0, |trim| trim.floor);
        let tail = log.tail_offset().await?;
        if tail != expected {
            return Err(BrokerError::OffsetMismatch { expected, tail });
        }
        if before <= floor {
            return Ok(ProposedTrim {
                handle: handle.clone(),
                deadline: tokio::time::Instant::now() + self.trim_wait,
                step: Step::NoOp { expected },
            });
        }
        refuse_commit_stream(handle, log, expected).await?;
        self.mark_head_trimmed().await?;
        let (applied, applied_rx) = oneshot::channel();
        let expected_at = Expected {
            offset: expected,
            mismatch: Box::new(mismatch),
        };
        let proposed = self.propose(
            handle,
            vec![headers],
            crate::broker::publish::Attribution::default(),
            Some(expected_at),
            Some(HeldTrim { before, applied }),
            None,
            stalled_after,
            propose,
        )?;
        Ok(ProposedTrim {
            handle: handle.clone(),
            deadline: tokio::time::Instant::now() + self.trim_wait,
            step: Step::Proposed {
                before,
                expected,
                proposed,
                applied: applied_rx,
            },
        })
    }
}

impl Broker {
    /// A trim to `before` that is not conditional on the tail, for a
    /// `before` the caller knows is at or below it: retention's cut, a
    /// sealed segment boundary.
    ///
    /// Checked as [`Self::propose_trim_at`] checks, against the tail read
    /// here: `before` past it is [`BrokerError::TrimPastTail`], and a stream
    /// holding atomic commits below it is
    /// refused as [`Self::propose_trim_at`] refuses it. `propose` must queue the trim
    /// with no expected offset. The leader appends the entry after every
    /// entry it holds, so at an index at or past that tail; and a later
    /// leader holds the entry only at the same index, behind the same
    /// entries. The floor is therefore never past the trim's own entry, as
    /// a conditional trim's never is. A commit appended after the check is
    /// at or past the tail, so above the floor.
    pub async fn propose_trim_below<F, E>(
        &self,
        handle: &StreamHandle,
        before: u64,
        headers: Bytes,
        stalled_after: Duration,
        propose: impl FnOnce(u64) -> F,
    ) -> Result<ProposedTrim<E>>
    where
        F: Future<Output = std::result::Result<ProposalCommitted, ProposalFailed<E>>>
            + Send
            + 'static,
        E: Send + 'static,
    {
        let Some(log) = &handle.state.durable else {
            return Err(BrokerError::TrimNeedsDurableStream);
        };
        if !self.raft_head_trims_allowed() {
            return Err(BrokerError::HeadTrimNotEnabled {
                feature: felix_common::fleet::RAFT_HEAD_TRIM.name(),
            });
        }
        settle_pending_trims(handle, log).await?;
        let floor = log.head_trim().map_or(0, |trim| trim.floor);
        let tail = log.tail_offset().await?;
        if before > tail {
            return Err(BrokerError::TrimPastTail {
                before,
                offset: tail,
            });
        }
        if before <= floor {
            return Ok(ProposedTrim {
                handle: handle.clone(),
                deadline: tokio::time::Instant::now() + self.trim_wait,
                step: Step::NoOp { expected: tail },
            });
        }
        refuse_commit_stream(handle, log, tail).await?;
        self.mark_head_trimmed().await?;
        let (applied, applied_rx) = oneshot::channel();
        let proposed = self.propose(
            handle,
            vec![headers],
            crate::broker::publish::Attribution::default(),
            None::<Expected<E>>,
            Some(HeldTrim { before, applied }),
            None,
            stalled_after,
            propose,
        )?;
        Ok(ProposedTrim {
            handle: handle.clone(),
            deadline: tokio::time::Instant::now() + self.trim_wait,
            step: Step::Proposed {
                before,
                expected: tail,
                proposed,
                applied: applied_rx,
            },
        })
    }
}

/// Wait until every trim `log` holds has applied its floor, before the floor
/// is read. A leader answers a trim once a majority holds it, which can be
/// before its own log has synced the entry, and the floor applies only then:
/// read earlier, it would let a trim the client was already told about be
/// overtaken by a lower one.
async fn settle_pending_trims(handle: &StreamHandle, log: &StreamLog) -> Result<()> {
    let (stream, shard) = handle.state.held.shard().unwrap_or_default();
    await_pending_trim(log, None, stream, shard).await
}

/// A trim handed to a shard's engine, on its way to an answer. See
/// [`Broker::propose_trim_at`].
pub struct ProposedTrim<E: Send + 'static> {
    handle: StreamHandle,
    /// One budget for the whole trim, from its proposal: the commit and the
    /// floor reaching the ring share it.
    deadline: tokio::time::Instant,
    step: Step<E>,
}

enum Step<E: Send + 'static> {
    NoOp {
        expected: u64,
    },
    Proposed {
        before: u64,
        expected: u64,
        proposed: ProposedPublish<E>,
        applied: oneshot::Receiver<()>,
    },
}

/// Why a [`ProposedTrim`] was not answered with an outcome.
#[derive(Debug)]
pub enum TrimFailed<E> {
    /// The engine's answer, including the mismatch of a trim it refused
    /// with nothing appended.
    Engine(E),
    /// The broker's: the floor did not reach the ring in time, or the
    /// shard moved before it did. The trim may have landed.
    Broker(BrokerError),
}

impl<E: Send + 'static> ProposedTrim<E> {
    /// Answer `timed_out()` if the engine has not committed the trim
    /// within `timeout`, as [`ProposedPublish::answer_within`] does. The
    /// trim may still land.
    pub fn answer_within(
        self,
        timeout: Duration,
        timed_out: impl FnOnce() -> E + Send + 'static,
    ) -> Self {
        let step = match self.step {
            Step::Proposed {
                before,
                expected,
                proposed,
                applied,
            } => Step::Proposed {
                before,
                expected,
                proposed: proposed.answer_within(
                    timeout.min(
                        self.deadline
                            .saturating_duration_since(tokio::time::Instant::now()),
                    ),
                    timed_out,
                ),
                applied,
            },
            noop => noop,
        };
        Self { step, ..self }
    }

    /// Wait for the trim's commit and for its floor to reach the ring, so
    /// no reader of this broker is served below it after the answer. A
    /// no-op waits for what it stands on to be committed, as on the hybrid.
    pub async fn complete(self) -> std::result::Result<TrimOutcome, TrimFailed<E>> {
        let Some(log) = self.handle.state.durable.as_ref() else {
            return Err(TrimFailed::Broker(BrokerError::TrimNeedsDurableStream));
        };
        let (before, expected, proposed, applied) = match self.step {
            Step::NoOp { expected } => {
                let left = self
                    .deadline
                    .saturating_duration_since(tokio::time::Instant::now());
                await_committed(&self.handle, expected, left)
                    .await
                    .map_err(TrimFailed::Broker)?;
                return Ok(TrimOutcome {
                    offset: None,
                    oldest: log.readable_base(),
                });
            }
            Step::Proposed {
                before,
                expected,
                proposed,
                applied,
            } => (before, expected, proposed, applied),
        };
        let outcome = proposed.complete().await.map_err(TrimFailed::Engine)?;
        let offset = outcome.offsets.map(|(first, _)| first);
        let stood_at = offset.unwrap_or(expected);
        match tokio::time::timeout_at(self.deadline, applied).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                return Err(TrimFailed::Broker(BrokerError::PublishSuperseded {
                    first_offset: stood_at,
                }));
            }
            Err(_) => {
                return Err(TrimFailed::Broker(BrokerError::TrimTimedOut {
                    offset: stood_at,
                }));
            }
        }
        Ok(TrimOutcome {
            offset,
            oldest: log.readable_base().max(before),
        })
    }
}
