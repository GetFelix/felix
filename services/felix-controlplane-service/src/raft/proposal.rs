//! Getting a command committed from any member: bounded retries, forwarding
//! to the leader, and the leader's clock in place of the proposer's.
use std::time::Duration;

use anyhow::{Context, Result};

use super::types::{Command, TypeConfig};
use super::{NodeId, RaftHandle};

/// A proposal ran out its write budget: no leader, or no quorum, answered in
/// time. The outcome is unknown rather than failed — it may still commit — so
/// callers report it as retryable, and a retry can meet its own earlier write.
#[derive(Debug, thiserror::Error)]
#[error("raft write: not committed within {budget:?} (no leader, or quorum lost): {last}")]
pub struct NoQuorum {
    budget: Duration,
    last: String,
}

impl NoQuorum {
    pub(super) fn new(budget: Duration, last: &anyhow::Error) -> Self {
        Self {
            budget,
            last: format!("{last:#}"),
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self::new(Duration::from_secs(1), &anyhow::anyhow!("no leader"))
    }
}

/// What one attempt does with a command.
pub(super) enum Proposal {
    /// Append these bytes.
    Append(Vec<u8>),
    /// Refused before the log: answer this without appending.
    Answer(Vec<u8>),
    /// Send the command to the leader rather than writing it here.
    Forward,
}

/// Each attempt is capped well below the whole budget: a single hung hop
/// (a forward to a leader that is frozen, not dead, so its socket accepts
/// and then stalls) must not consume every retry the budget was meant to
/// fund. The chaos suite's freeze fault found exactly that.
const ATTEMPT_CAP: Duration = Duration::from_secs(2);

impl RaftHandle {
    /// Propose one command and wait until it is committed and applied;
    /// returns the state machine's response.
    ///
    /// Works from any member: a follower forwards the bytes to the leader it
    /// knows, and an instance caught mid-election retries briefly before
    /// giving up. The bound matters — a caller must get "no leader" as an
    /// error it can surface, not an indefinite hang inside the seam.
    pub async fn write(&self, command: Vec<u8>) -> Result<Vec<u8>> {
        self.write_with(command, None).await
    }

    /// [`Self::write`] for a command whose level this member confirmed as
    /// leader of `term`. Appended in that term, it is settled at `level`
    /// rather than paying a second read-index; otherwise as any write.
    pub(crate) async fn write_at_level(
        &self,
        command: Vec<u8>,
        term: u64,
        level: u16,
    ) -> Result<Vec<u8>> {
        self.write_with(command, Some((term, level))).await
    }

    async fn write_with(
        &self,
        command: Vec<u8>,
        mut confirmed: Option<(u64, u16)>,
    ) -> Result<Vec<u8>> {
        const RETRY_DELAY: Duration = Duration::from_millis(250);
        let deadline = tokio::time::Instant::now() + self.write_timeout;

        // One id for this write, stamped before the first attempt and carried
        // by every retry. A timed-out attempt does not mean the proposal
        // failed -- it means no answer arrived in time -- so a retry may be
        // re-proposing a command that committed. The id is what lets the state
        // machine answer the retry with the original response instead of the
        // conflict its post-commit state would otherwise produce (#529).
        //
        // Stamped here rather than per attempt, and never restamped: a fresh
        // id on each retry is indistinguishable from a fresh command.
        let command = crate::store::raft::command::stamp_request_id(
            &command,
            &uuid::Uuid::new_v4().to_string(),
        )
        .unwrap_or(command);

        let mut last_refusal = None;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                // The counter to alert on: a proposal ran out its whole
                // budget, which means no leader or no quorum.
                metrics::counter!("felix_meta_raft_write_timeouts_total").increment(1);
                let last = last_refusal
                    .unwrap_or_else(|| anyhow::anyhow!("no quorum committed the proposal"));
                return Err(anyhow::Error::new(NoQuorum::new(self.write_timeout, &last)));
            }
            let attempt = remaining.min(ATTEMPT_CAP);
            // Bounded per attempt too: a leader that lost quorum queues
            // proposals forever, and that must become this instance's error,
            // not its hang.
            let proposal = match self
                .proposal_bytes(&command, attempt, confirmed.take())
                .await
            {
                Proposal::Append(bytes) => bytes,
                Proposal::Answer(bytes) => return Ok(bytes),
                Proposal::Forward => {
                    match self.known_leader() {
                        (Some(leader), recorded) if leader != self.id => {
                            match self.peer_url(Some(leader), recorded.as_deref()) {
                                Some(base) => {
                                    match self.forward_to(leader, &base, &command, attempt).await {
                                        Ok(bytes) => {
                                            metrics::counter!(
                                                "felix_meta_raft_forwarded_proposals_total"
                                            )
                                            .increment(1);
                                            return Ok(bytes);
                                        }
                                        Err(fwd_err) => last_refusal = Some(fwd_err),
                                    }
                                }
                                None => {
                                    last_refusal =
                                        Some(anyhow::anyhow!("no address for raft leader {leader}"))
                                }
                            }
                        }
                        // No leader known yet, or this member just became it:
                        // the next attempt settles here.
                        _ => last_refusal = Some(anyhow::anyhow!("no raft leader is known")),
                    }
                    tokio::time::sleep(RETRY_DELAY.min(remaining)).await;
                    continue;
                }
            };
            match tokio::time::timeout(attempt, self.raft.client_write(Command(proposal))).await {
                Err(_) => {
                    last_refusal = Some(anyhow::anyhow!("proposal not committed in time"));
                    continue;
                }
                Ok(Ok(response)) => return Ok(response.data),
                Ok(Err(err)) => match self.forward_target(&err) {
                    Some((leader, base)) => {
                        match self.forward_to(leader, &base, &command, attempt).await {
                            Ok(bytes) => {
                                // The counter that says the load balancer keeps
                                // handing writes to followers — informational,
                                // since forwarding is correct, just one hop more.
                                metrics::counter!("felix_meta_raft_forwarded_proposals_total")
                                    .increment(1);
                                return Ok(bytes);
                            }
                            // The leader we were told about may itself have just
                            // lost leadership; loop and re-ask.
                            Err(fwd_err) => last_refusal = Some(fwd_err),
                        }
                    }
                    None => last_refusal = Some(anyhow::anyhow!(err.to_string())),
                },
            }
            tokio::time::sleep(RETRY_DELAY.min(remaining)).await;
        }
    }

    /// Append `command` on this member as leader of `term`, or not at all.
    /// `Ok(None)` when this member does not lead `term` when the entry is
    /// appended. Never forwarded and never retried: a decision this leader
    /// made from its own view must not be forwarded to another leader, and
    /// a retry could land in a later term. An entry appended here can still
    /// be committed by the next leader that holds it.
    pub(crate) async fn write_as_leader_of(
        &self,
        term: u64,
        command: Vec<u8>,
    ) -> Result<Option<Vec<u8>>> {
        let command = crate::store::raft::command::stamp_request_id(
            &command,
            &uuid::Uuid::new_v4().to_string(),
        )
        .unwrap_or(command);
        let proposal = match self.proposal_bytes(&command, ATTEMPT_CAP, None).await {
            Proposal::Append(bytes) => bytes,
            Proposal::Answer(bytes) => return Ok(Some(bytes)),
            Proposal::Forward => return Ok(None),
        };
        if !self.is_leader() || self.current_term() != term {
            return Ok(None);
        }
        // The core checks the term again when it appends: this member can
        // lose `term` and win a later one between the check above and then.
        let written = async {
            use futures_util::TryStreamExt;
            let mut results = self
                .raft
                .client_write_many(
                    [Command(proposal)],
                    openraft::raft::WriteOption::expect_leader(term),
                )
                .await?;
            results.try_next().await
        };
        match tokio::time::timeout(self.write_timeout, written).await {
            Err(_) => Err(anyhow::Error::new(NoQuorum::new(
                self.write_timeout,
                &anyhow::anyhow!("proposal not committed in time"),
            ))),
            Ok(Ok(Some(Ok(response)))) => Ok(Some(response.response)),
            Ok(Ok(Some(Err(openraft::errors::ClientWriteError::ForwardToLeader(_))))) => Ok(None),
            // Discarded on a leader change: a later leader holding the entry
            // may still commit it, so the outcome is unknown, as on a timeout.
            Ok(Ok(Some(Err(err @ openraft::errors::ClientWriteError::LogEntryDiscarded(_))))) => {
                Err(anyhow::Error::new(NoQuorum::new(
                    self.write_timeout,
                    &anyhow::anyhow!(err.to_string()),
                )))
            }
            Ok(Ok(Some(Err(err)))) => Err(anyhow::anyhow!(err.to_string())),
            Ok(Ok(None)) => Err(anyhow::anyhow!("raft core answered no result")),
            Ok(Err(err)) => Err(anyhow::anyhow!(err.to_string())),
        }
    }

    /// What to append, with the leader's clock in place of the proposer's.
    ///
    /// A clock inside a command has to be the leader's when it will later be
    /// compared against a reading taken on the leader, and this is the only
    /// place that knows which instance that is. `client_write` succeeds on
    /// the leader alone, so stamping right before it is stamping at the
    /// moment of acceptance.
    ///
    /// `command` itself is left alone. If this instance turns out to be
    /// deposed between the check and the write, what gets forwarded carries
    /// no reading of ours and the real leader stamps its own.
    ///
    /// Level-dependent fields are settled here too
    /// ([`AppStateMachine::settle_for_level`]): a proposal can arrive as raw
    /// bytes through the peer route, past every check the store makes. Such a
    /// command is never appended unsettled. Off the leader it is forwarded
    /// instead of written, because this member could win an election between
    /// the check and `client_write` and append it as sent.
    ///
    /// `confirmed` is a level this member confirmed as leader of a term; it
    /// stands in for the read-index while that term lasts.
    pub(super) async fn proposal_bytes(
        &self,
        command: &[u8],
        within: Duration,
        confirmed: Option<(u64, u16)>,
    ) -> Proposal {
        let depends_on_level = self.app.depends_on_level(command);
        if !self.is_leader() {
            return if depends_on_level {
                Proposal::Forward
            } else {
                Proposal::Append(command.to_vec())
            };
        }
        let stamped = self.app.restamp(command, crate::clock::now_millis());
        let command = stamped.as_deref().unwrap_or(command);
        if !depends_on_level {
            return Proposal::Append(command.to_vec());
        }
        let level = match confirmed {
            Some((term, level)) if self.current_term() == term => level,
            // Not confirmed as leader of this term: the next attempt finds
            // out who is.
            _ => match self.proposal_level(within).await {
                Ok(level) => level,
                Err(_) => return Proposal::Forward,
            },
        };
        match self.app.settle_for_level(command, level) {
            Ok(Some(settled)) => Proposal::Append(settled),
            Ok(None) => Proposal::Append(command.to_vec()),
            Err(answer) => Proposal::Answer(answer),
        }
    }

    async fn forward_to(
        &self,
        leader: NodeId,
        base: &str,
        command: &[u8],
        budget: Duration,
    ) -> Result<Vec<u8>> {
        let response = self
            .forward
            .to(leader)?
            .post(format!("{base}{}", super::peer_route("propose")))
            .timeout(budget)
            .body(command.to_vec())
            .send()
            .await
            .context("forward proposal")?;
        if !response.status().is_success() {
            let status = response.status();
            let detail = response.text().await.unwrap_or_default();
            anyhow::bail!("leader refused forwarded proposal: {status} {detail}");
        }
        Ok(response
            .bytes()
            .await
            .context("read forwarded response")?
            .to_vec())
    }

    /// Where a refused proposal should go instead, when the refusal says.
    /// Where to forward a refused proposal: the leader and its peer address,
    /// when the refusal names both. Without an id there is no member to
    /// check the leader's certificate against, so nothing is forwarded.
    ///
    /// A leader that cannot confirm a recent quorum refuses too, and names
    /// no one. That proposal is tried again here, inside the write deadline.
    pub(super) fn forward_target(
        &self,
        err: &openraft::errors::RaftError<
            TypeConfig,
            openraft::errors::ClientWriteError<TypeConfig>,
        >,
    ) -> Option<(NodeId, String)> {
        if let openraft::errors::RaftError::APIError(
            openraft::errors::ClientWriteError::ForwardToLeader(forward),
        ) = err
        {
            let leader = forward.leader_id?;
            let base = self.peer_url(
                Some(leader),
                forward.leader_node.as_ref().map(|node| node.addr.as_str()),
            )?;
            Some((leader, base))
        } else {
            None
        }
    }
}
