//! How a [`super::Client`] paces its retries, and what it does after
//! each kind of failure.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use felix_wire::{ErrorCode, RetryClass, shard_unavailable_reason};
use tokio::time::Instant;

use crate::client::Connection;
use crate::{AckLost, BrokerError, PublishRefused};

/// How long `not_found` stays worth retrying, counted from the first one an
/// operation got.
///
/// A broker learns streams from the control plane, so one promoted a moment
/// ago says `not_found` for a stream it is about to serve, until its next sync
/// (every 2 s by default). Two of those is plenty; past that the stream really
/// is missing, and retrying on would hide a typo or a deleted stream behind
/// whatever attempt budget the caller configured.
pub(crate) const NOT_FOUND_GRACE: Duration = Duration::from_secs(5);

/// Attempts a call makes when the caller names no number.
pub(crate) const DEFAULT_ATTEMPTS: usize = 5;

/// How long a client whose caller names no number of attempts waits out a
/// shard that has no leader ready.
///
/// A Raft shard elects a leader in 3 to 4 s. An in-memory shard waits for the
/// old owner's lease to run out, about 19 s with the default timeouts. The new
/// owner then has to open the shard.
pub(crate) const FAILOVER_BUDGET: Duration = Duration::from_secs(30);

/// How long to wait between reconnection attempts, how many to make, and how
/// long the whole thing may take.
///
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconnectPolicy {
    /// Attempts to reach *some* broker before giving up. Each attempt tries
    /// every endpoint. `Some(n)` is exactly `n`, and 0 counts as 1.
    ///
    /// `None`, the default, is five, and also waits out a failover: a call
    /// refused because its shard's leader is not ready (`shard_unavailable`,
    /// `not_leader`, `draining`) is retried for 30 s, or until `deadline`
    /// when that is sooner, however many attempts it takes. The broker applied
    /// nothing, so this never repeats a write. A shard with no broker assigned
    /// (`not_assigned`) gets the five: its stream may not exist.
    pub attempts: Option<usize>,
    /// The first retry waits somewhere in `[0, backoff]`. The ceiling doubles
    /// each attempt up to `max_backoff`.
    pub backoff: Duration,
    /// The longest any one wait can be. A `backoff` above it is allowed and
    /// every wait is clamped to this.
    ///
    /// It caps the broker's waits too. A refusal that asks for longer (a
    /// tenant over its publish quota says how long until it has room) is
    /// returned to the caller at once instead of slept on. Sleeping less than
    /// the broker asked would only be refused again.
    pub max_backoff: Duration,
    /// A ceiling on the whole operation, across every attempt and every sleep.
    ///
    /// Attempt counts alone do not bound time: five attempts against a broker
    /// that takes its full publish timeout to answer is minutes, which is not a
    /// number anybody chose.
    ///
    /// **`None` by default, and deliberately.** A deadline shorter than one
    /// attempt's own timeout prevents any retry at all — the first attempt
    /// spends the whole budget and the loop exits having tried once. The
    /// client's publish timeout is already tens of seconds, so any useful
    /// default here would have to be derived from that rather than picked, and
    /// picking one silently turns a client that recovers from a failover into
    /// one that does not.
    ///
    /// A caller that knows its own latency budget should set it. A publish
    /// ends by it: one still waiting for the broker's answer then fails with
    /// an error [`crate::outcome_unknown`] accepts. Every other call, and an
    /// idempotent producer, checks it between attempts.
    pub deadline: Option<Duration>,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            attempts: None,
            backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(2),
            deadline: None,
        }
    }
}

impl ReconnectPolicy {
    /// How long to keep retrying a shard with no leader ready, whatever the
    /// attempts. `None` when the caller named a number of them.
    fn failover_budget(&self) -> Option<Duration> {
        self.attempts.is_none().then_some(FAILOVER_BUDGET)
    }

    pub(crate) fn max_attempts(&self) -> usize {
        self.attempts.unwrap_or(DEFAULT_ATTEMPTS).max(1)
    }

    /// How long a loop may run: the policy's deadline, or `otherwise` when it
    /// sets none.
    ///
    /// Capped at a year, so adding it to an `Instant` cannot overflow and
    /// panic. A longer deadline is no deadline in practice.
    pub(crate) fn budget(&self, otherwise: Duration) -> Duration {
        const A_YEAR: Duration = Duration::from_secs(365 * 24 * 3600);
        self.deadline.unwrap_or(otherwise).min(A_YEAR)
    }

    /// How long to wait before attempt `attempt` (0-based), jittered.
    ///
    /// **Full jitter: uniform over `[0, ceiling]`, not the ceiling itself.**
    /// Every client of a cluster notices a failover at the same moment, and an
    /// unjittered backoff has all of them retry in step — arriving together at
    /// whichever broker was just promoted, which is the moment it can least
    /// afford a thundering herd. The broker's own peer pool jitters its redials
    /// for exactly this reason.
    pub(crate) fn delay_before(&self, attempt: usize) -> Duration {
        let ceiling = self
            .backoff
            .saturating_mul(1u32 << attempt.min(16) as u32)
            .min(self.max_backoff);
        ceiling.mul_f64(jitter_fraction())
    }

    /// The wait before attempt `attempt` (0-based) when the broker asked for
    /// at least `at_least`, or `None` when it asked for more than
    /// `max_backoff` and the caller should return the refusal instead.
    pub(crate) fn delay_for(&self, attempt: usize, at_least: Duration) -> Option<Duration> {
        (at_least <= self.max_backoff).then(|| self.delay_before(attempt).max(at_least))
    }
}

/// The clock of one retried operation: how many attempts it has spent and how
/// long it has run. Every retrying call shares it, so attempts, backoff and
/// deadline mean the same thing for each.
pub(crate) struct Pace<'a> {
    policy: &'a ReconnectPolicy,
    started: Instant,
    /// Attempts made, the first included.
    made: usize,
    /// Those that count against the policy's attempts: all but the ones a
    /// shard with no leader ready refused inside the failover budget.
    spent: usize,
}

impl<'a> Pace<'a> {
    pub(crate) fn new(policy: &'a ReconnectPolicy) -> Self {
        Self::since(policy, Instant::now())
    }

    /// A pace whose deadline counts from `started`, for a call made of several
    /// operations that share one budget of time. Attempts are still its own.
    pub(crate) fn since(policy: &'a ReconnectPolicy, started: Instant) -> Self {
        Self {
            policy,
            started,
            made: 1,
            spent: 1,
        }
    }

    /// When the deadline counts from.
    pub(crate) fn started(&self) -> Instant {
        self.started
    }

    /// Attempts made so far, the first included.
    pub(crate) fn made(&self) -> usize {
        self.made
    }

    pub(crate) fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    /// When the operation must be over, if the policy sets a deadline. Passed
    /// down so a re-route inside one attempt stops at it too.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.policy
            .deadline
            .map(|deadline| self.started + self.policy.budget(deadline))
    }

    /// Wait out the backoff after `error`, no shorter than `at_least`, before
    /// the next attempt. `false` means attempts or the deadline are spent and
    /// the caller should return its error.
    pub(crate) async fn wait(&mut self, error: &anyhow::Error, at_least: Duration) -> bool {
        self.wait_if(no_leader_ready(error), at_least).await
    }

    /// [`Self::wait`] for an attempt that failed in more than one way:
    /// `no_leader` says every failure was a shard with no leader ready.
    ///
    /// The deadline is checked before sleeping: sleeping past it and then
    /// failing wastes the time it exists to save.
    pub(crate) async fn wait_if(&mut self, no_leader: bool, at_least: Duration) -> bool {
        let Some(delay) = self.policy.delay_for(self.made - 1, at_least) else {
            return false;
        };
        if !self.spend(no_leader, delay) {
            return false;
        }
        tokio::time::sleep(delay).await;
        true
    }

    /// Take the next attempt without a wait, for a call that only drops a
    /// stale route.
    pub(crate) fn at_once(&mut self, error: &anyhow::Error) -> bool {
        self.spend(no_leader_ready(error), Duration::ZERO)
    }

    fn spend(&mut self, no_leader: bool, delay: Duration) -> bool {
        let next = Instant::now() + delay;
        if self.deadline().is_some_and(|deadline| next >= deadline) {
            return false;
        }
        let waits_out = no_leader
            && self
                .policy
                .failover_budget()
                .is_some_and(|budget| next < self.started + budget);
        if !waits_out {
            // Once the budget is gone, the attempts it covered count too.
            let used = if no_leader { self.made } else { self.spent };
            if used >= self.policy.max_attempts() {
                return false;
            }
            self.spent += 1;
        }
        self.made += 1;
        true
    }

    /// `error`, the last refusal, with what was spent on it, for a loop that
    /// [`Self::wait`] just stopped. The refusal alone reads like one attempt
    /// failed, when the call may have spent seconds on several.
    pub(crate) fn gave_up(&self, error: anyhow::Error, at_least: Duration) -> anyhow::Error {
        let attempts = self.made;
        let spent = self.started.elapsed();
        let why = if at_least > self.policy.max_backoff {
            format!(
                "; the broker asked to wait {at_least:?}, longer than the policy's \
                 max_backoff of {:?}",
                self.policy.max_backoff
            )
        } else {
            String::new()
        };
        error.context(format!(
            "gave up after {attempts} attempt(s) over {spent:?}{why}"
        ))
    }
}

impl super::Client {
    /// Run `attempt` again under the client's [`ReconnectPolicy`] while it
    /// fails in a way worth another try.
    ///
    /// `attempt` gets the operation's deadline, so a re-route inside it can
    /// stop there. A `read` is retried on any error [`next_step`] does not
    /// call terminal. Anything else may have been applied, so only an error
    /// carrying a broker's retry class is sent again: that class says the
    /// broker refused before applying anything.
    pub(crate) async fn paced<T, F, Fut>(&self, read: bool, attempt: F) -> anyhow::Result<T>
    where
        F: FnMut(Option<Instant>) -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        self.paced_since(Instant::now(), read, attempt).await
    }

    /// [`Self::paced`] with the deadline counted from `started`.
    pub(crate) async fn paced_since<T, F, Fut>(
        &self,
        started: Instant,
        read: bool,
        mut attempt: F,
    ) -> anyhow::Result<T>
    where
        F: FnMut(Option<Instant>) -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        let mut pace = Pace::since(&self.policy, started);
        let mut retrying = Retrying::default();
        loop {
            let error = match attempt(pace.deadline()).await {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };
            let coded = error.is::<BrokerError>();
            let at_least = match retrying.next(&error, Attempt::default()) {
                Next::Fail => return Err(error),
                _ if !read && !coded => return Err(error),
                Next::Reroute => Duration::ZERO,
                Next::Backoff { at_least } => at_least,
            };
            if !pace.wait(&error, at_least).await {
                return Err(pace.gave_up(error, at_least));
            }
        }
    }
}

/// Whether a broker refused because the shard's leader is not ready to serve
/// it, which a failover settles by itself. It applied nothing.
///
/// A shard placement never assigned (`not_assigned`) is not one of these. A
/// stream that does not exist is answered that way, and a misspelled name must
/// not look like a hang. An assignment outlives its leader, so a shard that is
/// failing over is never `not_assigned`.
pub(crate) fn no_leader_ready(error: &anyhow::Error) -> bool {
    use shard_unavailable_reason as reason;
    error.downcast_ref::<BrokerError>().is_some_and(|broker| {
        matches!(broker.retry, RetryClass::Retry | RetryClass::Redirect)
            && match broker.code {
                ErrorCode::ShardUnavailable => matches!(
                    broker.reason(),
                    Some(
                        reason::NOT_READY
                            | reason::OWNER_UNAVAILABLE
                            | reason::STALE
                            | reason::FENCED
                            | reason::MOVING
                    )
                ),
                ErrorCode::NotLeader | ErrorCode::Draining => true,
                _ => false,
            }
    })
}

/// The output of `work`, or `None` if `deadline` comes first.
///
/// `work` is `Unpin` so that callers pass it by `pin!`. An `async fn` that
/// takes a future by value holds it twice, as its argument and as what it
/// awaits, and a publish has several of these inside each other.
pub(crate) async fn until<F: Future + Unpin>(
    deadline: Option<Instant>,
    work: F,
) -> Option<F::Output> {
    match deadline {
        None => Some(work.await),
        Some(deadline) => tokio::time::timeout_at(deadline, work).await.ok(),
    }
}

/// [`until`] for work that later calls need too: past the deadline it carries
/// on by itself. Dropped instead, a step slower than the deadline would never
/// finish, however many calls were made.
///
/// Boxes `work` before its own future starts, which then stays small.
pub(crate) fn finishing<F>(
    deadline: Instant,
    work: F,
) -> impl Future<Output = Option<F::Output>> + Send
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    finish_boxed(deadline, Box::pin(work))
}

async fn finish_boxed<F>(deadline: Instant, mut work: Pin<Box<F>>) -> Option<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    // Most of the time there is nothing to wait for, and no task is needed.
    let first = std::future::poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx))).await;
    if let Poll::Ready(done) = first {
        return Some(done);
    }
    match tokio::time::timeout_at(deadline, tokio::spawn(work)).await {
        Ok(Ok(done)) => Some(done),
        Ok(Err(stopped)) => match stopped.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(_) => None,
        },
        Err(_) => None,
    }
}

/// Marks an error that is the caller's own deadline, which says nothing about
/// the broker.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct CutShort(String);

impl CutShort {
    pub(crate) fn new(why: impl Into<String>) -> Self {
        Self(why.into())
    }
}

/// The error for a call whose deadline came before it sent anything.
pub(crate) fn too_late(step: &str) -> anyhow::Error {
    CutShort::new(format!(
        "the reconnect deadline passed while {step}; nothing was sent"
    ))
    .into()
}

/// Whether `deadline` has passed.
pub(crate) fn expired(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|deadline| Instant::now() >= deadline)
}

/// What a retrying loop does after one failed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Next {
    /// Return the error.
    Fail,
    /// Drop the cached route and try again now, through the entry broker.
    Reroute,
    /// Wait out the backoff, but no less than `at_least`, and try again.
    Backoff { at_least: Duration },
}

/// Why an attempt of an operation may have been applied.
#[derive(Debug, Clone)]
pub(crate) enum Doubt {
    AckLost(AckLost),
    Broker(BrokerError),
}

impl Doubt {
    /// The doubt `error` leaves, by the rule of [`crate::outcome_unknown`].
    pub(crate) fn of(error: &anyhow::Error) -> Option<Self> {
        error.chain().find_map(|cause| {
            if let Some(lost) = cause.downcast_ref::<AckLost>() {
                return Some(Self::AckLost(lost.clone()));
            }
            cause
                .downcast_ref::<BrokerError>()
                .filter(|broker| broker.retry == RetryClass::OutcomeUnknown)
                .map(|broker| Self::Broker(broker.clone()))
        })
    }

    /// The error for an operation that ended with `last` after an attempt that
    /// left this doubt: [`crate::outcome_unknown`] accepts it, and a
    /// [`crate::PublishRefused`] in `last` can still be downcast.
    pub(crate) fn settle(self, last: anyhow::Error) -> anyhow::Error {
        if crate::outcome_unknown(&last) {
            return last;
        }
        let mut error = match self {
            Self::AckLost(lost) => anyhow::Error::new(lost),
            Self::Broker(broker) => anyhow::Error::new(broker),
        };
        if let Some(refused) = last.downcast_ref::<crate::PublishRefused>().cloned() {
            error = error.context(refused);
        }
        error.context(LastAttempt(last))
    }
}

/// How the last attempt failed, on an error an earlier attempt decided.
#[derive(Debug)]
struct LastAttempt(anyhow::Error);

impl std::fmt::Display for LastAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("an earlier attempt may have been applied; the last one ")?;
        // A refusal is a cause of its own, so it is printed after this.
        if self.0.is::<crate::PublishRefused>() {
            f.write_str("was refused")
        } else {
            write!(f, "failed: {:#}", self.0)
        }
    }
}

/// The error of the last attempt behind `error`, which is `error` itself
/// unless [`Doubt::settle`] put an earlier attempt's in front.
pub(crate) fn last_attempt(error: &anyhow::Error) -> &anyhow::Error {
    error
        .downcast_ref::<LastAttempt>()
        .map_or(error, |last| &last.0)
}

/// What the attempts of a publish left in doubt.
///
/// A later attempt that fails cleanly says so only of itself, so a loop that
/// sends ambiguous writes again turns every error into an [`Unsettled`] here.
/// Only [`Self::settle`] turns one back into an error that can be returned.
#[derive(Debug, Default)]
pub(crate) struct Doubts(Option<Doubt>);

impl Doubts {
    pub(crate) fn failed(&mut self, error: anyhow::Error) -> Unsettled {
        if let Some(doubt) = Doubt::of(&error) {
            self.0 = Some(doubt);
        }
        Unsettled(error)
    }

    pub(crate) fn settle(self, last: Unsettled) -> anyhow::Error {
        match self.0 {
            Some(doubt) => doubt.settle(last.0),
            None => last.0,
        }
    }
}

/// One attempt's error, to look at but not to return: see [`Doubts`].
#[derive(Debug)]
pub(crate) struct Unsettled(anyhow::Error);

impl std::ops::Deref for Unsettled {
    type Target = anyhow::Error;

    fn deref(&self) -> &anyhow::Error {
        &self.0
    }
}

/// What a retrying loop remembers between attempts.
#[derive(Debug, Default)]
pub(crate) struct Retrying {
    not_found_since: Option<Instant>,
}

impl Retrying {
    /// Decide what follows `error`, keeping the `not_found` clock.
    pub(crate) fn next(&mut self, error: &anyhow::Error, attempt: Attempt) -> Next {
        let not_found = error
            .downcast_ref::<BrokerError>()
            .is_some_and(|broker| broker.code == ErrorCode::NotFound);
        let not_found_for = not_found.then(|| {
            self.not_found_since
                .get_or_insert_with(Instant::now)
                .elapsed()
        });
        next_step(
            error,
            Attempt {
                not_found_for,
                ..attempt
            },
        )
    }
}

/// The facts about a failed attempt that change what to do next.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Attempt {
    /// It went to a cached shard owner or leader, not the entry broker.
    pub(crate) routed: bool,
    /// Sending again is acceptable even if the first may have landed: the
    /// batch carries an idempotent sequence, or the caller asked for at least
    /// once.
    pub(crate) resend_ambiguous: bool,
    /// How long this operation has been answered `not_found`.
    pub(crate) not_found_for: Option<Duration>,
}

/// What to do after `error`, decided by the broker's retry class when it sent
/// one.
///
/// - `fatal`: fail.
/// - `outcome_unknown`: the write may have landed. Only re-sent when the
///   caller said that is acceptable.
/// - `retry` / `redirect` (`shard_unavailable`, `draining`, `not_leader`):
///   nothing was applied. Through a cached route that route is stale, so drop
///   it and go through the entry broker at once; from the entry broker itself,
///   back off, since it is the cluster that has to settle. `stale_width` is
///   `retry` too, but says nothing about the route: back off. A `stale_width`
///   publish has already dropped the width it was routed by, so the retry
///   asks for the stream's current one. `stale_claim` is made `fatal` when the
///   error is built, since the group no longer knows the claim.
/// - `retry_after` (`overloaded`, `not_found`): back off, for at least as long
///   as the broker asked; `not_found` only within [`NOT_FOUND_GRACE`].
///
/// An error without a code comes from a peer that did not negotiate codes, or
/// from the transport, and goes through [`is_terminal`].
pub(crate) fn next_step(error: &anyhow::Error, attempt: Attempt) -> Next {
    let backoff = Next::Backoff {
        at_least: Duration::ZERO,
    };
    let Some(broker) = error.downcast_ref::<BrokerError>() else {
        return if is_terminal(error) {
            Next::Fail
        } else {
            backoff
        };
    };
    match broker.retry {
        RetryClass::Fatal => Next::Fail,
        RetryClass::OutcomeUnknown if attempt.resend_ambiguous => backoff,
        RetryClass::OutcomeUnknown => Next::Fail,
        // A stale claim comes from the shard's leader, and a stale width is
        // about the stream, so the route is fine either way.
        RetryClass::Retry | RetryClass::Redirect
            if attempt.routed
                && !matches!(broker.code, ErrorCode::StaleClaim | ErrorCode::StaleWidth) =>
        {
            Next::Reroute
        }
        RetryClass::Retry | RetryClass::Redirect => backoff,
        RetryClass::RetryAfter => {
            if broker.code == ErrorCode::NotFound
                && attempt
                    .not_found_for
                    .is_some_and(|waited| waited >= NOT_FOUND_GRACE)
            {
                return Next::Fail;
            }
            let asked = broker
                .detail
                .as_ref()
                .and_then(|detail| detail.retry_after_ms)
                .map(Duration::from_millis)
                .unwrap_or_default();
            Next::Backoff { at_least: asked }
        }
    }
}

/// Whether a broker this client was routed to -- a cached owner or one a
/// redirect named -- has said it no longer serves the shard, so the entry
/// broker should be asked again.
pub(crate) fn route_went_stale(error: &anyhow::Error) -> bool {
    let attempt = Attempt {
        routed: true,
        ..Attempt::default()
    };
    next_step(error, attempt) == Next::Reroute
}

/// Whether a failed publish means the broker in hand should be replaced.
///
/// A coded answer means the broker is up and answering, so reconnecting would
/// only tear down healthy connections -- unless the answer is that it is
/// shutting down. No code means a dead connection or a peer that predates
/// codes, and replacing the client is what this wrapper has always done then.
pub(crate) fn wants_reconnect(error: &anyhow::Error) -> bool {
    // The broker is fine; a new connection would call the token source again
    // and fail the same way. Headers it did not accept are no different. One
    // that is only slower than the caller's deadline may be fine too: what the
    // call left behind tells (`publish::cutoff`).
    if error.is::<crate::AuthError>()
        || error.is::<crate::RecordHeadersError>()
        || error.is::<CutShort>()
        || error.is::<super::ClientFinished>()
    {
        return false;
    }
    match error.downcast_ref::<BrokerError>() {
        Some(broker) => broker.code == ErrorCode::Draining,
        None => true,
    }
}

/// Whether a publish failed because one of the broker's listeners lost its
/// connection, which `client` replaces by itself. Replacing the client instead
/// would leave publishes in flight on the old one, to be overtaken by later
/// ones.
pub(crate) async fn lost_only_a_listener(client: &Connection, error: &anyhow::Error) -> bool {
    !error.is::<BrokerError>()
        && !error.is::<PublishRefused>()
        && client.lost_only_a_listener().await
}

/// Whether an uncoded error is worth another attempt.
///
/// **Unknown errors are retried.** Without a code this is matching on prose,
/// and prose changes. A misclassified retryable error costs one wasted
/// attempt; a misclassified terminal error costs the operation. Defaulting to
/// "retry" puts the cheaper mistake on the likely side.
///
/// **"Not found" is not terminal.** A broker promoted a moment ago answers
/// "stream not found" for the stream it is about to serve, and treating that as
/// terminal breaks the failover recovery this policy exists for.
///
/// What is left is authentication: a credential the broker refuses fails the
/// same way on every broker for as long as the token lives, and a token source
/// that failed has already been given its chance (a provider call can rotate a
/// refresh token, so repeating one is not free). Both are marked
/// [`crate::AuthError`] rather than recognised by their text.
pub(crate) fn is_terminal(error: &anyhow::Error) -> bool {
    // Terminal by construction rather than by matching prose: the offset asked
    // for is not available, or the broker refused an idempotent batch for a
    // reason a re-send cannot mend.
    error.is::<crate::SubscribeCursorError>()
        || error.is::<crate::PublishRefused>()
        || error.is::<crate::AuthError>()
        || error.is::<crate::RecordHeadersError>()
        || error.is::<super::ClientFinished>()
}

/// A uniform fraction in `[0, 1)`, without taking an RNG dependency.
///
/// The same approach the broker's reconnect backoff uses. Its only job is to
/// decorrelate clients that all woke up together, so it needs to be unbiased
/// rather than unpredictable.
fn jitter_fraction() -> f64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.subsec_nanos())
        .unwrap_or(0);
    f64::from(nanos % 1_000_000) / 1_000_000.0
}
