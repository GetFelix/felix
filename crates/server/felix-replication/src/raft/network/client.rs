//! openraft's client to one member of one group.
//!
//! It keeps up to [`WINDOW`] appends in flight to the member, where
//! openraft's default sends one and waits for its answer. Answers go back
//! to openraft in the order the appends went out. See
//! docs/per-shard-raft.md, "Appends in flight to a follower".
//!
//! Right after a commit, openraft sends an append with no entries whose
//! only news is the new commit index. It goes at once, unless the append
//! after it is ready too: that one carries the same or a later commit and
//! replaces it. A runtime's `commit_hold` waits longer for one, at the price
//! of every follower hearing of a commit later. A commit goes on its own and
//! not in a heartbeat batch: the follower's answers reach openraft in send
//! order, so an append sent behind a batched commit would wait out the batch
//! window as well (#3687). See
//! docs/per-shard-raft.md, "A commit goes at once".
//!
//! openraft sends heartbeats through a client of their own
//! (`new_heartbeat_client`), and only that client's appends go in a batch.
//! The shape of a stream cannot tell them apart: a commit that reaches an
//! idle replication task goes as a stream of one append with no entries,
//! as a heartbeat does, and in a batch it held up the follower's next
//! write for the window (#3849).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::FuturesOrdered;
use futures::{FutureExt, Stream, StreamExt};
use openraft::base::{BoxFuture, BoxStream};
use openraft::entry::RaftEntry;
use openraft::error::{RPCError, ReplicationClosed, StreamingError};
use openraft::network::{Backoff, RPCOption, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{LogIdOf, SnapshotOf, VoteOf};
use openraft_multi::{GroupNetworkAdapter, GroupRouter};

use super::Router;
use crate::raft::machine::SnapshotData;
use crate::raft::types::{GroupId, MemberId, ShardTypes};

type Append = AppendEntriesRequest<ShardTypes>;
type Answer = Result<AppendResult<ShardTypes>, RPCError<ShardTypes>>;
type LogId = LogIdOf<ShardTypes>;

/// The most appends in flight to one follower. More lets a write that
/// comes while a slow append is out go at once instead of a round trip
/// later. Each costs the peer link a request slot, and each lost one ends
/// the stream and is sent again (see [`Lane::answer`]).
const WINDOW: usize = crate::peer::RAFT_APPEND_WINDOW;

/// Streams ended on an answer that came behind an acknowledgement in the same
/// stream, by whether it was a refusal or an error. Each costs a resend.
const ENDED_BEHIND_ACK_TOTAL: &str = "felix_broker_raft_append_ended_behind_ack_total";

pub(crate) struct Client {
    pub(super) adapter: GroupNetworkAdapter<ShardTypes, GroupId, Router>,
    /// The same member, for appends sent side by side.
    pub(super) target: Arc<Target>,
    /// The longest an append with no entries waits for the next one.
    pub(super) hold: Duration,
    /// openraft's heartbeat client: its appends with no entries are
    /// heartbeats. Every other client's are commits or probes of where the
    /// follower's log matches, and go alone.
    pub(super) heartbeats: bool,
}

/// One member of one group, which appends go to.
pub(super) struct Target {
    pub(super) router: Router,
    /// The same router, for appends that carry only a commit.
    pub(super) commits: Router,
    pub(super) to: MemberId,
    pub(super) group: GroupId,
    pub(super) cold_damage: Arc<super::ColdDamage>,
}

/// Error returned to openraft's replication task for a single target when the
/// leader's log reader encountered a damaged cold frame instead of killing
/// `RaftCore`.
#[derive(Debug)]
struct ColdFrameReadError(String);

impl std::fmt::Display for ColdFrameReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "damaged cold frame blocked catch-up: {}", self.0)
    }
}

impl std::error::Error for ColdFrameReadError {}

/// Sends one append and waits for its answer. Callers run several at once.
/// `commit` marks an append with no entries that carries a commit, not a
/// heartbeat.
trait Appender: Send + Sync + 'static {
    fn append(
        &self,
        rpc: Append,
        option: RPCOption,
        commit: bool,
    ) -> impl Future<Output = Answer> + Send;
}

impl Appender for Target {
    async fn append(&self, rpc: Append, option: RPCOption, commit: bool) -> Answer {
        if commit && rpc.entries.is_empty() {
            let next = felix_storage::log::Index::new(
                rpc.prev_log_id.map_or(0, |id| id.index.saturating_add(1)),
            );
            if let Some(damage) = self.cold_damage.damage_at(next) {
                self.cold_damage
                    .mark_blocked(self.to.clone(), damage.clone());
                return Err(RPCError::Network(openraft::error::NetworkError::new(
                    &ColdFrameReadError(damage.error),
                )));
            }
        }
        self.cold_damage.clear_blocked(&self.to);
        let router = if commit { &self.commits } else { &self.router };
        GroupRouter::append_entries(router, self.to.clone(), self.group.clone(), rpc, option).await
    }
}

impl RaftNetworkV2<ShardTypes> for Client {
    type SnapshotData = SnapshotData;

    async fn append_entries(&mut self, rpc: Append, option: RPCOption) -> Answer {
        RaftNetworkV2::append_entries(&mut self.adapter, rpc, option).await
    }

    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        option: RPCOption,
    ) -> BoxFuture<'s, Result<BoxStream<'s, Answer>, RPCError<ShardTypes>>>
    where
        S: Stream<Item = Append> + Send + Unpin + 'static,
    {
        let (hold, heartbeats) = (self.hold, self.heartbeats);
        stream_append(
            Arc::clone(&self.target),
            input,
            option,
            hold,
            WINDOW,
            heartbeats,
        )
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<ShardTypes>,
        option: RPCOption,
    ) -> Result<VoteResponse<ShardTypes>, RPCError<ShardTypes>> {
        self.adapter.vote(rpc, option).await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<ShardTypes>,
        option: RPCOption,
    ) -> Result<VoteResponse<ShardTypes>, RPCError<ShardTypes>> {
        self.adapter.pre_vote(rpc, option).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<ShardTypes>,
        snapshot: SnapshotOf<ShardTypes, SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<ShardTypes>, StreamingError<ShardTypes>> {
        self.adapter
            .full_snapshot(vote, snapshot, cancel, option)
            .await
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<ShardTypes>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<ShardTypes>, RPCError<ShardTypes>> {
        self.adapter.transfer_leader(req, option).await
    }

    fn backoff(&self) -> Option<Backoff> {
        self.adapter.backoff()
    }
}

/// openraft's requests, with the entry-less ones that a later request
/// replaces taken out.
struct Appends<S> {
    input: S,
    /// A request taken from `input` while holding, that did not replace
    /// the held one.
    next: Option<Append>,
    /// `input` has ended and must not be polled again.
    ended: bool,
    hold: Duration,
}

impl<S: Stream<Item = Append> + Unpin> Appends<S> {
    async fn next(&mut self) -> Option<Append> {
        let mut held = match self.next.take() {
            Some(append) => append,
            None if self.ended => return None,
            None => match self.input.next().await {
                Some(append) => append,
                None => {
                    self.ended = true;
                    return None;
                }
            },
        };
        if !held.entries.is_empty() {
            return Some(held);
        }
        // Dropping `input.next()` at the deadline loses nothing: the stream
        // keeps the request it was building and hands it over next time.
        let until = tokio::time::Instant::now() + self.hold;
        while !self.ended {
            let next = if self.hold.is_zero() {
                // Not a timer: it rounds up to a whole millisecond.
                self.input.next().now_or_never()
            } else {
                tokio::time::timeout_at(until, self.input.next()).await.ok()
            };
            match next {
                None => break,
                Some(None) => self.ended = true,
                Some(Some(next)) if replaces(&next, &held) => {
                    let entries = !next.entries.is_empty();
                    held = next;
                    if entries {
                        break;
                    }
                }
                Some(Some(next)) => {
                    self.next = Some(next);
                    break;
                }
            }
        }
        Some(held)
    }
}

/// The requests the lane has taken from `input`, handed back with the
/// next one. Owning the requests lets a pull still waiting on openraft
/// survive an answer coming in first.
async fn pull<S: Stream<Item = Append> + Unpin>(
    mut appends: Appends<S>,
) -> (Appends<S>, Option<Append>) {
    let next = appends.next().await;
    (appends, next)
}

type Sending = futures::future::BoxFuture<'static, (Option<LogId>, Option<LogId>, Answer)>;

/// openraft's stream of appends to one follower, up to `window` of them in
/// flight, with an entry-less append held for up to `hold` (see the module
/// docs).
struct Lane<A, S> {
    target: Arc<A>,
    option: RPCOption,
    window: usize,
    /// Its appends with no entries are heartbeats (see [`Client::heartbeats`]).
    heartbeats: bool,
    /// openraft's requests while no pull is under way; `None` while one is,
    /// and once `input` has ended.
    appends: Option<Appends<S>>,
    pulling: Option<futures::future::BoxFuture<'static, (Appends<S>, Option<Append>)>>,
    /// The appends sent and not yet answered, each with its range, in the
    /// order they went out.
    sent: FuturesOrdered<Sending>,
    /// An append with no entries, kept back while others are in flight. It
    /// would go on another stream than theirs and could arrive first, to be
    /// refused; held, the next append usually replaces it. With whether it
    /// carries a commit (see [`Appender`]).
    held: Option<(Append, bool)>,
    /// An answer of this stream acknowledged its append whole.
    acked: bool,
    /// When each append in `sent` went out, in the same order.
    sent_at: std::collections::VecDeque<tokio::time::Instant>,
    /// The last round trip of an append answered whole. While answers come
    /// within it, the next append waits for the one before, as openraft's
    /// own client does, and so carries every entry that came meanwhile;
    /// sent ahead, each would carry one, which costs more than it saves
    /// under steady load. Only an answer out twice this long opens the
    /// window: round trips vary by more than that under load.
    round_trip: Duration,
}

impl<A, S> Lane<A, S>
where
    A: Appender,
    S: Stream<Item = Append> + Send + Unpin + 'static,
{
    /// The next answer for openraft, and whether the stream goes on after
    /// it. `None` ends the stream.
    async fn next(&mut self) -> Option<(Answer, bool)> {
        loop {
            if self.sent.is_empty()
                && let Some((held, commit)) = self.held.take()
            {
                self.send(held, commit);
            }
            let late = self.sent_at.front().map(|sent| *sent + 2 * self.round_trip);
            let open = late.is_none_or(|late| tokio::time::Instant::now() >= late);
            if self.pulling.is_none()
                && self.sent.len() < self.window
                && open
                && let Some(appends) = self.appends.take()
            {
                self.pulling = Some(Box::pin(pull(appends)));
            }
            if self.pulling.is_none() && self.sent.is_empty() {
                return None;
            }
            // Wakes the loop when the oldest answer turns late, to open the
            // window then.
            let wake = late.filter(|_| !open && self.appends.is_some());
            let opens = async move {
                match wake {
                    Some(late) => tokio::time::sleep_until(late).await,
                    None => std::future::pending().await,
                }
            };
            // select! builds every branch's future, disabled ones included.
            let pulled = async {
                match self.pulling.as_mut() {
                    Some(pulling) => pulling.await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                Some((prev, last, answer)) = self.sent.next(), if !self.sent.is_empty() => {
                    return self.answer(prev, last, answer);
                }
                () = opens => {}
                (appends, append) = pulled => {
                    self.pulling = None;
                    if let Some(append) = append {
                        let commit = append.entries.is_empty() && !self.heartbeats;
                        self.appends = Some(appends);
                        self.take(append, commit);
                    }
                }
            }
        }
    }

    /// Sends `append`, or holds it back if it has no entries and others are
    /// in flight.
    fn take(&mut self, append: Append, commit: bool) {
        match self.held.take() {
            Some((held, _)) if replaces(&append, &held) => {}
            Some((held, commit)) => self.send(held, commit),
            None => {}
        }
        if append.entries.is_empty() && !self.sent.is_empty() {
            self.held = Some((append, commit));
        } else {
            self.send(append, commit);
        }
    }

    fn send(&mut self, append: Append, commit: bool) {
        let prev = append.prev_log_id;
        let last = append.entries.last().map(|entry| entry.log_id()).or(prev);
        let target = Arc::clone(&self.target);
        let option = self.option.clone();
        self.sent_at.push_back(tokio::time::Instant::now());
        self.sent.push_back(Box::pin(async move {
            (prev, last, target.append(append, option, commit).await)
        }));
    }

    /// openraft's rules for its sequential stream, applied in send order: a
    /// whole acknowledgement lets the stream go on, anything else ends it.
    ///
    /// One more: after an acknowledgement in this stream, a refusal or an
    /// error ends the stream without reaching openraft. Each append starts
    /// where the one before ended, so the follower held the entry a refusal
    /// says it lacks: the append got there first, or the one before it was
    /// still on its way. openraft takes a refusal at an entry it counts as
    /// held for a follower's log going back, which it forbids. Ended
    /// quietly, it resends from what was acknowledged, without the backoff
    /// an error would earn. A newer vote is always passed on.
    fn answer(
        &mut self,
        prev: Option<LogId>,
        last: Option<LogId>,
        answer: Answer,
    ) -> Option<(Answer, bool)> {
        let sent_at = self.sent_at.pop_front();
        if let Ok(Ok(acked)) = &answer {
            debug_assert!(
                prev <= *acked && *acked <= last,
                "acknowledged outside the sent range"
            );
        }
        if matches!(&answer, Ok(Ok(acked)) if *acked == last) {
            self.acked = true;
            if let Some(sent_at) = sent_at {
                self.round_trip = sent_at.elapsed();
            }
            return Some((answer, true));
        }
        let behind =
            self.acked && !matches!(&answer, Ok(Ok(_)) | Ok(Err(AppendError::HigherVote(_))));
        if behind {
            let kind = if answer.is_ok() { "refused" } else { "error" };
            metrics::counter!(ENDED_BEHIND_ACK_TOTAL, "answer" => kind).increment(1);
        }
        (!behind).then_some((answer, false))
    }
}

/// openraft's `stream_append`, pipelined (see [`Lane`]).
///
/// openraft needs no answer per request: an answer for the replacing
/// append acknowledges every request up to its matching log id, the held
/// one included, and is the answer the follower would give to the two in
/// a row.
fn stream_append<'s, A, S>(
    target: Arc<A>,
    input: S,
    option: RPCOption,
    hold: Duration,
    window: usize,
    heartbeats: bool,
) -> BoxFuture<'s, Result<BoxStream<'s, Answer>, RPCError<ShardTypes>>>
where
    A: Appender,
    S: Stream<Item = Append> + Send + Unpin + 'static,
{
    let lane = Lane {
        target,
        option,
        window: window.max(1),
        heartbeats,
        appends: Some(Appends {
            input,
            next: None,
            ended: false,
            hold,
        }),
        pulling: None,
        sent: FuturesOrdered::new(),
        held: None,
        acked: false,
        sent_at: std::collections::VecDeque::new(),
        round_trip: Duration::ZERO,
    };
    let answers = futures::stream::unfold(Some(lane), |state| async move {
        let mut lane = state?;
        let (answer, more) = lane.next().await?;
        Some((answer, more.then_some(lane)))
    });
    let answers: BoxStream<'s, Answer> = Box::pin(answers);
    Box::pin(async move { Ok(answers) })
}

/// Whether the follower's answer to `next` is also its answer to `held`,
/// an entry-less append sent just before. Under the same vote and at the
/// same previous log id, the follower checks the same entry, and it
/// commits at least as far, since `next` names a commit no lower.
fn replaces(next: &Append, held: &Append) -> bool {
    next.vote == held.vote
        && next.prev_log_id == held.prev_log_id
        && next.leader_commit >= held.leader_commit
}

#[cfg(test)]
mod tests;
