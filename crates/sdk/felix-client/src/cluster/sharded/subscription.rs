//! Every shard of a stream, read as one thing.
//!
//! A subscription reads **one** shard: a stream's shards can have different
//! owners, and a subscription is bound to one connection to one broker. So
//! consuming a whole multi-shard stream means one subscription per shard,
//! following each shard's own redirect, and merging what comes back.
//!
//! This does that. What it deliberately does not do is pretend the result is a
//! single ordered stream — see [`ShardedSubscription`] for what is and is not
//! promised.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use felix_wire::StartPosition;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::{OpenFailure, ShardOffsets, open_failed};
use crate::client::Connection;
use crate::cluster::{Client, resume_position};
use crate::subscribe::{Event, ShardMoved, Subscription};

/// How much to wait between attempts to re-establish one shard.
const RECONNECT_BACKOFF: Duration = Duration::from_millis(250);

/// Every shard of one stream, merged into a single channel.
///
/// **Ordering is per shard, and nothing more.** Two records from the same shard
/// arrive in the order they were written. Two records from different shards
/// arrive in an arbitrary order, and no amount of merging can restore an order
/// that never existed — Felix orders per key, and a key always resolves to one
/// shard. Do not infer stream-wide ordering from the fact that these arrive on
/// one channel.
///
/// **Resumption is a vector.** [`ShardedSubscription::positions`] hands back one
/// offset per shard; pass it to [`Client::subscribe_sharded`] to resume.
///
/// Dropping this stops every shard's task and closes their connections.
pub struct ShardedSubscription {
    events: mpsc::Receiver<ShardEvent>,
    shards: u32,
    /// The highest offset delivered from each shard, updated as records are
    /// handed out rather than as they arrive — so a position is never ahead of
    /// what the caller has actually seen.
    positions: ShardOffsets,
    /// See [`Self::resume_offsets`].
    resume: ShardOffsets,
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<()>>,
}

impl ShardedSubscription {
    /// How many shards this subscription covers.
    pub fn shards(&self) -> u32 {
        self.shards
    }

    /// Where each shard has reached, for resuming later.
    ///
    /// Only shards that have delivered something appear. Resuming with this map
    /// starts each listed shard at `offset + 1` and leaves the rest where the
    /// resuming call asks them to start.
    pub fn positions(&self) -> ShardOffsets {
        self.positions.clone()
    }

    /// The first offset of each shard that has not been handed out yet, for
    /// [`Client::subscribe_sharded_from`].
    ///
    /// A shard that delivered nothing is listed where its subscription began,
    /// so resuming neither skips nor repeats its records. One is absent only
    /// when the broker gave no offset for it, as on an in-memory stream.
    /// Records reported as [`Missed`] count as handed out.
    pub fn resume_offsets(&self) -> ShardOffsets {
        self.resume.clone()
    }

    /// The next item from any shard.
    ///
    /// `None` means every shard's task has ended, which happens when this is
    /// dropped or the client is shutting down.
    pub async fn next(&mut self) -> Option<ShardEvent> {
        let item = self.events.recv().await?;
        // `max` rather than assignment: a shard that reconnects and replays
        // must not walk its own position backwards.
        let raise = |offsets: &mut ShardOffsets, shard, offset| {
            let at = offsets.entry(shard).or_insert(offset);
            *at = (*at).max(offset);
        };
        match &item {
            ShardEvent::Record { shard, event } => {
                if let Some(offset) = event.offset {
                    raise(&mut self.positions, *shard, offset);
                    raise(&mut self.resume, *shard, offset.saturating_add(1));
                }
            }
            ShardEvent::ShardLost { shard, error } => {
                if let Some(Missed::Range(missed)) = error.missed() {
                    raise(&mut self.resume, *shard, missed.end);
                }
            }
            _ => {}
        }
        Some(item)
    }
}

impl Drop for ShardedSubscription {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// What arrives from a sharded subscription.
///
/// Losing a shard is an **item**, not an error and not silence. A consumer that
/// ignores these variants is choosing to read an incomplete stream, which is
/// different from doing it by accident.
#[non_exhaustive]
pub enum ShardEvent {
    /// A record, and the shard it was read from.
    Record { shard: u32, event: Event },
    /// This shard's owner stopped answering. Every other shard is unaffected
    /// and still delivering; this one is being re-established. Records are
    /// missed only when [`ShardError::missed`] says so.
    ShardLost { shard: u32, error: ShardError },
    /// This shard is delivering again, resuming after the last offset seen from
    /// it. Records written to it while it was lost are read now, unless the
    /// [`ShardEvent::ShardLost`] before this said they were missed. They arrive
    /// later than records written to other shards at the same time, which was
    /// already true of any two shards.
    ShardRecovered { shard: u32 },
    /// This shard moved to another broker, and is being followed there. The
    /// records that follow resume where the old owner left off; if the new
    /// owner cannot be reached, a [`ShardEvent::ShardLost`] comes next.
    ShardMoved { shard: u32, moved: ShardMoved },
    /// The stream was deleted. This shard's feed has ended and is not
    /// re-established; every other shard ends the same way.
    StreamDeleted { shard: u32 },
}

/// Why a shard was lost.
///
/// It dereferences to the [`anyhow::Error`], so a cause such as a
/// [`crate::BrokerError`] can be downcast. It displays the whole chain.
#[derive(Debug)]
pub struct ShardError {
    cause: anyhow::Error,
    missed: Option<Missed>,
    /// What happens next, shown after the cause.
    then: Option<String>,
}

/// Records a shard did not deliver and will not.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Missed {
    /// These offsets were removed before they were read. The shard goes on at
    /// the end of the range.
    Range(std::ops::Range<u64>),
    /// The shard has no offset to resume from, as on an in-memory stream, so
    /// what is published until it recovers is missed. After a
    /// [`crate::SubscriptionDropped`], records before the loss were too.
    Unknown,
}

impl ShardError {
    /// Wrap `cause`. `missed` says what the loss skips, if anything.
    pub fn new(cause: anyhow::Error, missed: Option<Missed>) -> Self {
        Self {
            cause,
            missed,
            then: None,
        }
    }

    /// What the loss skips. `None` when the shard resumes where it stopped.
    pub fn missed(&self) -> Option<&Missed> {
        self.missed.as_ref()
    }
}

impl std::ops::Deref for ShardError {
    type Target = anyhow::Error;

    fn deref(&self) -> &anyhow::Error {
        &self.cause
    }
}

impl std::fmt::Display for ShardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.cause)?;
        match &self.then {
            Some(then) => write!(f, "; {then}"),
            None => Ok(()),
        }
    }
}

impl std::fmt::Debug for ShardEvent {
    /// Deliberately does not print a record's payload: these end up in logs,
    /// and a payload is the tenant's data.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Record { shard, event } => f
                .debug_struct("Record")
                .field("shard", shard)
                .field("offset", &event.offset)
                .field("bytes", &event.payload.len())
                .finish(),
            Self::ShardLost { shard, error } => f
                .debug_struct("ShardLost")
                .field("shard", shard)
                .field("error", &error.to_string())
                .field("missed", &error.missed())
                .finish(),
            Self::ShardRecovered { shard } => f
                .debug_struct("ShardRecovered")
                .field("shard", shard)
                .finish(),
            Self::ShardMoved { shard, moved } => f
                .debug_struct("ShardMoved")
                .field("shard", shard)
                .field("moved", moved)
                .finish(),
            Self::StreamDeleted { shard } => f
                .debug_struct("StreamDeleted")
                .field("shard", shard)
                .finish(),
        }
    }
}

/// Open one subscription per shard and forward all of them into one channel.
///
/// Every shard is opened before this returns. If any shard cannot be reached,
/// the whole call fails naming that shard: a sharded subscription that quietly
/// covered three shards of four would be the worst of the available answers,
/// because nothing downstream could tell.
pub(crate) async fn subscribe_sharded(
    cluster: &Arc<Client>,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shards: u32,
    start: Option<StartPosition>,
    from: ShardOffsets,
) -> Result<ShardedSubscription> {
    anyhow::ensure!(
        shards > 0,
        "a stream with no shards cannot be subscribed to"
    );

    // Opened concurrently: a four-shard stream on a cluster with a slow broker
    // should cost one round trip, not four in a row.
    let mut opening = Vec::with_capacity(shards as usize);
    for shard in 0..shards {
        let cluster = Arc::clone(cluster);
        let (tenant_id, namespace, stream) = (
            tenant_id.to_string(),
            namespace.to_string(),
            stream.to_string(),
        );
        let at = match from.get(&shard) {
            Some(&next) => Some(StartPosition::Offset(next)),
            None => start,
        };
        opening.push(tokio::spawn(async move {
            let opened = cluster
                .open_shard(&tenant_id, &namespace, &stream, shard, at)
                .await;
            (shard, opened)
        }));
    }

    let mut opened: Vec<(u32, Arc<Connection>, Subscription)> = Vec::with_capacity(shards as usize);
    let mut failures: Vec<OpenFailure> = Vec::new();
    for task in opening {
        match task.await {
            Ok((shard, Ok((client, subscription)))) => opened.push((shard, client, subscription)),
            Ok((shard, Err(err))) => failures.push((Some(shard), err)),
            Err(err) => failures.push((None, err.into())),
        }
    }
    if !failures.is_empty() {
        // The successfully opened subscriptions drop here, closing their
        // connections. Nothing was delivered from them, so there is nothing to
        // account for.
        return Err(open_failed(
            format!(
                "could not subscribe to every shard of {stream}, so the subscription would be \
                 silently incomplete"
            ),
            failures,
        ));
    }

    // Bounded, and sized per shard: an application that stops calling `next`
    // should apply backpressure to the forwarding tasks rather than let this
    // grow without limit.
    let (tx, rx) = mpsc::channel(64 * shards as usize);
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::with_capacity(opened.len());
    let positions = from
        .iter()
        .filter_map(|(&shard, next)| Some((shard, next.checked_sub(1)?)))
        .collect();
    let mut resume = from;
    for (shard, client, subscription) in opened {
        if let Some(started) = subscription.start_offset().or(subscription.live_offset()) {
            resume.entry(shard).or_insert(started);
        }
        tasks.push(tokio::spawn(forward_shard(
            Arc::clone(cluster),
            tenant_id.to_string(),
            namespace.to_string(),
            stream.to_string(),
            shard,
            client,
            subscription,
            tx.clone(),
            Arc::clone(&stop),
        )));
    }

    Ok(ShardedSubscription {
        events: rx,
        shards,
        positions,
        resume,
        stop,
        tasks,
    })
}

/// Pump one shard into the shared channel, re-establishing it on its own.
///
/// A shard failing is reported and retried here rather than propagated, which
/// is the requirement that matters: losing one shard's owner must not tear down
/// the other three.
#[allow(clippy::too_many_arguments)]
async fn forward_shard(
    cluster: Arc<Client>,
    tenant_id: String,
    namespace: String,
    stream: String,
    shard: u32,
    client: Arc<Connection>,
    subscription: Subscription,
    tx: mpsc::Sender<ShardEvent>,
    stop: Arc<AtomicBool>,
) {
    // The client and the subscription are held together because they have to
    // live together: dropping the client closes the connection its events
    // arrive on. Replacing the pair on reconnect drops the old connection,
    // which is the point.
    let mut feed = (client, subscription);
    // The last offset this task actually forwarded, so a reconnect resumes
    // after it rather than at whatever the original call asked for.
    let mut last_offset: Option<u64> = None;
    // Where the old owner said to resume, when following a move failed and the
    // reconnect loop below has to do it instead.
    let mut moved_resume_from: Option<u64> = None;
    // Where to resume after the subscription fell behind.
    let mut lag_resume_from: Option<u64> = None;

    loop {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        let error = match feed.1.next_event().await {
            Ok(Some(event)) => {
                if let Some(offset) = event.offset {
                    last_offset = Some(last_offset.map_or(offset, |seen| seen.max(offset)));
                }
                if tx.send(ShardEvent::Record { shard, event }).await.is_err() {
                    // The receiver is gone, so nothing is reading any shard.
                    return;
                }
                continue;
            }
            Ok(None) => match feed.1.shard_moved().cloned() {
                Some(moved) => {
                    let resume_from = moved.resume_from;
                    if tx
                        .send(ShardEvent::ShardMoved {
                            shard,
                            moved: moved.clone(),
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                    match cluster
                        .follow_moved_shard(
                            &tenant_id,
                            &namespace,
                            &stream,
                            shard,
                            &moved,
                            last_offset,
                            feed.1.start_offset().or(feed.1.live_offset()),
                        )
                        .await
                    {
                        Ok(next) => {
                            feed = next;
                            continue;
                        }
                        Err(err) => {
                            moved_resume_from = resume_from;
                            err
                        }
                    }
                }
                // Reconnecting would only be refused for a stream that is gone.
                None if feed.1.stream_deleted() => {
                    let _ = tx.send(ShardEvent::StreamDeleted { shard }).await;
                    return;
                }
                // A clean end of stream is still the loss of this shard's feed:
                // the broker closed it, and the other shards are still going.
                None => anyhow::anyhow!("the shard's event stream ended"),
            },
            Err(err) => {
                if let Some(lagged) = err.downcast_ref::<crate::SubscriptionLagged>() {
                    let started = feed.1.start_offset().or(feed.1.live_offset());
                    lag_resume_from = Some(resume_after_lag(last_offset, started, lagged));
                }
                err
            }
        };
        let started = feed.1.start_offset().or(feed.1.live_offset());
        let resumes = last_offset
            .or(lag_resume_from)
            .or(moved_resume_from)
            .or(started);
        let error = ShardError::new(error, resumes.is_none().then_some(Missed::Unknown));

        if stop.load(Ordering::Relaxed) {
            return;
        }
        if tx
            .send(ShardEvent::ShardLost { shard, error })
            .await
            .is_err()
        {
            return;
        }

        // Re-establish, indefinitely. Giving up would turn a recoverable
        // failure into permanent silence on this shard, and the application has
        // already been told it is down.
        let cursor = std::sync::atomic::AtomicUsize::new(0);
        loop {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            tokio::time::sleep(RECONNECT_BACKOFF).await;
            // Resume after what was forwarded, or where a moved shard's old
            // owner said. `Latest` only with neither — there is no offset to
            // resume from, and replaying from the start would duplicate a
            // history the caller never asked for.
            let at = Some(match lag_resume_from {
                Some(from) => StartPosition::Offset(from),
                None => resume_position(
                    last_offset,
                    moved_resume_from,
                    feed.1.start_offset().or(feed.1.live_offset()),
                ),
            });
            // Every feed may have been opened on the entry connection, so
            // when that is the one lost, the client moves to a broker that
            // answers before asking again. Asking the dead one never succeeds.
            let reopened = cluster
                .reopen_after_loss(&feed.0, |entry_failed| {
                    let cluster = &cluster;
                    let cursor = &cursor;
                    let tenant_id = &tenant_id;
                    let namespace = &namespace;
                    let stream = &stream;
                    async move {
                        cluster
                            .subscribe_shard_rotating(
                                cursor,
                                Some(&entry_failed),
                                tenant_id,
                                namespace,
                                stream,
                                shard,
                                at,
                            )
                            .await
                    }
                })
                .await;
            match reopened {
                Ok(next) => {
                    feed = next;
                    moved_resume_from = None;
                    lag_resume_from = None;
                    if tx.send(ShardEvent::ShardRecovered { shard }).await.is_err() {
                        return;
                    }
                    break;
                }
                // The records between the resume point and the oldest retained
                // one are gone for good. Retrying the same offset would never
                // succeed, so say so and resume at the oldest.
                Err(err) => {
                    if let Some(skipped) = trimmed_past(&err) {
                        let floor = skipped.available;
                        lag_resume_from = Some(floor);
                        let missed = Missed::Range(skipped.requested..floor);
                        let error = ShardError {
                            then: Some(format!(
                                "resuming at {floor}, records before it are skipped"
                            )),
                            ..ShardError::new(err, Some(missed))
                        };
                        if tx
                            .send(ShardEvent::ShardLost { shard, error })
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }
            }
        }
    }
}

/// The refusal of a subscribe that asked below the oldest retained offset.
fn trimmed_past(err: &anyhow::Error) -> Option<crate::SubscribeCursorError> {
    let cursor = err.downcast_ref::<crate::SubscribeCursorError>()?;
    (cursor.reason == felix_wire::CursorErrorReason::TooOld).then(|| cursor.clone())
}

/// Where a shard resumes after it fell behind: after the last event it
/// delivered, or where it started if it delivered none.
///
/// Not the broker's `resume_from`: that is where its subscriber queue first
/// dropped, and a frame dropped further along, in the connection writer's
/// queue for this subscription, can sit below it. Resuming after the last
/// event replays those too. `resume_from` is used only with nothing else to
/// go on.
fn resume_after_lag(
    last_offset: Option<u64>,
    started: Option<u64>,
    lagged: &crate::SubscriptionLagged,
) -> u64 {
    last_offset
        .map(|last| last.saturating_add(1))
        .or(started)
        .unwrap_or(lagged.resume_from)
}
