//! Subscribing: live delivery, resuming from a position, and paging history
//! off disk.

use std::collections::VecDeque;
use std::sync::Arc;

use bytes::Bytes;
use felix_wire::StartPosition;

use super::{Broker, StreamHandle};
use crate::error::{BrokerError, NotReadable, Result};
use crate::stream::{ReadBound, Subscription, SubscriptionGuard};

/// How often a history read waiting for the committed mark looks again
/// without being woken. The mark wakes it when it moves; this catches a bound
/// that changed another way, such as a lapsed lease.
pub(super) const COMMIT_RECHECK: std::time::Duration = std::time::Duration::from_millis(250);

/// How long a read on a Raft member waits for a trim it holds to commit
/// before it is refused as retryable.
const PENDING_TRIM_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

impl Broker {
    /// Subscribe to records published to one shard from now on.
    pub async fn subscribe(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<Subscription> {
        self.subscribe_sized(tenant_id, namespace, stream, shard, None)
            .await
    }

    /// [`Broker::subscribe`] with this subscriber's queue holding
    /// `queue_capacity` envelopes instead of the stream's default. The caller
    /// bounds it; the stream's overflow policy still applies.
    pub async fn subscribe_sized(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        queue_capacity: Option<usize>,
    ) -> Result<Subscription> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        // Before the catch-up: a lagging follower's tail can sit below a
        // trim the leader answered, and the catch-up would deliver what it
        // then applies below the floor.
        let at = (tenant_id, namespace, stream, shard);
        let unconfirmed = self.before_floor_read(&handle.state, at, true).await?;
        handle.catch_up_unwatched().await;
        // A follower's log pass may still be delivering what it applied
        // below the read index when this registers, so the subscriber
        // starts where the barrier left the member.
        let skip_below = match unconfirmed {
            None => barrier_start(&handle.state).await?,
            Some(_) => None,
        };
        let stream_state = handle.state;
        let (subscriber_id, receiver) = stream_state.register_subscriber_sized(queue_capacity);
        let subscription = Subscription {
            receiver,
            guard: SubscriptionGuard {
                stream_state: Arc::downgrade(&stream_state),
                subscriber_id,
            },
            pending: VecDeque::new(),
            skip_below,
        };
        self.after_tail_join(at, unconfirmed).await?;
        Ok(subscription)
    }

    /// A cursor positioned at the tail of the stream shard.
    ///
    /// For a durable stream the log is authoritative, not the replay ring. A
    /// publish can consume offsets without reaching the ring — a cancelled
    /// request does exactly that — so the ring's counter can sit behind the
    /// durable tail. Handing out a cursor from the ring would then name a
    /// position that is already in the past on disk, and replaying from it
    /// fails as too old rather than resuming where the caller actually was.
    /// The tail is read after appends already started have landed, so a
    /// cancelled publish still being written is not left above the cursor.
    ///
    /// On a `Quorum` stream the tail is the committed mark: a position past it
    /// may name records a failover replaces.
    pub async fn cursor_tail(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<Cursor> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;

        let next_seq = match &handle.state.durable {
            Some(log) => committed_tail(
                handle.state.read_bound(),
                log.settled_tail_offset().await?,
                stream,
                shard,
            )?,
            None => handle.state.tail_seq(),
        };
        Ok(Cursor { next_seq })
    }

    /// Subscribe from an earlier position, replaying from the in-memory ring.
    /// A position older than the ring still holds is an error.
    pub async fn subscribe_with_cursor(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        cursor: Cursor,
    ) -> Result<(Vec<Bytes>, Subscription)> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        let stream_state = handle.state;
        if let Some(log) = &stream_state.durable {
            let at = (tenant_id, namespace, stream, shard);
            self.before_floor_read(&stream_state, at, false).await?;
            await_pending_trim(log, Some(cursor.next_seq), stream, shard).await?;
        }

        // Backlog and registration are captured together. Taking the snapshot
        // first and registering after left a window in which a publish landed
        // in neither: appended after the snapshot, fanned out to a subscriber
        // list that did not yet include this one.
        let (backlog, subscriber_id, receiver) = stream_state
            .register_with_backlog(cursor.next_seq)
            .map_err(|oldest| match &stream_state.durable {
                Some(log) => log.too_old(oldest, cursor.next_seq),
                None => BrokerError::CursorTooOld {
                    oldest,
                    requested: cursor.next_seq,
                    trim_headers: None,
                },
            })?;
        let guard = SubscriptionGuard {
            stream_state: Arc::downgrade(&stream_state),
            subscriber_id,
        };
        if let Some(log) = &stream_state.durable {
            refuse_below_floor(log, cursor.next_seq)?;
        }
        Ok((
            backlog,
            Subscription {
                receiver,
                guard,
                pending: VecDeque::new(),
                // A publish that claimed this offset before the ring saw it
                // will arrive live; the caller asked to resume at `next_seq`.
                skip_below: Some(cursor.next_seq),
            },
        ))
    }

    /// Subscribe from a chosen position, joining stored history to live
    /// delivery without a gap or a duplicate.
    ///
    /// The ordering is what makes this correct, and it is not the obvious one.
    /// The live subscription is registered **first**, clamped to the oldest
    /// entry the replay ring still holds, and only then is the older history
    /// read from disk. Registering first pins the live edge: every record from
    /// `backlog_start` onward is already captured, either in the returned
    /// backlog or on the subscription's receiver. The disk range left to serve,
    /// `[requested, backlog_start)`, is therefore closed -- it cannot grow, and
    /// nothing can be evicted out of it into a gap while it is being read.
    ///
    /// Reading history first and subscribing after is the version that looks
    /// natural and loses records: publishes landing between the read and the
    /// registration reach neither.
    ///
    /// The caller delivers in three phases: `history` (paged from disk),
    /// then `backlog`, then whatever arrives on the subscription.
    ///
    /// On a `Quorum` stream `Latest` is the committed mark, not the tail, and
    /// the history must be read with [`Broker::read_committed`], which waits
    /// for the mark. An offset up to the tail is still accepted: a reader that
    /// saw it from an earlier leader resumes here once the mark reaches it.
    pub async fn subscribe_from(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: StartPosition,
    ) -> Result<ResumedSubscription> {
        self.subscribe_from_sized(tenant_id, namespace, stream, shard, start, None)
            .await
    }

    /// [`Broker::subscribe_from`] with a queue capacity, as
    /// [`Broker::subscribe_sized`] takes it.
    pub async fn subscribe_from_sized(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: StartPosition,
        queue_capacity: Option<usize>,
    ) -> Result<ResumedSubscription> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        let stream_state = handle.state;
        let durable = stream_state.durable.clone();

        let at = (tenant_id, namespace, stream, shard);
        let unconfirmed = self
            .before_floor_read(&stream_state, at, start == StartPosition::Latest)
            .await?;
        let Position {
            requested,
            joined,
            live,
        } = resolve_position(&stream_state, stream, shard, start).await?;

        let crate::stream::Clamped {
            ring_start,
            backlog,
            backlog_start,
            subscriber_id,
            receiver,
        } = stream_state.register_clamped(requested, queue_capacity);
        // Built the moment the subscriber exists, so every error path below
        // releases the registration by `Drop` instead of stranding a closed
        // sender in the registry for the publish path to reap later. Repeated
        // rejected subscribes would otherwise grow the registry without ever
        // touching the per-connection subscription cap.
        let guard = SubscriptionGuard {
            stream_state: Arc::downgrade(&stream_state),
            subscriber_id,
        };

        // Anything older than the ring has to come from disk, and only a
        // durable stream has any. For an in-memory stream this is the same
        // "your cursor is too old" condition `subscribe_with_cursor` reports.
        // What lies between `ring_start` and the backlog was in the ring and
        // is paged from it.
        let history = if requested < backlog_start {
            if durable.is_none() && requested < ring_start {
                return Err(BrokerError::CursorTooOld {
                    oldest: ring_start,
                    requested,
                    trim_headers: None,
                });
            }
            Some(HistoryRange {
                from_offset: requested,
                until_offset: backlog_start,
            })
        } else {
            None
        };

        if let Some(log) = &durable {
            refuse_below_floor(log, requested)?;
        }
        self.after_tail_join(at, unconfirmed).await?;

        Ok(ResumedSubscription {
            history,
            backlog,
            backlog_start,
            // `tail` was read before registering, so anything published since
            // is at or past it and already captured: the join has no gap.
            join: durable.as_ref().map(|_| JoinOffsets {
                start_offset: joined,
                live_offset: live,
            }),
            subscription: Subscription {
                receiver,
                guard,
                pending: VecDeque::new(),
                skip_below: Some(requested),
            },
        })
    }

    /// A bounded read of `[start, end)` that needs no subscriber: when `end`
    /// is at or below where a reader of the history has everything, returns
    /// where the range begins so the caller pages it with
    /// [`Broker::read_committed`]. `None` when `end` lies past that, and the
    /// range needs [`Broker::subscribe_from`] to reach live delivery.
    ///
    /// A range below the tail cannot grow, so reading it needs no
    /// registration to pin the live edge.
    pub async fn history_to(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: StartPosition,
        end: u64,
    ) -> Result<Option<JoinOffsets>> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        let Some(log) = handle.state.durable.clone() else {
            return Err(BrokerError::StreamNotDurable {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                stream: stream.to_string(),
            });
        };
        let at = (tenant_id, namespace, stream, shard);
        // Nothing registers, so a leader deposed after this has nothing
        // to end: the bound is still one it led at.
        self.before_floor_read(&handle.state, at, start == StartPosition::Latest)
            .await?;
        let position = resolve_position(&handle.state, stream, shard, start).await?;
        refuse_below_floor(&log, position.requested)?;
        Ok((end <= position.live).then_some(JoinOffsets {
            start_offset: position.joined,
            live_offset: position.live,
        }))
    }

    /// Read persisted records for a durable stream, starting at `from_offset`.
    ///
    /// This is the historical replay path, and it is deliberately separate from
    /// [`Broker::subscribe_with_cursor`]. Cursor replay serves the recent tail
    /// out of memory and hands back a live subscription in the same call, so it
    /// cannot also stream an arbitrarily long history without either buffering
    /// it all or leaving a hole between the history and the live edge.
    ///
    /// This call pages instead: it returns at most `max_bytes` of payload (and
    /// no more than the storage layer's per-read record cap), and the caller
    /// advances by the last returned offset. An empty result means the reader
    /// has caught up with the tail.
    ///
    /// For a durable stream a cursor's sequence number is the same value as a
    /// record's offset, so a `Cursor` obtained from [`Broker::cursor_tail`] can
    /// be used here directly via [`Cursor::next_seq`].
    ///
    /// Returns [`BrokerError::StreamNotDurable`] for an in-memory stream, whose
    /// history exists only in the bounded replay ring.
    pub async fn read_durable(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        from_offset: u64,
        max_bytes: usize,
    ) -> Result<Vec<felix_storage::log::LogRecord>> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        let Some(log) = &handle.state.durable else {
            return Err(BrokerError::StreamNotDurable {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                stream: stream.to_string(),
            });
        };
        let at = (tenant_id, namespace, stream, shard);
        self.before_floor_read(&handle.state, at, false).await?;
        log.read_from(from_offset, max_bytes).await
    }

    /// [`Broker::read_durable`], stopping at the committed mark.
    ///
    /// What a subscription's history is read with. Below the mark it reads as
    /// `read_durable` does and cuts the page at the mark. At the mark it waits
    /// for it to move, since the history range a resume is given is closed and
    /// every record in it is on its way to being committed or to being refused
    /// with the shard. Empty only once `from_offset` is at the log's tail.
    /// [`BrokerError::NotReadable`] when this broker stops serving the shard
    /// meanwhile, so the reader resumes on whoever serves it now.
    pub async fn read_committed(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        from_offset: u64,
        max_bytes: usize,
    ) -> Result<Vec<felix_storage::log::LogRecord>> {
        let at = (tenant_id, namespace, stream, shard);
        match self.read_page(at, from_offset, max_bytes, false).await? {
            Page::Log(records) => Ok(records),
            Page::Ring(_) => unreachable!("a page from the ring was not asked for"),
        }
    }

    /// [`Broker::read_committed`], served from the replay ring while the
    /// ring still holds `from_offset`, so a resume inside the ring reads no
    /// disk. What the ring holds at an offset is what the log holds there:
    /// it takes only records that are durable at the stream's ack level, and
    /// the page is cut at the same committed mark and refused below the same
    /// floor. Where the ring no longer holds `from_offset`, or has a hole
    /// there, the log is read.
    ///
    /// An in-memory stream has only the ring: once it no longer holds
    /// `from_offset` the records there are gone, and this fails with
    /// [`BrokerError::CursorTooOld`] rather than skip them.
    pub async fn read_replay(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        from_offset: u64,
        max_bytes: usize,
    ) -> Result<Vec<RingRecord>> {
        let at = (tenant_id, namespace, stream, shard);
        Ok(
            match self.read_page(at, from_offset, max_bytes, true).await? {
                Page::Ring(records) => records,
                Page::Log(records) => records
                    .into_iter()
                    .map(|record| RingRecord {
                        offset: record.offset,
                        payload: record.payload,
                        publisher: record.publisher,
                        headers: record.headers.map(|block| *block),
                        timestamp_micros: Some(record.timestamp_micros),
                    })
                    .collect(),
            },
        )
    }

    async fn read_page(
        &self,
        (tenant_id, namespace, stream, shard): (&str, &str, &str, u32),
        from_offset: u64,
        max_bytes: usize,
        mut ring: bool,
    ) -> Result<Page> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        if ring && handle.state.durable.is_none() {
            return match handle.state.ring_page(from_offset, u64::MAX, max_bytes) {
                Some(records) => Ok(Page::Ring(records)),
                None => Err(BrokerError::CursorTooOld {
                    oldest: handle.state.oldest_seq(),
                    requested: from_offset,
                    trim_headers: None,
                }),
            };
        }
        let Some(log) = &handle.state.durable else {
            return Err(BrokerError::StreamNotDurable {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                stream: stream.to_string(),
            });
        };
        let at = (tenant_id, namespace, stream, shard);
        self.before_floor_read(&handle.state, at, false).await?;
        await_pending_trim(log, Some(from_offset), stream, shard).await?;
        let mut from_offset = from_offset;
        loop {
            let appended = Arc::clone(&handle.state.appended);
            let moved = appended.notified();
            tokio::pin!(moved);
            // Registered before the bound is read, so a mark moving in between
            // still wakes this.
            moved.as_mut().enable();
            let bound = handle.state.read_bound();
            let below = match bound {
                ReadBound::Unbounded => Some(u64::MAX),
                ReadBound::Committed(mark) => Some(mark),
                _ => None,
            };
            if ring
                && let Some(until) = below
                && let Some(records) = handle.state.ring_page(from_offset, until, max_bytes)
            {
                // Checked after the copy, against the floor `read_from`
                // refuses below. The floor only rises, so a trim that landed
                // before the copy ended is seen here even when the ring has
                // not dropped its entries yet.
                if from_offset >= log.readable_base()
                    && log
                        .raft_pending_trim_floor()
                        .is_none_or(|floor| from_offset >= floor)
                {
                    return Ok(Page::Ring(records));
                }
                ring = false;
                await_pending_trim(log, Some(from_offset), stream, shard).await?;
                continue;
            }
            match bound {
                ReadBound::Unbounded => {
                    return Ok(Page::Log(log.read_from(from_offset, max_bytes).await?));
                }
                ReadBound::Committed(mark) if from_offset < mark => {
                    let mut records = log.read_from(from_offset, max_bytes).await?;
                    records.retain(|record| record.offset < mark);
                    if !records.is_empty() {
                        return Ok(Page::Log(records));
                    }
                    // Nothing below the mark but generation-start records,
                    // which `read_from` leaves out. Empty means the tail to a
                    // caller, so wait at the mark instead.
                    from_offset = mark;
                    continue;
                }
                ReadBound::Refused => {
                    return Err(not_readable(stream, shard, NotReadable::Refused));
                }
                ReadBound::Committed(_) | ReadBound::Settling => {}
            }
            // A poisoned log's durable offset is as far as it will ever get.
            let end = match log.poisoned_read_end() {
                Some(end) => end,
                None => log.tail_offset().await?,
            };
            if from_offset >= end {
                return Ok(Page::Log(Vec::new()));
            }
            let _ = tokio::time::timeout(COMMIT_RECHECK, moved).await;
        }
    }

    /// The first offset on a durable stream shard whose record was appended
    /// at or after `at_micros`, searching only what a subscriber may read.
    /// `None` when no such record is readable yet, so `latest` is where to
    /// wait for one. See [`StreamLog::offset_for_time`] for how exact it is.
    ///
    /// [`StreamLog::offset_for_time`]: crate::StreamLog::offset_for_time
    pub async fn offset_for_time(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        at_micros: u64,
    ) -> Result<Option<u64>> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        let Some(log) = &handle.state.durable else {
            return Err(BrokerError::StreamNotDurable {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                stream: stream.to_string(),
            });
        };
        // The barrier, so a publish acknowledged before the lookup is
        // under the bound; a lookup that cannot pass it fails retryably
        // rather than answer "nothing yet".
        let at = (tenant_id, namespace, stream, shard);
        self.before_floor_read(&handle.state, at, false).await?;
        let until = committed_tail(
            handle.state.read_bound(),
            log.settled_tail_offset().await?,
            stream,
            shard,
        )?;
        Ok(log
            .offset_for_time(at_micros, until)
            .await?
            .map(|(offset, _)| offset))
    }

    /// Before a read of committed records from `from`, for a path that reads
    /// the log itself (a Kafka fetch): ask the engine, as a resume does, and
    /// wait out a trim pending above `from`. `NotReadable` is retryable.
    pub async fn before_history_read(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        from: u64,
    ) -> Result<()> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        let at = (tenant_id, namespace, stream, shard);
        self.before_handle_read(&handle, at, from).await
    }

    /// [`Broker::before_history_read`] on a handle the caller already
    /// resolved for the shard `at` names.
    pub async fn before_handle_read(
        &self,
        handle: &StreamHandle,
        at: (&str, &str, &str, u32),
        from: u64,
    ) -> Result<()> {
        let Some(log) = &handle.state.durable else {
            return Ok(());
        };
        self.before_floor_read(&handle.state, at, false).await?;
        await_pending_trim(log, Some(from), at.2, at.3).await
    }

    /// Ask the engine, when one serves `stream`'s log here, whether a read
    /// may be served now. `tail` for one that starts at the committed tail.
    /// `Some(term)` when a leader let a tail read through on `term` with no
    /// round: a subscriber it registers goes to [`Broker::after_tail_join`].
    pub(super) async fn before_floor_read(
        &self,
        state: &crate::stream::StreamState,
        (tenant_id, namespace, stream, shard): (&str, &str, &str, u32),
        tail: bool,
    ) -> Result<Option<u64>> {
        let Some(reads) = self.follower_reads.get() else {
            return Ok(None);
        };
        if !state.engine_log || state.durable.is_none() {
            return Ok(None);
        }
        reads
            .before_read(tenant_id, namespace, stream, shard, tail)
            .await
            .map_err(|reason| not_readable(stream, shard, reason))
    }

    /// Once a tail subscriber is registered: the leader that let it through
    /// may have been deposed before it registered, after its term's
    /// subscribers were ended. On an error the caller drops the
    /// subscription, which releases the registration.
    async fn after_tail_join(
        &self,
        (tenant_id, namespace, stream, shard): (&str, &str, &str, u32),
        unconfirmed: Option<u64>,
    ) -> Result<()> {
        let (Some(term), Some(reads)) = (unconfirmed, self.follower_reads.get()) else {
            return Ok(());
        };
        reads
            .after_tail_join(tenant_id, namespace, stream, shard, term)
            .await
            .map_err(|reason| not_readable(stream, shard, reason))
    }

    /// Number of subscriber slots currently registered for a stream.
    ///
    /// Exposed for tests that need to prove a failed subscribe left nothing
    /// behind: a stranded registration is invisible from the outside until some
    /// later publish happens to reap it.
    pub async fn registered_subscribers(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<usize> {
        let handle = self
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await?;
        Ok(handle.state.subscriber_count())
    }
}

/// Where a start position lands in a shard, resolved against its tail.
struct Position {
    /// The first offset to deliver.
    requested: u64,
    /// The start reported to the subscriber, past generation-start records the
    /// log ends with when it asked for `latest`.
    joined: u64,
    /// Where a reader of the history has everything that was in the stream:
    /// the tail, or on an engine's log the committed tail.
    live: u64,
}

/// Resolve `start` for a subscription to the shard behind `stream_state`.
///
/// Fails with [`BrokerError::CursorInFuture`] for an offset past the tail and
/// refuses a shard that is not readable here.
async fn resolve_position(
    stream_state: &Arc<crate::stream::StreamState>,
    stream: &str,
    shard: u32,
    start: StartPosition,
) -> Result<Position> {
    let durable = stream_state.durable.clone();
    if let Some(log) = &durable {
        // `Latest` starts at this member's committed tail. That is above
        // every answered floor only once the member has applied the
        // leader's read index, which `before_floor_read` saw to: a lagging
        // follower's tail can sit below a trim it has not received.
        let from = match start {
            StartPosition::Latest => Some(u64::MAX),
            StartPosition::Earliest => None,
            StartPosition::Offset(offset) => Some(offset),
        };
        await_pending_trim(log, from, stream, shard).await?;
    }
    let tail = match &durable {
        Some(log) => log.tail_offset().await?,
        None => stream_state.tail_seq(),
    };
    // Only a log has offsets to bound; an in-memory stream's ring is its
    // whole story.
    let bound = match &durable {
        Some(_) => stream_state.read_bound(),
        None => ReadBound::Unbounded,
    };
    if bound == ReadBound::Refused {
        return Err(not_readable(stream, shard, NotReadable::Refused));
    }
    // Resolve the requested position to an offset before touching the ring.
    // `Latest` is the tail read above rather than a second read, so it
    // joins exactly where the reported live edge is.
    let requested = match start {
        StartPosition::Latest => committed_tail(bound, tail, stream, shard)?,
        StartPosition::Earliest => match &durable {
            // The oldest offset a reader is served, which retention and
            // head trims raise. Never 0 for a trimmed stream.
            Some(log) => log.readable_base(),
            None => stream_state.oldest_seq(),
        },
        StartPosition::Offset(offset) => offset,
    };
    // Resuming past the tail would register for live delivery and then hand
    // over records *below* the requested offset -- the opposite of what was
    // asked for. Rejected rather than silently reinterpreted; a client that
    // wants to wait for an offset that does not exist yet should ask for
    // `Latest` and track its own position.
    if requested > tail {
        return Err(BrokerError::CursorInFuture { requested, tail });
    }

    // `latest` is reported before the generation-start records the log
    // ends with. They are never delivered, so a client reading history up
    // to the raw tail would wait for one, and the first event's
    // `skipped_before` would reach below the reported start. Registration
    // still uses `requested`: nothing in between is ever delivered.
    let joined = match (&durable, start) {
        (Some(log), StartPosition::Latest) => log.event_end(0, requested).await?,
        _ => requested,
    };
    // Where a reader of the history has everything that was in the stream.
    // Reported past a trailing generation-start record, a reader that
    // caught up would wait at it for an event that never comes. On an
    // engine's log that is the committed tail: records past it reach the
    // subscriber live once they commit, so they count as written after.
    // A shard still settling knows nothing committed yet, so it is refused
    // here as `Latest` is, rather than reported at the raw tail.
    let edge = if stream_state.engine_log {
        committed_tail(bound, tail, stream, shard)?.max(requested)
    } else {
        tail
    };
    let live = match &durable {
        Some(log) => log.event_end(joined, edge).await?,
        None => tail,
    };
    Ok(Position {
        requested,
        joined,
        live,
    })
}

/// The durable `tail` as a reader may see it.
pub(super) fn committed_tail(bound: ReadBound, tail: u64, stream: &str, shard: u32) -> Result<u64> {
    match bound {
        ReadBound::Unbounded => Ok(tail),
        ReadBound::Committed(mark) => Ok(mark.min(tail)),
        ReadBound::Settling => Err(not_readable(stream, shard, NotReadable::Settling)),
        ReadBound::Refused => Err(not_readable(stream, shard, NotReadable::Refused)),
    }
}

/// Wait until a Raft member has seen committed every trim its log holds
/// whose floor is above `from`, the read's start (`None` for the earliest
/// readable offset). A read at or above every pending floor goes ahead.
///
/// The leader answers a trim once it commits, and a member's floor applies
/// only once its own commit passes the trim, which on a follower or a member
/// restarted behind it comes later. Reading before then could serve records
/// below a floor a client was already told about. A follower that never got
/// the trim entry is brought up to it first by `Broker::before_floor_read`:
/// see `docs/per-shard-raft.md`, "Head trims".
pub(super) async fn await_pending_trim(
    log: &crate::StreamLog,
    from: Option<u64>,
    stream: &str,
    shard: u32,
) -> Result<()> {
    let held = || {
        log.raft_pending_trim_floor()
            .is_some_and(|floor| from.is_none_or(|from| from < floor))
    };
    if !held() {
        return Ok(());
    }
    let deadline = tokio::time::Instant::now() + PENDING_TRIM_WAIT;
    while held() {
        if tokio::time::Instant::now() >= deadline {
            return Err(not_readable(stream, shard, NotReadable::Settling));
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    Ok(())
}

/// Where a tail subscriber on an engine's log starts once the read barrier
/// passed: the member's committed tail, and never below its floor. `None`
/// for any other stream.
async fn barrier_start(state: &crate::stream::StreamState) -> Result<Option<u64>> {
    let Some(log) = state.durable.as_ref().filter(|_| state.engine_log) else {
        return Ok(None);
    };
    let tail = log.tail_offset().await?;
    let committed = match state.read_bound() {
        ReadBound::Committed(mark) => mark.min(tail),
        ReadBound::Unbounded => tail,
        ReadBound::Settling | ReadBound::Refused => 0,
    };
    Ok(Some(committed.max(log.readable_base())))
}

/// Refuse a durable read from `requested` below the readable base, checked
/// after the reader registered.
///
/// The ring only knows its own oldest entry. A trim held for the committed
/// mark has raised the log's floor but not yet dropped the ring below it, and
/// retention moves the base without touching the ring at all. Checked after
/// registration, a trim acknowledged before the reader registered is always
/// seen here.
/// What [`Broker::read_page`] read from: the replay ring, or the log.
enum Page {
    Ring(Vec<RingRecord>),
    Log(Vec<felix_storage::log::LogRecord>),
}

fn refuse_below_floor(log: &crate::StreamLog, requested: u64) -> Result<()> {
    let oldest = log.readable_base();
    if requested < oldest {
        return Err(log.too_old(oldest, requested));
    }
    Ok(())
}

pub(super) fn not_readable(stream: &str, shard: u32, reason: NotReadable) -> BrokerError {
    BrokerError::NotReadable {
        stream: stream.to_string(),
        shard,
        reason,
    }
}

/// A position in a stream shard: the offset of the next record to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cursor {
    next_seq: u64,
}

impl Cursor {
    /// The offset of the next record.
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }
}

/// A subscription resumed from a position, with the history needed to reach it.
///
/// Deliver in order: `history` (paged from disk by the caller, so an arbitrarily
/// long backlog is never buffered here), then `backlog`, then the live
/// subscription. The three are contiguous by construction.
#[derive(Debug)]
pub struct ResumedSubscription {
    /// Older records to page off disk, or `None` when the ring covered the
    /// whole request.
    pub history: Option<HistoryRange>,
    /// Records already in the replay ring, each with its own offset.
    ///
    /// Offsets are carried rather than derived because the ring can contain
    /// holes -- a publish that took disk offsets and was cancelled before
    /// reaching the ring leaves one. A caller that numbered these sequentially
    /// from `backlog_start` would mislabel everything after a hole.
    pub backlog: Vec<RingRecord>,
    /// Offset of the first backlog entry, and of the live edge when the backlog
    /// is empty.
    pub backlog_start: u64,
    /// Where delivery starts and where it turns live, for a durable stream.
    /// `None` for an in-memory stream, whose events carry no offsets to
    /// compare these against.
    pub join: Option<JoinOffsets>,
    pub subscription: Subscription,
}

/// A record held in the replay ring.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RingRecord {
    pub offset: u64,
    pub payload: Bytes,
    /// The principal that published it, when one was recorded.
    pub publisher: Option<Bytes>,
    /// Its key and headers block, when it has one.
    pub headers: Option<Bytes>,
    /// When it was appended, in microseconds since the Unix epoch. `None` on
    /// an in-memory stream.
    pub timestamp_micros: Option<u64>,
}

/// The disk-backed range a resumed subscription must replay before its backlog.
///
/// Half-open: `[from_offset, until_offset)`. Closed at the moment it is
/// produced, because the live subscription is already registered at
/// `until_offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryRange {
    pub from_offset: u64,
    pub until_offset: u64,
}

/// Where a resumed subscription joins its stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinOffsets {
    /// Where the subscription starts: no event below it is delivered. For
    /// `Latest`, just past the last event, so before any generation-start
    /// records the log ends with, and equal to `live_offset`.
    pub start_offset: u64,
    /// The tail when the subscriber was registered (on an engine's log, the
    /// committed tail), less any generation-start records the log ended
    /// with (they carry no event), never below `start_offset`. Records in
    /// `[start_offset, live_offset)` were already written at join; every
    /// event from `live_offset` on was written after.
    pub live_offset: u64,
}

#[cfg(test)]
mod tests;
