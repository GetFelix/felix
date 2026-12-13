//! Client half of a cache watch: the handle an application receives changes on.
//!
//! Establishment happens in [`crate::Connection::watch_cache`]; this module owns
//! the read pump that turns the watch's uni stream into typed items, and the
//! types an application consumes.

use bytes::{Bytes, BytesMut};
use felix_wire::{Message, SkipReason};
use quinn::RecvStream;
use tokio::sync::mpsc;

use crate::connection::StreamLease;
use crate::frame_io::read_message_with_limit;
use crate::subscribe::ShardMoved;

/// A live cache watch. Dropping it ends the watch.
#[derive(Debug)]
pub struct CacheWatch {
    items: mpsc::Receiver<CacheWatchItem>,
    resume_offset: u64,
    resnapshot: bool,
    retained_count: Option<u64>,
    refusal: std::sync::Arc<std::sync::OnceLock<crate::BrokerError>>,
    lost: std::sync::Arc<std::sync::OnceLock<crate::SubscriptionLost>>,
    task: tokio::task::JoinHandle<()>,
}

impl CacheWatch {
    /// The watch holds `lease` for as long as its pump runs.
    pub(crate) fn spawn_pump(
        recv: RecvStream,
        lease: StreamLease,
        resume_offset: u64,
        resnapshot: bool,
        retained_count: Option<u64>,
        queue_capacity: usize,
        max_frame_bytes: usize,
    ) -> Self {
        let (tx, rx) = mpsc::channel(queue_capacity.max(1));
        let refusal = std::sync::Arc::new(std::sync::OnceLock::new());
        let pump_refusal = std::sync::Arc::clone(&refusal);
        let lost = std::sync::Arc::new(std::sync::OnceLock::new());
        let pump_lost = std::sync::Arc::clone(&lost);
        let task = tokio::spawn(async move {
            let _lease = lease;
            run_watch_pump(recv, tx, max_frame_bytes, pump_refusal, pump_lost).await
        });
        Self {
            items: rx,
            resume_offset,
            resnapshot,
            retained_count,
            refusal,
            lost,
            task,
        }
    }

    /// The next item, or `None` once the watch has ended — the connection
    /// closed, or the broker ended it (a [`CacheWatchItem::Lagged`] or
    /// [`CacheWatchItem::ShardMoved`] is delivered first when it ended by
    /// falling behind or because its shard moved). [`Self::lost`] says
    /// whether the connection broke.
    pub async fn recv(&mut self) -> Option<CacheWatchItem> {
        self.items.recv().await
    }

    /// Why the broker ended the watch, when it ended it with an error: the
    /// credential the watch was opened with was revoked, for one. Set before
    /// [`Self::recv`] returns `None`, so check it then. Only a broker that
    /// sends error codes fills it.
    pub fn refusal(&self) -> Option<&crate::BrokerError> {
        self.refusal.get()
    }

    /// Set when the watch ended because its connection broke (the broker died,
    /// or the connection timed out or was reset) rather than because the broker
    /// ended it. Set before [`Self::recv`] returns `None`.
    pub fn lost(&self) -> Option<&crate::SubscriptionLost> {
        self.lost.get()
    }

    /// The offset live delivery began at. Everything the broker delivered
    /// before it — replay or snapshot — was already reflected there.
    pub fn resume_offset(&self) -> u64 {
        self.resume_offset
    }

    /// True when the requested `from_offset` predated what compaction kept, so
    /// the watch began with each matching key's *current* value rather than
    /// the collapsed history.
    pub fn resnapshot(&self) -> bool {
        self.resnapshot
    }

    /// How many retained values precede live delivery, when this watch asked
    /// for retained delivery ([`crate::Connection::watch_cache_retained`]).
    ///
    /// `Some(0)` is the defined "no retained value" answer: the key or prefix
    /// held nothing at join, which is not the same as a slow key. After this
    /// many changes have arrived, the watch holds the current state and
    /// everything further is live — equivalently, a change with
    /// `offset >= resume_offset()` is live rather than retained.
    pub fn retained_count(&self) -> Option<u64> {
        self.retained_count
    }
}

impl Drop for CacheWatch {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Which changes a watch asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheWatchFilter {
    /// Exactly this key.
    Key(String),
    /// Every key beginning with this prefix; `""` is every key in the shard.
    Prefix(String),
}

/// One change delivered on a watch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheChange {
    /// The key that changed.
    pub key: String,
    /// The value the key now holds; `None` means the key was deleted.
    pub value: Option<Bytes>,
    /// The cache-log offset of the change. Checkpoint `offset + 1` to resume.
    ///
    /// Offsets are naturally sparse on a filtered watch — other keys' changes
    /// consume them — so a gap here is not a drop signal;
    /// [`CacheWatchItem::Lagged`] is.
    pub offset: u64,
    /// Absolute Unix milliseconds this value expires at; `0` means never.
    pub expires_at_millis: u64,
    /// How many offsets directly below this change the broker passed over
    /// because they hold nothing to deliver. Reserved: always `0` today, as the
    /// broker never passes over a hole in a cache watch (a resume below what a
    /// member kept ends in a resnapshot or `cache_watch_lagged`).
    pub skipped_before: u64,
    /// Why the [`CacheChange::skipped_before`] offsets hold nothing:
    /// [`SkipReason::Removed`] when none were skipped.
    pub skip_reason: SkipReason,
}

/// What a watch yields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheWatchItem {
    /// A key took a new value or was deleted.
    Change(CacheChange),
    /// The watch fell behind and the broker ended it after this. Re-watching
    /// with `from_offset = resume_from` is gapless.
    Lagged { resume_from: u64 },
    /// The shard moved to another broker and the old owner ended the watch
    /// after this. Re-watch on the new owner from `resume_from` when it is
    /// set, and otherwise from the offset after the last change seen.
    ShardMoved(ShardMoved),
}

/// The `key` and `prefix` fields a watch request carries for `filter`.
pub(crate) fn filter_fields(filter: &CacheWatchFilter) -> (Option<String>, Option<String>) {
    match filter {
        CacheWatchFilter::Key(key) => (Some(key.clone()), None),
        CacheWatchFilter::Prefix(prefix) => (None, Some(prefix.clone())),
    }
}

/// The change a `CacheEvent` frame carries. A frame with no `skipped_reason`
/// reads as [`SkipReason::Removed`], which `skipped_before` of zero makes moot.
pub(crate) fn change_of(message: Message) -> CacheChange {
    let Message::CacheEvent {
        key,
        value,
        offset,
        expires_at_millis,
        skipped_before,
        skipped_reason,
    } = message
    else {
        unreachable!("only a CacheEvent frame is a change")
    };
    CacheChange {
        key,
        value,
        offset,
        expires_at_millis,
        skipped_before,
        skip_reason: skipped_reason.unwrap_or_default(),
    }
}

async fn run_watch_pump(
    mut recv: RecvStream,
    tx: mpsc::Sender<CacheWatchItem>,
    max_frame_bytes: usize,
    refusal: std::sync::Arc<std::sync::OnceLock<crate::BrokerError>>,
    lost: std::sync::Arc<std::sync::OnceLock<crate::SubscriptionLost>>,
) {
    let mut frame_scratch = BytesMut::with_capacity(16 * 1024);
    loop {
        let message =
            match read_message_with_limit(&mut recv, &mut frame_scratch, max_frame_bytes).await {
                Ok(Some(message)) => message,
                // EOF, or a broken stream: either way the watch is over, and
                // the closed channel is what tells the application. A broken
                // transport is recorded first, so a follower can tell it from
                // a clean end.
                Ok(None) => break,
                Err(err) => {
                    tracing::debug!(error = %err, "cache watch stream failed");
                    if err.chain().any(|cause| {
                        cause.is::<quinn::ReadError>() || cause.is::<quinn::ReadExactError>()
                    }) {
                        let _ = lost.set(crate::SubscriptionLost {
                            reason: format!("{err:#}"),
                        });
                    }
                    break;
                }
            };
        let item = match message {
            message @ Message::CacheEvent { .. } => CacheWatchItem::Change(change_of(message)),
            Message::CacheWatchLagged { resume_from } => CacheWatchItem::Lagged { resume_from },
            Message::ShardMoved {
                resume_from,
                node_id,
                addr,
                generation,
                ..
            } => CacheWatchItem::ShardMoved(ShardMoved {
                resume_from,
                node_id,
                addr,
                generation,
            }),
            Message::Error {
                message,
                code,
                retry,
                detail,
            } => {
                let err = crate::error::refused("cache watch ended", message, code, retry, detail);
                if let Some(refused) = err.downcast_ref::<crate::BrokerError>() {
                    let _ = refusal.set(refused.clone());
                }
                tracing::debug!(error = %err, "the broker ended a cache watch");
                break;
            }
            other => {
                tracing::debug!(?other, "unexpected message on a cache watch stream");
                break;
            }
        };
        let last = matches!(
            item,
            CacheWatchItem::Lagged { .. } | CacheWatchItem::ShardMoved(_)
        );
        if tx.send(item).await.is_err() {
            break;
        }
        if last {
            // The broker finishes the stream after either signal; nothing
            // after it is worth waiting for.
            break;
        }
    }
}
