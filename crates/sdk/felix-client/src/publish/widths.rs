//! How many shards each stream has, so a keyed publish can name its shard.
//!
//! Every keyed publish through a client gets its writer from the width the
//! client keeps here, whoever made it: a plain publisher, a `Client`
//! or an idempotent producer. A caller's own idea of the shard never picks
//! the writer, so two callers that disagree about a width cannot put one key
//! on two writers.
//!
//! The broker is told the width each keyed batch was routed by
//! (`publish_width`), and refuses a batch routed by one the stream does not
//! have. So a changed answer is safe to take at any time: nothing sent by the
//! old one lands. A width is asked again every [`REVALIDATE_AFTER`] while the
//! stream is published to, and dropped when a publish is refused with
//! `stale_width` or `not_found`. That is how a client catches a stream deleted
//! and created again at another width without being told.
//!
//! A stream whose width could not be learned, because the ask failed or the
//! broker does not know the stream yet, is taken as one shard wide until a
//! later ask answers. It is asked again every [`UNLEARNED_AFTER`] while the
//! stream is published to. The one shard is declared like any other width, so
//! if the stream is wider the broker refuses its keyed batches: the client
//! cannot tell which shard's writer they belong on.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use ahash::RandomState;
use anyhow::Result;
use bytes::Bytes;
use felix_wire::Message;
use felix_wire::routing::ShardRouting;
use hashbrown::HashMap;
use tokio::time::Instant;

use super::routing::{StreamKey, StreamKeyRef};
use crate::once::Once;

/// How long a learned width is used before it is asked again, against a
/// broker that checks declared widths. Bounds how long fire-and-forget keyed
/// publishes to a stream created again at another width keep being dropped.
pub(crate) const REVALIDATE_AFTER: Duration = Duration::from_secs(5);

/// The same for a width that could not be learned. Shorter, because until it
/// is learned the keyed publishes to a stream with several shards are refused.
pub(crate) const UNLEARNED_AFTER: Duration = Duration::from_millis(200);

/// How long a background re-ask may take before it is given up and the
/// width is asked again on the next interval.
pub(crate) const REVALIDATE_TIMEOUT: Duration = Duration::from_secs(2);

/// Asks the broker for a stream's width and mapping
/// ([`crate::Connection::stream_routing`]).
pub(crate) type LearnWidth = Arc<
    dyn Fn(
            String,
            String,
            String,
        ) -> Pin<Box<dyn Future<Output = Result<(u32, ShardRouting)>> + Send>>
        + Send
        + Sync,
>;

/// The width a stream's keyed publishes are routed by.
#[derive(Debug)]
pub(crate) struct Width {
    pub(crate) shards: u32,
    pub(crate) routing: ShardRouting,
    /// The framed `publish_width` for it.
    pub(crate) declaration: Option<Bytes>,
    /// The broker's answer, not the fallback for a width that could not be
    /// learned.
    pub(crate) learned: bool,
}

impl Width {
    fn fallback(key: StreamKeyRef<'_>) -> Self {
        Self {
            learned: false,
            ..Self::learned(key, 1, ShardRouting::default())
        }
    }

    fn from_answer(key: StreamKeyRef<'_>, answer: Result<(u32, ShardRouting)>) -> Self {
        match answer {
            Ok((shards, routing)) if shards > 0 => Self::learned(key, shards, routing),
            Ok(_) => Self::fallback(key),
            Err(err) => {
                tracing::debug!(
                    stream = key.stream,
                    error = %err,
                    "could not learn the stream's width; taking it as one shard until it answers",
                );
                Self::fallback(key)
            }
        }
    }

    fn learned(key: StreamKeyRef<'_>, shards: u32, routing: ShardRouting) -> Self {
        let declaration = Message::PublishWidth {
            tenant_id: key.tenant_id.to_string(),
            namespace: key.namespace.to_string(),
            stream: key.stream.to_string(),
            shards,
            routing: (!routing.is_modulo()).then_some(routing),
        }
        .encode()
        .ok()
        .map(|frame| frame.encode());
        Self {
            shards,
            routing,
            declaration,
            learned: true,
        }
    }
}

/// One stream's width, set once, and when it is next asked again.
#[derive(Default)]
struct Entry {
    width: Arc<Once<Arc<Width>>>,
    /// Milliseconds since `StreamWidths::origin`. `u64::MAX` while a check is
    /// running, so only one runs.
    due: AtomicU64,
}

/// The widths of the streams one client has made keyed publishes to.
///
/// Not bounded: an entry is a stream name, and evicting one would let it be
/// learned again with a different answer.
pub(crate) struct StreamWidths {
    learn: LearnWidth,
    /// What a background re-ask uses: `learn` unless the client has a
    /// cheaper way to ask (one long-lived stream instead of one per ask).
    recheck: LearnWidth,
    known: Arc<RwLock<HashMap<StreamKey, Arc<Entry>, RandomState>>>,
    /// [`REVALIDATE_AFTER`] and [`REVALIDATE_TIMEOUT`], but for tests.
    check_after: Duration,
    check_timeout: Duration,
    origin: Instant,
}

impl StreamWidths {
    pub(crate) fn new(learn: LearnWidth) -> Self {
        Self {
            recheck: Arc::clone(&learn),
            learn,
            known: Arc::new(RwLock::new(HashMap::with_hasher(RandomState::new()))),
            check_after: REVALIDATE_AFTER,
            check_timeout: REVALIDATE_TIMEOUT,
            origin: Instant::now(),
        }
    }

    /// What this uses to ask a width again, for another cache that should
    /// ask the same way.
    pub(crate) fn recheck(&self) -> LearnWidth {
        Arc::clone(&self.recheck)
    }

    /// Re-ask with `recheck` instead of `learn`.
    pub(crate) fn rechecking_with(mut self, recheck: LearnWidth) -> Self {
        self.recheck = recheck;
        self
    }

    #[cfg(test)]
    pub(crate) fn giving_up_after(mut self, timeout: Duration) -> Self {
        self.check_timeout = timeout;
        self
    }

    #[cfg(test)]
    pub(crate) fn checking_every(mut self, every: Duration) -> Self {
        self.check_after = every;
        self
    }

    /// The shard the broker routes `key` to on this stream, and the width
    /// that says so.
    pub(crate) async fn shard_of(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: &[u8],
    ) -> (u32, Arc<Width>) {
        match self
            .shard_of_by(None, tenant_id, namespace, stream, key)
            .await
        {
            Some(found) => found,
            // Only a runtime that is shutting down.
            None => {
                let key = StreamKeyRef::new(tenant_id, namespace, stream);
                (0, Arc::new(Width::fallback(key)))
            }
        }
    }

    /// [`Self::shard_of`], or `None` if the broker has not said by `deadline`.
    /// The question stays open, so a later publish finds the answer.
    pub(crate) async fn shard_of_by(
        &self,
        deadline: Option<Instant>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: &[u8],
    ) -> Option<(u32, Arc<Width>)> {
        let stream_key = StreamKeyRef::new(tenant_id, namespace, stream);
        let entry = self.entry(stream_key);
        // Concurrent first publishes share one question, and whichever answer
        // lands first is the one every later publish uses.
        let width = match entry.width.get() {
            Some(width) => Arc::clone(width),
            None => {
                let asked = entry.width.get_or_make(deadline, |held| {
                    let asked = (self.learn)(
                        tenant_id.to_string(),
                        namespace.to_string(),
                        stream.to_string(),
                    );
                    let owned = StreamKey::new(tenant_id, namespace, stream);
                    let (entry, origin) = (Arc::clone(&entry), self.origin);
                    let (learned, unlearned) = (self.learned_after(), self.unlearned_after());
                    async move {
                        let width = Width::from_answer(owned.as_ref(), asked.await);
                        let after = if width.learned { learned } else { unlearned };
                        entry
                            .due
                            .store(millis_since(origin) + after, Ordering::Relaxed);
                        held.set(Arc::new(width));
                        Ok(())
                    }
                });
                asked.await.ok()?
            }
        };
        self.check_again_if_due(&entry, stream_key, &width);
        let shard = felix_wire::routing::shard_for_routing(width.routing, width.shards, Some(key));
        Some((shard, width))
    }

    /// Drop what is kept for the stream, so its next keyed publish asks again.
    pub(crate) fn forget(&self, tenant_id: &str, namespace: &str, stream: &str) {
        self.known
            .write()
            .expect("stream widths")
            .remove(&StreamKeyRef::new(tenant_id, namespace, stream));
    }

    /// Ask the width again in the background once it is due. A different
    /// answer replaces the entry, and the broker refuses whatever is still in
    /// flight under the old one. A failed or empty answer keeps what is held.
    fn check_again_if_due(&self, entry: &Arc<Entry>, key: StreamKeyRef<'_>, current: &Width) {
        let due = entry.due.load(Ordering::Relaxed);
        if millis_since(self.origin) < due
            || entry
                .due
                .compare_exchange(due, u64::MAX, Ordering::AcqRel, Ordering::Relaxed)
                .is_err()
        {
            return;
        }
        let learn = Arc::clone(&self.recheck);
        let known = Arc::clone(&self.known);
        let entry = Arc::clone(entry);
        // An answer of one shard still has to replace the fallback.
        let held = current.learned.then_some((current.shards, current.routing));
        let owned = StreamKey::new(key.tenant_id, key.namespace, key.stream);
        let (tenant_id, namespace, stream) = (
            key.tenant_id.to_string(),
            key.namespace.to_string(),
            key.stream.to_string(),
        );
        let (origin, check_timeout) = (self.origin, self.check_timeout);
        let same_again = self.check_after(current) + spread(&owned, self.check_after(current));
        let fresh_again = self.learned_after() + spread(&owned, self.learned_after());
        tokio::spawn(async move {
            // Bounded, so a re-ask that never answers cannot leave `due` at
            // `u64::MAX` and stop the stream from ever being checked again.
            let answer = tokio::time::timeout(
                check_timeout,
                learn(tenant_id.clone(), namespace.clone(), stream.clone()),
            )
            .await;
            let now = millis_since(origin);
            match answer {
                Ok(Ok((shards, routing))) if shards > 0 && Some((shards, routing)) != held => {
                    let width = Width::learned(
                        StreamKeyRef::new(&tenant_id, &namespace, &stream),
                        shards,
                        routing,
                    );
                    let fresh = Arc::new(Entry {
                        width: Arc::new(Once::made(Arc::new(width))),
                        due: AtomicU64::new(now + fresh_again),
                    });
                    let mut known = known.write().expect("stream widths");
                    // Unless it was forgotten or replaced meanwhile.
                    if let Some(slot) = known.get_mut(&owned)
                        && Arc::ptr_eq(slot, &entry)
                    {
                        *slot = fresh;
                    }
                }
                _ => entry.due.store(now + same_again, Ordering::Relaxed),
            }
        });
    }

    fn entry(&self, key: StreamKeyRef<'_>) -> Arc<Entry> {
        if let Some(entry) = self.known.read().expect("stream widths").get(&key) {
            return Arc::clone(entry);
        }
        let mut known = self.known.write().expect("stream widths");
        Arc::clone(
            known
                .entry(StreamKey::new(key.tenant_id, key.namespace, key.stream))
                .or_default(),
        )
    }

    /// Milliseconds until `width` is asked again.
    fn check_after(&self, width: &Width) -> u64 {
        if width.learned {
            return self.learned_after();
        }
        self.unlearned_after()
    }

    fn unlearned_after(&self) -> u64 {
        self.learned_after().min(UNLEARNED_AFTER.as_millis() as u64)
    }

    fn learned_after(&self) -> u64 {
        self.check_after.as_millis() as u64
    }
}

/// Up to a fifth of the interval, different per stream and per check, so a
/// client's streams are not all asked again in the same tick.
fn spread(key: &StreamKey, every: u64) -> u64 {
    let range = every / 5;
    if range == 0 {
        return 0;
    }
    RandomState::new().hash_one(key) % range
}

fn millis_since(origin: Instant) -> u64 {
    origin.elapsed().as_millis() as u64
}
