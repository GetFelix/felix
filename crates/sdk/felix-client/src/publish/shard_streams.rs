//! Publish streams that each carry one shard.
//!
//! Every publish has to name its shard for these to keep order: one shard
//! split between its own stream and the hashed pool would be on two writers.
//! A `Client` knows every shard; a plain `Connection` learns a stream's
//! width before its first keyed publish to it (`widths`).
//!
//! The broker answers a pipelining stream's publishes in the order the stream
//! carried them, and stops reading the stream once its window is full. On a
//! stream shared by several shards, one shard stuck on a quorum wait holds
//! back answers the others have already committed, then stops the stream. So
//! a publish whose shard is known gets a stream for that shard alone, opened
//! on its first publish on the least-loaded of the client's connections. That
//! also spreads one busy stream's shards over the connections, and so over
//! the broker's listeners. A `Client`, which starts with one connection, opens
//! one per listener as these streams need them. Past the cap, shards share the
//! pool's streams, one per listener for each stream (`lanes`).
//!
//! A shard keeps its stream while the writer lives, so its publishes stay in
//! order. A writer that fails has failed everything it held, so the shard's
//! next publish can open a replacement without reordering anything.
//!
//! Streams are not closed when idle. Closing one safely would mean racing
//! publishes already headed for its queue, and an idle writer is a parked
//! task. The cap bounds what they cost.

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, OnceLock, RwLock};

use ahash::RandomState;
use anyhow::{Context, Result};
use hashbrown::HashMap;
use tokio::sync::Mutex;

use super::cutoff::{Cutoff, deadline};
use super::writer::PublishWorker;
use crate::cluster::{too_late, until};

/// Opens and authenticates one publish stream and starts its writer, given the
/// shard it is for, or its slot in the pool.
pub(crate) type OpenWorker =
    Arc<dyn Fn(u32) -> Pin<Box<dyn Future<Output = Result<PublishWorker>> + Send>> + Send + Sync>;

/// The per-shard publish streams of one client.
pub(crate) struct ShardStreams {
    cap: usize,
    open: OpenWorker,
    slots: Arc<RwLock<Slots>>,
}

#[derive(Default)]
struct Slots {
    by_shard: HashMap<ShardStreamKey, Arc<Slot>, RandomState>,
    /// Set by `Publisher::finish`. Under the same lock as the slots, because
    /// a writer installed after `finish` collected them would take publishes
    /// that nothing flushes.
    closed: bool,
}

/// One shard's stream. Empty until its first publish has opened it, or while
/// an open that failed waits for the next publish to try again.
#[derive(Default)]
struct Slot {
    worker: OnceLock<Arc<PublishWorker>>,
    /// Held by the open in progress, so the shard has one at a time.
    turn: Arc<Mutex<()>>,
}

enum Lookup {
    Closed,
    Live(Arc<PublishWorker>),
    Opening(Arc<Slot>),
    /// No slot, or one whose writer has exited.
    Stale(Option<Arc<Slot>>),
}

impl ShardStreams {
    pub(crate) fn new(cap: usize, open: OpenWorker) -> Self {
        Self {
            cap,
            open,
            slots: Arc::default(),
        }
    }

    /// The writer of the shard's own stream, opened if this is the shard's
    /// first publish. `None` once the cap is taken by other shards: the
    /// caller then uses the pool.
    ///
    /// After [`Self::close`] only a writer that is still running is returned:
    /// it refuses what is queued behind its finish. Any other shard gets an
    /// error.
    ///
    /// An open that fails fails this publish rather than sending it through
    /// the pool. The pool would put the shard on a second writer, and its
    /// publishes could then arrive out of order.
    ///
    /// The open goes on if this call is dropped or cut off. Were it dropped
    /// too, an open slower than every caller's deadline would start again on
    /// each publish and never finish. One that is still going at
    /// [`Self::close`] is dropped when it is done.
    pub(crate) async fn worker(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        cutoff: Option<&Cutoff>,
    ) -> Result<Option<Arc<PublishWorker>>> {
        const OPENING: &str = "opening a publish stream";
        if self.cap == 0 {
            return Ok(None);
        }
        let key = ShardStreamKeyRef {
            tenant_id,
            namespace,
            stream,
            shard,
        };
        let slot = match self.lookup(&key) {
            Lookup::Closed => return Err(finished()),
            Lookup::Live(worker) => return Ok(Some(worker)),
            Lookup::Opening(slot) => slot,
            Lookup::Stale(previous) => match self.claim(&key, previous) {
                Some(slot) => slot,
                None => return Ok(None),
            },
        };
        let deadline = deadline(cutoff);
        let turn = pin!(Arc::clone(&slot.turn).lock_owned());
        let Some(turn) = until(deadline, turn).await else {
            return Err(too_late(OPENING));
        };
        if let Some(worker) = slot.worker.get() {
            return Ok(Some(Arc::clone(worker)));
        }
        // Closed while this waited for its turn.
        if self.is_closed() {
            return Err(finished());
        }
        let open = (self.open)(shard);
        let slots = Arc::clone(&self.slots);
        let mut opening = tokio::spawn(async move {
            let _turn = turn;
            let worker = Arc::new(open.await?);
            let slots = slots.read().expect("shard streams");
            if slots.closed {
                return Ok(None);
            }
            Ok(Some(Arc::clone(slot.worker.get_or_init(|| worker))))
        });
        match until(deadline, &mut opening).await {
            Some(opened) => match opened.context("open a publish stream")?? {
                Some(worker) => Ok(Some(worker)),
                None => Err(finished()),
            },
            None => {
                if let Some(cutoff) = cutoff {
                    cutoff.leave(async move { opening.await?.map(drop) });
                }
                Err(too_late(OPENING))
            }
        }
    }

    /// The writer in slot `index` of a publish pool whose streams open on
    /// first use. Such a pool is a `ShardStreams` of its own, with one slot
    /// per stream of the pool.
    pub(crate) async fn pooled(
        &self,
        index: usize,
        cutoff: Option<&Cutoff>,
    ) -> Result<Option<Arc<PublishWorker>>> {
        self.worker("", "", "", index as u32, cutoff).await
    }

    /// The most streams this opens.
    pub(crate) fn cap(&self) -> usize {
        self.cap
    }

    /// Whether [`Self::close`] has ended publishing on these streams.
    pub(crate) fn is_closed(&self) -> bool {
        self.slots.read().expect("shard streams").closed
    }

    /// Whether shards get streams of their own at all.
    pub(crate) fn enabled(&self) -> bool {
        self.cap > 0
    }

    /// Stop opening streams, and return the writers that are open so they
    /// can be finished.
    pub(crate) fn close(&self) -> Vec<Arc<PublishWorker>> {
        let mut slots = self.slots.write().expect("shard streams");
        slots.closed = true;
        slots
            .by_shard
            .values()
            .filter_map(|slot| slot.worker.get().cloned())
            .collect()
    }

    fn lookup(&self, key: &ShardStreamKeyRef<'_>) -> Lookup {
        let slots = self.slots.read().expect("shard streams");
        let slot = slots.by_shard.get(key);
        if let Some(worker) = slot.and_then(|slot| slot.worker.get())
            && !worker.tx.is_closed()
        {
            return Lookup::Live(Arc::clone(worker));
        }
        if slots.closed {
            return Lookup::Closed;
        }
        match slot {
            Some(slot) if slot.worker.get().is_none() => Lookup::Opening(Arc::clone(slot)),
            stale => Lookup::Stale(stale.cloned()),
        }
    }

    /// A slot for the shard: a fresh one in place of `previous`, whose
    /// writer has exited, or a new one if the cap allows. Whatever another
    /// caller put there first wins, so a shard never has two.
    fn claim(&self, key: &ShardStreamKeyRef<'_>, previous: Option<Arc<Slot>>) -> Option<Arc<Slot>> {
        let slots = &mut self.slots.write().expect("shard streams").by_shard;
        if let Some(current) = slots.get_mut(key) {
            if previous
                .as_ref()
                .is_some_and(|previous| Arc::ptr_eq(previous, current))
            {
                *current = Arc::default();
            }
            return Some(Arc::clone(current));
        }
        // Slots are never given back, so a shard turned away here stays on
        // the pool for good and is never on two writers at once.
        if slots.len() >= self.cap {
            return None;
        }
        let slot: Arc<Slot> = Arc::default();
        slots.insert(key.owned(), Arc::clone(&slot));
        Some(slot)
    }
}

fn finished() -> anyhow::Error {
    anyhow::anyhow!("this client's publish streams are finished; nothing was sent")
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ShardStreamKey {
    tenant_id: String,
    namespace: String,
    stream: String,
    shard: u32,
}

/// Borrowed form of [`ShardStreamKey`], so a lookup does not allocate. Hashes
/// the same, field for field.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct ShardStreamKeyRef<'a> {
    tenant_id: &'a str,
    namespace: &'a str,
    stream: &'a str,
    shard: u32,
}

impl ShardStreamKeyRef<'_> {
    fn owned(self) -> ShardStreamKey {
        ShardStreamKey {
            tenant_id: self.tenant_id.to_string(),
            namespace: self.namespace.to_string(),
            stream: self.stream.to_string(),
            shard: self.shard,
        }
    }
}

impl hashbrown::Equivalent<ShardStreamKey> for ShardStreamKeyRef<'_> {
    fn equivalent(&self, key: &ShardStreamKey) -> bool {
        self.shard == key.shard
            && self.tenant_id == key.tenant_id
            && self.namespace == key.namespace
            && self.stream == key.stream
    }
}
