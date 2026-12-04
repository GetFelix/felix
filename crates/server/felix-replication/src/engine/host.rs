//! What the engine asks of the broker: its write fence.

use std::future::Future;
use std::pin::Pin;
#[cfg(feature = "raft")]
use std::sync::Arc;
use std::time::Instant;

use crate::ShardKey;

/// What [`WriteFence::handing_over`] answers with, once the hand-over is
/// done or given up: a guard the engine drops when the term is closed.
pub type HandOver = Pin<Box<dyn Future<Output = Box<dyn Send>> + Send>>;

/// A hand-over with nothing to do.
fn nothing_to_hand_over() -> HandOver {
    Box::pin(async { Box::new(()) as Box<dyn Send> })
}

/// The write fence the engine opens and closes a shard's writes through.
///
/// The broker's shard fence answers it; a trait so this crate does not depend
/// on the broker service.
pub trait WriteFence: Send + Sync {
    /// Whether `key` is closed with no write still inside. A shard that was
    /// never fenced here has nothing in flight, so it counts as quiet.
    fn quiesced(&self, key: &ShardKey) -> bool;

    /// The engine opened `key` at `generation`: this broker leads it and may
    /// take writes. The default does nothing, so a shard opened this way stays
    /// closed until a fence implements it.
    fn opened(&self, _key: &ShardKey, _generation: u64) {}

    /// `key` has a newer leader than `generation`: stop taking writes.
    fn deposed(&self, _key: &ShardKey, _generation: u64) {}

    /// A planned transfer of `key`'s leadership in `generation` is about to
    /// be asked for, and the shard is still open. The broker writes what it
    /// holds only in memory for the term, giving up at `deadline`. The
    /// guard it answers with is dropped only once the term is closed here,
    /// whether the transfer is then asked or not. The default does nothing.
    fn handing_over(&self, _key: &ShardKey, _generation: u64, _deadline: Instant) -> HandOver {
        nothing_to_hand_over()
    }
}

#[cfg(feature = "raft")]
/// What any engine needs from the broker about a shard.
pub(crate) trait EngineHost: Send + Sync {
    /// This broker leads `key` at `generation` and may take writes.
    fn opened(&self, key: &ShardKey, generation: u64);
    /// `key` has a newer leader than `generation`: stop taking writes.
    fn deposed(&self, key: &ShardKey, generation: u64);
    /// See [`WriteFence::handing_over`].
    fn handing_over(&self, _key: &ShardKey, _generation: u64, _deadline: Instant) -> HandOver {
        nothing_to_hand_over()
    }
}

#[cfg(feature = "raft")]
/// The broker's write fence, as the engine's host.
pub(crate) struct Host<F: ?Sized> {
    fence: Arc<F>,
}

#[cfg(feature = "raft")]
impl<F: ?Sized> Host<F> {
    pub(crate) fn new(fence: Arc<F>) -> Self {
        Self { fence }
    }
}

#[cfg(feature = "raft")]
impl<F: WriteFence + ?Sized> EngineHost for Host<F> {
    fn opened(&self, key: &ShardKey, generation: u64) {
        self.fence.opened(key, generation);
    }

    fn deposed(&self, key: &ShardKey, generation: u64) {
        self.fence.deposed(key, generation);
    }

    fn handing_over(&self, key: &ShardKey, generation: u64, deadline: Instant) -> HandOver {
        self.fence.handing_over(key, generation, deadline)
    }
}

#[cfg(test)]
mod tests;
