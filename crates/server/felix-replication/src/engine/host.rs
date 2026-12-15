//! What the engine asks of the broker when a shard's term starts and ends.

use std::future::Future;
use std::pin::Pin;
use std::time::Instant;

use crate::ShardKey;

/// What [`TermHook::handing_over`] answers with, once the hand-over is
/// done or given up: a guard the engine drops when the term is closed.
pub type HandOver = Pin<Box<dyn Future<Output = Box<dyn Send>> + Send>>;

/// What [`TermHook::term_starting`] answers with: `true` once the broker is
/// ready to serve the term, `false` if it never will be.
pub type TermStart = Pin<Box<dyn Future<Output = bool> + Send>>;

/// A hand-over with nothing to do.
fn nothing_to_hand_over() -> HandOver {
    Box::pin(async { Box::new(()) as Box<dyn Send> })
}

/// The broker's part in a shard's served term. The engine answers which
/// term a shard is served in here (`RaftShard::open_term`); this hook is
/// how the broker gets ready for a term before it is served, and lets go of
/// one after. A trait so this crate does not depend on the broker service.
///
/// A term is served only once Raft elected this broker in it, its blank
/// entry committed, and [`Self::term_starting`] answered `true`. See
/// `docs/per-shard-raft.md`, "When a leader opens".
pub trait TermHook: Send + Sync {
    /// Raft elected this broker leader of `key` at `term` and the term's
    /// blank entry committed. The term is served once the answer is `true`,
    /// and never if it is `false` or the term ends first. The engine runs
    /// the answer on its own task and does not drop it early.
    fn term_starting(&self, key: &ShardKey, term: u64) -> TermStart;

    /// `term`, which [`Self::term_starting`] was called for, ended here: a
    /// newer leader, a transfer, or the member stopped. Called after the
    /// engine stopped serving it, whether or not it was served.
    fn term_ended(&self, key: &ShardKey, term: u64);

    /// A planned transfer of `key`'s leadership in `term` is about to be
    /// asked for, and the shard is still served. The broker writes what it
    /// holds only in memory for the term, giving up at `deadline`. The guard
    /// it answers with is dropped only once the term is closed here, whether
    /// the transfer is then asked or not. The default does nothing.
    fn handing_over(&self, _key: &ShardKey, _term: u64, _deadline: Instant) -> HandOver {
        nothing_to_hand_over()
    }
}
