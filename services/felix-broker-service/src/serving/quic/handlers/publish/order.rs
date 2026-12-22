//! In-order answers for the idempotent publishes of a pipelining stream.
//!
//! Publishes finish in whatever order their shards commit them, and the ack
//! waiter answers in completion order. Idempotent publishes need request
//! order: a producer must see batch n fail before a sequence gap for batch
//! n+1. So the control loop registers each acknowledged publish as it reads
//! it, and the stream's writer holds an idempotent answer back until every
//! idempotent publish read before it has been answered. Every other answer is
//! written as soon as it is ready, so a publish to a stalled shard does not
//! hold back publishes to other shards on the same stream. Those still take a
//! window slot and keep it until they are answered.
//!
//! That includes an in-memory publish's ack, which can wait behind an earlier
//! durable publish's commit ack on the same stream.
//!
//! Each registration can carry a permit from the stream's publish window.
//! It is released when the answer is written, which is what bounds how many
//! acknowledged publishes one stream has unanswered.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use felix_wire::Message;
use tokio::sync::OwnedSemaphorePermit;

use super::ack::Outgoing;

/// EXPERIMENT ONLY, never merged: answer every publish in request order, as
/// v0.6.2 did, so one binary can be compared with itself.
pub(crate) fn ordered_answers() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        let on = std::env::var("FELIX_EXPERIMENT_ORDERED_ANSWERS").as_deref() == Ok("1");
        tracing::warn!(on, "experiment: ordered publish answers");
        on
    })
}

#[derive(Default)]
pub(crate) struct AckOrder {
    enabled: AtomicBool,
    slots: Mutex<VecDeque<Slot>>,
}

struct Slot {
    request_id: u64,
    /// Answered in request order among the other ordered slots.
    ordered: bool,
    answer: Option<Outgoing>,
    registered: Instant,
    _window: Option<OwnedSemaphorePermit>,
}

impl AckOrder {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Answer this stream's publishes in request order from now on.
    pub(crate) fn enable(&self) {
        self.enabled.store(true, Ordering::Release);
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// Record that the publish `request_id` was read and will be answered.
    /// `idempotent` publishes keep request order among themselves either way.
    ///
    /// Must be called before the publish is handed on, so no answer can reach
    /// the writer ahead of its registration.
    pub(crate) fn register(
        &self,
        request_id: u64,
        idempotent: bool,
        window: Option<OwnedSemaphorePermit>,
    ) {
        self.lock().push_back(Slot {
            request_id,
            ordered: idempotent || ordered_answers(),
            answer: None,
            registered: Instant::now(),
            _window: window,
        });
    }

    /// Pass `outgoing` through the order and append to `ready` everything that
    /// may now be written, in the order it must be written.
    ///
    /// Anything that is not a publish answer, or answers a publish that was
    /// never registered, goes straight through.
    pub(crate) fn release(&self, outgoing: Outgoing, ready: &mut Vec<Outgoing>) {
        if !self.is_enabled() {
            ready.push(outgoing);
            return;
        }
        let Some(request_id) = answered_request(&outgoing) else {
            ready.push(outgoing);
            return;
        };
        let mut slots = self.lock();
        let Some(index) = slots
            .iter()
            .position(|slot| slot.request_id == request_id && slot.answer.is_none())
        else {
            ready.push(outgoing);
            return;
        };
        if !slots[index].ordered {
            // Dropping the slot frees its window permit.
            slots.remove(index);
            ready.push(outgoing);
            return;
        }
        slots[index].answer = Some(outgoing);
        // Unordered slots still waiting do not hold anything back.
        while let Some(head) = slots.iter().position(|slot| slot.ordered)
            && slots[head].answer.is_some()
        {
            if let Some(answer) = slots.remove(head).and_then(|slot| slot.answer) {
                ready.push(answer);
            }
        }
    }

    /// When the oldest unanswered publish of any kind was read.
    ///
    /// Every registered publish is answered within the ack timeout, so a head
    /// that outlives it lost its answer somewhere; the writer closes the
    /// stream rather than hold everything behind it forever. A lost plain
    /// answer holds nothing back, but it keeps its window slot, and enough of
    /// them would stop the stream's reads.
    pub(crate) fn blocked_since(&self) -> Option<Instant> {
        let slots = self.lock();
        // Answered slots never stay at the front, so it is the oldest
        // unanswered one.
        slots.front().map(|slot| slot.registered)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<Slot>> {
        // A panic while holding this lock leaves plain data behind, never a
        // half-applied invariant, so the poison is not worth propagating.
        self.slots
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// The request a publish answer is for, if `outgoing` is one.
fn answered_request(outgoing: &Outgoing) -> Option<u64> {
    match outgoing {
        Outgoing::PublishAck { request_id, .. } => Some(*request_id),
        Outgoing::Message(
            Message::PublishOk { request_id, .. }
            | Message::PublishError { request_id, .. }
            | Message::PublishRefused { request_id, .. },
        ) => Some(*request_id),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
