//! Turns for messages that must reach their handler in the order they were
//! read: a leader's appends to one member, which the listener otherwise
//! hands each to a task of its own.
//!
//! The read loop takes a [`Turn`] for each such message as it reads it, so
//! turns of one key are numbered in arrival order. A handler waits for its
//! turn, does the part that must be in order, and then lets the next one go.
//! A turn dropped unused, its task refused or timed out, lets the next one go
//! as well, so a lost turn holds nothing up.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::Notify;

/// The turns of one stream, by key.
#[derive(Default)]
pub(crate) struct Order {
    lines: Mutex<HashMap<u64, Line>>,
}

struct Line {
    /// The number the next turn taken gets.
    next: u64,
    /// The turn that may go now.
    serving: u64,
    /// Turns after `serving` that are already done.
    done: BTreeSet<u64>,
    moved: Arc<Notify>,
}

impl Order {
    /// The next turn for `key`.
    pub(crate) fn take(self: &Arc<Self>, key: u64) -> Turn {
        let mut lines = self.lines.lock();
        let line = lines.entry(key).or_insert_with(|| Line {
            next: 0,
            serving: 0,
            done: BTreeSet::new(),
            moved: Arc::default(),
        });
        let number = line.next;
        line.next += 1;
        Turn {
            order: Arc::clone(self),
            key,
            number,
        }
    }

    #[cfg(test)]
    pub(crate) fn keys(&self) -> usize {
        self.lines.lock().len()
    }

    /// Whether a turn of `key` is waiting for an earlier one: a waiter holds
    /// the line's `moved` until it may go.
    #[cfg(test)]
    #[cfg_attr(not(feature = "raft"), allow(dead_code))]
    pub(crate) fn waiting(&self, key: u64) -> bool {
        let lines = self.lines.lock();
        lines
            .get(&key)
            .is_some_and(|line| Arc::strong_count(&line.moved) > 1)
    }

    fn finish(&self, key: u64, number: u64) {
        let mut lines = self.lines.lock();
        let Some(line) = lines.get_mut(&key) else {
            return;
        };
        line.done.insert(number);
        while line.done.remove(&line.serving) {
            line.serving += 1;
        }
        line.moved.notify_waiters();
        if line.serving == line.next {
            lines.remove(&key);
        }
    }

    /// Whether `number` may go, or else what to wait on before asking again.
    // Only the Raft runtime waits on a turn.
    #[cfg_attr(not(feature = "raft"), allow(dead_code))]
    fn ready(&self, key: u64, number: u64) -> Result<(), Arc<Notify>> {
        match self.lines.lock().get(&key) {
            Some(line) if line.serving < number => Err(Arc::clone(&line.moved)),
            _ => Ok(()),
        }
    }
}

/// One message's place among those of its key. Dropping it ends the turn.
pub struct Turn {
    order: Arc<Order>,
    key: u64,
    number: u64,
}

impl Turn {
    /// Waits until every turn of this key taken before this one has ended.
    #[cfg_attr(not(feature = "raft"), allow(dead_code))]
    pub(crate) async fn wait(&self) {
        loop {
            let moved = match self.order.ready(self.key, self.number) {
                Ok(()) => return,
                Err(moved) => moved,
            };
            let notified = moved.notified();
            tokio::pin!(notified);
            // Registered before the second look, so a turn that ends in
            // between still wakes this one.
            notified.as_mut().enable();
            if self.order.ready(self.key, self.number).is_ok() {
                return;
            }
            notified.await;
        }
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.order.finish(self.key, self.number);
    }
}

#[cfg(test)]
mod tests;
