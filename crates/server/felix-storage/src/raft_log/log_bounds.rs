//! The frame log's oldest index, next index and next offset, readable
//! without a lock and always as one update's values.
//!
//! A reader that pairs a base from one update with a tail from another can
//! see a range the log never had. A seqlock gives readers the whole triple
//! for the cost of loads, where a mutex costs two atomic read-modify-writes
//! on every read of a hot path.

use std::sync::atomic::{AtomicU64, Ordering, fence};

use crate::log::Offset;

/// Written only by the holder of the log's write lock, so there is one
/// writer at a time.
pub(super) struct LogBounds {
    /// Odd while a write is in progress.
    seq: AtomicU64,
    base: AtomicU64,
    tail: AtomicU64,
    tail_offset: AtomicU64,
}

impl LogBounds {
    pub(super) fn new(base: u64, tail: u64, tail_offset: Offset) -> Self {
        Self {
            seq: AtomicU64::new(0),
            base: AtomicU64::new(base),
            tail: AtomicU64::new(tail),
            tail_offset: AtomicU64::new(tail_offset),
        }
    }

    /// Callers hold the log's write lock.
    pub(super) fn set(&self, base: u64, tail: u64, tail_offset: Offset) {
        let seq = self.seq.load(Ordering::Relaxed);
        self.seq.store(seq.wrapping_add(1), Ordering::Relaxed);
        // The data stores must not move above the odd mark.
        fence(Ordering::Release);
        // Release, so a `base()` or `tail()` reader that sees the value also
        // sees what the caller stored before this move.
        self.base.store(base, Ordering::Release);
        self.tail.store(tail, Ordering::Release);
        self.tail_offset.store(tail_offset, Ordering::Relaxed);
        self.seq.store(seq.wrapping_add(2), Ordering::Release);
    }

    /// The oldest index, next index and next offset of one update.
    pub(super) fn read(&self) -> (u64, u64, Offset) {
        let mut spins = 0u32;
        loop {
            let before = self.seq.load(Ordering::Acquire);
            if before & 1 == 0 {
                let bounds = (
                    self.base.load(Ordering::Relaxed),
                    self.tail.load(Ordering::Relaxed),
                    self.tail_offset.load(Ordering::Relaxed),
                );
                // The data loads must not move below the re-check.
                fence(Ordering::Acquire);
                if self.seq.load(Ordering::Relaxed) == before {
                    return bounds;
                }
            }
            // A writer preempted mid-update must not pin this thread.
            if spins < 64 {
                spins += 1;
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }
    }

    pub(super) fn base(&self) -> u64 {
        self.base.load(Ordering::Acquire)
    }

    pub(super) fn tail(&self) -> u64 {
        self.tail.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests;
