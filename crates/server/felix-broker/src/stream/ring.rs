//! The replay ring: the newest records of a stream shard, kept in memory for
//! cursor replay.
//!
//! Bounded by bytes: payloads, header blocks and a fixed cost per entry
//! ([`ENTRY_OVERHEAD`]), so a ring of tiny records is held to its byte bound
//! too. An entry count applies only when one is set. The byte bound is per ring, and
//! an optional budget is shared by every ring on the broker. Either way the
//! oldest entries go first, so what is left is always the tail.
//!
//! A ring makes room under the shared budget only from its own entries, so
//! a busy stream could otherwise keep every other ring empty. Each ring may
//! therefore keep its newest batch past the shared budget, which is exceeded
//! by at most one batch per ring. A batch larger than the whole shared
//! budget is not kept: the ring is left empty, as a reset leaves it, and a
//! reader below the live edge is served from disk (or told its cursor is too
//! old, for an in-memory stream).

use std::collections::VecDeque;

use bytes::Bytes;

use super::budget::{ByteBudget, PooledBytes};

/// The ring's oldest entries go first once it holds more than `per_ring`
/// bytes of payload and headers, or once the broker-wide budget is full.
#[derive(Debug, Clone, Default)]
pub(crate) struct RingBytes {
    /// Zero for no per-ring bound.
    per_ring: usize,
    broker: Option<ByteBudget>,
}

impl RingBytes {
    /// Zero for either leaves that bound off.
    pub(crate) fn new(per_ring: usize, broker: usize) -> Self {
        Self {
            per_ring,
            broker: ByteBudget::new(broker),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Ring {
    entries: VecDeque<LogEntry>,
    held: PooledBytes,
    per_ring: usize,
    /// Bytes not yet reported to `gauge`. The ring changes under the stream's
    /// log lock on every publish, so it reports once per publish, from
    /// [`Self::trim`].
    unreported: isize,
    gauge: metrics::Gauge,
}

impl Ring {
    pub(crate) fn new(bytes: &RingBytes) -> Self {
        Self {
            entries: VecDeque::new(),
            held: PooledBytes::new(bytes.broker.clone()),
            per_ring: bytes.per_ring,
            unreported: 0,
            gauge: metrics::gauge!("felix_replay_ring_bytes"),
        }
    }

    pub(crate) fn front(&self) -> Option<&LogEntry> {
        self.entries.front()
    }

    // Only the debug-build sequence check reads it.
    #[cfg(debug_assertions)]
    pub(crate) fn back(&self) -> Option<&LogEntry> {
        self.entries.back()
    }

    #[cfg(test)]
    pub(crate) fn iter(&self) -> impl Iterator<Item = &LogEntry> {
        self.entries.iter()
    }

    /// The entries from the first one at or above `seq`. The ring is ordered
    /// by `seq`, so this is a binary search rather than a scan.
    pub(crate) fn iter_from(&self, seq: u64) -> impl DoubleEndedIterator<Item = &LogEntry> {
        let start = self.entries.partition_point(|entry| entry.seq < seq);
        self.entries.range(start..)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Bytes the ring holds, as [`LogEntry::bytes`] counts them.
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.held.bytes()
    }

    /// Make room for a batch of `bytes` (the sum of its entries'
    /// [`LogEntry::charge`]) under the broker-wide budget,
    /// evicting this ring's oldest entries as needed. Once the ring is empty
    /// the batch goes in past the budget, so other rings filling it cannot
    /// starve this one. `false` only for a batch larger than the whole
    /// budget; the ring is then empty, and the caller skips the batch so
    /// nothing newer sits above a missing record.
    pub(crate) fn admit(&mut self, bytes: usize) -> bool {
        let admitted = loop {
            if self.held.try_grow(bytes) {
                break true;
            }
            match self.entries.pop_front() {
                Some(entry) => {
                    self.unreported -= entry.bytes() as isize;
                    self.held.shrink(entry.bytes());
                }
                None => break self.held.overdraw(bytes),
            }
        };
        if admitted {
            self.unreported += bytes as isize;
        }
        admitted
    }

    /// Append one entry of a batch [`Self::admit`] made room for.
    pub(crate) fn push_back(&mut self, entry: LogEntry) {
        self.entries.push_back(entry);
    }

    /// Keep at most `capacity` entries and, past the per-ring byte bound,
    /// drop the oldest down to it. The newest entry stays even when it alone
    /// is over the bound.
    pub(crate) fn trim(&mut self, capacity: usize) {
        // Counted here and given back once: this runs under the stream's log
        // lock on every publish.
        let mut bytes = self.held.bytes();
        let mut freed = 0;
        while self.entries.len() > capacity
            || (self.per_ring > 0 && bytes > self.per_ring && self.entries.len() > 1)
        {
            let Some(entry) = self.entries.pop_front() else {
                break;
            };
            let len = entry.bytes();
            bytes -= len;
            freed += len;
        }
        self.release(freed);
    }

    /// Drop every entry below `seq`, for a head trim's floor.
    pub(crate) fn drop_below(&mut self, seq: u64) {
        let mut freed = 0;
        while self.entries.front().is_some_and(|entry| entry.seq < seq) {
            if let Some(entry) = self.entries.pop_front() {
                freed += entry.bytes();
            }
        }
        self.release(freed);
    }

    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.release(self.held.bytes());
    }

    /// Give `bytes` back and report what changed since the last report.
    fn release(&mut self, bytes: usize) {
        if bytes > 0 {
            self.held.shrink(bytes);
            self.unreported -= bytes as isize;
        }
        match self.unreported {
            0 => {}
            grown if grown > 0 => self.gauge.increment(grown as f64),
            shrunk => self.gauge.decrement(shrunk.unsigned_abs() as f64),
        }
        self.unreported = 0;
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        self.clear();
    }
}

#[derive(Debug)]
pub(crate) struct LogEntry {
    pub(crate) seq: u64,
    pub(crate) payload: Bytes,
    pub(crate) publisher: Option<Bytes>,
    /// The record's headers block. Boxed: almost no record has one, and the
    /// ring holds many.
    pub(crate) headers: Option<Box<Bytes>>,
    pub(crate) timestamp_micros: Option<u64>,
}

/// What one entry costs the ring beside its payload and headers: the entry
/// itself, in the ring's buffer.
pub(crate) const ENTRY_OVERHEAD: usize = std::mem::size_of::<LogEntry>();

impl LogEntry {
    /// What an entry with this payload and headers block counts against the
    /// ring's byte bounds.
    pub(crate) fn charge(payload: usize, headers: usize) -> usize {
        payload + headers + ENTRY_OVERHEAD
    }

    /// What the entry counts against the ring's byte bounds.
    pub(crate) fn bytes(&self) -> usize {
        Self::charge(
            self.payload.len(),
            self.headers.as_deref().map_or(0, Bytes::len),
        )
    }
}

#[cfg(test)]
mod tests;
