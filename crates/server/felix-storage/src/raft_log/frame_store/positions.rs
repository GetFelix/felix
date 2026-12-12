//! Where a [`FrameStore`]'s log starts and ends, readable without the log's
//! lock, and the base offset of an entry looked up from them.
//!
//! [`FrameStore`]: super::FrameStore

use std::sync::atomic::{AtomicU64, Ordering};

use crate::Result;
use crate::log::position::OffsetRuns;
use crate::log::{Index, Offset};

/// The oldest index and the base offsets kept in memory, set together so a
/// reader never pairs one move's base with another's tail.
struct TailAt {
    /// The oldest index. `offsets.next()` pairs the next index with the
    /// next offset.
    base: Index,
    offsets: OffsetRuns,
}

/// The log's next and oldest index and its oldest offset, each readable on
/// its own, and the oldest index with the offsets up to the tail, read
/// together.
pub(super) struct Positions {
    tail: AtomicU64,
    base: AtomicU64,
    base_offset: AtomicU64,
    at: parking_lot::Mutex<TailAt>,
}

impl Positions {
    /// A log holding `base` up to `offsets.next()`, whose oldest entry is at
    /// `base_offset`.
    pub(super) fn new(base: Index, offsets: &OffsetRuns, base_offset: Offset) -> Self {
        Self {
            tail: AtomicU64::new(offsets.next().0.get()),
            base: AtomicU64::new(base.get()),
            base_offset: AtomicU64::new(base_offset),
            at: parking_lot::Mutex::new(TailAt {
                base,
                offsets: offsets.clone(),
            }),
        }
    }

    /// The log moved: it now holds `base` up to `offsets.next()`. The
    /// caller holds the log, so moves land in order.
    pub(super) fn moved(&self, base: Index, offsets: &OffsetRuns, base_offset: Offset) {
        self.tail.store(offsets.next().0.get(), Ordering::Release);
        self.base.store(base.get(), Ordering::Release);
        {
            let mut at = self.at.lock();
            at.base = base;
            at.offsets.copy_from(offsets);
        }
        self.base_offset.store(base_offset, Ordering::Release);
    }

    /// The next index, on its own.
    pub(super) fn tail_index(&self) -> Index {
        Index::new(self.tail.load(Ordering::Acquire))
    }

    /// The oldest index, on its own.
    pub(super) fn base_index(&self) -> Index {
        Index::new(self.base.load(Ordering::Acquire))
    }

    /// The oldest entry's base offset.
    pub(super) fn base_offset(&self) -> Offset {
        self.base_offset.load(Ordering::Acquire)
    }

    /// The next index and the offset it takes, from one move.
    pub(super) fn next(&self) -> (Index, Offset) {
        self.at.lock().offsets.next()
    }

    /// The oldest and the next index, from one move.
    pub(super) fn bounds(&self) -> (Index, Index) {
        let at = self.at.lock();
        (at.base, at.offsets.next().0)
    }

    /// Where the offsets kept in memory start.
    #[cfg(test)]
    pub(super) fn known_from(&self) -> Index {
        self.at.lock().offsets.known_from()
    }

    /// The base offset of the entry at `next_index`, or the next offset at
    /// or past the tail. `None` below the oldest entry. An index below what
    /// memory keeps is read through `read`, which answers `None` when a
    /// purge took the entry since, and an error when it could not read it.
    pub(super) fn exact_offset_at(
        &self,
        next_index: Index,
        read: impl FnOnce(Index) -> Result<Option<Offset>>,
    ) -> Result<Option<Offset>> {
        let (base, tail) = {
            let at = self.at.lock();
            if let Some(offset) = at.offsets.offset_at(next_index) {
                return Ok(Some(offset));
            }
            (at.base, at.offsets.next())
        };
        if next_index < base {
            return Ok(None);
        }
        if next_index > tail.0 {
            return Ok(Some(tail.1));
        }
        read(next_index)
    }

    /// The offset that follows the entries below `next_index`, for a
    /// reader's bound: [`Self::exact_offset_at`], with the index below the
    /// log, where no frame says (a bound never held here, such as a durable
    /// bound that starts at zero, or one a purge just passed).
    pub(super) fn bound_at(
        &self,
        label: &str,
        next_index: Index,
        read: impl FnOnce(Index) -> Result<Option<Offset>>,
    ) -> Offset {
        match self.exact_offset_at(next_index, read) {
            Ok(Some(offset)) => offset,
            // Below the log, every offset under the oldest is gone with the
            // entries that held it, and the oldest may sit below the index:
            // past the offset-rule marker an index is no offset.
            Ok(None) => self.base_offset(),
            // The oldest offset is below any the entry could have, so a
            // bound built on it holds readers back rather than passing them
            // over an uncommitted record. Only for a reader: anything that
            // derives an offset it keeps uses `exact_offset_at`.
            Err(error) => {
                tracing::warn!(
                    log = %label,
                    index = %next_index,
                    %error,
                    "no base offset for an entry the log should hold"
                );
                self.base_offset()
            }
        }
    }
}

#[cfg(test)]
mod tests;
