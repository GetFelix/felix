//! A read-ahead window over one segment file.
//!
//! Scans and range reads both go through [`SegmentCursor`], which reads ahead
//! in fixed chunks using positioned reads. That keeps peak memory at one chunk
//! plus one record — never the segment size — and lets a single descriptor
//! serve concurrent readers, because `pread` does not touch the file cursor.

use crate::fs::File;
use std::cell::Cell;
use std::io;

use crate::io::read_at;

/// Read-ahead window. Large enough that a scan of small records is dominated by
/// memcpy rather than syscalls, small enough to stay comfortably in L2.
pub(super) const READ_CHUNK_BYTES: usize = 64 * 1024;

thread_local! {
    /// One window kept per thread between cursors. Opening many logs makes a
    /// cursor per segment read, and a fresh buffer each time leaves the
    /// allocator holding pages it touched once.
    static SPARE: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

/// A sliding read-ahead window over a segment file.
///
/// Callers ask for "at least `want` bytes at file position `pos`" and get back
/// however many are available. The window only ever moves forward in practice,
/// so a sequential walk refills once per chunk.
pub(super) struct SegmentCursor<'a> {
    file: &'a File,
    buf: Vec<u8>,
    /// File position of `buf[0]`.
    buf_start: u64,
    /// Valid bytes in `buf`.
    buf_len: usize,
    /// Bytes at or past this position read as absent, as if the file ended
    /// here.
    end: u64,
    /// Read ahead no further than this. Bytes past it are still served when
    /// asked for; a small file is just read in one short read.
    ahead_end: u64,
}

impl<'a> SegmentCursor<'a> {
    pub(super) fn new(file: &'a File) -> Self {
        Self {
            file,
            buf: SPARE.try_with(Cell::take).unwrap_or_default(),
            buf_start: 0,
            buf_len: 0,
            end: u64::MAX,
            ahead_end: u64::MAX,
        }
    }

    /// A cursor that sees the file as if it were cut at `end`.
    pub(super) fn ending_at(file: &'a File, end: u64) -> Self {
        let mut cursor = Self::new(file);
        cursor.end = end;
        cursor.ahead_end = end;
        cursor
    }

    /// Read ahead only up to `ahead_end`, without hiding what lies past it.
    pub(super) fn reading_ahead_to(mut self, ahead_end: u64) -> Self {
        self.ahead_end = ahead_end;
        self
    }

    /// Bytes available at `pos`, up to at least `want` where the file allows.
    ///
    /// A returned slice shorter than `want` means end of file, which callers
    /// interpret as truncation.
    pub(super) fn slice_at(&mut self, pos: u64, want: usize) -> io::Result<&[u8]> {
        let cached = pos >= self.buf_start
            && pos
                .checked_sub(self.buf_start)
                .is_some_and(|delta| delta as usize + want <= self.buf_len);
        if !cached {
            // A record bigger than the window gets a one-off larger read rather
            // than a permanently inflated buffer.
            let ahead = usize::try_from(self.ahead_end.saturating_sub(pos))
                .unwrap_or(usize::MAX)
                .min(READ_CHUNK_BYTES);
            let capacity = want.max(ahead);
            if self.buf.len() < capacity {
                self.buf.resize(capacity, 0);
            }
            let read = read_at(self.file, &mut self.buf[..capacity], pos)?;
            self.buf_len =
                read.min(usize::try_from(self.end.saturating_sub(pos)).unwrap_or(usize::MAX));
            self.buf_start = pos;
        }
        let from = (pos - self.buf_start) as usize;
        let to = self.buf_len.min(from + want);
        Ok(&self.buf[from..to])
    }
}

impl Drop for SegmentCursor<'_> {
    fn drop(&mut self) {
        // An oversized window from a big record is not worth keeping.
        if self.buf.capacity() <= READ_CHUNK_BYTES {
            let buf = std::mem::take(&mut self.buf);
            let _ = SPARE.try_with(|spare| {
                let kept = spare.take();
                spare.set(if kept.capacity() >= buf.capacity() {
                    kept
                } else {
                    buf
                });
            });
        }
    }
}

#[cfg(test)]
mod tests;
