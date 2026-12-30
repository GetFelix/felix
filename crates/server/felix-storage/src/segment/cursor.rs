//! A read-ahead window over one segment file.
//!
//! Scans and range reads both go through [`SegmentCursor`], which reads ahead
//! in fixed chunks using positioned reads. That keeps peak memory at one chunk
//! plus one record — never the segment size — and lets a single descriptor
//! serve concurrent readers, because `pread` does not touch the file cursor.

use crate::fs::File;
use bytes::{Bytes, BytesMut};
use std::cell::Cell;
use std::io;

use crate::io::read_at_uninit;

/// Read-ahead window. Large enough that a scan of small records is dominated by
/// memcpy rather than syscalls, small enough to stay comfortably in L2.
pub(super) const READ_CHUNK_BYTES: usize = 64 * 1024;

thread_local! {
    /// One window kept per thread between cursors. Opening many logs makes a
    /// cursor per segment read, and a fresh buffer each time leaves the
    /// allocator holding pages it touched once.
    static SPARE: Cell<Option<BytesMut>> = const { Cell::new(None) };
}

/// A sliding read-ahead window over a segment file.
///
/// Callers ask for "at least `want` bytes at file position `pos`" and get back
/// however many are available, either as a borrowed slice or as a zero-copy
/// [`Bytes`] view into the frozen read window. The window only ever moves
/// forward in practice, so a sequential walk refills once per chunk.
pub(super) struct SegmentCursor<'a> {
    file: &'a File,
    /// Current read window, frozen so record decoders can hand out zero-copy
    /// [`Bytes::slice`] views.
    buf: Bytes,
    /// Writable allocation reclaimed across empty windows or held aside during
    /// an oversized one-off read (freezing an empty `BytesMut` drops storage).
    spare: Option<BytesMut>,
    /// File position of `buf[0]`.
    buf_start: u64,
    /// Bytes at or past this position read as absent, as if the file ended
    /// here.
    end: u64,
    /// Read ahead no further than this. Bytes past it are still served when
    /// asked for; a small file is just read in one short read.
    ahead_end: u64,
}

impl<'a> SegmentCursor<'a> {
    pub(super) fn new(file: &'a File) -> Self {
        let spare = SPARE
            .try_with(Cell::take)
            .ok()
            .flatten()
            .filter(|buf| buf.capacity() > 0);
        Self {
            file,
            buf: Bytes::new(),
            spare,
            buf_start: 0,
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
        let (from, to) = self.ensure_window(pos, want)?;
        Ok(&self.buf[from..to])
    }

    /// Zero-copy [`Bytes`] view at `pos`, up to at least `want` where the file
    /// allows.
    ///
    /// A returned buffer shorter than `want` means end of file, which callers
    /// interpret as truncation.
    pub(super) fn bytes_at(&mut self, pos: u64, want: usize) -> io::Result<Bytes> {
        let (from, to) = self.ensure_window(pos, want)?;
        Ok(self.buf.slice(from..to))
    }

    fn ensure_window(&mut self, pos: u64, want: usize) -> io::Result<(usize, usize)> {
        let cached = pos >= self.buf_start
            && pos
                .checked_sub(self.buf_start)
                .is_some_and(|delta| delta as usize + want <= self.buf.len());
        if !cached {
            // A record bigger than the window gets a one-off larger read rather
            // than a permanently inflated buffer.
            let ahead = usize::try_from(self.ahead_end.saturating_sub(pos))
                .unwrap_or(usize::MAX)
                .min(READ_CHUNK_BYTES);
            let capacity = want.max(ahead);
            let mut writable = self.take_writable(capacity);
            let read = if capacity == 0 {
                0
            } else {
                let spare = &mut writable.spare_capacity_mut()[..capacity];
                let read = read_at_uninit(self.file, spare, pos)?;
                // SAFETY: `read_at_uninit` initialized `spare[..read]` from the file.
                unsafe {
                    writable.set_len(read);
                }
                read
            };
            let valid =
                read.min(usize::try_from(self.end.saturating_sub(pos)).unwrap_or(usize::MAX));
            writable.truncate(valid);
            if writable.is_empty() {
                self.stash_spare(writable);
                self.buf = Bytes::new();
            } else {
                self.buf = writable.freeze();
            }
            self.buf_start = pos;
        }
        let from = (pos - self.buf_start) as usize;
        let to = self.buf.len().min(from + want);
        Ok((from, to))
    }

    /// Reclaim the current window when unshared, else reuse `self.spare`, else
    /// allocate a fresh unzeroed buffer of `capacity` bytes.
    fn take_writable(&mut self, capacity: usize) -> BytesMut {
        let reclaimed = std::mem::take(&mut self.buf).try_into_mut().ok();
        if capacity > READ_CHUNK_BYTES {
            // Keep a normal-sized buffer in `self.spare` instead of inflating
            // and later discarding it on drop.
            if let Some(buf) = reclaimed {
                self.stash_spare(buf);
            }
            return BytesMut::with_capacity(capacity);
        }
        let mut writable = reclaimed
            .or_else(|| self.spare.take())
            .unwrap_or_else(|| BytesMut::with_capacity(capacity));
        writable.clear();
        if writable.capacity() < capacity {
            writable.reserve(capacity);
        }
        writable
    }

    fn stash_spare(&mut self, mut buf: BytesMut) {
        if buf.capacity() <= READ_CHUNK_BYTES
            && self
                .spare
                .as_ref()
                .is_none_or(|kept| buf.capacity() > kept.capacity())
        {
            buf.clear();
            self.spare = Some(buf);
        }
    }

    #[cfg(test)]
    pub(super) fn spare_capacity(&self) -> usize {
        self.spare.as_ref().map_or(0, BytesMut::capacity)
    }
}

impl Drop for SegmentCursor<'_> {
    fn drop(&mut self) {
        if let Ok(buf) = std::mem::take(&mut self.buf).try_into_mut() {
            self.stash_spare(buf);
        }
        // An oversized window from a big record is not worth keeping.
        if let Some(mut buf) = self.spare.take()
            && buf.capacity() <= READ_CHUNK_BYTES
        {
            buf.clear();
            let _ = SPARE.try_with(|spare| {
                let kept = spare.take();
                spare.set(Some(match kept {
                    Some(kept) if kept.capacity() >= buf.capacity() => kept,
                    _ => buf,
                }));
            });
        }
    }
}

#[cfg(test)]
mod tests;
