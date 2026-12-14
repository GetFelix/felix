//! The state machine of a cache shard's group: one log holds cache puts,
//! deletes and counter adds, and every member folds it into the same
//! [`CacheState`].
//!
//! Nothing here reads a clock, a random source or a hash order. The leader
//! stamps each entry, and apply, the snapshot and expiry in a write all go
//! by that stamp, so two members that applied the same entries hold the same
//! state. `docs/formal/FelixRaftCache.tla` is the model, and
//! `docs/per-shard-raft.md`, "Cache and counters", the design.

mod layers;
mod recent;
mod record;
mod size;
mod snapshot;
mod state;
#[cfg(test)]
mod tests;
mod watch;

use std::io;

use bytes::{Buf, BufMut, Bytes, BytesMut};

#[cfg(test)]
pub(crate) use recent::WINDOW_MICROS;
pub(crate) use recent::{Change, MARK_RETRY_MICROS};
pub(crate) use record::{CacheCommand, Request};
pub(crate) use size::Bound;
pub use snapshot::cache_snapshot_end;
#[cfg(test)]
pub(crate) use snapshot::{ENCODED, restores_of};
#[cfg(test)]
pub(crate) use state::floor;
pub(crate) use state::{Answer, CacheState, Cut, Read, Watched, stamp};
pub(crate) use watch::{CacheWatch, WatchSignal};

use super::codec::invalid;
use super::types::Command;

/// The writes of one cache entry, each with its stamp, in the order they
/// take the entry's offsets.
pub(crate) enum Writes {
    One((u64, CacheCommand)),
    Batch(Vec<(u64, CacheCommand)>),
}

impl Writes {
    /// The writes of `command`, a cache entry: one, or the `packed` writes
    /// of a batch. Decoded whole before any is applied, so an entry this
    /// build cannot read changes nothing.
    pub(crate) fn of(command: &Command) -> io::Result<Self> {
        if command.packed == 0 {
            let write = CacheCommand::decode(&command.payload)?;
            return Ok(Self::One((command.timestamp_micros, write)));
        }
        let records =
            felix_storage::segment::frame::unpack_records(&command.payload, command.packed)
                .map_err(|err| invalid(format!("a cache batch does not unpack: {err}")))?;
        records
            .into_iter()
            .map(|record| {
                Ok((
                    record.timestamp_micros,
                    CacheCommand::decode(&record.payload)?,
                ))
            })
            .collect::<io::Result<_>>()
            .map(Self::Batch)
    }

    /// Write `p` here takes the entry's base offset plus `p`, whether it
    /// applies or is refused: the log gives the offsets at the append and
    /// apply decides later.
    pub(crate) fn as_slice(&self) -> &[(u64, CacheCommand)] {
        match self {
            Self::One(write) => std::slice::from_ref(write),
            Self::Batch(writes) => writes,
        }
    }
}

/// What a put requires of the key. A delete can only name a version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Condition {
    None,
    /// The key has no unexpired value.
    Absent,
    /// The key holds this version, unexpired.
    Version(u64),
}

fn put_key(buf: &mut BytesMut, key: &str) {
    buf.put_u32_le(key.len() as u32);
    buf.put_slice(key.as_bytes());
}

/// Reads the fixed-width fields of a record or a snapshot. Every read is
/// bounds checked: the bytes come from disk or from a peer.
struct Fields<'a> {
    what: &'static str,
    rest: &'a mut Bytes,
}

impl Fields<'_> {
    fn need(&self, len: usize) -> io::Result<()> {
        match self.rest.len() >= len {
            true => Ok(()),
            false => Err(invalid(format!("{} is cut short", self.what))),
        }
    }

    fn u8(&mut self) -> io::Result<u8> {
        self.need(1)?;
        Ok(self.rest.get_u8())
    }

    fn u64(&mut self) -> io::Result<u64> {
        self.need(8)?;
        Ok(self.rest.get_u64_le())
    }

    fn i64(&mut self) -> io::Result<i64> {
        self.need(8)?;
        Ok(self.rest.get_i64_le())
    }

    fn bytes(&mut self) -> io::Result<Bytes> {
        self.need(4)?;
        let len = self.rest.get_u32_le() as usize;
        self.need(len)?;
        Ok(self.rest.split_to(len))
    }

    fn key(&mut self) -> io::Result<String> {
        String::from_utf8(self.bytes()?.to_vec())
            .map_err(|_| invalid(format!("a key in {} is not UTF-8", self.what)))
    }

    fn end(&self) -> io::Result<()> {
        match self.rest.is_empty() {
            true => Ok(()),
            false => Err(invalid(format!("{} has bytes after its end", self.what))),
        }
    }
}
