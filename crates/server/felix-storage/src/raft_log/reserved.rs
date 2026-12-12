//! The copy's reservation, kept in `raft-reserved`: the highest Raft index
//! the copy may report as flushed before the file is raised again, and the
//! offset below which every offset of those entries lies.
//!
//! On a relaxed broker a copy can count an entry toward a commit before
//! the entry is on disk, so a power cut can take a committed entry from
//! every copy that held it. On any broker a re-form can cut a copy back to
//! its saved commit, below an entry it fsynced and counted. A re-form must
//! not give those indexes out again, and the reservation is how it knows
//! how far to pad: every count, in every fsync mode, is at or below a
//! reservation that was synced first. A
//! rotation carries the reservation to the new copy, so it outlives the
//! copy that took it. See `docs/storage-format.md`, "`raft-reserved`".
//!
//! Nothing can rebuild it, so a file that does not decode is an error.

use std::io;
use std::path::Path;

use super::{invalid, state_file};
use crate::log::Index;

/// `"FLRS"`.
const MAGIC: u32 = 0x464C_5253;
/// Index only. Still read; never written.
const VERSION_INDEX: u16 = 1;
/// Index and next offset.
const VERSION: u16 = 2;
/// magic(4) + version(2) + reserved(2) + index(8) + crc(4)
const INDEX_LEN: usize = 20;
/// magic(4) + version(2) + reserved(2) + index(8) + next offset(8) + crc(4)
const ENCODED_LEN: usize = 28;
pub(crate) const FILE_NAME: &str = "raft-reserved";
/// Written by a rotation, before it carries a reservation in: a copy's own
/// reservation reads the same as a carried one, and only a carried one says
/// a group reached the shard before.
pub(crate) const CARRIED_FILE_NAME: &str = "raft-reserved-carried";
/// How far past the entry that needs it a raise goes: one synced write per
/// million entries, and a gap of at most this many offsets after a re-form.
pub(crate) const STEP: u64 = 1 << 20;

/// What a copy may count before it raises the file again: entries through
/// `index`, and offsets below `next_offset`. A re-form bounds its first
/// index by the one and its first offset by the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Reservation {
    pub(crate) index: Index,
    pub(crate) next_offset: u64,
}

impl Reservation {
    /// Through `index`, with offsets below `index + 1`. That covers every
    /// offset of those entries while no entry holds more than one record,
    /// since an offset is then never above its index. It is also what a
    /// version 1 file reads as.
    pub(crate) fn through_index(index: Index) -> Self {
        Self {
            index,
            next_offset: index.get().saturating_add(1),
        }
    }

    /// The higher of each number: a carried reservation covers every one
    /// it carries.
    pub(crate) fn max(self, other: Self) -> Self {
        Self {
            index: self.index.max(other.index),
            next_offset: self.next_offset.max(other.next_offset),
        }
    }

    /// Whether this covers `other` in both numbers.
    pub(crate) fn covers(self, other: Self) -> bool {
        self.index >= other.index && self.next_offset >= other.next_offset
    }
}

impl From<Index> for Reservation {
    fn from(index: Index) -> Self {
        Self::through_index(index)
    }
}

fn encode(reservation: Reservation) -> [u8; ENCODED_LEN] {
    let mut out = [0u8; ENCODED_LEN];
    out[0..4].copy_from_slice(&MAGIC.to_be_bytes());
    out[4..6].copy_from_slice(&VERSION.to_be_bytes());
    out[8..16].copy_from_slice(&reservation.index.get().to_be_bytes());
    out[16..24].copy_from_slice(&reservation.next_offset.to_be_bytes());
    let crc = crate::segment::format::crc32(&[&out[0..24]]);
    out[24..28].copy_from_slice(&crc.to_be_bytes());
    out
}

/// Either version. A file of the wrong length for its version, or with a
/// bad checksum, does not decode: a torn write never reaches the name,
/// since every write goes through a temporary and a rename.
fn decode(bytes: &[u8]) -> Option<Reservation> {
    let word = |at: usize| Some(u64::from_be_bytes(bytes.get(at..at + 8)?.try_into().ok()?));
    let magic = u32::from_be_bytes(bytes.get(0..4)?.try_into().ok()?);
    let version = u16::from_be_bytes(bytes.get(4..6)?.try_into().ok()?);
    let body = match version {
        VERSION_INDEX if bytes.len() == INDEX_LEN => 16,
        VERSION if bytes.len() == ENCODED_LEN => 24,
        _ => return None,
    };
    let crc = u32::from_be_bytes(bytes[body..body + 4].try_into().ok()?);
    if magic != MAGIC || crate::segment::format::crc32(&[&bytes[0..body]]) != crc {
        return None;
    }
    let index = Index::new(word(8)?);
    if version == VERSION_INDEX {
        return Some(Reservation::through_index(index));
    }
    Some(Reservation {
        index,
        next_offset: word(16)?,
    })
}

/// The reserved index in `dir`, or `None` when the copy never took one.
pub(crate) fn load(dir: &Path) -> io::Result<Option<Index>> {
    Ok(load_reservation(dir)?.map(|reservation| reservation.index))
}

/// The reservation in `dir`, both numbers, or `None` when the copy never
/// took one.
pub(crate) fn load_reservation(dir: &Path) -> io::Result<Option<Reservation>> {
    // Named in every error, since a caller reading several copies' files
    // cannot otherwise say which one failed.
    let file = dir.join(FILE_NAME);
    let Some(bytes) = state_file::load(dir, FILE_NAME)
        .map_err(|err| io::Error::new(err.kind(), format!("{}: {err}", file.display())))?
    else {
        return Ok(None);
    };
    decode(&bytes).map(Some).ok_or_else(|| {
        invalid(format!(
            "{} does not decode; it holds the copy's reserved Raft index and cannot be rebuilt",
            file.display()
        ))
    })
}

/// Replace the reservation in `dir` with `reservation`, synced.
pub(crate) fn store(dir: &Path, reservation: impl Into<Reservation>) -> io::Result<()> {
    state_file::store(dir, FILE_NAME, &[&encode(reservation.into())])
}

/// Mark the reservation in `dir` as carried by a rotation, synced. Written
/// before the reservation itself, so a carried reservation is never
/// without it.
pub(crate) fn mark_carried(dir: &Path) -> io::Result<()> {
    state_file::store(dir, CARRIED_FILE_NAME, &[&[]])
}

/// Whether a rotation carried a reservation into `dir`.
pub(crate) fn carried(dir: &Path) -> io::Result<bool> {
    Ok(state_file::load(dir, CARRIED_FILE_NAME)?.is_some())
}

/// Whether `path` is the reservation file or its carried mark in `dir`, or
/// the temporary either write leaves.
pub(crate) fn is_reservation(dir: &Path, path: &Path) -> bool {
    [FILE_NAME, CARRIED_FILE_NAME]
        .iter()
        .any(|name| path == dir.join(name) || path == state_file::temporary(dir, name))
}

#[cfg(test)]
mod tests;
