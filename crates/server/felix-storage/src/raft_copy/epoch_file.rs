//! A copy's group epoch, kept in `raft-epoch`: the stream incarnation and,
//! for every re-form the copy's log went through, the base it started from,
//! the epoch's first index and, when recorded, its first offset and the end
//! of the offsets it lost.
//!
//! An entry's epoch is not stored in its record; it is derived from these
//! bases (see [`EpochFile::epoch_at`]). A copy without the file is at epoch
//! 0. Nothing can rebuild it, so a file that does not decode is an error.
//! See `docs/storage-format.md`, "`raft-epoch`".

use std::io;
use std::path::Path;

use crate::raft_log::state_file;

/// `"FLEP"`.
const MAGIC: u32 = 0x464C_4550;
/// Bases without offsets. Still read, and written while no base has one, so
/// a file stays the same bytes until a re-form records them.
const VERSION_INDEX: u16 = 1;
/// Bases with a first offset and a lost range end.
const VERSION: u16 = 2;
/// magic(4) + version(2) + epochs(2) + incarnation(8)
const HEADER_LEN: usize = 16;
/// flags(1) + reserved(7) + base index(8) + base epoch(8) + base term(8) + first index(8)
const BASE_LEN_INDEX: usize = 40;
/// [`BASE_LEN_INDEX`] + first offset(8) + lost end(8)
const BASE_LEN: usize = 56;
const CRC_LEN: usize = 4;
const HAS_BASE: u8 = 1;
const HAS_FIRST_OFFSET: u8 = 2;
const HAS_LOST_END: u8 = 4;
pub(crate) const FILE_NAME: &str = "raft-epoch";

/// A log id with its group epoch: the entry at `index`, written in `term`
/// of epoch `epoch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EpochLogId {
    pub index: u64,
    pub epoch: u64,
    pub term: u64,
}

/// How one re-form started its epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochBase {
    /// The base's last log id, `None` for an empty base.
    pub base_last: Option<EpochLogId>,
    /// The epoch's first index. Indexes from the base's end up to it are a
    /// gap: offsets no record will ever take.
    pub first_index: u64,
    /// The epoch's first offset, when the re-form recorded one. Without it
    /// the first offset is the first index, as every re-form so far chose
    /// ([`Self::first_offset`]).
    pub first_offset: Option<u64>,
    /// The end of the offsets the re-form lost: from the base's next offset
    /// up to here the control plane saw records committed that the base
    /// does not hold. At or below the first offset, and not below the
    /// base's end. `None` when the re-form
    /// did not record it, and then the whole jump is unaccounted for.
    pub lost_end: Option<u64>,
}

impl EpochBase {
    /// A base recorded without offsets, as every re-form before them was.
    pub fn without_offsets(base_last: Option<EpochLogId>, first_index: u64) -> Self {
        Self {
            base_last,
            first_index,
            first_offset: None,
            lost_end: None,
        }
    }

    /// The epoch's first offset: the recorded one, else its first index.
    pub fn first_offset(&self) -> u64 {
        self.first_offset.unwrap_or(self.first_index)
    }

    /// Whether `other` names the same re-form: the same base and first
    /// index. The offsets are left out, since a copy written from a record
    /// that predates them holds none, and the log ids alone fix the epoch.
    pub fn same_epoch(&self, other: &Self) -> bool {
        self.base_last == other.base_last && self.first_index == other.first_index
    }

    /// Whether `a` and `b` name the same re-forms, in order
    /// ([`Self::same_epoch`]).
    pub fn same_epochs(a: &[Self], b: &[Self]) -> bool {
        a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.same_epoch(b))
    }

    /// One past the base's last index.
    pub(crate) fn base_end(&self) -> u64 {
        self.base_last
            .map_or(0, |last| last.index.saturating_add(1))
    }
}

/// Where an index sits in a log of some epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EpochAt {
    /// An entry written in this epoch, or copied into a later base from it.
    Entry(u64),
    /// In the gap this epoch's re-form left: never a record.
    Gap(u64),
}

/// The contents of `raft-epoch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EpochFile {
    pub(crate) incarnation: u64,
    /// The base of epoch `n + 1` at position `n`, so the copy's epoch is the
    /// length.
    pub(crate) bases: Vec<EpochBase>,
}

impl EpochFile {
    pub(crate) fn epoch(&self) -> u64 {
        self.bases.len() as u64
    }

    /// The epoch of index `index` in a log at epoch `epoch` whose re-forms
    /// started from `bases`: the highest epoch at or below `epoch` whose
    /// first index is at or below it, a gap when it sits between that
    /// epoch's base end and first index, else epoch 0.
    pub(crate) fn epoch_at(bases: &[EpochBase], epoch: u64, index: u64) -> EpochAt {
        let upto = usize::try_from(epoch)
            .unwrap_or(usize::MAX)
            .min(bases.len());
        for (n, base) in bases[..upto].iter().enumerate().rev() {
            let e = n as u64 + 1;
            if index >= base.first_index {
                return EpochAt::Entry(e);
            }
            if index >= base.base_end() {
                return EpochAt::Gap(e);
            }
        }
        EpochAt::Entry(0)
    }

    fn encode(&self) -> io::Result<Vec<u8>> {
        let count = u16::try_from(self.bases.len())
            .map_err(|_| io::Error::other("too many epochs for raft-epoch"))?;
        let offsets = self
            .bases
            .iter()
            .any(|base| base.first_offset.is_some() || base.lost_end.is_some());
        let (version, base_len) = if offsets {
            (VERSION, BASE_LEN)
        } else {
            (VERSION_INDEX, BASE_LEN_INDEX)
        };
        let mut out = Vec::with_capacity(HEADER_LEN + self.bases.len() * base_len + CRC_LEN);
        out.extend_from_slice(&MAGIC.to_be_bytes());
        out.extend_from_slice(&version.to_be_bytes());
        out.extend_from_slice(&count.to_be_bytes());
        out.extend_from_slice(&self.incarnation.to_be_bytes());
        for base in &self.bases {
            let last = base.base_last.unwrap_or(EpochLogId {
                index: 0,
                epoch: 0,
                term: 0,
            });
            let mut flags = 0;
            for (set, flag) in [
                (base.base_last.is_some(), HAS_BASE),
                (base.first_offset.is_some(), HAS_FIRST_OFFSET),
                (base.lost_end.is_some(), HAS_LOST_END),
            ] {
                if set {
                    flags |= flag;
                }
            }
            out.push(flags);
            out.extend_from_slice(&[0; 7]);
            for value in [last.index, last.epoch, last.term, base.first_index] {
                out.extend_from_slice(&value.to_be_bytes());
            }
            if offsets {
                for value in [base.first_offset, base.lost_end] {
                    out.extend_from_slice(&value.unwrap_or(0).to_be_bytes());
                }
            }
        }
        let crc = crate::segment::format::crc32(&[&out]);
        out.extend_from_slice(&crc.to_be_bytes());
        Ok(out)
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let u64_at = |at: usize| Some(u64::from_be_bytes(bytes.get(at..at + 8)?.try_into().ok()?));
        let header = bytes.get(..HEADER_LEN)?;
        let count = usize::from(u16::from_be_bytes(header[6..8].try_into().ok()?));
        let (offsets, base_len) = match u16::from_be_bytes(header[4..6].try_into().ok()?) {
            VERSION_INDEX => (false, BASE_LEN_INDEX),
            VERSION => (true, BASE_LEN),
            _ => return None,
        };
        if u32::from_be_bytes(header[0..4].try_into().ok()?) != MAGIC
            || bytes.len() != HEADER_LEN + count * base_len + CRC_LEN
        {
            return None;
        }
        let body = bytes.len() - CRC_LEN;
        let crc = u32::from_be_bytes(bytes[body..].try_into().ok()?);
        if crate::segment::format::crc32(&[&bytes[..body]]) != crc {
            return None;
        }
        let known = if offsets {
            HAS_BASE | HAS_FIRST_OFFSET | HAS_LOST_END
        } else {
            HAS_BASE
        };
        let mut bases = Vec::with_capacity(count);
        for n in 0..count {
            let at = HEADER_LEN + n * base_len;
            // The base of epoch n + 1 ends on an entry of epoch n or
            // earlier, and its first index is at or above its end.
            let flags = bytes[at];
            if flags & !known != 0 || bytes[at + 1..at + 8].iter().any(|byte| *byte != 0) {
                return None;
            }
            // An offset the flags leave out is zero, so each base has one
            // encoding.
            let field = |flag: u8, at: usize| -> Option<Option<u64>> {
                let value = u64_at(at)?;
                match flags & flag != 0 {
                    true => Some(Some(value)),
                    false if value == 0 => Some(None),
                    false => None,
                }
            };
            let base_last = match flags & HAS_BASE {
                0 => None,
                _ => Some(EpochLogId {
                    index: u64_at(at + 8)?,
                    epoch: u64_at(at + 16)?,
                    term: u64_at(at + 24)?,
                }),
            };
            let base = EpochBase {
                base_last,
                first_index: u64_at(at + 32)?,
                first_offset: if offsets {
                    field(HAS_FIRST_OFFSET, at + 40)?
                } else {
                    None
                },
                lost_end: if offsets {
                    field(HAS_LOST_END, at + 48)?
                } else {
                    None
                },
            };
            if base_last.is_some_and(|last| last.epoch > n as u64)
                || base.first_index < base.base_end()
                || base
                    .lost_end
                    // No lower bound: `base_end` is an index, and an entry
                    // without a record takes no offset, so the base's next
                    // offset can sit below it.
                    .is_some_and(|end| end > base.first_offset())
            {
                return None;
            }
            bases.push(base);
        }
        Some(Self {
            incarnation: u64_at(8)?,
            bases,
        })
    }
}

/// The epoch file in `dir`, or `None` when the copy is at epoch 0.
pub(crate) fn load(dir: &Path) -> io::Result<Option<EpochFile>> {
    let Some(bytes) = state_file::load(dir, FILE_NAME)? else {
        return Ok(None);
    };
    EpochFile::decode(&bytes).map(Some).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} does not decode; it holds the copy's group epoch and cannot be rebuilt",
                dir.join(FILE_NAME).display()
            ),
        )
    })
}

/// Replace the epoch file in `dir` with `file`, synced.
pub(crate) fn store(dir: &Path, file: &EpochFile) -> io::Result<()> {
    state_file::store(dir, FILE_NAME, &[&file.encode()?])
}

#[cfg(test)]
mod tests;
