//! The id of the last purged entry, kept in `raft-purged`.
//!
//! Segments are deleted whole, so the log's files cannot say where a purge
//! stopped, and a purge past the log's end leaves no entry to carry the id.
//! The file is written before anything is deleted: the log starts after the
//! id it names whatever bytes remain below.
//!
//! Nothing can rebuild it, so a file that does not decode fails the open.
//!
//! Version 2 adds the offset after the purged entry, written only when it
//! is not the entry's index plus one. A log that restarts empty after the
//! id starts there. Version 1 bytes stay what they were while every entry
//! takes one offset, and a build that predates version 2 refuses it.
//!
//! Version 3 is version 2's layout, end always written, for an id past the
//! offset-rule marker: the entry after it takes no offset when it holds no
//! record. Older builds refuse it, so none restarts a switched log under
//! the old rule.

use std::io;
use std::path::Path;

use super::{invalid, state_file};
use crate::log::position::one_per_entry;
use crate::log::{Index, Offset};

/// `"FLPG"`.
const MAGIC: u32 = 0x464C_5047;
const VERSION: u16 = 1;
/// Carries [`Purged::end`].
const VERSION_END: u16 = 2;
/// Carries [`Purged::end`] and says the entry after is switched.
const VERSION_SWITCHED: u16 = 3;
/// magic(4) + version(2) + reserved(2) + index(8) + generation(8) + crc(4)
const ENCODED_LEN: usize = 28;
/// Version 2: the end(8) before the crc.
const ENCODED_END_LEN: usize = 36;
pub(crate) const FILE_NAME: &str = "raft-purged";

/// The last purged entry: its index and the generation that stands for its
/// term.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Purged {
    pub(super) index: Index,
    pub(super) generation: u64,
    /// The offset after the entry, when it is not `index + 1`. Build with
    /// [`Purged::ending_at`] so one end has one spelling.
    pub(super) end: Option<Offset>,
    /// The entry after the id comes after the offset-rule marker.
    pub(super) switched: bool,
}

impl Purged {
    /// The purged id at `index` whose entry ends at offset `end`, with
    /// `switched` when the entry after it comes after the offset-rule marker.
    pub(super) fn ending_at(index: Index, generation: u64, end: Offset, switched: bool) -> Self {
        Self {
            index,
            generation,
            end: (switched || end != one_per_entry::offset_after(index)).then_some(end),
            switched,
        }
    }

    /// The offset after the purged entry, where a log emptied by the purge
    /// starts.
    pub(super) fn end(&self) -> Offset {
        self.end.unwrap_or(one_per_entry::offset_after(self.index))
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let (version, len) = match self.end {
            _ if self.switched => (VERSION_SWITCHED, ENCODED_END_LEN),
            None => (VERSION, ENCODED_LEN),
            Some(_) => (VERSION_END, ENCODED_END_LEN),
        };
        let mut out = vec![0u8; len];
        out[0..4].copy_from_slice(&MAGIC.to_be_bytes());
        out[4..6].copy_from_slice(&version.to_be_bytes());
        out[8..16].copy_from_slice(&self.index.get().to_be_bytes());
        out[16..24].copy_from_slice(&self.generation.to_be_bytes());
        if let Some(end) = self.end {
            out[24..32].copy_from_slice(&end.to_be_bytes());
        }
        let crc = crate::segment::format::crc32(&[&out[..len - 4]]);
        out[len - 4..].copy_from_slice(&crc.to_be_bytes());
        out
    }

    pub(super) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 6 {
            return None;
        }
        let magic = u32::from_be_bytes(bytes[0..4].try_into().ok()?);
        let version = u16::from_be_bytes(bytes[4..6].try_into().ok()?);
        let len = match version {
            VERSION => ENCODED_LEN,
            VERSION_END | VERSION_SWITCHED => ENCODED_END_LEN,
            _ => return None,
        };
        if magic != MAGIC || bytes.len() != len {
            return None;
        }
        // A later version may give these bytes a meaning this build would ignore.
        if bytes[6..8] != [0, 0] {
            return None;
        }
        let crc = u32::from_be_bytes(bytes[len - 4..].try_into().ok()?);
        if crate::segment::format::crc32(&[&bytes[..len - 4]]) != crc {
            return None;
        }
        let index = Index::new(u64::from_be_bytes(bytes[8..16].try_into().ok()?));
        let generation = u64::from_be_bytes(bytes[16..24].try_into().ok()?);
        let end = match version {
            VERSION => None,
            _ => {
                let end = u64::from_be_bytes(bytes[24..32].try_into().ok()?);
                // An end that is index + 1 is written as version 1 unless
                // the id is switched.
                if version == VERSION_END && end == one_per_entry::offset_after(index) {
                    return None;
                }
                Some(end)
            }
        };
        // Generation 0 is no term, so it names no entry.
        (generation != 0).then_some(Self {
            index,
            generation,
            end,
            switched: version == VERSION_SWITCHED,
        })
    }
}

pub(super) fn load(dir: &Path) -> io::Result<Option<Purged>> {
    let Some(bytes) = state_file::load(dir, FILE_NAME)? else {
        return Ok(None);
    };
    Purged::decode(&bytes).map(Some).ok_or_else(|| {
        invalid(format!(
            "{} does not decode; it holds the id of the last purged entry and cannot be rebuilt from the log",
            dir.join(FILE_NAME).display()
        ))
    })
}

pub(super) fn store(dir: &Path, purged: &Purged) -> io::Result<()> {
    state_file::store(dir, FILE_NAME, &[&purged.encode()])
}
