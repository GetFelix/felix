//! What this broker has promised about a shard as a replica: the highest
//! leadership generation it has accepted, and how much of the log it knows is
//! committed.
//!
//! Both have to survive a restart. The routing view a follower checks a sender
//! against is rebuilt from the control plane after one, and may lag; the
//! accepted generation is what still refuses a leader this broker has already
//! seen superseded. The commit offset is what keeps a truncation or a rebuild
//! from discarding records a majority acknowledged. See
//! `docs/replication-design.md`, "Divergence and truncation".
//!
//! It also records whether retention is held at the commit offset, so a log
//! under `Quorum` replication is held from the moment it opens rather than
//! from its first replication pass or batch.
//!
//! Unlike the generation history this is not derived and cannot be rebuilt, so
//! a file that is present but does not decode fails the open instead of
//! reading as empty.
//!
//! A Raft log saves its commit about once a second. Replacing the file each
//! time costs a rename and a directory sync, and both force a journal
//! commit that the log's own flushes then wait behind. So a Raft log's file
//! holds two copies, each in its own block, and a write overwrites the older
//! one in place and syncs only its data. A torn write damages only the copy
//! being written, so the open still finds the one before it.

use std::path::{Path, PathBuf};

use super::crash_point;
use crate::io::sync_dir;
use crate::log::Offset;
use crate::{Result, StorageError};

/// `"FLRS"`.
const MAGIC: u32 = 0x464C_5253;
const VERSION: u16 = 1;
/// A file that also holds the committed generation. Only a Raft log writes
/// one, so every other log's file stays readable by older builds.
const VERSION_COMMITTED: u16 = 2;
/// magic(4) + version(2) + flags(2) + generation(8) + commit(8) + crc(4)
const ENCODED_LEN: usize = 28;
/// [`ENCODED_LEN`] with the committed generation(8) before the crc.
const ENCODED_LEN_COMMITTED: usize = 36;
const FILE_NAME: &str = "replica";
/// Retention is held at the commit offset. The flags were a reserved zero
/// that no build checked, so an older build reads this file unchanged.
const FLAG_HOLD_AT_COMMIT: u16 = 1;
/// Two slots written in turn. Only a Raft log writes it.
const VERSION_SLOTS: u16 = 3;
/// magic(4) + version(2) + flags(2) + generation(8) + commit(8) + committed
/// generation(8) + sequence(8) + crc(4)
const SLOT_LEN: usize = 44;
/// Where the second slot starts: a block of its own, so a torn write of one
/// slot cannot reach the other.
const SLOT_STRIDE: usize = 4096;
const SLOTTED_LEN: usize = SLOT_STRIDE + SLOT_LEN;

/// The persisted state. The generation and the commit offset only ever rise,
/// except that an offline restore to a backup point lowers the commit offset.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ReplicaState {
    pub(super) accepted_generation: u64,
    /// One past the last record known committed. Records below it that this
    /// log holds must not be cut.
    pub(super) commit_offset: Offset,
    /// See `DiskLog::hold_retention_at_commit`.
    pub(super) hold_at_commit: bool,
    /// The generation of the record just below `commit_offset` when a Raft
    /// log saved it, zero when not known. An index alone does not name an
    /// entry: a log can hold another term's entry there.
    pub(super) committed_generation: u64,
}

impl ReplicaState {
    pub(super) fn encode(&self) -> Vec<u8> {
        let (version, len) = if self.committed_generation == 0 {
            (VERSION, ENCODED_LEN)
        } else {
            (VERSION_COMMITTED, ENCODED_LEN_COMMITTED)
        };
        let mut out = vec![0u8; len];
        out[0..4].copy_from_slice(&MAGIC.to_be_bytes());
        out[4..6].copy_from_slice(&version.to_be_bytes());
        let flags = if self.hold_at_commit {
            FLAG_HOLD_AT_COMMIT
        } else {
            0
        };
        out[6..8].copy_from_slice(&flags.to_be_bytes());
        out[8..16].copy_from_slice(&self.accepted_generation.to_be_bytes());
        out[16..24].copy_from_slice(&self.commit_offset.to_be_bytes());
        if version == VERSION_COMMITTED {
            out[24..32].copy_from_slice(&self.committed_generation.to_be_bytes());
        }
        let body = len - 4;
        let crc = crate::segment::format::crc32(&[&out[..body]]);
        out[body..].copy_from_slice(&crc.to_be_bytes());
        out
    }

    pub(super) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < ENCODED_LEN {
            return None;
        }
        let magic = u32::from_be_bytes(bytes[0..4].try_into().ok()?);
        let version = u16::from_be_bytes(bytes[4..6].try_into().ok()?);
        let flags = u16::from_be_bytes(bytes[6..8].try_into().ok()?);
        let len = match version {
            VERSION => ENCODED_LEN,
            VERSION_COMMITTED => ENCODED_LEN_COMMITTED,
            _ => return None,
        };
        if magic != MAGIC || bytes.len() != len {
            return None;
        }
        let body = len - 4;
        let crc = u32::from_be_bytes(bytes[body..].try_into().ok()?);
        if crate::segment::format::crc32(&[&bytes[..body]]) != crc {
            return None;
        }
        let committed_generation = if version == VERSION_COMMITTED {
            u64::from_be_bytes(bytes[24..32].try_into().ok()?)
        } else {
            0
        };
        // Version 2 with no generation is not something `encode` writes.
        if version == VERSION_COMMITTED && committed_generation == 0 {
            return None;
        }
        Some(Self {
            accepted_generation: u64::from_be_bytes(bytes[8..16].try_into().ok()?),
            commit_offset: u64::from_be_bytes(bytes[16..24].try_into().ok()?),
            hold_at_commit: flags & FLAG_HOLD_AT_COMMIT != 0,
            committed_generation,
        })
    }
}

fn encode_slot(state: &ReplicaState, sequence: u64) -> [u8; SLOT_LEN] {
    let mut out = [0u8; SLOT_LEN];
    out[0..4].copy_from_slice(&MAGIC.to_be_bytes());
    out[4..6].copy_from_slice(&VERSION_SLOTS.to_be_bytes());
    let flags = if state.hold_at_commit {
        FLAG_HOLD_AT_COMMIT
    } else {
        0
    };
    out[6..8].copy_from_slice(&flags.to_be_bytes());
    out[8..16].copy_from_slice(&state.accepted_generation.to_be_bytes());
    out[16..24].copy_from_slice(&state.commit_offset.to_be_bytes());
    out[24..32].copy_from_slice(&state.committed_generation.to_be_bytes());
    out[32..40].copy_from_slice(&sequence.to_be_bytes());
    let crc = crate::segment::format::crc32(&[&out[..40]]);
    out[40..].copy_from_slice(&crc.to_be_bytes());
    out
}

/// A slot and its sequence, or `None` for one never written or torn.
fn decode_slot(bytes: &[u8]) -> Option<(ReplicaState, u64)> {
    let field = |at: usize| u64::from_be_bytes(bytes[at..at + 8].try_into().expect("8 bytes"));
    if bytes.len() != SLOT_LEN
        || bytes[0..4] != MAGIC.to_be_bytes()
        || bytes[4..6] != VERSION_SLOTS.to_be_bytes()
        || crate::segment::format::crc32(&[&bytes[..40]]).to_be_bytes() != bytes[40..]
    {
        return None;
    }
    let flags = u16::from_be_bytes([bytes[6], bytes[7]]);
    let state = ReplicaState {
        accepted_generation: field(8),
        commit_offset: field(16),
        hold_at_commit: flags & FLAG_HOLD_AT_COMMIT != 0,
        committed_generation: field(24),
    };
    Some((state, field(32)))
}

/// The newest slot of a slotted file: its state, its sequence and which
/// slot it is. `None` when `bytes` is not one, or no slot decodes.
fn newest_slot(bytes: &[u8]) -> Option<(ReplicaState, u64, usize)> {
    if bytes.len() != SLOTTED_LEN {
        return None;
    }
    [0, 1]
        .into_iter()
        .filter_map(|slot| {
            let at = slot * SLOT_STRIDE;
            decode_slot(&bytes[at..at + SLOT_LEN]).map(|(state, sequence)| (state, sequence, slot))
        })
        .max_by_key(|&(_, sequence, _)| sequence)
}

fn does_not_decode(path: &Path) -> StorageError {
    StorageError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!(
            "{} does not decode; it holds the highest generation this \
             replica accepted and cannot be rebuilt from the log",
            path.display()
        ),
    ))
}

/// Read a shard's replica state. Absent reads as zero: a shard that has never
/// been replicated to, or one written before this file existed.
pub(super) fn load(dir: &Path) -> Result<ReplicaState> {
    let path = path_in(dir);
    match crate::fs::read(&path) {
        Ok(bytes) if bytes.len() == SLOTTED_LEN => newest_slot(&bytes)
            .map(|(state, _, _)| state)
            .ok_or_else(|| does_not_decode(&path)),
        Ok(bytes) => ReplicaState::decode(&bytes).ok_or_else(|| does_not_decode(&path)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(ReplicaState::default()),
        Err(err) => Err(StorageError::Io(err)),
    }
}

/// Write a shard's replica state durably, so a crash leaves the old state or
/// the new one and never neither. Returns once the new state is synced.
///
/// A slotted file has the older slot overwritten in place and its data
/// synced. Any other file is replaced: a temporary, fsynced, renamed over the
/// old file, and the directory synced. A Raft log's state, one with a
/// committed generation, replaces it with a slotted file.
pub(super) fn store(dir: &Path, state: &ReplicaState) -> Result<()> {
    let started = std::time::Instant::now();
    let path = path_in(dir);
    let step = || crash_point::reached(dir).map_err(StorageError::Io);
    step()?;
    let existing = match crate::fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(StorageError::Io(err)),
    };
    match existing {
        Some(bytes) if bytes.len() == SLOTTED_LEN => {
            let (_, sequence, newest) =
                newest_slot(&bytes).ok_or_else(|| does_not_decode(&path))?;
            overwrite_slot(dir, &path, 1 - newest, &encode_slot(state, sequence + 1))?;
        }
        _ if state.committed_generation != 0 => {
            let mut bytes = vec![0u8; SLOTTED_LEN];
            bytes[..SLOT_LEN].copy_from_slice(&encode_slot(state, 1));
            replace(dir, &path, &bytes)?;
        }
        _ => replace(dir, &path, &state.encode())?,
    }
    metrics::counter!(crate::metrics_names::REPLICA_STATE_WRITES_TOTAL).increment(1);
    metrics::histogram!(crate::metrics_names::REPLICA_STATE_WRITE_DURATION_SECONDS)
        .record(started.elapsed().as_secs_f64());
    Ok(())
}

/// Write `slot` over slot `index` and sync its data. The file's size and
/// blocks do not change, so the sync needs no journal commit.
fn overwrite_slot(dir: &Path, path: &Path, index: usize, slot: &[u8]) -> Result<()> {
    use std::io::{Seek, SeekFrom};

    let file = crate::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(StorageError::Io)?;
    (&file)
        .seek(SeekFrom::Start((index * SLOT_STRIDE) as u64))
        .map_err(StorageError::Io)?;
    crash_point::reached(dir).map_err(StorageError::Io)?;
    crate::io::write_all(&file, slot).map_err(StorageError::Io)?;
    crash_point::reached(dir).map_err(StorageError::Io)?;
    crate::io::sync_data(&file)?;
    Ok(())
}

fn replace(dir: &Path, path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;

    let temporary = path.with_extension("tmp");
    let step = || crash_point::reached(dir).map_err(StorageError::Io);
    {
        let mut file = crate::fs::File::create(&temporary).map_err(StorageError::Io)?;
        file.write_all(bytes).map_err(StorageError::Io)?;
        step()?;
        crate::io::sync_all(&file)?;
    }
    step()?;
    crate::fs::rename(&temporary, path).map_err(StorageError::Io)?;
    step()?;
    sync_dir(dir)?;
    Ok(())
}

pub(crate) fn path_in(dir: &Path) -> PathBuf {
    dir.join(FILE_NAME)
}

#[cfg(test)]
mod tests;
