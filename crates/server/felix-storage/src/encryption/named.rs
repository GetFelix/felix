//! Which data keys a shard's files name, so a keyring keeps exactly those.
//!
//! Every file sealed under a data key names it near its start:
//!
//! - a record or frame segment, in its header's seal (`docs/storage-format.md`,
//!   "Sealed records" and "Sealed frames");
//! - a Raft snapshot, after its `FXSN` magic and format;
//! - a file replaced whole (`keys.idx`, `head`, the producer files, the
//!   carried floor), after its `FXSF` magic and format.
//!
//! The scan covers the shard's directory with everything under it, such as a
//! base pull's staging log, and the copies a Raft copy rotation moved into
//! `.kept/`, whose records a re-form start can bring back. It answers
//! [`Named::Unsure`] whenever it cannot be sure: a file it cannot read, a
//! segment header that does not decode (one being made has a torn header),
//! or a shard whose segments were offloaded, since a copy in the object
//! store names keys no local file does. A keyring is never pruned then.

use std::collections::BTreeSet;
use std::io::{self, Read};
use std::path::Path;

use super::keyring::DataKeyId;
use crate::segment::format::{SEGMENT_MAGIC, SegmentHeader};
use crate::segment::frame::FrameSegmentHeader;

/// The longest prefix a key is named in: a sealed segment header.
const PREFIX_LEN: usize = 128;
const SNAPSHOT_MAGIC: [u8; 4] = *b"FXSN";
const FILE_MAGIC: [u8; 4] = *b"FXSF";

/// The data keys a shard's files name.
#[derive(Debug, PartialEq, Eq)]
pub enum Named {
    /// Every key a file names; a key not here is named by none.
    Exactly(BTreeSet<DataKeyId>),
    /// The scan could not be sure, for the reason given. Keep every key.
    Unsure(String),
}

/// The keys named under the shard directory `dir` and its kept copies.
pub fn named_keys(dir: &Path) -> io::Result<Named> {
    let mut keys = BTreeSet::new();
    let mut dirs = vec![dir.to_path_buf()];
    #[cfg(feature = "raft")]
    for kept in crate::raft_copy::kept_copies(dir)? {
        dirs.push(kept.path);
    }
    while let Some(next) = dirs.pop() {
        for entry in crate::fs::read_dir(&next)? {
            let entry = entry?;
            let path = entry.path();
            let kind = entry.file_type()?;
            if kind.is_dir() {
                dirs.push(path);
                continue;
            }
            if !kind.is_file() {
                continue;
            }
            if entry.file_name() == crate::disk_log::offload::manifest::FILE_NAME {
                return Ok(Named::Unsure(format!(
                    "{}: offloaded segments may name keys no local file does",
                    path.display()
                )));
            }
            match key_of(&path)? {
                Key::None | Key::Plain => {}
                Key::Names(id) => {
                    keys.insert(id);
                }
                Key::Unsure(why) => {
                    return Ok(Named::Unsure(format!("{}: {why}", path.display())));
                }
            }
        }
    }
    Ok(Named::Exactly(keys))
}

/// How many segments under the shard directory `dir` are in the clear: a
/// shard that gained a keyring keeps its older segments as they were until
/// retention or a re-encryption removes them. Kept copies are not counted.
/// A file that cannot be read, or whose header does not decode, counts as
/// neither.
pub(crate) fn plaintext_segments(dir: &Path) -> io::Result<u64> {
    let mut count = 0;
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(next) = dirs.pop() {
        let entries = match crate::fs::read_dir(&next) {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        for entry in entries {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file() && matches!(key_of(&entry.path())?, Key::Plain) {
                count += 1;
            }
        }
    }
    Ok(count)
}

enum Key {
    None,
    /// A segment in the clear.
    Plain,
    Names(DataKeyId),
    Unsure(&'static str),
}

fn key_of(path: &Path) -> io::Result<Key> {
    let mut prefix = Vec::with_capacity(PREFIX_LEN);
    match crate::fs::File::open(path) {
        Ok(file) => {
            file.take(PREFIX_LEN as u64).read_to_end(&mut prefix)?;
        }
        // Removed by retention or a purge since the listing.
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Key::None),
        Err(err) => return Err(err),
    }
    Ok(classify(&prefix))
}

/// The key a file whose first bytes are `prefix` names.
fn classify(prefix: &[u8]) -> Key {
    if prefix.starts_with(&SEGMENT_MAGIC.to_be_bytes()) {
        if let Ok(header) = FrameSegmentHeader::decode(prefix) {
            return header
                .seal
                .map_or(Key::Plain, |seal| Key::Names(seal.key_id));
        }
        if let Ok(header) = SegmentHeader::decode(prefix) {
            return header
                .seal
                .map_or(Key::Plain, |seal| Key::Names(seal.key_id));
        }
        return Key::Unsure("a segment header that does not decode");
    }
    if prefix.starts_with(&SNAPSHOT_MAGIC) || prefix.starts_with(&FILE_MAGIC) {
        return match prefix.get(6..10) {
            Some(id) => Key::Names(u32::from_be_bytes(id.try_into().expect("4 bytes"))),
            None => Key::Unsure("a sealed file shorter than its header"),
        };
    }
    Key::None
}

#[cfg(test)]
mod tests;
