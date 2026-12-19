//! Moving every file of a shard off its older data keys, for a data key
//! believed exposed.
//!
//! A rotation stops new data using a key, and retention ages the old data
//! out. A shard that keeps data for a long time can instead be re-encrypted:
//! its keyring gets a fresh data key, and every file sealed under an older
//! one is sealed again under it and swapped in by rename. A segment keeps
//! every frame or record at the same position with the same header, so
//! nothing that points into it (indexes, durable marks) changes; only the
//! bodies, their tags and checksums, and the segment header's seal do. Once
//! no file names an older key, the keyring drops it.
//!
//! It runs on a shard nothing has open: a broker stopped, or a tool that
//! holds the data root's lock. Each file is replaced whole (written beside
//! it, synced, renamed, the directory synced), and the new key is in the
//! keyring before the first file names it, so a crash leaves every file
//! readable under the keyring on disk, and a second run finishes the job.
//!
//! Not rewritten: a Raft copy's kept copies under `.kept/`, which carry their
//! own copy of the keyring, so an older key they name stays until they go;
//! and a shard with offloaded segments, whose copies in the object store
//! cannot be rewritten here, is refused.

use std::io;
use std::path::{Path, PathBuf};

use super::body_key::{FileSeal, SegmentKey, SegmentSalt};
use super::keyring::{DataKeyId, KEYRING_FILE, OpenKeyring};
use super::segment_keys::SegmentKeys;
use crate::segment::format::{
    DecodeResult, RecordHeader, SEGMENT_MAGIC, SegmentHeader, reseal_record,
};
use crate::segment::frame::{FrameSegmentHeader, SegmentSeal, decode_frame_header, reseal_frame};

/// The suffix a file is written under before it replaces the original.
const REWRITING: &str = ".reencrypting";

/// What a re-encryption did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Reencrypted {
    /// The data key every rewritten file is now sealed under.
    pub key: DataKeyId,
    /// Files sealed again under it.
    pub rewritten: usize,
    /// Segments in the clear, left as they are.
    pub plaintext: usize,
    /// Data keys the keyring dropped once no file named them.
    pub dropped: usize,
    /// Older data keys still in the keyring, named by a kept copy.
    pub kept: Vec<DataKeyId>,
}

/// Rotate `keys` to a fresh data key and seal every file under `dir` that
/// names an older one again under it. `keys` is the shard's rotating handle
/// over the keyring in `dir`, and nothing else may have the shard open.
pub fn reencrypt_shard(dir: &Path, keys: &SegmentKeys) -> io::Result<Reencrypted> {
    if offloaded(dir)? {
        return Err(io::Error::other(format!(
            "{}: its offloaded segments cannot be rewritten here",
            dir.display()
        )));
    }
    let key = keys
        .rotate()
        .map_err(|err| io::Error::other(format!("rotate {}: {err}", dir.display())))?;
    let keyring = keys.current();
    let mut done = Reencrypted {
        key,
        ..Reencrypted::default()
    };
    for path in files(dir)? {
        match rewrite(&path, &keyring, key)? {
            Outcome::Rewritten => done.rewritten += 1,
            Outcome::Plaintext => done.plaintext += 1,
            Outcome::Current | Outcome::Other => {}
        }
    }
    done.dropped = keys
        .prune()
        .map_err(|err| io::Error::other(format!("prune {}: {err}", dir.display())))?;
    done.kept = keys.current().key_ids().filter(|id| *id != key).collect();
    Ok(done)
}

/// Whether the shard's segments were offloaded.
fn offloaded(dir: &Path) -> io::Result<bool> {
    let manifest = crate::disk_log::offload::manifest::FILE_NAME;
    Ok(files(dir)?
        .iter()
        .any(|path| path.file_name().is_some_and(|name| name == manifest)))
}

/// Every file under `dir`, but the keyring and anything under a directory
/// with a keyring of its own. A file a crash left half rewritten is removed.
fn files(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        if next != dir && next.join(KEYRING_FILE).exists() {
            continue;
        }
        for entry in std::fs::read_dir(&next)? {
            let entry = entry?;
            let path = entry.path();
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push(path);
            } else if kind.is_file() && entry.file_name() != KEYRING_FILE {
                if entry.file_name().to_string_lossy().ends_with(REWRITING) {
                    std::fs::remove_file(&path)?;
                    continue;
                }
                found.push(path);
            }
        }
    }
    found.sort();
    Ok(found)
}

enum Outcome {
    /// Sealed again under the new key.
    Rewritten,
    /// Already under the new key.
    Current,
    /// Kept in the clear.
    Plaintext,
    /// Not a file that names a key.
    Other,
}

const SNAPSHOT_MAGIC: [u8; 4] = *b"FXSN";

/// Seal the file at `path` again under `key` when it names another key.
fn rewrite(path: &Path, keyring: &OpenKeyring, key: DataKeyId) -> io::Result<Outcome> {
    let bytes = std::fs::read(path)?;
    let what = path.display().to_string();
    let damaged = |err: crate::Corruption| io::Error::other(format!("{what}: {err}"));
    let (named, sealed): (Option<DataKeyId>, Option<Vec<u8>>) =
        if bytes.starts_with(&SEGMENT_MAGIC.to_be_bytes()) {
            if let Ok(header) = FrameSegmentHeader::decode(&bytes) {
                match header.seal {
                    None => (None, None),
                    Some(seal) if seal.key_id == key => (Some(seal.key_id), None),
                    Some(seal) => (
                        Some(seal.key_id),
                        Some(frames(&bytes, header, keyring, new_seal(key)?).map_err(damaged)?),
                    ),
                }
            } else {
                let header = SegmentHeader::decode(&bytes).map_err(damaged)?;
                match header.seal {
                    None => (None, None),
                    Some(seal) if seal.key_id == key => (Some(seal.key_id), None),
                    Some(seal) => (
                        Some(seal.key_id),
                        Some(records(&bytes, header, keyring, new_seal(key)?).map_err(damaged)?),
                    ),
                }
            }
        } else if FileSeal::is_sealed(&bytes) {
            let named = FileSeal::key_id(&bytes);
            if named == Some(key) {
                (named, None)
            } else {
                let name = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .ok_or_else(|| io::Error::other(format!("{what}: not a UTF-8 name")))?;
                let plain = FileSeal::open(keyring, name, &bytes).map_err(damaged)?;
                let sealed = FileSeal::seal(keyring, name, &plain)
                    .map_err(|err| io::Error::other(format!("{what}: {err}")))?;
                (named, Some(sealed))
            }
        } else if bytes.starts_with(&SNAPSHOT_MAGIC) {
            let named = bytes
                .get(6..10)
                .map(|id| u32::from_be_bytes(id.try_into().expect("4 bytes")));
            if named == Some(key) {
                (named, None)
            } else {
                (named, Some(snapshot(keyring, &bytes, &what)?))
            }
        } else {
            return Ok(Outcome::Other);
        };
    match (named, sealed) {
        (None, _) => Ok(Outcome::Plaintext),
        (Some(_), None) => Ok(Outcome::Current),
        (Some(_), Some(sealed)) => {
            replace(path, &sealed)?;
            Ok(Outcome::Rewritten)
        }
    }
}

#[cfg(feature = "raft")]
fn snapshot(keyring: &OpenKeyring, bytes: &[u8], what: &str) -> io::Result<Vec<u8>> {
    crate::raft_log::snapshot::reseal_sealed(keyring, keyring, bytes, what)
}

#[cfg(not(feature = "raft"))]
fn snapshot(_keyring: &OpenKeyring, _bytes: &[u8], what: &str) -> io::Result<Vec<u8>> {
    Err(io::Error::other(format!(
        "{what}: a Raft snapshot, which this build cannot read"
    )))
}

/// A fresh seal under `key` with a new salt.
fn new_seal(key: DataKeyId) -> io::Result<SegmentSeal> {
    Ok(SegmentSeal {
        key_id: key,
        salt: SegmentSalt::generate().map_err(|err| io::Error::other(err.to_string()))?,
    })
}

/// A frame segment's bytes with every frame sealed again under `seal`.
fn frames(
    bytes: &[u8],
    header: FrameSegmentHeader,
    keyring: &OpenKeyring,
    seal: SegmentSeal,
) -> DecodeResult<Vec<u8>> {
    let old = header.segment_key(Some(keyring))?.expect("a sealed header");
    let new_header = FrameSegmentHeader {
        seal: Some(seal),
        ..header
    };
    let new = segment_key(keyring, seal, header.first_index.get())?;
    let mut out = new_header.encode();
    let mut at = header.encoded_len() as usize;
    while at < bytes.len() {
        let frame = decode_frame_header(&bytes[at..])?;
        out.extend_from_slice(&reseal_frame(&bytes[at..], at as u64, &old, &new)?);
        at += frame.total_len as usize;
    }
    Ok(out)
}

/// A record segment's bytes with every record sealed again under `seal`.
fn records(
    bytes: &[u8],
    header: SegmentHeader,
    keyring: &OpenKeyring,
    seal: SegmentSeal,
) -> DecodeResult<Vec<u8>> {
    let old = header.segment_key(Some(keyring))?.expect("a sealed header");
    let new_header = SegmentHeader {
        seal: Some(seal),
        ..header
    };
    let new = segment_key(keyring, seal, header.base_offset)?;
    let mut out = new_header.encode();
    let mut at = header.encoded_len() as usize;
    while at < bytes.len() {
        let record = RecordHeader::decode(&bytes[at..])?;
        out.extend_from_slice(&reseal_record(&bytes[at..], at as u64, &old, &new)?);
        at += record.encoded_len() as usize;
    }
    Ok(out)
}

fn segment_key(keyring: &OpenKeyring, seal: SegmentSeal, first: u64) -> DecodeResult<SegmentKey> {
    SegmentKey::derive(keyring, seal.key_id, first, &seal.salt).ok_or_else(|| {
        crate::Corruption::new(crate::CorruptionKind::SegmentKey {
            key_id: seal.key_id,
            detail: "the keyring does not hold the new key",
        })
    })
}

/// Replace `path` with `bytes`: written beside it, synced, renamed over it,
/// and the directory synced.
fn replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let mut beside = path.as_os_str().to_owned();
    beside.push(REWRITING);
    let beside = PathBuf::from(beside);
    let mut file = std::fs::File::create(&beside)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&beside, path)?;
    crate::io::sync_dir(path.parent().expect("a file has a directory"))
}
