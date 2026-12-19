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
//! own copy of the keyring, so an older key they name stays until they go; a
//! subdirectory with a keyring of its own, which is a shard of its own and
//! is reported; and a shard with offloaded segments, whose copies in the
//! object store cannot be rewritten here, is refused.
//!
//! A crash can leave the temporary a whole file was being replaced through
//! (`head.tmp`, `raft-snapshot.recv` and the like). It is sealed for the
//! file's final name and is never read: the broker overwrites or removes it.
//! Since the file it was replacing supersedes it, it is removed here too.

use std::collections::BTreeSet;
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

/// Temporaries the broker writes a sealed whole file through before renaming
/// it into place. A leftover one is never read: the next store overwrites
/// it, and a Raft snapshot's are removed when the log opens.
const LEFTOVER_TEMPORARIES: &[&str] = &[
    "head.tmp",
    "producers.tmp",
    "producers.forgotten.tmp",
    "raft-floor.tmp",
    "keys.idx.tmp",
    "raft-snapshot.tmp",
    "raft-snapshot.recv",
];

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
    /// Older data keys still in the keyring because a copy under `.kept/`
    /// names them.
    pub kept: Vec<DataKeyId>,
    /// Older data keys still in the keyring that no kept copy names: a file
    /// in a subdirectory with its own keyring names the same id, or the
    /// scan for named keys could not be sure.
    pub remaining: Vec<DataKeyId>,
    /// Subdirectories with a keyring of their own, not rewritten here.
    pub nested: Vec<PathBuf>,
    /// Leftover temporaries removed.
    pub removed: usize,
}

/// Rotate `keys` to a fresh data key and seal every file under `dir` that
/// names an older one again under it. `keys` is the shard's rotating handle
/// over the keyring in `dir`, and nothing else may have the shard open.
pub fn reencrypt_shard(dir: &Path, keys: &SegmentKeys) -> io::Result<Reencrypted> {
    let found = files(dir)?;
    if found.offloaded {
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
        nested: found.nested,
        ..Reencrypted::default()
    };
    for path in &found.leftover {
        match std::fs::remove_file(path) {
            Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err),
            _ => done.removed += 1,
        }
    }
    if !found.leftover.is_empty() {
        crate::io::sync_dir(dir)?;
    }
    for path in found.files {
        match rewrite(&path, &keyring, key)? {
            Outcome::Rewritten => done.rewritten += 1,
            Outcome::Plaintext => done.plaintext += 1,
            Outcome::Current | Outcome::Other => {}
        }
    }
    done.dropped = keys
        .prune()
        .map_err(|err| io::Error::other(format!("prune {}: {err}", dir.display())))?;
    // Only for the report: the shard is done, so a scan that fails leaves
    // every older key reported as remaining.
    let kept = named_by_kept_copies(dir).unwrap_or_else(|err| {
        tracing::warn!(dir = %dir.display(), error = %err, "could not scan the kept copies");
        BTreeSet::new()
    });
    for id in keys.current().key_ids().filter(|id| *id != key) {
        if kept.contains(&id) {
            done.kept.push(id);
        } else {
            done.remaining.push(id);
        }
    }
    Ok(done)
}

/// The keys the shard's copies under `.kept/` name. A kept copy the scan is
/// unsure of names none here, so its keys are reported as remaining.
#[cfg(feature = "raft")]
fn named_by_kept_copies(dir: &Path) -> io::Result<BTreeSet<DataKeyId>> {
    let mut named = BTreeSet::new();
    for kept in crate::raft_copy::kept_copies(dir)? {
        if let super::Named::Exactly(keys) = super::named_keys(&kept.path)? {
            named.extend(keys);
        }
    }
    Ok(named)
}

#[cfg(not(feature = "raft"))]
fn named_by_kept_copies(_dir: &Path) -> io::Result<BTreeSet<DataKeyId>> {
    Ok(BTreeSet::new())
}

/// What is under a shard directory.
#[derive(Default)]
struct Found {
    /// Files that may name a key.
    files: Vec<PathBuf>,
    /// Temporaries a crash left, to remove.
    leftover: Vec<PathBuf>,
    /// Subdirectories with a keyring of their own.
    nested: Vec<PathBuf>,
    /// Whether the shard's segments were offloaded.
    offloaded: bool,
}

/// Every file under `dir`, but the keyring and anything under a directory
/// with a keyring of its own.
fn files(dir: &Path) -> io::Result<Found> {
    let manifest = crate::disk_log::offload::manifest::FILE_NAME;
    let mut found = Found::default();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        if next != dir && next.join(KEYRING_FILE).exists() {
            found.nested.push(next);
            continue;
        }
        for entry in std::fs::read_dir(&next)? {
            let entry = entry?;
            let path = entry.path();
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push(path);
            } else if kind.is_file() && entry.file_name() != KEYRING_FILE {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name == manifest {
                    found.offloaded = true;
                }
                if name.ends_with(REWRITING) || LEFTOVER_TEMPORARIES.contains(&name.as_ref()) {
                    found.leftover.push(path);
                } else {
                    found.files.push(path);
                }
            }
        }
    }
    found.files.sort();
    found.nested.sort();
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
    let what = path.display().to_string();
    let mut prefix = Vec::with_capacity(10);
    {
        use std::io::Read;
        std::fs::File::open(path)?
            .take(10)
            .read_to_end(&mut prefix)?;
    }
    // A snapshot can be large, so it is streamed a chunk at a time. Segments
    // are bounded by the segment size, and whole files are small.
    if !prefix.starts_with(&SEGMENT_MAGIC.to_be_bytes()) && prefix.starts_with(&SNAPSHOT_MAGIC) {
        let named = prefix
            .get(6..10)
            .map(|id| u32::from_be_bytes(id.try_into().expect("4 bytes")))
            .ok_or_else(|| io::Error::other(format!("{what}: a sealed snapshot cut short")))?;
        if named == key {
            return Ok(Outcome::Current);
        }
        replace_with(path, |out| snapshot(keyring, path, out, &what))?;
        return Ok(Outcome::Rewritten);
    }
    let bytes = std::fs::read(path)?;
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
        } else {
            return Ok(Outcome::Other);
        };
    match (named, sealed) {
        (None, _) => Ok(Outcome::Plaintext),
        (Some(_), None) => Ok(Outcome::Current),
        (Some(_), Some(sealed)) => {
            replace_with(path, |out| {
                use std::io::Write;
                out.write_all(&sealed)
            })?;
            Ok(Outcome::Rewritten)
        }
    }
}

#[cfg(feature = "raft")]
fn snapshot(
    keyring: &OpenKeyring,
    path: &Path,
    out: &mut impl io::Write,
    what: &str,
) -> io::Result<()> {
    let file = std::fs::File::open(path)?;
    let len = file.metadata()?.len();
    let mut input = io::BufReader::new(file);
    crate::raft_log::snapshot::reseal_sealed(keyring, keyring, &mut input, len, out, what)
}

#[cfg(not(feature = "raft"))]
fn snapshot(
    _keyring: &OpenKeyring,
    _path: &Path,
    _out: &mut impl io::Write,
    what: &str,
) -> io::Result<()> {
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

/// Replace `path` with what `write` writes: written beside it, synced,
/// renamed over it, and the directory synced. Nothing is renamed when
/// `write` fails, and the file beside it is removed.
fn replace_with(
    path: &Path,
    write: impl FnOnce(&mut io::BufWriter<std::fs::File>) -> io::Result<()>,
) -> io::Result<()> {
    use std::io::Write;
    let mut beside = path.as_os_str().to_owned();
    beside.push(REWRITING);
    let beside = PathBuf::from(beside);
    let written = (|| {
        let mut out = io::BufWriter::new(std::fs::File::create(&beside)?);
        write(&mut out)?;
        out.flush()?;
        out.get_ref().sync_all()
    })();
    if let Err(err) = written {
        let _ = std::fs::remove_file(&beside);
        return Err(err);
    }
    std::fs::rename(&beside, path)?;
    crate::io::sync_dir(path.parent().expect("a file has a directory"))
}
