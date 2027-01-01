//! Evidence, kept outside a data directory, that it is the one the last run
//! on this machine left.
//!
//! A restore can bring back every byte of a data directory, so nothing in it
//! can show it was not restored. Each run writes a fresh token to
//! `<root>/run-token` and the same token, with the boot and the directory's
//! path, to a witness file in memory (`/dev/shm` on Linux), which neither a
//! restore of the directory nor a rollback of the disk brings back, and a
//! reboot clears. A directory whose token the witness names is the one the
//! last run on it left in this boot, or a copy taken during that run. A start
//! that relies on that must treat anything else as possibly restored. See
//! `docs/durable-storage.md`, "The run witness".

use std::path::{Path, PathBuf};

use super::BootId;
use crate::{Result, StorageError, StorageId};

/// The token's name under the durable root.
pub const TOKEN_FILE_NAME: &str = "run-token";

/// Where witnesses are kept: `/dev/shm` on Linux when it is a directory,
/// otherwise nowhere, and no directory is ever witnessed.
pub fn default_dir() -> Option<PathBuf> {
    #[cfg(target_os = "linux")]
    {
        let shm = PathBuf::from("/dev/shm");
        if shm.is_dir() {
            return Some(shm);
        }
    }
    None
}

/// Start the witness of a run on `root`: remove the last run's witness, write
/// `token` to the directory, synced, then witness it in `dir` under `boot`.
/// Call once per run, before any store opens.
///
/// Fails if the old witness cannot be removed or the token cannot be written,
/// since an older copy of the directory would still match it. Returns whether
/// the new witness was written; without one the directory is simply not
/// witnessed.
pub fn witness(
    root: &Path,
    dir: Option<&Path>,
    boot: Option<BootId>,
    token: [u8; 16],
) -> Result<bool> {
    let path = match dir {
        Some(dir) => Some(witness_path(root, dir)?),
        None => None,
    };
    if let Some(path) = &path {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(StorageError::Io(err)),
        }
    }
    super::write_atomically(root, TOKEN_FILE_NAME, hex(&token).as_bytes(), true)?;
    let (Some(path), Some(boot)) = (path, boot) else {
        return Ok(false);
    };
    let body = render(root, boot, &hex(&token))?;
    // Memory only: a crash of the machine clears it anyway.
    let temporary = path.with_extension("tmp");
    let written =
        std::fs::write(&temporary, body).and_then(|()| std::fs::rename(&temporary, &path));
    if let Err(err) = written {
        tracing::warn!(
            path = %path.display(),
            error = %err,
            "could not write the run witness; this data directory cannot start from its \
             control-plane view until a later run writes one"
        );
        let _ = std::fs::remove_file(&temporary);
        return Ok(false);
    }
    Ok(true)
}

/// Whether the witness in `dir` names `root`, `boot`, and the token on disk.
/// Anything missing or unreadable, or an unknown boot, is no evidence.
pub fn witnessed(root: &Path, dir: Option<&Path>, boot: Option<BootId>) -> bool {
    let (Some(dir), Some(boot)) = (dir, boot) else {
        return false;
    };
    let token = match crate::fs::read(root.join(TOKEN_FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(_) => return false,
    };
    let Ok(token) = std::str::from_utf8(&token) else {
        return false;
    };
    let (Ok(path), Ok(expected)) = (witness_path(root, dir), render(root, boot, token)) else {
        return false;
    };
    std::fs::read(path).is_ok_and(|found| found == expected.as_bytes())
}

/// Record that the mark log under `root`, with storage id `id`, has synced
/// through `sequence`. Kept beside the witness, in memory, and left alone by
/// [`witness`]: the next run on the same boot compares its root with it, so a
/// root put back from a copy taken during this run is caught. Without `dir`
/// nothing is recorded. A failure is logged, not returned: the record then
/// trails the root, and a root ahead of it passes.
pub fn record_sequence(root: &Path, dir: Option<&Path>, id: StorageId, sequence: u64) {
    let Some(dir) = dir else {
        return;
    };
    let written = sequence_path(root, dir).and_then(|path| {
        let body = format!("felix-marks\nid={}\nsequence={sequence}\n", id.to_hex());
        // Not `with_extension`, which would share the witness's temporary.
        let mut temporary = path.clone().into_os_string();
        temporary.push(".tmp");
        std::fs::write(&temporary, body)
            .and_then(|()| std::fs::rename(&temporary, &path))
            .map_err(StorageError::Io)
    });
    if let Err(err) = written {
        tracing::warn!(root = %root.display(), error = %err, "could not record the mark sequence in the run witness");
    }
}

/// The storage id and sequence [`record_sequence`] last recorded for
/// `root`, or `None` when there is none or it does not read.
pub fn recorded_sequence(root: &Path, dir: Option<&Path>) -> Option<(StorageId, u64)> {
    let body = std::fs::read_to_string(sequence_path(root, dir?).ok()?).ok()?;
    let mut lines = body.lines();
    if lines.next()? != "felix-marks" {
        return None;
    }
    let id = StorageId::from_hex(lines.next()?.strip_prefix("id=")?)?;
    let sequence = lines.next()?.strip_prefix("sequence=")?.parse().ok()?;
    Some((id, sequence))
}

fn sequence_path(root: &Path, dir: &Path) -> Result<PathBuf> {
    let mut path = witness_path(root, dir)?.into_os_string();
    path.push(".marks");
    Ok(PathBuf::from(path))
}

/// Highest index and batch offset witnessed for a shard on `root` during this
/// boot, kept beside the run witness so restoring an older backup cannot plan
/// a standalone restore epoch below what an earlier run on this boot already
/// reserved or planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoreBound {
    pub index: u64,
    pub offset: Option<u64>,
}

static RESTORE_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Monotonically merge `bound` for `shard` under `root` into the restore-bounds
/// file kept beside the run witness in `dir`. Left alone by [`witness`], so it
/// survives runs and restores within the same boot. Without `dir` nothing is
/// recorded; a failure is logged, not returned.
pub fn record_restore_bound(root: &Path, dir: Option<&Path>, shard: &str, bound: RestoreBound) {
    let Some(dir) = dir else {
        return;
    };
    let _guard = RESTORE_LOCK.lock();
    let written = (|| -> Result<()> {
        let abs = std::path::absolute(root).map_err(StorageError::Io)?;
        let path = restore_path(root, dir)?;
        let mut bounds = load_restore_bounds(&path, &abs);
        let key = hex_bytes(shard.as_bytes());
        let changed = match bounds.get_mut(&key) {
            Some(existing) => {
                let next = RestoreBound {
                    index: existing.index.max(bound.index),
                    offset: existing.offset.max(bound.offset),
                };
                if next == *existing {
                    false
                } else {
                    *existing = next;
                    true
                }
            }
            None => {
                bounds.insert(key, bound);
                true
            }
        };
        if !changed {
            return Ok(());
        }
        let mut body = format!("felix-restore-bounds\nroot={}\n", abs.display());
        for (shard_hex, entry) in bounds {
            match entry.offset {
                Some(offset) => {
                    body.push_str(&format!("{shard_hex} {} {offset}\n", entry.index));
                }
                None => body.push_str(&format!("{shard_hex} {} -\n", entry.index)),
            }
        }
        let mut temporary = path.clone().into_os_string();
        temporary.push(".tmp");
        std::fs::write(&temporary, body)
            .and_then(|()| std::fs::rename(&temporary, &path))
            .map_err(StorageError::Io)
    })();
    if let Err(err) = written {
        tracing::warn!(
            root = %root.display(),
            shard,
            error = %err,
            "could not record the restore bound in the run witness"
        );
    }
}

/// The highest [`RestoreBound`] recorded for `shard` under `root` in this boot,
/// or `None` when there is none, `dir` is absent, or the file cannot be read or
/// belongs to another root.
pub fn recorded_restore_bound(
    root: &Path,
    dir: Option<&Path>,
    shard: &str,
) -> Option<RestoreBound> {
    let dir = dir?;
    let abs = std::path::absolute(root).ok()?;
    let path = restore_path(root, dir).ok()?;
    let _guard = RESTORE_LOCK.lock();
    let bounds = load_restore_bounds(&path, &abs);
    bounds.get(&hex_bytes(shard.as_bytes())).copied()
}

fn load_restore_bounds(
    path: &Path,
    abs_root: &Path,
) -> std::collections::BTreeMap<String, RestoreBound> {
    let mut bounds = std::collections::BTreeMap::new();
    let Ok(body) = std::fs::read_to_string(path) else {
        return bounds;
    };
    let mut lines = body.lines();
    if lines.next() != Some("felix-restore-bounds") {
        return bounds;
    }
    let expected_root = format!("root={}", abs_root.display());
    if lines.next() != Some(expected_root.as_str()) {
        return bounds;
    }
    for line in lines {
        let mut parts = line.split_whitespace();
        let (Some(shard_hex), Some(index_str), Some(offset_str), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let Ok(index) = index_str.parse::<u64>() else {
            continue;
        };
        let offset = if offset_str == "-" {
            None
        } else {
            let Ok(value) = offset_str.parse::<u64>() else {
                continue;
            };
            Some(value)
        };
        bounds.insert(shard_hex.to_owned(), RestoreBound { index, offset });
    }
    bounds
}

fn restore_path(root: &Path, dir: &Path) -> Result<PathBuf> {
    let mut path = witness_path(root, dir)?.into_os_string();
    path.push(".restore");
    Ok(PathBuf::from(path))
}

fn hex_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The witness for `root` under `dir`, for this process's user.
fn witness_path(root: &Path, dir: &Path) -> Result<PathBuf> {
    witness_path_for(root, dir, user())
}

/// The name carries `uid` because `/dev/shm` is sticky: a witness another
/// user left under the same name could not be removed, and the start would
/// fail. The hash only spreads directories over files; the body names the
/// directory in full.
fn witness_path_for(root: &Path, dir: &Path, uid: u32) -> Result<PathBuf> {
    let root = std::path::absolute(root).map_err(StorageError::Io)?;
    let hash = crc32fast::hash(root.as_os_str().as_encoded_bytes());
    Ok(dir.join(format!("felix-run-{uid}-{hash:08x}")))
}

#[cfg(unix)]
fn user() -> u32 {
    // SAFETY: geteuid has no preconditions and cannot fail.
    unsafe { libc::geteuid() }
}

#[cfg(not(unix))]
fn user() -> u32 {
    0
}

fn render(root: &Path, boot: BootId, token: &str) -> Result<String> {
    let root = std::path::absolute(root).map_err(StorageError::Io)?;
    Ok(format!(
        "felix-run\nboot={}\ntoken={token}\nroot={}\n",
        hex(&boot.to_bytes()),
        root.display(),
    ))
}

fn hex(bytes: &[u8; 16]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests;
