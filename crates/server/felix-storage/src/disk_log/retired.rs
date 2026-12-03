//! Files the retired hybrid engine kept in a shard directory: the replica set
//! (`replica-set`) and the switch seal promise (`switch-seal`), with their
//! temporaries. Nothing reads them any more. An open removes them without
//! reading them, so a directory that still has one opens whatever it holds.

use std::path::Path;

use crate::{Result, StorageError};

/// Whether `name` is a retired file or one of its temporaries.
fn retired(name: &str) -> bool {
    matches!(name, "replica-set" | "switch-seal" | "switch-seal.tmp")
        || name.starts_with("replica-set.tmp")
}

/// Remove every retired file in `dir`, synced with the directory when one
/// was there.
pub(super) fn remove(dir: &Path) -> Result<()> {
    let mut removed = false;
    for entry in crate::fs::read_dir(dir).map_err(StorageError::Io)? {
        let entry = entry.map_err(StorageError::Io)?;
        if !entry.file_name().to_str().is_some_and(retired) {
            continue;
        }
        match crate::fs::remove_file(entry.path()) {
            Ok(()) => removed = true,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(StorageError::Io(err)),
        }
    }
    if removed {
        crate::io::sync_dir(dir).map_err(StorageError::Io)?;
    }
    Ok(())
}
