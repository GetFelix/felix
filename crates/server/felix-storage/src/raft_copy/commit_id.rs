//! A copy's saved commit, read and written without opening its log, in the
//! store its directory holds. A frame log keeps it in `raft-committed`, a
//! record log in its replica state; reading the wrong one would see 0, and
//! every guard that refuses to cut committed entries would pass.

use std::io;
use std::path::Path;

use crate::log::Offset;
use crate::raft_log::held::is_frame_log;

/// The commit offset (one past the committed index) and its generation
/// `dir` saved. Zeros for a directory that saved none.
pub(crate) fn load(dir: &Path) -> io::Result<(Offset, u64)> {
    if is_frame_log(dir)? {
        crate::raft_log::frame_store::saved_committed(dir)
    } else {
        crate::disk_log::saved_commit(dir)
    }
    .map_err(io::Error::other)
}

/// Save `offset` and its generation as `dir`'s commit, read back by
/// [`load`]. It may lower the commit, as a re-form start does.
pub(crate) fn store(dir: &Path, offset: Offset, generation: u64) -> io::Result<()> {
    if is_frame_log(dir)? {
        crate::raft_log::frame_store::store_committed(dir, offset, generation)
    } else {
        crate::disk_log::store_saved_commit(dir, offset, generation)
    }
    .map_err(io::Error::other)
}
