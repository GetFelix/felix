//! A copy's saved commit, read and written without opening its log. It is the
//! frame store's `raft-committed`, so an emptied directory gets that file and
//! never a record log's replica state.

use std::io;
use std::path::Path;

use crate::log::Offset;

/// The commit offset (one past the committed index) and its generation
/// `dir` saved. Zeros for a directory that saved none.
pub(crate) fn load(dir: &Path) -> io::Result<(Offset, u64)> {
    crate::raft_log::frame_store::saved_committed(dir).map_err(io::Error::other)
}

/// Save `offset` and its generation as `dir`'s commit, read back by
/// [`load`]. It may lower the commit, as a re-form start does.
pub(crate) fn store(dir: &Path, offset: Offset, generation: u64) -> io::Result<()> {
    crate::raft_log::frame_store::store_committed(dir, offset, generation).map_err(io::Error::other)
}
