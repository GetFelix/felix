//! A memory group that runs a stream shard keeps the shard's consumer-group
//! table ([`ShardGroups`]). A group write is applied to the table in the step
//! that admits it, at the next index, with the group's generation as its
//! term. Nothing reads a group entry back, so it is not kept in the group's
//! log: the table is the whole record, and it lives and dies with the group.

use felix_broker::GroupEntry;

use super::{MemoryGroup, MemoryRefusal, not_appended};
use crate::engine::CommitError;
use crate::raft::machine::Groups;

impl MemoryGroup {
    /// Apply `entries` to the shard's group table, in order at consecutive
    /// indexes, routed at `generation` (zero takes any). Admitted and
    /// answered under the lease, as every memory group write is. Returns the
    /// generation they were applied at and the last one's index.
    ///
    /// An answer refused after the apply leaves the entries in the table, so
    /// the outcome is unknown ([`CommitError::LeadershipLost`]).
    pub(crate) fn groups_write(
        &self,
        generation: u64,
        entries: &[GroupEntry],
    ) -> Result<(u64, u64), CommitError> {
        let groups = self
            .groups
            .as_ref()
            .ok_or_else(|| not_appended("the memory group does not run a stream shard"))?;
        if entries.is_empty() {
            return Err(not_appended("it held no group entry"));
        }
        self.admit(generation)?;
        let term = match generation {
            0 => self.generation(),
            routed => routed,
        };
        let last = {
            let mut groups = groups.write();
            for entry in entries {
                // The table's last index is the group's: only this path
                // applies to it, under this lock.
                let index = groups.table().applied() + 1;
                groups.apply(term, index, entry);
            }
            groups.table().applied()
        };
        self.answer()?;
        Ok((term, last))
    }

    /// The generation a group operation is served at and the shard's group
    /// table, only while the group would take a new reader.
    pub(crate) fn groups_read(&self) -> Result<(u64, Groups), MemoryRefusal> {
        let groups = self.groups.as_ref().ok_or(MemoryRefusal::NoGroup)?;
        let generation = self.serves_reads()?;
        Ok((generation, Groups::clone(groups)))
    }
}

#[cfg(test)]
mod tests;
