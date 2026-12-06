//! Where this crate turns a Raft index into a record offset and back.
//!
//! An entry has an index and a record offset, and they are equal while every
//! entry holds one record. Code that has the log asks it
//! (`RaftStore::next_offset_after`); code that has only an index goes
//! through here, so every site that assumes the two are equal is one call
//! to find.

use felix_storage::log::Offset;

use super::commit::Holds;

/// How many offsets an applied entry holding `holds` takes. One for every
/// entry while a count-0 entry still advances the offset by one; the step
/// that lets an offset differ from its index makes an entry that holds no
/// record take none. Every member applies the same entries, so every member
/// counts the same offsets.
pub(crate) fn taken(_holds: Holds) -> u64 {
    1
}

/// The offset after the entry at `index`: its next entry's base offset, and
/// one past a read that must include it.
pub fn after(index: u64) -> Offset {
    index + 1
}

/// The index of the entry whose last record sits just below `end`, or
/// `None` for an `end` of 0, which has no entry below it.
pub fn entry_below(end: Offset) -> Option<u64> {
    end.checked_sub(1)
}

/// The base offset of the entry at `index` in a log that starts with no
/// snapshot below it: a group's first entries, where the first offset is the
/// first index.
pub(crate) fn genesis_offset(index: u64) -> Offset {
    index
}

/// The index an entry must have to land at `offset`.
pub(crate) fn index_at(offset: Offset) -> u64 {
    offset
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_entry_takes_one_offset() {
        assert_eq!(after(0), 1);
        assert_eq!(after(41), 42);
        assert_eq!(entry_below(after(41)), Some(41));
        assert_eq!(entry_below(0), None);
        assert_eq!(index_at(7), 7);
    }
}
