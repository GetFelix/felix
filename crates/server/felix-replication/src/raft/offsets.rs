//! Where this crate turns a Raft index into a record offset and back.
//!
//! An entry has an index and a record offset, and they are equal while every
//! entry holds one record. An applied entry's offsets come from
//! `commit::Commits`, which counts them with [`taken`]. Code that has the
//! log asks it (`RaftStore::next_offset_after`). What else goes through
//! here has only an index: a memory group, whose offsets are its indexes,
//! and a conditional batch's refusal, which names the entry the leader's
//! log ended at.

use felix_storage::log::Offset;

use super::commit::Holds;

/// How many offsets an applied entry holding `holds` takes, `switched`
/// when it is the offset-rule marker or comes after it. Below the marker
/// every entry takes one; from it on an entry takes one per record it
/// holds. The rule is a function of the log prefix, so every
/// member counts the same offsets. See `docs/per-shard-raft.md`, "The
/// offset rule".
pub(crate) fn taken(holds: Holds, switched: bool) -> u64 {
    match holds {
        _ if !switched => 1,
        Holds::Record | Holds::Piece { .. } => 1,
        Holds::Nothing | Holds::Marker => 0,
    }
}

/// The base offset of the entry at `index`.
pub(crate) fn at(index: u64) -> Offset {
    index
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn past_the_marker_only_records_take_offsets() {
        let piece = Holds::Piece {
            position: 0,
            len: 2,
        };
        for holds in [Holds::Record, piece, Holds::Nothing, Holds::Marker] {
            assert_eq!(taken(holds, false), 1, "{holds:?} below the marker");
        }
        assert_eq!(taken(Holds::Record, true), 1);
        assert_eq!(taken(piece, true), 1);
        assert_eq!(taken(Holds::Nothing, true), 0);
        assert_eq!(taken(Holds::Marker, true), 0);
    }

    #[test]
    fn an_entry_takes_one_offset() {
        assert_eq!(after(0), 1);
        assert_eq!(after(41), 42);
        assert_eq!(entry_below(after(41)), Some(41));
        assert_eq!(entry_below(0), None);
    }
}
