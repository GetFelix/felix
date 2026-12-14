//! How the offset rule reads a replicated entry.
//!
//! Every mapping between an entry's index and its offsets lives in
//! `felix_storage::log::position`; this only says how many records an
//! applied entry holds, which takes the shard's own entry kinds. An applied
//! entry's offsets come from `commit::Commits`, which counts them with
//! [`taken`].

use felix_storage::log::position::offsets_taken;

use super::commit::Holds;

/// How many offsets an applied entry holding `holds` takes, `switched`
/// when it is the offset-rule marker or comes after it. The rule is a
/// function of the log prefix, so every member counts the same offsets. See
/// `docs/per-shard-raft.md`, "The offset rule".
pub(crate) fn taken(holds: Holds, switched: bool) -> u64 {
    let records = match holds {
        Holds::Record | Holds::Piece { .. } => 1,
        Holds::Records(count) => count,
        Holds::Nothing | Holds::Marker => 0,
    };
    offsets_taken(records, switched)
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
        // A batch entry takes one offset per record on either side.
        assert_eq!(taken(Holds::Records(3), false), 3);
        assert_eq!(taken(Holds::Records(3), true), 3);
        assert_eq!(taken(Holds::Marker, true), 0);
    }
}
