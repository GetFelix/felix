use super::*;

#[test]
fn the_offset_rule_by_records_and_marker() {
    // (records, switched, offsets taken)
    let table = [
        (0, false, 1),
        (1, false, 1),
        (5, false, 5),
        (0, true, 0),
        (1, true, 1),
        (5, true, 5),
        (u32::MAX, true, u64::from(u32::MAX)),
    ];
    for (records, switched, taken) in table {
        assert_eq!(
            offsets_taken(records, switched),
            taken,
            "{records} records, switched {switched}"
        );
        assert_eq!(
            offset_after(10, records, switched),
            Some(10 + taken),
            "{records} records, switched {switched}"
        );
    }
}

#[test]
fn an_offset_past_the_largest_is_none() {
    assert_eq!(offset_after(u64::MAX, 1, false), None);
    assert_eq!(offset_after(u64::MAX, 0, false), None);
    // Past the marker an entry with no record takes nothing, so it fits.
    assert_eq!(offset_after(u64::MAX, 0, true), Some(u64::MAX));
}

/// Base offsets of a run of entries from offset `base`, each holding the
/// records `held` names, the rule switching at index `marker`.
fn bases(base: Offset, held: &[u32], marker: Option<usize>) -> Vec<Offset> {
    let mut out = Vec::with_capacity(held.len());
    let mut at = base;
    for (n, records) in held.iter().enumerate() {
        out.push(at);
        let switched = marker.is_some_and(|marker| n >= marker);
        at = offset_after(at, *records, switched).expect("in range");
    }
    out
}

#[test]
fn offsets_fall_behind_indexes_only_past_the_marker() {
    // (records per entry, marker at, base offsets)
    let table: [(&[u32], Option<usize>, &[Offset]); 5] = [
        (&[1, 1, 1, 1], None, &[0, 1, 2, 3]),
        // Below the marker a blank still takes an offset.
        (&[1, 0, 0, 1], None, &[0, 1, 2, 3]),
        // The marker takes none, and neither do blanks after it.
        (&[1, 0, 0, 1, 1], Some(1), &[0, 1, 1, 1, 2]),
        // A batch entry takes one per record either side of the marker.
        (&[3, 1, 2], None, &[0, 3, 4]),
        (&[3, 0, 2, 0, 1], Some(1), &[0, 3, 3, 5, 5]),
    ];
    for (held, marker, want) in table {
        assert_eq!(bases(0, held, marker), want, "{held:?}, marker {marker:?}");
    }
}

#[test]
fn one_entry_per_offset_maps_both_ways() {
    for raw in [0, 1, 41, u64::MAX - 1] {
        let index = Index::new(raw);
        assert_eq!(one_per_entry::offset_at(index), raw);
        assert_eq!(one_per_entry::entry_at(raw), index);
        assert_eq!(one_per_entry::offset_after(index), raw + 1);
        assert_eq!(
            one_per_entry::entry_below(one_per_entry::offset_after(index)),
            Some(index)
        );
        // It is the rule's first form: an entry below the marker holding
        // one record.
        assert_eq!(
            offset_after(one_per_entry::offset_at(index), 1, false),
            Some(one_per_entry::offset_after(index))
        );
    }
    assert_eq!(one_per_entry::entry_below(0), None);
    assert_eq!(
        one_per_entry::offset_after(Index::MAX),
        u64::MAX,
        "saturates"
    );
}

#[test]
fn index_steps() {
    let index = Index::new(7);
    assert_eq!(index.next(), Index::new(8));
    assert_eq!(index.prev(), Some(Index::new(6)));
    assert_eq!(Index::ZERO.prev(), None);
    assert_eq!(index.forward(3), Index::new(10));
    assert_eq!(index.saturating_back(9), Index::ZERO);
    assert_eq!(Index::MAX.checked_next(), None);
    assert_eq!(Index::MAX.saturating_next(), Index::MAX);
    assert_eq!(Index::new(10).entries_since(index), 3);
    assert_eq!(index.entries_since(Index::new(10)), 0);
    assert_eq!(format!("{:03}", Index::new(5)), "005");
}

#[cfg(feature = "raft")]
mod runs {
    use super::*;

    /// Write entries from `first` at `base`, each holding the records
    /// `held` names, the rule switching at `marker`, into `runs`.
    fn write(
        runs: &mut OffsetRuns,
        first: Index,
        base: Offset,
        held: &[u32],
        marker: Option<usize>,
    ) {
        let mut at = base;
        for (n, records) in held.iter().enumerate() {
            let switched = marker.is_some_and(|marker| n >= marker);
            let next = offset_after(at, *records, switched).expect("in range");
            runs.wrote(first.forward(n as u64), at, next);
            at = next;
        }
    }

    #[test]
    fn runs_answer_what_the_rule_derives() {
        // (records per entry, marker at)
        let table: [(&[u32], Option<usize>); 6] = [
            (&[1; 8], None),
            (&[1, 0, 0, 1, 1, 0, 1], None),
            (&[1, 0, 0, 1, 1, 0, 1], Some(2)),
            (&[4, 1, 0, 3, 0, 0, 2], Some(1)),
            (&[0, 0, 0, 0], Some(0)),
            (&[2, 2, 2], Some(0)),
        ];
        for (held, marker) in table {
            let first = Index::new(100);
            let mut runs = OffsetRuns::starting_at(first, 40);
            write(&mut runs, first, 40, held, marker);
            let want = bases(40, held, marker);
            for (n, base) in want.iter().enumerate() {
                assert_eq!(
                    runs.offset_at(first.forward(n as u64)),
                    Some(*base),
                    "{held:?}, marker {marker:?}, entry {n}"
                );
            }
            let end = first.forward(held.len() as u64);
            let tail = offset_after(
                *want.last().expect("an entry"),
                *held.last().expect("an entry"),
                marker.is_some_and(|marker| held.len() > marker),
            );
            assert_eq!(runs.next(), (end, tail.expect("in range")));
            assert_eq!(runs.offset_at(end), tail, "the next entry");
            assert_eq!(runs.offset_at(end.next()), None, "past the end");
            assert_eq!(runs.offset_at(Index::new(99)), None, "below what is known");
        }
    }

    #[test]
    fn a_gap_jumps_both_numbers() {
        // A base of entries 0..5 at offsets 0..5, then a re-form epoch whose
        // first entry is at index 9 and offset 20.
        let mut runs = OffsetRuns::starting_at(Index::ZERO, 0);
        write(&mut runs, Index::ZERO, 0, &[1; 5], None);
        runs.jump(Index::new(9), 20);
        write(&mut runs, Index::new(9), 20, &[1, 0, 1], Some(1));
        // (index, base offset)
        let table = [
            (0, Some(0)),
            (4, Some(4)),
            (9, Some(20)),
            (10, Some(21)),
            (11, Some(21)),
        ];
        for (index, want) in table {
            assert_eq!(runs.offset_at(Index::new(index)), want, "entry {index}");
        }
        assert_eq!(runs.next(), (Index::new(12), 22));
    }

    #[test]
    fn cuts_and_purges_keep_the_rest() {
        let mut runs = OffsetRuns::starting_at(Index::ZERO, 0);
        write(&mut runs, Index::ZERO, 0, &[1, 0, 2, 0, 1, 1], Some(1));
        let before = bases(0, &[1, 0, 2, 0, 1, 1], Some(1));
        // Cut entries 4 and on: the entry at 4 is next, at its old base.
        runs.cut_to(Index::new(4), before[4]);
        assert_eq!(runs.next(), (Index::new(4), before[4]));
        for (n, base) in before.iter().enumerate().take(4) {
            assert_eq!(
                runs.offset_at(Index::new(n as u64)),
                Some(*base),
                "entry {n}"
            );
        }
        // Forget below 2: what is left still answers.
        runs.forget_below(Index::new(2));
        assert_eq!(runs.known_from(), Index::new(2));
        assert_eq!(runs.offset_at(Index::new(1)), None);
        assert_eq!(runs.offset_at(Index::new(2)), Some(before[2]));
        assert_eq!(runs.offset_at(Index::new(3)), Some(before[3]));
    }
}
