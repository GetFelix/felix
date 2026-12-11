use super::*;
use crate::log::Index;

#[test]
fn an_entry_that_takes_no_offset_starts_a_run() {
    // Entries 10 to 14 from offset 4; entry 11 takes none.
    let mut runs = OffsetRuns::starting_at(Index::new(10), 4);
    runs.wrote(Index::new(10), 4, 5);
    runs.wrote(Index::new(11), 5, 5);
    runs.wrote(Index::new(12), 5, 6);
    runs.wrote(Index::new(13), 6, 7);
    runs.wrote(Index::new(14), 7, 8);
    let at: Vec<_> = (9..=16)
        .map(|index| runs.offset_at(Index::new(index)))
        .collect();
    assert_eq!(
        at,
        [
            None,
            Some(4),
            Some(5),
            Some(5),
            Some(6),
            Some(7),
            Some(8),
            None
        ]
    );

    runs.cut_to(Index::new(12), 5);
    assert_eq!(runs.offset_at(Index::new(12)), Some(5));
    assert_eq!(runs.offset_at(Index::new(11)), Some(5));
    runs.wrote(Index::new(12), 5, 6);
    assert_eq!(runs.offset_at(Index::new(13)), Some(6));

    runs.forget_below(Index::new(12));
    assert_eq!(runs.offset_at(Index::new(11)), None);
    assert_eq!(runs.offset_at(Index::new(12)), Some(5));
}

#[test]
fn entries_read_below_the_runs_join_them() {
    let mut runs = OffsetRuns::starting_at(Index::new(13), 6);
    runs.wrote(Index::new(13), 6, 7);
    runs.extend_down([(10, 4), (11, 5), (12, 5)].map(|(index, base)| (Index::new(index), base)));
    let at: Vec<_> = (10..=14)
        .map(|index| runs.offset_at(Index::new(index)))
        .collect();
    assert_eq!(at, [Some(4), Some(5), Some(5), Some(6), Some(7)]);
}

#[test]
fn an_epoch_jump_is_a_run() {
    let mut runs = OffsetRuns::starting_at(Index::new(1), 1);
    runs.wrote(Index::new(1), 1, 2);
    runs.wrote(Index::new(2), 2, 3);
    runs.jump(Index::new(20), 12);
    runs.wrote(Index::new(20), 12, 13);
    assert_eq!(runs.offset_at(Index::new(2)), Some(2));
    assert_eq!(runs.offset_at(Index::new(20)), Some(12));
    assert_eq!(runs.offset_at(Index::new(21)), Some(13));
}
