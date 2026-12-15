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

/// **A copy kept up to date costs what the log added, not what it holds.**
/// Batch entries start a run at nearly every entry, and a stream shard's
/// log is rarely purged, so copying every run on every append made each
/// append slower than the last.
#[test]
fn a_copy_after_appends_takes_only_the_new_runs() {
    let mut runs = OffsetRuns::starting_at(Index::new(1), 1);
    let mut next = 1;
    // Entries of three records each: every one after the first is a run.
    for index in 1..=1_000 {
        runs.wrote(Index::new(index), next, next + 3);
        next += 3;
    }
    let mut copy = runs.clone();
    assert_eq!(copy.copy_from(&runs), 0, "nothing new");
    runs.wrote(Index::new(1_001), next, next + 3);
    assert_eq!(copy.copy_from(&runs), 1, "only the new run");
    assert_eq!(copy, runs);
    // A cut replaces runs, so the next copy takes them all.
    runs.cut_to(
        Index::new(500),
        runs.offset_at(Index::new(500)).expect("held"),
    );
    let held = copy.copy_from(&runs);
    assert!(held > 1, "a cut is copied whole, not appended to: {held}");
    assert_eq!(copy, runs);
}

/// **Whatever the log does, a copy kept up to date equals the log.** Mixed
/// appends of entries taking zero, one or several offsets, cuts, purges,
/// epoch jumps and resets below what is known.
#[test]
fn a_copy_kept_up_to_date_equals_the_log_through_every_change() {
    let mut log = OffsetRuns::starting_at(Index::new(10), 100);
    let mut copy = log.clone();
    let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut roll = |below: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % below
    };
    for _ in 0..5_000 {
        let (index, offset) = log.next();
        match roll(20) {
            // A cut back into the log.
            0 if index > log.known_from() => {
                let back =
                    Index::new(log.known_from().get() + roll(index.get() - log.known_from().get()));
                let at = log.offset_at(back).expect("held");
                log.cut_to(back, at);
            }
            // A purge from below.
            1 if index > log.known_from() => {
                let oldest = Index::new(
                    log.known_from().get() + roll(index.get() - log.known_from().get()) + 1,
                );
                log.forget_below(oldest);
            }
            // A re-form epoch's first entry, past the end.
            2 => log.jump(Index::new(index.get() + 1 + roll(5)), offset + roll(50)),
            // A start below everything known.
            3 if log.known_from().get() > 1 => {
                log = OffsetRuns::starting_at(Index::new(1), 1);
            }
            _ => {
                let taken = roll(5);
                log.wrote(index, offset, offset + taken);
            }
        }
        copy.copy_from(&log);
        assert_eq!(copy, log);
    }
}

/// **A log of batch entries keeps a bounded number of runs**, the newest:
/// each entry takes 64 offsets and starts a run, so without a bound the
/// runs grow by one an entry for as long as the log is not purged.
#[test]
fn batch_entries_keep_the_newest_runs() {
    let mut runs = OffsetRuns::starting_at(Index::new(0), 0);
    let mut copy = runs.clone();
    let entries = 10 * KEEP_RUNS as u64;
    // Entry 0 takes one offset, so every batch entry after it starts a run.
    runs.wrote(Index::new(0), 0, 1);
    for index in 1..entries {
        let base = 1 + (index - 1) * 64;
        runs.wrote(Index::new(index), base, base + 64);
        copy.copy_from(&runs);
        assert!(runs.runs.len() < 2 * KEEP_RUNS, "{} runs", runs.runs.len());
    }
    assert_eq!(copy, runs);
    let tail = entries - 1;
    assert_eq!(runs.offset_at(Index::new(tail)), Some(1 + (tail - 1) * 64));
    let oldest = runs.known_from().get();
    assert!(
        tail - oldest >= KEEP_RUNS as u64 - 1,
        "keeps {}",
        tail - oldest
    );
    assert_eq!(
        runs.offset_at(Index::new(oldest)),
        Some(1 + (oldest - 1) * 64)
    );
    assert_eq!(runs.offset_at(Index::new(oldest - 1)), None);
}
