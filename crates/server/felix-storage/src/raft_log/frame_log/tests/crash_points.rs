//! Power cuts around each write of a frame log, on the simulator's
//! filesystem: after appends that roll segments, after a truncation and
//! after a restart. What reopens must hold everything a sync covered, be a
//! prefix of what was written with every offset still derived, keep no
//! entry a truncation removed, and take the next append.
//!
//! Built only with the `sim` feature.

use crate::log::Index;
use std::path::PathBuf;

use super::*;
use crate::sim_fs;

const SEEDS: u64 = 16;

struct Sim(PathBuf);

impl Sim {
    fn new(name: &str, seed: u64) -> Self {
        let root = std::env::temp_dir().join(format!(
            "felix-simfs-frames-{}-{name}-{seed}",
            std::process::id()
        ));
        sim_fs::register_root(&root);
        crate::io::create_dir_all_durable(&root.join("log")).expect("dir");
        Self(root)
    }

    fn dir(&self) -> PathBuf {
        self.0.join("log")
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        sim_fs::unregister_root(&self.0);
    }
}

/// Reopen after the cut. The log must hold at least `kept` entries, no more
/// than `written`, each the one written at its index with the offset the log
/// derives, and take an append. Returns how many came back.
fn recover(sim: &Sim, purged: Option<u64>, kept: u64, written: u64, at: &str) -> u64 {
    let mut log = open(&sim.dir(), purged).unwrap_or_else(|err| panic!("{at}: {err}"));
    let first = log.first_index();
    let held = log.next_index().get() - 1;
    assert!(
        held >= Index::new(kept).get(),
        "{at}: {held} of {kept} kept"
    );
    assert!(
        held <= Index::new(written).get(),
        "{at}: {held} past the {written} written"
    );
    assert_eq!(
        entries(&log, first.get(), held + 1),
        history(first.get(), held),
        "{at}"
    );
    assert!(
        bases(&log, first.get())
            .iter()
            .all(|(index, base)| index == base),
        "{at}: an offset that was not derived"
    );
    append(&mut log, &[normal(1_000, held + 1, "after the cut")]).expect("append");
    log.sync().expect("sync");
    held
}

#[test]
fn a_cut_after_appends_keeps_every_synced_entry_and_rolled_segment() {
    for seed in 0..SEEDS {
        let sim = Sim::new("appends", seed);
        let mut log = open(&sim.dir(), None).expect("open");
        // Synced every few entries; the log rolls in between.
        for chunk in 0..6 {
            append(&mut log, &history(chunk * 5 + 1, chunk * 5 + 5)).expect("append");
            if chunk % 2 == 1 {
                log.sync().expect("sync");
            }
        }
        assert_eq!(log.synced(), Some(Index::new(30)));
        append(&mut log, &history(31, 40)).expect("unsynced");
        drop(log);
        sim_fs::crash(&sim.0, seed).expect("crash");

        recover(&sim, None, 30, 40, &format!("seed {seed}"));
    }
}

#[test]
fn a_cut_after_a_truncation_brings_none_of_it_back() {
    for seed in 0..SEEDS {
        let sim = Sim::new("truncate", seed);
        let mut log = open(&sim.dir(), None).expect("open");
        append(&mut log, &history(1, 30)).expect("append");
        log.sync().expect("sync");
        assert!(segment_files(&sim.dir()).len() > 3);
        log.truncate_after(Some(Index::new(7))).expect("truncate");
        drop(log);
        sim_fs::crash(&sim.0, seed).expect("crash");

        let held = recover(&sim, None, 7, 7, &format!("seed {seed}"));
        assert_eq!(held, 7, "seed {seed}");
    }
}

#[test]
fn a_cut_after_a_restart_starts_at_the_snapshot() {
    for seed in 0..SEEDS {
        let sim = Sim::new("restart", seed);
        let mut log = open(&sim.dir(), None).expect("open");
        append(&mut log, &history(1, 30)).expect("append");
        log.sync().expect("sync");
        // The caller's purged id is on disk before the purge.
        log.purge_through(Index::new(50)).expect("purge");
        let start = LogStart {
            index: Index::new(51),
            offset: 51,
        };
        log.restart_at(start, false).expect("restart");
        drop(log);
        sim_fs::crash(&sim.0, seed).expect("crash");

        let log = open(&sim.dir(), Some(50)).expect("reopen");
        assert_eq!(
            (log.next_index(), log.next_offset()),
            (Index::new(51), 51),
            "seed {seed}"
        );
        assert_eq!(segment_files(&sim.dir()), vec![51], "seed {seed}");
    }
}

#[test]
fn a_cut_between_a_purge_past_the_end_and_its_restart_restarts_on_open() {
    for seed in 0..SEEDS {
        let sim = Sim::new("purge-restart", seed);
        let mut log = open(&sim.dir(), None).expect("open");
        append(&mut log, &history(1, 30)).expect("append");
        log.sync().expect("sync");
        log.purge_through(Index::new(50)).expect("purge");
        drop(log);
        sim_fs::crash(&sim.0, seed).expect("crash");

        let start = LogStart {
            index: Index::new(51),
            offset: 51,
        };
        let mut log = open_at(&sim.dir(), Some(50), start).expect("reopen");
        assert_eq!(
            (log.next_index(), log.next_offset()),
            (Index::new(51), 51),
            "seed {seed}"
        );
        append(&mut log, &history(51, 52)).expect("the next entry");
    }
}

#[test]
fn a_cut_while_a_segment_is_created_leaves_the_log_before_it() {
    for seed in 0..SEEDS {
        let sim = Sim::new("create", seed);
        let mut log = open(&sim.dir(), None).expect("open");
        append(&mut log, &history(1, 20)).expect("append");
        log.sync().expect("sync");
        let next = log.next_index();
        drop(log);
        // A roll's creation up to its header write, before the sync.
        let file = crate::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(segment_path(&sim.dir(), next))
            .expect("create");
        crate::io::write_at(&file, &segment_header(next.get(), next.get()), 0).expect("header");
        drop(file);
        sim_fs::crash(&sim.0, seed).expect("crash");

        recover(&sim, None, 20, 20, &format!("seed {seed}"));
    }
}

#[test]
fn a_newest_segment_of_garbage_the_size_of_a_header_is_dropped() {
    for seed in 0..SEEDS {
        let sim = Sim::new("garbage", seed);
        let mut log = open(&sim.dir(), None).expect("open");
        append(&mut log, &history(1, 20)).expect("append");
        log.sync().expect("sync");
        let next = log.next_index();
        drop(log);
        // A header-sized file that is not a header, on disk for certain.
        let file = crate::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(segment_path(&sim.dir(), next))
            .expect("create");
        crate::io::write_at(&file, &[0xA5; FRAME_SEGMENT_HEADER_LEN as usize], 0).expect("write");
        crate::io::sync_data(&file).expect("sync");
        crate::io::sync_dir(&sim.dir()).expect("sync dir");
        drop(file);
        sim_fs::crash(&sim.0, seed).expect("crash");

        recover(&sim, None, 20, 20, &format!("seed {seed}"));
    }
}

const PAGE: usize = 4096;

/// Whether the cut changed a byte at or past `from` and kept a later page
/// whole and not blank: a writeback that reached the disk out of order.
fn lost_a_page_and_kept_a_later_one(before: &[u8], after: &[u8], from: usize) -> bool {
    let len = before.len().min(after.len());
    let Some(bad) = (from..len).find(|&at| before[at] != after[at]) else {
        return false;
    };
    (bad / PAGE + 1..)
        .map(|page| page * PAGE)
        .take_while(|start| start + PAGE <= len)
        .any(|start| {
            let kept = &after[start..start + PAGE];
            kept == &before[start..start + PAGE] && kept.iter().any(|byte| *byte != 0)
        })
}

/// What the cut left of the newest segment's unsynced pages must read as a
/// torn tail, however the pages landed: a page lost before one that was
/// kept is an unfinished write, not rot. `setup` leaves the log with
/// `kept` entries synced and returns it; then entries up to `written` go
/// in unsynced.
fn cut_unsynced_pages(
    name: &str,
    segment_bytes: u64,
    kept: u64,
    written: u64,
    setup: impl Fn(&Sim) -> FrameLog,
) {
    let mut reordered = 0;
    for seed in 0..64 {
        let at = format!("{name}, seed {seed}");
        let sim = Sim::new(name, seed);
        let mut log = setup(&sim);
        let mark_from = log.active.header().first_index;
        let synced = log.active.size_bytes();
        append(&mut log, &wide(kept + 1, written, 2)).expect("unsynced");
        // The segment the mark names, from where its sync ended. A roll
        // syncs nothing, so after one it is unsynced past that too, and the
        // segment after it, still provisional, had only its header synced.
        // Either can be the newest after the cut.
        let mut segments = vec![(segment_path(&sim.dir(), mark_from), synced)];
        if log.active.header().first_index != mark_from {
            segments.push((log.active.path().to_path_buf(), FRAME_SEGMENT_HEADER_LEN));
        }
        drop(log);
        let before: Vec<_> = segments
            .iter()
            .map(|(path, _)| crate::fs::read(path).expect("read"))
            .collect();
        sim_fs::crash(&sim.0, seed).expect("crash");
        for ((path, from), before) in segments.iter().zip(&before) {
            let after = crate::fs::read(path).unwrap_or_default();
            if lost_a_page_and_kept_a_later_one(before, &after, *from as usize) {
                reordered += 1;
                break;
            }
        }

        let mut log =
            open_wide(&sim.dir(), segment_bytes).unwrap_or_else(|err| panic!("{at}: {err}"));
        let held = log.next_index().get() - 1;
        assert!(
            held >= Index::new(kept).get(),
            "{at}: {held} of {kept} kept"
        );
        assert!(
            held <= Index::new(written).get(),
            "{at}: {held} past the {written} written"
        );
        let mut expected = wide(1, kept.min(held), 1);
        if held > Index::new(kept).get() {
            expected.extend(wide(kept + 1, held, 2));
        }
        assert_eq!(entries(&log, 1, held + 1), expected, "{at}");
        append(&mut log, &wide(held + 1, held + 1, 3)).expect("append");
        log.sync().expect("sync");
    }
    assert!(
        reordered > 0,
        "{name}: no seed lost a page and kept a later one"
    );
}

#[test]
fn a_cut_that_loses_a_page_before_a_kept_one_is_a_torn_tail() {
    cut_unsynced_pages("reordered", 1 << 20, 20, 120, |sim| {
        let mut log = open_wide(&sim.dir(), 1 << 20).expect("open");
        append(&mut log, &wide(1, 20, 1)).expect("append");
        log.sync().expect("sync");
        log
    });
}

#[test]
fn a_cut_that_reorders_a_just_rolled_segment_is_a_torn_tail() {
    // The first segment fills and rolls during the unsynced append, so the
    // new segment, still provisional, has had nothing synced but its header.
    cut_unsynced_pages("rolled", 16 * 1024, 20, 90, |sim| {
        let mut log = open_wide(&sim.dir(), 16 * 1024).expect("open");
        append(&mut log, &wide(1, 20, 1)).expect("append");
        log.sync().expect("sync");
        log
    });
}

#[test]
fn a_cut_after_a_truncation_reads_the_pages_past_the_cut_as_a_torn_tail() {
    // Synced well past the cut, and reopened so the mark says so on disk.
    // The truncation must move it back before anything goes past the cut.
    cut_unsynced_pages("cut-then-reordered", 1 << 20, 20, 120, |sim| {
        let mut log = open_wide(&sim.dir(), 1 << 20).expect("open");
        append(&mut log, &wide(1, 20, 1)).expect("append");
        append(&mut log, &wide(21, 150, 9)).expect("append");
        log.sync().expect("sync");
        drop(log);
        let mut log = open_wide(&sim.dir(), 1 << 20).expect("reopen");
        log.truncate_after(Some(Index::new(20))).expect("truncate");
        log
    });
}

/// **A truncation below a provisional segment syncs its removal.** The
/// flush synced the retired segment N and the provisional N+1, then lost
/// the race to a truncation below N+1. A new term fills N up to where N+1
/// began, and the power goes with unsynced directory changes lost. The old
/// N+1 must not come back: it would follow N exactly, and the open would
/// keep it, putting truncated entries behind newer ones.
#[test]
fn a_truncated_provisional_segment_stays_gone() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
        let sim = Sim::new("truncated-provisional", seed);
        let mut log = open(&sim.dir(), None).expect("open");
        append(&mut log, &history(1, 3)).expect("append");
        log.sync().expect("sync");
        // A spare, as a frame store builds one: its directory entry synced.
        let (path, reserve) = log.spare_wanted().expect("a spare wanted");
        let spare = BlankSegment::create(&path, reserve, true).expect("spare");
        assert!(log.install_spare(Some(spare)).is_none());
        let first = roll_pending(&mut log, &history(4, 40));
        assert_eq!(log.roll_creates(), 0, "{at}");
        // Steps 1 and 2 of the flush.
        let point = log.sync_point().expect("point");
        point.sync_sealed().expect("sync N");
        point.sync().expect("sync N+1");
        log.truncate_after(Some(Index::new(first - 2)))
            .expect("truncate");
        assert_eq!(log.sealing(), None, "{at}");
        assert!(provisional_files(&sim.dir()).is_empty(), "{at}");
        let newer = normal(100, first - 1, "newer term");
        append(&mut log, std::slice::from_ref(&newer)).expect("refill");
        assert_eq!(log.next_index(), Index::new(first), "{at}");
        log.sync().expect("sync");
        drop(log);
        sim_fs::crash(&sim.0, seed).expect("crash");

        let log = open(&sim.dir(), None).unwrap_or_else(|err| panic!("{at}: {err}"));
        assert_eq!(
            log.next_index(),
            Index::new(first),
            "{at}: an old entry came back"
        );
        assert_eq!(entries(&log, first - 1, first), vec![newer], "{at}");
    }
}

/// **A roll with no spare names its segment provisionally too.** The power
/// goes before any sync: the retired segment may be torn, so the new one
/// must not have a live name.
#[test]
fn a_cut_after_a_roll_without_a_spare_opens() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
        let sim = Sim::new("fallback", seed);
        let mut log = open(&sim.dir(), None).expect("open");
        append(&mut log, &history(1, 1)).expect("append");
        log.sync().expect("sync");
        // The retired segment ends with entries no sync covered.
        let first = roll_pending(&mut log, &history(2, 40));
        assert!(first > 2, "{at}");
        assert_eq!(log.roll_creates(), 1, "{at}");
        drop(log);
        sim_fs::crash(&sim.0, seed).expect("crash");

        recover(&sim, None, 1, first, &at);
        assert!(provisional_files(&sim.dir()).is_empty(), "{at}");
    }
}

/// A cleanly synced `FrameLog` whose durable mark already matches its active
/// segment reopens without issuing any file or directory sync (#3443).
#[test]
fn clean_reopen_issues_no_fsyncs() {
    let sim = Sim::new("clean-reopen", 0);
    {
        let mut log = open(&sim.dir(), None).expect("open");
        append(&mut log, &history(1, 5)).expect("append");
        log.sync().expect("sync");
    }

    sim_fs::fail_flush(&sim.0, 0).expect("arm");
    let log = open(&sim.dir(), None).expect("reopen");
    assert!(
        !sim_fs::flush_failed(&sim.0).expect("disarm"),
        "clean FrameLog reopen issued a file or directory sync"
    );
    assert_eq!(entries(&log, 1, 6), history(1, 5));
}
