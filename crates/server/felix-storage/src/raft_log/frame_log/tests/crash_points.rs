//! Power cuts around each write of a frame log, on the simulator's
//! filesystem: after appends that roll segments, after a truncation and
//! after a restart. What reopens must hold everything a sync covered, be a
//! prefix of what was written with every offset still derived, keep no
//! entry a truncation removed, and take the next append.
//!
//! Built only with the `sim` feature.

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
    let held = log.next_index() - 1;
    assert!(held >= kept, "{at}: {held} of {kept} kept");
    assert!(held <= written, "{at}: {held} past the {written} written");
    assert_eq!(entries(&log, first, held + 1), history(first, held), "{at}");
    assert!(
        bases(&log, first).iter().all(|(index, base)| index == base),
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
        assert_eq!(log.synced(), Some(30));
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
        log.truncate_after(Some(7)).expect("truncate");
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
        log.purge_through(50).expect("purge");
        let start = LogStart {
            index: 51,
            offset: 51,
        };
        log.restart_at(start).expect("restart");
        drop(log);
        sim_fs::crash(&sim.0, seed).expect("crash");

        let log = open(&sim.dir(), Some(50)).expect("reopen");
        assert_eq!(
            (log.next_index(), log.next_offset()),
            (51, 51),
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
        log.purge_through(50).expect("purge");
        drop(log);
        sim_fs::crash(&sim.0, seed).expect("crash");

        let start = LogStart {
            index: 51,
            offset: 51,
        };
        let mut log = open_at(&sim.dir(), Some(50), start).expect("reopen");
        assert_eq!(
            (log.next_index(), log.next_offset()),
            (51, 51),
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
        crate::io::write_at(&file, &segment_header(next, next), 0).expect("header");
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

/// Append `entries` as a frame store does, so a roll leaves its seal
/// pending, one at a time until one does. Returns the new segment's first
/// index.
fn roll_pending(log: &mut FrameLog, entries: &[TestEntry]) -> u64 {
    for entry in entries {
        let frame =
            frame_from_entry::<Types, Codec>(&Codec, entry, log.next_offset(), 7).expect("frame");
        assert_eq!(
            log.append_until_sealed(std::slice::from_ref(&frame))
                .expect("append"),
            Wrote::All
        );
        if log.sealing().is_some() {
            return log.next_index() - 1;
        }
    }
    panic!("no roll in {} entries", entries.len());
}

fn provisional_files(dir: &std::path::Path) -> Vec<String> {
    crate::fs::read_dir(dir)
        .expect("list")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.starts_with("pending-"))
        .collect()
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
        log.truncate_after(Some(first - 2)).expect("truncate");
        assert_eq!(log.sealing(), None, "{at}");
        assert!(provisional_files(&sim.dir()).is_empty(), "{at}");
        let newer = normal(100, first - 1, "newer term");
        append(&mut log, std::slice::from_ref(&newer)).expect("refill");
        assert_eq!(log.next_index(), first, "{at}");
        log.sync().expect("sync");
        drop(log);
        sim_fs::crash(&sim.0, seed).expect("crash");

        let log = open(&sim.dir(), None).unwrap_or_else(|err| panic!("{at}: {err}"));
        assert_eq!(log.next_index(), first, "{at}: an old entry came back");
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
