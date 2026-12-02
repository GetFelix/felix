//! Power loss around each write of the Raft log, on the simulator's
//! filesystem.
//!
//! An append is cut before its flush, inside the write, and after its
//! callback; a truncation before it starts, after each unlink, and after it
//! returns. What reopens must hold every entry whose callback fired, be a
//! gap-free prefix of what was written with each entry's term and kind
//! intact, never be shorter than a truncation was asked to keep, and take
//! the next append. The vote's crash points are in
//! `disk_log/tests/vote_crash_points.rs`.
//!
//! Built only with the `sim` feature; CI runs it in the coverage job
//! (`--all-features`).

use std::path::PathBuf;

use futures_util::FutureExt;
use openraft::storage::RaftLogStorage;

use super::writes::{append, append_flushed};
use super::*;
use crate::io::writeback::SplitMix64;
use crate::sim_fs;

const SEEDS: u64 = 8;

pub(super) fn config() -> LogConfig {
    LogConfig {
        // A few pages per segment, so a cut lands inside and between them.
        segment_size_bytes: 2 * 4096 + 300,
        index_spacing_bytes: 512,
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: true,
        raft_log: true,
        ..LogConfig::default()
    }
}

/// The entry at `index`: ten to a term, each term opening with a blank
/// entry and changing membership half way.
pub(super) fn entry(index: u64) -> TestEntry {
    let term = 1 + index / 10;
    match index % 10 {
        0 => blank(term, index),
        5 => membership(term, index),
        _ => {
            let mut rng = SplitMix64::new(index.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let len = 1 + rng.below(700) as usize;
            let body: String = (0..len)
                .map(|_| char::from(b'a' + rng.below(26) as u8))
                .collect();
            normal(term, index, &format!("{index}:{body}"))
        }
    }
}

pub(super) fn entries(range: std::ops::Range<u64>) -> Vec<TestEntry> {
    range.map(entry).collect()
}

pub(super) struct Sim(pub(super) PathBuf);

impl Sim {
    pub(super) fn new(name: &str, seed: u64) -> Self {
        let root = std::env::temp_dir().join(format!(
            "felix-simfs-raft-{}-{name}-{seed}",
            std::process::id()
        ));
        sim_fs::register_root(&root);
        Self(root)
    }

    pub(super) fn open(&self) -> RaftLog<Types, Codec> {
        self.open_with(config())
    }

    fn open_with(&self, config: LogConfig) -> RaftLog<Types, Codec> {
        let log = DiskLog::open(self.0.join("log"), "t/ns/raft/0", config).expect("open");
        RaftLog::new(log, Codec).expect("a Raft log")
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        sim_fs::unregister_root(&self.0);
    }
}

/// Open what the cut left. It must hold at least the first `kept` of
/// `written` and nothing that is not a prefix of it, then take an append and
/// reopen. Returns how many entries came back.
async fn recover(sim: &Sim, kept: usize, written: &[TestEntry], at: &str) -> usize {
    let mut raft = sim.open();
    let found = all(&raft).await.expect("read after the cut");
    assert!(found.len() >= kept, "{at}: {} of {kept} kept", found.len());
    assert!(
        found.len() <= written.len() && found == written[..found.len()],
        "{at}: not a prefix of what was written"
    );
    assert_eq!(
        raft.log_state().await.expect("state").last_log_id,
        found.last().map(|entry| entry.log_id),
        "{at}"
    );

    let next = normal(1_000, found.len() as u64, "after the cut");
    append_flushed(&mut raft, std::slice::from_ref(&next)).await;
    raft.disk_log().close().await.expect("close");
    drop(raft);
    let raft = sim.open();
    let reopened = all(&raft).await.expect("read");
    assert_eq!(reopened.last(), Some(&next), "{at}");
    assert_eq!(reopened[..found.len()], found, "{at}");
    raft.disk_log().shutdown().await.expect("shutdown");
    found.len()
}

/// The cut lands after the append returned and before its flush. The
/// callback has not fired, so the entries may go, but nothing flushed does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_before_the_flush_keeps_what_was_flushed() {
    for seed in 0..SEEDS {
        let sim = Sim::new("unflushed", seed);
        let mut raft = sim.open();
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;

        let log = raft.disk_log().clone();
        let held = log.hold_flushes().await;
        let mut flushed = append(&mut raft, &written[20..]).await.expect("append");
        assert_eq!(all(&raft).await.expect("read"), written);
        assert!(flushed.as_mut().now_or_never().is_none());
        sim_fs::crash(&sim.0, seed).expect("crash");
        drop(held);

        recover(&sim, 20, &written, &format!("seed {seed}")).await;
    }
}

/// The cut lands inside the write, tearing an entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_an_append_is_repaired() {
    for seed in 0..SEEDS {
        let sim = Sim::new("torn", seed);
        let mut raft = sim.open();
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;

        sim_fs::arm_power_cut(&sim.0, seed, |_, _| {}).expect("arm");
        let _ = append(&mut raft, &written[20..]).await;
        assert!(
            sim_fs::reboot(&sim.0).expect("reboot"),
            "seed {seed}: no cut"
        );

        recover(&sim, 20, &written, &format!("seed {seed}")).await;
    }
}

/// The cut lands after the callback fired: every entry is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_after_the_callback_keeps_the_entries() {
    for seed in 0..SEEDS {
        let sim = Sim::new("flushed", seed);
        let mut raft = sim.open();
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;
        // One batch, so its callback is the only thing vouching for it.
        let flushed = append(&mut raft, &written[20..]).await.expect("append");
        flushed.await.expect("flush");
        sim_fs::crash(&sim.0, seed).expect("crash");

        let kept = recover(&sim, 26, &written, &format!("seed {seed}")).await;
        assert_eq!(kept, 26);
    }
}

/// Several appends wait on one flush, and the cut lands before it. None of
/// their callbacks fired, so they may go, but nothing flushed does, and a
/// reopened log reads only what the disk kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_with_appends_queued_keeps_what_was_flushed() {
    for seed in 0..SEEDS {
        let sim = Sim::new("queued", seed);
        let mut raft = sim.open();
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;

        let log = raft.disk_log().clone();
        let held = log.hold_flushes().await;
        let mut waiting = Vec::new();
        for batch in written[20..].chunks(2) {
            waiting.push(append(&mut raft, batch).await.expect("append"));
        }
        assert_eq!(all(&raft).await.expect("read"), written);
        for flushed in &mut waiting {
            assert!(flushed.as_mut().now_or_never().is_none());
        }
        sim_fs::crash(&sim.0, seed).expect("crash");
        drop(held);

        recover(&sim, 20, &written, &format!("seed {seed}")).await;
    }
}

/// Several appends are answered by one flush, then the cut. Each callback
/// vouched for its entries, so every one is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_after_a_shared_flush_keeps_every_answered_append() {
    for seed in 0..SEEDS {
        let sim = Sim::new("shared-flush", seed);
        let mut raft = sim.open();
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;

        let log = raft.disk_log().clone();
        let held = log.hold_flushes().await;
        let mut waiting = Vec::new();
        for batch in written[20..].chunks(2) {
            waiting.push(append(&mut raft, batch).await.expect("append"));
        }
        drop(held);
        for flushed in waiting {
            flushed.await.expect("flush");
        }
        sim_fs::crash(&sim.0, seed).expect("crash");

        let kept = recover(&sim, 26, &written, &format!("seed {seed}")).await;
        assert_eq!(kept, 26);
    }
}

/// A truncation stopped after each unlink in turn, then the power cut.
/// What reopens is never shorter than the truncation was asked to keep and
/// has no gap; once the truncation returned, it is exactly that long.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_at_each_step_of_a_truncation_leaves_no_gap() {
    const KEEP: u64 = 12;
    let written = entries(0..90);
    // Whole segments above the cut go one unlink each.
    let unlinks = {
        let sim = Sim::new("truncate-count", 0);
        let mut raft = sim.open();
        append_flushed(&mut raft, &written).await;
        let doomed = raft
            .disk_log()
            .segments()
            .iter()
            .filter(|segment| segment.base_offset > KEEP)
            .count();
        raft.disk_log().shutdown().await.expect("shutdown");
        doomed
    };
    assert!(unlinks >= 2, "only {unlinks} segments above the cut");

    // The last stop is past every unlink: the truncation runs to its end.
    for stop in 0..=unlinks {
        for seed in 0..SEEDS {
            let sim = Sim::new(&format!("truncate-{stop}"), seed);
            let mut raft = sim.open();
            append_flushed(&mut raft, &written).await;
            raft.disk_log().stop_after_unlinks(stop);
            let cut = raft.truncate_after(Some(entry(KEEP).log_id)).await;
            assert_eq!(cut.is_ok(), stop == unlinks, "stop {stop}");
            sim_fs::crash(&sim.0, seed).expect("crash");

            let at = format!("stopped after {stop} of {unlinks} unlinks, seed {seed}");
            let kept = recover(&sim, KEEP as usize + 1, &written, &at).await;
            if cut.is_ok() {
                assert_eq!(kept, KEEP as usize + 1, "{at}: cut entries came back");
            }
        }
    }
}

/// A truncation's cut is on disk when `truncate_after` returns, so the
/// callback of an append after it never fires ahead of the cut (#2221). The
/// power is cut right after the truncation, and again after a later
/// append's callback: none of the cut entries come back either time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_is_on_disk_before_a_later_appends_callback() {
    for seed in 0..SEEDS {
        for later_append in [false, true] {
            let sim = Sim::new(&format!("cut-first-{later_append}"), seed);
            let mut raft = sim.open();
            append_flushed(&mut raft, &entries(0..90)).await;
            raft.truncate_after(Some(entry(12).log_id))
                .await
                .expect("truncate");
            let mut written = entries(0..13);
            if later_append {
                written.extend([blank(9, 13), normal(9, 14, "new"), normal(9, 15, "newer")]);
                let flushed = append(&mut raft, &written[13..]).await.expect("append");
                flushed.await.expect("flush");
            }
            sim_fs::crash(&sim.0, seed).expect("crash");

            let at = format!("seed {seed}, later append {later_append}");
            let kept = recover(&sim, written.len(), &written, &at).await;
            assert_eq!(kept, written.len(), "{at}");
        }
    }
}

/// A follower cuts its tail, appends the new leader's entries, hears they
/// are committed, and loses power before its flush. The cut was on disk
/// when `truncate_after` returned, so the old tail does not come back under
/// the committed id (#2221).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_tail_never_returns_under_a_committed_id() {
    for seed in 0..SEEDS {
        let sim = Sim::new("cut-commit", seed);
        let mut raft = sim.open();
        append_flushed(&mut raft, &entries(0..90)).await;
        raft.truncate_after(Some(entry(12).log_id))
            .await
            .expect("truncate");
        let mut written = entries(0..13);
        written.extend((13..20).map(|index| normal(40, index, "the new leader's")));

        let log = raft.disk_log().clone();
        let held = log.hold_flushes().await;
        let _unflushed = append(&mut raft, &written[13..]).await.expect("append");
        raft.save_committed(Some(written[17].log_id))
            .await
            .expect("save");
        log.commit_offset_persisted().await;
        sim_fs::crash(&sim.0, seed).expect("crash");
        drop(held);

        let mut raft = sim.open();
        let found = all(&raft).await.expect("read after the cut");
        assert!(
            found.len() >= 13 && found == written[..found.len()],
            "seed {seed}: the cut tail came back"
        );
        let committed = raft.read_committed().await.expect("committed");
        let expected = found.len().min(18) - 1;
        assert_eq!(committed, Some(written[expected].log_id), "seed {seed}");
        raft.disk_log().shutdown().await.expect("shutdown");
    }
}

/// A committed id is saved at most once an interval, so a power cut can keep
/// one older than the last the member heard. It reads back as the older id
/// over a whole log, still guards what is below it, and moves up again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_id_saved_before_the_cut_reads_back_older() {
    use crate::disk_log::COMMIT_PERSIST_INTERVAL;
    for seed in 0..4 {
        let sim = Sim::new("stale-commit", seed);
        let mut raft = sim.open();
        let written = entries(0..26);
        append_flushed(&mut raft, &written).await;
        let log = raft.disk_log().clone();
        // Taken before the first write, so the next is due no sooner than
        // an interval after it.
        let first_save = std::time::Instant::now();
        let within = || first_save.elapsed() < COMMIT_PERSIST_INTERVAL / 2;
        raft.save_committed(Some(written[9].log_id))
            .await
            .expect("save");
        log.commit_offset_persisted().await;
        raft.save_committed(Some(written[25].log_id))
            .await
            .expect("save");
        // Long enough for a write started by the save to land.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(log.commit_offset(), 26, "seed {seed}");
        let saved = log.saved_commit_offset();
        // A starved runner can take most of the interval to get here.
        if within() {
            assert_eq!(saved, 10, "seed {seed}: a write within the interval");
        }
        sim_fs::crash(&sim.0, seed).expect("crash");
        let stale = within();
        // The writer behind the old log would otherwise write after the cut.
        drop(log);
        drop(raft);

        let mut raft = sim.open();
        assert_eq!(all(&raft).await.expect("read after the cut"), written);
        let committed = raft.read_committed().await.expect("committed");
        if stale {
            assert_eq!(committed, Some(written[9].log_id), "seed {seed}");
        } else {
            assert!(
                committed == Some(written[9].log_id) || committed == Some(written[25].log_id),
                "seed {seed}: {committed:?}"
            );
        }
        let below = committed.map_or(8, |id| id.index as usize - 1);
        raft.truncate_after(Some(written[below].log_id))
            .await
            .expect_err("below the committed id");
        raft.save_committed(Some(written[25].log_id))
            .await
            .expect("save");
        raft.disk_log().commit_offset_persisted().await;
        raft.disk_log().shutdown().await.expect("shutdown");
    }
}

/// openraft saves a committed id before the entry it names is flushed here.
/// A power cut can then take the entry and keep the id. The id read back is
/// never past the log, and stays where it was lowered to: entries another
/// leader writes at the lost indexes are not committed, and can be cut
/// (#2221).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_id_never_reads_back_past_the_log() {
    let mut lost_some = false;
    for seed in 0..SEEDS {
        let sim = Sim::new("committed", seed);
        let mut raft = sim.open();
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;
        let log = raft.disk_log().clone();
        let held = log.hold_flushes().await;
        let _unflushed = append(&mut raft, &written[20..]).await.expect("append");
        raft.save_committed(Some(written[25].log_id))
            .await
            .expect("save");
        log.commit_offset_persisted().await;
        sim_fs::crash(&sim.0, seed).expect("crash");
        drop(held);

        let mut raft = sim.open();
        let found = all(&raft).await.expect("read after the cut");
        assert!(found.len() >= 20 && found == written[..found.len()]);
        lost_some |= found.len() < written.len();
        let last = found.last().map(|entry| entry.log_id);
        assert_eq!(
            raft.read_committed().await.expect("committed"),
            last,
            "seed {seed}: {} entries",
            found.len()
        );

        let from = found.len() as u64;
        let other: Vec<_> = (from..from + 8)
            .map(|index| normal(50, index, "another leader's"))
            .collect();
        append_flushed(&mut raft, &other).await;
        raft.truncate_after(last)
            .await
            .expect("entries past the committed id can be cut");
        raft.disk_log().close().await.expect("close");
        drop(raft);
        let mut raft = sim.open();
        assert_eq!(raft.read_committed().await.expect("committed"), last);
        assert_eq!(all(&raft).await.expect("read"), found);
        raft.disk_log().shutdown().await.expect("shutdown");
    }
    assert!(lost_some, "no seed lost an unflushed entry");
}

/// After a truncation returned and another term's entries took the place of
/// what it cut, a power cut brings none of the old entries back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_after_a_truncation_keeps_the_new_entries() {
    for seed in 0..SEEDS {
        let sim = Sim::new("truncated", seed);
        let mut raft = sim.open();
        append_flushed(&mut raft, &entries(0..90)).await;
        raft.truncate_after(Some(entry(12).log_id))
            .await
            .expect("truncate");
        let mut written = entries(0..13);
        written.extend([blank(9, 13), normal(9, 14, "new"), normal(9, 15, "newer")]);
        append_flushed(&mut raft, &written[13..]).await;
        sim_fs::crash(&sim.0, seed).expect("crash");

        let kept = recover(&sim, 16, &written, &format!("seed {seed}")).await;
        assert_eq!(kept, 16);
    }
}

/// Segments wholly below `first`, the active one aside: what a purge
/// through `first - 1` unlinks.
pub(super) fn wholly_below(raft: &RaftLog<Types, Codec>, first: u64) -> usize {
    let segments = raft.disk_log().segments();
    segments
        .windows(2)
        .filter(|pair| pair[1].base_offset <= first)
        .count()
}

/// A purge returns once its id is on disk, and its removal runs behind it.
/// The removal is stopped before its first unlink, after each one, and not
/// at all. A stopped removal stops the log, so a purge past the end that
/// would reset it beside the leftover segments is refused. Then the power
/// cut. What reopens starts right after the purged id with every later
/// entry and no gap, and the next purge's removal finishes what the crash
/// left (#3263).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_at_each_step_of_a_purges_removal_leaves_the_log_after_its_id() {
    const PURGED: u64 = 60;
    const PAST_THE_END: u64 = 95;
    let written = entries(0..90);
    let unlinks = {
        let sim = Sim::new("purge-count", 0);
        let mut raft = sim.open();
        append_flushed(&mut raft, &written).await;
        let doomed = wholly_below(&raft, PURGED + 1);
        raft.disk_log().shutdown().await.expect("shutdown");
        doomed
    };
    assert!(unlinks >= 2, "only {unlinks} segments below the purge");

    for stop in 0..=unlinks {
        for seed in 0..SEEDS {
            let sim = Sim::new(&format!("purge-{stop}"), seed);
            let mut raft = sim.open();
            append_flushed(&mut raft, &written).await;
            let stopped = stop < unlinks;
            if stopped {
                raft.disk_log().stop_after_unlinks(stop);
            }
            raft.purge(entry(PURGED).log_id)
                .await
                .expect("the purge returns before its removal");
            raft.drain_flushes().await.expect("drain");
            let at = format!("removal stopped after {stop} of {unlinks} unlinks, seed {seed}");
            if stopped {
                raft.purge(entry(PAST_THE_END).log_id)
                    .await
                    .expect_err("a reset after a stopped removal");
            }
            sim_fs::crash(&sim.0, seed).expect("crash");

            let mut raft = sim.open();
            assert_eq!(
                wholly_below(&raft, PURGED + 1),
                unlinks - stop,
                "{at}: what the removal unlinked before the crash"
            );
            let state = raft.log_state().await.expect("state");
            assert_eq!(
                state.last_purged_log_id,
                Some(entry(PURGED).log_id),
                "{at}: the purged id"
            );
            assert_eq!(
                all(&raft).await.expect("read"),
                written[PURGED as usize + 1..],
                "{at}: what follows the purged id"
            );
            raft.purge(entry(PURGED + 10).log_id)
                .await
                .expect("the next purge");
            raft.drain_flushes().await.expect("drain");
            assert_eq!(
                wholly_below(&raft, PURGED + 11),
                0,
                "{at}: the next purge left purged segments"
            );
            let next = normal(1_000, 90, "after the cut");
            append_flushed(&mut raft, std::slice::from_ref(&next)).await;
            raft.disk_log().close().await.expect("close");
            drop(raft);
            let raft = sim.open();
            let reopened = all(&raft).await.expect("read");
            assert_eq!(
                reopened.first(),
                Some(&written[PURGED as usize + 11]),
                "{at}"
            );
            assert_eq!(reopened.last(), Some(&next), "{at}");
            raft.disk_log().shutdown().await.expect("shutdown");
        }
    }
}

/// An unlink behind a purge fails. Its segment is off the list by then, so
/// a reset that went on would unlink only the listed ones and start its new
/// base beside it, a gap the next open refuses. The failure stops the log
/// instead: a purge past the end is refused, and the log reopens right
/// after the purged id (#3263).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_unlink_behind_a_purge_stops_the_log_before_a_reset() {
    const PURGED: u64 = 60;
    let written = entries(0..90);
    let sim = Sim::new("purge-unlink-fails", 0);
    let mut raft = sim.open();
    append_flushed(&mut raft, &written).await;
    let unlinks = wholly_below(&raft, PURGED + 1);
    assert!(unlinks >= 2, "only {unlinks} segments below the purge");
    sim_fs::fail_segment_unlink(&sim.0, 1).expect("arm");
    raft.purge(entry(PURGED).log_id)
        .await
        .expect("the purge returns before its removal");
    raft.drain_flushes().await.expect("drain");
    assert_eq!(
        wholly_below(&raft, PURGED + 1),
        0,
        "the removal took its segments off the list"
    );
    let reset = raft.purge(entry(95).log_id).await;
    assert!(
        reset.is_err(),
        "a purge past the end reset a log whose removal failed"
    );
    raft.disk_log().shutdown().await.ok();
    drop(raft);

    let reopened = DiskLog::open(sim.0.join("log"), "t/ns/raft/0", config());
    assert!(
        reopened.is_ok(),
        "the log does not reopen: {:?}",
        reopened.err()
    );
    let mut raft = RaftLog::new(reopened.expect("open"), Codec).expect("a Raft log");
    let state = raft.log_state().await.expect("state");
    assert_eq!(state.last_purged_log_id, Some(entry(PURGED).log_id));
    assert_eq!(
        all(&raft).await.expect("read"),
        written[PURGED as usize + 1..]
    );
    raft.purge(entry(PURGED + 10).log_id)
        .await
        .expect("the next purge");
    raft.drain_flushes().await.expect("drain");
    assert_eq!(
        wholly_below(&raft, PURGED + 11),
        0,
        "the next purge removed what the failed one left"
    );
    raft.disk_log().shutdown().await.expect("shutdown");
}

const PARKED_SEAL_SEEDS: u64 = 64;

/// A log that rolls in the background, as a broker's Raft logs do.
fn rolling_in_the_background() -> LogConfig {
    LogConfig {
        rollover_threshold_percent: 60,
        max_overshoot_percent: 200,
        ..config()
    }
}

/// Appends to `raft`, whose flushes the caller holds, until a background
/// roll has installed a new segment, is parked before it seals the one it
/// retired, and three more appends have landed in the new segment. Returns
/// the entries written and their pending callbacks.
async fn fill_past_a_parked_seal(
    raft: &mut RaftLog<Types, Codec>,
    from: &[TestEntry],
) -> (
    Vec<TestEntry>,
    Vec<std::pin::Pin<Box<dyn Future<Output = io::Result<()>> + Send>>>,
) {
    let log = raft.disk_log().clone();
    let mut waiting = Vec::new();
    let mut next = 0;
    let mut past_it = 0;
    while past_it < 3 {
        assert!(next + 2 <= from.len(), "the roll never reached its seal");
        waiting.push(append(raft, &from[next..next + 2]).await.expect("append"));
        next += 2;
        if log.roll_is_sealing() {
            past_it += 1;
        } else {
            // Room for the roll, which runs on a blocking thread.
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }
    let segments = log.segments();
    let [.., retired, active] = segments.as_slice() else {
        panic!("the roll installed no segment");
    };
    assert!(active.base_offset > retired.base_offset);
    assert!(
        log.durable_offset() < active.base_offset,
        "the retired segment's tail must still be unsynced"
    );
    (from[..next].to_vec(), waiting)
}

/// The cut lands while a background roll's seal is parked, with appends in
/// the new segment and the retired segment's tail never synced. Nothing
/// past the last flush was answered, so recovery may cut the retired
/// segment back and drop the new one, but it must start and keep every
/// flushed entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_while_a_background_seal_is_parked_keeps_what_was_flushed() {
    // More seeds than the others: only some crashes keep the new segment
    // while tearing the retired one, which is the case this is for.
    for seed in 0..PARKED_SEAL_SEEDS {
        let sim = Sim::new("parked-seal", seed);
        let mut raft = sim.open_with(rolling_in_the_background());
        let written = entries(0..400);
        append_flushed(&mut raft, &written[..4]).await;
        let log = raft.disk_log().clone();
        let release = log.park_next_seal();
        let held = log.hold_flushes().await;
        let (more, _waiting) = fill_past_a_parked_seal(&mut raft, &written[4..]).await;
        sim_fs::crash(&sim.0, seed).expect("crash");
        drop(held);
        let written = &written[..4 + more.len()];
        recover(&sim, 4, written, &format!("seed {seed}")).await;
        drop(release);
    }
}

/// The same window, but a flush answers the appends in the new segment
/// before the cut. A flush syncs the retired segment before the active
/// one, so an answered entry in the new segment never sits behind a
/// retired tail that a cut could take.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_for_the_new_segment_covers_the_retired_one_while_its_seal_is_parked() {
    for seed in 0..SEEDS {
        let sim = Sim::new("parked-seal-answered", seed);
        let mut raft = sim.open_with(rolling_in_the_background());
        let written = entries(0..400);
        append_flushed(&mut raft, &written[..4]).await;
        let log = raft.disk_log().clone();
        let release = log.park_next_seal();
        let held = log.hold_flushes().await;
        let (more, waiting) = fill_past_a_parked_seal(&mut raft, &written[4..]).await;
        drop(held);
        for flushed in waiting {
            flushed.await.expect("flush");
        }
        sim_fs::crash(&sim.0, seed).expect("crash");
        let written = &written[..4 + more.len()];
        let kept = recover(&sim, written.len(), written, &format!("seed {seed}")).await;
        assert_eq!(kept, written.len());
        drop(release);
    }
}
