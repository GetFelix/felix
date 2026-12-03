//! Power loss on a log whose records carry the generation that wrote them,
//! on the simulator's filesystem.
//!
//! A log takes records of unknown writers, then of a generation, rolls,
//! raises its generation, rolls again, is cut back by a truncation and
//! reopened. The power is cut after each of those steps, and during an
//! append, where the cut tears the 36-byte header, generation field
//! included. Recovery must open what is left, keep every acknowledged record
//! as a gap-free prefix, find generations that never fall, and take appends
//! at the newest one.
//!
//! Built only with the `sim` feature; CI runs it in the coverage job
//! (`--all-features`).

use std::path::{Path, PathBuf};

use super::*;
use crate::io::writeback::SplitMix64;
use crate::log::UNKNOWN_WRITER;
use crate::segment::format::decode_record;
use crate::segment::{SEGMENT_HEADER_LEN, segment_file_name};
use crate::sim_fs;

const KEY: &str = "t/ns/s/0";
const SEEDS: u64 = 12;

fn config() -> LogConfig {
    LogConfig {
        segment_size_bytes: 2 * 4096 + 300,
        index_spacing_bytes: 512,
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: true,
        rollover_threshold_percent: 100,
        max_overshoot_percent: 200,
        ..LogConfig::default()
    }
}

fn payload(offset: Offset) -> Vec<u8> {
    let mut rng = SplitMix64::new(offset.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let len = 1 + rng.below(700) as usize;
    let mut out = format!("{offset}:").into_bytes();
    out.extend((0..len).map(|_| b'a' + rng.below(26) as u8));
    out
}

fn record(offset: Offset) -> AppendRecord {
    AppendRecord {
        payload: Bytes::from(payload(offset)),
        timestamp_micros: 1_700_000_000 + offset,
        mark: Default::default(),
        publisher: None,
        headers: None,
    }
}

struct Sim(PathBuf);

impl Sim {
    fn new(seed: u64) -> Self {
        let root = std::env::temp_dir().join(format!(
            "felix-simfs-generations-{}-{seed}",
            std::process::id()
        ));
        sim_fs::register_root(&root);
        Self(root)
    }

    fn log_dir(&self) -> PathBuf {
        self.0.join("log")
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        sim_fs::unregister_root(&self.0);
    }
}

/// Append the records at `from..to`, written by `generation`.
async fn append(log: &DiskLog, from: Offset, to: Offset, generation: u64) {
    for offset in from..to {
        log.append_at_generation_rolling_for_tests(&[record(offset)], generation)
            .await
            .expect("append");
    }
}

/// Where the workload stops for the power cut.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    /// Just rolled past the records of unknown writers.
    FirstRoll,
    /// A raised generation, across more rolls.
    Raised,
    /// Cut back, and appended again.
    Truncated,
    /// Reopened after the cut, and appended again.
    Reopened,
}

const STEPS: [Step; 4] = [
    Step::FirstRoll,
    Step::Raised,
    Step::Truncated,
    Step::Reopened,
];

/// Run the workload up to `stop`, returning the log, the tail it wrote and
/// the newest generation it wrote.
async fn run_to(dir: &Path, stop: Step) -> (DiskLog, Offset, u64) {
    let log = DiskLog::open(dir, KEY, config()).expect("open");
    append(&log, 0, 6, UNKNOWN_WRITER).await;
    log.roll_now().await.expect("roll");
    append(&log, 6, 8, 2).await;
    if stop == Step::FirstRoll {
        return (log, 8, 2);
    }
    append(&log, 8, 20, 2).await;
    append(&log, 20, 38, 4).await;
    append(&log, 38, 40, 6).await;
    // A background roll, then enough to roll inline.
    log.roll_now().await.expect("roll");
    append(&log, 40, 70, 6).await;
    assert!(
        log.segments()
            .iter()
            .filter(|s| s.base_offset >= 40)
            .count()
            > 1,
        "never rolled inline above the floor"
    );
    if stop == Step::Raised {
        return (log, 70, 6);
    }
    log.truncate(60).await.expect("truncate");
    append(&log, 60, 62, 6).await;
    if stop == Step::Truncated {
        return (log, 62, 6);
    }
    log.shutdown().await.expect("shutdown");
    drop(log);
    let log = DiskLog::open(dir, KEY, config()).expect("reopen");
    append(&log, 62, 66, 6).await;
    (log, 66, 6)
}

/// Every segment's generations, oldest first, read from the simulated files.
fn generations(dir: &Path, log: &DiskLog) -> Vec<Vec<u64>> {
    log.segments()
        .iter()
        .map(|segment| {
            let bytes = crate::fs::read(dir.join(segment_file_name(segment.id))).expect("read");
            let mut at = SEGMENT_HEADER_LEN as usize;
            let mut found = Vec::new();
            while at < bytes.len()
                && let Ok((record, len)) = decode_record(&bytes[at..])
            {
                found.push(record.header.generation);
                at += len as usize;
            }
            found
        })
        .collect()
}

/// Open what the cut left and check it. Returns how many records came back.
async fn recover(dir: &Path, acknowledged: Offset, written: Offset, generation: u64) -> Offset {
    let log = DiskLog::open(dir, KEY, config()).expect("recovery refused an honest crash");
    let records = log
        .read_range(ReadRange {
            start: 0,
            max_bytes: usize::MAX,
        })
        .await
        .expect("read")
        .records;
    let kept = records.len() as u64;
    assert!(
        kept >= acknowledged,
        "lost acknowledged records: {kept} of {acknowledged}"
    );
    assert!(kept <= written, "invented records: {kept} of {written}");
    for (index, record) in records.iter().enumerate() {
        assert_eq!(record.offset, index as u64, "gap or reorder");
        assert_eq!(record.payload.as_ref(), payload(record.offset).as_slice());
    }
    check_generations(dir, &log);

    // The repaired log takes an append at its floor and opens again.
    log.append_at_generation_rolling_for_tests(&[record(kept)], generation)
        .await
        .expect("append after recovery");
    log.shutdown().await.expect("shutdown");
    drop(log);
    let log = DiskLog::open(dir, KEY, config()).expect("reopen after the append");
    check_generations(dir, &log);
    log.shutdown().await.expect("shutdown");
    kept
}

/// Known generations never fall, whatever unknown writers sit between them.
fn check_generations(dir: &Path, log: &DiskLog) {
    let found = generations(dir, log);
    let mut newest = 0;
    for generation in found.iter().flatten().copied() {
        if generation != UNKNOWN_WRITER {
            assert!(generation >= newest, "generations fell: {found:?}");
            newest = generation;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_each_step_recovers_the_acknowledged_prefix() {
    for step in STEPS {
        for seed in 0..SEEDS {
            let sim = Sim::new(seed + 100 * step as u64);
            let (log, written, generation) = run_to(&sim.log_dir(), step).await;
            let acknowledged = log.durable_offset();
            assert_eq!(
                acknowledged, written,
                "{step:?}: OnCommit acknowledged early"
            );
            sim_fs::crash(&sim.0, seed).expect("crash");
            let kept = recover(&sim.log_dir(), acknowledged, written, generation).await;
            assert_eq!(kept, written, "{step:?} seed {seed}");
            log.shutdown().await.expect("shutdown the cut-off log");
        }
    }
}

/// The cut lands inside an append, so its header, the generation in it, or
/// its body comes back short or torn. Recovery repairs that tail and keeps
/// everything before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torn_append_is_repaired_after_each_step() {
    for step in STEPS {
        for seed in 0..SEEDS {
            let sim = Sim::new(5_000 + seed + 100 * step as u64);
            let (log, written, generation) = run_to(&sim.log_dir(), step).await;
            let acknowledged = log.durable_offset();
            let torn = std::sync::Arc::new(std::sync::Mutex::new(None));
            let slot = std::sync::Arc::clone(&torn);
            sim_fs::arm_power_cut(&sim.0, seed, move |path, _| {
                *slot.lock().unwrap() = Some(path.to_path_buf());
            })
            .expect("arm");
            let _ = log
                .append_at_generation_rolling_for_tests(&[record(written)], generation)
                .await;
            assert!(
                sim_fs::reboot(&sim.0).expect("reboot"),
                "{step:?} seed {seed}: no cut"
            );
            let torn = torn.lock().unwrap().clone().expect("the torn segment");
            let kept = recover(&sim.log_dir(), acknowledged, written, generation).await;
            assert_eq!(kept, written, "{step:?} seed {seed}");
            let repaired = sim_fs::torn_tails_repaired(&sim.0).expect("repairs");
            assert!(
                repaired.contains(&torn),
                "{step:?} seed {seed}: the torn append was not repaired"
            );
            log.shutdown().await.expect("shutdown the cut-off log");
        }
    }
}
