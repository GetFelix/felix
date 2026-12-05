//! Opt-in timing of the stages of a group poll and ack.
//!
//! Off unless `FELIX_QUEUE_STAGE_TIMING` is set. Samples are summed per stage
//! and printed to stderr as `QSTAGE` lines every few thousand acks.

use std::sync::OnceLock;
use std::time::{Duration, Instant};

use felix_common::random::HashMap;
use parking_lot::Mutex;

/// Acks between two summaries.
const ACKS_PER_REPORT: usize = 3000;

static SAMPLES: Mutex<Option<HashMap<&'static str, Vec<u32>>>> = Mutex::new(None);

fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("FELIX_QUEUE_STAGE_TIMING").is_some())
}

/// A running stage; [`Span::end`] files it under a name.
pub(super) struct Span(Option<Instant>);

pub(super) fn start() -> Span {
    Span(enabled().then(Instant::now))
}

impl Span {
    pub(super) fn end(self, stage: &'static str) {
        if let Some(began) = self.0 {
            record(stage, began.elapsed());
        }
    }
}

fn record(stage: &'static str, took: Duration) {
    let mut guard = SAMPLES.lock();
    let samples = guard.get_or_insert_with(HashMap::default);
    let micros = u32::try_from(took.as_micros()).unwrap_or(u32::MAX);
    let list = samples.entry(stage).or_default();
    list.push(micros);
    if stage != "ack.total" || list.len() < ACKS_PER_REPORT {
        return;
    }
    let mut names: Vec<_> = samples.keys().copied().collect();
    names.sort_unstable();
    for name in names {
        let list = samples.get_mut(name).expect("listed");
        list.sort_unstable();
        let at = |q: f64| list[((list.len() - 1) as f64 * q) as usize];
        eprintln!(
            "QSTAGE {name} n={} p50={} p90={} p99={} max={}",
            list.len(),
            at(0.5),
            at(0.9),
            at(0.99),
            list[list.len() - 1],
        );
        list.clear();
    }
}
