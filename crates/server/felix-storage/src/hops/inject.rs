//! Delay injection for causal profiling: `FELIX_DELAY_INJECT` names stages
//! of the publish path and a delay in microseconds for each, and every pass
//! through a named stage's mark spins for that long. How much a delay `d` at
//! a stage moves end-to-end latency and throughput says how much speeding
//! that stage up would help. See `scripts/perf/delay-sweep.md`.
//!
//! The delay runs on whatever task or thread reaches the mark. On a tokio
//! worker it also holds that worker, so other tasks queued on it wait too:
//! that is part of what a sweep measures.
//!
//! Unset, [`delay`] is one relaxed load. It works whether or not the latency
//! ledger is on.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use super::{NAMES, STAGES, Stage};

/// 0 not yet read, 1 nothing to inject, 2 injecting.
static STATE: AtomicU8 = AtomicU8::new(0);

/// Spin for the delay configured at `stage`, if any.
#[inline]
pub fn delay(stage: Stage) {
    if STATE.load(Ordering::Relaxed) != 1 {
        delay_slow(stage);
    }
}

/// Read `FELIX_DELAY_INJECT` now, so a bad value stops startup instead of
/// being found at the first publish. Returns the stages it delays.
pub fn init_from_env() -> Result<Vec<(&'static str, u64)>, String> {
    let delays = injector()?;
    Ok(delays.map_or_else(Vec::new, |delays| {
        NAMES
            .iter()
            .zip(&delays.micros)
            .filter(|(_, micros)| **micros > 0)
            .map(|(name, micros)| (*name, *micros))
            .collect()
    }))
}

/// Per configured stage: its delay and how often it fired, for the ledger.
pub(super) fn json() -> serde_json::Value {
    let Ok(Some(delays)) = injector() else {
        return serde_json::Value::Null;
    };
    let stages: serde_json::Map<_, _> = (0..STAGES)
        .filter(|&stage| delays.micros[stage] > 0)
        .map(|stage| {
            let fired = delays.fired[stage].load(Ordering::Relaxed);
            let entry = serde_json::json!({ "us": delays.micros[stage], "fired": fired });
            (NAMES[stage].to_string(), entry)
        })
        .collect();
    serde_json::Value::Object(stages)
}

struct Delays {
    micros: [u64; STAGES],
    fired: [AtomicU64; STAGES],
}

/// Parse `<stage>:<micros>[,<stage>:<micros>...]` into a delay per stage.
/// `None` or an empty value delays nothing.
fn parse(spec: Option<&str>) -> Result<[u64; STAGES], String> {
    let mut micros = [0; STAGES];
    let Some(spec) = spec.map(str::trim).filter(|spec| !spec.is_empty()) else {
        return Ok(micros);
    };
    for item in spec
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
    {
        let (name, value) = item
            .split_once(':')
            .ok_or_else(|| format!("`{item}` is not <stage>:<micros>"))?;
        let stage = NAMES
            .iter()
            .position(|known| *known == name.trim())
            .ok_or_else(|| {
                format!(
                    "unknown stage `{}`, expected one of {}",
                    name.trim(),
                    NAMES.join(", ")
                )
            })?;
        let value: u64 = value
            .trim()
            .parse()
            .map_err(|_| format!("`{}` is not a whole number of microseconds", value.trim()))?;
        micros[stage] = value;
    }
    Ok(micros)
}

fn injector() -> Result<Option<&'static Delays>, String> {
    static DELAYS: OnceLock<Result<Option<Delays>, String>> = OnceLock::new();
    let delays = DELAYS.get_or_init(|| {
        let spec = std::env::var("FELIX_DELAY_INJECT").ok();
        parse(spec.as_deref()).map(|micros| {
            micros.iter().any(|m| *m > 0).then(|| Delays {
                micros,
                fired: std::array::from_fn(|_| AtomicU64::new(0)),
            })
        })
    });
    let delays = delays.as_ref().map(Option::as_ref).map_err(Clone::clone);
    // A bad value injects nothing; `init_from_env` reports it at startup.
    let on = matches!(delays, Ok(Some(_)));
    STATE.store(if on { 2 } else { 1 }, Ordering::Relaxed);
    delays
}

#[cold]
fn delay_slow(stage: Stage) {
    let Ok(Some(delays)) = injector() else { return };
    let micros = delays.micros[stage as usize];
    if micros == 0 {
        return;
    }
    delays.fired[stage as usize].fetch_add(1, Ordering::Relaxed);
    spin(Duration::from_micros(micros));
}

/// Wait `d` on this thread. tokio's timer is millisecond-grained, so a
/// short delay spins; a long one sleeps all but its last 200us first.
fn spin(d: Duration) {
    let until = Instant::now() + d;
    let slack = Duration::from_micros(200);
    if d > Duration::from_millis(1) {
        std::thread::sleep(d - slack);
    }
    while Instant::now() < until {
        std::hint::spin_loop();
    }
}

#[cfg(test)]
mod tests;
