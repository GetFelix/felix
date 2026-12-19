//! The gauge of segments still in the clear under shards that seal.
//!
//! A shard that gains a keyring writes new segments sealed and leaves its
//! older ones as they were, readable, until retention or a re-encryption
//! removes them. The gauge counts those, over the shards open with a keyring
//! that rotates, so an operator can see when none are left. Each shard is
//! measured in the background when it opens, and again by the scan every
//! prune of its keys makes (a rotation, a retention pass or a purge), which
//! is when one of its segments may have gone; no new plaintext segment is
//! written once a shard has a keyring, so the count only falls between
//! measures. A shard leaves the count when its keys are dropped.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use crate::metrics_names;

#[derive(Default)]
struct State {
    /// Each open shard's count as last measured, and the generation of the
    /// scan that measured it.
    counts: HashMap<PathBuf, (u64, Generation)>,
    /// Handles open now on each shard; a measure that ends after the last
    /// one closed is dropped. Counted, since a shard can be opened again
    /// before an older handle on it is dropped.
    open: HashMap<PathBuf, usize>,
    /// Shards waiting to be measured, oldest first, each once.
    queued: VecDeque<PathBuf>,
    /// The shards in `queued`, so a shard is queued once without a search.
    in_queue: HashSet<PathBuf>,
    /// The generation the next scan takes.
    next_generation: Generation,
    /// Whether a thread is measuring.
    measuring: bool,
}

/// When a scan started, so of two scans of one shard the later one's count
/// stands whichever finishes last: the count only falls between scans.
pub(crate) type Generation = u64;

static STATE: LazyLock<parking_lot::Mutex<State>> = LazyLock::new(Default::default);

/// `dir`'s shard opened with a keyring: measure it soon.
pub(crate) fn opened(dir: &Path) {
    *STATE.lock().open.entry(dir.to_path_buf()).or_default() += 1;
    measure_later(dir);
}

/// `dir`'s shard closed: it leaves the count.
pub(crate) fn closed(dir: &Path) {
    let mut state = STATE.lock();
    let Some(handles) = state.open.get_mut(dir) else {
        return;
    };
    *handles -= 1;
    if *handles == 0 {
        state.open.remove(dir);
        state.counts.remove(dir);
        publish(&state);
    }
}

/// Measure `dir` in the background, such as after a prune that failed
/// before its scan counted it.
pub(crate) fn measure_later(dir: &Path) {
    let start = {
        let mut state = STATE.lock();
        if !state.open.contains_key(dir) {
            return;
        }
        if state.in_queue.insert(dir.to_path_buf()) {
            state.queued.push_back(dir.to_path_buf());
        }
        !std::mem::replace(&mut state.measuring, true)
    };
    if !start {
        return;
    }
    if felix_common::blocking::on_runtime() {
        // A simulator keeps every thread's work on its own runtime.
        measure_until_idle();
        return;
    }
    let spawned = std::thread::Builder::new()
        .name("felix-plaintext-gauge".into())
        .spawn(measure_until_idle);
    if let Err(err) = spawned {
        tracing::warn!(error = %err, "could not start a thread to count plaintext segments; counting inline");
        measure_until_idle();
    }
}

/// The generation for a scan starting now.
pub(crate) fn generation() -> Generation {
    let mut state = STATE.lock();
    state.next_generation += 1;
    state.next_generation
}

/// `dir` counted `count` in the scan that took `generation`. Dropped when a
/// later scan's count is already in.
pub(crate) fn measured(dir: &Path, generation: Generation, count: u64) {
    let mut state = STATE.lock();
    if !state.open.contains_key(dir) {
        return;
    }
    if let Some((_, had)) = state.counts.get(dir)
        && *had > generation
    {
        return;
    }
    state.counts.insert(dir.to_path_buf(), (count, generation));
    publish(&state);
}

fn measure_until_idle() {
    let _slot = Slot;
    loop {
        let (next, generation) = {
            let mut state = STATE.lock();
            let Some(next) = state.queued.pop_front() else {
                state.measuring = false;
                return;
            };
            state.in_queue.remove(&next);
            state.next_generation += 1;
            (next, state.next_generation)
        };
        let count = match super::named::plaintext_segments(&next) {
            Ok(count) => count,
            Err(err) => {
                tracing::debug!(dir = %next.display(), error = %err, "could not count plaintext segments");
                continue;
            }
        };
        measured(&next, generation, count);
    }
}

fn publish(state: &State) {
    let total: u64 = state.counts.values().map(|(count, _)| count).sum();
    metrics::gauge!(metrics_names::PLAINTEXT_SEGMENTS).set(total as f64);
}

/// Lets the next change start a thread again if this one panics.
struct Slot;

impl Drop for Slot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            STATE.lock().measuring = false;
        }
    }
}

/// Every shard's count, for tests.
#[cfg(test)]
pub(crate) fn count_of(dir: &Path) -> Option<u64> {
    STATE.lock().counts.get(dir).map(|(count, _)| *count)
}

/// Wait until no measure is queued or running, for tests.
#[cfg(test)]
pub(crate) fn settle() {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        {
            let state = STATE.lock();
            if !state.measuring && state.queued.is_empty() {
                return;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the gauge never settled"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

#[cfg(test)]
mod tests;
