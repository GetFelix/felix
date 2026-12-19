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
    /// Each open shard's count as last measured.
    counts: HashMap<PathBuf, u64>,
    /// Handles open now on each shard; a measure that ends after the last
    /// one closed is dropped. Counted, since a shard can be opened again
    /// before an older handle on it is dropped.
    open: HashMap<PathBuf, usize>,
    /// Shards waiting to be measured, oldest first, each once.
    queued: VecDeque<PathBuf>,
    /// The shards in `queued`, so a shard is queued once without a search.
    in_queue: HashSet<PathBuf>,
    /// Shards a prune counted since their background measure started, whose
    /// older result is dropped.
    counted: HashSet<PathBuf>,
    /// Whether a thread is measuring.
    measuring: bool,
}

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
        state.counted.remove(dir);
        publish(&state);
    }
}

/// Measure `dir` in the background.
fn measure_later(dir: &Path) {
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

/// `dir` was just counted at `count`, by a prune's scan.
pub(crate) fn measured(dir: &Path, count: u64) {
    let mut state = STATE.lock();
    if !state.open.contains_key(dir) {
        return;
    }
    state.counts.insert(dir.to_path_buf(), count);
    state.counted.insert(dir.to_path_buf());
    publish(&state);
}

fn measure_until_idle() {
    let _slot = Slot;
    loop {
        let next = {
            let mut state = STATE.lock();
            let Some(next) = state.queued.pop_front() else {
                state.measuring = false;
                return;
            };
            state.in_queue.remove(&next);
            state.counted.remove(&next);
            next
        };
        let count = match super::named::plaintext_segments(&next) {
            Ok(count) => count,
            Err(err) => {
                tracing::debug!(dir = %next.display(), error = %err, "could not count plaintext segments");
                continue;
            }
        };
        let mut state = STATE.lock();
        // A prune's scan during this one saw fewer files, or as many.
        if state.open.contains_key(&next) && !state.counted.contains(&next) {
            state.counts.insert(next, count);
            publish(&state);
        }
    }
}

fn publish(state: &State) {
    let total: u64 = state.counts.values().sum();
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
    STATE.lock().counts.get(dir).copied()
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
