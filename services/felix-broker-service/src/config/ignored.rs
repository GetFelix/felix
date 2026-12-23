//! Storage variables that no shard acts on, for a warning at start.
//!
//! Every durable shard keeps a Raft log of frames. These tune the record log
//! that releases before 0.8 kept, so setting one has no effect.

/// Each variable, and what a shard does in its place.
const IGNORED: &[(&str, &str)] = &[
    (
        "FELIX_DURABLE_MAX_OVERSHOOT_PERCENT",
        "the log sets that ceiling from how fast it is written",
    ),
    (
        "FELIX_DURABLE_ROLLOVER_THRESHOLD_PERCENT",
        "the next segment is always prepared ahead",
    ),
    (
        "FELIX_STORAGE_COMPACTION_BYTES_PER_SEC",
        "a cache shard snapshots its state in place of compacting its log",
    ),
    (
        "FELIX_STORAGE_IO_URING",
        "shard logs are not synced through io_uring",
    ),
];

/// A line for each ignored variable that is set, ready to log.
pub fn ignored_settings() -> Vec<String> {
    IGNORED
        .iter()
        .filter(|(name, _)| {
            std::env::var_os(name).is_some_and(|value| !value.to_string_lossy().trim().is_empty())
        })
        .map(|(name, instead)| format!("{name} is set and has no effect: {instead}"))
        .collect()
}

#[cfg(test)]
mod tests;
