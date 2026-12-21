use std::collections::BTreeSet;

use felix_common::env_registry::KNOWN_VARS;
use felix_storage::raft_log::FrameStoreConfig;
use serial_test::serial;

use super::*;
use crate::config::DurableStorageConfig;

/// Settings a Raft shard acts on somewhere other than its frame store, and
/// where. Adding one here is a claim to check, not a way past the test.
const ACTS_ELSEWHERE: &[(&str, &str)] = &[
    ("FELIX_DURABLE_STORAGE_DIR", "where the shards are"),
    ("FELIX_DURABLE_RETENTION_BYTES", "the group's leader trims"),
    (
        "FELIX_DURABLE_RETENTION_SECONDS",
        "the group's leader trims",
    ),
    (
        "FELIX_DURABLE_RETENTION_INTERVAL_SECONDS",
        "the group's leader trims",
    ),
    (
        "FELIX_STORAGE_BOOT_ID_FILE",
        "tests: the unclean-stop check",
    ),
    ("FELIX_STORAGE_FAULT_FILE", "tests: injected I/O faults"),
    (
        "FELIX_STORAGE_POWER_LOSS_ROOT",
        "tests: simulated power loss",
    ),
];

/// Settings a Raft shard does not act on yet, each with its issue.
const OPEN_ISSUES: &[(&str, &str)] = &[
    ("FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS", "#4015"),
    ("FELIX_DURABLE_OFFLOAD_DIR", "#4009"),
];

fn is_storage_setting(name: &str) -> bool {
    name.starts_with("FELIX_DURABLE_") || name.starts_with("FELIX_STORAGE_")
}

/// What a Raft shard's log is opened with, with only `set` in the
/// environment. `None` when the broker refuses the value.
fn frame_config(set: Option<(&str, &str)>) -> Option<String> {
    let clear = || {
        for name in KNOWN_VARS.iter().filter(|name| is_storage_setting(name)) {
            // SAFETY: every test that touches the environment is `#[serial]`.
            unsafe { std::env::remove_var(name) };
        }
    };
    clear();
    let dir = ("FELIX_DURABLE_STORAGE_DIR", "/var/lib/felix");
    for (name, value) in [Some(dir), set].into_iter().flatten() {
        // SAFETY: as above.
        unsafe { std::env::set_var(name, value) };
    }
    let config = DurableStorageConfig::from_env()
        .ok()
        .flatten()
        .map(|config| format!("{:?}", FrameStoreConfig::from(&config.log)));
    clear();
    config
}

/// **Every storage setting a broker knows either changes how a Raft shard's
/// log is opened, or is warned about at start.** A new one that does neither
/// fails here.
#[serial]
#[test]
fn every_storage_setting_acts_on_a_raft_shard_or_warns() {
    let default = frame_config(None).expect("defaults");
    let ignored: BTreeSet<&str> = IGNORED.iter().map(|(name, _)| *name).collect();
    let excused: BTreeSet<&str> = ACTS_ELSEWHERE
        .iter()
        .chain(OPEN_ISSUES)
        .map(|(name, _)| *name)
        .collect();
    let mut silent = Vec::new();
    for name in KNOWN_VARS.iter().filter(|name| is_storage_setting(name)) {
        if ignored.contains(name) || excused.contains(name) {
            continue;
        }
        let values: &[&str] = match *name {
            // Read only in this mode; its own value is checked below.
            "FELIX_DURABLE_FSYNC_INTERVAL_MS" => &["7"],
            _ => &["1", "0", "65536", "none"],
        };
        let acts = values
            .iter()
            .any(|value| frame_config(Some((name, value))).is_some_and(|config| config != default));
        if !acts {
            silent.push(*name);
        }
    }
    assert_eq!(
        silent,
        Vec::<&str>::new(),
        "set, and neither read nor warned about"
    );
    let known: BTreeSet<&str> = KNOWN_VARS.iter().copied().collect();
    for name in ignored.iter().chain(&excused) {
        assert!(known.contains(name), "{name} is not a broker variable");
    }
}

#[serial]
#[test]
fn an_ignored_setting_is_named_and_a_blank_one_is_not() {
    for (name, _) in IGNORED {
        // SAFETY: every test that touches the environment is `#[serial]`.
        unsafe { std::env::remove_var(name) };
    }
    assert!(ignored_settings().is_empty());
    // SAFETY: as above.
    unsafe {
        std::env::set_var("FELIX_STORAGE_IO_URING", "1");
        std::env::set_var("FELIX_DURABLE_ROLLOVER_THRESHOLD_PERCENT", " ");
    }
    let warnings = ignored_settings();
    // SAFETY: as above.
    unsafe {
        std::env::remove_var("FELIX_STORAGE_IO_URING");
        std::env::remove_var("FELIX_DURABLE_ROLLOVER_THRESHOLD_PERCENT");
    }
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].starts_with("FELIX_STORAGE_IO_URING "),
        "{warnings:?}"
    );
}
