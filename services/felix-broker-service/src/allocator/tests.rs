use super::*;
use libmimalloc_sys::mi_option_get;
use std::process::Command;

const PROBE: &str = "FELIX_ALLOCATOR_PROBE";

fn run_probe(thp_env: Option<&str>) -> String {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.args(["--exact", "allocator::tests::probe", "--nocapture"])
        .env(PROBE, "1")
        .env_remove("MIMALLOC_ALLOW_THP");
    if let Some(v) = thp_env {
        cmd.env("MIMALLOC_ALLOW_THP", v);
    }
    let out = cmd.output().unwrap();
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(out.status.success(), "{text}");
    text
}

/// This process's `THP_enabled` from `/proc`, empty where there is none.
fn thp_enabled_field() -> String {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("THP_enabled:"))
                .map(|v| v.trim().to_owned())
        })
        .unwrap_or_default()
}

fn thp_disabled_here() -> bool {
    thp_enabled_field() == "0"
}

/// Child half: prints the option and, on Linux, the kernel's THP flag.
#[test]
fn probe() {
    if std::env::var_os(PROBE).is_none() {
        return;
    }
    disable_transparent_huge_pages();
    // SAFETY: plain option getter.
    let opt = unsafe { mi_option_get(MI_OPTION_ALLOW_THP) };
    println!("probe allow_thp={opt} thp_enabled={}", thp_enabled_field());
}

#[test]
fn off_by_default_and_the_index_names_allow_thp() {
    let out = run_probe(None);
    assert!(out.contains("allow_thp=0"), "{out}");
    if cfg!(target_os = "linux") {
        // Kernels before 5.0 omit the field.
        assert!(!out.contains("thp_enabled=1"), "{out}");
        assert!(out.contains("thp_enabled=0"), "{out}");
    }
}

#[test]
fn operator_value_is_left_alone() {
    // 2 is a value only the real option can hold, so this also pins the index.
    let out = run_probe(Some("2"));
    assert!(out.contains("allow_thp=2"), "{out}");
    // A parent that already has THP off (some containers) passes it on, so
    // only a parent with THP on can show the probe left it alone.
    if !thp_disabled_here() {
        assert!(!out.contains("thp_enabled=0"), "{out}");
    }
}
