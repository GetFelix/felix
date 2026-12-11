//! `felix-broker` with an argument it does not take must not start a broker:
//! on a host that already runs one, a second can take its ports or storage.

use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

/// Run the binary with `args` and no environment, killing it if it is still
/// running after a few seconds, which means it started a broker.
fn run(args: &[&str]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_felix-broker"))
        .args(args)
        .env_clear()
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run felix-broker");
    let deadline = Instant::now() + Duration::from_secs(10);
    while child.try_wait().expect("wait").is_none() {
        if Instant::now() > deadline {
            child.kill().expect("kill");
            let _ = child.wait();
            panic!("felix-broker {args:?} kept running: it started a broker");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    child.wait_with_output().expect("output")
}

#[test]
fn help_prints_usage_and_exits_zero() {
    for flag in ["--help", "-h"] {
        let output = run(&[flag]);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{flag}: {:?}", output.status);
        assert!(stdout.contains("usage: felix-broker"), "{flag}: {stdout}");
        assert!(stdout.contains("--print-config"), "{flag}: {stdout}");
        assert!(stdout.contains("restore-point"), "{flag}: {stdout}");
    }
}

#[test]
fn an_unknown_argument_is_refused() {
    let output = run(&["--prot", "5000"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("--prot"), "{stderr}");
}
