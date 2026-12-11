//! The gates on their own, stopping plain threads.

use std::sync::Arc;
use std::time::Duration;

use super::*;

/// Wait, in wall time, until `done` holds.
fn until(done: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(std::time::Instant::now() < deadline, "never happened");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// **A held seal step stops whoever reaches it until released, and every
/// arrival is counted.** Other steps pass.
#[test]
fn a_held_seal_step_stops_until_released() {
    let gates = Arc::new(Gates::default());
    gates.park(SealStep::Synced);
    assert_eq!(gates.seal_reached(SealStep::Synced), 1);

    gates.hold_seal(SealStep::Renamed);
    let parked = std::thread::spawn({
        let gates = Arc::clone(&gates);
        move || gates.park(SealStep::Renamed)
    });
    until(|| gates.seal_reached(SealStep::Renamed) == 1);
    gates.park(SealStep::DirSynced);
    assert!(!parked.is_finished());
    gates.release_seal(SealStep::Renamed);
    parked.join().expect("parked");

    gates.hold_seal(SealStep::Renamed);
    gates.release_seals();
    gates.park(SealStep::Renamed);
    assert_eq!(gates.seal_reached(SealStep::Renamed), 2);
}

/// **Held fsyncs wait; a pass lets exactly that many through.**
#[test]
fn held_fsyncs_pass_one_at_a_time() {
    let gates = Arc::new(Gates::default());
    gates.hold_fsync();
    assert_eq!(gates.fsyncs_started(), 1);

    gates.hold_fsyncs();
    let waiting: Vec<_> = (0..2)
        .map(|_| {
            let gates = Arc::clone(&gates);
            std::thread::spawn(move || gates.hold_fsync())
        })
        .collect();
    until(|| gates.fsyncs_started() == 3);
    gates.pass_fsyncs(1);
    until(|| waiting.iter().filter(|fsync| fsync.is_finished()).count() == 1);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(
        waiting.iter().filter(|fsync| fsync.is_finished()).count(),
        1
    );
    gates.release_fsyncs();
    for fsync in waiting {
        fsync.join().expect("fsync");
    }
}

/// **Held unlinks wait until released.**
#[test]
fn held_unlinks_wait_until_released() {
    let gates = Arc::new(Gates::default());
    gates.hold_unlinks();
    let unlink = std::thread::spawn({
        let gates = Arc::clone(&gates);
        move || gates.hold_unlink()
    });
    until(|| gates.unlinks_started() == 1);
    assert!(!unlink.is_finished());
    gates.release_unlinks();
    unlink.join().expect("unlink");
}
