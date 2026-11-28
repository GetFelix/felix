use super::*;

#[test]
fn an_unset_or_empty_value_delays_nothing() {
    assert_eq!(parse(None), Ok([0; STAGES]));
    assert_eq!(parse(Some("")), Ok([0; STAGES]));
    assert_eq!(parse(Some(" , ")), Ok([0; STAGES]));
}

#[test]
fn each_named_stage_gets_its_delay() {
    let micros = parse(Some("turn:50, log_acked:20,ack_sent:100")).unwrap();
    assert_eq!(micros[Stage::Turn as usize], 50);
    assert_eq!(micros[Stage::LogAcked as usize], 20);
    assert_eq!(micros[Stage::AckSent as usize], 100);
    assert_eq!(micros.iter().filter(|m| **m > 0).count(), 3);
}

#[test]
fn every_stage_name_parses() {
    for (index, name) in NAMES.iter().enumerate() {
        let micros = parse(Some(&format!("{name}:7"))).unwrap();
        assert_eq!(micros[index], 7, "{name}");
    }
}

#[test]
fn a_bad_value_is_refused() {
    assert!(parse(Some("turn")).is_err());
    assert!(
        parse(Some("nope:10"))
            .unwrap_err()
            .contains("unknown stage")
    );
    assert!(parse(Some("turn:-5")).is_err());
    assert!(parse(Some("turn:1.5")).is_err());
}

/// The test process runs without `FELIX_DELAY_INJECT`, so no stage waits
/// and the fast path settles on "nothing to inject".
#[test]
fn unset_in_the_environment_injects_nothing() {
    if std::env::var_os("FELIX_DELAY_INJECT").is_some() {
        return;
    }
    assert_eq!(init_from_env(), Ok(Vec::new()));
    let started = Instant::now();
    for _ in 0..10_000 {
        delay(Stage::Turn);
    }
    assert_eq!(STATE.load(Ordering::Relaxed), 1);
    assert!(json().is_null());
    assert!(started.elapsed() < Duration::from_millis(50));
}

#[test]
fn a_spin_waits_at_least_its_delay() {
    for micros in [20, 100, 1500] {
        let d = Duration::from_micros(micros);
        let started = Instant::now();
        spin(d);
        assert!(started.elapsed() >= d, "{micros}us");
    }
}
