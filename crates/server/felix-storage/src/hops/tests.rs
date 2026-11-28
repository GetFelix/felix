use super::*;

#[test]
fn every_value_is_at_or_below_its_buckets_upper_end() {
    for value in (0..4096).chain([1 << 20, (1 << 20) + 12345, u64::MAX / 3]) {
        let index = bucket(value);
        assert!(upper(index) >= value, "{value} in {index}");
        if index > 0 {
            assert!(upper(index - 1) < value, "{value} in {index}");
        }
    }
}

#[test]
fn quantiles_land_within_an_eighth() {
    let hist = Hist::new();
    for value in 1..=1000u64 {
        hist.record(value * 1000);
    }
    let p50 = hist.quantile(0.5) as f64;
    assert!((500_000.0..=500_000.0 * 1.125).contains(&p50), "{p50}");
    assert_eq!(hist.quantile(1.0), 1_000_000);
}

fn trace() -> Trace {
    let mut trace = Trace {
        born: 1_000,
        at: [0; STAGES],
        hop_into: 0,
        task: 1,
        thread: 1,
        task_hops: 0,
        thread_hops: 0,
        busy: false,
    };
    trace.at[Stage::Enqueued as usize] = 1;
    trace
}

#[test]
fn a_trace_counts_a_hop_only_where_the_task_changes() {
    let mut trace = trace();
    trace.reach(Stage::Laned, 2_000, 2, 1);
    trace.reach(Stage::Handed, 3_000, 2, 1);
    trace.reach(Stage::Written, 9_000, 3, 2);
    // A stage is counted once, at its first arrival.
    trace.reach(Stage::Written, 20_000, 4, 3);
    assert_eq!(trace.task_hops, 2);
    assert_eq!(trace.thread_hops, 1);
    assert_eq!(trace.at[Stage::Written as usize], 8_001);
    assert_eq!(
        trace.hop_into,
        (1 << Stage::Laned as usize) | (1 << Stage::Written as usize)
    );
}

#[test]
fn deltas_follow_the_order_stages_were_reached_in() {
    let load = Load::new();
    let mut trace = trace();
    trace.reach(Stage::Written, 11_000, 1, 1);
    // Reached before `written`, though it comes after it in the enum.
    trace.reach(Stage::Answered, 5_000, 1, 1);
    trace.reach(Stage::AckSent, 21_000, 2, 1);
    load.record(&trace);
    assert_eq!(load.delta[Stage::Answered as usize].quantile(1.0), 4_000);
    assert_eq!(load.delta[Stage::Written as usize].quantile(1.0), 6_000);
    assert_eq!(load.delta[Stage::AckSent as usize].quantile(1.0), 10_000);
    assert_eq!(load.total.quantile(1.0), 20_000);
    // Answered before written: no flushed-to-answered gap to count.
    assert_eq!(load.flushed_to_answered.n.load(Ordering::Relaxed), 0);
}

#[test]
fn the_gap_from_the_log_ack_to_the_answer_is_a_share_of_the_whole() {
    let load = Load::new();
    let mut trace = trace();
    trace.reach(Stage::Written, 3_000, 1, 1);
    trace.reach(Stage::LogAcked, 5_000, 1, 1);
    trace.reach(Stage::Answered, 9_000, 2, 1);
    trace.reach(Stage::AckSent, 11_000, 3, 1);
    load.record(&trace);
    assert_eq!(load.flushed_to_answered.quantile(1.0), 4_000);
    assert_eq!(load.flushed_to_answered_permille.quantile(1.0), 400);
    let json = load.json();
    assert_eq!(json["flushed_to_answered_p50_over_total_p50"], 0.4);
    assert_eq!(json["stages"][Stage::Answered as usize]["hop_into"], 1);
}

#[test]
fn off_is_the_default() {
    // The test process does not set FELIX_LATENCY_LEDGER.
    if std::env::var_os("FELIX_LATENCY_LEDGER").is_none() {
        start(0x1000);
        mark(Stage::Laned, 0x1000);
        assert!(!on());
        assert_eq!(STATE.load(Ordering::Relaxed), 1);
    }
}
