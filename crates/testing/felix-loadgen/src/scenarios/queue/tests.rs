use std::time::{Duration, Instant};

use super::{Cycle, measure, shard_seqs};

fn cycle(started: Instant, end_ms: u64, took_ms: u64, acked: u64) -> Cycle {
    Cycle {
        end: started + Duration::from_millis(end_ms),
        took: Duration::from_millis(took_ms),
        polled: Duration::from_millis(took_ms / 2),
        acked,
    }
}

#[test]
fn the_warmup_ends_at_the_cycle_that_reaches_it() {
    let t = Instant::now();
    // Out of end order, as consumers on several shards report them.
    let mut cycles = vec![
        cycle(t, 300, 30, 100),
        cycle(t, 100, 100, 100),
        cycle(t, 200, 20, 100),
        cycle(t, 500, 50, 100),
    ];
    let mut m = measure(t, &mut cycles, 150);
    // 100 + 100 reaches 150 at 200 ms; the 300 and 500 ms cycles are measured.
    assert_eq!(m.polls, 2);
    assert!(
        (m.throughput - 200.0 / 0.3).abs() < 1e-6,
        "{}",
        m.throughput
    );
    let p = m.poll_ack.percentiles();
    assert_eq!((p.p50_us, p.max_us), (50_000, 50_000));
}

#[test]
fn no_warmup_measures_from_the_start() {
    let t = Instant::now();
    let mut cycles = vec![cycle(t, 500, 500, 1000)];
    let m = measure(t, &mut cycles, 0);
    assert_eq!(m.polls, 1);
    assert!((m.throughput - 2000.0).abs() < 1e-6);
}

#[test]
fn a_drain_that_never_passed_the_warmup_measures_nothing() {
    let t = Instant::now();
    let mut cycles = vec![cycle(t, 100, 100, 10)];
    let m = measure(t, &mut cycles, 50);
    assert_eq!(m.polls, 0);
    assert_eq!(m.throughput, 0.0);
}

#[test]
fn records_are_dealt_over_the_shards_in_turn() {
    assert_eq!(shard_seqs(0, 1, 3).collect::<Vec<_>>(), [0, 1, 2]);
    assert_eq!(shard_seqs(1, 3, 8).collect::<Vec<_>>(), [1, 4, 7]);
    let all: usize = (0..4).map(|s| shard_seqs(s, 4, 10).count()).sum();
    assert_eq!(all, 10);
}
