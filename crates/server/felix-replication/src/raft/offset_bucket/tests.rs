use super::*;

fn millis(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// **A new leader's bucket starts in debt by `DEBT`**, so its first
/// publish waits until that is paid back: a predecessor may have left it
/// unpaid. Starting empty would forgive it at every leader change.
#[test]
fn a_new_leader_pays_back_the_debt_first() {
    let now = Instant::now();
    let mut bucket = OffsetBucket::new(now);
    let wait = bucket.wait(3, 1, now).expect("in debt");
    let debt_time = Duration::from_nanos((DEBT + 1) * 1_000_000 / OFFSETS_PER_MILLI);
    assert!(wait >= debt_time, "{wait:?}");
    assert_eq!(bucket.wait(3, 1, now + wait), None);
    bucket.take(1);
    // A later term starts again in debt, though the bucket was paid.
    assert!(bucket.wait(4, 1, now + wait).is_some());
}

/// The bucket fills at the rate and no further than its capacity.
#[test]
fn it_fills_at_the_rate_up_to_its_capacity() {
    let now = Instant::now();
    let mut bucket = OffsetBucket::new(now);
    let _ = bucket.wait(1, 1, now);
    let _ = bucket.wait(1, 1, now + millis(10));
    assert_eq!(
        bucket.tokens(),
        10 * i128::from(OFFSETS_PER_MILLI) - i128::from(DEBT)
    );
    let _ = bucket.wait(1, 1, now + millis(10_000));
    assert_eq!(bucket.tokens(), i128::from(CAPACITY));
}

/// Over any span, a leader gives out at most the rate times the span plus
/// the capacity and one debt: takes of every size, back to back, never get
/// past that, and the bucket never sinks below `-DEBT`.
#[test]
fn takes_never_outrun_the_rate_plus_the_burst() {
    let start = Instant::now();
    let mut bucket = OffsetBucket::new(start);
    let mut now = start;
    let mut given: u64 = 0;
    let sizes = [1, 7, DEBT, DEBT + 1, 100_000, 1_677_721, 3, CAPACITY];
    for round in 0..64 {
        let count = sizes[round % sizes.len()];
        if let Some(wait) = bucket.wait(9, count, now) {
            now += wait;
            assert_eq!(bucket.wait(9, count, now), None);
        }
        bucket.take(count);
        given += count;
        assert!(bucket.tokens() >= -i128::from(DEBT), "round {round}");
        let elapsed = now.duration_since(start).as_nanos();
        let allowed =
            elapsed * u128::from(OFFSETS_PER_MILLI) / NANOS_PER_MILLI + u128::from(CAPACITY + DEBT);
        assert!(
            u128::from(given) <= allowed,
            "round {round}: {given} > {allowed}"
        );
    }
}

/// A large take waits until the bucket covers all of it past `DEBT`, not
/// only until it is positive, so it leaves no more debt than a small one.
#[test]
fn a_large_take_waits_for_all_but_the_debt() {
    let now = Instant::now();
    let mut bucket = OffsetBucket::new(now);
    let later = now + millis(1_000);
    let _ = bucket.wait(1, 1, now);
    assert_eq!(bucket.wait(1, 1, later), None);
    bucket.take(DEBT);
    assert!(bucket.tokens() > 0);
    let wait = bucket.wait(1, CAPACITY + DEBT, later).expect("waits");
    assert_eq!(bucket.wait(1, CAPACITY + DEBT, later + wait), None);
    bucket.take(CAPACITY + DEBT);
    assert_eq!(bucket.tokens(), -i128::from(DEBT));
}

/// **A batch entry takes an offset per record it holds**, so a leader
/// that packs publishes is held to the same rate as one that does not.
/// Trims, group writes and the marker take none.
#[test]
fn a_batch_entry_takes_its_records_from_the_bucket() {
    let record = |packed| {
        let mut command = Command::offset_rule_marker();
        command.offset_rule = false;
        command.packed = packed;
        command
    };
    let mut group = record(0);
    group.group = true;
    let commands = [record(0), record(3), group, Command::offset_rule_marker()];
    assert_eq!(offsets_taken(&commands), 4);
}
