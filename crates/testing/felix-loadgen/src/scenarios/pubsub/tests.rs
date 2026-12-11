use std::time::Duration;

use super::batch_interval;

#[test]
fn a_rate_spaces_batches_by_their_size() {
    assert_eq!(batch_interval(40_000, 16), Duration::from_micros(400));
    assert_eq!(batch_interval(1_000, 1), Duration::from_millis(1));
}

#[test]
fn a_zero_batch_or_rate_never_divides_by_zero() {
    assert_eq!(batch_interval(0, 0), Duration::from_secs(1));
}
