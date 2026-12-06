use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;

/// Every update keeps `base + 1 == tail == tail_offset`, so a pair taken
/// from two updates breaks it.
#[test]
fn a_reader_never_sees_values_from_two_updates() {
    let bounds = Arc::new(LogBounds::new(0, 1, 1));
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let (bounds, stop) = (bounds.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut reads = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let (base, tail, offset) = read(&bounds);
                    assert_eq!((base + 1, base + 1), (tail, offset), "torn read");
                    reads += 1;
                }
                reads
            })
        })
        .collect();
    for next in 1..300_000u64 {
        bounds.set(next, next + 1, next + 1);
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.join().unwrap() > 0);
    }
}

fn read(bounds: &LogBounds) -> (u64, u64, Offset) {
    bounds.read()
}

#[test]
fn single_fields_follow_the_last_update() {
    let bounds = LogBounds::new(2, 5, 5);
    bounds.set(3, 9, 9);
    assert_eq!((bounds.base(), bounds.tail()), (3, 9));
    assert_eq!(bounds.read(), (3, 9, 9));
}
