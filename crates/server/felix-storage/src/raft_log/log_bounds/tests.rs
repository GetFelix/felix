use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

use super::*;

const READS_EACH: u64 = 20_000;

/// Counts a reader as finished even when it panics, so the writer stops.
struct Finished(Arc<AtomicU64>);

impl Drop for Finished {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Release);
    }
}

/// Every update keeps `base + 1 == tail == tail_offset`, so a pair taken
/// from two updates breaks it.
#[test]
fn a_reader_never_sees_values_from_two_updates() {
    let bounds = Arc::new(LogBounds::new(0, 1, 1));
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let start = Arc::new(Barrier::new(4));
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let (bounds, stop, done, start) =
                (bounds.clone(), stop.clone(), done.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                let finished = Finished(done);
                for _ in 0..READS_EACH {
                    let (base, tail, offset) = bounds.read();
                    assert_eq!((base + 1, base + 1), (tail, offset), "torn read");
                }
                drop(finished);
                while !stop.load(Ordering::Relaxed) {
                    let (base, tail, offset) = bounds.read();
                    assert_eq!((base + 1, base + 1), (tail, offset), "torn read");
                }
            })
        })
        .collect();
    start.wait();
    let mut next = 1u64;
    while done.load(Ordering::Acquire) < 3 {
        bounds.set(next, next + 1, next + 1);
        next += 1;
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().unwrap();
    }
}

#[test]
fn single_fields_follow_the_last_update() {
    let bounds = LogBounds::new(2, 5, 5);
    bounds.set(3, 9, 9);
    assert_eq!((bounds.base(), bounds.tail()), (3, 9));
    assert_eq!(bounds.read(), (3, 9, 9));
}
