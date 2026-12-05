//! The lifecycle's own open path counts every durable shard it opens, so a
//! cluster run can show the counter never moves (#3362).

use std::sync::{Arc, Mutex};

use ::metrics::{
    Counter, CounterFn, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
    with_local_recorder,
};

use super::in_memory::{broker, store};
use super::*;

/// Increments of the durable-open counter, one entry per increment holding its
/// `kind` label.
#[derive(Default)]
struct Opens(Arc<Mutex<Vec<String>>>);

struct Seen(Arc<Mutex<Vec<String>>>, String);

impl CounterFn for Seen {
    fn increment(&self, value: u64) {
        for _ in 0..value {
            self.0.lock().expect("opens").push(self.1.clone());
        }
    }
    fn absolute(&self, _: u64) {}
}

impl Recorder for Opens {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        if key.name() != mm::DURABLE_OPENS_TOTAL {
            return Counter::noop();
        }
        let kind = key
            .labels()
            .find(|label| label.key() == "kind")
            .map(|label| label.value().to_string())
            .unwrap_or_default();
        Counter::from_arc(Arc::new(Seen(Arc::clone(&self.0), kind)))
    }
    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }
    fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

/// Place shard 0 of `orders` on a store, and return what the counter saw.
fn opens_when_placing(durable: bool) -> Vec<String> {
    let recorder = Opens::default();
    with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(async {
                let dir = tempfile::tempdir().expect("tempdir");
                let broker = broker(dir.path(), durable).await;
                let store = store(&broker);
                store.open(&key(0), 1, 0).await.expect("open");
            });
    });
    recorder.0.lock().expect("opens").clone()
}

#[test]
fn opening_a_durable_stream_shard_is_counted() {
    assert_eq!(opens_when_placing(true), ["stream"]);
}

#[test]
fn an_in_memory_stream_shard_is_not() {
    assert!(opens_when_placing(false).is_empty());
}
