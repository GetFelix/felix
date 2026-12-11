use crate::log::Index;
use bytes::Bytes;
use tempfile::tempdir;

use super::*;
use crate::log::LogConfig;

fn log() -> (tempfile::TempDir, DiskLog) {
    let dir = tempdir().expect("dir");
    let config = LogConfig {
        raft_log: true,
        preallocate_segments: false,
        ..LogConfig::default()
    };
    let log = DiskLog::open(dir.path(), "t/ns/raft/0", config).expect("open");
    (dir, log)
}

fn batch() -> Batch {
    Batch {
        first: Index::new(0),
        records: vec![AppendRecord {
            payload: Bytes::from_static(b"entry"),
            timestamp_micros: 1_700_000_000,
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        }],
        writers: vec![Epoch {
            generation: 1,
            start_offset: 0,
        }],
        bytes: 0,
    }
}

/// A refused write's backoff is counted as backoff, not as time the
/// caller's thread left the answer unpolled.
#[tokio::test]
async fn a_retried_write_counts_its_backoff_apart() {
    let (_dir, log) = log();
    let (stopping, _) = tokio::sync::watch::channel(false);
    log.fail_next_append();
    let clock = Arc::new(WriteClock::default());
    let mut backed_off = Duration::ZERO;
    let began = std::time::Instant::now();
    let written = write_until_taken(&log, "t", &stopping, &mut batch(), &clock, &mut backed_off)
        .await
        .expect("written after a retry");
    assert!(written.is_some());
    let times = super::super::slow::WriteTimes::of(began.elapsed(), &clock, backed_off);
    assert!(
        times.backed_off >= Duration::from_millis(10),
        "the retry slept {:?}",
        times.backed_off
    );
    assert!(
        times.polled_late() < Duration::from_millis(5),
        "the backoff read as an unpolled answer: {times:?}"
    );
}

/// **An append whose stored offsets differ from those its entries were
/// decided at fails.** A store that counts an entry's offsets one way and
/// writes them another would decide conditionals apart from its peers.
#[test]
fn an_append_the_store_counts_differently_fails() {
    check_decided("t", Index::new(11), 7, 7).expect("the offsets agree");
    let err = check_decided("t", Index::new(11), 8, 7)
        .expect_err("an append decided at offsets the store did not take");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(err.to_string().contains("decided up to 7"), "{err}");
}
