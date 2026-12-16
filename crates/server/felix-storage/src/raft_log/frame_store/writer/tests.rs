//! The writer's own state, without a log: pacing, the ceiling's budget, and
//! the frames an append builds.

use bytes::Bytes;

use super::*;
use crate::log::Epoch;

const MIB: u64 = 1 << 20;

fn record(payload: &'static str) -> AppendRecord {
    AppendRecord {
        payload: Bytes::from_static(payload.as_bytes()),
        timestamp_micros: 1,
        mark: RecordMark::None,
        publisher: None,
        headers: None,
    }
}

/// **A small sync measures no rate; a large one sets it, and later ones
/// fold in at a quarter's weight.** A small sync's time is mostly the
/// flush's fixed cost.
#[test]
fn syncs_measure_the_rate_and_small_ones_do_not_count() {
    let pacing = Pacing::new(FsyncMode::OnCommit, 0);
    pacing.synced(0, RATE_SAMPLE_BYTES - 1, Duration::from_millis(1));
    assert_eq!(pacing.rate(), 0.0);
    pacing.synced(0, 4 * MIB, Duration::from_secs(1));
    assert_eq!(pacing.rate(), (4 * MIB) as f64);
    pacing.synced(0, 8 * MIB, Duration::from_secs(1));
    assert_eq!(pacing.rate(), (5 * MIB) as f64);
    pacing.synced(0, 8 * MIB, Duration::ZERO);
    assert_eq!(pacing.rate(), (5 * MIB) as f64);
}

/// **Only a disk that falls behind its writes is paced.** The backlog must
/// also be half the ceiling's overshoot and take the measured rate longer
/// than [`ADMIT_LAG`] to sync.
#[test]
fn only_a_disk_behind_its_writes_is_paced() {
    let pacing = Pacing::new(FsyncMode::OnCommit, 8 * MIB);
    pacing.fix(MIB as f64, 0);
    pacing.note_written(6 * MIB);
    // No sync has fallen behind yet.
    assert!(!pacing.paced(0));

    // A sync that began at 2 MiB written covered 2 MiB while 4 MiB more
    // landed: behind.
    pacing.synced(2 * MIB, 2 * MIB, Duration::ZERO);
    assert!(pacing.paced(2 * MIB));
    // Under half the overshoot unsynced.
    assert!(!pacing.paced(3 * MIB));
    // Clears in under the lag at the measured rate.
    pacing.set_overshoot(0);
    pacing.fix(100.0 * MIB as f64, 0);
    assert!(!pacing.paced(2 * MIB));

    // A sync that outran its writes ends it.
    pacing.fix(MIB as f64, 0);
    pacing.set_overshoot(8 * MIB);
    pacing.synced(6 * MIB, MIB, Duration::ZERO);
    assert!(!pacing.paced(2 * MIB));
}

/// **A fixed backlog replaces the rule, and a log that syncs only when
/// asked is never paced.**
#[test]
fn a_fixed_backlog_paces_and_none_never_does() {
    let pacing = Pacing::new(FsyncMode::OnCommit, 0);
    pacing.fix(MIB as f64, 3 * MIB);
    pacing.note_written(4 * MIB);
    assert!(pacing.paced(MIB));
    assert!(!pacing.paced(2 * MIB));

    let none = Pacing::new(FsyncMode::None, 0);
    none.fix(MIB as f64, 1);
    none.note_written(4 * MIB);
    assert!(!none.paced(0));
    assert_eq!(none.admission(MIB, 0), Duration::ZERO);
}

/// **Each paced write waits its share after the one before it**, so
/// concurrent writes spread out; once the log catches up they go at once.
#[tokio::test(start_paused = true)]
async fn paced_writes_queue_their_shares() {
    let pacing = Pacing::new(FsyncMode::OnCommit, 0);
    pacing.fix(MIB as f64, 1);
    pacing.note_written(4 * MIB);
    assert_eq!(pacing.admission(MIB / 2, 0), Duration::from_millis(500));
    assert_eq!(pacing.admission(MIB / 2, 0), Duration::from_secs(1));
    tokio::time::advance(Duration::from_millis(250)).await;
    assert_eq!(pacing.admission(MIB / 4, 0), Duration::from_secs(1));

    pacing.caught_up();
    assert_eq!(pacing.admission(MIB / 4, 0), Duration::from_millis(250));
    assert_eq!(pacing.admission(MIB, 4 * MIB), Duration::ZERO);
    // A backlog cleared forgets the queue too.
    assert_eq!(pacing.admission(MIB / 4, 0), Duration::from_millis(250));
}

/// **A leader's appends share one budget per seal at the ceiling**, and a
/// new seal starts a new one. A wait charged to an old seal is dropped.
#[test]
fn the_ceiling_budget_is_per_seal() {
    const WAIT: Duration = Duration::from_millis(100);
    let ceiling = Ceiling::new();
    assert!(ceiling.is_leading());
    assert_eq!(
        ceiling.left(3),
        Duration::ZERO,
        "a leader waited by default"
    );
    ceiling.set_wait(WAIT);
    assert_eq!(ceiling.left(3), WAIT);
    ceiling.waited(3, Duration::from_millis(30));
    assert_eq!(ceiling.left(3), WAIT - Duration::from_millis(30));
    ceiling.waited(2, Duration::from_millis(30));
    assert_eq!(ceiling.left(3), WAIT - Duration::from_millis(30));
    ceiling.waited(3, WAIT);
    assert_eq!(ceiling.left(3), Duration::ZERO);

    assert_eq!(ceiling.left(4), WAIT);
    ceiling.set_wait(Duration::from_secs(1));
    assert_eq!(ceiling.left(4), Duration::from_secs(1));
    ceiling.set_leading(false);
    assert!(!ceiling.is_leading());
}

/// **Appends go past the ceiling only for the seal one passed it for.**
#[test]
fn the_ceiling_is_passed_for_one_seal() {
    let ceiling = Ceiling::new();
    assert!(!ceiling.is_passed(None));
    assert!(!ceiling.is_passed(Some(5)));
    ceiling.pass(5);
    assert!(ceiling.is_passed(Some(5)));
    assert!(!ceiling.is_passed(Some(6)));
    assert!(!ceiling.is_passed(None));
}

/// **Each frame starts where the one before it ends, under the writer whose
/// run covers its index.**
#[test]
fn frames_follow_each_other_under_their_writers() {
    let records = [record("a"), record("b"), record("c")];
    let writers = WrittenBy::Writers(vec![
        Epoch {
            generation: 2,
            start_offset: 0,
        },
        Epoch {
            generation: 3,
            start_offset: 11,
        },
    ]);
    let built = frames(&records, Index::new(10), (40, false), &writers).expect("frames");
    assert_eq!(
        built
            .iter()
            .map(|frame| (frame.index, frame.generation))
            .collect::<Vec<_>>(),
        [
            (Index::new(10), 2),
            (Index::new(11), 3),
            (Index::new(12), 3)
        ]
    );
    assert_eq!(built[0].base_offset, 40);
    for pair in built.windows(2) {
        let end = offset_after(pair[0].base_offset, pair[0].count(), pair[0].switched);
        assert_eq!(Some(pair[1].base_offset), end);
    }
}

/// **A frame log takes only records with their writers.**
#[test]
fn frames_refuse_records_without_their_writers() {
    let err = frames(&[record("a")], Index::ZERO, (0, false), &WrittenBy::Leader)
        .expect_err("no writers");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}
