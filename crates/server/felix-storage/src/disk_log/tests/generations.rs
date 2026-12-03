//! The generation that wrote each record. A Raft log's leader stamps the
//! generation it leads at, a copied batch keeps the generations it came
//! with, any other append is an unknown writer, and a record below the one
//! before it is refused, across a roll, a reopen and a truncation.

use super::*;
use crate::log::{Epoch, UNKNOWN_WRITER, WrittenBy};
use crate::segment::format::{decode_record, encode_record_at};
use crate::segment::{SEGMENT_HEADER_LEN, segment_file_name};

const LEADER: &str = "a";

fn open_log(dir: &TempDir) -> DiskLog {
    DiskLog::open(dir.path(), "t/ns/s/0", config(FsyncMode::OnCommit)).expect("open")
}

/// A log whose leader stamps its own appends.
fn open_raft_log(dir: &TempDir) -> DiskLog {
    let config = LogConfig {
        raft_log: true,
        ..config(FsyncMode::OnCommit)
    };
    DiskLog::open(dir.path(), "t/ns/s/0", config).expect("open")
}

/// The generation of every record in each segment.
fn generations(dir: &TempDir, log: &DiskLog) -> Vec<Vec<u64>> {
    log.segments()
        .iter()
        .map(|segment| {
            let bytes =
                std::fs::read(dir.path().join(segment_file_name(segment.id))).expect("read");
            let mut at = SEGMENT_HEADER_LEN as usize;
            let mut found = Vec::new();
            while let Ok((record, len)) = decode_record(&bytes[at..]) {
                found.push(record.header.generation);
                at += len as usize;
            }
            found
        })
        .collect()
}

/// The generation of every record, oldest first.
fn flat(dir: &TempDir, log: &DiskLog) -> Vec<u64> {
    generations(dir, log).into_iter().flatten().collect()
}

/// Make `generation` this log's leader: accepted, and recorded as starting at
/// the tail, as a leader does before it serves.
async fn lead(log: &DiskLog, generation: u64) {
    log.accept_generation(generation, Some(LEADER))
        .await
        .expect("accept");
    let tail = log.tail_offset().await.expect("tail");
    log.record_generation(generation, tail).expect("record");
    log.lead_at(generation);
}

/// A log holding one record of an unknown writer, at offset 0.
async fn stamping_log(log: DiskLog) -> DiskLog {
    log.append_at_generation_for_tests(&records(&["old"]), UNKNOWN_WRITER)
        .await
        .expect("append");
    log
}

/// The generation of every record from `start`, as a reader sees it.
async fn read_generations(log: &DiskLog, start: Offset) -> Vec<u64> {
    log.read_range(ReadRange {
        start,
        max_bytes: usize::MAX,
    })
    .await
    .expect("read")
    .records
    .into_iter()
    .map(|record| record.generation)
    .collect()
}

fn run(generation: u64, start_offset: Offset) -> Epoch {
    Epoch {
        generation,
        start_offset,
    }
}

fn names(from: usize, count: usize) -> Vec<AppendRecord> {
    let payloads: Vec<String> = (from..from + count).map(|n| format!("r{n}")).collect();
    let refs: Vec<&str> = payloads.iter().map(String::as_str).collect();
    records(&refs)
}

/// Copy `batch` in at `first` as `writers` wrote it.
async fn copy_in(
    log: &DiskLog,
    first: Offset,
    batch: &[AppendRecord],
    writers: WrittenBy,
) -> Result<()> {
    log.append_pending_at(first, batch.to_vec(), writers)
        .await
        .map(|written| assert!(written.is_some(), "the tail moved"))
}

/// Appending below the floor `floor` as a leader at `generation` is refused.
fn assert_below(error: Option<StorageError>, generation: u64, floor: u64) {
    match error {
        Some(StorageError::GenerationBelowFloor {
            generation: found,
            floor: held,
            ..
        }) => assert_eq!((found, held), (generation, floor)),
        other => panic!("expected GenerationBelowFloor, got {other:?}"),
    }
}

async fn reopen(dir: &TempDir, log: DiskLog) -> DiskLog {
    log.shutdown().await.expect("shutdown");
    drop(log);
    open_log(dir)
}

/// [`reopen`] as a Raft log, so appends keep their leader's generation.
async fn reopen_raft(dir: &TempDir, log: DiskLog) -> DiskLog {
    log.shutdown().await.expect("shutdown");
    drop(log);
    open_raft_log(dir)
}

/// Rewrite the first record of `segment` at `generation`, with its checksums
/// fitted, as a writer that ignored the floor would have.
fn restamp_first(dir: &TempDir, segment: u64, generation: u64) {
    restamp(dir, segment, 0, generation);
}

/// [`restamp_first`] for the `nth` record of `segment`.
fn restamp(dir: &TempDir, segment: u64, nth: usize, generation: u64) {
    let path = dir.path().join(segment_file_name(segment));
    let mut bytes = std::fs::read(&path).expect("read");
    let mut at = SEGMENT_HEADER_LEN as usize;
    for _ in 0..nth {
        at += decode_record(&bytes[at..]).expect("record").1 as usize;
    }
    let (record, len) = decode_record(&bytes[at..]).expect("record");
    let mut encoded = Vec::new();
    encode_record_at(
        &mut encoded,
        generation,
        record.header.offset,
        record.header.timestamp_micros,
        &record.payload,
        record.headers.as_deref(),
        record.publisher.as_deref(),
        &record.mark,
    );
    assert_eq!(encoded.len() as u64, len);
    bytes[at..at + encoded.len()].copy_from_slice(&encoded);
    std::fs::write(&path, bytes).expect("write");
}

/// A Raft log's leader stamps the generation it recorded as its own, and a
/// newer one takes effect from the next append. Any other log stamps its own
/// appends as an unknown writer, whoever leads it.
#[tokio::test]
async fn a_leader_stamps_the_generation_it_recorded() {
    let dir = tempdir().expect("dir");
    let log = stamping_log(open_raft_log(&dir)).await;
    lead(&log, 4).await;
    log.append(&records(&["a", "b"])).await.expect("append");
    lead(&log, 6).await;
    log.append(&records(&["c"])).await.expect("append");
    assert_eq!(flat(&dir, &log), [UNKNOWN_WRITER, 4, 4, 6]);

    let dir = tempdir().expect("dir");
    let log = open_log(&dir);
    lead(&log, 4).await;
    log.append(&records(&["a", "b"])).await.expect("append");
    assert_eq!(flat(&dir, &log), [UNKNOWN_WRITER; 2]);
}

/// A record written above the leader's generation (here by the test hook)
/// sets a floor that holds after a reopen: a leader below it is refused,
/// and one at it writes at its own generation. The floor comes from the
/// active segment's full scan.
#[tokio::test]
async fn the_floor_survives_a_reopen() {
    let dir = tempdir().expect("dir");
    let log = open_log(&dir);
    log.append_at_generation_for_tests(&records(&["a"]), 7)
        .await
        .expect("append");
    let log = reopen(&dir, log).await;
    assert_below(
        log.append_at_generation_for_tests(&records(&["b"]), 3)
            .await
            .err(),
        3,
        7,
    );
    assert_eq!(log.tail_offset().await.expect("tail"), 1);
    log.append_at_generation_for_tests(&records(&["b"]), 7)
        .await
        .expect("append");
    let log = reopen(&dir, log).await;
    assert_eq!(flat(&dir, &log), [7, 7]);
}

/// The floor follows the log onto a new segment, whether the roll is inline
/// (the segment is full) or in the background. A reopen with the active
/// segment empty takes it from the sealed one before.
#[tokio::test]
async fn the_floor_survives_a_roll() {
    let dir = tempdir().expect("dir");
    let log = open_raft_log(&dir);
    log.append_at_generation_for_tests(&records(&["a"]), 7)
        .await
        .expect("append");
    log.roll_now().await.expect("background roll");
    lead(&log, 4).await;
    assert_below(log.append(&records(&["b"])).await.err(), 4, 7);
    lead(&log, 7).await;
    log.append(&records(&["b"])).await.expect("append");
    for payload in ["c", "d", "e", "f", "h", "i"] {
        log.append(&records(&[payload])).await.expect("append");
    }
    log.roll_now().await.expect("background roll");
    let log = reopen_raft(&dir, log).await;
    // Copied from a generation below the floor, on the empty active segment.
    let tail = log.tail_offset().await.expect("tail");
    let below = copy_in(
        &log,
        tail,
        &names(0, 1),
        WrittenBy::Writers(vec![run(3, 0)]),
    )
    .await;
    assert!(matches!(
        below,
        Err(StorageError::GenerationBelowFloor { floor: 7, .. })
    ));
    // Leading is not kept across a reopen; a broker opens the shard to lead it.
    lead(&log, 7).await;
    log.append(&records(&["g"])).await.expect("append");
    let log = reopen_raft(&dir, log).await;
    let found = generations(&dir, &log);
    assert!(found.len() > 3, "never rolled inline: {found:?}");
    assert!(
        flat(&dir, &log).iter().all(|generation| *generation == 7),
        "{found:?}"
    );
}

/// A cut leaves the newest kept record's generation as the floor: inside the
/// active segment, at its base (the floor is the sealed segment's last), and
/// inside a sealed segment that becomes active again.
#[tokio::test]
async fn the_floor_survives_a_truncation() {
    let dir = tempdir().expect("dir");
    let log = open_log(&dir);
    log.append(&records(&["old"])).await.expect("append");
    // Offsets 1 and 2 at 5, then 3 and 4 at 9, all in one segment.
    log.append_at_generation_for_tests(&records(&["a", "b"]), 5)
        .await
        .expect("append");
    log.append_at_generation_for_tests(&records(&["c", "d"]), 9)
        .await
        .expect("append");

    // Inside the active segment, below the records at 9: the floor is 5.
    log.truncate(3).await.expect("truncate");
    assert_below(
        log.append_at_generation_for_tests(&records(&["e"]), 2)
            .await
            .err(),
        2,
        5,
    );
    log.append_at_generation_for_tests(&records(&["e"]), 5)
        .await
        .expect("append");
    let log = reopen(&dir, log).await;
    assert_eq!(flat(&dir, &log), [UNKNOWN_WRITER, 5, 5, 5]);

    // At the active segment's base, which drops that segment: the floor
    // comes from the full scan of the one before it.
    log.roll_now().await.expect("roll");
    log.append_at_generation_for_tests(&records(&["f"]), 9)
        .await
        .expect("append");
    let base = log.segments().last().expect("active").base_offset;
    log.truncate(base).await.expect("truncate");
    let tail = log.tail_offset().await.expect("tail");
    let below = copy_in(
        &log,
        tail,
        &names(0, 1),
        WrittenBy::Writers(vec![run(4, 0)]),
    )
    .await;
    assert!(matches!(
        below,
        Err(StorageError::GenerationBelowFloor { floor: 5, .. })
    ));
    log.append_at_generation_for_tests(&records(&["g"]), 5)
        .await
        .expect("append");
    let log = reopen(&dir, log).await;
    assert_eq!(flat(&dir, &log).last(), Some(&5));

    // Inside a sealed segment, which becomes the active one again.
    log.roll_now().await.expect("roll");
    log.append_at_generation_for_tests(&records(&["h"]), 9)
        .await
        .expect("append");
    log.truncate(2).await.expect("truncate");
    let tail = log.tail_offset().await.expect("tail");
    let below = copy_in(
        &log,
        tail,
        &names(0, 1),
        WrittenBy::Writers(vec![run(4, 0)]),
    )
    .await;
    assert!(matches!(
        below,
        Err(StorageError::GenerationBelowFloor { floor: 5, .. })
    ));
    // The cut dropped the record of where 5 began.
    log.append_at_generation_for_tests(&records(&["i"]), 5)
        .await
        .expect("append");
    let log = reopen(&dir, log).await;
    assert_eq!(flat(&dir, &log), [UNKNOWN_WRITER, 5, 5]);
    assert_eq!(read_all(&log, 0).await, ["old", "a", "i"]);
}

/// Each segment's scan checks generations inside it; the open also checks
/// them across segments. A segment starting below the one before it is
/// damage, whether it is sealed or active.
#[tokio::test]
async fn a_generation_falling_across_segments_refuses_the_open() {
    for damaged in [1, 2] {
        let dir = tempdir().expect("dir");
        let log = open_log(&dir);
        for _ in 0..3 {
            log.append_at_generation_for_tests(&records(&["a", "b"]), 9)
                .await
                .expect("append");
            log.roll_now().await.expect("roll");
        }
        log.append_at_generation_for_tests(&records(&["c"]), 9)
            .await
            .expect("append");
        let segments = log.segments();
        log.shutdown().await.expect("shutdown");
        drop(log);
        // The second segment is sealed; the last one is active.
        let segment = if damaged == 1 {
            segments[1].id
        } else {
            segments.last().expect("active").id
        };
        restamp_first(&dir, segment, 3);
        let refused = DiskLog::open(dir.path(), "t/ns/s/0", config(FsyncMode::OnCommit))
            .expect_err("a falling generation opened");
        assert!(
            matches!(
                &refused,
                StorageError::Corruption(corruption) if matches!(
                    corruption.kind,
                    crate::CorruptionKind::GenerationFell { previous: 9, found: 3 }
                )
            ),
            "segment {segment}: {refused}"
        );
    }
}

/// A sealed segment of unknown writers opens from its index like any other,
/// without a walk of the whole segment (which would see the damaged first
/// record below), and a generation falling across it is still refused.
#[tokio::test]
async fn a_sealed_segment_of_unknown_writers_is_not_walked_on_open() {
    let dir = tempdir().expect("dir");
    let log = open_log(&dir);
    log.append_at_generation_for_tests(&records(&["a"]), 9)
        .await
        .expect("append");
    log.roll_now().await.expect("roll");
    log.append_at_generation_for_tests(&records(&["b", "c", "d"]), UNKNOWN_WRITER)
        .await
        .expect("append");
    let unknown = log.segments().last().expect("active").id;
    log.roll_now().await.expect("roll");
    log.append_at_generation_for_tests(&records(&["e"]), 9)
        .await
        .expect("append");
    let active = log.segments().last().expect("active").id;
    log.shutdown().await.expect("shutdown");
    drop(log);

    // Damage the first record. The index spacing puts it outside the last
    // index interval, so only a walk of the segment would read it.
    let path = dir.path().join(segment_file_name(unknown));
    let mut bytes = std::fs::read(&path).expect("read");
    let at = SEGMENT_HEADER_LEN as usize;
    let (_, len) = decode_record(&bytes[at..]).expect("record");
    bytes[at + len as usize - 1] ^= 0xff;
    std::fs::write(&path, bytes).expect("write");
    let log = open_log(&dir);
    log.shutdown().await.expect("shutdown");
    drop(log);

    restamp_first(&dir, active, 3);
    let refused = DiskLog::open(dir.path(), "t/ns/s/0", config(FsyncMode::OnCommit))
        .expect_err("a falling generation opened");
    assert!(
        matches!(
            &refused,
            StorageError::Corruption(corruption) if matches!(
                corruption.kind,
                crate::CorruptionKind::GenerationFell { previous: 9, found: 3 }
            )
        ),
        "{refused}"
    );
}

/// A sealed segment's last known generation is the floor even when unknown
/// records fill its last index interval, and the verdict does not depend on
/// the derived files beside it: without them, or damaged, the open walks
/// the segment once and writes them again.
#[tokio::test]
async fn the_floor_is_the_last_known_generation_of_a_sealed_segment() {
    let dir = tempdir().expect("dir");
    let log = open_log(&dir);
    for generation in [9, 10] {
        log.append_at_generation_for_tests(&records(&["k"]), generation)
            .await
            .expect("append");
    }
    log.append_at_generation_for_tests(&names(0, 4), UNKNOWN_WRITER)
        .await
        .expect("append");
    let sealed = log.segments().last().expect("active").id;
    log.roll_now().await.expect("roll");
    log.shutdown().await.expect("shutdown");
    drop(log);
    let known = dir
        .path()
        .join(crate::segment::known::known_file_name(sealed));
    let index = dir.path().join(crate::segment::index_file_name(sealed));
    for damage in ["none", "known missing", "known damaged", "index missing"] {
        match damage {
            "known missing" => std::fs::remove_file(&known).expect("remove"),
            "known damaged" => {
                let mut bytes = std::fs::read(&known).expect("read");
                bytes[12] ^= 1;
                std::fs::write(&known, bytes).expect("write");
            }
            "index missing" => std::fs::remove_file(&index).expect("remove"),
            _ => {}
        }
        let log = open_log(&dir);
        let refused = log
            .append_at_generation_for_tests(&records(&["x"]), 9)
            .await
            .err();
        assert_below(refused, 9, 10);
        log.shutdown().await.expect("shutdown");
        drop(log);
        assert!(known.exists(), "{damage}: written again");
    }
}

/// The cross-segment check uses a sealed segment's first known generation,
/// even behind an unknown first record, whether or not the file naming it
/// is still beside the segment.
#[tokio::test]
async fn a_generation_falling_behind_an_unknown_first_record_refuses_the_open() {
    for remove_known in [false, true] {
        let dir = tempdir().expect("dir");
        let log = open_log(&dir);
        log.append_at_generation_for_tests(&records(&["a"]), 9)
            .await
            .expect("append");
        log.roll_now().await.expect("roll");
        log.append_at_generation_for_tests(&records(&["u"]), UNKNOWN_WRITER)
            .await
            .expect("append");
        for generation in [9, 9, 10] {
            log.append_at_generation_for_tests(&records(&["k"]), generation)
                .await
                .expect("append");
        }
        let segment = log.segments().last().expect("active").id;
        log.roll_now().await.expect("roll");
        log.append_at_generation_for_tests(&records(&["z"]), 10)
            .await
            .expect("append");
        log.shutdown().await.expect("shutdown");
        drop(log);

        restamp(&dir, segment, 1, 7);
        if remove_known {
            std::fs::remove_file(
                dir.path()
                    .join(crate::segment::known::known_file_name(segment)),
            )
            .expect("remove");
        }
        let refused = DiskLog::open(dir.path(), "t/ns/s/0", config(FsyncMode::OnCommit))
            .expect_err("a falling generation opened");
        assert!(
            matches!(
                &refused,
                StorageError::Corruption(corruption) if matches!(
                    corruption.kind,
                    crate::CorruptionKind::GenerationFell { previous: 9, found: 7 }
                )
            ),
            "{refused}"
        );
    }
}

/// A committed vote is saved in ballot format v2.
#[tokio::test]
async fn a_committed_vote_is_saved_in_ballot_format_v2() {
    let dir = tempdir().expect("dir");
    let log = open_log(&dir);
    log.accept_generation(2, Some(LEADER))
        .await
        .expect("accept");
    assert_eq!(
        log.commit_vote(2, LEADER).await.expect("commit"),
        GenerationCheck::Current
    );
    assert!(log.accepted_vote_committed());
    let ballot = std::fs::read(dir.path().join("ballot")).expect("ballot");
    assert_eq!(u16::from_be_bytes([ballot[4], ballot[5]]), 2);
}

/// Random appends, new leaders, writes above the leader's generation, rolls, cuts
/// and reopens. After each reopen the log opens, holds what it acknowledged,
/// and its generations never fall.
#[tokio::test]
async fn random_rolls_cuts_and_reopens_keep_generations_from_falling() {
    use crate::io::writeback::SplitMix64;
    for seed in 0..64 {
        let mut rng = SplitMix64::new(seed);
        let dir = tempdir().expect("dir");
        let mut log = open_log(&dir);
        let mut accepted = 0;
        let mut highest = 0;
        let mut expected: Vec<String> = Vec::new();
        for step in 0..40 {
            let payload = format!("{seed}-{step}");
            match rng.below(8) {
                0 => {
                    accepted = accepted.max(highest) + 1 + rng.below(3);
                }
                1 => {
                    // Above anything written so far, so never below the floor.
                    highest = highest.max(accepted) + 1 + rng.below(3);
                    let above = highest;
                    log.append_at_generation_for_tests(&records(&[&payload]), above)
                        .await
                        .expect("append above");
                    expected.push(payload);
                }
                2 => {
                    log.roll_now().await.expect("roll");
                }
                3 if !expected.is_empty() => {
                    let keep = rng.below(expected.len() as u64 + 1) as usize;
                    log.truncate(keep as u64).await.expect("truncate");
                    expected.truncate(keep);
                }
                4 => {
                    log = reopen(&dir, log).await;
                }
                _ => {
                    // A write above leaves a floor over the accepted one.
                    accepted = accepted.max(highest);
                    log.append_at_generation_for_tests(&records(&[&payload]), accepted)
                        .await
                        .expect("append");
                    expected.push(payload);
                }
            }
        }
        let log = reopen(&dir, log).await;
        assert_eq!(read_all(&log, 0).await, expected, "seed {seed}");
        let found = flat(&dir, &log);
        let stamped: Vec<u64> = found
            .iter()
            .copied()
            .filter(|generation| *generation != UNKNOWN_WRITER)
            .collect();
        assert!(
            stamped.windows(2).all(|pair| pair[0] <= pair[1]),
            "seed {seed}: {found:?}"
        );
        log.shutdown().await.expect("shutdown");
    }
}

/// A follower stamps a copied record with the generation that wrote it, not
/// the one it has accepted since, whatever its history says.
#[tokio::test]
async fn a_copied_batch_keeps_the_generations_that_wrote_it() {
    let dir = tempdir().expect("dir");
    let log = stamping_log(open_log(&dir)).await;
    log.accept_generation(4, None).await.expect("accept");
    log.record_generation(4, 1).expect("record");
    copy_in(&log, 1, &names(0, 5), WrittenBy::Writers(vec![run(3, 1)]))
        .await
        .expect("copy");
    assert_eq!(read_generations(&log, 1).await, [3; 5]);

    // Two runs in one batch at 6..10: 6..8 at 3, then 9 and 10 at 4.
    let runs = WrittenBy::Writers(vec![run(3, 6), run(4, 9)]);
    copy_in(&log, 6, &names(5, 5), runs).await.expect("copy");
    assert_eq!(read_generations(&log, 6).await, [3, 3, 3, 4, 4]);

    // Records held at 3, then more arrive after this log accepted 4, with
    // runs that start before the batch: the stamps a leader at 3 would write.
    let follower = tempdir().expect("dir");
    let f = stamping_log(open_log(&follower)).await;
    f.accept_generation(3, None).await.expect("accept");
    copy_in(&f, 1, &names(0, 5), WrittenBy::Writers(vec![run(3, 0)]))
        .await
        .expect("copy");
    f.accept_generation(4, None).await.expect("accept");
    copy_in(&f, 6, &names(5, 6), WrittenBy::Writers(vec![run(3, 0)]))
        .await
        .expect("copy");

    let leader = tempdir().expect("dir");
    let l = stamping_log(open_log(&leader)).await;
    l.append_at_generation_for_tests(&names(0, 11), 3)
        .await
        .expect("append");
    let from_follower = read_generations(&f, 1).await;
    assert_eq!(from_follower, [3; 11]);
    assert_eq!(from_follower, read_generations(&l, 1).await);
}

/// A copied record below the generation of the one before it is refused, and
/// nothing is written.
#[tokio::test]
async fn a_copied_record_below_the_floor_is_refused() {
    let dir = tempdir().expect("dir");
    let log = stamping_log(open_log(&dir)).await;
    log.append_at_generation_for_tests(&names(0, 2), 5)
        .await
        .expect("append");
    let refused = copy_in(&log, 3, &names(2, 2), WrittenBy::Writers(vec![run(3, 3)])).await;
    assert!(matches!(
        refused,
        Err(StorageError::GenerationBelowFloor {
            offset: 3,
            generation: 3,
            floor: 5
        })
    ));
    assert_eq!(log.tail_offset().await.expect("tail"), 3);
    assert_eq!(read_generations(&log, 1).await, [5, 5]);
}

/// A Raft log will not take a batch whose writers nobody named. Any other
/// log keeps it as written by an unknown writer.
#[tokio::test]
async fn only_a_raft_log_refuses_a_batch_that_names_no_writer() {
    let dir = tempdir().expect("dir");
    let log = stamping_log(open_raft_log(&dir)).await;
    lead(&log, 3).await;
    let refused = copy_in(&log, 1, &names(0, 2), WrittenBy::Unknown).await;
    assert!(matches!(refused, Err(StorageError::WriterUnknown(_))));
    assert_eq!(log.tail_offset().await.expect("tail"), 1);

    let dir = tempdir().expect("dir");
    let log = open_log(&dir);
    lead(&log, 3).await;
    copy_in(&log, 0, &names(0, 2), WrittenBy::Unknown)
        .await
        .expect("an unknown writer");
    assert_eq!(read_generations(&log, 0).await, [UNKNOWN_WRITER; 2]);
}

/// A leader stamps only the generation it leads at. Once its log accepts a
/// newer one from a fence, that generation belongs to another leader, even
/// after this log's history takes the new leader's labels: L leads 3, takes
/// N's fence at 4 and N's batch written at 4, and its own in-flight append is
/// refused rather than stamped 4.
#[tokio::test]
async fn a_deposed_leader_is_refused_even_with_the_new_leaders_labels() {
    let dir = tempdir().expect("dir");
    let log = stamping_log(open_raft_log(&dir)).await;
    lead(&log, 3).await;
    log.append(&names(0, 1)).await.expect("append");

    log.accept_generation(4, Some("n")).await.expect("accept");
    let refused = log.append(&names(1, 1)).await.err();
    assert!(matches!(refused, Some(StorageError::WriterUnknown(_))));

    log.record_generation(4, 2).expect("label");
    copy_in(&log, 2, &names(1, 1), WrittenBy::Writers(vec![run(4, 2)]))
        .await
        .expect("copy");
    let refused = log.append(&names(2, 1)).await.err();
    assert!(matches!(refused, Some(StorageError::WriterUnknown(_))));
    assert_eq!(log.tail_offset().await.expect("tail"), 3);
    assert_eq!(flat(&dir, &log), [UNKNOWN_WRITER, 3, 4]);

    // Leading again, at a newer generation, stamps that one.
    lead(&log, 5).await;
    log.append(&names(2, 1)).await.expect("append");
    assert_eq!(flat(&dir, &log), [UNKNOWN_WRITER, 3, 4, 5]);
}

/// A record read back carries its generation, before and after a reopen.
#[tokio::test]
async fn read_back_carries_each_records_generation() {
    let dir = tempdir().expect("dir");
    let log = stamping_log(open_log(&dir)).await;
    log.append_at_generation_for_tests(&records(&["new"]), 2)
        .await
        .expect("append");
    assert_eq!(read_generations(&log, 0).await, [UNKNOWN_WRITER, 2]);
    let log = reopen(&dir, log).await;
    assert_eq!(read_generations(&log, 0).await, [UNKNOWN_WRITER, 2]);
}

/// Runs that do not cover the batch in order are refused, nothing written.
#[tokio::test]
async fn malformed_runs_are_refused() {
    let dir = tempdir().expect("dir");
    let log = stamping_log(open_log(&dir)).await;
    log.append_at_generation_for_tests(&names(0, 2), 3)
        .await
        .expect("append");
    let cases: [Vec<Epoch>; 3] = [vec![], vec![run(3, 6)], vec![run(4, 3), run(3, 4)]];
    for runs in cases {
        let refused = copy_in(&log, 3, &names(2, 2), WrittenBy::Writers(runs.clone())).await;
        assert!(
            matches!(refused, Err(StorageError::WriterUnknown(_))),
            "{runs:?}"
        );
        assert_eq!(log.tail_offset().await.expect("tail"), 3, "{runs:?}");
    }
}

/// A leader's append is stamped only once the history records where its
/// generation starts, at or below the append. Between taking the generation
/// and recording its start, an append admitted under the old one would land
/// below that start yet carry the new stamp, so it is refused.
#[tokio::test]
async fn a_leader_is_refused_until_its_start_is_recorded() {
    let dir = tempdir().expect("dir");
    let log = stamping_log(open_raft_log(&dir)).await;
    lead(&log, 3).await;
    log.append(&names(0, 1)).await.expect("append");

    log.accept_generation(5, Some(LEADER))
        .await
        .expect("accept");
    log.lead_at(5);
    let refused = log.append(&names(1, 1)).await.err();
    assert!(matches!(refused, Some(StorageError::WriterUnknown(_))));

    // Recorded past the tail: an append at the tail would sit below it.
    log.record_generation(5, 3).expect("record");
    let refused = log.append(&names(1, 1)).await.err();
    assert!(matches!(refused, Some(StorageError::WriterUnknown(_))));
    assert_eq!(log.tail_offset().await.expect("tail"), 2);
    assert_eq!(flat(&dir, &log), [UNKNOWN_WRITER, 3]);
}

/// A record whose writer the sender did not know is stamped
/// [`UNKNOWN_WRITER`]. It passes under any floor and leaves the floor where
/// it was, after a roll, a reopen (the unknown records at a sealed segment's
/// ends hide its known ones from a resume scan) and a cut just past one.
#[tokio::test]
async fn unknown_writers_leave_the_floor_where_it_was() {
    let dir = tempdir().expect("dir");
    let log = stamping_log(open_log(&dir)).await;
    let unknown = || WrittenBy::Writers(vec![run(UNKNOWN_WRITER, 0)]);
    copy_in(&log, 1, &names(0, 1), unknown())
        .await
        .expect("copy");
    copy_in(&log, 2, &names(1, 1), WrittenBy::Writers(vec![run(5, 2)]))
        .await
        .expect("copy");
    copy_in(&log, 3, &names(2, 2), unknown())
        .await
        .expect("copy");
    let below = || WrittenBy::Writers(vec![run(4, 0)]);
    let refused = copy_in(&log, 5, &names(4, 1), below()).await.err();
    assert_below(refused, 4, 5);

    log.roll_now().await.expect("roll");
    let log = reopen(&dir, log).await;
    let refused = copy_in(&log, 5, &names(4, 1), below()).await.err();
    assert_below(refused, 4, 5);
    assert_eq!(read_generations(&log, 1).await, [0, 5, 0, 0]);

    // A cut that leaves an unknown writer newest finds the known one before.
    log.roll_now().await.expect("roll");
    copy_in(&log, 5, &names(4, 1), unknown())
        .await
        .expect("copy");
    copy_in(&log, 6, &names(5, 1), WrittenBy::Writers(vec![run(8, 6)]))
        .await
        .expect("copy");
    log.truncate(6).await.expect("truncate");
    let refused = copy_in(&log, 6, &names(5, 1), below()).await.err();
    assert_below(refused, 4, 5);
    copy_in(&log, 6, &names(5, 1), WrittenBy::Writers(vec![run(6, 6)]))
        .await
        .expect("at or above the floor");
    let log = reopen(&dir, log).await;
    assert_eq!(read_generations(&log, 1).await, [0, 5, 0, 0, 0, 6]);
}
