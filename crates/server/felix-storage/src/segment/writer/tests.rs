use bytes::Bytes;
use tempfile::{TempDir, tempdir};

use super::*;
use crate::log::RecordMark;
use crate::segment::format::crc32;
use crate::segment::format::{MAX_PAYLOAD_BYTES, SEGMENT_HEADER_LEN};
use crate::segment::{ScanOutcome, ScanStart, index_file_name, scan_segment};

fn record(payload: &str) -> AppendRecord {
    AppendRecord {
        payload: Bytes::copy_from_slice(payload.as_bytes()),
        timestamp_micros: 42,
        mark: Default::default(),
        publisher: None,
        headers: None,
    }
}

fn new_writer(dir: &TempDir, base: Offset) -> SegmentWriter {
    SegmentWriter::create(dir.path(), 0, base, 1, 0, 4096).expect("create")
}

fn scan(dir: &TempDir) -> ScanOutcome {
    scan_segment(
        &dir.path().join(segment_file_name(0)),
        0,
        "t/ns/s/0",
        4096,
        ScanStart::Full,
        true,
    )
    .expect("scan")
}

#[test]
fn a_fresh_segment_holds_only_its_header() {
    let dir = tempdir().expect("dir");
    let writer = new_writer(&dir, 0);
    assert_eq!(writer.size_bytes(), SEGMENT_HEADER_LEN);
    assert_eq!(writer.next_offset(), 0);
    assert_eq!(writer.record_count(), 0);
    assert!(writer.is_synced());
    assert_eq!(scan(&dir).record_count, 0);
}

#[test]
fn appends_assign_consecutive_offsets() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 100);

    let (first, last) = writer
        .append(&[record("a"), record("b"), record("c")])
        .expect("append");
    assert_eq!((first, last), (100, 102));

    let (first, last) = writer.append(&[record("d")]).expect("append");
    assert_eq!((first, last), (103, 103));
    assert_eq!(writer.next_offset(), 104);
    assert_eq!(writer.record_count(), 4);
}

#[test]
fn appended_records_read_back_in_order() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer
        .append(&[record("first"), record("second")])
        .expect("append");
    writer.sync().expect("sync");

    let outcome = scan(&dir);
    assert_eq!(outcome.record_count, 2);
    assert_eq!(outcome.next_offset, 2);
    assert!(outcome.torn_tail.is_none());
}

#[test]
fn sync_state_tracks_written_versus_durable_bytes() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    assert_eq!(writer.unsynced_bytes(), 0);

    writer.append(&[record("payload")]).expect("append");
    assert!(!writer.is_synced());
    assert_eq!(
        writer.unsynced_bytes(),
        crate::segment::format::RECORD_HEADER_LEN + 7
    );

    writer.sync().expect("sync");
    assert!(writer.is_synced());
    assert_eq!(writer.unsynced_bytes(), 0);

    // Syncing again with nothing pending is a no-op, not an error.
    writer.sync().expect("resync");
}

#[test]
fn projected_size_predicts_the_post_append_size() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    let batch = [record("aaaa"), record("bb")];
    let projected = writer.projected_size(&batch);
    writer.append(&batch).expect("append");
    assert_eq!(writer.size_bytes(), projected);
}

#[test]
fn empty_payloads_are_valid_records() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("")]).expect("append");
    writer.sync().expect("sync");
    assert_eq!(scan(&dir).record_count, 1);
}

#[test]
fn an_oversized_payload_is_rejected_without_writing() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    let before = writer.size_bytes();
    let huge = AppendRecord {
        payload: Bytes::from(vec![0u8; MAX_PAYLOAD_BYTES as usize + 1]),
        timestamp_micros: 0,
        mark: Default::default(),
        publisher: None,
        headers: None,
    };
    assert!(matches!(
        writer.append(&[huge]).expect_err("oversized"),
        StorageError::Unsupported(_)
    ));
    assert_eq!(writer.size_bytes(), before);
    assert_eq!(writer.next_offset(), 0);
}

#[test]
fn a_rejected_batch_leaves_no_partial_records() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    let batch = vec![
        record("fine"),
        AppendRecord {
            payload: Bytes::from(vec![0u8; MAX_PAYLOAD_BYTES as usize + 1]),
            timestamp_micros: 0,
            mark: Default::default(),
            publisher: None,
            headers: None,
        },
    ];
    assert!(writer.append(&batch).is_err());
    writer.sync().expect("sync");
    // The valid first record must not have been written either: the batch
    // is validated in full before any byte reaches the file.
    assert_eq!(scan(&dir).record_count, 0);
}

#[test]
fn descriptor_reports_the_offset_and_byte_range() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 50);
    assert_eq!(writer.descriptor().last_offset, 50);

    writer.append(&[record("a"), record("b")]).expect("append");
    let descriptor = writer.descriptor();
    assert_eq!(descriptor.id, 0);
    assert_eq!(descriptor.base_offset, 50);
    assert_eq!(descriptor.last_offset, 51);
    assert_eq!(descriptor.size_bytes, writer.size_bytes());
}

#[test]
fn reopen_resumes_appending_where_recovery_left_off() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("a"), record("b")]).expect("append");
    writer.sync().expect("sync");
    let outcome = scan(&dir);
    drop(writer);

    let mut writer = SegmentWriter::reopen(
        dir.path(),
        0,
        ResumeState {
            base_offset: 0,
            valid_bytes: outcome.valid_bytes,
            next_offset: outcome.next_offset,
            record_count: outcome.record_count,
            index: outcome.index,
            generation_floor: outcome.last_generation,
            known: None,
        },
        0,
        4096,
    )
    .expect("reopen");
    assert_eq!(writer.next_offset(), 2);
    writer.append(&[record("c")]).expect("append");
    writer.sync().expect("sync");

    let outcome = scan(&dir);
    assert_eq!(outcome.record_count, 3);
    assert_eq!(outcome.next_offset, 3);
    assert!(outcome.torn_tail.is_none());
}

#[test]
fn reopen_truncates_a_torn_tail_off_the_file() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("a"), record("b")]).expect("append");
    writer.sync().expect("sync");
    let valid_bytes = writer.size_bytes();
    drop(writer);

    // Simulate an interrupted third append.
    let path = dir.path().join(segment_file_name(0));
    let mut bytes = std::fs::read(&path).expect("read");
    bytes.extend_from_slice(&[0xAB; 9]);
    std::fs::write(&path, &bytes).expect("write");

    let outcome = scan(&dir);
    assert!(outcome.torn_tail.is_some());
    assert_eq!(outcome.valid_bytes, valid_bytes);

    SegmentWriter::reopen(
        dir.path(),
        0,
        ResumeState {
            base_offset: 0,
            valid_bytes: outcome.valid_bytes,
            next_offset: outcome.next_offset,
            record_count: outcome.record_count,
            index: outcome.index,
            generation_floor: outcome.last_generation,
            known: None,
        },
        0,
        4096,
    )
    .expect("reopen");

    // The file is now exactly the valid prefix, and a rescan is clean —
    // recovery is idempotent.
    assert_eq!(std::fs::metadata(&path).expect("meta").len(), valid_bytes);
    assert!(scan(&dir).torn_tail.is_none());
}

#[test]
fn mark_synced_is_monotonic_and_clamped() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("abc")]).expect("append");
    let size = writer.size_bytes();

    writer.mark_synced(size);
    assert!(writer.is_synced());
    // A stale, lower report cannot un-sync durable bytes.
    writer.mark_synced(0);
    assert!(writer.is_synced());
    // Nor can an over-report claim bytes that were never written.
    writer.mark_synced(u64::MAX);
    assert_eq!(writer.unsynced_bytes(), 0);

    writer.append(&[record("def")]).expect("append");
    assert!(!writer.is_synced());
}

#[test]
fn a_partially_written_batch_is_rewound_and_leaves_no_debris() {
    use std::io::{Seek as _, SeekFrom as _SeekFrom, Write as _};

    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("first")]).expect("append");
    let good_len = writer.size_bytes();

    // Stand in for a `write_all` that failed part-way: bytes on disk past
    // the last byte the writer accounts for. This is what the OS can leave
    // behind on ENOSPC or EIO mid-batch.
    {
        let path = dir.path().join(segment_file_name(0));
        let mut handle = OpenOptions::new().write(true).open(&path).expect("open");
        handle.seek(_SeekFrom::End(0)).expect("seek");
        handle.write_all(&[0xAB; 11]).expect("write debris");
        crate::io::sync_all(&handle).expect("sync");
    }
    assert_eq!(
        std::fs::metadata(dir.path().join(segment_file_name(0)))
            .expect("meta")
            .len(),
        good_len + 11
    );

    writer.rewind_after_failed_write().expect("rewind");

    // The debris is gone and the file matches the writer's own accounting.
    assert_eq!(
        std::fs::metadata(dir.path().join(segment_file_name(0)))
            .expect("meta")
            .len(),
        good_len
    );

    // And the segment keeps working: the next append lands contiguously
    // rather than after a hole, so a scan stays clean.
    writer
        .append(&[record("second")])
        .expect("append after rewind");
    writer.sync().expect("sync");
    let outcome = scan(&dir);
    assert_eq!(outcome.record_count, 2);
    assert!(
        outcome.torn_tail.is_none(),
        "rewound segment should scan clean, got {:?}",
        outcome.torn_tail
    );
}

#[test]
fn a_poisoned_writer_refuses_further_appends() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("a")]).expect("append");
    // A rewind that cannot be performed leaves the segment's real length
    // unknown; building on it would compound the damage.
    writer.poisoned = true;
    assert!(matches!(
        writer.append(&[record("b")]).expect_err("poisoned"),
        StorageError::Unsupported(_)
    ));
}

/// A failed sync poisons the writer, so nothing afterwards can claim
/// durability.
///
/// Linux may drop the dirty pages an fsync could not write. The next fsync
/// then returns success having flushed nothing, and the log would report
/// records durable that are gone — "fsyncgate". Refusing to carry on is the
/// same answer the log already gives to interior corruption.
#[test]
fn a_failed_sync_poisons_the_writer() {
    let dir = tempdir().expect("dir");
    let run = tempdir().expect("run dir");
    let boot = Some(crate::run_state::BootId::from_bytes([1; 16]));
    let begun =
        crate::run_state::begin(run.path(), true, None, boot, || false, || [1; 16]).expect("begin");
    crate::run_state::watch_poison(run.path());
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("a")]).expect("append");

    writer.fail_next_sync = true;
    assert!(matches!(
        writer.sync().expect_err("the sync should fail"),
        StorageError::SyncFailed(_)
    ));
    assert!(writer.poisoned, "a failed sync left the writer usable");
    // Before any flush poisons the log, a process crash must not keep the id.
    assert_eq!(
        crate::run_state::read(run.path(), begun.id).expect("read"),
        crate::run_state::LastRun::Crashed {
            relaxed: true,
            boot: None
        }
    );

    // The second sync would have succeeded on its own — that is the whole
    // danger — so it has to be refused rather than believed.
    assert!(matches!(
        writer.sync().expect_err("poisoned"),
        StorageError::Unsupported(_)
    ));
    assert!(matches!(
        writer.append(&[record("b")]).expect_err("poisoned"),
        StorageError::Unsupported(_)
    ));
}

/// The log-level syncer reports durability through `mark_synced`, which a
/// poisoned writer must not accept either.
#[test]
fn a_poisoned_writer_does_not_accept_a_durability_mark() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("a")]).expect("append");
    let synced_before = writer.synced_bytes;

    writer.poisoned = true;
    writer.mark_synced(writer.size_bytes);

    assert_eq!(
        writer.synced_bytes, synced_before,
        "a poisoned writer accepted a durability mark from the log syncer",
    );
}

#[test]
fn seal_trims_preallocated_space() {
    let dir = tempdir().expect("dir");
    // Reserve far more than the records need.
    let mut writer = SegmentWriter::create(dir.path(), 0, 0, 1, 1024 * 1024, 4096).expect("create");
    writer.append(&[record("small")]).expect("append");
    let expected = writer.size_bytes();

    let descriptor = writer.seal().expect("seal");
    drop(writer);
    assert_eq!(descriptor.size_bytes, expected);
    assert_eq!(
        std::fs::metadata(dir.path().join(segment_file_name(0)))
            .expect("meta")
            .len(),
        expected
    );
    assert!(scan(&dir).torn_tail.is_none());
}

#[test]
fn the_index_is_populated_and_reloadable() {
    let dir = tempdir().expect("dir");
    let mut writer = SegmentWriter::create(dir.path(), 0, 0, 1, 0, 64).expect("create");
    for i in 0..20 {
        writer
            .append(&[record(&format!("record-{i}"))])
            .expect("append");
    }
    writer.sync().expect("sync");
    let in_memory = writer.index().clone();
    assert!(in_memory.len() > 1);

    let reloaded = SparseIndex::load(&dir.path().join(index_file_name(0)), 0).expect("load");
    assert_eq!(reloaded, in_memory);

    // And a rebuild from the segment must agree with both.
    let rebuilt = scan_segment(
        &dir.path().join(segment_file_name(0)),
        0,
        "t/ns/s/0",
        64,
        ScanStart::Full,
        true,
    )
    .expect("scan")
    .index;
    assert_eq!(rebuilt, in_memory);
}

#[test]
fn creating_over_an_existing_segment_fails() {
    let dir = tempdir().expect("dir");
    let _writer = new_writer(&dir, 0);
    assert!(SegmentWriter::create(dir.path(), 0, 0, 1, 0, 4096).is_err());
}

/// A record of every kind a stream log writes.
fn every_kind() -> Vec<AppendRecord> {
    let mut records = vec![record("plain")];
    for mark in RecordMark::for_batch(4, 1, 2) {
        records.push(AppendRecord {
            mark,
            ..record("batch")
        });
    }
    for mark in [
        RecordMark::GenerationStart,
        RecordMark::Commit,
        RecordMark::Trim { floor: 0 },
    ] {
        records.push(AppendRecord {
            mark,
            ..record("m")
        });
    }
    records.push(AppendRecord {
        publisher: Some(Bytes::from_static(b"alice")),
        headers: Some(Box::new(Bytes::from_static(b"key and headers"))),
        ..record("p")
    });
    records
}

/// A segment holding every kind is byte for byte stable, index included.
/// A change here is a format change.
#[test]
fn a_segment_of_every_kind_is_byte_for_byte_stable() {
    let dir = tempdir().expect("dir");
    let mut writer = SegmentWriter::create(dir.path(), 0, 10, 1, 0, 64).expect("create");
    writer.append_at(&every_kind(), 3).expect("append");
    writer.sync().expect("sync");
    drop(writer);
    let segment = std::fs::read(dir.path().join(segment_file_name(0))).expect("segment");
    let index = std::fs::read(dir.path().join(index_file_name(0))).expect("index");
    assert_eq!(
        (segment.len() as u64, crc32(&[&segment])),
        (356, 0x7816_7ED9),
        "segment"
    );
    assert_eq!(
        (index.len() as u64, crc32(&[&index])),
        (88, 0xE7BB_449F),
        "index"
    );
}

/// Every kind goes into a segment and scans back, the trim last.
#[test]
fn a_trim_scans_back_with_its_floor() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    let mut batch = every_kind();
    batch.push(AppendRecord {
        mark: RecordMark::Trim { floor: 0 },
        ..record("headers")
    });
    writer.append(&batch).expect("append");
    writer.sync().expect("sync");
    let outcome = scan(&dir);
    assert_eq!(outcome.record_count, batch.len() as u64);
    assert!(outcome.torn_tail.is_none());
    assert_eq!(
        outcome
            .marks
            .last()
            .map(|(offset, mark, _)| (*offset, *mark)),
        Some((batch.len() as u64 - 1, RecordMark::Trim { floor: 0 }))
    );
}

/// A record's key and headers go in with any mark, and the projected size is
/// what was written.
#[test]
fn headers_go_in_with_any_mark() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    let mut batch = every_kind();
    batch.push(AppendRecord {
        mark: RecordMark::Trim { floor: 0 },
        headers: Some(Box::new(Bytes::from_static(b"key and headers"))),
        ..record("value")
    });
    batch.push(AppendRecord {
        mark: RecordMark::Commit,
        publisher: Some(Bytes::from_static(b"alice")),
        headers: Some(Box::new(Bytes::new())),
        ..record("c")
    });
    let projected = writer.projected_size(&batch);
    writer.append(&batch).expect("append");
    writer.sync().expect("sync");
    assert_eq!(writer.descriptor().size_bytes, projected);
    let outcome = scan(&dir);
    assert_eq!(outcome.record_count, batch.len() as u64);
    assert!(outcome.torn_tail.is_none());
    // A plain read leaves the trims out.
    let read = crate::segment::test_support::read_all(writer.path(), &outcome, 0);
    let headers: Vec<_> = read.iter().map(|record| record.headers.clone()).collect();
    let expected: Vec<_> = batch
        .iter()
        .filter(|record| !matches!(record.mark, RecordMark::Trim { .. }))
        .map(|record| record.headers.clone())
        .collect();
    assert_eq!(headers, expected);
}

/// A body with a key and headers stops one byte short of the limit.
#[test]
fn headers_on_a_full_size_body_are_refused() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    let full = AppendRecord {
        payload: Bytes::from(vec![0u8; MAX_PAYLOAD_BYTES as usize - 4]),
        headers: Some(Box::new(Bytes::new())),
        ..record("")
    };
    assert!(matches!(
        writer.append(std::slice::from_ref(&full)),
        Err(StorageError::Unsupported(_))
    ));
    let fits = AppendRecord {
        payload: Bytes::from(vec![0u8; MAX_PAYLOAD_BYTES as usize - 5]),
        ..full
    };
    writer.append(&[fits]).expect("one byte short fits");
}

/// A writer stamps every record of a batch with the batch's generation,
/// and the scan and the projected size agree with what it wrote.
#[test]
fn a_writer_stamps_each_record_with_its_generation() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    let batch = [record("a"), record("bb")];
    let projected = writer.projected_size(&batch);
    writer.append_at(&batch, 3).expect("append");
    assert_eq!(writer.size_bytes(), projected);
    writer.append_at(&[record("c")], 3).expect("same");
    writer.append_at(&[record("d")], 7).expect("higher");
    writer.sync().expect("sync");

    let outcome = scan(&dir);
    assert_eq!(outcome.record_count, 4);
    assert_eq!(outcome.valid_bytes, writer.size_bytes());
    assert_eq!(outcome.last_generation, Some(7));
}

/// A batch at a lower generation than the last is refused before anything
/// is written, naming the floor: the scan would call the segment corrupt.
#[test]
fn a_writer_refuses_a_falling_generation() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append_at(&[record("a")], 5).expect("append");
    let before = writer.size_bytes();
    assert!(matches!(
        writer.append_at(&[record("b")], 4),
        Err(StorageError::GenerationBelowFloor {
            offset: 1,
            generation: 4,
            floor: 5
        })
    ));
    assert_eq!(writer.size_bytes(), before);
    assert_eq!(writer.next_offset(), 1);
    writer.sync().expect("sync");
    assert_eq!(scan(&dir).last_generation, Some(5));
}

/// Unknown records are exempt from the floor, so a batch that opens with
/// them is checked at its first known run: storing 5, 0, 4 would read as a
/// falling generation on the next start.
#[test]
fn a_writer_checks_the_first_known_run_against_the_floor() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append_at(&[record("a")], 5).expect("append");
    let before = writer.size_bytes();
    let runs = [
        crate::log::Epoch {
            generation: crate::log::UNKNOWN_WRITER,
            start_offset: 1,
        },
        crate::log::Epoch {
            generation: 4,
            start_offset: 2,
        },
    ];
    assert!(matches!(
        writer.stage_at(&[record("b"), record("c")], Stamps::Runs(&runs)),
        Err(StorageError::GenerationBelowFloor {
            offset: 2,
            generation: 4,
            floor: 5
        })
    ));
    assert_eq!(writer.size_bytes(), before);
    assert_eq!(writer.next_offset(), 1);
}

/// An append that names no writer is stamped as an unknown one, which sets
/// no floor.
#[test]
fn an_append_without_a_generation_is_an_unknown_writer() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("a")]).expect("append");
    writer.append_at(&[record("b")], 2).expect("append");
    writer.append(&[record("c")]).expect("append");
    writer.append_at(&[record("d")], 2).expect("at the floor");
    writer.sync().expect("sync");
    assert_eq!(scan(&dir).last_generation, Some(2));
}

fn take_sync_sites() -> Vec<crate::io::IoSite> {
    crate::io::SYNC_SITES.with(|sites| std::mem::take(&mut *sites.borrow_mut()))
}

/// A segment's data flushes are the ones `fsync_to=segments` fails, so the
/// cluster test that aims a one-off failure at them hits the flush that makes
/// acknowledged records durable.
#[test]
fn a_segment_data_flush_is_tagged_as_a_segment_flush() {
    let dir = tempdir().expect("dir");
    let mut writer = new_writer(&dir, 0);
    writer.append(&[record("a")]).expect("append");
    take_sync_sites();
    writer.sync().expect("sync");
    assert_eq!(take_sync_sites(), [crate::io::IoSite::Segment]);
    writer.append(&[record("b")]).expect("append");
    take_sync_sites();
    writer.seal().expect("seal");
    let sites = take_sync_sites();
    assert_eq!(
        sites
            .iter()
            .filter(|site| **site == crate::io::IoSite::Segment)
            .count(),
        2,
        "the sync before the seal and the one after the trim: {sites:?}"
    );
}

/// Segments written under a keyring: their records are sealed, and one that
/// was reopened or failed a write takes no more.
mod sealed {
    use felix_keys::HybridPrivateKey;

    use super::*;
    use crate::encryption::{Keyring, OpenKeyring};
    use crate::segment::scan::{TailRepair, scan_segment_upto};

    fn keyring() -> OpenKeyring {
        let tenant = HybridPrivateKey::generate().expect("tenant key");
        Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1
    }

    fn sealed_writer(dir: &TempDir, keys: &OpenKeyring) -> SegmentWriter {
        SegmentWriter::create_with_header(
            dir.path(),
            0,
            new_header(0, 1, Some(keys)).expect("header"),
            (0, 4096),
        )
        .expect("create")
    }

    fn scan_with(dir: &TempDir, keys: Option<&OpenKeyring>) -> Result<ScanOutcome> {
        scan_segment_upto(
            &dir.path().join(segment_file_name(0)),
            None,
            0,
            "t/ns/s/0",
            4096,
            ScanStart::Full,
            TailRepair::default(),
            keys,
        )
    }

    fn resume(outcome: ScanOutcome) -> ResumeState {
        ResumeState {
            base_offset: 0,
            valid_bytes: outcome.valid_bytes,
            next_offset: outcome.next_offset,
            record_count: outcome.record_count,
            index: outcome.index,
            generation_floor: outcome.last_generation,
            known: None,
        }
    }

    #[test]
    fn a_sealed_writer_seals_every_record_it_writes() {
        let dir = tempdir().expect("dir");
        let keys = keyring();
        let mut writer = sealed_writer(&dir, &keys);
        assert!(writer.is_sealed() && writer.takes_appends());
        let records = [record("first secret"), record("second secret")];
        let projected = writer.projected_size(&records);
        writer.append(&records).expect("append");
        writer.sync().expect("sync");
        assert_eq!(writer.size_bytes(), projected);

        let bytes = std::fs::read(dir.path().join(segment_file_name(0))).expect("read");
        assert!(!bytes.windows(6).any(|w| w == b"secret"));
        let outcome = scan_with(&dir, Some(&keys)).expect("scan");
        assert_eq!((outcome.record_count, outcome.next_offset), (2, 2));
        assert!(outcome.torn_tail.is_none());
        let refused = scan_with(&dir, None).expect_err("no key");
        assert!(matches!(
            refused,
            StorageError::Corruption(ref detail)
                if matches!(detail.kind, crate::CorruptionKind::SegmentKey { .. })
        ));
    }

    /// A reopened sealed segment may have sealed bytes past its end on the
    /// device, at the positions an append would take, so it takes none.
    #[test]
    fn a_reopened_sealed_segment_takes_no_appends() {
        let dir = tempdir().expect("dir");
        let keys = keyring();
        let mut writer = sealed_writer(&dir, &keys);
        writer.append(&[record("a")]).expect("append");
        writer.sync().expect("sync");
        drop(writer);

        let outcome = scan_with(&dir, Some(&keys)).expect("scan");
        let mut writer =
            SegmentWriter::reopen(dir.path(), 0, resume(outcome), 0, 4096).expect("reopen");
        assert!(writer.is_sealed() && !writer.takes_appends());
        assert!(matches!(
            writer.append(&[record("b")]).expect_err("closed"),
            StorageError::Unsupported(_)
        ));
    }

    #[test]
    fn a_failed_write_closes_a_sealed_segment() {
        let dir = tempdir().expect("dir");
        let keys = keyring();
        let mut writer = sealed_writer(&dir, &keys);
        writer.append(&[record("a")]).expect("append");
        let staged = writer
            .stage_at(&[record("b")], Stamps::All(crate::log::UNKNOWN_WRITER))
            .expect("stage");
        writer
            .finish(staged, Err(std::io::Error::other("device full")))
            .expect_err("failed");
        assert!(!writer.takes_appends());
        assert!(matches!(
            writer.append(&[record("c")]).expect_err("closed"),
            StorageError::Unsupported(_)
        ));
        writer.sync().expect("sync");
        assert_eq!(scan_with(&dir, Some(&keys)).expect("scan").record_count, 1);
    }

    /// A plaintext segment reopened goes on taking appends, as before.
    #[test]
    fn a_reopened_plaintext_segment_still_takes_appends() {
        let dir = tempdir().expect("dir");
        let mut writer = new_writer(&dir, 0);
        writer.append(&[record("a")]).expect("append");
        writer.sync().expect("sync");
        drop(writer);
        let writer =
            SegmentWriter::reopen(dir.path(), 0, resume(scan(&dir)), 0, 4096).expect("reopen");
        assert!(!writer.is_sealed() && writer.takes_appends());
    }
}
