use crate::log::Index;
use tempfile::tempdir;

use super::*;
use crate::segment::frame::Frame;
use crate::segment::frame::scan::scan_frames;
use crate::segment::frame::tests::{blank, data, segment_header};
use crate::segment::scan::TailRepair;

fn rescan(path: &Path) -> FrameScan {
    scan_frames(path, 0, "t", 64, TailRepair::default()).expect("scan")
}

#[test]
fn a_new_segment_reserves_blocks_without_growing_the_file() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let writer = FrameWriter::create(
        &path,
        &dir.path().join("a.index"),
        segment_header(1, 0),
        None,
        1 << 20,
        64,
    )
    .expect("create");
    // Recovery trusts that valid bytes end at EOF.
    assert_eq!(
        std::fs::metadata(&path).expect("meta").len(),
        FRAME_SEGMENT_HEADER_LEN
    );
    assert_eq!(writer.synced_bytes(), FRAME_SEGMENT_HEADER_LEN);
}

/// **A segment reserves a little at first and more as it fills**, as a
/// record segment does, so a broker with many quiet shards does not hold a
/// whole segment of blocks for each. The append only hands each step out;
/// the caller applies it off the append path.
#[test]
fn a_reservation_doubles_as_the_frames_pass_half_of_it() {
    let dir = tempdir().expect("dir");
    let mut writer = FrameWriter::create(
        &dir.path().join("a.log"),
        &dir.path().join("a.index"),
        segment_header(1, 0),
        None,
        64,
        64,
    )
    .expect("create")
    .reserve_up_to(1024);
    assert_eq!(writer.reserved_bytes(), 64);
    let mut index = 1;
    let mut steps = 0;
    while writer.reserved_bytes() < 1024 {
        let before = writer.reserved_bytes();
        writer.append(&[data(index, index - 1, 1)]).expect("append");
        index += 1;
        let handed = writer.take_extensions();
        if writer.reserved_bytes() > before {
            assert_eq!(handed.len(), 1, "one step per growth");
            assert!(writer.reserved_bytes() >= 2 * before.min(1024 / 2));
            steps += 1;
        } else {
            assert!(handed.is_empty());
        }
        assert!(index < 1000, "the reservation stopped growing");
    }
    assert!(steps >= 2, "grew in steps, not at once");
    assert_eq!(writer.reserved_bytes(), 1024, "never past the limit");
}

#[test]
fn a_frame_that_does_not_follow_is_refused_and_nothing_is_written() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut writer = FrameWriter::create(
        &path,
        &dir.path().join("a.index"),
        segment_header(5, 10),
        None,
        0,
        64,
    )
    .expect("create");
    writer.append(&[data(5, 10, 2)]).expect("first");
    let size = writer.size_bytes();
    for bad in [
        vec![data(7, 12, 1)],
        vec![data(6, 11, 1)],
        vec![Frame {
            generation: 1,
            ..data(6, 12, 1)
        }],
        vec![data(6, 12, 1), data(6, 13, 1)],
        vec![data(6, 12, 0)],
    ] {
        assert!(writer.append(&bad).is_err());
        assert_eq!(writer.size_bytes(), size);
    }
    assert_eq!(std::fs::metadata(&path).expect("meta").len(), size);
    writer
        .append(&[blank(6, 12), data(7, 12, 1)])
        .expect("follows");
    assert_eq!(
        (writer.next_index(), writer.next_offset()),
        (Index::new(8), 13)
    );
}

#[test]
fn reopening_after_a_torn_batch_cuts_it_and_appends_after_the_last_whole_one() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let index_path = dir.path().join("a.index");
    let mut writer =
        FrameWriter::create(&path, &index_path, segment_header(1, 0), None, 0, 64).expect("create");
    writer
        .append(&[data(1, 0, 3), blank(2, 3), data(3, 3, 2)])
        .expect("append");
    writer.sync().expect("sync");
    let whole = writer.size_bytes();
    // A batch the device took only part of.
    writer.append(&[data(4, 5, 6)]).expect("append");
    let torn_at = whole + (writer.size_bytes() - whole) / 2;
    drop(writer);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .and_then(|file| file.set_len(torn_at))
        .expect("tear");

    let scan = rescan(&path);
    assert_eq!(scan.torn_tail.as_ref().expect("torn").position, whole);
    assert_eq!((scan.next_index, scan.next_offset), (Index::new(4), 5));
    let mut writer = FrameWriter::reopen(&path, &index_path, scan).expect("reopen");
    assert_eq!(std::fs::metadata(&path).expect("meta").len(), whole);

    // Raft writes the lost entry again at the same index.
    writer.append(&[data(4, 5, 2)]).expect("append");
    writer.sync().expect("sync");
    let scan = rescan(&path);
    assert!(scan.torn_tail.is_none());
    assert_eq!(
        (scan.frame_count, scan.next_index, scan.next_offset),
        (4, Index::new(5), 7)
    );
    assert_eq!(scan.valid_bytes, writer.size_bytes());
    assert_eq!(
        FrameIndex::load(&index_path, &scan.header, scan.valid_bytes).expect("index"),
        scan.index
    );
}

#[test]
fn a_frame_whose_offsets_would_wrap_is_refused() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut writer = FrameWriter::create(
        &path,
        &dir.path().join("a.index"),
        segment_header(1, 0),
        None,
        0,
        64,
    )
    .expect("create");
    assert!(writer.append(&[data(1, u64::MAX - 1, 3)]).is_err());
    assert_eq!(writer.size_bytes(), FRAME_SEGMENT_HEADER_LEN);
    // Ending exactly at the largest offset does not wrap.
    writer.append(&[data(1, u64::MAX - 2, 2)]).expect("fits");
    assert_eq!(writer.next_offset(), u64::MAX);
}

mod sealed {
    use felix_keys::HybridPrivateKey;

    use super::*;
    use crate::encryption::{Keyring, OpenKeyring, SegmentSalt};
    use crate::error::CorruptionKind;
    use crate::segment::frame::reader::FrameReader;
    use crate::segment::frame::{SEALED_FRAME_SEGMENT_HEADER_LEN, SegmentSeal};

    fn keyring() -> OpenKeyring {
        let tenant = HybridPrivateKey::generate().expect("tenant key");
        Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1
    }

    fn sealed_header(keys: &OpenKeyring, first_index: u64, base_offset: u64) -> FrameSegmentHeader {
        FrameSegmentHeader {
            seal: Some(SegmentSeal {
                key_id: keys.newest().0,
                salt: SegmentSalt::generate().expect("salt"),
            }),
            ..segment_header(first_index, base_offset)
        }
    }

    fn frames() -> Vec<Frame> {
        vec![data(1, 0, 3), blank(2, 3), data(3, 3, 2), data(4, 5, 1)]
    }

    /// Write `frames()` to a new sealed segment in `dir`.
    fn write(dir: &Path, keys: &OpenKeyring) -> (PathBuf, PathBuf, u64) {
        let path = dir.join("a.log");
        let index_path = dir.join("a.index");
        let header = sealed_header(keys, 1, 0);
        let key = header.segment_key(Some(keys)).expect("key");
        let mut writer =
            FrameWriter::create(&path, &index_path, header, key, 0, 64).expect("create");
        assert_eq!(writer.size_bytes(), SEALED_FRAME_SEGMENT_HEADER_LEN);
        writer.append(&frames()[..2]).expect("append");
        writer.append(&frames()[2..]).expect("append");
        writer.sync().expect("sync");
        (path, index_path, writer.size_bytes())
    }

    /// **A sealed segment reads back whole under its keyring**, and its
    /// scan, which recovery runs before any key is open, finds every frame
    /// without one. No record is on disk in the clear.
    #[test]
    fn a_sealed_segment_scans_without_a_key_and_reads_back_with_one() {
        let dir = tempdir().expect("dir");
        let keys = keyring();
        let (path, index_path, size) = write(dir.path(), &keys);

        let scan = rescan(&path);
        assert!(scan.torn_tail.is_none());
        assert_eq!(
            (
                scan.frame_count,
                scan.next_index,
                scan.next_offset,
                scan.valid_bytes
            ),
            (4, Index::new(5), 6, size)
        );
        assert_eq!(
            FrameIndex::load(&index_path, &scan.header, scan.valid_bytes).expect("index"),
            scan.index
        );

        let reader = FrameReader::open_with(&path, 0, "t", Some(&keys)).expect("open");
        let got = reader
            .read_index_range(&scan.index, Index::new(1), Index::new(5), size)
            .expect("read");
        assert_eq!(got, frames());
        let third = reader
            .frame_at_index(&scan.index, Index::new(3), size)
            .expect("read");
        assert_eq!(third, Some(frames()[2].clone()));

        let bytes = std::fs::read(&path).expect("read");
        for needle in [&b"payload-"[..], b"alice"] {
            assert!(
                !bytes.windows(needle.len()).any(|w| w == needle),
                "{needle:?} is on disk in the clear"
            );
        }
    }

    /// Without a keyring, a sealed segment is refused at open as a missing
    /// key, never read as bytes that fail to decode. Another shard's
    /// keyring that happens to hold a key of the same id opens it, but no
    /// body reads under it: the segment key is bound to the keyring's id.
    #[test]
    fn a_sealed_segment_does_not_read_without_its_keyring() {
        let dir = tempdir().expect("dir");
        let keys = keyring();
        let (path, _, size) = write(dir.path(), &keys);
        let err = match FrameReader::open_with(&path, 0, "t", None) {
            Err(StorageError::Corruption(err)) => err,
            Err(other) => panic!("refused as {other}"),
            Ok(_) => panic!("opened without a keyring"),
        };
        assert!(
            matches!(err.kind, CorruptionKind::SegmentKey { .. }),
            "{err}"
        );
        assert!(FrameReader::open(&path, 0, "t").is_err());

        let other = keyring();
        let scan = rescan(&path);
        let reader = FrameReader::open_with(&path, 0, "t", Some(&other)).expect("open");
        let err = match reader.frame_at_index(&scan.index, Index::new(1), size) {
            Err(StorageError::Corruption(err)) => err,
            other => panic!("read under another keyring: {other:?}"),
        };
        assert!(
            matches!(err.kind, CorruptionKind::BodyAuthentication { .. }),
            "{err}"
        );
    }

    /// **Opened for headers, a sealed segment needs no key.** Frame headers
    /// are in the clear, so a frame's index, generation and offsets read
    /// without one, and a body read through that reader is refused as a
    /// missing key rather than decoded as if it were plaintext.
    #[test]
    fn a_sealed_segment_opened_for_headers_reads_headers_but_no_body() {
        let dir = tempdir().expect("dir");
        let keys = keyring();
        let (path, _, size) = write(dir.path(), &keys);
        let scan = rescan(&path);

        let reader = FrameReader::open_headers(&path, 0, "t").expect("open");
        assert!(reader.header().seal.is_some());
        for frame in frames() {
            let header = reader
                .header_at_index(&scan.index, frame.index, size)
                .expect("header")
                .expect("present");
            assert_eq!(
                (header.index, header.generation, header.base_offset),
                (frame.index, frame.generation, frame.base_offset)
            );
        }
        assert_eq!(
            reader
                .header_at_index(&scan.index, Index::new(5), size)
                .expect("header"),
            None
        );
        let err = match reader.frame_at_index(&scan.index, Index::new(1), size) {
            Err(StorageError::Corruption(err)) => err,
            other => panic!("read a body without a key: {other:?}"),
        };
        assert!(
            matches!(err.kind, CorruptionKind::SegmentKey { .. }),
            "{err}"
        );
    }

    /// **A reopened sealed segment takes no appends.** Bytes past its end
    /// may still be on the device, and Raft writes a cut index again, so a
    /// position it reused would seal two plaintexts under one nonce. The
    /// log rolls to a new segment instead.
    #[test]
    fn a_reopened_sealed_segment_takes_no_appends() {
        let dir = tempdir().expect("dir");
        let keys = keyring();
        let (path, index_path, size) = write(dir.path(), &keys);
        let mut writer = FrameWriter::reopen(&path, &index_path, rescan(&path)).expect("reopen");
        assert!(!writer.takes_appends());
        assert!(writer.append(&[data(5, 6, 1)]).is_err());
        assert_eq!(std::fs::metadata(&path).expect("meta").len(), size);

        // A plaintext segment still takes them.
        let plain = dir.path().join("b.log");
        let plain_index = dir.path().join("b.index");
        let mut writer =
            FrameWriter::create(&plain, &plain_index, segment_header(1, 0), None, 0, 64)
                .expect("create");
        writer.append(&frames()).expect("append");
        writer.sync().expect("sync");
        let mut writer = FrameWriter::reopen(&plain, &plain_index, rescan(&plain)).expect("reopen");
        assert!(writer.takes_appends());
        writer.append(&[data(5, 6, 1)]).expect("append");
    }

    /// A frame that fits plain but not once sealed is refused before
    /// anything is written.
    #[test]
    fn a_frame_too_large_once_sealed_is_refused() {
        let dir = tempdir().expect("dir");
        let keys = keyring();
        let header = sealed_header(&keys, 1, 0);
        let key = header.segment_key(Some(&keys)).expect("key");
        let mut writer = FrameWriter::create(
            &dir.path().join("a.log"),
            &dir.path().join("a.index"),
            header,
            key,
            0,
            64,
        )
        .expect("create");
        let room = u64::from(MAX_FRAME_BYTES) - (blank(1, 0).encoded_len() - 4);
        let big = Frame {
            body: crate::segment::frame::FrameBody::Opaque(bytes::Bytes::from(vec![
                0;
                room as usize
            ])),
            ..blank(1, 0)
        };
        assert!(big.check().is_ok(), "fits plain");
        assert!(writer.append(&[big]).is_err());
        assert_eq!(writer.size_bytes(), SEALED_FRAME_SEGMENT_HEADER_LEN);
    }
}
