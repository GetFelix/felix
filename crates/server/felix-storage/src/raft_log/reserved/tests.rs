use super::*;
use crate::disk_log::crash_point;

/// A version 1 file as builds before the next offset wrote it.
fn version_1(index: u64) -> Vec<u8> {
    let mut out = vec![0u8; INDEX_LEN];
    out[0..4].copy_from_slice(&MAGIC.to_be_bytes());
    out[4..6].copy_from_slice(&VERSION_INDEX.to_be_bytes());
    out[8..16].copy_from_slice(&index.to_be_bytes());
    let crc = crate::segment::format::crc32(&[&out[0..16]]);
    out[16..20].copy_from_slice(&crc.to_be_bytes());
    out
}

fn at(index: u64, next_offset: u64) -> Reservation {
    Reservation {
        index: Index::new(index),
        next_offset,
    }
}

#[test]
fn a_reservation_keeps_both_numbers() {
    let dir = tempfile::tempdir().expect("tempdir");
    store(dir.path(), at(40, 12)).expect("store");
    assert_eq!(
        load_reservation(dir.path()).expect("load"),
        Some(at(40, 12))
    );
    assert_eq!(load(dir.path()).expect("load"), Some(Index::new(40)));
    let bytes = std::fs::read(dir.path().join(FILE_NAME)).expect("read");
    assert_eq!(bytes.len(), ENCODED_LEN);
    assert_eq!(u16::from_be_bytes([bytes[4], bytes[5]]), VERSION);
}

/// A version 1 file still reads, with offsets bounded by its index: while
/// no entry holds more than one record, no offset of an entry is above its
/// index.
#[test]
fn a_version_1_file_reads_its_index_as_the_offset_bound() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join(FILE_NAME), version_1(40)).expect("write");
    assert_eq!(
        load_reservation(dir.path()).expect("load"),
        Some(at(40, 41))
    );
}

/// Cut short, either version is refused, never read as the other.
#[test]
fn a_short_file_of_either_version_does_not_decode() {
    let mut v2 = encode(at(40, 12)).to_vec();
    let v1 = version_1(40);
    for bytes in [
        &v1[..INDEX_LEN - 1],
        &v2[..INDEX_LEN],
        &v2[..ENCODED_LEN - 1],
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join(FILE_NAME), bytes).expect("write");
        let err = load_reservation(dir.path()).expect_err("short");
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidData,
            "{} bytes",
            bytes.len()
        );
    }
    // A version 2 header over a version 1 length, with a matching CRC.
    v2.truncate(INDEX_LEN);
    v2[4..6].copy_from_slice(&VERSION.to_be_bytes());
    let crc = crate::segment::format::crc32(&[&v2[0..16]]);
    v2[16..20].copy_from_slice(&crc.to_be_bytes());
    assert_eq!(decode(&v2), None);
}

/// An earlier build reads only version 1, by its version and its length. It
/// refuses a version 2 file (no downgrade) rather than misreading it.
#[test]
fn an_older_reader_refuses_a_version_2_file() {
    fn older(bytes: &[u8]) -> io::Result<Index> {
        let version = u16::from_be_bytes([bytes[4], bytes[5]]);
        if version != VERSION_INDEX || bytes.len() != INDEX_LEN {
            return Err(invalid("does not decode".to_string()));
        }
        Ok(Index::new(u64::from_be_bytes(
            bytes[8..16].try_into().unwrap(),
        )))
    }
    assert_eq!(older(&version_1(40)).expect("v1"), Index::new(40));
    let err = older(&encode(at(40, 12))).expect_err("v2");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

/// A crash between writing the new file and its rename leaves the old one,
/// version 1 or 2, and the temporary is never read.
#[test]
fn a_crash_before_the_rename_keeps_the_old_reservation() {
    for old in [None, Some(version_1(40)), Some(encode(at(40, 30)).to_vec())] {
        let dir = tempfile::tempdir().expect("tempdir");
        if let Some(old) = &old {
            std::fs::write(dir.path().join(FILE_NAME), old).expect("write");
        }
        let before = load_reservation(dir.path()).expect("load");
        // Steps: before the write, after the write, after the sync (the
        // temporary is whole), after the rename.
        crash_point::watch(dir.path(), Some(2));
        let err = store(dir.path(), at(5000, 4000)).expect_err("crashed");
        crash_point::unwatch(dir.path());
        assert_eq!(err.to_string(), "stopped at a crash point");
        assert!(
            state_file::temporary(dir.path(), FILE_NAME).exists(),
            "the new file was written"
        );
        assert_eq!(load_reservation(dir.path()).expect("load"), before);
    }
}

#[test]
fn a_carried_reservation_covers_each_number() {
    let a = at(40, 12);
    let b = at(30, 20);
    assert_eq!(a.max(b), at(40, 20));
    assert!(a.max(b).covers(a) && a.max(b).covers(b));
    assert!(!a.covers(b) && !b.covers(a));
}
