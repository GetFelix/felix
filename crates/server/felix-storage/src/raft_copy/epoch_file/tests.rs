use super::*;
use crate::disk_log::crash_point;

fn base(first_index: u64, first_offset: Option<u64>, lost_end: Option<u64>) -> EpochBase {
    EpochBase {
        base_last: Some(EpochLogId {
            index: 3,
            epoch: 0,
            term: 1,
        }),
        first_index,
        first_offset,
        lost_end,
    }
}

fn file(bases: Vec<EpochBase>) -> EpochFile {
    EpochFile {
        incarnation: 7,
        bases,
    }
}

/// The bytes a version 1 build wrote for `bases`, which carry no offsets.
fn version_1(bases: &[EpochBase]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&MAGIC.to_be_bytes());
    out.extend_from_slice(&VERSION_INDEX.to_be_bytes());
    out.extend_from_slice(&(bases.len() as u16).to_be_bytes());
    out.extend_from_slice(&7u64.to_be_bytes());
    for base in bases {
        let last = base.base_last.expect("a base");
        out.push(HAS_BASE);
        out.extend_from_slice(&[0; 7]);
        for value in [last.index, last.epoch, last.term, base.first_index] {
            out.extend_from_slice(&value.to_be_bytes());
        }
    }
    let crc = crate::segment::format::crc32(&[&out]);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

#[test]
fn a_base_keeps_its_first_offset_and_lost_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let written = file(vec![
        base(5, None, None),
        base(9, Some(8), Some(6)),
        base(12, None, Some(12)),
    ]);
    store(dir.path(), &written).expect("store");
    assert_eq!(load(dir.path()).expect("load"), Some(written));
    let bytes = std::fs::read(dir.path().join(FILE_NAME)).expect("read");
    assert_eq!(u16::from_be_bytes([bytes[4], bytes[5]]), VERSION);
    assert_eq!(bytes.len(), HEADER_LEN + 3 * BASE_LEN + CRC_LEN);
}

/// Bases without offsets are written as version 1, byte for byte what an
/// older build wrote, so a file does not change until a re-form records
/// them.
#[test]
fn bases_without_offsets_keep_version_1() {
    let bases = vec![base(5, None, None), base(9, None, None)];
    let dir = tempfile::tempdir().expect("tempdir");
    store(dir.path(), &file(bases.clone())).expect("store");
    let bytes = std::fs::read(dir.path().join(FILE_NAME)).expect("read");
    assert_eq!(bytes, version_1(&bases));
}

/// A version 1 file reads with no recorded offsets: its epochs start at
/// their first index in offsets too, and their lost range is unknown.
#[test]
fn a_version_1_file_reads_the_first_index_as_the_first_offset() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join(FILE_NAME),
        version_1(&[base(5, None, None)]),
    )
    .expect("write");
    let read = load(dir.path()).expect("load").expect("a file");
    assert_eq!(read.bases, [base(5, None, None)]);
    assert_eq!(read.bases[0].first_offset(), 5);
}

/// A short file is refused in either version, so recovery treats a torn
/// version 2 file as it treats a torn version 1 one: as damage, never as a
/// shorter file of the other version.
#[test]
fn a_short_file_of_either_version_does_not_decode() {
    let v1 = version_1(&[base(5, None, None)]);
    let v2 = file(vec![base(5, Some(4), None)]).encode().expect("encode");
    for bytes in [&v1[..v1.len() - 1], &v2[..v2.len() - 1], &v2[..v1.len()]] {
        assert_eq!(EpochFile::decode(bytes), None, "{} bytes", bytes.len());
    }
}

/// A version 2 base refuses an unknown flag, a value its flag leaves out,
/// and a lost range that ends past the first offset.
#[test]
fn a_version_2_base_that_breaks_its_rules_does_not_decode() {
    let rewrite = |bytes: &mut Vec<u8>| {
        let body = bytes.len() - CRC_LEN;
        let crc = crate::segment::format::crc32(&[&bytes[..body]]);
        bytes[body..].copy_from_slice(&crc.to_be_bytes());
    };
    let good = file(vec![base(9, Some(8), None)]).encode().expect("encode");
    assert!(EpochFile::decode(&good).is_some());

    let mut flag = good.clone();
    flag[HEADER_LEN] |= 8;
    rewrite(&mut flag);
    assert_eq!(EpochFile::decode(&flag), None);

    let mut stray = good.clone();
    stray[HEADER_LEN + 48 + 7] = 1;
    rewrite(&mut stray);
    assert_eq!(EpochFile::decode(&stray), None);

    let past = file(vec![base(9, Some(8), Some(9))])
        .encode()
        .expect("encode");
    assert_eq!(EpochFile::decode(&past), None);

    // The base ends at index 4, so offsets below 4 are not its lost range.
    let below = file(vec![base(9, Some(8), Some(3))])
        .encode()
        .expect("encode");
    assert_eq!(EpochFile::decode(&below), None);
    let at_end = file(vec![base(9, Some(8), Some(4))])
        .encode()
        .expect("encode");
    assert!(EpochFile::decode(&at_end).is_some());
}

/// A crash between writing the new file and its rename leaves the old one,
/// version 1 or 2, and the temporary is never read.
#[test]
fn a_crash_before_the_rename_keeps_the_old_file() {
    let olds = [
        None,
        Some(version_1(&[base(5, None, None)])),
        Some(
            file(vec![base(5, Some(4), Some(4))])
                .encode()
                .expect("encode"),
        ),
    ];
    for old in olds {
        let dir = tempfile::tempdir().expect("tempdir");
        if let Some(old) = &old {
            std::fs::write(dir.path().join(FILE_NAME), old).expect("write");
        }
        let before = load(dir.path()).expect("load");
        // Stop after the temporary is synced, before the rename.
        crash_point::watch(dir.path(), Some(2));
        let next = file(vec![
            base(5, Some(4), Some(4)),
            base(20, Some(19), Some(10)),
        ]);
        let err = store(dir.path(), &next).expect_err("crashed");
        crash_point::unwatch(dir.path());
        assert_eq!(err.to_string(), "stopped at a crash point");
        assert!(state_file::temporary(dir.path(), FILE_NAME).exists());
        assert_eq!(load(dir.path()).expect("load"), before);
    }
}

/// Two bases name the same re-form when their log ids match, whatever
/// offsets each recorded.
#[test]
fn the_same_epoch_leaves_the_offsets_out() {
    assert!(base(9, None, None).same_epoch(&base(9, Some(8), Some(6))));
    assert!(!base(9, None, None).same_epoch(&base(10, None, None)));
    assert!(EpochBase::same_epochs(
        &[base(9, None, None)],
        &[base(9, Some(9), None)]
    ));
    assert!(!EpochBase::same_epochs(&[base(9, None, None)], &[]));
}
