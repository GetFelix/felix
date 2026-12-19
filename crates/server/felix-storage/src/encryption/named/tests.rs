use std::collections::BTreeSet;
use std::path::Path;

use tempfile::tempdir;

use super::*;
use crate::encryption::{SALT_LEN, SegmentSalt};
use crate::log::Index;
use crate::segment::format::SegmentHeader;
use crate::segment::frame::{FrameSegmentHeader, SegmentSeal};

fn seal(key_id: DataKeyId) -> SegmentSeal {
    SegmentSeal {
        key_id,
        salt: SegmentSalt::from_bytes([7; SALT_LEN]),
    }
}

/// A sealed file's first bytes: magic, format 1, the key id, then filler.
fn sealed_file(magic: &[u8; 4], key_id: DataKeyId) -> Vec<u8> {
    let mut out = magic.to_vec();
    out.extend_from_slice(&1u16.to_be_bytes());
    out.extend_from_slice(&key_id.to_be_bytes());
    out.extend_from_slice(&[0; 40]);
    out
}

fn write(dir: &Path, name: &str, bytes: &[u8]) {
    std::fs::write(dir.join(name), bytes).expect("write");
}

fn exactly(ids: &[DataKeyId]) -> Named {
    Named::Exactly(ids.iter().copied().collect::<BTreeSet<_>>())
}

#[test]
fn every_sealed_kind_names_its_key_and_plaintext_names_none() {
    let dir = tempdir().unwrap();
    let records = SegmentHeader::sealed(0, 1, seal(3)).encode();
    write(dir.path(), "00000000000000000000.log", &records);
    let frames = FrameSegmentHeader {
        base_offset: 0,
        first_index: Index::new(1),
        created_at_micros: 1,
        switched: false,
        seal: Some(seal(5)),
    }
    .encode();
    write(dir.path(), "frames-1.log", &frames);
    write(dir.path(), "raft-snapshot", &sealed_file(b"FXSN", 7));
    write(dir.path(), "head", &sealed_file(b"FXSF", 9));
    write(
        dir.path(),
        "00000000000000000002.log",
        &SegmentHeader::new(2, 1).encode(),
    );
    write(dir.path(), "epochs", b"plain bookkeeping");
    std::fs::create_dir(dir.path().join("base-staging")).unwrap();
    write(
        &dir.path().join("base-staging"),
        "staged",
        &sealed_file(b"FXSF", 11),
    );

    assert_eq!(named_keys(dir.path()).unwrap(), exactly(&[3, 5, 7, 9, 11]));
}

#[test]
fn a_torn_segment_header_makes_the_scan_unsure() {
    let dir = tempdir().unwrap();
    let records = SegmentHeader::sealed(0, 1, seal(3)).encode();
    write(dir.path(), "00000000000000000000.log", &records[..10]);
    assert!(matches!(named_keys(dir.path()).unwrap(), Named::Unsure(_)));
}

#[test]
fn an_offloaded_shard_makes_the_scan_unsure() {
    let dir = tempdir().unwrap();
    write(dir.path(), "head", &sealed_file(b"FXSF", 2));
    write(dir.path(), "offload.manifest", b"anything");
    assert!(matches!(named_keys(dir.path()).unwrap(), Named::Unsure(_)));
}

#[cfg(feature = "raft")]
#[test]
fn a_kept_copy_names_its_keys_too() {
    let root = tempdir().unwrap();
    let shard = root.path().join("t_ns_s_0-00");
    std::fs::create_dir(&shard).unwrap();
    write(&shard, "head", &sealed_file(b"FXSF", 4));
    let kept = root
        .path()
        .join(".kept")
        .join("t_ns_s_0-00.00000000000000a1");
    std::fs::create_dir_all(&kept).unwrap();
    write(&kept, "raft-snapshot", &sealed_file(b"FXSN", 2));
    assert_eq!(named_keys(&shard).unwrap(), exactly(&[2, 4]));
}
