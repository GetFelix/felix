//! The committed seeds of the `raft_purged` and `raft_snapshot` fuzz targets
//! are files the code itself writes, so a format change that leaves them
//! behind fails here. `FELIX_BLESS_FUZZ_SEEDS=1` rewrites them.

use crate::log::Index;
use std::path::PathBuf;

use bytes::Bytes;
use tempfile::tempdir;

use crate::raft_log::purged::{self, Purged};
use crate::raft_log::snapshot::{self, SnapshotId, StoredSnapshot};

fn seeds(target: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fuzz/seeds")
        .join(target)
}

fn check(target: &str, name: &str, bytes: &[u8]) {
    let path = seeds(target).join(name);
    if std::env::var_os("FELIX_BLESS_FUZZ_SEEDS").is_some() {
        std::fs::create_dir_all(path.parent().expect("parent")).expect("seed dir");
        std::fs::write(&path, bytes).expect("write seed");
    }
    let committed = std::fs::read(&path).unwrap_or_else(|_| {
        panic!(
            "{} is missing; run with FELIX_BLESS_FUZZ_SEEDS=1",
            path.display()
        )
    });
    assert_eq!(
        committed,
        bytes,
        "{} is stale; run with FELIX_BLESS_FUZZ_SEEDS=1",
        path.display()
    );
}

#[test]
fn purged_seeds_are_what_the_code_writes() {
    for (name, purged) in [
        (
            "first",
            Purged {
                switched: false,
                index: Index::new(0),
                generation: 1,
                end: None,
            },
        ),
        (
            "later",
            Purged {
                switched: false,
                index: Index::new(41_000),
                generation: 7,
                end: None,
            },
        ),
    ] {
        let dir = tempdir().expect("dir");
        purged::store(dir.path(), &purged).expect("store");
        let bytes = std::fs::read(dir.path().join(purged::FILE_NAME)).expect("read");
        check("raft_purged", name, &bytes);
    }
}

#[test]
fn snapshot_seeds_are_what_the_code_writes() {
    let cases = [
        (
            "empty",
            StoredSnapshot {
                last: None,
                meta: Bytes::new(),
                data: Bytes::new(),
            },
        ),
        (
            "small",
            StoredSnapshot {
                last: Some(SnapshotId {
                    term: 3,
                    index: Index::new(120),
                }),
                meta: Bytes::from_static(b"membership"),
                data: Bytes::from_static(b"state machine bytes"),
            },
        ),
    ];
    for (name, snapshot) in cases {
        let dir = tempdir().expect("dir");
        snapshot::store_in(dir.path(), None, &snapshot).expect("store");
        let bytes = std::fs::read(dir.path().join(snapshot::FILE_NAME)).expect("read");
        check("raft_snapshot", name, &bytes);
    }
}

/// `mark(1) offset(8) generation(8) first_index(8) payload`, the layout the
/// `raft_record` target reads.
#[test]
fn record_seeds_cover_every_kind_of_entry() {
    let record = |mark: u8, offset: u64, generation: u64, first: u64, payload: &[u8]| {
        let mut out = vec![mark];
        for word in [offset, generation, first] {
            out.extend_from_slice(&word.to_be_bytes());
        }
        out.extend_from_slice(payload);
        out
    };
    check("raft_record", "command", &record(0, 10, 3, 0, b"set k v"));
    check(
        "raft_record",
        "blank",
        &record(1, 11, 3, 0, &3u64.to_be_bytes()),
    );
    let voters: Vec<u8> = [1u64, 2, 3]
        .iter()
        .flat_map(|id| id.to_be_bytes())
        .collect();
    check("raft_record", "membership", &record(2, 12, 3, 0, &voters));
    check(
        "raft_record",
        "purged",
        &record(0, 4, 3, 10, b"below the first index"),
    );
}

/// Found by the `raft_purged` target: the reserved bytes were ignored, so two
/// different files meant one id. The snapshot file already refuses them.
#[test]
fn a_purged_file_with_reserved_bytes_set_is_refused() {
    let mut bytes = Purged {
        switched: false,
        index: Index::new(5),
        generation: 2,
        end: None,
    }
    .encode();
    bytes[6] = 0xc2;
    let crc = crate::segment::format::crc32(&[&bytes[0..24]]);
    bytes[24..28].copy_from_slice(&crc.to_be_bytes());
    assert_eq!(Purged::decode(&bytes), None);
}

/// A purged id whose entry ends at index + 1 keeps the version 1 bytes; one
/// that ends elsewhere is version 2 and reads back with its end. A version
/// 2 file spelling index + 1 is refused, so one end has one encoding.
#[test]
fn a_purged_end_is_written_only_when_it_is_not_the_next_index() {
    let plain = Purged::ending_at(Index::new(5), 2, 6, false);
    let bytes = plain.encode();
    assert_eq!((bytes.len(), &bytes[4..6]), (28, &[0, 1][..]));
    assert_eq!(Purged::decode(&bytes), Some(plain));

    let ending = Purged::ending_at(Index::new(5), 2, 9, false);
    let bytes = ending.encode();
    assert_eq!((bytes.len(), &bytes[4..6]), (36, &[0, 2][..]));
    let read = Purged::decode(&bytes).expect("decodes");
    assert_eq!((read, read.end()), (ending, 9));

    let mut spelled = bytes.clone();
    spelled[24..32].copy_from_slice(&6u64.to_be_bytes());
    let crc = crate::segment::format::crc32(&[&spelled[..32]]);
    spelled[32..36].copy_from_slice(&crc.to_be_bytes());
    assert_eq!(Purged::decode(&spelled), None);
}

#[test]
fn a_switched_purged_id_is_version_3_with_its_end_always_written() {
    // Even an end at index + 1 is written, so the version alone says the
    // rule; an older build refuses version 3.
    for end in [6, 9] {
        let switched = Purged::ending_at(Index::new(5), 2, end, true);
        let bytes = switched.encode();
        assert_eq!((bytes.len(), &bytes[4..6]), (36, &[0, 3][..]));
        let read = Purged::decode(&bytes).expect("decodes");
        assert_eq!((read, read.end(), read.switched), (switched, end, true));
    }
    let plain =
        Purged::decode(&Purged::ending_at(Index::new(5), 2, 9, false).encode()).expect("decodes");
    assert!(!plain.switched);
}
