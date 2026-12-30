use felix_broker::{CreatedBy, CreationToken, GroupEntry, GroupOp};
use felix_storage::log::Index;

use super::*;

/// `producers.forgotten` bytes: the cut batches table `(producer,
/// sequence)`, then the tombstones `(producer, sequence, last offset)`.
fn forgotten_bytes(cuts: &[(u64, u64)], tombstones: &[(u64, u64, u64)]) -> Vec<u8> {
    let mut body = (cuts.len() as u32).to_be_bytes().to_vec();
    for (id, sequence) in cuts {
        body.extend_from_slice(&id.to_be_bytes());
        body.extend_from_slice(&sequence.to_be_bytes());
    }
    body.extend_from_slice(&(tombstones.len() as u32).to_be_bytes());
    for (id, sequence, last) in tombstones {
        body.extend_from_slice(&id.to_be_bytes());
        body.extend_from_slice(&sequence.to_be_bytes());
        body.extend_from_slice(&last.to_be_bytes());
    }
    let mut bytes = 0x464C_5046u32.to_be_bytes().to_vec();
    bytes.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
    bytes.extend_from_slice(&body);
    bytes
}

/// Producer 7, forgotten by a purge after its batch 3, whose last record
/// was at offset 20.
fn forgotten() -> ForgottenProducers {
    ForgottenProducers::decode(&forgotten_bytes(&[], &[(7, 3, 20)])).expect("forgotten")
}

/// [`forgotten`] plus producer 8, forgotten after its batch 5 at offset 40.
fn two_forgotten() -> ForgottenProducers {
    ForgottenProducers::decode(&forgotten_bytes(&[], &[(7, 3, 20), (8, 5, 40)])).expect("forgotten")
}

fn groups() -> GroupTable {
    let mut table = GroupTable::default();
    let cre = CreationToken {
        term: 2,
        index: 0,
        by: CreatedBy::Hydrate,
    };
    let entry = GroupEntry {
        group: "billing".to_owned(),
        op: GroupOp::Advance { cre, to: 4 },
    };
    table.apply(2, 5, &entry);
    table
}

/// A purge snapshot's floor: the carried trim at offset 9 naming floor 6.
fn floors() -> CarriedFloor {
    CarriedFloor {
        offset: 9,
        floor: 6,
        headers: Bytes::from_static(b"trimmed"),
    }
}

/// A member that predates purges reads a purge snapshot as cut batches and
/// refuses it, rather than loading it without its floors.
#[test]
fn an_older_reader_refuses_a_purge_snapshot() {
    let bytes = StreamSnapshot {
        purge: Some(floors()),
        ..StreamSnapshot::default()
    }
    .encode();
    assert!(ForgottenProducers::decode(&bytes).is_err());
}

/// A member that predates next offsets refuses a snapshot that carries one,
/// in every layout it knows, rather than take its end from the index.
#[test]
fn an_older_reader_refuses_a_snapshot_with_a_next_offset() {
    for purge in [None, Some(floors())] {
        let bytes = StreamSnapshot {
            forgotten: forgotten(),
            groups: groups(),
            purge,
            next_offset: Some(31),
            switched: false,
        }
        .encode();
        assert!(ForgottenProducers::decode(&bytes).is_err());
        assert_ne!(bytes[..4], MAGIC.to_be_bytes());
        assert_ne!(bytes[..4], PURGE_MAGIC.to_be_bytes());
    }
}

/// A snapshot written before next offsets ends one past its last index.
#[test]
fn an_older_snapshot_ends_one_past_its_last_index() {
    for purge in [None, Some(floors())] {
        let old = StreamSnapshot {
            forgotten: forgotten(),
            groups: groups(),
            purge,
            next_offset: None,
            switched: false,
        }
        .encode();
        let read = StreamSnapshot::decode(&old).expect("decoded");
        assert_eq!(read.next_offset, None);
        assert_eq!(read.end_after(9).expect("end"), 10);
    }
    let new = StreamSnapshot {
        next_offset: Some(31),
        ..StreamSnapshot::default()
    };
    assert_eq!(new.end_after(9).expect("end"), 31);
}

/// **A switched snapshot with no end is refused, not read as one past its
/// index.** Past the offset-rule marker an index is no offset, so a guessed
/// end would set this member's offsets apart from the others'.
#[test]
fn a_switched_snapshot_without_an_end_is_refused() {
    let broken = StreamSnapshot {
        switched: true,
        ..StreamSnapshot::default()
    };
    assert!(broken.end_after(9).is_err());
}

/// Every combination of carried state loads back as it was built.
#[test]
fn a_stream_snapshot_round_trips() {
    assert_eq!(two_forgotten().sequence(8), Some(5));
    for forgotten in [ForgottenProducers::default(), forgotten(), two_forgotten()] {
        for groups in [GroupTable::default(), groups()] {
            for purge in [None, Some(floors())] {
                for (next_offset, switched) in [
                    (None, false),
                    (Some(0), false),
                    (Some(31), false),
                    (Some(31), true),
                ] {
                    let snapshot = StreamSnapshot {
                        forgotten: forgotten.clone(),
                        groups: groups.clone(),
                        purge: purge.clone(),
                        next_offset,
                        switched,
                    };
                    let decoded = StreamSnapshot::decode(&snapshot.encode()).expect("decoded");
                    assert_eq!(decoded, snapshot);
                }
            }
        }
    }
}

/// **A snapshot whose forgotten producers hold a cut batch is refused**, in
/// every layout. Builds before batch entries wrote one; this build cannot
/// read the batch it names, and every member that installs the snapshot
/// must refuse it alike.
#[test]
fn a_snapshot_whose_forgotten_producers_hold_a_cut_is_refused() {
    let held = forgotten().encode();
    let cut = forgotten_bytes(&[(7, 3)], &[(8, 5, 40)]);
    for groups in [GroupTable::default(), groups()] {
        for purge in [None, Some(floors())] {
            for next_offset in [None, Some(31)] {
                let mut bytes = StreamSnapshot {
                    forgotten: forgotten(),
                    groups: groups.clone(),
                    purge: purge.clone(),
                    next_offset,
                    switched: false,
                }
                .encode()
                .to_vec();
                assert!(StreamSnapshot::decode(&bytes).is_ok());
                let at = bytes
                    .windows(held.len())
                    .position(|window| window == held.as_slice())
                    .expect("the forgotten producers");
                bytes.splice(at..at + held.len(), cut.iter().copied());
                if at > 0 {
                    bytes[at - 4..at].copy_from_slice(&(cut.len() as u32).to_be_bytes());
                    let crc = crc32fast::hash(&bytes[8..]);
                    bytes[4..8].copy_from_slice(&crc.to_be_bytes());
                }
                let err = StreamSnapshot::decode(&bytes).expect_err("a cut");
                assert!(
                    err.to_string().contains("cut by a leader change"),
                    "{groups:?} {purge:?} {next_offset:?}: {err}"
                );
            }
        }
    }
}

/// Without group writes the data is the older layout, byte for byte, so a
/// member that predates group tables reads it.
#[test]
fn a_snapshot_without_groups_keeps_the_older_layout() {
    let only_forgotten = StreamSnapshot {
        forgotten: forgotten(),
        groups: GroupTable::default(),
        purge: None,
        next_offset: None,
        switched: false,
    };
    assert_eq!(
        only_forgotten.encode().as_ref(),
        forgotten().encode().as_slice()
    );
    assert!(StreamSnapshot::default().encode().is_empty());
}

/// A damaged byte anywhere, or data cut short, is refused rather than
/// loaded as a smaller table.
#[test]
fn a_damaged_stream_snapshot_is_refused() {
    for purge in [None, Some(floors())] {
        for (next_offset, switched) in [(None, false), (Some(31), false), (Some(31), true)] {
            refused_when_damaged(purge.clone(), next_offset, switched);
        }
    }
}

fn refused_when_damaged(purge: Option<CarriedFloor>, next_offset: Option<u64>, switched: bool) {
    let bytes = StreamSnapshot {
        forgotten: forgotten(),
        groups: groups(),
        purge,
        next_offset,
        switched,
    }
    .encode();
    for at in 0..bytes.len() {
        let mut damaged = bytes.to_vec();
        damaged[at] ^= 1;
        assert!(StreamSnapshot::decode(&damaged).is_err(), "at {at}");
    }
    for len in 1..bytes.len() {
        assert!(StreamSnapshot::decode(&bytes[..len]).is_err(), "at {len}");
    }
}

/// The envelope never carries an empty table: that state is the older
/// layout, so the envelope with one is refused.
#[test]
fn an_envelope_with_an_empty_table_is_refused() {
    let table = GroupTable::default().encode();
    let mut body = 0u32.to_be_bytes().to_vec();
    body.extend_from_slice(&table);
    let mut bytes = MAGIC.to_be_bytes().to_vec();
    bytes.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
    bytes.extend_from_slice(&body);
    assert!(StreamSnapshot::decode(&bytes).is_err());
}

/// A stream group's snapshot store reads the next offset from the first
/// bytes of an FLSO layout, and finds none in any other.
#[test]
fn the_next_offset_is_read_from_the_head_of_the_data() {
    let carried = StreamSnapshot {
        forgotten: forgotten(),
        groups: groups(),
        purge: Some(floors()),
        next_offset: Some(57),
        switched: false,
    }
    .encode();
    let prefix = &carried[..felix_storage::raft_log::SNAPSHOT_END_PREFIX];
    assert_eq!(
        StreamSnapshot::next_offset_of(prefix).map(|carried| carried.end),
        Some(57)
    );
    assert_eq!(StreamSnapshot::next_offset_of(&prefix[..12]), None);
    let older = StreamSnapshot {
        next_offset: None,
        ..StreamSnapshot::decode(&carried).expect("decodes")
    }
    .encode();
    assert_eq!(StreamSnapshot::next_offset_of(&older), None);
    assert_eq!(StreamSnapshot::next_offset_of(&[]), None);
    assert_eq!(
        StreamSnapshot::next_offset_of(prefix).map(|carried| carried.switched),
        Some(false)
    );
}

/// A snapshot past the offset-rule marker says so in its first bytes, so a
/// member that restarts its log over it takes the rule the others hold.
#[test]
fn a_switched_snapshot_carries_its_rule_in_the_head_of_the_data() {
    let switched = StreamSnapshot {
        forgotten: forgotten(),
        groups: groups(),
        purge: None,
        next_offset: Some(57),
        switched: true,
    }
    .encode();
    assert_eq!(
        StreamSnapshot::next_offset_of(&switched[..felix_storage::raft_log::SNAPSHOT_END_PREFIX]),
        Some(felix_storage::raft_log::CarriedEnd {
            end: 57,
            switched: true,
        })
    );
    assert!(StreamSnapshot::decode(&switched).expect("decodes").switched);
}

/// A learner pulls a re-form base from the snapshot's floor only while that
/// offset is also an index: once the snapshot carries a next offset it
/// starts at 0 and lets a voter's chunk raise it.
#[test]
fn a_base_pull_starts_at_the_floor_only_while_it_is_an_index() {
    let mut snapshot = StreamSnapshot {
        forgotten: forgotten(),
        groups: groups(),
        purge: Some(floors()),
        next_offset: None,
        switched: false,
    };
    assert_eq!(crate::raft::base_pull::pull_floor(&snapshot), 6);
    snapshot.next_offset = Some(57);
    assert_eq!(crate::raft::base_pull::pull_floor(&snapshot), 0);
    snapshot.purge = None;
    assert_eq!(crate::raft::base_pull::pull_floor(&snapshot), 0);
}

/// A stream group's snapshot store hands a purge the end its snapshot
/// carries; a cache group's counts one offset per entry.
#[tokio::test]
async fn a_stream_groups_snapshot_store_reads_the_carried_end() {
    use felix_storage::raft_log::{SnapshotId, StoredSnapshot};

    let data = StreamSnapshot {
        forgotten: forgotten(),
        groups: groups(),
        purge: None,
        next_offset: Some(57),
        switched: false,
    }
    .encode();
    let last = SnapshotId {
        term: 3,
        index: Index::new(40),
    };
    for (kind, end) in [
        (crate::ShardKind::Stream, 57),
        (crate::ShardKind::Cache, 41),
    ] {
        let dir = tempfile::tempdir().expect("dir");
        let store = crate::raft::group::snapshot_store(dir.path(), kind, None).expect("open");
        let snapshot = StoredSnapshot {
            last: Some(last),
            meta: Bytes::new(),
            data: data.clone(),
        };
        assert!(store.install(snapshot.clone()).await.expect("install"));
        assert_eq!(store.covered_end(), Some((last, end)), "{kind:?}");

        // With a keyring, both stream and cache snapshots are sealed on disk
        // and still report their carried end.
        let sealed_dir = tempfile::tempdir().expect("sealed dir");
        let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
        let keys = felix_storage::encryption::SegmentKeys::new(
            felix_storage::encryption::Keyring::create(b"t", tenant.public_key(), 0)
                .expect("keyring")
                .1,
        );
        let sealed =
            crate::raft::group::snapshot_store(sealed_dir.path(), kind, Some(keys.clone()))
                .expect("open sealed");
        assert!(sealed.install(snapshot).await.expect("install sealed"));
        let on_disk = std::fs::read(sealed_dir.path().join("raft-snapshot")).expect("read");
        assert!(on_disk.starts_with(b"FXSN"), "{kind:?} snapshot not sealed");
        assert_eq!(sealed.covered_end(), Some((last, end)), "{kind:?}");
        let reopened = crate::raft::group::snapshot_store(sealed_dir.path(), kind, Some(keys))
            .expect("reopen sealed");
        assert_eq!(reopened.covered_end(), Some((last, end)), "{kind:?}");
    }
}
