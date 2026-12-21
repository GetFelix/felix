//! A log with a keyring: every segment it creates is sealed, and a sealed
//! segment that was reopened, cut or failed a write takes no more frames.

use felix_keys::HybridPrivateKey;

use super::*;
use crate::encryption::Keyring;
use crate::log::Index;
use crate::segment::frame::{FRAME_HEADER_LEN, SEALED_FORMAT_VERSION};

pub(in crate::raft_log::frame_log) fn keys() -> SegmentKeys {
    let tenant = HybridPrivateKey::generate().expect("tenant key");
    SegmentKeys::new(
        Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1,
    )
}

pub(in crate::raft_log::frame_log) fn sealed_config(keys: &SegmentKeys) -> FrameLogConfig {
    FrameLogConfig {
        keys: Some(keys.clone()),
        ..config()
    }
}

pub(in crate::raft_log::frame_log) fn open_sealed(
    dir: &Path,
    keys: &SegmentKeys,
) -> Result<FrameLog> {
    FrameLog::open(dir, LABEL, sealed_config(keys), START, None, &[])
}

/// Entries 1 to `to` in a sealed log under `keys`, closed.
pub(in crate::raft_log::frame_log) fn filled_sealed(dir: &Path, keys: &SegmentKeys, to: u64) {
    let mut log = open_sealed(dir, keys).expect("open");
    append(&mut log, &history(1, to)).expect("append");
    log.sync().expect("sync");
}

/// The format version of the segment at `first`.
fn version(dir: &Path, first: u64) -> u16 {
    let bytes = std::fs::read(segment_path(dir, Index::new(first))).expect("read");
    u16::from_be_bytes([bytes[4], bytes[5]])
}

fn in_the_clear(dir: &Path, needle: &[u8]) -> bool {
    segment_files(dir).into_iter().any(|first| {
        let bytes = std::fs::read(segment_path(dir, Index::new(first))).expect("read");
        bytes.windows(needle.len()).any(|w| w == needle)
    })
}

#[test]
fn a_sealed_log_round_trips_and_reopens_the_same() {
    let dir = new_dir();
    let keys = keys();
    let mut log = open_sealed(dir.path(), &keys).expect("open");
    append(&mut log, &history(1, 20)).expect("append");
    let firsts = segment_files(dir.path());
    assert!(firsts.len() > 2, "the log rolled");
    assert!(
        firsts
            .iter()
            .all(|&first| version(dir.path(), first) == SEALED_FORMAT_VERSION)
    );
    assert_eq!(entries(&log, 1, 21), history(1, 20));
    log.sync().expect("sync");
    drop(log);
    assert!(!in_the_clear(dir.path(), b"record 1"));

    let log = open_sealed(dir.path(), &keys).expect("reopen");
    assert_eq!(entries(&log, 1, 21), history(1, 20));
    assert_eq!(entries(&log, 7, 9), history(7, 8));
    assert_eq!((log.next_index(), log.next_offset()), (Index::new(21), 21));
}

/// **An append after a reopen starts a new segment.** The reopened one may
/// have bytes past its end on the device that were sealed at the positions
/// the append would take.
#[test]
fn an_append_after_a_reopen_starts_a_new_segment() {
    let dir = new_dir();
    let keys = keys();
    let mut log = open_sealed(dir.path(), &keys).expect("open");
    append(&mut log, &history(1, 2)).expect("append");
    log.sync().expect("sync");
    drop(log);
    assert_eq!(segment_files(dir.path()), vec![1]);

    let mut log = open_sealed(dir.path(), &keys).expect("reopen");
    append(&mut log, &history(3, 3)).expect("append");
    // Its live name comes once the segment before it is synced.
    log.sync().expect("sync");
    assert_eq!(segment_files(dir.path()), vec![1, 3]);
    drop(log);
    let log = open_sealed(dir.path(), &keys).expect("reopen");
    assert_eq!(entries(&log, 1, 4), history(1, 3));
}

/// A reopened sealed segment that holds no frame is replaced, not rolled
/// from: a sealed segment always holds one.
#[test]
fn an_empty_reopened_segment_is_replaced() {
    let dir = new_dir();
    let keys = keys();
    drop(open_sealed(dir.path(), &keys).expect("open"));
    let before = std::fs::read(segment_path(dir.path(), Index::new(1))).expect("read");

    let mut log = open_sealed(dir.path(), &keys).expect("reopen");
    append(&mut log, &history(1, 2)).expect("append");
    assert_eq!(segment_files(dir.path()), vec![1]);
    let after = std::fs::read(segment_path(dir.path(), Index::new(1))).expect("read");
    // A new salt, so new keys.
    assert_ne!(before[..], after[..before.len()]);
    log.sync().expect("sync");
    drop(log);
    let log = open_sealed(dir.path(), &keys).expect("reopen");
    assert_eq!(entries(&log, 1, 3), history(1, 2));
}

/// **A cut sealed segment takes no more frames**: Raft writes the cut
/// indexes again, so their positions would be sealed twice. The entries
/// that replace them go into a new segment, at the cut or after it.
#[test]
fn truncation_in_a_sealed_log_survives_a_reopen() {
    let dir = new_dir();
    let keys = keys();
    let mut log = open_sealed(dir.path(), &keys).expect("open");
    append(&mut log, &history(1, 20)).expect("append");
    let firsts = segment_files(dir.path());
    for kept in [
        Some(firsts[2]),
        Some(firsts[2] - 1),
        Some(firsts[1] + 1),
        None,
    ] {
        log.truncate_after(kept.map(Index::new)).expect("truncate");
        let next = kept.map_or(1, |kept| kept + 1);
        assert_eq!(
            (log.next_index(), log.next_offset()),
            (Index::new(next), next)
        );
        // Raft writes the cut entries again, in a different term.
        let again: Vec<TestEntry> = (next..=20)
            .map(|index| normal(9, index, &format!("again {index}")))
            .collect();
        append(&mut log, &again).expect("append again");
        assert!(
            segment_files(dir.path()).contains(&next),
            "the entries after a cut start a segment"
        );
        log.sync().expect("sync");
        drop(log);
        log = open_sealed(dir.path(), &keys).expect("reopen");
        let mut want = history(1, next - 1);
        want.extend(again);
        assert_eq!(entries(&log, 1, 21), want, "after {kept:?}");
    }
}

/// A plaintext log that gains a keyring keeps its plaintext segments, and
/// its next append starts a sealed one: nothing new is written in the
/// clear.
#[test]
fn a_plaintext_log_seals_the_segments_it_starts_once_it_has_a_keyring() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 8);
    log.sync().expect("sync");
    drop(log);
    let plain = segment_files(dir.path());
    let keys = keys();
    let mut log = open_sealed(dir.path(), &keys).expect("open");
    append(&mut log, &history(9, 20)).expect("append");
    log.sync().expect("sync");
    let all = segment_files(dir.path());
    assert!(
        all.contains(&9),
        "the first append after the keyring starts a segment"
    );
    assert!(all.len() > plain.len());
    for first in &all {
        let want = if plain.contains(first) {
            FORMAT_VERSION_PLAIN
        } else {
            SEALED_FORMAT_VERSION
        };
        assert_eq!(version(dir.path(), *first), want, "segment {first}");
    }
    drop(log);
    let log = open_sealed(dir.path(), &keys).expect("reopen");
    assert_eq!(entries(&log, 1, 21), history(1, 20));
}

const FORMAT_VERSION_PLAIN: u16 = 9;

/// Without its keyring a sealed log's entries do not read, and the read is
/// refused as a missing key, not as damage.
#[test]
fn a_sealed_log_does_not_read_without_its_keyring() {
    let dir = new_dir();
    let keys = keys();
    let mut log = open_sealed(dir.path(), &keys).expect("open");
    append(&mut log, &history(1, 20)).expect("append");
    log.sync().expect("sync");
    drop(log);
    let err = open(dir.path(), None).expect_err("opened without its keyring");
    let StorageError::Corruption(err) = err else {
        panic!("refused as {err}");
    };
    assert!(
        matches!(err.kind, CorruptionKind::SegmentKey { .. }),
        "{err}"
    );
}

/// A frame that fits plain but not once sealed is refused before anything
/// is written.
#[test]
fn an_entry_too_large_once_sealed_is_refused() {
    assert!(fits_sealed(u64::from(MAX_FRAME_BYTES) + 4 - SEAL_TAG_LEN));
    assert!(!fits_sealed(
        u64::from(MAX_FRAME_BYTES) + 4 - SEAL_TAG_LEN + 1
    ));
}

/// **What a sealed directory holds reads without a key.** A re-form or a
/// start survey needs the ends, generations and offsets of a log kept as
/// evidence, and frame headers are stored in the clear. A read that needs
/// bodies, such as the membership survey, is still refused for want of
/// the key.
#[test]
fn held_reads_of_a_sealed_log_need_no_key_but_bodies_do() {
    use crate::raft_log::held;

    let keys = keys();
    let sealed = new_dir();
    let plain = new_dir();
    for (dir, config) in [
        (sealed.path(), sealed_config(&keys)),
        (plain.path(), config()),
    ] {
        let mut log = FrameLog::open(dir, LABEL, config, START, None, &[]).expect("open");
        append(&mut log, &history(1, 20)).expect("append");
        log.sync().expect("sync");
    }
    assert!(segment_files(sealed.path()).len() > 2, "the log rolled");

    let spacing = config().index_spacing_bytes;
    let read = |dir: &Path| held::read(dir, LABEL, spacing).expect("held read");
    assert_eq!(read(sealed.path()), read(plain.path()));
    assert_eq!(read(sealed.path()).last, Some(Index::new(20)));
    for index in [1, 7, 20] {
        let index = Index::new(index);
        assert_eq!(
            held::generation_at(sealed.path(), LABEL, spacing, index).expect("generation"),
            held::generation_at(plain.path(), LABEL, spacing, index).expect("generation"),
        );
        assert_eq!(
            held::next_offset_at(sealed.path(), LABEL, spacing, index).expect("offset"),
            held::next_offset_at(plain.path(), LABEL, spacing, index).expect("offset"),
        );
    }
    assert_eq!(
        held::generation_at(sealed.path(), LABEL, spacing, Index::new(21)).expect("generation"),
        None
    );

    let err = held::memberships(sealed.path(), LABEL, spacing, Index::new(1))
        .expect_err("bodies need the key");
    assert!(
        err.to_string().contains("sealed segment names data key"),
        "{err}"
    );
}

/// **Each segment the log rolls to after a rotation is sealed under the new
/// key**, and the whole log reads back, before and after a reopen, with
/// segments under every key.
#[test]
fn segments_rolled_after_a_rotation_take_the_new_key() {
    struct OneKey(std::sync::Arc<HybridPrivateKey>);
    impl crate::encryption::TenantKeys for OneKey {
        fn current(&self, _: &str) -> Option<std::sync::Arc<HybridPrivateKey>> {
            Some(std::sync::Arc::clone(&self.0))
        }
        fn by_id(
            &self,
            _: &str,
            id: felix_keys::KeyId,
        ) -> Option<std::sync::Arc<HybridPrivateKey>> {
            (self.0.public_key().id() == id).then(|| std::sync::Arc::clone(&self.0))
        }
    }
    let tenant = std::sync::Arc::new(HybridPrivateKey::generate().expect("tenant key"));
    let source =
        crate::encryption::KeyringSource::new("cluster", std::sync::Arc::new(OneKey(tenant)))
            .with_rotation(crate::encryption::RotationPolicy {
                max_age: std::time::Duration::from_secs(1 << 40),
                max_bytes: 1,
            });
    let dir = new_dir();
    let keys = source.open(dir.path(), "t").expect("open").expect("sealed");
    let mut log = open_sealed(dir.path(), &keys).expect("open");
    for entry in history(1, 20) {
        append(&mut log, &[entry]).expect("append");
        // A roll only starts a rotation; let it land before the next.
        keys.settle();
    }
    let rolled = segment_files(dir.path()).len();
    assert!(rolled > 2, "the log rolled");
    let held = keys.current().key_ids().count();
    assert!(held >= rolled - 1, "{held} keys for {rolled} segments");
    assert_eq!(entries(&log, 1, 21), history(1, 20));
    log.sync().expect("sync");
    drop(log);
    drop(keys);
    assert!(!in_the_clear(dir.path(), b"record 1"));

    let keys = source
        .open(dir.path(), "t")
        .expect("reopen")
        .expect("sealed");
    assert_eq!(keys.current().key_ids().count(), held, "every key stored");
    let mut log = open_sealed(dir.path(), &keys).expect("reopen");
    assert_eq!(entries(&log, 1, 21), history(1, 20));

    // A purge that removes the last segments under the oldest keys drops
    // those keys, and what is left still reads, before and after a reopen.
    log.purge_through(Index::new(12)).expect("purge");
    keys.settle();
    let left = segment_files(dir.path()).len();
    assert!(left < rolled, "the purge removed segments");
    let after = keys.current().key_ids().count();
    assert!(
        after < held,
        "the purged segments' keys went: {after} of {held}"
    );
    // One more than the segments: the last roll started a rotation whose
    // key no segment uses yet.
    assert!(after <= left + 1, "{after} keys for {left} segments");
    assert_eq!(entries(&log, 13, 21), history(13, 20));
    drop(log);
    drop(keys);
    let keys = source
        .open(dir.path(), "t")
        .expect("reopen")
        .expect("sealed");
    let log = open_sealed(dir.path(), &keys).expect("reopen");
    assert_eq!(entries(&log, 13, 21), history(13, 20));
}

#[test]
fn a_reencrypted_log_and_its_snapshot_name_one_new_key_and_read_back() {
    struct OneKey(std::sync::Arc<HybridPrivateKey>);
    impl crate::encryption::TenantKeys for OneKey {
        fn current(&self, _: &str) -> Option<std::sync::Arc<HybridPrivateKey>> {
            Some(std::sync::Arc::clone(&self.0))
        }
        fn by_id(
            &self,
            _: &str,
            id: felix_keys::KeyId,
        ) -> Option<std::sync::Arc<HybridPrivateKey>> {
            (self.0.public_key().id() == id).then(|| std::sync::Arc::clone(&self.0))
        }
    }
    let tenant = std::sync::Arc::new(HybridPrivateKey::generate().expect("tenant key"));
    let source =
        crate::encryption::KeyringSource::new("cluster", std::sync::Arc::new(OneKey(tenant)))
            .with_rotation(crate::encryption::RotationPolicy {
                max_age: std::time::Duration::from_secs(1 << 40),
                max_bytes: 1,
            });
    let dir = new_dir();
    let keys = source.open(dir.path(), "t").expect("open").expect("sealed");
    let mut log = open_sealed(dir.path(), &keys).expect("open");
    append(&mut log, &history(1, 20)).expect("append");
    let snapshot = crate::raft_log::snapshot::StoredSnapshot {
        last: None,
        meta: bytes::Bytes::from_static(b"snapshot meta"),
        data: bytes::Bytes::from(b"snapshot data ".repeat(9000)),
    };
    crate::raft_log::snapshot::store_in(dir.path(), Some(&keys.current()), &snapshot)
        .expect("store the snapshot");
    // A rotation still running in the background would add a key after
    // this count.
    keys.settle();
    let before = keys.current().key_ids().count();
    assert!(before > 2, "the log rotated");
    log.sync().expect("sync");
    drop(log);
    drop(keys);

    // A receive a crash cut short: never read, and removed when the log opens.
    let whole = std::fs::read(dir.path().join(crate::raft_log::snapshot::FILE_NAME)).expect("read");
    let receive = dir.path().join(crate::raft_log::snapshot::RECEIVE_NAME);
    std::fs::write(&receive, &whole[..100]).expect("a cut receive");

    let keys = source
        .open(dir.path(), "t")
        .expect("reopen")
        .expect("sealed");
    let done = crate::encryption::reencrypt_shard(dir.path(), &keys).expect("reencrypt");
    assert_eq!(done.removed, 1, "{done:?}");
    assert!(!receive.exists());
    assert_eq!(done.dropped, before, "{done:?}");
    assert_eq!(keys.current().key_ids().collect::<Vec<_>>(), vec![done.key]);
    assert_eq!(
        crate::encryption::named_keys(dir.path()).expect("scan"),
        crate::encryption::Named::Exactly([done.key].into()),
    );
    assert!(!in_the_clear(dir.path(), b"record 1"));
    let read = crate::raft_log::snapshot::read(dir.path(), Some(&keys.current()))
        .expect("read the snapshot")
        .expect("a snapshot");
    assert_eq!(read.meta, snapshot.meta);
    assert_eq!(read.data, snapshot.data);
    drop(keys);

    let keys = source
        .open(dir.path(), "t")
        .expect("reopen")
        .expect("sealed");
    let log = open_sealed(dir.path(), &keys).expect("reopen");
    assert_eq!(entries(&log, 1, 21), history(1, 20));
}

/// **`verify_all` checks a sealed log's every frame, and without the key says
/// which key it lacks** in place of opening.
#[test]
fn verify_all_checks_a_sealed_log_and_names_a_missing_key() {
    let dir = new_dir();
    let keys = keys();
    filled_sealed(dir.path(), &keys, 12);
    let verify = |keys: Option<&SegmentKeys>| {
        let config = FrameLogConfig {
            verify_all: true,
            keys: keys.cloned(),
            ..config()
        };
        FrameLog::open(dir.path(), LABEL, config, START, None, &[])
    };
    drop(verify(Some(&keys)).expect("a sound log"));
    let refused = verify(None).expect_err("no key");
    assert!(
        matches!(&refused, StorageError::Corruption(detail)
            if matches!(detail.kind, CorruptionKind::SegmentKey { .. })),
        "{refused}"
    );

    // The first frame's body, which an ordinary open does not read.
    let first = segment_path(dir.path(), Index::new(1));
    let mut bytes = std::fs::read(&first).expect("read");
    bytes[(SEALED_FRAME_SEGMENT_HEADER_LEN + FRAME_HEADER_LEN + 2) as usize] ^= 0xFF;
    std::fs::write(&first, bytes).expect("rot");
    drop(open_sealed(dir.path(), &keys).expect("an ordinary open"));
    let refused = verify(Some(&keys)).expect_err("rot");
    assert!(refused.to_string().contains("checksum"), "{refused}");
}
