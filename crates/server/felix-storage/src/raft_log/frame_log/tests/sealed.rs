//! A log with a keyring: every segment it creates is sealed, and a sealed
//! segment that was reopened, cut or failed a write takes no more frames.

use felix_keys::HybridPrivateKey;

use super::*;
use crate::encryption::Keyring;
use crate::log::Index;
use crate::segment::frame::SEALED_FORMAT_VERSION;

fn keys() -> SegmentKeys {
    let tenant = HybridPrivateKey::generate().expect("tenant key");
    SegmentKeys::new(
        Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1,
    )
}

fn sealed_config(keys: &SegmentKeys) -> FrameLogConfig {
    FrameLogConfig {
        keys: Some(keys.clone()),
        ..config()
    }
}

fn open_sealed(dir: &Path, keys: &SegmentKeys) -> Result<FrameLog> {
    FrameLog::open(dir, LABEL, sealed_config(keys), START, None, &[])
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
