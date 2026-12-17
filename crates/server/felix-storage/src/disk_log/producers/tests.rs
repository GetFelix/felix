use super::*;

/// The payloads of `producer`'s batch `sequence`, distinct for every batch.
fn payloads(producer: u64, sequence: u64, len: usize) -> Vec<Vec<u8>> {
    (0..len)
        .map(|i| format!("{producer}/{sequence}/{i}").into_bytes())
        .collect()
}

/// Observe a whole batch from `producer` at `first`, as an append would.
fn batch(state: &mut ProducerState, producer: u64, sequence: u64, first: Offset, len: usize) {
    let marks = RecordMark::for_batch(producer, sequence, len);
    for ((offset, mark), payload) in (first..).zip(marks).zip(payloads(producer, sequence, len)) {
        state.observe(offset, mark, marked_digest(mark, &payload));
    }
}

/// What a batch [`batch`] observed classifies as.
fn held(producer: u64, sequence: u64, first: Offset, last: Offset) -> ProducerSequence {
    let len = (last - first + 1) as usize;
    ProducerSequence::Held {
        first,
        last,
        digest: Some(PayloadDigest::of(payloads(producer, sequence, len))),
    }
}

#[test]
fn a_held_batch_is_found_and_the_next_is_expected() {
    let mut state = ProducerState::default();
    batch(&mut state, 7, 0, 0, 2);
    batch(&mut state, 7, 1, 2, 1);

    assert_eq!(state.classify(7, 0), held(7, 0, 0, 1));
    assert_eq!(state.classify(7, 1), held(7, 1, 2, 2));
    assert_eq!(state.classify(7, 2), ProducerSequence::Next);
    assert_eq!(state.classify(7, 5), ProducerSequence::Gap { expected: 2 });
    assert_eq!(state.classify(8, 0), ProducerSequence::Unknown);
    assert_eq!(state.next_sequence(7), Some(2));
    assert_eq!(state.next_sequence(8), None);
}

/// The digest is what tells a re-send from a different batch under the same
/// sequence, so it has to cover every record's bytes, their order and their
/// boundaries.
#[test]
fn a_held_batch_digest_tells_its_payloads_from_any_other() {
    let mut state = ProducerState::default();
    batch(&mut state, 7, 0, 0, 2);
    let ProducerSequence::Held {
        digest: Some(digest),
        ..
    } = state.classify(7, 0)
    else {
        panic!("held with a digest");
    };

    assert_eq!(digest, PayloadDigest::of(payloads(7, 0, 2)));
    for other in [
        vec![b"7/0/0".to_vec(), b"7/0/X".to_vec()],
        vec![b"7/0/1".to_vec(), b"7/0/0".to_vec()],
        vec![b"7/0/07/0/1".to_vec()],
        vec![b"7/0/0".to_vec(), b"7/0/1".to_vec(), Vec::new()],
        vec![b"7/0/0".to_vec()],
    ] {
        assert_ne!(digest, PayloadDigest::of(&other), "{other:?}");
    }
}

#[test]
fn a_sequence_older_than_the_window_is_expired() {
    let mut state = ProducerState::default();
    for sequence in 0..(WINDOW as u64 + 3) {
        batch(&mut state, 1, sequence, sequence, 1);
    }
    assert_eq!(state.classify(1, 2), ProducerSequence::Expired);
    assert_eq!(state.classify(1, 3), held(1, 3, 3, 3));
}

#[test]
fn a_batch_is_held_only_once_every_record_is() {
    let mut state = ProducerState::default();
    let marks: Vec<_> = RecordMark::for_batch(3, 0, 3).collect();
    let sent = payloads(3, 0, 3);
    state.observe(10, marks[0], marked_digest(marks[0], &sent[0]));
    state.observe(11, marks[1], marked_digest(marks[1], &sent[1]));
    assert_eq!(
        state.classify(3, 0),
        ProducerSequence::Partial {
            first: 10,
            held: 2,
            len: 3,
            digest: Some(PayloadDigest::of(&sent[..2])),
        }
    );
    assert!(state.is_open());

    state.observe(12, marks[2], marked_digest(marks[2], &sent[2]));
    assert!(!state.is_open());
    assert_eq!(state.classify(3, 0), held(3, 0, 10, 12));
}

/// A batch whose leader stopped partway is abandoned by whatever the log
/// holds next, and its sequence is owed again rather than half-held.
#[test]
fn a_record_that_does_not_continue_an_open_batch_abandons_it() {
    for next in [
        RecordMark::None,
        RecordMark::Opens(ProducerBatch {
            producer_id: 9,
            sequence: 0,
            len: 1,
        }),
    ] {
        let mut state = ProducerState::default();
        batch(&mut state, 3, 0, 0, 1);
        state.observe(1, RecordMark::for_batch(3, 1, 2).next().expect("first"), 0);
        state.observe(2, next, 0);
        assert!(!state.is_open());
        assert_eq!(
            state.classify(3, 1),
            ProducerSequence::Next,
            "after {next:?}"
        );
    }

    // Unmarked records are not observed while nothing is open, so the tail
    // moving past an open batch has to close it too.
    let mut state = ProducerState::default();
    state.observe(0, RecordMark::for_batch(3, 0, 2).next().expect("first"), 0);
    state.settle(1);
    assert!(state.is_open(), "nothing has been written after it yet");
    state.settle(2);
    assert_eq!(state.classify(3, 0), ProducerSequence::Unknown);
}

#[test]
fn a_continuation_without_its_opening_record_is_ignored() {
    let mut state = ProducerState::default();
    state.observe(4, RecordMark::Continues, 0);
    assert_eq!(state, ProducerState::default());
}

/// Retention decides how long a producer is remembered: once every batch it
/// wrote is gone, so is it, on every replica alike.
#[test]
fn a_producer_whose_batches_were_all_trimmed_is_forgotten() {
    let mut state = ProducerState::default();
    batch(&mut state, 1, 0, 0, 1);
    batch(&mut state, 2, 0, 1, 1);
    batch(&mut state, 2, 1, 2, 1);

    state.prune(2);
    assert_eq!(state.classify(1, 1), ProducerSequence::Unknown);
    assert_eq!(state.classify(2, 0), ProducerSequence::Expired);
    assert_eq!(state.classify(2, 1), held(2, 1, 2, 2));
    assert_eq!(state.classify(2, 2), ProducerSequence::Next);
}

/// A producer pruned away completely leaves a tombstone, so its re-send of a
/// first batch is not taken as a new producer's.
#[test]
fn a_producer_forgotten_by_a_purge_refuses_its_first_batch_again() {
    let mut state = ProducerState::default();
    batch(&mut state, 1, 0, 0, 2);
    batch(&mut state, 1, 1, 2, 1);
    batch(&mut state, 2, 0, 3, 1);

    state.prune(3);
    assert_eq!(state.classify(1, 0), ProducerSequence::Retired);
    assert_eq!(state.classify(1, 1), ProducerSequence::Retired);
    assert_eq!(state.classify(1, 2), ProducerSequence::Unknown);
    assert_eq!(state.classify(2, 0), held(2, 0, 3, 3));
    assert_eq!(
        state.tombstones().get(&1),
        Some(&Tombstone {
            sequence: 1,
            last: 2
        })
    );
    assert_eq!(state.carried().sequence(1), Some(1));
}

#[test]
fn past_the_bound_the_oldest_tombstone_is_dropped() {
    let mut state = ProducerState::default();
    let count = MAX_PRODUCERS as u64;
    for producer in 0..count {
        batch(&mut state, producer, 0, producer, 1);
    }
    state.prune(count);
    assert_eq!(state.tombstones().len(), MAX_PRODUCERS);
    batch(&mut state, count, 0, count, 1);
    state.prune(count + 1);

    assert_eq!(state.tombstones().len(), MAX_PRODUCERS);
    assert_eq!(state.classify(0, 0), ProducerSequence::Unknown);
    assert_eq!(state.classify(1, 0), ProducerSequence::Retired);
    assert_eq!(state.classify(count, 0), ProducerSequence::Retired);
}

#[test]
fn tombstones_round_trip_in_the_forgotten_file_and_the_snapshot_data() {
    let mut state = ProducerState::of_raft_log();
    batch(&mut state, 5, 0, 0, 1);
    batch(&mut state, 6, 0, 1, 1);
    state.prune(2);
    let saved = state.saved();
    assert_eq!(saved.tombstones.len(), 2);
    let file = encode_saved(&saved);
    assert_eq!(decode_saved(&file), Ok(saved.clone()));

    let mut restored = ProducerState::default();
    restored.restore(decode_saved(&file).expect("file"));
    assert_eq!(restored.classify(5, 0), ProducerSequence::Retired);

    let carried = state.carried();
    assert_eq!(
        ForgottenProducers::decode(&carried.encode()),
        Ok(carried.clone())
    );
    // Without tombstones the data is the older layout, byte for byte.
    let none = ForgottenProducers::default();
    assert_eq!(none.encode(), encode_forgotten(&HashMap::default()));
    let mut installed = ProducerState::of_raft_log();
    installed.install(2, carried);
    assert_eq!(installed.classify(6, 0), ProducerSequence::Retired);
}

#[test]
fn past_the_bound_the_producer_written_longest_ago_is_forgotten() {
    let mut state = ProducerState::default();
    for producer in 0..MAX_PRODUCERS as u64 {
        batch(&mut state, producer, 0, producer, 1);
    }
    // Producer 0 writes again, so producer 1 is now the coldest.
    batch(&mut state, 0, 1, MAX_PRODUCERS as u64, 1);
    batch(&mut state, u64::MAX, 0, MAX_PRODUCERS as u64 + 1, 1);

    assert_eq!(state.len(), MAX_PRODUCERS);
    assert_eq!(state.classify(1, 1), ProducerSequence::Unknown);
    assert_eq!(state.classify(0, 2), ProducerSequence::Next);
    assert_eq!(state.classify(u64::MAX, 1), ProducerSequence::Next);
}

#[test]
fn a_sequence_that_skips_restarts_the_window() {
    let mut state = ProducerState::default();
    batch(&mut state, 1, 0, 0, 1);
    batch(&mut state, 1, 5, 1, 1);
    assert_eq!(state.classify(1, 0), ProducerSequence::Expired);
    assert_eq!(state.classify(1, 5), held(1, 5, 1, 1));
}

#[test]
fn the_snapshot_round_trips_and_refuses_damage() {
    let mut state = ProducerState::default();
    batch(&mut state, 1, 0, 0, 2);
    batch(&mut state, 2, 4, 2, 1);
    state.observe(3, RecordMark::for_batch(1, 1, 3).next().expect("first"), 5);
    // A batch with no digest has to keep having none rather than read back
    // as some value.
    state
        .producers
        .get_mut(&2)
        .expect("producer 2")
        .recent
        .back_mut()
        .expect("batch")
        .digest = None;

    let bytes = encode(&state, 4);
    let (decoded, as_of) = decode(&bytes).expect("decodes");
    assert_eq!((&decoded, as_of), (&state, 4));
    assert_eq!(decoded.classify(1, 0), held(1, 0, 0, 1));
    assert_eq!(
        decoded.classify(2, 4),
        ProducerSequence::Held {
            first: 2,
            last: 2,
            digest: None
        }
    );
    assert!(matches!(
        decoded.classify(1, 1),
        ProducerSequence::Partial {
            digest: Some(_),
            ..
        }
    ));

    let mut flipped = bytes.clone();
    let last = flipped.len() - 1;
    flipped[last] ^= 1;
    let unreadable = Err(StateRefused::Unreadable);
    assert_eq!(decode(&flipped), unreadable);
    assert_eq!(decode(&bytes[..bytes.len() - 1]), unreadable);
    assert_eq!(decode(&[]), unreadable);
}

/// Only the current snapshot version is read. A version 1 file, laid out by
/// hand as a build without digests wrote it, and the current layout under
/// any other version number are refused, so the open rebuilds from the log.
#[test]
fn a_snapshot_of_another_version_is_refused() {
    let mut body = vec![1u8];
    body.extend_from_slice(&1u64.to_be_bytes()); // producer_id
    body.extend_from_slice(&1u64.to_be_bytes()); // sequence
    body.extend_from_slice(&3u32.to_be_bytes()); // len
    body.extend_from_slice(&3u64.to_be_bytes()); // first
    body.extend_from_slice(&1u32.to_be_bytes()); // held
    body.extend_from_slice(&7u64.to_be_bytes()); // producer id
    body.extend_from_slice(&1u64.to_be_bytes()); // last_sequence
    body.extend_from_slice(&2u16.to_be_bytes()); // batches
    for (first, len) in [(0u64, 2u32), (2, 1)] {
        body.extend_from_slice(&first.to_be_bytes());
        body.extend_from_slice(&len.to_be_bytes());
    }
    let mut version_1 = Vec::new();
    version_1.extend_from_slice(&SNAPSHOT_MAGIC.to_be_bytes());
    version_1.extend_from_slice(&1u16.to_be_bytes());
    version_1.extend_from_slice(&0u16.to_be_bytes());
    version_1.extend_from_slice(&6u64.to_be_bytes()); // as_of
    version_1.extend_from_slice(&1u32.to_be_bytes()); // producers
    version_1.extend_from_slice(&crate::segment::format::crc32(&[&body]).to_be_bytes());
    version_1.extend_from_slice(&body);
    assert_eq!(decode(&version_1), Err(StateRefused::Unreadable));

    let mut state = ProducerState::default();
    batch(&mut state, 7, 0, 0, 2);
    let current = encode(&state, 2);
    assert_eq!(&current[4..6], &SNAPSHOT_VERSION.to_be_bytes());
    assert!(decode(&current).is_ok());
    for version in (1..SNAPSHOT_VERSION).chain([SNAPSHOT_VERSION + 1]) {
        let mut other = current.clone();
        other[4..6].copy_from_slice(&version.to_be_bytes());
        assert_eq!(
            decode(&other),
            Err(StateRefused::Unreadable),
            "version {version}"
        );
    }
}

/// A producer past 2^31 records leaves a 64-bit tombstone, and a wrapped
/// sequence is lifted toward one past it. Lifted against nothing it would
/// read as older than the tombstone.
#[test]
fn a_tombstone_gives_the_lift_basis_of_a_forgotten_producer() {
    let mut state = ProducerState::default();
    assert_eq!(state.lift_basis(7), None);
    let wrapped = (1u64 << 31) + 4;
    batch(&mut state, 7, wrapped, 0, 1);
    assert_eq!(state.lift_basis(7), Some(wrapped + 1));
    state.prune(1);
    assert_eq!(state.next_sequence(7), None);
    assert_eq!(state.lift_basis(7), Some(wrapped + 1));
    assert_eq!(state.lift_basis(8), None);
}

/// The ids `highest_known` answers from, found the slow way.
fn scanned(state: &ProducerState, ids: RangeInclusive<u64>) -> Option<u64> {
    state
        .producers
        .keys()
        .chain(state.tombstones.keys())
        .copied()
        .filter(|id| ids.contains(id))
        .max()
}

fn assert_index_matches(state: &ProducerState, step: usize) {
    let all: BTreeSet<u64> = state
        .producers
        .keys()
        .chain(state.tombstones.keys())
        .copied()
        .collect();
    assert_eq!(state.known, all, "step {step}");
    for (lo, hi) in [(0, 63), (8, 15), (20, 20), (40, 63), (0, u64::MAX)] {
        assert_eq!(
            state.highest_known(lo..=hi),
            scanned(state, lo..=hi),
            "step {step} range {lo}..={hi}"
        );
    }
}

/// The index of known ids follows every way the tables change: appends,
/// purges, a base reset, a snapshot install, a save and reload.
#[test]
fn the_known_id_index_matches_a_full_scan_after_any_operations() {
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move |bound: u64| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) % bound
    };
    let mut state = ProducerState::of_raft_log();
    let mut at: Offset = 0;
    let mut sequences = [0u64; 64];
    for step in 0..600 {
        match next(10) {
            0..=5 => {
                let id = next(64);
                batch(&mut state, id, sequences[id as usize], at, 1);
                sequences[id as usize] += 1;
                at += 1;
            }
            // Only the first record of a two-record batch: the producer
            // is known only until a purge, with no tombstone.
            6 if next(2) == 0 => {
                let id = next(64);
                let mark = RecordMark::for_batch(id, sequences[id as usize], 2)
                    .next()
                    .expect("a mark");
                let payload = payloads(id, sequences[id as usize], 2).remove(0);
                state.observe(at, mark, marked_digest(mark, &payload));
                sequences[id as usize] += 1;
                at += 1;
            }
            6 => state.prune(next(at + 1)),
            7 => state.forget_before(next(at + 1)),
            8 => {
                let carried = state.carried();
                let mut other = ProducerState::of_raft_log();
                other.install(at, carried);
                assert_index_matches(&other, step);
            }
            _ => {
                let (loaded, _) = decode(&encode(&state, at)).expect("snapshot");
                assert_eq!(loaded.known, loaded.producers.keys().copied().collect());
            }
        }
        assert_index_matches(&state, step);
    }
}

/// Past the table's bound the coldest producer is evicted, and the index
/// follows it out.
#[test]
fn the_known_id_index_follows_an_eviction() {
    let mut state = ProducerState::default();
    for id in 0..=MAX_PRODUCERS as u64 {
        batch(&mut state, id, 0, id, 1);
    }
    assert_eq!(state.len(), MAX_PRODUCERS);
    assert_eq!(state.highest_known(0..=0), None);
    assert_index_matches(&state, 0);
}

/// A snapshot as an earlier build laid it out: an open batch (`has_first`,
/// `pieces`) when given, the four cut tables with `counts` entries each, and
/// one producer whose batch has `pieces`.
fn old_snapshot(open: Option<(u8, u8)>, counts: [u32; 4], pieces: u32) -> Vec<u8> {
    let in_progress = |body: &mut Vec<u8>, has_first: u8, pieces: u8| {
        body.extend_from_slice(&1u64.to_be_bytes()); // producer_id
        body.extend_from_slice(&1u64.to_be_bytes()); // sequence
        body.extend_from_slice(&3u32.to_be_bytes()); // len
        body.push(has_first);
        body.extend_from_slice(&3u64.to_be_bytes()); // first
        body.extend_from_slice(&1u32.to_be_bytes()); // held
        body.extend_from_slice(&4u64.to_be_bytes()); // next
        body.push(pieces);
        body.extend_from_slice(&[0; 9]); // no digest
    };
    let mut body = Vec::new();
    match open {
        Some((has_first, pieces)) => {
            body.push(1);
            in_progress(&mut body, has_first, pieces);
        }
        None => body.push(0),
    }
    // Cut batches, then forgotten, evicted and carried ones.
    for (table, count) in counts.into_iter().enumerate() {
        body.extend_from_slice(&count.to_be_bytes());
        for _ in 0..count {
            match table {
                0 => in_progress(&mut body, 0, 1),
                2 => body.extend_from_slice(&[0; 24]),
                _ => body.extend_from_slice(&[0; 16]),
            }
        }
    }
    body.extend_from_slice(&7u64.to_be_bytes()); // producer id
    body.extend_from_slice(&0u64.to_be_bytes()); // last_sequence
    body.extend_from_slice(&1u16.to_be_bytes()); // batches
    body.extend_from_slice(&0u64.to_be_bytes()); // first
    body.extend_from_slice(&1u64.to_be_bytes()); // last
    body.extend_from_slice(&pieces.to_be_bytes());
    body.extend_from_slice(&[0; 9]); // no digest
    let mut out = Vec::new();
    out.extend_from_slice(&SNAPSHOT_MAGIC.to_be_bytes());
    out.extend_from_slice(&SNAPSHOT_VERSION.to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(&4u64.to_be_bytes()); // as_of
    out.extend_from_slice(&1u32.to_be_bytes()); // producers
    out.extend_from_slice(&crate::segment::format::crc32(&[&body]).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

/// **A snapshot that holds a cut batch is refused, never rebuilt past.** A
/// cut table that is not empty, a batch finished from pieces, or an open
/// batch without its first record or continued by a piece. The same layout
/// with every table empty reads as before.
#[test]
fn a_snapshot_that_holds_a_cut_is_refused() {
    let (state, as_of) = decode(&old_snapshot(Some((1, 0)), [0; 4], 0)).expect("no cut");
    assert_eq!(as_of, 4);
    assert_eq!(encode(&state, 4), old_snapshot(Some((1, 0)), [0; 4], 0));
    assert!(matches!(
        state.classify(1, 1),
        ProducerSequence::Partial { first: 3, .. }
    ));

    let mut cut = vec![
        old_snapshot(Some((0, 0)), [0; 4], 0),
        old_snapshot(Some((1, 1)), [0; 4], 0),
        old_snapshot(Some((0, 1)), [0; 4], 0),
        old_snapshot(None, [0; 4], 3),
    ];
    for table in 0..4 {
        let mut counts = [0; 4];
        counts[table] = 1;
        cut.push(old_snapshot(None, counts, 0));
    }
    let dir = tempfile::tempdir().expect("dir");
    for bytes in cut {
        assert_eq!(decode(&bytes).map(|_| ()), Err(StateRefused::HoldsCut));
        crate::fs::write(path_in(dir.path()), &bytes).expect("write");
        let err = load(dir.path(), None).expect_err("refused");
        assert!(err.to_string().contains("cut by a leader change"), "{err}");
    }
    assert_eq!(
        decode(&old_snapshot(Some((2, 0)), [0; 4], 0)).map(|_| ()),
        Err(StateRefused::Unreadable)
    );
}

/// **The forgotten file and a snapshot's carried producers refuse a cut
/// batch**: in the file's first table (alone, as the layout before the
/// carried table, or with it), or in the carried table.
#[test]
fn a_forgotten_file_or_carried_data_that_holds_a_cut_is_refused() {
    let one: HashMap<u64, u64> = [(7, 3)].into_iter().collect();
    let none = HashMap::default();
    let with_tables = |forgotten: &HashMap<u64, u64>, carried: &HashMap<u64, u64>| {
        let mut out = encode_forgotten(forgotten);
        let mut body = out.split_off(8);
        body.extend_from_slice(&encode_forgotten(carried)[8..]);
        body.extend_from_slice(&u64::MAX.to_be_bytes());
        out.truncate(4);
        out.extend_from_slice(&crate::segment::format::crc32(&[&body]).to_be_bytes());
        out.extend_from_slice(&body);
        out
    };
    assert_eq!(
        decode_saved(&with_tables(&none, &none)),
        Ok(SavedForgotten::default())
    );
    assert_eq!(
        with_tables(&none, &none),
        encode_saved(&SavedForgotten::default())
    );
    let dir = tempfile::tempdir().expect("dir");
    for bytes in [
        encode_forgotten(&one),
        with_tables(&one, &none),
        with_tables(&none, &one),
    ] {
        assert_eq!(decode_saved(&bytes), Err(StateRefused::HoldsCut));
        crate::fs::write(dir.path().join(forgotten_file_name()), &bytes).expect("write");
        let err = load_forgotten(dir.path(), None).expect_err("refused");
        assert!(err.to_string().contains("cut by a leader change"), "{err}");
    }

    // What a snapshot carries: the same first table, then tombstones.
    let mut state = ProducerState::of_raft_log();
    batch(&mut state, 5, 0, 0, 1);
    state.prune(1);
    let tombstones = state.carried().encode();
    assert_eq!(ForgottenProducers::decode(&tombstones), Ok(state.carried()));
    let mut with_cut = encode_forgotten(&one);
    let mut body = with_cut.split_off(8);
    body.extend_from_slice(&tombstones[12..]);
    with_cut.truncate(4);
    with_cut.extend_from_slice(&crate::segment::format::crc32(&[&body]).to_be_bytes());
    with_cut.extend_from_slice(&body);
    for bytes in [encode_forgotten(&one), with_cut] {
        assert_eq!(
            ForgottenProducers::decode(&bytes),
            Err(StateRefused::HoldsCut)
        );
    }
}

fn keyring() -> OpenKeyring {
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
        .expect("keyring")
        .1
}

#[test]
fn the_snapshot_is_sealed_under_a_keyring_and_rebuilt_when_it_does_not_open() {
    let dir = tempfile::tempdir().expect("dir");
    let keys = keyring();
    let mut state = ProducerState::default();
    batch(&mut state, 5, 0, 0, 2);
    store(dir.path(), Some(&keys), &state, 2).expect("store");
    let bytes = std::fs::read(dir.path().join(snapshot_file_name())).expect("read");
    assert!(crate::encryption::FileSeal::is_sealed(&bytes));

    let (loaded, as_of) = load(dir.path(), Some(&keys))
        .expect("load")
        .expect("present");
    assert_eq!(as_of, 2);
    assert_eq!(loaded.classify(5, 0), state.classify(5, 0));
    // Derived from the log, so one that does not open is simply absent.
    assert!(load(dir.path(), None).expect("load").is_none());
    assert!(load(dir.path(), Some(&keyring())).expect("load").is_none());
}

#[test]
fn a_clear_snapshot_still_loads_under_a_keyring() {
    let dir = tempfile::tempdir().expect("dir");
    let mut state = ProducerState::default();
    batch(&mut state, 5, 0, 0, 2);
    store(dir.path(), None, &state, 2).expect("store");
    assert!(load(dir.path(), Some(&keyring())).expect("load").is_some());
}

#[test]
fn the_forgotten_file_is_sealed_and_refused_without_its_keyring() {
    let dir = tempfile::tempdir().expect("dir");
    let keys = keyring();
    let mut state = ProducerState::of_raft_log();
    batch(&mut state, 5, 0, 0, 1);
    state.prune(1);
    let saved = state.saved();
    store_forgotten(dir.path(), Some(&keys), &saved).expect("store");
    let bytes = std::fs::read(dir.path().join(forgotten_file_name())).expect("read");
    assert!(crate::encryption::FileSeal::is_sealed(&bytes));
    assert_eq!(
        load_forgotten(dir.path(), Some(&keys)).expect("load"),
        saved
    );

    // It is the only record of what a purge took, so one that does not open
    // is damage, not absence.
    for other in [None, Some(keyring())] {
        let err = load_forgotten(dir.path(), other.as_ref()).expect_err("refused");
        assert!(matches!(err, crate::StorageError::Corruption(_)), "{err}");
    }

    // One written before the keyring still loads under it.
    store_forgotten(dir.path(), None, &saved).expect("store");
    assert_eq!(
        load_forgotten(dir.path(), Some(&keys)).expect("load"),
        saved
    );
}
