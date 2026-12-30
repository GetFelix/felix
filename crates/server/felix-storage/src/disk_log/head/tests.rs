use super::*;

fn entry(offset: Offset, floor: Offset, headers: &'static str) -> HeadEntry {
    HeadEntry {
        offset,
        floor,
        headers: Bytes::from_static(headers.as_bytes()),
    }
}

fn head(entries: &[(Offset, Offset, &'static str)]) -> Head {
    Head::new(
        entries
            .iter()
            .map(|(offset, floor, headers)| entry(*offset, *floor, headers))
            .collect(),
    )
}

/// Only entries below the bound count, the largest floor wins, and among
/// entries with that floor the first one set it.
#[test]
fn the_floor_is_the_largest_applied_and_its_first_setter() {
    let mut head = head(&[
        (4, 3, "a"),
        (6, 5, "b"),
        (8, 2, "c"),
        (9, 5, "d"),
        (12, 7, "e"),
    ]);
    assert_eq!(head.floor(), 0);
    assert!(head.has_pending());

    head.apply(6);
    assert_eq!(head.floor(), 3);
    head.apply(10);
    assert_eq!(head.floor(), 5);
    assert_eq!(head.setter().map(|e| e.offset), Some(6), "the first with 5");
    assert!(head.has_pending());

    head.apply(13);
    assert_eq!(head.floor(), 7);
    assert!(!head.has_pending());
}

/// A truncation forgets the entries it cuts, which can lower the floor.
#[test]
fn truncation_forgets_the_entries_it_cuts() {
    let mut head = head(&[(4, 3, "a"), (6, 5, "b")]);
    head.apply(10);
    head.truncate_from(6);
    assert_eq!(head.floor(), 3);
    assert_eq!(head.entries().len(), 1);
    head.truncate_from(0);
    assert_eq!(head.floor(), 0);
    assert!(!head.has_pending());
}

/// Deleted records take their entries with them, and an entry the bound has
/// not passed stays pending.
#[test]
fn pruning_forgets_deleted_entries() {
    let mut head = head(&[(4, 3, "a"), (6, 5, "b"), (9, 8, "c")]);
    head.apply(7);
    head.prune_below(5);
    assert_eq!(head.floor(), 5);
    assert_eq!(head.entries().len(), 2);
    assert!(head.has_pending());
    head.apply(10);
    assert_eq!(head.floor(), 8);
}

/// Deletion stops at the floor, and at the record that set it when that
/// record sits below the floor, so the floor can always be read back.
#[test]
fn deletion_stops_at_the_floor_and_its_record() {
    let mut below = head(&[(4, 3, "a")]);
    assert_eq!(below.delete_bound(), None, "nothing applies yet");
    below.apply(5);
    assert_eq!(below.delete_bound(), Some(3));

    let mut past = head(&[(4, 9, "a")]);
    past.apply(5);
    assert_eq!(past.floor(), 9);
    assert_eq!(past.delete_bound(), Some(4));
}

#[test]
fn the_file_round_trips() {
    let entries = vec![entry(4, 3, "a"), entry(6, 5, ""), entry(9, 8, "headers")];
    assert_eq!(decode(&encode(17, &entries)), Some((17, entries)));
    assert_eq!(decode(&encode(0, &[])), Some((0, Vec::new())));
}

/// A file that is short, damaged anywhere, or longer than it says is not
/// used.
#[test]
fn a_damaged_file_is_not_used() {
    let bytes = encode(17, &[entry(4, 3, "a"), entry(6, 5, "headers")]);
    for len in 0..bytes.len() {
        assert_eq!(decode(&bytes[..len]), None, "cut to {len}");
    }
    for at in 0..bytes.len() {
        let mut flipped = bytes.clone();
        flipped[at] ^= 0x40;
        assert_eq!(decode(&flipped), None, "flipped at {at}");
    }
    let mut longer = bytes[..bytes.len() - HEAD_CRC_LEN].to_vec();
    longer.push(0);
    let crc = crate::segment::format::crc32(&[&longer]);
    longer.extend_from_slice(&crc.to_be_bytes());
    assert_eq!(decode(&longer), None, "a trailing byte");
}

/// A carried floor holds against trims applied at or below it: neither the
/// floor nor the headers a refused read gets change. A higher trim still
/// raises it, and the carried floor never moves the delete bound.
#[test]
fn a_trim_at_or_below_the_carried_floor_changes_nothing() {
    let mut head = head(&[(5, 3, "low"), (7, 4, "equal"), (12, 6, "high")]);
    head.carry(entry(9, 4, "carried"));
    head.carry(entry(8, 2, "lower carried"));
    assert_eq!(head.floor(), 4);
    head.apply(10);
    assert_eq!(head.floor(), 4);
    assert_eq!(
        head.setter().map(|e| e.headers.clone()),
        Some(Bytes::from_static(b"carried"))
    );
    assert_eq!(head.delete_bound(), Some(4), "from the record at 7");
    head.apply(13);
    assert_eq!(head.floor(), 6);
    assert_eq!(head.setter().map(|e| e.offset), Some(12));
}

#[test]
fn the_file_is_sealed_under_a_keyring_and_unreadable_without_it() {
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let keys = crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
        .expect("keyring")
        .1;
    let dir = tempfile::tempdir().expect("dir");
    let entries = vec![entry(4, 3, "secret-header")];
    store(dir.path(), Some(&keys), 5, &entries).expect("store");
    let bytes = std::fs::read(dir.path().join(head_file_name())).expect("read");
    assert!(crate::encryption::FileSeal::is_sealed(&bytes));
    assert!(!bytes.windows(13).any(|w| w == b"secret-header"));

    assert_eq!(load(dir.path(), Some(&keys)), Some((5, entries.clone())));
    assert_eq!(load(dir.path(), None), None);

    store(dir.path(), None, 5, &entries).expect("store");
    assert_eq!(load(dir.path(), Some(&keys)), Some((5, entries)));
}

#[test]
fn a_tampered_or_wrong_key_sealed_head_returns_none_and_does_not_open_as_producers() {
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let keys = crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
        .expect("keyring")
        .1;
    let other_keys = crate::encryption::Keyring::create(b"t", tenant.public_key(), 1)
        .expect("other keyring")
        .1;
    let dir = tempfile::tempdir().expect("dir");
    let entries = vec![entry(4, 3, "secret-header")];
    store(dir.path(), Some(&keys), 5, &entries).expect("store");

    // Wrong keyring fails to unseal and returns None so open rebuilds.
    assert_eq!(load(dir.path(), Some(&other_keys)), None);

    // A sealed head copied over `producers` fails rename binding.
    let sealed_head = std::fs::read(dir.path().join(head_file_name())).expect("read");
    assert!(open_whole_file(Some(&keys), "producers", sealed_head.clone()).is_err());

    // Tampering with ciphertext causes load to reject the file.
    let mut tampered = sealed_head;
    let last = tampered.len() - 1;
    tampered[last] ^= 0x01;
    std::fs::write(dir.path().join(head_file_name()), tampered).expect("write");
    assert_eq!(load(dir.path(), Some(&keys)), None);
}

/// Compacting applied trims keeps only the single winning setter (plus any
/// unapplied pending trims), bounding memory to O(1) across a month of
/// every-5s trims (518,400 records) while preserving floor, first-setter
/// tie-breaking, and delete_bound.
#[test]
fn compact_applied_bounds_memory_across_a_month_of_trims() {
    const ONE_MONTH_EVERY_5S: u64 = 30 * 24 * 60 * 60 / 5;
    let mut head = Head::default();
    for step in 1..=ONE_MONTH_EVERY_5S {
        // Advance floor every 10th trim; repeat equal/lower floors in between.
        let floor = (step / 10).max(1);
        let offset = step * 2;
        head.observe(std::iter::once(HeadEntry {
            offset,
            floor,
            headers: Bytes::from_static(b"retention"),
        }));
        head.apply(offset + 1);
        head.compact_applied();
    }
    let expected_floor = ONE_MONTH_EVERY_5S / 10;
    let expected_first_setter = (expected_floor * 10) * 2;
    assert_eq!(head.entries().len(), 1);
    assert!(
        head.entries.capacity() <= 64,
        "capacity stayed bounded: {}",
        head.entries.capacity()
    );
    assert_eq!(head.floor(), expected_floor);
    assert_eq!(
        head.setter().map(|e| e.offset),
        Some(expected_first_setter),
        "first trim that set the winning floor stays the setter"
    );
    assert_eq!(
        head.delete_bound(),
        Some(expected_floor.min(expected_first_setter))
    );
    assert!(head.covers_history_at(expected_first_setter));
    assert!(!head.covers_history_at(expected_first_setter - 1));
    assert!(!head.has_pending());

    // Pending trims above the apply bound stay untouched until applied.
    let pending_offset = ONE_MONTH_EVERY_5S * 2 + 10;
    head.observe(std::iter::once(entry(
        pending_offset,
        expected_floor + 5,
        "pending",
    )));
    head.compact_applied();
    assert_eq!(head.entries().len(), 2);
    assert_eq!(head.pending_floor(), Some(expected_floor + 5));
    assert_eq!(head.floor(), expected_floor);

    // Pruning past compacted_below and dropped_after clears both watermarks.
    head.prune_below(pending_offset);
    assert!(head.covers_history_at(0));
    assert!(!head.needs_rebuild_for_prune(pending_offset));
}

/// When all applied trims have floor 0, compact_applied retains one entry so
/// callers checking `!head.entries().is_empty()` still observe that the log
/// holds trims.
#[test]
fn compact_applied_keeps_one_entry_when_all_applied_floors_are_zero() {
    let mut head = head(&[(2, 0, "a"), (4, 0, "b"), (6, 0, "c"), (10, 5, "pending")]);
    head.apply(7);
    head.compact_applied();
    assert_eq!(head.entries().len(), 2);
    assert_eq!(head.entries()[0].offset, 2);
    assert_eq!(head.floor(), 0);
    assert_eq!(head.pending_floor(), Some(5));
    assert!(head.covers_history_at(0));
}
