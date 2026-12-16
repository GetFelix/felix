use felix_keys::{HybridPrivateKey, KeyError};

use super::*;
use crate::disk_log::crash_point;

const SCOPE: &[u8] = b"cluster-a/tenant-1";

fn tenant() -> HybridPrivateKey {
    HybridPrivateKey::generate().expect("tenant key")
}

fn same_keys(a: &OpenKeyring, b: &OpenKeyring) -> bool {
    a.id() == b.id()
        && a.key_ids().eq(b.key_ids())
        && a.key_ids()
            .all(|id| a.get(id).unwrap().expose() == b.get(id).unwrap().expose())
}

#[test]
fn a_new_keyring_opens_to_the_keys_it_made() {
    let tenant = tenant();
    let (keyring, made) = Keyring::create(SCOPE, tenant.public_key(), 1_000).unwrap();
    assert_eq!(keyring.key_ids().collect::<Vec<_>>(), vec![1]);
    assert_eq!(keyring.tenant_key(), tenant.public_key().id());
    assert_eq!(keyring.newest_created_ms(), 1_000);
    let opened = keyring.open(SCOPE, &tenant).unwrap();
    assert!(same_keys(&made, &opened));
    assert_eq!(opened.newest().0, 1);
}

#[test]
fn two_keyrings_have_different_ids_and_keys() {
    let tenant = tenant();
    let (a, a_keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    let (b, b_keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    assert_ne!(a.id(), b.id());
    assert_ne!(a_keys.newest().1.expose(), b_keys.newest().1.expose());
}

#[test]
fn encoding_round_trips() {
    let tenant = tenant();
    let (mut keyring, mut keys) = Keyring::create(SCOPE, tenant.public_key(), 5).unwrap();
    keyring
        .add_key(&mut keys, SCOPE, tenant.public_key(), 6)
        .unwrap();
    let decoded = Keyring::decode(&keyring.encode()).unwrap();
    assert_eq!(decoded, keyring);
    assert!(same_keys(&decoded.open(SCOPE, &tenant).unwrap(), &keys));
}

#[test]
fn every_changed_byte_is_refused() {
    let tenant = tenant();
    let (keyring, _) = Keyring::create(SCOPE, tenant.public_key(), 7).unwrap();
    let bytes = keyring.encode();
    for at in 0..bytes.len() {
        let mut changed = bytes.clone();
        changed[at] ^= 0x01;
        assert!(Keyring::decode(&changed).is_err(), "byte {at} changed");
    }
}

#[test]
fn every_cut_is_refused() {
    let tenant = tenant();
    let (keyring, _) = Keyring::create(SCOPE, tenant.public_key(), 7).unwrap();
    let bytes = keyring.encode();
    for len in 0..bytes.len() {
        assert!(Keyring::decode(&bytes[..len]).is_err(), "cut to {len}");
    }
}

/// Damage behind a valid checksum, as a buggy writer would leave, is still
/// refused.
#[test]
fn a_bad_layout_with_a_good_checksum_is_refused() {
    let tenant = tenant();
    let (mut keyring, mut keys) = Keyring::create(SCOPE, tenant.public_key(), 7).unwrap();
    keyring
        .add_key(&mut keys, SCOPE, tenant.public_key(), 8)
        .unwrap();
    let reseal = |mut bytes: Vec<u8>| {
        let body = bytes.len() - CRC_LEN;
        let crc = crc32fast::hash(&bytes[..body]);
        bytes[body..].copy_from_slice(&crc.to_be_bytes());
        bytes
    };
    let good = keyring.encode();

    let mut version = good.clone();
    version[5] = 2;
    let mut flags = good.clone();
    flags[7] = 1;
    let mut no_keys = good.clone();
    no_keys[40..42].copy_from_slice(&0u16.to_be_bytes());
    let mut too_many = good.clone();
    too_many[40..42].copy_from_slice(&u16::MAX.to_be_bytes());
    let mut fewer = good.clone();
    fewer[40..42].copy_from_slice(&1u16.to_be_bytes());
    let mut falling = good.clone();
    let second = HEADER_LEN + ENTRY_HEADER_LEN + felix_keys::WRAPPED_KEY_LEN;
    falling[second..second + 4].copy_from_slice(&1u32.to_be_bytes());
    let mut zero = good.clone();
    zero[HEADER_LEN..HEADER_LEN + 4].copy_from_slice(&0u32.to_be_bytes());
    let mut long_wrap = good.clone();
    long_wrap[HEADER_LEN + 12..HEADER_LEN + 14].copy_from_slice(&u16::MAX.to_be_bytes());

    for (what, bytes) in [
        ("version", version),
        ("flags", flags),
        ("no keys", no_keys),
        ("too many keys", too_many),
        ("trailing entry", fewer),
        ("falling ids", falling),
        ("zero id", zero),
        ("overlong wrap", long_wrap),
    ] {
        let err = Keyring::decode(&reseal(bytes)).unwrap_err();
        assert!(
            matches!(err.kind, CorruptionKind::Keyring { .. }),
            "{what}: {err}"
        );
    }
}

#[test]
fn another_scope_does_not_open() {
    let tenant = tenant();
    let (keyring, _) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    let err = keyring.open(b"cluster-a/tenant-2", &tenant).unwrap_err();
    assert!(matches!(err, KeyringError::Keys(KeyError::Unwrap)), "{err}");
}

#[test]
fn another_tenant_key_is_refused_before_unwrapping() {
    let tenant = tenant();
    let other = HybridPrivateKey::generate().unwrap();
    let (mut keyring, mut keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    let err = keyring.open(SCOPE, &other).unwrap_err();
    assert!(
        matches!(err, KeyringError::WrongTenant { expected, found }
            if expected == other.public_key().id() && found == tenant.public_key().id()),
        "{err}"
    );
    let err = keyring
        .add_key(&mut keys, SCOPE, other.public_key(), 0)
        .unwrap_err();
    assert!(matches!(err, KeyringError::WrongTenant { .. }), "{err}");
}

/// A wrapped key moved to another entry, or into another keyring, does not
/// open: the wrap is bound to the keyring id and the key's id.
#[test]
fn a_wrapped_key_moved_between_entries_or_keyrings_does_not_open() {
    let tenant = tenant();
    let (mut keyring, mut keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    keyring
        .add_key(&mut keys, SCOPE, tenant.public_key(), 0)
        .unwrap();

    let mut swapped = keyring.clone();
    let first = swapped.entries[0].wrapped.clone();
    swapped.entries[0].wrapped = swapped.entries[1].wrapped.clone();
    swapped.entries[1].wrapped = first;
    assert!(swapped.open(SCOPE, &tenant).is_err());

    let (other, _) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    let mut moved = other.clone();
    moved.entries[0].wrapped = keyring.entries[0].wrapped.clone();
    assert!(moved.open(SCOPE, &tenant).is_err());
}

#[test]
fn keys_are_added_and_removed_oldest_first() {
    let tenant = tenant();
    let (mut keyring, mut keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    for at in 1..=3 {
        let id = keyring
            .add_key(&mut keys, SCOPE, tenant.public_key(), at)
            .unwrap();
        assert_eq!(id, at as u32 + 1);
        assert_eq!(keys.newest().0, id);
    }
    keyring.remove_key(&mut keys, 2).unwrap();
    assert_eq!(keyring.key_ids().collect::<Vec<_>>(), vec![1, 3, 4]);
    assert_eq!(keys.key_ids().collect::<Vec<_>>(), vec![1, 3, 4]);
    assert!(matches!(
        keyring.remove_key(&mut keys, 2),
        Err(KeyringError::UnknownKey(2))
    ));
    assert!(matches!(
        keyring.remove_key(&mut keys, 4),
        Err(KeyringError::NewestKey(4))
    ));

    // A removed id is never handed out again.
    keyring.remove_key(&mut keys, 1).unwrap();
    keyring.remove_key(&mut keys, 3).unwrap();
    let id = keyring
        .add_key(&mut keys, SCOPE, tenant.public_key(), 9)
        .unwrap();
    assert_eq!(id, 5);
    assert!(same_keys(&keyring.open(SCOPE, &tenant).unwrap(), &keys));
}

#[test]
fn a_full_keyring_takes_no_more_keys() {
    let tenant = tenant();
    let (mut keyring, mut keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    // Fill it without a wrap per key: entries only need to be there.
    let template = keyring.entries[0].clone();
    for id in 2..=MAX_DATA_KEYS as u32 {
        keyring.entries.push(Entry {
            id,
            ..template.clone()
        });
    }
    let err = keyring
        .add_key(&mut keys, SCOPE, tenant.public_key(), 0)
        .unwrap_err();
    assert!(matches!(err, KeyringError::Full), "{err}");
    assert!(Keyring::decode(&keyring.encode()).is_ok());
}

#[test]
fn a_rewrap_opens_with_the_new_tenant_key_only() {
    let old = tenant();
    let new = tenant();
    let (mut keyring, mut keys) = Keyring::create(SCOPE, old.public_key(), 0).unwrap();
    keyring
        .add_key(&mut keys, SCOPE, old.public_key(), 1)
        .unwrap();
    let rewrapped = keyring.rewrap(&keys, SCOPE, new.public_key()).unwrap();
    assert_eq!(rewrapped.id(), keyring.id());
    assert_eq!(rewrapped.tenant_key(), new.public_key().id());
    assert!(same_keys(&rewrapped.open(SCOPE, &new).unwrap(), &keys));
    assert!(matches!(
        rewrapped.open(SCOPE, &old),
        Err(KeyringError::WrongTenant { .. })
    ));
}

#[test]
fn store_and_load() {
    let dir = tempfile::tempdir().unwrap();
    assert!(Keyring::load(dir.path()).unwrap().is_none());
    let tenant = tenant();
    let (keyring, keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    keyring.store(dir.path()).unwrap();
    let loaded = Keyring::load(dir.path()).unwrap().unwrap();
    assert_eq!(loaded, keyring);
    assert!(same_keys(&loaded.open(SCOPE, &tenant).unwrap(), &keys));

    std::fs::write(dir.path().join(KEYRING_FILE), b"not a keyring").unwrap();
    assert!(matches!(
        Keyring::load(dir.path()),
        Err(KeyringError::Corrupt(_))
    ));
}

/// Crash ordering rule 5: a crash at any step of replacing the keyring
/// leaves the old keyring or the new one, and either opens.
#[test]
fn a_crash_while_replacing_leaves_one_keyring_that_opens() {
    let tenant = tenant();
    let (mut first, mut keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    let mut second = first.clone();
    second
        .add_key(&mut keys, SCOPE, tenant.public_key(), 1)
        .unwrap();
    first.entries.truncate(1);

    let mut stop = 0;
    loop {
        let dir = tempfile::tempdir().unwrap();
        first.store(dir.path()).unwrap();
        crash_point::watch(dir.path(), Some(stop));
        let stored = second.store(dir.path());
        crash_point::unwatch(dir.path());

        let found = Keyring::load(dir.path()).unwrap().expect("a keyring");
        assert!(
            found == first || found == second,
            "stopped at step {stop}: neither keyring"
        );
        let opened = found.open(SCOPE, &tenant).unwrap();
        assert_eq!(opened.key_ids().count(), found.key_ids().count());
        if stored.is_ok() {
            assert_eq!(found, second);
            break;
        }
        stop += 1;
        assert!(stop < 16, "the store never finished");
    }
    assert!(stop >= 3, "the store had only {stop} steps");
}

#[test]
fn debug_output_holds_no_key_material() {
    let tenant = tenant();
    let (keyring, keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    let secret = keys
        .newest()
        .1
        .expose()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    for text in [format!("{keyring:?}"), format!("{keys:?}")] {
        assert!(!text.contains(&secret), "{text}");
        assert!(text.contains(&keyring.id().to_string()), "{text}");
    }
}
