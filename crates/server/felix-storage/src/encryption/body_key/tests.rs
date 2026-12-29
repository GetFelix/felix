use felix_keys::HybridPrivateKey;

use super::*;
use crate::encryption::Keyring;

const SCOPE: &[u8] = b"cluster-a/tenant-1";

fn keyring() -> OpenKeyring {
    let tenant = HybridPrivateKey::generate().unwrap();
    let (mut keyring, mut keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    keyring
        .add_key(&mut keys, SCOPE, tenant.public_key(), 1)
        .unwrap();
    keys
}

fn salt(byte: u8) -> SegmentSalt {
    SegmentSalt::from_bytes([byte; SALT_LEN])
}

fn sealed(key: &SegmentKey, position: u64, header: &[u8], body: &[u8]) -> Vec<u8> {
    let mut out = body.to_vec();
    key.seal(position, header, &mut out);
    out
}

#[test]
fn a_body_opens_where_it_was_sealed() {
    let keys = keyring();
    let key = SegmentKey::derive(&keys, 2, 100, &salt(7)).unwrap();
    let mut out = sealed(&key, 4096, b"header", b"records");
    assert_eq!(out.len(), b"records".len() + TAG_LEN);
    assert_ne!(&out[..7], b"records");
    assert_eq!(key.open(4096, b"header", &mut out).unwrap(), b"records");
}

#[test]
fn an_empty_body_still_carries_a_tag() {
    let keys = keyring();
    let key = SegmentKey::derive(&keys, 1, 0, &salt(1)).unwrap();
    let mut out = sealed(&key, 0, b"h", b"");
    assert_eq!(out.len(), TAG_LEN);
    assert_eq!(key.open(0, b"h", &mut out).unwrap(), b"");
}

#[test]
fn a_moved_or_changed_body_does_not_open() {
    let keys = keyring();
    let key = SegmentKey::derive(&keys, 2, 100, &salt(7)).unwrap();
    let good = sealed(&key, 4096, b"header", b"records");

    // At another position.
    let err = key.open(4097, b"header", &mut good.clone()).unwrap_err();
    assert!(matches!(
        err.kind,
        CorruptionKind::BodyAuthentication { .. }
    ));
    assert_eq!(err.site.position, Some(4097));
    // Under another header.
    assert!(key.open(4096, b"headex", &mut good.clone()).is_err());
    // With any byte of the ciphertext or tag changed.
    for at in 0..good.len() {
        let mut changed = good.clone();
        changed[at] ^= 0x80;
        assert!(
            key.open(4096, b"header", &mut changed).is_err(),
            "byte {at}"
        );
    }
    // Cut short.
    assert!(
        key.open(4096, b"header", &mut good[..good.len() - 1].to_vec())
            .is_err()
    );
}

/// Every input to the derivation changes the key, so a body copied into
/// another segment does not open there.
#[test]
fn another_segment_has_another_key() {
    let keys = keyring();
    let base = SegmentKey::derive(&keys, 2, 100, &salt(7)).unwrap();
    let body = sealed(&base, 64, b"h", b"same bytes");
    let others = [
        SegmentKey::derive(&keys, 1, 100, &salt(7)).unwrap(),
        SegmentKey::derive(&keys, 2, 101, &salt(7)).unwrap(),
        SegmentKey::derive(&keys, 2, 100, &salt(8)).unwrap(),
        SegmentKey::derive(&keyring(), 2, 100, &salt(7)).unwrap(),
    ];
    for (at, other) in others.iter().enumerate() {
        assert!(
            other.open(64, b"h", &mut body.clone()).is_err(),
            "variant {at}"
        );
        assert_ne!(sealed(other, 64, b"h", b"same bytes"), body, "variant {at}");
    }
}

#[test]
fn the_derivation_is_stable() {
    let keys = keyring();
    let a = SegmentKey::derive(&keys, 2, 100, &salt(7)).unwrap();
    let b = SegmentKey::derive(&keys, 2, 100, &salt(7)).unwrap();
    let mut body = sealed(&a, 9, b"h", b"x");
    assert_eq!(sealed(&b, 9, b"h", b"x"), body);
    assert_eq!(b.open(9, b"h", &mut body).unwrap(), b"x");
}

#[test]
fn a_key_the_keyring_lacks_derives_nothing() {
    let keys = keyring();
    assert!(SegmentKey::derive(&keys, 3, 0, &salt(0)).is_none());
    assert!(SegmentKey::derive(&keys, 0, 0, &salt(0)).is_none());
}

#[test]
fn fresh_salts_differ() {
    let a = SegmentSalt::generate().unwrap();
    let b = SegmentSalt::generate().unwrap();
    assert_ne!(a, b);
}

#[test]
fn a_sealed_file_opens_under_its_name() {
    let keys = keyring();
    let sealed = FileSeal::seal(&keys, "keys.idx", b"index bytes").unwrap();
    assert!(FileSeal::is_sealed(&sealed));
    assert_eq!(&sealed[..6], b"FXSF\0\x01");
    assert_eq!(
        FileSeal::key_id(&sealed),
        Some(2),
        "sealed under the newest key"
    );
    assert_eq!(
        FileSeal::open(&keys, "keys.idx", &sealed).unwrap(),
        b"index bytes"
    );
    // A random nonce: the same file sealed twice differs.
    assert_ne!(
        FileSeal::seal(&keys, "keys.idx", b"index bytes").unwrap(),
        sealed
    );
}

#[test]
fn a_sealed_file_renamed_moved_or_changed_does_not_open() {
    let keys = keyring();
    let sealed = FileSeal::seal(&keys, "keys.idx", b"index bytes").unwrap();
    assert!(FileSeal::open(&keys, "head", &sealed).is_err());
    assert!(FileSeal::open(&keyring(), "keys.idx", &sealed).is_err());
    for at in 0..sealed.len() {
        let mut changed = sealed.clone();
        changed[at] ^= 0x01;
        assert!(
            FileSeal::open(&keys, "keys.idx", &changed).is_err(),
            "byte {at}"
        );
    }
    for len in 0..sealed.len() {
        assert!(
            FileSeal::open(&keys, "keys.idx", &sealed[..len]).is_err(),
            "cut to {len}"
        );
    }
}

#[test]
fn a_sealed_file_opens_after_the_keyring_rotates() {
    let tenant = HybridPrivateKey::generate().unwrap();
    let (mut keyring, mut keys) = Keyring::create(SCOPE, tenant.public_key(), 0).unwrap();
    let sealed = FileSeal::seal(&keys, "head", b"floor").unwrap();
    keyring
        .add_key(&mut keys, SCOPE, tenant.public_key(), 1)
        .unwrap();
    assert_eq!(FileSeal::open(&keys, "head", &sealed).unwrap(), b"floor");
    // Once its key is gone it does not open, as a segment naming that key
    // would not.
    let mut keys = keyring.open(SCOPE, &tenant).unwrap();
    keyring.remove_key(&mut keys, 1).unwrap();
    let err = FileSeal::open(&keys, "head", &sealed).unwrap_err();
    assert!(
        matches!(err.kind, CorruptionKind::SegmentKey { key_id: 1, .. }),
        "{err}"
    );
}

#[test]
fn a_sealed_file_rejects_unknown_key_id_bad_format_and_cross_role_rename() {
    let keys = keyring();
    let sealed = FileSeal::seal(&keys, "head", b"floor").unwrap();

    // Unknown key id in the right keyring returns SegmentKey.
    let mut unknown_key = sealed.clone();
    unknown_key[6..10].copy_from_slice(&999u32.to_be_bytes());
    let err = FileSeal::open(&keys, "head", &unknown_key).unwrap_err();
    assert!(
        matches!(err.kind, CorruptionKind::SegmentKey { key_id: 999, .. }),
        "{err}"
    );

    // Unsupported format value in header is rejected cleanly.
    let mut bad_format = sealed.clone();
    bad_format[4..6].copy_from_slice(&2u16.to_be_bytes());
    assert!(FileSeal::open(&keys, "head", &bad_format).is_err());

    // A sealed `head` copied over `producers` fails rename binding.
    assert!(FileSeal::open(&keys, "producers", &sealed).is_err());
    assert!(FileSeal::open(&keys, "producers.forgotten", &sealed).is_err());
}
