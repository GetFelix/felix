use super::*;

fn floor(floor: Offset, headers: &'static [u8]) -> CarriedFloor {
    CarriedFloor {
        offset: floor + 2,
        floor,
        headers: Bytes::from_static(headers),
    }
}

#[test]
fn a_lower_floor_never_replaces_a_higher_one() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(load(dir.path(), None).unwrap(), None);
    assert_eq!(
        raise(dir.path(), None, floor(4, b"four")).unwrap(),
        floor(4, b"four")
    );
    assert_eq!(
        raise(dir.path(), None, floor(3, b"three")).unwrap(),
        floor(4, b"four")
    );
    assert_eq!(load(dir.path(), None).unwrap(), Some(floor(4, b"four")));
    assert_eq!(
        raise(dir.path(), None, floor(9, b"")).unwrap(),
        floor(9, b"")
    );
    assert_eq!(load(dir.path(), None).unwrap(), Some(floor(9, b"")));
}

#[test]
fn a_damaged_file_fails_the_load() {
    let dir = tempfile::tempdir().unwrap();
    raise(dir.path(), None, floor(4, b"four")).unwrap();
    let path = dir.path().join(FILE_NAME);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[18] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    assert!(load(dir.path(), None).is_err());
}

#[test]
fn the_floor_is_sealed_under_a_keyring_and_unreadable_without_it() {
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let keys = crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
        .expect("keyring")
        .1;
    let dir = tempfile::tempdir().expect("dir");
    raise(dir.path(), Some(&keys), floor(4, b"secret-header")).unwrap();

    let bytes = std::fs::read(dir.path().join(FILE_NAME)).unwrap();
    assert!(crate::encryption::FileSeal::is_sealed(&bytes));
    assert!(!bytes.windows(13).any(|w| w == b"secret-header"));
    assert_eq!(
        load(dir.path(), Some(&keys)).unwrap(),
        Some(floor(4, b"secret-header"))
    );
    assert!(load(dir.path(), None).is_err());

    // A raise reads the sealed floor to compare against it.
    assert_eq!(
        raise(dir.path(), Some(&keys), floor(3, b"lower")).unwrap(),
        floor(4, b"secret-header")
    );
}

#[test]
fn a_floor_kept_in_the_clear_reads_under_a_keyring_and_is_sealed_when_raised() {
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let keys = crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
        .expect("keyring")
        .1;
    let dir = tempfile::tempdir().expect("dir");
    raise(dir.path(), None, floor(4, b"four")).unwrap();
    assert_eq!(
        load(dir.path(), Some(&keys)).unwrap(),
        Some(floor(4, b"four"))
    );

    raise(dir.path(), Some(&keys), floor(6, b"six")).unwrap();
    let bytes = std::fs::read(dir.path().join(FILE_NAME)).unwrap();
    assert!(crate::encryption::FileSeal::is_sealed(&bytes));
    assert_eq!(
        load(dir.path(), Some(&keys)).unwrap(),
        Some(floor(6, b"six"))
    );
}

#[test]
fn a_sealed_floor_fails_under_the_wrong_keyring() {
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let keys = crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
        .expect("keyring")
        .1;
    let other = crate::encryption::Keyring::create(b"t", tenant.public_key(), 1)
        .expect("other keyring")
        .1;
    let dir = tempfile::tempdir().expect("dir");
    raise(dir.path(), Some(&keys), floor(7, b"seven")).unwrap();

    let err = load(dir.path(), Some(&other)).expect_err("wrong keyring");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}
