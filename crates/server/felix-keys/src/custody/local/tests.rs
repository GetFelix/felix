use super::*;

fn key() -> SecretKey {
    SecretKey::from_bytes([7; 32])
}

#[test]
fn a_key_wrapped_by_the_custody_opens_with_it() {
    let custody = LocalCustody::generate().unwrap();
    let wrapped = custody.wrap(&key(), b"tenant").unwrap();
    assert_eq!(
        custody.unwrap(&wrapped, b"tenant").unwrap().expose(),
        key().expose()
    );
    assert!(custody.unwrap(&wrapped, b"other").is_err());
}

#[test]
fn a_saved_key_file_loads_as_the_same_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("root.key");
    let custody = LocalCustody::generate().unwrap();
    custody.save(&path).unwrap();
    let loaded = LocalCustody::load(&path).unwrap();
    assert_eq!(loaded.root_id(), custody.root_id());
    let wrapped = custody.wrap(&key(), b"ctx").unwrap();
    assert_eq!(
        loaded.unwrap(&wrapped, b"ctx").unwrap().expose(),
        key().expose()
    );
}

#[test]
fn save_never_replaces_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("root.key");
    std::fs::write(&path, b"keep").unwrap();
    assert!(matches!(
        LocalCustody::generate().unwrap().save(&path),
        Err(KeyError::Io { .. })
    ));
    assert_eq!(std::fs::read(&path).unwrap(), b"keep");
}

#[cfg(unix)]
#[test]
fn a_key_file_others_can_read_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("root.key");
    LocalCustody::generate().unwrap().save(&path).unwrap();
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    assert!(matches!(
        LocalCustody::load(&path),
        Err(KeyError::Malformed { .. })
    ));
}

#[test]
fn a_damaged_key_file_is_refused() {
    let bytes = LocalCustody::generate().unwrap().file_bytes().unwrap();
    for at in [0, 5, 7, HEADER_LEN, FILE_LEN / 2, FILE_LEN - 1] {
        let mut damaged = bytes.to_vec();
        damaged[at] ^= 0x01;
        assert!(
            LocalCustody::from_file_bytes(&damaged).is_err(),
            "byte {at}"
        );
    }
    assert!(LocalCustody::from_file_bytes(&bytes[..FILE_LEN - 1]).is_err());
}

#[test]
fn a_wrap_only_custody_wraps_and_cannot_open() {
    let full = LocalCustody::generate().unwrap();
    let wrap_only = LocalCustody::wrap_only(full.public_key().clone());
    assert_eq!(wrap_only.root_id(), full.root_id());
    let wrapped = wrap_only.wrap(&key(), b"ctx").unwrap();
    assert!(matches!(
        wrap_only.unwrap(&wrapped, b"ctx"),
        Err(KeyError::WrapOnly)
    ));
    assert!(matches!(wrap_only.file_bytes(), Err(KeyError::WrapOnly)));
    assert_eq!(
        full.unwrap(&wrapped, b"ctx").unwrap().expose(),
        key().expose()
    );
}

#[test]
fn a_custody_refuses_another_custodys_key() {
    let a = LocalCustody::generate().unwrap();
    let b = LocalCustody::generate().unwrap();
    let wrapped = b.wrap(&key(), b"ctx").unwrap();
    assert!(matches!(
        a.unwrap(&wrapped, b"ctx"),
        Err(KeyError::WrongRecipient { .. })
    ));
}

#[test]
fn a_public_key_file_loads_as_a_wrap_only_custody() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("root.pub");
    let full = LocalCustody::generate().unwrap();
    full.save_public(&path).unwrap();
    let public = LocalCustody::load_public(&path).unwrap();
    assert_eq!(public.root_id(), full.root_id());
    let wrapped = public.wrap(&key(), b"ctx").unwrap();
    assert_eq!(
        full.unwrap(&wrapped, b"ctx").unwrap().expose(),
        key().expose()
    );
    assert!(matches!(
        public.unwrap(&wrapped, b"ctx"),
        Err(KeyError::WrapOnly)
    ));
    assert!(matches!(public.file_bytes(), Err(KeyError::WrapOnly)));
    assert!(matches!(
        public.save_public(&path),
        Err(KeyError::Io { .. })
    ));
}

#[test]
fn a_damaged_public_key_file_is_refused() {
    let bytes = LocalCustody::generate().unwrap().public_file_bytes();
    for at in [
        0,
        5,
        7,
        HEADER_LEN,
        PUBLIC_FILE_LEN / 2,
        PUBLIC_FILE_LEN - 1,
    ] {
        let mut damaged = bytes.clone();
        damaged[at] ^= 0x01;
        assert!(
            LocalCustody::from_public_file_bytes(&damaged).is_err(),
            "byte {at}"
        );
    }
    assert!(LocalCustody::from_public_file_bytes(&bytes[..PUBLIC_FILE_LEN - 1]).is_err());
}

#[test]
fn neither_file_reads_as_the_other() {
    let custody = LocalCustody::generate().unwrap();
    assert!(LocalCustody::from_public_file_bytes(&custody.file_bytes().unwrap()).is_err());
    assert!(LocalCustody::from_file_bytes(&custody.public_file_bytes()).is_err());
}
