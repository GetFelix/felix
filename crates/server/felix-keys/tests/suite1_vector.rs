//! A key file and a key wrapped to it by the first build that wrote suite 1.
//!
//! Every wrapped key on disk has to keep opening, so a change to the
//! combiner, the context binding or either encoding fails here. The vector
//! wraps the bytes `0..32` with the context `felix-keys suite 1 vector`.

use felix_keys::{KeyCustody, LocalCustody, WrappedKey};

const KEY_FILE: &[u8] = include_bytes!("vectors/suite1.key");
const WRAPPED: &[u8] = include_bytes!("vectors/suite1.wrapped");
const CONTEXT: &[u8] = b"felix-keys suite 1 vector";

#[test]
fn the_suite_1_vector_still_opens() {
    let custody = LocalCustody::from_file_bytes(KEY_FILE).unwrap();
    let wrapped = WrappedKey::decode(WRAPPED).unwrap();
    assert_eq!(wrapped.recipient(), custody.root_id());
    let key = custody.unwrap(WRAPPED, CONTEXT).unwrap();
    let expected: [u8; 32] = std::array::from_fn(|i| i as u8);
    assert_eq!(key.expose(), &expected);
}

#[test]
#[ignore = "writes a new vector; run by hand only when adding a suite"]
fn write_suite_1_vector() {
    let custody = LocalCustody::generate().unwrap();
    let key = felix_keys::SecretKey::from_bytes(std::array::from_fn(|i| i as u8));
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors");
    std::fs::write(dir.join("suite1.key"), &*custody.file_bytes().unwrap()).unwrap();
    std::fs::write(
        dir.join("suite1.wrapped"),
        custody.wrap(&key, CONTEXT).unwrap(),
    )
    .unwrap();
}
