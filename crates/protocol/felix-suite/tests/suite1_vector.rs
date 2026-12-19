//! A key pair and a key wrapped to it by the first build that wrote suite 1.
//!
//! Every wrapped key on disk or on the wire has to keep opening, so a change
//! to the combiner, the context binding, the key id or the wrapped-key
//! encoding fails here. The vector wraps the bytes `0..32` with the context
//! `felix-keys suite 1 vector`. The private parts are the ones in
//! `felix-keys`' key file vector, so both crates pin the same wrap.

use felix_suite::{HybridPrivateKey, Suite, WRAPPED_KEY_LEN, WrappedKey};

const MLKEM: &[u8] = include_bytes!("vectors/suite1.mlkem");
const P384: &[u8] = include_bytes!("vectors/suite1.p384");
const WRAPPED: &[u8] = include_bytes!("vectors/suite1.wrapped");
const CONTEXT: &[u8] = b"felix-keys suite 1 vector";

#[test]
fn the_suite_1_vector_still_opens() {
    let private = HybridPrivateKey::from_bytes(MLKEM, P384).unwrap();
    let wrapped = WrappedKey::decode(WRAPPED).unwrap();
    assert_eq!(WRAPPED.len(), WRAPPED_KEY_LEN);
    assert_eq!(wrapped.suite(), Suite::MlKem1024P384);
    assert_eq!(wrapped.recipient(), private.public_key().id());
    assert_eq!(wrapped.encode(), WRAPPED);
    let key = private.unwrap(&wrapped, CONTEXT).unwrap();
    let expected: [u8; 32] = std::array::from_fn(|i| i as u8);
    assert_eq!(key.expose(), &expected);
}

#[test]
fn the_suite_1_vector_does_not_open_under_another_context() {
    let private = HybridPrivateKey::from_bytes(MLKEM, P384).unwrap();
    let wrapped = WrappedKey::decode(WRAPPED).unwrap();
    assert!(private.unwrap(&wrapped, b"another context").is_err());
}

#[test]
fn the_private_parts_read_back_as_they_were_given() {
    let private = HybridPrivateKey::from_bytes(MLKEM, P384).unwrap();
    let (mlkem, p384) = private.to_bytes().unwrap();
    assert_eq!(&mlkem[..], MLKEM);
    assert_eq!(&p384[..], P384);
}
