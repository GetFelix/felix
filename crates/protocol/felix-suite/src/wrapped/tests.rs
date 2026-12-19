use super::*;
use crate::{HybridPrivateKey, SecretKey};

fn encoded() -> Vec<u8> {
    let pair = HybridPrivateKey::generate().unwrap();
    pair.public_key()
        .wrap(&SecretKey::generate().unwrap(), b"ctx")
        .unwrap()
        .encode()
}

#[test]
fn suite_1_has_its_documented_length() {
    assert_eq!(WRAPPED_KEY_LEN, 1737);
    assert_eq!(encoded().len(), WRAPPED_KEY_LEN);
}

#[test]
fn decode_reads_what_encode_wrote() {
    let bytes = encoded();
    let decoded = WrappedKey::decode(&bytes).unwrap();
    assert_eq!(decoded.suite(), Suite::MlKem1024P384);
    assert_eq!(decoded.encode(), bytes);
}

#[test]
fn every_short_or_long_input_is_refused() {
    let bytes = encoded();
    for len in 0..bytes.len() {
        assert!(WrappedKey::decode(&bytes[..len]).is_err(), "length {len}");
    }
    let mut long = bytes.clone();
    long.push(0);
    assert!(WrappedKey::decode(&long).is_err());
}

#[test]
fn a_bad_header_is_refused() {
    let bytes = encoded();
    let mut magic = bytes.clone();
    magic[0] = b'X';
    assert!(matches!(
        WrappedKey::decode(&magic),
        Err(KeyError::Malformed { .. })
    ));
    let mut suite = bytes.clone();
    suite[5] = 2;
    assert!(matches!(
        WrappedKey::decode(&suite),
        Err(KeyError::UnknownSuite(2))
    ));
    let mut reserved = bytes;
    reserved[7] = 1;
    assert!(matches!(
        WrappedKey::decode(&reserved),
        Err(KeyError::Malformed { .. })
    ));
}
