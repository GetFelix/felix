use super::*;

fn key() -> SecretKey {
    SecretKey::from_bytes(std::array::from_fn(|i| i as u8))
}

#[test]
fn a_wrapped_key_opens_with_its_context() {
    let pair = HybridPrivateKey::generate().unwrap();
    let wrapped = pair.public_key().wrap(&key(), b"tenant a").unwrap();
    let opened = pair.unwrap(&wrapped, b"tenant a").unwrap();
    assert_eq!(opened.expose(), key().expose());
}

#[test]
fn another_context_does_not_open() {
    let pair = HybridPrivateKey::generate().unwrap();
    let wrapped = pair.public_key().wrap(&key(), b"tenant a").unwrap();
    assert!(matches!(
        pair.unwrap(&wrapped, b"tenant b"),
        Err(KeyError::Unwrap)
    ));
    assert!(matches!(pair.unwrap(&wrapped, b""), Err(KeyError::Unwrap)));
}

#[test]
fn every_changed_part_fails_to_open() {
    let pair = HybridPrivateKey::generate().unwrap();
    let wrapped = pair.public_key().wrap(&key(), b"ctx").unwrap();
    let encoded = wrapped.encode();
    // Every byte after the suite and reserved words: the recipient id, the
    // ML-KEM ciphertext, the ephemeral point and the sealed key.
    for at in (8..encoded.len()).step_by(7) {
        let mut changed = encoded.clone();
        changed[at] ^= 0x01;
        let result = WrappedKey::decode(&changed).and_then(|w| pair.unwrap(&w, b"ctx"));
        assert!(result.is_err(), "flipping byte {at} still opened");
    }
}

#[test]
fn a_key_wrapped_to_another_recipient_is_refused_by_id() {
    let pair = HybridPrivateKey::generate().unwrap();
    let other = HybridPrivateKey::generate().unwrap();
    let wrapped = other.public_key().wrap(&key(), b"ctx").unwrap();
    match pair.unwrap(&wrapped, b"ctx") {
        Err(KeyError::WrongRecipient { expected, found }) => {
            assert_eq!(expected, pair.public_key().id());
            assert_eq!(found, other.public_key().id());
        }
        other => panic!("expected WrongRecipient, got {other:?}"),
    }
}

#[test]
fn relabelling_the_recipient_does_not_open() {
    let pair = HybridPrivateKey::generate().unwrap();
    let other = HybridPrivateKey::generate().unwrap();
    let mut wrapped = other.public_key().wrap(&key(), b"ctx").unwrap();
    wrapped.recipient = pair.public_key().id();
    assert!(matches!(
        pair.unwrap(&wrapped, b"ctx"),
        Err(KeyError::Unwrap)
    ));
}

#[test]
fn each_wrap_is_fresh() {
    let pair = HybridPrivateKey::generate().unwrap();
    let a = pair.public_key().wrap(&key(), b"ctx").unwrap();
    let b = pair.public_key().wrap(&key(), b"ctx").unwrap();
    assert_ne!(a.mlkem_ciphertext, b.mlkem_ciphertext);
    assert_ne!(a.ecdh_ephemeral, b.ecdh_ephemeral);
    assert_ne!(a.sealed, b.sealed);
}

#[test]
fn a_private_key_survives_export_and_import() {
    let pair = HybridPrivateKey::generate().unwrap();
    let wrapped = pair.public_key().wrap(&key(), b"ctx").unwrap();
    let (mlkem, ecdh) = pair.to_bytes().unwrap();
    assert_eq!(mlkem.len(), MLKEM_DECAPSULATION_KEY_LEN);
    assert_eq!(ecdh.len(), P384_PRIVATE_KEY_LEN);
    let again = HybridPrivateKey::from_bytes(&mlkem, &ecdh).unwrap();
    assert_eq!(again.public_key().id(), pair.public_key().id());
    assert_eq!(
        again.unwrap(&wrapped, b"ctx").unwrap().expose(),
        key().expose()
    );
}

#[test]
fn a_public_key_from_its_bytes_wraps_for_the_pair() {
    let pair = HybridPrivateKey::generate().unwrap();
    let public = HybridPublicKey::from_bytes(
        pair.public_key().mlkem_bytes(),
        pair.public_key().ecdh_bytes(),
    )
    .unwrap();
    assert_eq!(public.id(), pair.public_key().id());
    let wrapped = public.wrap(&key(), b"ctx").unwrap();
    assert_eq!(
        pair.unwrap(&wrapped, b"ctx").unwrap().expose(),
        key().expose()
    );
}

#[test]
fn malformed_public_keys_are_refused() {
    let pair = HybridPrivateKey::generate().unwrap();
    let mlkem = pair.public_key().mlkem_bytes();
    let ecdh = pair.public_key().ecdh_bytes();
    assert!(HybridPublicKey::from_bytes(&mlkem[1..], ecdh).is_err());
    assert!(HybridPublicKey::from_bytes(mlkem, &ecdh[1..]).is_err());
    // A point that is not on the curve.
    let mut off_curve = ecdh.to_vec();
    off_curve[96] ^= 0x01;
    assert!(HybridPublicKey::from_bytes(mlkem, &off_curve).is_err());
}

#[test]
fn malformed_private_keys_are_refused() {
    let pair = HybridPrivateKey::generate().unwrap();
    let (mlkem, ecdh) = pair.to_bytes().unwrap();
    assert!(HybridPrivateKey::from_bytes(&mlkem[1..], &ecdh).is_err());
    assert!(HybridPrivateKey::from_bytes(&mlkem, &ecdh[1..]).is_err());
    assert!(HybridPrivateKey::from_bytes(&mlkem, &[0u8; P384_PRIVATE_KEY_LEN]).is_err());
}

#[test]
fn key_ids_differ_between_pairs() {
    let a = HybridPrivateKey::generate().unwrap();
    let b = HybridPrivateKey::generate().unwrap();
    assert_ne!(a.public_key().id(), b.public_key().id());
}

#[test]
fn debug_output_names_no_key_bytes() {
    let pair = HybridPrivateKey::generate().unwrap();
    let printed = format!("{pair:?} {:?} {:?}", pair.public_key(), key());
    assert!(printed.contains(&pair.public_key().id().to_string()));
    assert!(!printed.contains("[0, 1, 2"));
}

#[test]
fn a_decapsulation_key_with_a_changed_public_part_is_refused() {
    let pair = HybridPrivateKey::generate().unwrap();
    let (mlkem, ecdh) = pair.to_bytes().unwrap();
    let mut changed = mlkem.to_vec();
    changed[MLKEM_DECAPSULATION_KEY_LEN - 64 - 10] ^= 0x01;
    assert!(matches!(
        HybridPrivateKey::from_bytes(&changed, &ecdh),
        Err(KeyError::Malformed { .. })
    ));
}

#[test]
fn halves_of_different_ml_kem_keys_are_refused() {
    let a = HybridPrivateKey::generate().unwrap();
    let b = HybridPrivateKey::generate().unwrap();
    let (a_mlkem, a_ecdh) = a.to_bytes().unwrap();
    let (b_mlkem, _) = b.to_bytes().unwrap();
    // A's secret part with B's public key and hash: the hash check passes,
    // and only the pair check can tell.
    let public_at = MLKEM_DECAPSULATION_KEY_LEN - 64 - MLKEM_ENCAPSULATION_KEY_LEN;
    let mut spliced = a_mlkem.to_vec();
    spliced[public_at..MLKEM_DECAPSULATION_KEY_LEN - 32]
        .copy_from_slice(&b_mlkem[public_at..MLKEM_DECAPSULATION_KEY_LEN - 32]);
    assert!(matches!(
        HybridPrivateKey::from_bytes(&spliced, &a_ecdh),
        Err(KeyError::Malformed { .. })
    ));
}
