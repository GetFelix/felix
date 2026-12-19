use super::*;
use crate::LocalCustody;

const CONTEXT: &[u8] = b"cluster-a/tenant-a";

fn sealed(custody: &LocalCustody) -> (HybridPrivateKey, SealedTenantKey) {
    let private = HybridPrivateKey::generate().unwrap();
    let sealed = SealedTenantKey::seal(&private, custody, CONTEXT).unwrap();
    (private, sealed)
}

/// Whether `opened` is `private`: a key wrapped to one opens with the other.
fn same_pair(private: &HybridPrivateKey, opened: &HybridPrivateKey) -> bool {
    let data = SecretKey::from_bytes([9; 32]);
    let wrapped = private.public_key().wrap(&data, b"probe").unwrap();
    opened
        .unwrap(&wrapped, b"probe")
        .is_ok_and(|key| key.expose() == data.expose())
}

#[test]
fn a_sealed_tenant_key_opens_with_its_custody_and_context() {
    let custody = LocalCustody::generate().unwrap();
    let (private, sealed) = sealed(&custody);
    assert_eq!(sealed.id(), private.public_key().id());
    assert_eq!(sealed.root(), custody.root_id());
    let opened = sealed.open(&custody, CONTEXT).unwrap();
    assert!(same_pair(&private, &opened));
}

#[test]
fn another_context_or_root_does_not_open_it() {
    let custody = LocalCustody::generate().unwrap();
    let (_, sealed) = sealed(&custody);
    assert!(matches!(
        sealed.open(&custody, b"cluster-a/tenant-b"),
        Err(KeyError::Unwrap)
    ));
    let other = LocalCustody::generate().unwrap();
    assert!(sealed.open(&other, CONTEXT).is_err());
}

#[test]
fn a_wrap_only_custody_seals_but_cannot_open() {
    let custody = LocalCustody::generate().unwrap();
    let wrap_only = LocalCustody::wrap_only(custody.public_key().clone());
    let (private, sealed) = sealed(&wrap_only);
    assert!(matches!(
        sealed.open(&wrap_only, CONTEXT),
        Err(KeyError::WrapOnly)
    ));
    assert!(same_pair(
        &private,
        &sealed.open(&custody, CONTEXT).unwrap()
    ));
}

#[test]
fn it_encodes_and_decodes_to_the_same_bytes() {
    let custody = LocalCustody::generate().unwrap();
    let (private, sealed) = sealed(&custody);
    let bytes = sealed.encode();
    let decoded = SealedTenantKey::decode(&bytes).unwrap();
    assert_eq!(decoded.encode(), bytes);
    assert_eq!(decoded.id(), sealed.id());
    assert_eq!(decoded.root(), sealed.root());
    assert!(same_pair(
        &private,
        &decoded.open(&custody, CONTEXT).unwrap()
    ));
}

#[test]
fn a_changed_byte_anywhere_is_refused_or_fails_to_open() {
    let custody = LocalCustody::generate().unwrap();
    let (_, sealed) = sealed(&custody);
    let bytes = sealed.encode();
    // Every byte of the header and lengths but the root id, and a sample
    // of the rest. The root id only says which root key to ask.
    let positions = (0..8)
        .chain(HEADER_LEN..HEADER_LEN + 2)
        .chain((HEADER_LEN + 2..bytes.len()).step_by(97));
    for at in positions {
        let mut changed = bytes.clone();
        changed[at] ^= 0x01;
        let opened = SealedTenantKey::decode(&changed).and_then(|key| key.open(&custody, CONTEXT));
        assert!(opened.is_err(), "a change at byte {at} still opened");
    }
}

#[test]
fn the_root_id_is_a_hint_not_part_of_the_seal() {
    let custody = LocalCustody::generate().unwrap();
    let (_, sealed) = sealed(&custody);
    let mut bytes = sealed.encode();
    bytes[8] ^= 0x01;
    let decoded = SealedTenantKey::decode(&bytes).unwrap();
    assert_ne!(decoded.root(), sealed.root());
    assert!(decoded.open(&custody, CONTEXT).is_ok());
}

#[test]
fn a_swapped_public_half_does_not_open() {
    let custody = LocalCustody::generate().unwrap();
    let (_, sealed) = sealed(&custody);
    let (_, other) = self::sealed(&custody);
    let swapped = SealedTenantKey {
        public: other.public.clone(),
        ..sealed.clone()
    };
    assert!(swapped.open(&custody, CONTEXT).is_err());
}

#[test]
fn truncated_or_padded_bytes_are_refused() {
    let custody = LocalCustody::generate().unwrap();
    let (_, sealed) = sealed(&custody);
    let bytes = sealed.encode();
    for len in [0, 3, HEADER_LEN, HEADER_LEN + 1, bytes.len() - 1] {
        assert!(
            SealedTenantKey::decode(&bytes[..len]).is_err(),
            "length {len}"
        );
    }
    let mut padded = bytes.clone();
    padded.push(0);
    assert!(SealedTenantKey::decode(&padded).is_err());
}

#[test]
fn a_rewrap_moves_it_to_a_new_root_and_keeps_the_key() {
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let (private, sealed) = sealed(&old);
    let moved = sealed.rewrap(&old, &new, CONTEXT).unwrap();
    assert_eq!(moved.root(), new.root_id());
    assert_eq!(moved.id(), sealed.id());
    assert!(moved.open(&old, CONTEXT).is_err());
    assert!(moved.open(&new, b"other").is_err());
    assert!(same_pair(&private, &moved.open(&new, CONTEXT).unwrap()));
    assert!(sealed.rewrap(&old, &new, b"other").is_err());
}

#[test]
fn debug_names_the_ids_and_nothing_secret() {
    let custody = LocalCustody::generate().unwrap();
    let (_, sealed) = sealed(&custody);
    let shown = format!("{sealed:?}");
    assert!(shown.contains(&sealed.id().to_string()));
    assert!(!shown.contains("sealed:"));
}

#[test]
fn the_context_names_the_cluster_and_tenant_without_ambiguity() {
    assert_eq!(
        SealedTenantKey::context("ab", "c"),
        [&[0, 0, 0, 2][..], b"ab", b"c"].concat()
    );
    assert_ne!(
        SealedTenantKey::context("ab", "c"),
        SealedTenantKey::context("a", "bc")
    );
}

#[test]
fn a_rewrap_keeps_the_sealed_pair_and_a_reseal_does_not() {
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let (private, sealed) = sealed(&old);
    let moved = sealed.rewrap(&old, &new, CONTEXT).unwrap();
    assert!(sealed.same_sealed_pair(&moved));
    // Sealing the same pair again draws a fresh key-encryption key, so the
    // ciphertext differs even though the pair is the same.
    let resealed = SealedTenantKey::seal(&private, &new, CONTEXT).unwrap();
    assert!(!sealed.same_sealed_pair(&resealed));
    let (_, other) = self::sealed(&new);
    assert!(!sealed.same_sealed_pair(&other));
}
