use tempfile::tempdir;

use super::*;

fn entry(segment_id: SegmentId, base_offset: Offset, last_offset: Offset) -> ManifestEntry {
    ManifestEntry {
        segment_id,
        base_offset,
        last_offset,
        size_bytes: 100 + segment_id,
        checksum: 0xdead_beef ^ segment_id as u32,
        oldest_timestamp_micros: 10 * base_offset,
        newest_timestamp_micros: 10 * last_offset,
        key: format!("shard/{base_offset:020}-{segment_id:020}.segment"),
        uploaded_under: UploadedUnder::Tenant(KeyId::from_bytes([segment_id as u8; 16])),
    }
}

fn manifest(entries: &[ManifestEntry]) -> Manifest {
    let mut manifest = Manifest::default();
    for entry in entries {
        manifest.insert(entry.clone()).expect("insert");
    }
    manifest
}

#[test]
fn round_trips_through_its_encoding() {
    let original = manifest(&[entry(2, 10, 19), entry(0, 0, 4), entry(1, 5, 9)]);
    let decoded = Manifest::decode(&original.encode()).expect("decode");
    assert_eq!(decoded, original);
    let bases: Vec<_> = decoded.entries().iter().map(|e| e.base_offset).collect();
    assert_eq!(bases, [0, 5, 10], "kept in offset order");
}

#[test]
fn an_empty_manifest_round_trips() {
    let decoded = Manifest::decode(&Manifest::default().encode()).expect("decode");
    assert!(decoded.entries().is_empty());
}

#[test]
fn any_flipped_byte_fails_to_decode() {
    let bytes = manifest(&[entry(0, 0, 4), entry(1, 5, 9)]).encode();
    for at in 0..bytes.len() {
        let mut damaged = bytes.clone();
        damaged[at] ^= 0x01;
        assert!(Manifest::decode(&damaged).is_none(), "byte {at}");
    }
    assert!(Manifest::decode(&bytes[..bytes.len() - 1]).is_none());
}

#[test]
fn refuses_an_entry_overlapping_another() {
    let mut manifest = manifest(&[entry(0, 0, 4)]);
    assert!(manifest.insert(entry(1, 4, 9)).is_err());
    assert!(manifest.insert(entry(1, 5, 9)).is_ok());
}

#[test]
fn covers_only_ranges_with_no_gap() {
    let manifest = manifest(&[entry(0, 0, 4), entry(1, 5, 9), entry(3, 20, 29)]);
    assert!(manifest.covers(0, 10));
    assert!(manifest.covers(3, 7));
    assert!(manifest.covers(10, 10), "an empty range is covered");
    assert!(!manifest.covers(0, 11));
    assert!(!manifest.covers(8, 21), "10..20 was never copied");
    assert!(manifest.covers(20, 30));
}

#[test]
fn forget_from_drops_every_entry_holding_the_offset_or_later() {
    let mut manifest = manifest(&[entry(0, 0, 4), entry(1, 5, 9), entry(2, 10, 14)]);
    assert!(manifest.forget_from(7));
    let lasts: Vec<_> = manifest.entries().iter().map(|e| e.last_offset).collect();
    assert_eq!(lasts, [4], "the entry cut in the middle goes too");
    assert!(!manifest.forget_from(5));
}

#[test]
fn an_absent_manifest_loads_empty_and_a_damaged_one_fails() {
    let dir = tempdir().expect("dir");
    assert!(load(dir.path()).expect("absent").entries().is_empty());

    let written = manifest(&[entry(0, 0, 4)]);
    store(dir.path(), &written).expect("store");
    assert_eq!(load(dir.path()).expect("load"), written);

    let path = dir.path().join(FILE_NAME);
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[HEADER_LEN] ^= 0xff;
    std::fs::write(&path, bytes).expect("damage");
    assert!(load(dir.path()).is_err());
}

#[test]
fn a_version_1_manifest_loads_and_reads_as_unsure() {
    let entries = [entry(0, 0, 4), entry(1, 5, 9)];
    let decoded = Manifest::decode(&manifest(&entries).encode_v1()).expect("v1 decodes");
    assert_eq!(decoded.entries().len(), 2);
    assert!(
        decoded
            .entries()
            .iter()
            .all(|e| e.uploaded_under == UploadedUnder::Unknown)
    );
    let keys = decoded.tenant_keys();
    assert!(keys.unsure, "an entry with no recorded key makes it unsure");
    assert!(keys.versions.is_empty());
    // Written back, the entries stay unknown instead of turning into "no key".
    let again = Manifest::decode(&decoded.encode()).expect("decodes");
    assert_eq!(again, decoded);
}

#[test]
fn a_version_1_entry_of_a_shard_without_a_keyring_names_no_tenant_key() {
    let bytes = manifest(&[entry(0, 0, 4)]).encode_v1();
    let decoded = Manifest::decode_as(&bytes, UploadedUnder::NoTenantKey).expect("decodes");
    assert!(!decoded.tenant_keys().unsure);
    assert!(decoded.tenant_keys().versions.is_empty());
}

fn version_of(bytes: &[u8]) -> u16 {
    u16::from_be_bytes(bytes[4..6].try_into().unwrap())
}

#[test]
fn a_manifest_with_no_tenant_key_is_written_as_version_1() {
    let mut a = entry(0, 0, 4);
    let mut b = entry(1, 5, 9);
    a.uploaded_under = UploadedUnder::NoTenantKey;
    b.uploaded_under = UploadedUnder::Unknown;
    let plain = manifest(&[a, b]);
    let bytes = plain.encode();
    assert_eq!(version_of(&bytes), 1);
    assert_eq!(bytes, plain.encode_v1(), "byte for byte what 0.8 writes");
    assert!(Manifest::decode(&bytes).is_some());
}

#[test]
fn a_manifest_naming_a_tenant_key_is_written_as_version_2() {
    let keyed = manifest(&[entry(0, 0, 4)]);
    let bytes = keyed.encode();
    assert_eq!(version_of(&bytes), 2);
    assert_eq!(Manifest::decode(&bytes).expect("decodes"), keyed);
}

#[test]
fn a_manifest_version_this_build_does_not_know_does_not_decode() {
    let mut bytes = manifest(&[entry(0, 0, 4)]).encode();
    bytes[4..6].copy_from_slice(&3u16.to_be_bytes());
    let len = bytes.len();
    let crc = crate::segment::format::crc32(&[&bytes[..len - CRC_LEN]]);
    bytes[len - CRC_LEN..].copy_from_slice(&crc.to_be_bytes());
    assert!(Manifest::decode(&bytes).is_none());
}

#[test]
fn tenant_keys_lists_each_version_once_and_skips_shards_without_one() {
    let mut a = entry(0, 0, 4);
    let mut b = entry(1, 5, 9);
    let mut c = entry(2, 10, 14);
    let id = KeyId::from_bytes([7; 16]);
    a.uploaded_under = UploadedUnder::Tenant(id);
    b.uploaded_under = UploadedUnder::Tenant(id);
    c.uploaded_under = UploadedUnder::NoTenantKey;
    let keys = manifest(&[a, b, c]).tenant_keys();
    assert_eq!(keys.versions, HashSet::from([id]));
    assert!(!keys.unsure);
    assert_eq!(Manifest::default().tenant_keys(), OffloadedKeys::default());
}

#[test]
fn forgetting_the_last_entry_of_a_version_clears_it() {
    let mut m = manifest(&[entry(0, 0, 4), entry(1, 5, 9)]);
    assert_eq!(m.tenant_keys().versions.len(), 2);
    m.forget_from(5);
    assert_eq!(m.tenant_keys().versions.len(), 1);
    m.clear();
    assert!(m.tenant_keys().versions.is_empty());
}
