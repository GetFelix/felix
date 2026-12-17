//! Entry points for the libFuzzer targets in `crates/server/felix-storage/fuzz`.
//!
//! Behind the `fuzzing` feature and not an API: they reach decoders the crate
//! does not export. Each one asserts the properties its target checks, so a
//! violation is a panic libFuzzer records.

use bytes::Bytes;

use crate::counter_log::record::CounterOp;

/// Decode a counter record. Anything that decodes re-encodes to exactly the
/// bytes it came from: the decoder rejects slack, so two byte strings cannot
/// mean one record.
pub fn counter_record(bytes: &[u8]) {
    let _ = crate::counter_log::decode_sum(bytes);
    if let Ok(op) = CounterOp::decode(&Bytes::copy_from_slice(bytes)) {
        assert_eq!(op.encode().as_ref(), bytes);
    }
}

/// Decode `bytes` as each small per-shard state file: the durable mark, the
/// replica state, the replica set, the generation history, the producer
/// snapshot and the keyring. Also as the data directory's storage id and run
/// state, the files outside a shard.
pub fn sidecar_state(bytes: &[u8]) {
    crate::disk_log::fuzzing::sidecars(bytes);
    keyring(bytes);
    storage_id(bytes);
    run_state(bytes);
}

/// A keyring that decodes re-encodes to exactly its bytes. The checksum is
/// also patched, so the layout checks behind it are reached.
fn keyring(bytes: &[u8]) {
    use crate::encryption::Keyring;

    let mut fixed = bytes.to_vec();
    if fixed.len() >= 4 {
        let body = fixed.len() - 4;
        let crc = crc32fast::hash(&fixed[..body]);
        fixed[body..].copy_from_slice(&crc.to_be_bytes());
    }
    for bytes in [bytes, fixed.as_slice()] {
        if let Ok(keyring) = Keyring::decode(bytes) {
            assert_eq!(keyring.encode().as_slice(), bytes);
        }
    }
}

fn run_state(bytes: &[u8]) {
    use crate::run_state::{ENCODED_LEN, ENCODED_LEN_BOOT, decode, encode, encode_boot};

    let mut fixed = bytes.to_vec();
    if fixed.len() == ENCODED_LEN || fixed.len() == ENCODED_LEN_BOOT {
        let body = fixed.len() - 4;
        let crc = crc32fast::hash(&fixed[..body]);
        fixed[body..].copy_from_slice(&crc.to_be_bytes());
    }
    for bytes in [bytes, fixed.as_slice()] {
        if let Some(record) = decode(bytes) {
            let encoded = match record.boot {
                Some(boot) => encode_boot(record.id, boot).to_vec(),
                None => encode(record.state, record.flags, record.id).to_vec(),
            };
            assert_eq!(encoded.as_slice(), bytes);
        }
    }
}

fn storage_id(bytes: &[u8]) {
    use crate::storage_identity::{ENCODED_LEN, StorageId};

    let mut fixed = bytes.to_vec();
    if fixed.len() == ENCODED_LEN {
        let crc = crc32fast::hash(&fixed[..ENCODED_LEN - 4]);
        fixed[ENCODED_LEN - 4..].copy_from_slice(&crc.to_be_bytes());
    }
    for bytes in [bytes, fixed.as_slice()] {
        if let Some(id) = StorageId::decode(bytes) {
            assert_eq!(id.encode().as_slice(), bytes);
        }
    }
}

/// Plan the recovery of the shard in `dir`, then recover it: startup must
/// reach the verdict the plan reached, and planning must have written nothing.
pub fn recovery_plan_agrees(dir: &std::path::Path, repair_checksum_tail: bool) {
    crate::disk_log::fuzzing::recovery_plan_agrees(dir, repair_checksum_tail);
}

/// Turn `bytes` into a record that is not necessarily an entry and read it
/// as one, the way the log's reader does. A decode may refuse the record and
/// must not panic; an entry it returns must sit at the record's offset.
#[cfg(feature = "raft")]
pub fn raft_record(bytes: &[u8]) {
    crate::raft_log::fuzzing::record(bytes);
}

/// Read `bytes` as the purged-id file of the log directory `dir`.
#[cfg(feature = "raft")]
pub fn raft_purged(dir: &std::path::Path, bytes: &[u8]) {
    crate::raft_log::fuzzing::purged(dir, bytes);
}

/// Read `bytes` as the snapshot file of the directory `dir`, as startup does.
#[cfg(feature = "raft")]
pub fn raft_snapshot(dir: &std::path::Path, bytes: &[u8]) {
    crate::raft_log::fuzzing::snapshot(dir, bytes);
}

/// Read `bytes` as a frame segment header, and as a frame of a sealed
/// segment at a position its first byte picks, under one fixed key. A header
/// that decodes re-encodes to exactly the bytes it took. A sealed frame that
/// opens re-encodes and seals to exactly its bytes, so nothing opens but
/// what the key sealed there; with a key no input knows, the open must fail
/// and must not panic.
pub fn sealed_frame(bytes: &[u8]) {
    use std::sync::OnceLock;

    use crate::encryption::{Keyring, OpenKeyring, SALT_LEN, SegmentKey, SegmentSalt};
    use crate::segment::frame::{
        FrameSegmentHeader, decode_sealed_frame, encode_frame, encode_sealed_frame, seal_frame,
    };

    if let Ok(header) = FrameSegmentHeader::decode(bytes) {
        let encoded = header.encode();
        assert_eq!(encoded.as_slice(), &bytes[..encoded.len()]);
    }

    static KEY: OnceLock<SegmentKey> = OnceLock::new();
    let key = KEY.get_or_init(|| {
        let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
        let keys: OpenKeyring = Keyring::create(b"fuzz", tenant.public_key(), 0)
            .expect("keyring")
            .1;
        let id = keys.newest().0;
        SegmentKey::derive(&keys, id, 0, &SegmentSalt::from_bytes([0; SALT_LEN]))
            .expect("segment key")
    });
    let position = u64::from(bytes.first().copied().unwrap_or(0));
    if let Ok((frame, used)) = decode_sealed_frame(bytes, position, key) {
        let mut again = Vec::new();
        encode_frame(&mut again, &frame);
        seal_frame(&mut again, 0, position, key).expect("reseal");
        // Under one key and position sealing is deterministic, so the
        // bytes must come back exactly.
        assert_eq!(again.as_slice(), &bytes[..used as usize]);
        let mut once = Vec::new();
        encode_sealed_frame(&mut once, &frame, position, key).expect("seal");
        assert_eq!(once, again);
    }
}

/// Read `bytes` as a record segment header, and as a record of a sealed
/// segment at a position its first byte picks, under one fixed key. A header
/// that decodes re-encodes to exactly the bytes it read: all of a sealed
/// header, and a plaintext header up to its checksum, since the plaintext
/// header's reserved word is not read. A sealed record that
/// opens re-encodes and seals to exactly its bytes, so nothing opens but
/// what the key sealed there; with a key no input knows, the open must fail
/// and must not panic.
pub fn sealed_record(bytes: &[u8]) {
    use std::sync::OnceLock;

    /// The bytes of a plaintext segment header that decoding reads: up to
    /// and including `header_crc`.
    const PLAINTEXT_HEADER_READ: usize = 28;

    use crate::encryption::{Keyring, OpenKeyring, SALT_LEN, SegmentKey, SegmentSalt};
    use crate::segment::format::{
        SegmentHeader, decode_sealed_record, encode_record_at, seal_record,
    };

    if let Ok(header) = SegmentHeader::decode(bytes) {
        let encoded = header.encode();
        let read = if header.seal.is_some() {
            encoded.len()
        } else {
            PLAINTEXT_HEADER_READ
        };
        assert_eq!(&encoded[..read], &bytes[..read]);
        assert!(encoded[read..].iter().all(|&byte| byte == 0));
    }

    static KEY: OnceLock<SegmentKey> = OnceLock::new();
    let key = KEY.get_or_init(|| {
        let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
        let keys: OpenKeyring = Keyring::create(b"fuzz", tenant.public_key(), 0)
            .expect("keyring")
            .1;
        let id = keys.newest().0;
        SegmentKey::derive(&keys, id, 0, &SegmentSalt::from_bytes([0; SALT_LEN]))
            .expect("segment key")
    });
    let position = u64::from(bytes.first().copied().unwrap_or(0));
    if let Ok((record, used)) = decode_sealed_record(bytes, position, key) {
        let mut again = Vec::new();
        encode_record_at(
            &mut again,
            record.header.generation,
            record.header.offset,
            record.header.timestamp_micros,
            &record.payload,
            record.headers.as_deref(),
            record.publisher.as_deref(),
            &record.mark,
        );
        seal_record(&mut again, 0, position, key).expect("reseal");
        // Under one key and position sealing is deterministic, so the
        // bytes must come back exactly.
        assert_eq!(again.as_slice(), &bytes[..used as usize]);
    }
}
