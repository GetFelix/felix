//! The Raft log's decoders for the `raft_record`, `raft_purged` and
//! `raft_snapshot` fuzz targets.
//!
//! The two small files are checksummed, so each also sees the input with its
//! crc rewritten to fit. Without that mutation almost never gets past the
//! check and into the parsing behind it.

use std::io;
use std::path::Path;

use bytes::Bytes;
use openraft::entry::{EntryPayload, RaftEntry};

use super::codec::{EntryCodec, entry_from_record};
use super::{purged, snapshot};
use crate::log::position::one_per_entry;
use crate::log::{AppendRecord, LogRecord, Offset, RecordMark};

openraft::declare_raft_types!(
    pub(crate) Types:
        D = String,
        R = String,
        NodeId = u64,
        Node = openraft::impls::EmptyNode,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
);

type Membership = openraft::impls::Membership<u64, openraft::impls::EmptyNode>;

/// Commands are UTF-8 text and a membership is one voter set of big-endian
/// node ids. The decoders under test are the log's; these only have to be
/// strict, so a refusal reaches the caller as an error.
struct Codec;

impl EntryCodec<Types> for Codec {
    fn encode_data(&self, data: &String) -> io::Result<AppendRecord> {
        Ok(AppendRecord {
            payload: Bytes::copy_from_slice(data.as_bytes()),
            timestamp_micros: 0,
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        })
    }

    fn decode_data(&self, record: LogRecord) -> io::Result<String> {
        String::from_utf8(record.payload.to_vec()).map_err(io::Error::other)
    }

    fn encode_membership(&self, membership: &Membership) -> io::Result<Bytes> {
        Ok(membership.voter_ids().flat_map(u64::to_be_bytes).collect())
    }

    fn decode_membership(&self, payload: &[u8]) -> io::Result<Membership> {
        let (ids, rest) = payload.as_chunks::<8>();
        if !rest.is_empty() {
            return Err(io::Error::other("a membership is whole node ids"));
        }
        let voters = ids.iter().copied().map(u64::from_be_bytes).collect();
        Ok(Membership::new_with_defaults(
            vec![voters],
            std::iter::empty::<u64>(),
        ))
    }

    fn encode_node_id(&self, node_id: &u64) -> String {
        node_id.to_string()
    }

    fn decode_node_id(&self, leader: &str) -> io::Result<u64> {
        leader.parse().map_err(io::Error::other)
    }
}

/// `mark(1) offset(8) generation(8) first_index(8) payload`. A short input is
/// zero-padded so the fuzzer does not have to learn the layout.
pub(crate) fn record(bytes: &[u8]) {
    let mut head = [0u8; 25];
    let n = bytes.len().min(head.len());
    head[..n].copy_from_slice(&bytes[..n]);
    let payload = Bytes::copy_from_slice(bytes.get(25..).unwrap_or_default());
    let word = |at: usize| u64::from_be_bytes(head[at..at + 8].try_into().expect("eight bytes"));
    let (offset, generation, first_index): (Offset, u64, Offset) = (word(1), word(9), word(17));
    let mark = match head[0] % 4 {
        0 => RecordMark::None,
        1 => RecordMark::GenerationStart,
        2 => RecordMark::Membership,
        _ => RecordMark::Trim { floor: word(1) },
    };
    let record = LogRecord {
        offset,
        timestamp_micros: 0,
        checksum: 0,
        payload,
        mark,
        publisher: None,
        headers: None,
        generation,
    };
    // A record log keeps each entry at the offset that is its index.
    let (index, first) = (
        one_per_entry::entry_at(offset),
        one_per_entry::entry_at(first_index),
    );
    if let Ok(entry) = entry_from_record::<Types, _>(&Codec, index, record, first) {
        assert_eq!(entry.index(), offset);
        assert!(offset >= first_index);
        if let EntryPayload::Blank = entry.payload {
            assert!(matches!(mark, RecordMark::GenerationStart));
        }
    }
}

pub(crate) fn purged(dir: &Path, bytes: &[u8]) {
    let mut fixed = bytes.to_vec();
    if fixed.len() == 28 {
        let crc = crate::segment::format::crc32(&[&fixed[0..24]]);
        fixed[24..28].copy_from_slice(&crc.to_be_bytes());
    }
    for bytes in [bytes, fixed.as_slice()] {
        if std::fs::write(dir.join(purged::FILE_NAME), bytes).is_err() {
            return;
        }
        if let Ok(Some(found)) = purged::load(dir) {
            assert_eq!(found.encode().as_slice(), bytes);
        }
    }
}

pub(crate) fn snapshot(dir: &Path, bytes: &[u8]) {
    let mut fixed = bytes.to_vec();
    if fixed.len() >= 40 {
        let crc = crate::segment::format::crc32(&[&fixed[0..36], &fixed[40..]]);
        fixed[36..40].copy_from_slice(&crc.to_be_bytes());
    }
    for bytes in [bytes, fixed.as_slice()] {
        if std::fs::write(dir.join(snapshot::FILE_NAME), bytes).is_err() {
            return;
        }
        // The same read the store's open starts with.
        if let Ok(Some(found)) = snapshot::read(dir, None) {
            assert_eq!(found.meta.len() + found.data.len() + 40, bytes.len());
        }
        // And under a keyring no input knows: a sealed file must fail to
        // open without a panic, and a plaintext one reads as above.
        if let Ok(Some(found)) = snapshot::read(dir, Some(fuzz_keyring())) {
            assert!(!bytes.starts_with(b"FXSN"));
            assert_eq!(found.meta.len() + found.data.len() + 40, bytes.len());
        }
    }
}

/// One keyring for every fuzz input, made once.
fn fuzz_keyring() -> &'static crate::encryption::OpenKeyring {
    static KEYS: std::sync::OnceLock<crate::encryption::OpenKeyring> = std::sync::OnceLock::new();
    KEYS.get_or_init(|| {
        let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
        crate::encryption::Keyring::create(b"fuzz", tenant.public_key(), 0)
            .expect("keyring")
            .1
    })
}
