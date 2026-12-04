//! What survives of the hybrid's replication messages: the producer marks
//! and generation starts Raft entries carry, the batch checksum, and the
//! refusal a listener answers a Raft message with.

use bytes::Bytes;

use super::ErrorCode;
use crate::error::{Error, Result};

/// One leadership generation, and the offset of its first record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenerationStart {
    pub generation: u64,
    pub start_offset: u64,
}

/// Which idempotent producer's batch a replicated record belongs to.
///
/// Shipped with the record so a follower stores it exactly as the leader did:
/// the marks are what let a promoted replica answer a producer's re-send.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ProducerMark {
    #[default]
    None,
    /// The first record of a producer's batch of `len` records.
    Opens {
        producer_id: u64,
        sequence: u64,
        len: u32,
    },
    /// A later record of the batch the record before it belongs to.
    Continues,
    /// A leader's generation-start record. Belongs to no producer; it rides
    /// the marks because the marks are how a record's kind travels. Written
    /// only once the fleet finalized `generation_start`, so every peer reads
    /// it; an older one would refuse the batch with
    /// `UnknownInternalProducerMark`.
    GenerationStart,
    /// An atomic commit record. Written only once the fleet finalized
    /// `atomic_commit`, for the same reason as `GenerationStart`.
    Commit,
    /// A head trim record asking that reads below `floor` be refused. Its
    /// payload is the trim's headers. Written only once the fleet finalized
    /// `head_trim`, and sent only to a peer that advertised
    /// [`PeerCapabilities::HEAD_TRIM`](super::PeerCapabilities::HEAD_TRIM).
    Trim { floor: u64 },
}

/// A refusal: a listener too busy for a Raft message, or one that could not
/// answer it in time.
///
/// The body is the hybrid follower's refusal, unchanged. `expected_offset`
/// was the offset it wanted next and is zero now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicateError {
    pub correlation_id: u64,
    pub code: ErrorCode,
    pub expected_offset: u64,
    pub detail: String,
    /// What `detail` says, as fields a leader reads instead of the text.
    /// Sent only to a caller that offered
    /// [`PeerCapabilities::REFUSAL_REASONS`](super::PeerCapabilities::REFUSAL_REASONS);
    /// `None` encodes the original body, byte for byte, and a leader then
    /// reads `detail` as it always has.
    pub reason: Option<RefusalReason>,
}

/// Why a replica refused a sender at generation `sender`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefusalReason {
    /// Its ballot holds `generation`, the sender's, for `leader`.
    PromisedTo { generation: u64, leader: String },
    /// Its ballot holds the newer `accepted`.
    Accepted { accepted: u64, sender: u64 },
    /// Its routing view is at `have`.
    View { have: u64, sender: u64 },
    /// The control plane's confirmed assignment is at `assigned`.
    Assigned { assigned: u64, sender: u64 },
    /// Its route does not name it a replica of the shard.
    NotAReplica,
    /// It answers a fence but does not vote: a learner, or a copy replaced
    /// until a set change re-admits it. Its position counts for nothing.
    NotVoter,
}

/// The checksum of a batch of records with their marks and header blocks.
///
/// Defined once, here, so the leader and the follower cannot compute it
/// differently — a checksum the two sides disagree about reports corruption on
/// every healthy batch, which is worse than not having one.
///
/// It covers each payload's length and its bytes, in order. Including the
/// length is what stops `["ab", "c"]` and `["a", "bc"]` hashing alike: they are
/// different records, and a follower storing one where the leader has the other
/// is exactly the divergence this is here to catch.
///
/// Marks are covered after the payloads, and only when present, so an
/// unmarked batch checksums exactly as it always has. Publishers are covered
/// with the marks, as they travel. Header blocks are covered last, as they
/// travel, and only when some record has one; `headers` is one per payload,
/// or empty.
pub fn batch_checksum(
    payloads: &[Bytes],
    marks: &[ProducerMark],
    publishers: &[Option<Bytes>],
    headers: &[Option<Bytes>],
) -> u64 {
    let mut hasher = crc32fast::Hasher::new();
    for payload in payloads {
        hasher.update(&(payload.len() as u32).to_be_bytes());
        hasher.update(payload);
    }
    if !marks.is_empty() || !publishers.is_empty() {
        let mut marks = marks.to_vec();
        marks.resize(marks.len().max(publishers.len()), ProducerMark::None);
        let mut encoded = bytes::BytesMut::new();
        put_marks(&mut encoded, &marks, publishers);
        hasher.update(&encoded);
    }
    if any_block(headers) {
        // Tagged, so a section of blocks cannot stand in for marks.
        hasher.update(b"H");
        let mut encoded = bytes::BytesMut::new();
        put_blocks(&mut encoded, headers);
        hasher.update(&encoded);
    }
    u64::from(hasher.finalize())
}

/// Whether any record in `blocks` has a key-and-headers block.
pub(super) fn any_block(blocks: &[Option<Bytes>]) -> bool {
    blocks.iter().any(Option::is_some)
}

/// Key-and-headers blocks as they travel: a `u32` count, then per record a
/// presence byte and, when set, a `u32` length and the block.
pub(super) fn put_blocks(out: &mut bytes::BytesMut, blocks: &[Option<Bytes>]) {
    use bytes::BufMut;
    out.put_u32(blocks.len() as u32);
    for block in blocks {
        match block {
            None => out.put_u8(0),
            Some(block) => {
                out.put_u8(1);
                out.put_u32(block.len() as u32);
                out.extend_from_slice(block);
            }
        }
    }
}

/// Read blocks written by [`put_blocks`] for `count` records. A count that
/// differs, or a section with no block in it, is refused: the encoder writes
/// neither, so accepting them would give one message two encodings.
pub(super) fn take_blocks(
    body: &mut Bytes,
    count: usize,
    require_block: bool,
) -> Result<Vec<Option<Bytes>>> {
    use bytes::Buf;
    let declared = take_u32(body)? as usize;
    if declared != count {
        return Err(Error::InvalidRecordHeaders(
            "headers count differs from payloads",
        ));
    }
    // Each entry takes at least its presence byte.
    if declared > body.remaining() {
        return Err(Error::Incomplete);
    }
    let mut blocks = Vec::with_capacity(declared);
    for _ in 0..declared {
        match take_u8(body)? {
            0 => blocks.push(None),
            1 => {
                let len = take_u32(body)? as usize;
                if len > body.remaining() {
                    return Err(Error::Incomplete);
                }
                blocks.push(Some(body.split_to(len)));
            }
            _ => return Err(Error::Incomplete),
        }
    }
    if require_block && !any_block(&blocks) {
        return Err(Error::InvalidRecordHeaders(
            "headers section holds no block",
        ));
    }
    Ok(blocks)
}

fn take_u32(body: &mut Bytes) -> Result<u32> {
    use bytes::Buf;
    if body.remaining() < 4 {
        return Err(Error::Incomplete);
    }
    Ok(body.get_u32())
}

fn take_u8(body: &mut Bytes) -> Result<u8> {
    use bytes::Buf;
    if !body.has_remaining() {
        return Err(Error::Incomplete);
    }
    Ok(body.get_u8())
}

/// Set on a mark byte when the record's publisher follows the mark: a `u8`
/// length, then the principal.
const MARK_PUBLISHER: u8 = 0x80;

/// Marks as they travel: one byte per record (0 none, 1 opens, 2 continues,
/// 3 generation start, 4 commit, 5 trim), an opening record's byte followed by
/// its producer id, sequence and length, a trim's by its floor. A record with a publisher has
/// [`MARK_PUBLISHER`] set and its publisher after the rest of the mark.
/// `publishers` is one per mark, or empty.
pub(super) fn put_marks(
    out: &mut bytes::BytesMut,
    marks: &[ProducerMark],
    publishers: &[Option<Bytes>],
) {
    use bytes::BufMut;
    for (index, mark) in marks.iter().enumerate() {
        let publisher = publishers.get(index).and_then(Option::as_ref);
        let flag = if publisher.is_some() {
            MARK_PUBLISHER
        } else {
            0
        };
        match mark {
            ProducerMark::None => out.put_u8(flag),
            ProducerMark::Opens {
                producer_id,
                sequence,
                len,
            } => {
                out.put_u8(1 | flag);
                out.put_u64(*producer_id);
                out.put_u64(*sequence);
                out.put_u32(*len);
            }
            ProducerMark::Continues => out.put_u8(2 | flag),
            ProducerMark::GenerationStart => out.put_u8(3 | flag),
            ProducerMark::Commit => out.put_u8(4 | flag),
            ProducerMark::Trim { floor } => {
                out.put_u8(5 | flag);
                out.put_u64(*floor);
            }
        }
        if let Some(publisher) = publisher {
            // A storage limit too, so a longer one never reaches here.
            let len = publisher.len().min(usize::from(u8::MAX));
            out.put_u8(len as u8);
            out.extend_from_slice(&publisher[..len]);
        }
    }
}
