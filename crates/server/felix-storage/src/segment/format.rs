//! On-disk encoding for durable log segments.
//!
//! The format is deliberately independent of `felix-wire`: network framing is
//! allowed to change shape for latency reasons, while bytes already on disk must
//! stay readable by every later build. What the two share is the convention —
//! big-endian integers, a magic/version prefix, an explicit length — not code.
//!
//! The authoritative description lives in `docs/storage-format.md`; this module
//! is the implementation of that document and the two must move together.

use bytes::Bytes;

use crate::encryption::{OpenKeyring, SALT_LEN, SegmentKey, SegmentSalt};
use crate::log::{Offset, ProducerBatch, RecordMark};
use crate::segment::frame::{
    SEAL_SUITE, SEAL_TAG_LEN, SEALED_FLAG, SEALED_FORMAT_VERSION, SegmentSeal,
};
use crate::{Corruption, CorruptionKind};

/// `"FLSG"` — **F**e**L**ix **S**e**g**ment. Identifies a segment data file.
///
/// Deliberately distinct from `felix-wire`'s frame magic `"FLX1"`: storage bytes
/// and network bytes are separate formats with separate versioning, and either
/// turning up where the other belongs should be rejected on the first four bytes
/// rather than misparsed.
pub const SEGMENT_MAGIC: u32 = 0x464C_5347;
/// `"FLSI"` — **F**e**L**ix **S**egment **I**ndex. Identifies a sparse index file.
pub const INDEX_MAGIC: u32 = 0x464C_5349;
/// The segment layout described here, and the only one read.
///
/// Every record header carries the generation that wrote it, and every record
/// kind is open to every segment. A segment of any other version is refused
/// at open with `CorruptionKind::SegmentVersion`, naming the version found,
/// and never taken for a torn tail and cut. 0.8 starts fresh, so there is no
/// older layout to read.
pub const FORMAT_VERSION: u16 = 9;

/// The longest publisher a record carries. Its length is stored in one byte.
pub const MAX_PUBLISHER_BYTES: usize = u8::MAX as usize;

/// The version every index file is written at, and the only one read.
pub const INDEX_VERSION: u16 = 3;

/// Bytes occupied by a segment file header.
pub const SEGMENT_HEADER_LEN: u64 = 32;
/// Bytes occupied by a sealed record segment's header.
pub const SEALED_SEGMENT_HEADER_LEN: u64 = 52;
/// Bytes occupied by a record header, excluding its tag and body.
pub const RECORD_HEADER_LEN: u64 = 36;
/// Bytes a record opening a producer batch carries after its header.
pub const PRODUCER_TAG_LEN: u64 = 20;
/// Bytes a trim record carries after its header: the floor.
pub const TRIM_TAG_LEN: u64 = 8;
/// Bytes occupied by an index file header.
pub const INDEX_HEADER_LEN: u64 = 24;
/// Bytes occupied by a single sparse index entry.
pub const INDEX_ENTRY_LEN: u64 = 16;

/// Ceiling on a single record's payload, enforced before any allocation is made
/// on behalf of a length field read from disk. A corrupt `payload_len` is
/// otherwise a request to allocate up to 4 GiB.
pub const MAX_PAYLOAD_BYTES: u32 = 64 * 1024 * 1024;

/// Decode results carry a [`Corruption`] rather than an I/O error: these
/// functions operate on bytes already in memory.
pub type DecodeResult<T> = std::result::Result<T, Corruption>;

/// The fixed prefix of a segment data file.
///
/// ```text
///  0   4  magic              u32  "FLSG"
///  4   2  version            u16
///  6   2  flags              u16
///  8   8  base_offset        u64  logical offset of the segment's first record
/// 16   8  created_at_micros  u64
/// 24   4  header_crc         u32  crc32 over bytes 0..24
/// 28   4  reserved           u32  zero
/// ```
///
/// A sealed segment is version 10 with [`SEALED_FLAG`], and its header is 52
/// bytes:
///
/// ```text
///  0   4  magic              u32  "FLSG"
///  4   2  version            u16  10
///  6   2  flags              u16  SEALED_FLAG
///  8   8  base_offset        u64
/// 16   8  created_at_micros  u64
/// 24   4  data_key_id        u32  the keyring entry the segment key derives from
/// 28   2  suite              u16  1
/// 30   2  reserved           u16  zero
/// 32  16  salt                    random, one per segment
/// 48   4  header_crc         u32  crc32 over bytes 0..48
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHeader {
    pub base_offset: Offset,
    pub created_at_micros: u64,
    /// `0` for a plaintext segment and [`SEALED_FLAG`] for a sealed one;
    /// any other value is refused.
    pub flags: u16,
    /// Set when the segment's record bodies are sealed.
    pub seal: Option<SegmentSeal>,
}

impl SegmentHeader {
    pub fn new(base_offset: Offset, created_at_micros: u64) -> Self {
        Self {
            base_offset,
            created_at_micros,
            flags: 0,
            seal: None,
        }
    }

    /// A header for a segment whose record bodies are sealed under `seal`.
    pub fn sealed(base_offset: Offset, created_at_micros: u64, seal: SegmentSeal) -> Self {
        Self {
            base_offset,
            created_at_micros,
            flags: SEALED_FLAG,
            seal: Some(seal),
        }
    }

    /// Bytes this header takes, and so where the segment's first record
    /// starts.
    pub fn encoded_len(&self) -> u64 {
        if self.seal.is_some() {
            SEALED_SEGMENT_HEADER_LEN
        } else {
            SEGMENT_HEADER_LEN
        }
    }

    /// Bytes the header at the front of `buf` takes, read from its version
    /// alone, so a reader knows how much to read before decoding it. The
    /// version is checked again, with everything else, by [`Self::decode`].
    pub fn len_of(buf: &[u8]) -> DecodeResult<u64> {
        if buf.len() < 6 {
            return Err(truncated(6, buf.len() as u64));
        }
        match read_u16(buf, 4) {
            FORMAT_VERSION => Ok(SEGMENT_HEADER_LEN),
            SEALED_FORMAT_VERSION => Ok(SEALED_SEGMENT_HEADER_LEN),
            found => Err(Corruption::new(CorruptionKind::SegmentVersion { found })),
        }
    }

    /// The key this segment's bodies are sealed under, from `keys`, the
    /// shard's open keyring. `Ok(None)` for a plaintext segment. A sealed
    /// segment with no keyring, or one that lacks its key, is
    /// [`CorruptionKind::SegmentKey`].
    pub fn segment_key(&self, keys: Option<&OpenKeyring>) -> DecodeResult<Option<SegmentKey>> {
        let Some(seal) = self.seal else {
            return Ok(None);
        };
        let refuse = |detail| {
            Corruption::new(CorruptionKind::SegmentKey {
                key_id: seal.key_id,
                detail,
            })
        };
        let keys = keys.ok_or_else(|| refuse("no keyring is open"))?;
        SegmentKey::derive(keys, seal.key_id, self.base_offset, &seal.salt)
            .map(Some)
            .ok_or_else(|| refuse("the keyring does not hold it"))
    }

    /// Whether this segment may start at `base_offset` when the segment
    /// before it ends at `expected`: only right there, since a record log
    /// never skips offsets between segments.
    pub(crate) fn may_follow(&self, expected: Offset) -> bool {
        self.base_offset == expected
    }

    pub fn encode(&self) -> Vec<u8> {
        let version = if self.seal.is_some() {
            SEALED_FORMAT_VERSION
        } else {
            FORMAT_VERSION
        };
        self.encode_at(version)
    }

    /// [`Self::encode`] under another version number, so a test can write a
    /// segment this build must refuse. The layout follows `self`, not
    /// `version`.
    pub(crate) fn encode_at(&self, version: u16) -> Vec<u8> {
        let mut buf = vec![0u8; self.encoded_len() as usize];
        buf[0..4].copy_from_slice(&SEGMENT_MAGIC.to_be_bytes());
        buf[4..6].copy_from_slice(&version.to_be_bytes());
        buf[6..8].copy_from_slice(&self.flags.to_be_bytes());
        buf[8..16].copy_from_slice(&self.base_offset.to_be_bytes());
        buf[16..24].copy_from_slice(&self.created_at_micros.to_be_bytes());
        let crc_at = match self.seal {
            None => 24,
            Some(seal) => {
                buf[24..28].copy_from_slice(&seal.key_id.to_be_bytes());
                buf[28..30].copy_from_slice(&SEAL_SUITE.to_be_bytes());
                buf[32..48].copy_from_slice(seal.salt.as_bytes());
                48
            }
        };
        let checksum = crc32(&[&buf[0..crc_at]]);
        buf[crc_at..crc_at + 4].copy_from_slice(&checksum.to_be_bytes());
        buf
    }

    pub fn decode(buf: &[u8]) -> DecodeResult<Self> {
        if (buf.len() as u64) < SEGMENT_HEADER_LEN {
            return Err(truncated(SEGMENT_HEADER_LEN, buf.len() as u64));
        }
        let magic = read_u32(buf, 0);
        if magic != SEGMENT_MAGIC {
            return Err(Corruption::new(CorruptionKind::SegmentMagic {
                found: magic,
            }));
        }
        let len = Self::len_of(buf)?;
        if (buf.len() as u64) < len {
            return Err(truncated(len, buf.len() as u64));
        }
        let sealed = len == SEALED_SEGMENT_HEADER_LEN;
        let flags = read_u16(buf, 6);
        if flags != if sealed { SEALED_FLAG } else { 0 } {
            return Err(Corruption::new(CorruptionKind::SegmentFlags {
                found: flags,
            }));
        }
        let crc_at = if sealed { 48 } else { 24 };
        let expected = read_u32(buf, crc_at);
        let found = crc32(&[&buf[0..crc_at]]);
        if expected != found {
            return Err(Corruption::new(CorruptionKind::SegmentHeaderChecksum {
                expected,
                found,
            }));
        }
        let seal = if sealed {
            let suite = read_u16(buf, 28);
            let reserved = read_u16(buf, 30);
            if suite != SEAL_SUITE || reserved != 0 {
                return Err(Corruption::new(CorruptionKind::SealSuite {
                    found: suite,
                    reserved,
                }));
            }
            let mut salt = [0u8; SALT_LEN];
            salt.copy_from_slice(&buf[32..48]);
            Some(SegmentSeal {
                key_id: read_u32(buf, 24),
                salt: SegmentSalt::from_bytes(salt),
            })
        } else {
            None
        };
        Ok(Self {
            base_offset: read_u64(buf, 8),
            created_at_micros: read_u64(buf, 16),
            flags,
            seal,
        })
    }
}

/// The fixed-size prefix of a record.
///
/// ```text
///  0   4  len_and_flags      u32  body length, and the kind and body flags in the top bits
///  4   8  offset             u64  logical offset of this record
/// 12   8  timestamp_micros   u64
/// 20   8  generation         u64  generation of the leader that wrote it
/// 28   4  header_crc         u32  crc32 over bytes 0..28
/// 32   4  checksum           u32  crc32 over bytes 0..32, the tag, and the body
/// 36  20  producer tag            only when the record opens a producer batch:
///                                 producer_id u64, sequence u64, len u32
/// 36   8  trim tag                only on a trim record: floor u64
///     n   body: with bit 26 a u32 length and the key-and-headers block,
///             then the payload, then with bit 27 the publisher and its u8 length
/// ```
///
/// Bit 31 of `len_and_flags` says the record opens an idempotent producer's
/// batch and the tag follows; bit 30 says it continues the batch the record
/// before it belongs to. Bit 29 marks a generation-start record and
/// bit 28 a commit record (see `RecordMark::Commit`). Bits 29 and 28 together
/// mark a trim record (see `RecordMark::Trim`). Bits 30 and 29 mark
/// a membership record, bits 30 and 28 a counter delta, bits 30, 29 and 28
/// a counter checkpoint, and bits 31, 30 and 29 a consumer group's write.
/// Bits 31 and 30 alone, and bits 31 and 28 alone, are not used: they are
/// refused as unknown flags.
/// Bit 27 is not a kind:
/// it says the body ends with the principal that published the record,
/// followed by that principal's length in one byte. Bit 26 is not a kind
/// either: it says the body starts with the record's key and headers. Bodies
/// are capped at 2^26 bytes, so the length reaches bit 26 only for a body of
/// exactly 2^26: bit 26 with no length bits under it is that body, never
/// headers. The length word is
/// covered by the header checksum, so a reader can walk to the next record
/// from the header alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordHeader {
    /// The body's length: the payload, plus the publisher and its length byte
    /// when [`Self::has_publisher`].
    pub payload_len: u32,
    pub offset: Offset,
    pub timestamp_micros: u64,
    /// CRC-32 over bytes `0..28`. Validated before `payload_len` is used for
    /// anything, which is what lets recovery tell an unfinished write from a
    /// rotted length field.
    pub header_crc: u32,
    pub checksum: u32,
    /// The record's kind, from the kind bits.
    pub kind: RecordKind,
    /// The body ends with the record's publisher.
    pub has_publisher: bool,
    /// The body starts with the record's key and headers.
    pub has_headers: bool,
    /// The generation of the leader that wrote the record, or
    /// [`crate::log::UNKNOWN_WRITER`].
    pub generation: u64,
}

/// What a record's kind bits say it is. See [`RecordMark`] for what each
/// kind means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordKind {
    /// No kind bit: an ordinary record.
    Plain,
    /// Bit 31: opens a producer batch, and the 20-byte producer tag follows.
    Opens,
    /// Bit 30: continues the producer batch before it.
    Continues,
    /// Bit 29: a leader's generation-start record.
    GenerationStart,
    /// Bit 28: an atomic commit.
    Commit,
    /// Bits 29 and 28: a head trim, and the 8-byte floor follows.
    Trim,
    /// Bits 30 and 29: a replica-set change.
    Membership,
    /// Bits 30 and 28: a counter add.
    CounterDelta,
    /// Bits 30, 29 and 28: every counter's running sum.
    CounterCheckpoint,
    /// Bits 31, 30 and 29: a consumer group's write.
    Group,
}

impl RecordKind {
    /// Bytes between the record header and the body.
    pub fn tag_len(self) -> u64 {
        match self {
            Self::Opens => PRODUCER_TAG_LEN,
            Self::Trim => TRIM_TAG_LEN,
            Self::Plain
            | Self::Continues
            | Self::GenerationStart
            | Self::Commit
            | Self::Membership
            | Self::CounterDelta
            | Self::CounterCheckpoint
            | Self::Group => 0,
        }
    }
}

const FLAG_OPENS_BATCH: u32 = 1 << 31;
const FLAG_CONTINUES_BATCH: u32 = 1 << 30;
const FLAG_GENERATION_START: u32 = 1 << 29;
const FLAG_COMMIT: u32 = 1 << 28;
/// The kinds of two or three bits. Bit 30 alone is a continuing record.
const FLAG_TRIM: u32 = FLAG_GENERATION_START | FLAG_COMMIT;
const FLAG_MEMBERSHIP: u32 = FLAG_CONTINUES_BATCH | FLAG_GENERATION_START;
const FLAG_COUNTER_DELTA: u32 = FLAG_CONTINUES_BATCH | FLAG_COMMIT;
const FLAG_COUNTER_CHECKPOINT: u32 = FLAG_CONTINUES_BATCH | FLAG_GENERATION_START | FLAG_COMMIT;
const FLAG_GROUP: u32 = FLAG_OPENS_BATCH | FLAG_CONTINUES_BATCH | FLAG_GENERATION_START;
const KIND_MASK: u32 =
    FLAG_OPENS_BATCH | FLAG_CONTINUES_BATCH | FLAG_GENERATION_START | FLAG_COMMIT;
const FLAG_PUBLISHER: u32 = 1 << 27;
const FLAG_MASK: u32 = KIND_MASK | FLAG_PUBLISHER;
/// Also the 2^26 bit of a body's length; see [`RecordHeader`].
const FLAG_HEADERS: u32 = 1 << 26;
/// The length a body's key-and-headers block is prefixed with.
pub const HEADERS_LEN_BYTES: usize = 4;

/// Bytes a record body takes: the key-and-headers block with its length, the
/// payload, and the publisher with its length byte.
pub fn body_len(payload_len: usize, headers: Option<&[u8]>, publisher: Option<&[u8]>) -> usize {
    headers.map_or(0, |headers| HEADERS_LEN_BYTES + headers.len())
        + payload_len
        + publisher.map_or(0, |publisher| publisher.len() + 1)
}

/// Whether a body this long may be written. A record with a key and headers
/// stops one byte short of [`MAX_PAYLOAD_BYTES`], so its length never reads as
/// the plain 2^26 body.
pub fn body_fits(body_len: usize, has_headers: bool) -> bool {
    body_len <= MAX_PAYLOAD_BYTES as usize - usize::from(has_headers)
}

/// Bytes a record with this body and mark takes on disk. See [`body_len`].
pub fn record_len(body_len: usize, mark: &RecordMark) -> u64 {
    let tag = match mark {
        RecordMark::Opens(_) => PRODUCER_TAG_LEN,
        RecordMark::Trim { .. } => TRIM_TAG_LEN,
        RecordMark::None
        | RecordMark::Continues
        | RecordMark::GenerationStart
        | RecordMark::Commit
        | RecordMark::Membership
        | RecordMark::CounterDelta
        | RecordMark::CounterCheckpoint
        | RecordMark::Group
        | RecordMark::OffsetRule
        | RecordMark::Batch(_) => 0,
    };
    RECORD_HEADER_LEN + tag + body_len as u64
}

impl RecordHeader {
    /// Total bytes this record occupies on disk, header included.
    pub fn encoded_len(&self) -> u64 {
        RECORD_HEADER_LEN + self.kind.tag_len() + u64::from(self.payload_len)
    }

    /// Where the payload starts, relative to the record.
    fn payload_start(&self) -> usize {
        (self.encoded_len() - u64::from(self.payload_len)) as usize
    }

    /// Decode a record header.
    pub fn decode(buf: &[u8]) -> DecodeResult<Self> {
        if (buf.len() as u64) < RECORD_HEADER_LEN {
            return Err(truncated(RECORD_HEADER_LEN, buf.len() as u64));
        }
        // The header checksum is verified first, before any field is used.
        // Everything downstream — the payload length, the offset, how far to
        // step to the next record — is only meaningful once the header is known
        // to be intact.
        let crc_at = RECORD_HEADER_LEN as usize - 8;
        let header_crc = read_u32(buf, crc_at);
        let found = crc32(&[&buf[0..crc_at]]);
        if header_crc != found {
            return Err(Corruption::new(CorruptionKind::RecordHeaderChecksum {
                expected: header_crc,
                found,
            }));
        }
        let len_and_flags = read_u32(buf, 0);
        let kind = match len_and_flags & KIND_MASK {
            0 => RecordKind::Plain,
            FLAG_OPENS_BATCH => RecordKind::Opens,
            FLAG_CONTINUES_BATCH => RecordKind::Continues,
            FLAG_GENERATION_START => RecordKind::GenerationStart,
            FLAG_COMMIT => RecordKind::Commit,
            FLAG_TRIM => RecordKind::Trim,
            FLAG_MEMBERSHIP => RecordKind::Membership,
            FLAG_COUNTER_DELTA => RecordKind::CounterDelta,
            FLAG_COUNTER_CHECKPOINT => RecordKind::CounterCheckpoint,
            FLAG_GROUP => RecordKind::Group,
            _ => {
                return Err(Corruption::new(CorruptionKind::RecordFlags {
                    found: len_and_flags,
                }));
            }
        };
        // Bit 26 alone is the 2^26 body length, not headers.
        let has_headers =
            len_and_flags & FLAG_HEADERS != 0 && len_and_flags & (FLAG_HEADERS - 1) != 0;
        let payload_len = len_and_flags & !FLAG_MASK & !if has_headers { FLAG_HEADERS } else { 0 };
        if payload_len > MAX_PAYLOAD_BYTES {
            return Err(Corruption::new(CorruptionKind::RecordTooLarge {
                payload_len,
                limit: MAX_PAYLOAD_BYTES,
            }));
        }
        Ok(Self {
            payload_len,
            offset: read_u64(buf, 4),
            timestamp_micros: read_u64(buf, 12),
            header_crc,
            checksum: read_u32(buf, crc_at + 4),
            kind,
            has_publisher: len_and_flags & FLAG_PUBLISHER != 0,
            has_headers,
            generation: read_u64(buf, 20),
        })
    }
}

/// Serialize one record into `out`, returning the bytes appended.
///
/// Callers batch many of these into a single buffer so that one `write_all`
/// covers a whole append. A `publisher` is at most [`MAX_PUBLISHER_BYTES`],
/// and the body fits by [`body_fits`]. `headers` is the record's key and
/// headers, already encoded; storage does not look inside it.
pub fn encode_record(
    out: &mut Vec<u8>,
    offset: Offset,
    timestamp_micros: u64,
    payload: &[u8],
    headers: Option<&[u8]>,
    publisher: Option<&[u8]>,
    mark: &RecordMark,
) -> u64 {
    encode_record_at(
        out,
        crate::log::UNKNOWN_WRITER,
        offset,
        timestamp_micros,
        payload,
        headers,
        publisher,
        mark,
    )
}

/// [`encode_record`], stamped with the `generation` that wrote the record.
#[allow(clippy::too_many_arguments)]
pub fn encode_record_at(
    out: &mut Vec<u8>,
    generation: u64,
    offset: Offset,
    timestamp_micros: u64,
    payload: &[u8],
    headers: Option<&[u8]>,
    publisher: Option<&[u8]>,
    mark: &RecordMark,
) -> u64 {
    let body_len = body_len(payload.len(), headers, publisher);
    debug_assert!(body_fits(body_len, headers.is_some()));
    debug_assert!(publisher.is_none_or(|publisher| publisher.len() <= MAX_PUBLISHER_BYTES));
    let start = out.len();
    let kind = match mark {
        RecordMark::None => 0,
        RecordMark::Opens(_) => FLAG_OPENS_BATCH,
        RecordMark::Continues => FLAG_CONTINUES_BATCH,
        RecordMark::GenerationStart => FLAG_GENERATION_START,
        RecordMark::Commit => FLAG_COMMIT,
        RecordMark::Trim { .. } => FLAG_TRIM,
        RecordMark::Membership => FLAG_MEMBERSHIP,
        RecordMark::CounterDelta => FLAG_COUNTER_DELTA,
        RecordMark::CounterCheckpoint => FLAG_COUNTER_CHECKPOINT,
        RecordMark::Group => FLAG_GROUP,
        // Only a frame log stores the marker; a record log's append refuses
        // it before anything is encoded.
        RecordMark::OffsetRule => unreachable!("a record log holds no offset-rule marker"),
        RecordMark::Batch(_) => unreachable!("a record log holds no batch entry"),
    };
    let flag = |set: bool, bit: u32| if set { bit } else { 0 };
    let flags =
        kind | flag(publisher.is_some(), FLAG_PUBLISHER) | flag(headers.is_some(), FLAG_HEADERS);
    out.extend_from_slice(&(body_len as u32 | flags).to_be_bytes());
    out.extend_from_slice(&offset.to_be_bytes());
    out.extend_from_slice(&timestamp_micros.to_be_bytes());
    out.extend_from_slice(&generation.to_be_bytes());
    let crc_at = out.len() - start;
    // Header checksum first, so a reader can trust `payload_len` without having
    // read the payload it describes.
    let header_crc = crc32(&[&out[start..start + crc_at]]);
    out.extend_from_slice(&header_crc.to_be_bytes());
    let mut tag = [0u8; PRODUCER_TAG_LEN as usize];
    let tag: &[u8] = match mark {
        RecordMark::Opens(batch) => {
            tag[0..8].copy_from_slice(&batch.producer_id.to_be_bytes());
            tag[8..16].copy_from_slice(&batch.sequence.to_be_bytes());
            tag[16..20].copy_from_slice(&batch.len.to_be_bytes());
            &tag
        }
        RecordMark::Trim { floor } => {
            tag[0..8].copy_from_slice(&floor.to_be_bytes());
            &tag[..TRIM_TAG_LEN as usize]
        }
        RecordMark::None
        | RecordMark::Continues
        | RecordMark::GenerationStart
        | RecordMark::Commit
        | RecordMark::Membership
        | RecordMark::CounterDelta
        | RecordMark::CounterCheckpoint
        | RecordMark::Group
        | RecordMark::OffsetRule
        | RecordMark::Batch(_) => &[],
    };
    let (publisher, publisher_len): (&[u8], &[u8]) = match publisher {
        Some(publisher) => (publisher, &[publisher.len() as u8][..]),
        None => (&[], &[]),
    };
    // Two more checksum parts cost every record, so only a record with
    // headers pays for them.
    let checksum = match headers {
        None => crc32(&[
            &out[start..start + crc_at + 4],
            tag,
            payload,
            publisher,
            publisher_len,
        ]),
        Some(headers) => crc32(&[
            &out[start..start + crc_at + 4],
            tag,
            &(headers.len() as u32).to_be_bytes(),
            headers,
            payload,
            publisher,
            publisher_len,
        ]),
    };
    out.extend_from_slice(&checksum.to_be_bytes());
    out.extend_from_slice(tag);
    if let Some(headers) = headers {
        out.extend_from_slice(&(headers.len() as u32).to_be_bytes());
        out.extend_from_slice(headers);
    }
    out.extend_from_slice(payload);
    out.extend_from_slice(publisher);
    out.extend_from_slice(publisher_len);
    (out.len() - start) as u64
}

/// A decoded record together with the bytes it consumed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedRecord {
    pub header: RecordHeader,
    pub payload: Bytes,
    /// The principal that published the record, when it was stored with one.
    pub publisher: Option<Bytes>,
    /// The record's encoded key and headers, when it was stored with them.
    pub headers: Option<Bytes>,
    pub mark: RecordMark,
}

/// Decode the record at the front of `buf`, verifying its checksum.
///
/// Returns the record and the number of bytes consumed. A `Truncated` error
/// means "ask for more bytes"; every other error means the bytes present are
/// not a valid record.
pub fn decode_record(buf: &[u8]) -> DecodeResult<(DecodedRecord, u64)> {
    decode_record_after(RecordHeader::decode(buf)?, buf)
}

/// [`decode_record`] for a caller that already decoded the record's header
/// from the front of `buf`, so the read path checks it once, not twice.
pub(crate) fn decode_record_after(
    header: RecordHeader,
    buf: &[u8],
) -> DecodeResult<(DecodedRecord, u64)> {
    let (tag, body) = checked_record(&header, buf)?;
    let record = record_from_parts_bytes(header, tag, Bytes::copy_from_slice(body))?;
    Ok((record, header.encoded_len()))
}

/// [`decode_record_after`] backed by a [`Bytes`] buffer so the decoded
/// payload, headers, and publisher are zero-copy slices of `buf`.
pub(crate) fn decode_record_after_bytes(
    header: RecordHeader,
    buf: Bytes,
) -> DecodeResult<(DecodedRecord, u64)> {
    let total = header.encoded_len();
    let payload_start = header.payload_start();
    let (tag, _) = checked_record(&header, &buf)?;
    let mark = record_mark(header.kind, tag);
    let body = buf.slice(payload_start..total as usize);
    let record = record_from_body_bytes(header, mark, body)?;
    Ok((record, total))
}

/// [`decode_record_after`] for a record of a sealed segment, at byte
/// `position` of it: the checksum is checked over the ciphertext first, as
/// for any record, and then the body is opened under `key`.
pub fn decode_sealed_record_after(
    header: RecordHeader,
    buf: &[u8],
    position: u64,
    key: &SegmentKey,
) -> DecodeResult<(DecodedRecord, u64)> {
    let (tag, sealed) = checked_record(&header, buf)?;
    let aad = record_aad(buf, tag);
    let mut body = sealed.to_vec();
    let len = key.open(position, &aad[..], &mut body)?.len();
    body.truncate(len);
    let record = record_from_parts_bytes(header, tag, Bytes::from(body))?;
    Ok((record, header.encoded_len()))
}

/// [`decode_record`] for a record of a sealed segment at byte `position`.
pub fn decode_sealed_record(
    buf: &[u8],
    position: u64,
    key: &SegmentKey,
) -> DecodeResult<(DecodedRecord, u64)> {
    decode_sealed_record_after(RecordHeader::decode(buf)?, buf, position, key)
}

/// The sealed record at the front of `buf`, at byte `position` of its
/// segment, sealed again under `new` in place of `old`: the same header and
/// tag, its body sealed under the new key and its checksum taken again. The
/// length does not change, so every later record keeps its position.
pub(crate) fn reseal_record(
    buf: &[u8],
    position: u64,
    old: &SegmentKey,
    new: &SegmentKey,
) -> DecodeResult<Vec<u8>> {
    let header = RecordHeader::decode(buf)?;
    let (tag, sealed) = checked_record(&header, buf)?;
    let aad = record_aad(buf, tag);
    let mut body = sealed.to_vec();
    let plain = old.open(position, &aad, &mut body)?.len();
    body.truncate(plain);
    let sealed_tag = new.seal_in_place(position, &aad, &mut body);
    let header_len = RECORD_HEADER_LEN as usize;
    let mut out = Vec::with_capacity(header.encoded_len() as usize);
    out.extend_from_slice(&buf[..header.payload_start()]);
    out.extend_from_slice(&body);
    out.extend_from_slice(&sealed_tag);
    let checksum = crc32(&[&out[..header_len - 4], &out[header_len..]]);
    out[header_len - 4..header_len].copy_from_slice(&checksum.to_be_bytes());
    debug_assert_eq!(out.len() as u64, header.encoded_len());
    Ok(out)
}

/// A sealed record's associated data: its header up to `header_crc`, then
/// its tag. The tag stays in the clear, since scans read the producer marks
/// and trim floors in it, so it is authenticated with the body instead.
fn record_aad(buf: &[u8], tag: &[u8]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(RECORD_HEADER_LEN as usize - 8 + tag.len());
    aad.extend_from_slice(&buf[..RECORD_HEADER_LEN as usize - 8]);
    aad.extend_from_slice(tag);
    aad
}

/// The tag and body of the record at the front of `buf`, once its checksum
/// holds over the bytes on disk. What a scan checks of a sealed record
/// without its key.
pub(crate) fn checked_record<'a>(
    header: &RecordHeader,
    buf: &'a [u8],
) -> DecodeResult<(&'a [u8], &'a [u8])> {
    let total = header.encoded_len();
    if (buf.len() as u64) < total {
        return Err(truncated(total, buf.len() as u64));
    }
    let payload_start = header.payload_start();
    let header_len = RECORD_HEADER_LEN as usize;
    let tag = &buf[header_len..payload_start];
    let body = &buf[payload_start..total as usize];
    let found = crc32(&[&buf[0..header_len - 4], tag, body]);
    if found != header.checksum {
        return Err(Corruption::new(CorruptionKind::RecordChecksum {
            expected: header.checksum,
            found,
        }));
    }
    Ok((tag, body))
}

/// Seal the record encoded at `out[start..]`, which sits at byte `position`
/// of a sealed segment under `key`, in place: its body becomes its
/// AES-256-GCM ciphertext and tag, its length grows by the tag, and both
/// checksums are taken again over the result. Returns the bytes the record
/// now takes.
///
/// The record header up to `header_crc` and the producer or trim tag stay
/// in the clear and are the associated data, so none of them can change
/// without the body failing to open.
pub fn seal_record(
    out: &mut Vec<u8>,
    start: usize,
    position: u64,
    key: &SegmentKey,
) -> Result<u64, &'static str> {
    let header =
        RecordHeader::decode(&out[start..]).map_err(|_| "not a record this build writes")?;
    if (out.len() - start) as u64 != header.encoded_len() {
        return Err("the record does not end where its length says");
    }
    let sealed_len = u64::from(header.payload_len) + SEAL_TAG_LEN;
    if !body_fits(sealed_len as usize, header.has_headers) {
        return Err("record exceeds the maximum supported size once sealed");
    }
    let word = read_u32(&out[start..], 0);
    let flags = word & FLAG_MASK | if header.has_headers { FLAG_HEADERS } else { 0 };
    out[start..start + 4].copy_from_slice(&(sealed_len as u32 | flags).to_be_bytes());
    let crc_at = start + RECORD_HEADER_LEN as usize - 8;
    let header_crc = crc32(&[&out[start..crc_at]]);
    out[crc_at..crc_at + 4].copy_from_slice(&header_crc.to_be_bytes());

    let body_at = start + header.payload_start();
    let aad = record_aad(
        &out[start..],
        &out[start + RECORD_HEADER_LEN as usize..body_at],
    );
    let tag = key.seal_in_place(position, &aad, &mut out[body_at..]);
    out.extend_from_slice(&tag);
    let checksum = crc32(&[
        &out[start..crc_at + 4],
        &out[start + RECORD_HEADER_LEN as usize..],
    ]);
    out[crc_at + 4..crc_at + 8].copy_from_slice(&checksum.to_be_bytes());
    Ok((out.len() - start) as u64)
}

fn record_mark(kind: RecordKind, tag: &[u8]) -> RecordMark {
    match kind {
        RecordKind::Plain => RecordMark::None,
        RecordKind::Opens => RecordMark::Opens(ProducerBatch {
            producer_id: read_u64(tag, 0),
            sequence: read_u64(tag, 8),
            len: read_u32(tag, 16),
        }),
        RecordKind::Continues => RecordMark::Continues,
        RecordKind::GenerationStart => RecordMark::GenerationStart,
        RecordKind::Commit => RecordMark::Commit,
        RecordKind::Trim => RecordMark::Trim {
            floor: read_u64(tag, 0),
        },
        RecordKind::Membership => RecordMark::Membership,
        RecordKind::CounterDelta => RecordMark::CounterDelta,
        RecordKind::CounterCheckpoint => RecordMark::CounterCheckpoint,
        RecordKind::Group => RecordMark::Group,
    }
}

/// The record a verified header, tag and plaintext body make.
fn record_from_parts_bytes(
    header: RecordHeader,
    tag: &[u8],
    body: Bytes,
) -> DecodeResult<DecodedRecord> {
    let mark = record_mark(header.kind, tag);
    record_from_body_bytes(header, mark, body)
}

fn record_from_body_bytes(
    header: RecordHeader,
    mark: RecordMark,
    body: Bytes,
) -> DecodeResult<DecodedRecord> {
    let (payload, publisher) = if header.has_publisher {
        // The checksum held, so a length that does not fit is not a torn
        // write: the record was written wrong.
        let misfit = || {
            Corruption::new(CorruptionKind::RecordPublisher {
                body_len: header.payload_len,
            })
        };
        let &len = body.last().ok_or_else(misfit)?;
        let rest_len = body.len() - 1;
        let split = rest_len.checked_sub(usize::from(len)).ok_or_else(misfit)?;
        let publisher = body.slice(split..rest_len);
        let payload = body.slice(..split);
        (payload, Some(publisher))
    } else {
        (body, None)
    };
    let (payload, headers) = if header.has_headers {
        let misfit = || {
            Corruption::new(CorruptionKind::RecordHeaders {
                body_len: header.payload_len,
            })
        };
        let (len, rest) = payload
            .split_first_chunk::<HEADERS_LEN_BYTES>()
            .ok_or_else(misfit)?;
        let len = u32::from_be_bytes(*len) as usize;
        if len > rest.len() {
            return Err(misfit());
        }
        let headers = payload.slice(HEADERS_LEN_BYTES..HEADERS_LEN_BYTES + len);
        let payload = payload.slice(HEADERS_LEN_BYTES + len..);
        (payload, Some(headers))
    } else {
        (payload, None)
    };
    Ok(DecodedRecord {
        header,
        payload,
        publisher,
        headers,
        mark,
    })
}

/// Header of a sparse index file.
///
/// ```text
///  0   4  magic         u32  "FLSI"
///  4   2  version       u16
///  6   2  flags         u16
///  8   8  base_offset   u64  must match the segment it describes
/// 16   8  reserved      u64
/// ```
///
/// Index files carry no checksums. They are a pure accelerator: every entry is
/// verified against the segment on use, and a missing or stale index is rebuilt
/// from the segment rather than trusted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexHeader {
    pub base_offset: Offset,
}

impl IndexHeader {
    pub fn encode(&self) -> [u8; INDEX_HEADER_LEN as usize] {
        let mut buf = [0u8; INDEX_HEADER_LEN as usize];
        buf[0..4].copy_from_slice(&INDEX_MAGIC.to_be_bytes());
        buf[4..6].copy_from_slice(&INDEX_VERSION.to_be_bytes());
        buf[8..16].copy_from_slice(&self.base_offset.to_be_bytes());
        buf
    }

    pub fn decode(buf: &[u8]) -> DecodeResult<Self> {
        if (buf.len() as u64) < INDEX_HEADER_LEN {
            return Err(truncated(INDEX_HEADER_LEN, buf.len() as u64));
        }
        let magic = read_u32(buf, 0);
        if magic != INDEX_MAGIC {
            return Err(Corruption::new(CorruptionKind::IndexMagic { found: magic }));
        }
        // An index is derived, so a caller that gets this rebuilds it.
        let version = read_u16(buf, 4);
        if version != INDEX_VERSION {
            return Err(Corruption::new(CorruptionKind::IndexVersion {
                found: version,
            }));
        }
        Ok(Self {
            base_offset: read_u64(buf, 8),
        })
    }
}

/// One sparse index entry: `offset` starts a record at byte `position`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexEntry {
    pub offset: Offset,
    pub position: u64,
}

impl IndexEntry {
    pub fn encode(&self) -> [u8; INDEX_ENTRY_LEN as usize] {
        let mut buf = [0u8; INDEX_ENTRY_LEN as usize];
        buf[0..8].copy_from_slice(&self.offset.to_be_bytes());
        buf[8..16].copy_from_slice(&self.position.to_be_bytes());
        buf
    }

    pub fn decode(buf: &[u8]) -> DecodeResult<Self> {
        if (buf.len() as u64) < INDEX_ENTRY_LEN {
            return Err(truncated(INDEX_ENTRY_LEN, buf.len() as u64));
        }
        Ok(Self {
            offset: read_u64(buf, 0),
            position: read_u64(buf, 8),
        })
    }
}

/// Verify that `found` continues the sequence at `expected`.
pub fn check_offset_continuity(expected: Offset, found: Offset) -> DecodeResult<()> {
    if expected == found {
        Ok(())
    } else {
        Err(Corruption::new(CorruptionKind::OffsetOutOfOrder {
            expected,
            found,
        }))
    }
}

pub(crate) fn crc32(parts: &[&[u8]]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize()
}

fn truncated(needed: u64, available: u64) -> Corruption {
    Corruption::new(CorruptionKind::Truncated { needed, available })
}

fn read_u16(buf: &[u8], at: usize) -> u16 {
    u16::from_be_bytes([buf[at], buf[at + 1]])
}

fn read_u32(buf: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([buf[at], buf[at + 1], buf[at + 2], buf[at + 3]])
}

fn read_u64(buf: &[u8], at: usize) -> u64 {
    u64::from_be_bytes([
        buf[at],
        buf[at + 1],
        buf[at + 2],
        buf[at + 3],
        buf[at + 4],
        buf[at + 5],
        buf[at + 6],
        buf[at + 7],
    ])
}

#[cfg(test)]
mod tests;
