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

use crate::log::{BatchPiece, CondPiece, Offset, ProducerBatch, RecordMark};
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
/// older layout to read. The history is in `docs/storage-format.md`.
pub const FORMAT_VERSION: u16 = 9;

/// The longest publisher a record carries. Its length is stored in one byte.
pub const MAX_PUBLISHER_BYTES: usize = u8::MAX as usize;

/// The version every index file is written at, and the only one read.
pub const INDEX_VERSION: u16 = 3;

/// Bytes occupied by a segment file header.
pub const SEGMENT_HEADER_LEN: u64 = 32;
/// The one segment header flag: see [`SegmentHeader::follows_gap`].
pub const FOLLOWS_GAP: u16 = 1;
/// Bytes occupied by a record header, excluding its tag and body.
pub const RECORD_HEADER_LEN: u64 = 36;
/// Bytes a record opening a producer batch carries after its header.
pub const PRODUCER_TAG_LEN: u64 = 20;
/// Bytes a batch piece carries after its header: the producer tag and the
/// record's position.
pub const PIECE_TAG_LEN: u64 = 24;
/// Bytes a conditional batch's record carries after its header: the batch's
/// length and the record's position.
pub const COND_PIECE_TAG_LEN: u64 = 8;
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
/// 28   4  gap_from           u32  see `follows_gap`; zero without the flag
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHeader {
    pub base_offset: Offset,
    pub created_at_micros: u64,
    /// `0`, or [`FOLLOWS_GAP`].
    pub flags: u16,
    /// With [`FOLLOWS_GAP`], the low 32 bits of the offset the gap starts
    /// at. See [`Self::follows_gap`].
    pub gap_from: u32,
}

impl SegmentHeader {
    pub fn new(base_offset: Offset, created_at_micros: u64) -> Self {
        Self {
            base_offset,
            created_at_micros,
            flags: 0,
            gap_from: 0,
        }
    }

    /// A header for a segment at `base_offset` that starts past the end of
    /// the one before it, across a re-form's gap from `gap_from`.
    pub fn past_gap(mut self, gap_from: Offset) -> Self {
        self.flags |= FOLLOWS_GAP;
        self.gap_from = gap_from as u32;
        self
    }

    /// The low 32 bits of where the gap before this segment starts, when it
    /// follows one. Recovery accepts the hole only when the segment before
    /// ends there.
    pub fn follows_gap(&self) -> Option<u32> {
        (self.flags & FOLLOWS_GAP != 0).then_some(self.gap_from)
    }

    /// Whether this segment may start at `base_offset` when the segment
    /// before it ends at `expected`.
    pub(crate) fn may_follow(&self, expected: Offset) -> bool {
        self.base_offset == expected
            || (self.base_offset > expected && self.follows_gap() == Some(expected as u32))
    }

    pub fn encode(&self) -> [u8; SEGMENT_HEADER_LEN as usize] {
        self.encode_at(FORMAT_VERSION)
    }

    /// [`Self::encode`] under another version number, so a test can write a
    /// segment this build must refuse.
    pub(crate) fn encode_at(&self, version: u16) -> [u8; SEGMENT_HEADER_LEN as usize] {
        let mut buf = [0u8; SEGMENT_HEADER_LEN as usize];
        buf[0..4].copy_from_slice(&SEGMENT_MAGIC.to_be_bytes());
        buf[4..6].copy_from_slice(&version.to_be_bytes());
        buf[6..8].copy_from_slice(&self.flags.to_be_bytes());
        buf[8..16].copy_from_slice(&self.base_offset.to_be_bytes());
        buf[16..24].copy_from_slice(&self.created_at_micros.to_be_bytes());
        let checksum = crc32(&[&buf[0..24]]);
        buf[24..28].copy_from_slice(&checksum.to_be_bytes());
        buf[28..32].copy_from_slice(&self.gap_from.to_be_bytes());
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
        let version = read_u16(buf, 4);
        if version != FORMAT_VERSION {
            return Err(Corruption::new(CorruptionKind::SegmentVersion {
                found: version,
            }));
        }
        let flags = read_u16(buf, 6);
        if flags & !FOLLOWS_GAP != 0 {
            return Err(Corruption::new(CorruptionKind::SegmentFlags {
                found: flags,
            }));
        }
        let expected = read_u32(buf, 24);
        let found = crc32(&[&buf[0..24]]);
        if expected != found {
            return Err(Corruption::new(CorruptionKind::SegmentHeaderChecksum {
                expected,
                found,
            }));
        }
        Ok(Self {
            base_offset: read_u64(buf, 8),
            created_at_micros: read_u64(buf, 16),
            flags,
            gap_from: if flags & FOLLOWS_GAP != 0 {
                read_u32(buf, 28)
            } else {
                0
            },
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
    /// Bits 31 and 30: a later record of a producer batch, and the
    /// 24-byte piece tag follows.
    Piece,
    /// Bits 31 and 28: a record of a conditional batch, and the
    /// 8-byte conditional tag follows.
    CondPiece,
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
            Self::Piece => PIECE_TAG_LEN,
            Self::CondPiece => COND_PIECE_TAG_LEN,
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
const FLAG_PIECE: u32 = FLAG_OPENS_BATCH | FLAG_CONTINUES_BATCH;
const FLAG_COND_PIECE: u32 = FLAG_OPENS_BATCH | FLAG_COMMIT;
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
        RecordMark::Piece(_) => PIECE_TAG_LEN,
        RecordMark::CondPiece(_) => COND_PIECE_TAG_LEN,
        RecordMark::Trim { .. } => TRIM_TAG_LEN,
        RecordMark::None
        | RecordMark::Continues
        | RecordMark::GenerationStart
        | RecordMark::Commit
        | RecordMark::Membership
        | RecordMark::CounterDelta
        | RecordMark::CounterCheckpoint
        | RecordMark::Group => 0,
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
            FLAG_PIECE => RecordKind::Piece,
            FLAG_COND_PIECE => RecordKind::CondPiece,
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
        RecordMark::Piece(_) => FLAG_PIECE,
        RecordMark::CondPiece(_) => FLAG_COND_PIECE,
        RecordMark::GenerationStart => FLAG_GENERATION_START,
        RecordMark::Commit => FLAG_COMMIT,
        RecordMark::Trim { .. } => FLAG_TRIM,
        RecordMark::Membership => FLAG_MEMBERSHIP,
        RecordMark::CounterDelta => FLAG_COUNTER_DELTA,
        RecordMark::CounterCheckpoint => FLAG_COUNTER_CHECKPOINT,
        RecordMark::Group => FLAG_GROUP,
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
    let mut tag = [0u8; PIECE_TAG_LEN as usize];
    let tag: &[u8] = match mark {
        RecordMark::Opens(batch) => {
            tag[0..8].copy_from_slice(&batch.producer_id.to_be_bytes());
            tag[8..16].copy_from_slice(&batch.sequence.to_be_bytes());
            tag[16..20].copy_from_slice(&batch.len.to_be_bytes());
            &tag[..PRODUCER_TAG_LEN as usize]
        }
        RecordMark::Piece(piece) => {
            tag[0..8].copy_from_slice(&piece.producer_id.to_be_bytes());
            tag[8..16].copy_from_slice(&piece.sequence.to_be_bytes());
            tag[16..20].copy_from_slice(&piece.len.to_be_bytes());
            tag[20..24].copy_from_slice(&piece.position.to_be_bytes());
            &tag
        }
        RecordMark::CondPiece(piece) => {
            tag[0..4].copy_from_slice(&piece.len.to_be_bytes());
            tag[4..8].copy_from_slice(&piece.position.to_be_bytes());
            &tag[..COND_PIECE_TAG_LEN as usize]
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
        | RecordMark::Group => &[],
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
    let (payload, publisher) = if header.has_publisher {
        // The checksum held, so a length that does not fit is not a torn
        // write: the record was written wrong.
        let misfit = || {
            Corruption::new(CorruptionKind::RecordPublisher {
                body_len: header.payload_len,
            })
        };
        let (&len, rest) = body.split_last().ok_or_else(misfit)?;
        let split = rest
            .len()
            .checked_sub(usize::from(len))
            .ok_or_else(misfit)?;
        let (payload, publisher) = rest.split_at(split);
        (payload, Some(Bytes::copy_from_slice(publisher)))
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
        let (headers, payload) = rest.split_at(len);
        (payload, Some(Bytes::copy_from_slice(headers)))
    } else {
        (payload, None)
    };
    let mark = match header.kind {
        RecordKind::Plain => RecordMark::None,
        RecordKind::Opens => RecordMark::Opens(ProducerBatch {
            producer_id: read_u64(tag, 0),
            sequence: read_u64(tag, 8),
            len: read_u32(tag, 16),
        }),
        RecordKind::Continues => RecordMark::Continues,
        RecordKind::Piece => RecordMark::Piece(BatchPiece {
            producer_id: read_u64(tag, 0),
            sequence: read_u64(tag, 8),
            len: read_u32(tag, 16),
            position: read_u32(tag, 20),
        }),
        RecordKind::CondPiece => RecordMark::CondPiece(CondPiece {
            len: read_u32(tag, 0),
            position: read_u32(tag, 4),
        }),
        RecordKind::GenerationStart => RecordMark::GenerationStart,
        RecordKind::Commit => RecordMark::Commit,
        RecordKind::Trim => RecordMark::Trim {
            floor: read_u64(tag, 0),
        },
        RecordKind::Membership => RecordMark::Membership,
        RecordKind::CounterDelta => RecordMark::CounterDelta,
        RecordKind::CounterCheckpoint => RecordMark::CounterCheckpoint,
        RecordKind::Group => RecordMark::Group,
    };
    Ok((
        DecodedRecord {
            header,
            payload: Bytes::copy_from_slice(payload),
            publisher,
            headers,
            mark,
        },
        total,
    ))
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
