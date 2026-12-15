//! The batch frame: a segment whose unit is a whole Raft entry.
//!
//! A frame holds one entry: its Raft index, its leader's generation, the
//! offset of its first record and how many records it holds. Index and
//! offset are separate numbers. A frame is written, scanned, repaired and
//! read as one unit, so no reader and no recovery ever sees part of one.
//!
//! The layout is in `docs/storage-format.md`, "Batch frames", and the reasons
//! for it in `docs/raft-batch-entries-design.md`.

use bytes::Bytes;

use crate::log::{Index, Offset};
use crate::segment::format::{
    DecodeResult, FORMAT_VERSION, MAX_PAYLOAD_BYTES, MAX_PUBLISHER_BYTES, SEGMENT_MAGIC, crc32,
};
use crate::{Corruption, CorruptionKind};

/// The offset rule for frames: see [`crate::log::position::offset_after`].
pub use crate::log::position::offset_after;

/// Whether a frame of `kind` is switched, `rule` when the frame below it is.
/// The first marker is switched itself, so it takes no offset.
pub(crate) fn stamp(rule: bool, kind: FrameKind) -> bool {
    rule || kind == FrameKind::OffsetRule
}

/// The bit in a frame's `stream` word that says the frame is its log's
/// offset-rule marker or comes after it. Every other bit of the word stays 0.
pub const FRAME_SWITCHED: u32 = 1;

/// The segment header flag that says the segment's first frame comes after
/// the offset-rule marker. Older builds refuse it as an unknown flag.
pub const SEGMENT_SWITCHED_FLAG: u16 = 1 << 2;

pub mod index;
pub mod reader;
pub mod scan;
pub mod writer;

/// The segment header flag that says the segment holds batch frames. A build
/// that reads only records refuses it as an unknown flag.
pub const FRAMES_FLAG: u16 = 1 << 1;
/// Bytes in a frame segment's header.
pub const FRAME_SEGMENT_HEADER_LEN: u64 = 36;
/// Bytes in a frame header without its kind tag.
pub const FRAME_HEADER_LEN: u64 = 44;
/// Bytes in a record header inside a frame. The restore time line's burst
/// bound counts offsets per entry with this as the smallest record.
pub const FRAME_RECORD_HEADER_LEN: u64 = 20;
/// The most bytes after a frame's length word. Checked before anything is
/// allocated for a length read from disk.
pub const MAX_FRAME_BYTES: u32 = MAX_PAYLOAD_BYTES;

const KIND_SHIFT: u32 = 28;
const PIECE_TAG_LEN: u64 = 28;
const FLAG_PRODUCER: u32 = 1 << 27;
/// The bits of a frame's first word that hold its length.
pub(crate) const FRAME_LEN_MASK: u32 = FLAG_PRODUCER - 1;
const RECORD_PUBLISHER: u32 = 1 << 31;
const RECORD_HEADERS: u32 = 1 << 30;
const RECORD_LEN_MASK: u32 = RECORD_HEADERS - 1;

/// The fixed prefix of a segment of batch frames.
///
/// ```text
///  0   4  magic              u32  "FLSG"
///  4   2  version            u16  9
///  6   2  flags              u16  FRAMES_FLAG, plus SEGMENT_SWITCHED_FLAG
///                                 when the first frame follows the marker
///  8   8  base_offset        u64  no frame here holds an offset below it
/// 16   8  created_at_micros  u64
/// 24   8  first_index        u64  the Raft index of the segment's first frame
/// 32   4  header_crc         u32  crc32 over bytes 0..32
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSegmentHeader {
    pub base_offset: Offset,
    pub first_index: Index,
    pub created_at_micros: u64,
    /// The frame at `first_index` comes after the offset-rule marker. An
    /// empty segment keeps the rule here, since no frame says it.
    pub switched: bool,
}

impl FrameSegmentHeader {
    pub fn encode(&self) -> [u8; FRAME_SEGMENT_HEADER_LEN as usize] {
        let mut buf = [0u8; FRAME_SEGMENT_HEADER_LEN as usize];
        buf[0..4].copy_from_slice(&SEGMENT_MAGIC.to_be_bytes());
        buf[4..6].copy_from_slice(&FORMAT_VERSION.to_be_bytes());
        let flags = if self.switched {
            FRAMES_FLAG | SEGMENT_SWITCHED_FLAG
        } else {
            FRAMES_FLAG
        };
        buf[6..8].copy_from_slice(&flags.to_be_bytes());
        buf[8..16].copy_from_slice(&self.base_offset.to_be_bytes());
        buf[16..24].copy_from_slice(&self.created_at_micros.to_be_bytes());
        buf[24..32].copy_from_slice(&self.first_index.get().to_be_bytes());
        let crc = crc32(&[&buf[0..32]]);
        buf[32..36].copy_from_slice(&crc.to_be_bytes());
        buf
    }

    /// Only a v9 header with exactly [`FRAMES_FLAG`], and perhaps
    /// [`SEGMENT_SWITCHED_FLAG`], is a frame segment.
    pub fn decode(buf: &[u8]) -> DecodeResult<Self> {
        if (buf.len() as u64) < FRAME_SEGMENT_HEADER_LEN {
            return Err(truncated(FRAME_SEGMENT_HEADER_LEN, buf.len() as u64));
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
        if flags & !SEGMENT_SWITCHED_FLAG != FRAMES_FLAG {
            return Err(Corruption::new(CorruptionKind::SegmentFlags {
                found: flags,
            }));
        }
        let expected = read_u32(buf, 32);
        let found = crc32(&[&buf[0..32]]);
        if expected != found {
            return Err(Corruption::new(CorruptionKind::SegmentHeaderChecksum {
                expected,
                found,
            }));
        }
        Ok(Self {
            base_offset: read_u64(buf, 8),
            created_at_micros: read_u64(buf, 16),
            first_index: Index::new(read_u64(buf, 24)),
            switched: flags & SEGMENT_SWITCHED_FLAG != 0,
        })
    }
}

/// An idempotent producer's batch: who sent it and its first sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerTag {
    pub producer_id: u64,
    pub first_sequence: u64,
}

/// What an entry is. Data, commit and cache frames hold records; the rest
/// hold none and take no offset of their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    /// A publish, with its producer when it is idempotent.
    Data { producer: Option<ProducerTag> },
    /// An atomic commit record.
    Commit,
    /// A cache shard's writes.
    Cache,
    /// A new leader's no-op.
    Blank,
    /// A replica-set change; the body is the engine's.
    Membership,
    /// A head trim to `floor`.
    Trim { floor: Offset },
    /// A consumer group's write.
    Group,
    /// A conditional batch that did not land at `expected`.
    Refused { expected: Offset },
    /// One record of a batch stored as an entry per record. Goes once a
    /// publish is one entry; until then a reader puts the batch back
    /// together from its pieces.
    Piece(PieceTag),
    /// The offset-rule marker: frames after the first one in a log take no
    /// offset when they hold no record. See `docs/storage-format.md`,
    /// "The offset rule".
    OffsetRule,
}

/// Where a record sits in a batch stored as an entry per record: an
/// idempotent producer's batch (`producer_id`, `sequence`) or, with
/// [`PIECE_CONDITIONAL`] set, a conditional batch with no producer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PieceTag {
    pub producer_id: u64,
    pub sequence: u64,
    /// The record's place in the batch, from zero.
    pub position: u32,
    /// Records in the whole batch.
    pub len: u32,
    /// [`PIECE_CONDITIONAL`] or nothing. Any other bit is refused: a bit
    /// this build does not know may change what the frame means.
    pub flags: u32,
}

/// The piece flag for a conditional batch's record.
pub const PIECE_CONDITIONAL: u32 = 1;

impl PieceTag {
    pub fn conditional(&self) -> bool {
        self.flags & PIECE_CONDITIONAL != 0
    }

    /// Whether this tag is the one encoding of a place in a batch: known
    /// flags only, a position inside the batch, a producer's batch of more
    /// than one record (one record is a data frame), and no producer or
    /// sequence on a conditional batch's piece.
    pub(crate) fn well_formed(&self) -> bool {
        let known = self.flags & !PIECE_CONDITIONAL == 0;
        let placed = self.position < self.len;
        let shaped = if self.conditional() {
            self.producer_id == 0 && self.sequence == 0
        } else {
            self.len > 1
        };
        known && placed && shaped
    }
}

impl FrameKind {
    fn code(self) -> u32 {
        match self {
            Self::Data { .. } => 1,
            Self::Commit => 2,
            Self::Cache => 3,
            Self::Blank => 4,
            Self::Membership => 5,
            Self::Trim { .. } => 6,
            Self::Group => 7,
            Self::Refused { .. } => 8,
            Self::Piece(_) => 9,
            Self::OffsetRule => 10,
        }
    }

    /// Bytes of kind tag a frame of `code` carries, or `None` for a code
    /// this build does not know.
    fn tag_len_of(code: u32, producer: bool) -> Option<u64> {
        match (code, producer) {
            (1, true) => Some(16),
            (6 | 8, false) => Some(8),
            (9, false) => Some(PIECE_TAG_LEN),
            (1..=8 | 10, false) => Some(0),
            _ => None,
        }
    }

    fn tag_len(self) -> u64 {
        match self {
            Self::Data { producer: Some(_) } => 16,
            Self::Trim { .. } | Self::Refused { .. } => 8,
            Self::Piece(_) => PIECE_TAG_LEN,
            _ => 0,
        }
    }

    fn write_tag(self, out: &mut Vec<u8>) {
        match self {
            Self::Data {
                producer: Some(producer),
            } => {
                out.extend_from_slice(&producer.producer_id.to_be_bytes());
                out.extend_from_slice(&producer.first_sequence.to_be_bytes());
            }
            Self::Trim { floor: at } | Self::Refused { expected: at } => {
                out.extend_from_slice(&at.to_be_bytes());
            }
            Self::Piece(piece) => {
                out.extend_from_slice(&piece.producer_id.to_be_bytes());
                out.extend_from_slice(&piece.sequence.to_be_bytes());
                out.extend_from_slice(&piece.position.to_be_bytes());
                out.extend_from_slice(&piece.len.to_be_bytes());
                out.extend_from_slice(&piece.flags.to_be_bytes());
            }
            _ => {}
        }
    }

    fn from_parts(code: u32, tag: &[u8]) -> Self {
        match code {
            1 if tag.is_empty() => Self::Data { producer: None },
            1 => Self::Data {
                producer: Some(ProducerTag {
                    producer_id: read_u64(tag, 0),
                    first_sequence: read_u64(tag, 8),
                }),
            },
            2 => Self::Commit,
            3 => Self::Cache,
            4 => Self::Blank,
            5 => Self::Membership,
            6 => Self::Trim {
                floor: read_u64(tag, 0),
            },
            7 => Self::Group,
            9 => Self::Piece(PieceTag {
                producer_id: read_u64(tag, 0),
                sequence: read_u64(tag, 8),
                position: read_u32(tag, 16),
                len: read_u32(tag, 20),
                flags: read_u32(tag, 24),
            }),
            10 => Self::OffsetRule,
            _ => Self::Refused {
                expected: read_u64(tag, 0),
            },
        }
    }

    /// Whether a frame of this kind holds records rather than one opaque body.
    pub fn holds_records(self) -> bool {
        matches!(
            self,
            Self::Data { .. } | Self::Commit | Self::Cache | Self::Piece(_)
        )
    }
}

/// One record inside a frame. Its offset is the frame's base offset plus its
/// position in the frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameRecord {
    pub timestamp_micros: u64,
    pub payload: Bytes,
    /// The record's encoded key and headers; storage does not look inside.
    pub headers: Option<Bytes>,
    /// The principal that published the record, at most
    /// [`MAX_PUBLISHER_BYTES`].
    pub publisher: Option<Bytes>,
}

impl FrameRecord {
    /// Bytes this record takes inside a frame.
    pub fn encoded_len(&self) -> u64 {
        self.borrowed().encoded_len()
    }

    fn borrowed(&self) -> RecordRef<'_> {
        RecordRef {
            timestamp_micros: self.timestamp_micros,
            payload: &self.payload,
            headers: self.headers.as_deref(),
            publisher: self.publisher.as_deref(),
        }
    }
}

/// A record of a frame to write, borrowed from wherever it is kept.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RecordRef<'a> {
    pub(crate) timestamp_micros: u64,
    pub(crate) payload: &'a [u8],
    pub(crate) headers: Option<&'a [u8]>,
    pub(crate) publisher: Option<&'a [u8]>,
}

impl RecordRef<'_> {
    fn body_len(&self) -> usize {
        self.headers.map_or(0, <[u8]>::len)
            + self.payload.len()
            + self.publisher.map_or(0, |p| p.len() + 1)
    }

    fn encoded_len(&self) -> u64 {
        FRAME_RECORD_HEADER_LEN + self.body_len() as u64
    }
}

/// A frame to write whose one record or body is borrowed, so an append
/// writes straight from what it was handed instead of building a [`Frame`]
/// for each entry.
#[cfg(feature = "raft")]
#[derive(Debug, Clone, Copy)]
pub(crate) struct FrameRef<'a> {
    pub(crate) kind: FrameKind,
    pub(crate) index: Index,
    pub(crate) generation: u64,
    pub(crate) base_offset: Offset,
    pub(crate) switched: bool,
    pub(crate) body: BodyRef<'a>,
}

/// The body of a [`FrameRef`].
#[cfg(feature = "raft")]
#[derive(Debug, Clone, Copy)]
pub(crate) enum BodyRef<'a> {
    Record(RecordRef<'a>),
    Opaque(&'a [u8]),
    /// `count` records already laid out as a frame holds them
    /// ([`PackedRecords`]), written as they are.
    Packed {
        count: u32,
        body: &'a [u8],
    },
}

/// Records laid out as a frame's body holds them, for an entry of several
/// records that travels as one buffer and is written with one copy.
///
/// Each record is a frame record (see [`encode_frame`]) at its place in the
/// batch, so a frame of them is the bytes [`encode_frame`] would write for
/// the same records.
#[derive(Debug, Default)]
pub struct PackedRecords {
    body: Vec<u8>,
    count: u32,
}

impl PackedRecords {
    /// Room for records whose payloads, headers and publishers come to
    /// about `bytes`, `records` of them.
    pub fn with_capacity(records: usize, bytes: usize) -> Self {
        Self {
            body: Vec::with_capacity(bytes + records * FRAME_RECORD_HEADER_LEN as usize),
            count: 0,
        }
    }

    /// Add the next record. Its sizes are checked when the frame is.
    pub fn push(
        &mut self,
        timestamp_micros: u64,
        payload: &[u8],
        headers: Option<&[u8]>,
        publisher: Option<&[u8]>,
    ) {
        let record = RecordRef {
            timestamp_micros,
            payload,
            headers,
            publisher,
        };
        encode_record(&mut self.body, self.count, record);
        self.count += 1;
    }

    /// The records pushed and their packed body.
    pub fn finish(self) -> (u32, Bytes) {
        (self.count, Bytes::from(self.body))
    }
}

/// The `count` records `body` packs ([`PackedRecords`]), as slices of it.
/// An error for a body that is not exactly that many records in place.
pub fn unpack_records(body: &Bytes, count: u32) -> DecodeResult<Vec<FrameRecord>> {
    if count == 0 {
        return Err(shape("a packed body holds no record", 0));
    }
    decode_records(body, count)
}

/// Pack `records` as [`PackedRecords`] does.
pub fn pack_records(records: &[FrameRecord]) -> Bytes {
    let bytes = records.iter().map(FrameRecord::encoded_len).sum::<u64>() as usize;
    let mut packed = PackedRecords {
        body: Vec::with_capacity(bytes),
        count: 0,
    };
    for record in records {
        packed.push(
            record.timestamp_micros,
            &record.payload,
            record.headers.as_deref(),
            record.publisher.as_deref(),
        );
    }
    packed.finish().1
}

/// The payloads of the `count` records `body` packs, in order, as slices
/// of it: no copy and no allocation. An error for a body
/// [`check_packed`] refuses.
#[cfg(feature = "raft")]
pub fn packed_payloads(
    body: &[u8],
    count: u32,
) -> Result<impl Iterator<Item = &[u8]>, &'static str> {
    check_packed(body, count)?;
    let mut at = 0usize;
    Ok((0..count).map(move |_| {
        let rest = &body[at..];
        let word = read_u32(rest, 0);
        let body_len = (word & RECORD_LEN_MASK) as usize;
        let headers_len = read_u32(rest, 4) as usize;
        let start = at + FRAME_RECORD_HEADER_LEN as usize;
        let end = start + body_len;
        let payload_end = if word & RECORD_PUBLISHER != 0 {
            end - 1 - usize::from(body[end - 1])
        } else {
            end
        };
        at = end;
        &body[start + headers_len..payload_end]
    }))
}

/// Why `body` is not `count` packed records a frame may hold, without
/// copying or allocating: it walks the record headers only. The checks are
/// [`decode_records`]' and [`check_frame`]'s per record.
#[cfg(feature = "raft")]
pub fn check_packed(body: &[u8], count: u32) -> Result<(), &'static str> {
    if count == 0 {
        return Err("a frame of records holds at least one");
    }
    let mut at = 0usize;
    for position in 0..count {
        let rest = &body[at..];
        if (rest.len() as u64) < FRAME_RECORD_HEADER_LEN {
            return Err("packed records end before their count");
        }
        let word = read_u32(rest, 0);
        let body_len = (word & RECORD_LEN_MASK) as usize;
        let headers_len = read_u32(rest, 4) as usize;
        let has_headers = word & RECORD_HEADERS != 0;
        if body_len > MAX_PAYLOAD_BYTES as usize {
            return Err("record exceeds the maximum supported size");
        }
        if read_u32(rest, 8) != position {
            return Err("a packed record is out of place");
        }
        if (!has_headers && headers_len != 0) || headers_len > body_len {
            return Err("a packed record's headers do not fit");
        }
        let end = at + FRAME_RECORD_HEADER_LEN as usize + body_len;
        if end > body.len() {
            return Err("a packed record runs past its body");
        }
        if word & RECORD_PUBLISHER != 0 {
            let len = usize::from(body[end - 1]);
            if body_len < headers_len + len + 1 {
                return Err("a packed record's publisher does not fit");
            }
            if len > MAX_PUBLISHER_BYTES {
                return Err("record publisher exceeds the maximum supported size");
            }
        }
        at = end;
    }
    if at != body.len() {
        return Err("packed records do not fill their body");
    }
    Ok(())
}

/// What writing a frame needs of it: a [`Frame`], or a frame this crate
/// borrows from the records it was handed.
pub trait WriteFrame {
    fn index(&self) -> Index;
    fn generation(&self) -> u64;
    fn base_offset(&self) -> Offset;
    /// Whether the frame is the offset-rule marker or comes after it.
    fn switched(&self) -> bool;
    fn kind(&self) -> FrameKind;
    /// Records in the frame: the offsets it holds.
    fn count(&self) -> u32;
    /// Bytes the frame takes on disk.
    fn encoded_len(&self) -> u64;
    /// See [`Frame::check`].
    fn check(&self) -> Result<(), &'static str>;
    /// Append the frame to `out`, returning the bytes written. The caller
    /// has checked it.
    fn encode(&self, out: &mut Vec<u8>) -> u64;

    /// One past the frame's last offset, or `None` past `u64::MAX`.
    fn end_offset(&self) -> Option<Offset> {
        self.base_offset().checked_add(u64::from(self.count()))
    }
}

impl WriteFrame for Frame {
    fn index(&self) -> Index {
        self.index
    }

    fn generation(&self) -> u64 {
        self.generation
    }

    fn base_offset(&self) -> Offset {
        self.base_offset
    }

    fn switched(&self) -> bool {
        self.switched
    }

    fn kind(&self) -> FrameKind {
        self.kind
    }

    fn count(&self) -> u32 {
        Frame::count(self)
    }

    fn encoded_len(&self) -> u64 {
        Frame::encoded_len(self)
    }

    fn check(&self) -> Result<(), &'static str> {
        Frame::check(self)
    }

    fn encode(&self, out: &mut Vec<u8>) -> u64 {
        encode_frame(out, self)
    }
}

#[cfg(feature = "raft")]
impl WriteFrame for FrameRef<'_> {
    fn index(&self) -> Index {
        self.index
    }

    fn generation(&self) -> u64 {
        self.generation
    }

    fn base_offset(&self) -> Offset {
        self.base_offset
    }

    fn switched(&self) -> bool {
        self.switched
    }

    fn kind(&self) -> FrameKind {
        self.kind
    }

    fn count(&self) -> u32 {
        match self.body {
            BodyRef::Record(_) => 1,
            BodyRef::Opaque(_) => 0,
            BodyRef::Packed { count, .. } => count,
        }
    }

    fn encoded_len(&self) -> u64 {
        FRAME_HEADER_LEN
            + self.kind.tag_len()
            + match self.body {
                BodyRef::Record(record) => record.encoded_len(),
                BodyRef::Opaque(body) | BodyRef::Packed { body, .. } => body.len() as u64,
            }
    }

    fn check(&self) -> Result<(), &'static str> {
        let records = match self.body {
            BodyRef::Record(record) => Some(std::iter::once(record)),
            BodyRef::Opaque(_) => None,
            BodyRef::Packed { count, body } => {
                // Only a data frame packs several records: a commit or a
                // piece holds one, and a cache frame is not written yet.
                if !matches!(self.kind, FrameKind::Data { .. }) || count < 2 {
                    return Err("only a data frame packs several records");
                }
                check_packed(body, count)?;
                if self.end_offset().is_none() {
                    return Err("frame offsets run past the largest offset");
                }
                if self.encoded_len() - 4 > u64::from(MAX_FRAME_BYTES) {
                    return Err("frame exceeds the maximum supported size");
                }
                return Ok(());
            }
        };
        check_frame(self.kind, records, self.end_offset(), self.encoded_len())
    }

    fn encode(&self, out: &mut Vec<u8>) -> u64 {
        debug_assert_eq!(self.check(), Ok(()));
        let head = (
            self.kind,
            self.index,
            self.generation,
            self.base_offset,
            self.switched,
        );
        encode_parts(
            out,
            head,
            self.count(),
            self.encoded_len(),
            |out| match self.body {
                BodyRef::Record(record) => encode_record(out, 0, record),
                BodyRef::Opaque(body) | BodyRef::Packed { body, .. } => out.extend_from_slice(body),
            },
        )
    }
}

/// What a frame carries after its header.
#[derive(Debug, Clone)]
pub enum FrameBody {
    /// The records of a data, commit or cache frame, at least one.
    Records(Vec<FrameRecord>),
    /// Several records with the bytes they are slices of, laid out as the
    /// frame holds them ([`PackedRecords`]). A decoded frame of more than
    /// one record keeps them, so an entry of them reads back as one buffer
    /// without packing it again. Equal to [`Self::Records`] of the same
    /// records.
    Packed {
        records: Vec<FrameRecord>,
        bytes: Bytes,
    },
    /// The one body of a frame that holds no record, possibly empty.
    Opaque(Bytes),
}

impl FrameBody {
    fn records(&self) -> Option<&[FrameRecord]> {
        match self {
            Self::Records(records) | Self::Packed { records, .. } => Some(records),
            Self::Opaque(_) => None,
        }
    }
}

impl PartialEq for FrameBody {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Opaque(a), Self::Opaque(b)) => a == b,
            _ => self.records().is_some() && self.records() == other.records(),
        }
    }
}

impl Eq for FrameBody {}

/// One Raft entry as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub kind: FrameKind,
    pub index: Index,
    /// The generation (term plus one) of the leader that wrote it.
    pub generation: u64,
    /// The offset of the first record, or for a frame with none, the next
    /// offset.
    pub base_offset: Offset,
    /// The frame is its log's offset-rule marker or comes after it; see
    /// [`offset_after`].
    pub switched: bool,
    pub body: FrameBody,
}

impl Frame {
    /// Records in the frame: the offsets it holds.
    pub fn count(&self) -> u32 {
        self.body
            .records()
            .map_or(0, |records| records.len() as u32)
    }

    /// One past the frame's last offset, or `None` when that is past
    /// `u64::MAX`: such a frame would wrap and give low offsets out again.
    pub fn end_offset(&self) -> Option<Offset> {
        self.base_offset.checked_add(u64::from(self.count()))
    }

    pub fn records(&self) -> &[FrameRecord] {
        self.body.records().unwrap_or(&[])
    }

    /// The records at `offset` and after. Empty when `offset` is at or past
    /// the frame's end.
    pub fn records_from(&self, offset: Offset) -> &[FrameRecord] {
        let records = self.records();
        let skip = offset
            .saturating_sub(self.base_offset)
            .min(records.len() as u64);
        &records[skip as usize..]
    }

    fn body_len(&self) -> u64 {
        match &self.body {
            FrameBody::Records(records) => records.iter().map(FrameRecord::encoded_len).sum(),
            FrameBody::Opaque(body) | FrameBody::Packed { bytes: body, .. } => body.len() as u64,
        }
    }

    /// Bytes the frame takes on disk.
    pub fn encoded_len(&self) -> u64 {
        FRAME_HEADER_LEN + self.kind.tag_len() + self.body_len()
    }

    /// Why this frame cannot be written, if it cannot: a body its kind does
    /// not hold, a record that does not fit, or a frame over the limit.
    pub fn check(&self) -> Result<(), &'static str> {
        let records = self
            .body
            .records()
            .map(|records| records.iter().map(FrameRecord::borrowed));
        check_frame(self.kind, records, self.end_offset(), self.encoded_len())
    }
}

/// [`Frame::check`] over a frame's parts: `records` is `None` for an
/// opaque body.
fn check_frame<'a>(
    kind: FrameKind,
    records: Option<impl ExactSizeIterator<Item = RecordRef<'a>>>,
    end_offset: Option<Offset>,
    encoded_len: u64,
) -> Result<(), &'static str> {
    match (records, kind) {
        (Some(records), kind) if kind.holds_records() => {
            if records.len() == 0 {
                return Err("a frame of records holds at least one");
            }
            if let FrameKind::Piece(piece) = kind
                && !piece.well_formed()
            {
                return Err("a piece frame's tag is not a place in a batch");
            }
            if matches!(kind, FrameKind::Commit | FrameKind::Piece(_)) && records.len() != 1 {
                return Err("a commit or piece frame holds exactly one record");
            }
            for record in records {
                if record.body_len() > MAX_PAYLOAD_BYTES as usize {
                    return Err("record exceeds the maximum supported size");
                }
                if record
                    .publisher
                    .is_some_and(|p| p.len() > MAX_PUBLISHER_BYTES)
                {
                    return Err("record publisher exceeds the maximum supported size");
                }
            }
        }
        (None, kind) if !kind.holds_records() => {}
        _ => return Err("frame body does not match its kind"),
    }
    if end_offset.is_none() {
        return Err("frame offsets run past the largest offset");
    }
    if encoded_len - 4 > u64::from(MAX_FRAME_BYTES) {
        return Err("frame exceeds the maximum supported size");
    }
    Ok(())
}

/// The fixed part of a frame, decoded and checked against its header
/// checksum, before the body is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub kind: FrameKind,
    pub index: Index,
    pub generation: u64,
    pub base_offset: Offset,
    /// See [`Frame::switched`].
    pub switched: bool,
    pub count: u32,
    /// Bytes the whole frame takes, header included.
    pub total_len: u64,
    checksum: u32,
}

impl FrameHeader {
    /// One past the frame's last offset, or `None` when that is past
    /// `u64::MAX`.
    pub fn end_offset(&self) -> Option<Offset> {
        self.base_offset.checked_add(u64::from(self.count))
    }

    /// The base offset the entry after this one carries, by the offset
    /// rule; `None` past `u64::MAX`.
    pub fn next_offset(&self) -> Option<Offset> {
        offset_after(self.base_offset, self.count, self.switched)
    }

    fn header_len(&self) -> u64 {
        FRAME_HEADER_LEN + self.kind.tag_len()
    }
}

/// Append `frame` to `out`, returning the bytes written. The caller has
/// checked it with [`Frame::check`].
///
/// ```text
///  0   4  word         u32  kind << 28 | producer bit 27 | bytes after this word
///  4   8  index        u64
/// 12   8  generation   u64
/// 20   8  base_offset  u64
/// 28   4  count        u32
/// 32   4  stream       u32  bit 0: the marker or after it; the rest 0
///                           until a group holds several streams
/// 36   t  kind tag          producer id and first sequence, a trim floor,
///                           or a refused batch's expected offset
/// 36+t 4  header_crc   u32  over bytes 0..36+t
/// 40+t 4  checksum     u32  over bytes 0..40+t and the body
/// 44+t    body              the records, or the opaque body
/// ```
///
/// A record is a 20-byte header and its body:
///
/// ```text
///  0   4  word         u32  publisher bit 31 | headers bit 30 | body length
///  4   4  headers_len  u32  0 without the headers bit
///  8   4  position     u32  the record's place in the frame
/// 12   8  timestamp    u64
/// 20      headers, payload, then the publisher and its length byte
/// ```
pub fn encode_frame(out: &mut Vec<u8>, frame: &Frame) -> u64 {
    debug_assert_eq!(frame.check(), Ok(()));
    let head = (
        frame.kind,
        frame.index,
        frame.generation,
        frame.base_offset,
        frame.switched,
    );
    encode_parts(
        out,
        head,
        frame.count(),
        frame.encoded_len(),
        |out| match &frame.body {
            FrameBody::Records(records) => {
                for (position, record) in records.iter().enumerate() {
                    encode_record(out, position as u32, record.borrowed());
                }
            }
            FrameBody::Opaque(body) | FrameBody::Packed { bytes: body, .. } => {
                out.extend_from_slice(body)
            }
        },
    )
}

/// A frame's kind, index, generation, base offset and offset rule.
type HeadParts = (FrameKind, Index, u64, Offset, bool);

/// [`encode_frame`] from a frame's parts: `body` appends its body.
fn encode_parts(
    out: &mut Vec<u8>,
    (kind, index, generation, base_offset, switched): HeadParts,
    count: u32,
    total: u64,
    body: impl FnOnce(&mut Vec<u8>),
) -> u64 {
    let start = out.len();
    let producer = matches!(kind, FrameKind::Data { producer: Some(_) });
    let word =
        (kind.code() << KIND_SHIFT) | if producer { FLAG_PRODUCER } else { 0 } | (total - 4) as u32;
    out.reserve(total as usize);
    out.extend_from_slice(&word.to_be_bytes());
    out.extend_from_slice(&index.get().to_be_bytes());
    out.extend_from_slice(&generation.to_be_bytes());
    out.extend_from_slice(&base_offset.to_be_bytes());
    out.extend_from_slice(&count.to_be_bytes());
    let stream = if switched { FRAME_SWITCHED } else { 0 };
    out.extend_from_slice(&stream.to_be_bytes());
    kind.write_tag(out);
    // The checksum covers the header and its crc first, so it goes on from
    // the header's hash instead of reading the header twice.
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&out[start..]);
    let header_crc = hasher.clone().finalize().to_be_bytes();
    hasher.update(&header_crc);
    out.extend_from_slice(&header_crc);
    let checksum_at = out.len();
    out.extend_from_slice(&[0; 4]);
    body(out);
    hasher.update(&out[checksum_at + 4..]);
    out[checksum_at..checksum_at + 4].copy_from_slice(&hasher.finalize().to_be_bytes());
    debug_assert_eq!((out.len() - start) as u64, total);
    total
}

fn encode_record(out: &mut Vec<u8>, position: u32, record: RecordRef<'_>) {
    let flag = |set: bool, bit: u32| if set { bit } else { 0 };
    let word = record.body_len() as u32
        | flag(record.publisher.is_some(), RECORD_PUBLISHER)
        | flag(record.headers.is_some(), RECORD_HEADERS);
    let headers_len = record.headers.map_or(0, <[u8]>::len) as u32;
    out.extend_from_slice(&word.to_be_bytes());
    out.extend_from_slice(&headers_len.to_be_bytes());
    out.extend_from_slice(&position.to_be_bytes());
    out.extend_from_slice(&record.timestamp_micros.to_be_bytes());
    if let Some(headers) = record.headers {
        out.extend_from_slice(headers);
    }
    out.extend_from_slice(record.payload);
    if let Some(publisher) = record.publisher {
        out.extend_from_slice(publisher);
        out.push(publisher.len() as u8);
    }
}

/// Bytes the header of the frame starting with `word` takes, or the error
/// for a kind this build does not know.
pub fn header_len_of(word: u32) -> DecodeResult<u64> {
    FrameKind::tag_len_of(word >> KIND_SHIFT, word & FLAG_PRODUCER != 0)
        .map(|tag| FRAME_HEADER_LEN + tag)
        .ok_or_else(|| Corruption::new(CorruptionKind::FrameKind { found: word }))
}

/// Decode and verify the header at the front of `buf`. Nothing in it is used
/// before its checksum holds. `buf` must hold at least
/// [`header_len_of`] bytes, or the error is `Truncated`.
pub fn decode_frame_header(buf: &[u8]) -> DecodeResult<FrameHeader> {
    if buf.len() < 4 {
        return Err(truncated(4, buf.len() as u64));
    }
    let word = read_u32(buf, 0);
    let header_len = header_len_of(word)?;
    if (buf.len() as u64) < header_len {
        return Err(truncated(header_len, buf.len() as u64));
    }
    let crc_at = header_len as usize - 8;
    let expected = read_u32(buf, crc_at);
    let found = crc32(&[&buf[0..crc_at]]);
    if expected != found {
        return Err(Corruption::new(CorruptionKind::FrameHeaderChecksum {
            expected,
            found,
        }));
    }
    let frame_len = word & FRAME_LEN_MASK;
    if frame_len > MAX_FRAME_BYTES {
        return Err(Corruption::new(CorruptionKind::FrameTooLarge {
            frame_len,
            limit: MAX_FRAME_BYTES,
        }));
    }
    let total_len = 4 + u64::from(frame_len);
    if total_len < header_len {
        return Err(shape("is shorter than its header", total_len));
    }
    let kind = FrameKind::from_parts(word >> KIND_SHIFT, &buf[36..crc_at]);
    if let FrameKind::Piece(piece) = kind
        && !piece.well_formed()
    {
        return Err(shape(
            "has a piece tag that is not a place in a batch",
            u64::from(piece.flags),
        ));
    }
    let count = read_u32(buf, 28);
    let stream = read_u32(buf, 32);
    // Another stream's offsets read as this one's would be wrong offsets, so
    // a frame for one is refused until groups hold several streams. The
    // offset-rule bit is the only one in use.
    if stream & !FRAME_SWITCHED != 0 {
        return Err(shape("names a stream other than 0", u64::from(stream)));
    }
    let fits = match kind {
        FrameKind::Commit | FrameKind::Piece(_) => count == 1,
        kind if kind.holds_records() => count >= 1,
        _ => count == 0,
    };
    if !fits {
        return Err(shape("count does not fit its kind", u64::from(count)));
    }
    Ok(FrameHeader {
        kind,
        index: Index::new(read_u64(buf, 4)),
        generation: read_u64(buf, 12),
        base_offset: read_u64(buf, 20),
        switched: stream & FRAME_SWITCHED != 0,
        count,
        total_len,
        checksum: read_u32(buf, crc_at + 4),
    })
}

/// Decode the frame at the front of `buf`, verifying its checksum, and
/// return it with the bytes it took.
///
/// `Truncated` means the bytes present are a prefix of a frame; every other
/// error means they are not a frame.
pub fn decode_frame(buf: &[u8]) -> DecodeResult<(Frame, u64)> {
    let header = decode_frame_header(buf)?;
    decode_frame_after(header, buf).map(|frame| (frame, header.total_len))
}

/// [`decode_frame`] for a caller that already decoded the header.
pub fn decode_frame_after(header: FrameHeader, buf: &[u8]) -> DecodeResult<Frame> {
    let total = header.total_len;
    if (buf.len() as u64) < total {
        return Err(truncated(total, buf.len() as u64));
    }
    let checksum_at = header.header_len() as usize - 4;
    let body = &buf[checksum_at + 4..total as usize];
    let found = crc32(&[&buf[0..checksum_at], body]);
    if found != header.checksum {
        return Err(Corruption::new(CorruptionKind::FrameChecksum {
            expected: header.checksum,
            found,
        }));
    }
    // One copy for the whole body; records are slices of it.
    let body = Bytes::copy_from_slice(body);
    let body = if header.kind.holds_records() {
        let records = decode_records(&body, header.count)?;
        if records.len() > 1 {
            FrameBody::Packed {
                records,
                bytes: body,
            }
        } else {
            FrameBody::Records(records)
        }
    } else {
        FrameBody::Opaque(body)
    };
    Ok(Frame {
        kind: header.kind,
        index: header.index,
        generation: header.generation,
        base_offset: header.base_offset,
        switched: header.switched,
        body,
    })
}

/// Split a verified body into exactly `count` records that fill it.
fn decode_records(body: &Bytes, count: u32) -> DecodeResult<Vec<FrameRecord>> {
    let mut records = Vec::with_capacity(count.min(1 << 16) as usize);
    let mut at = 0usize;
    for position in 0..count {
        let rest = &body[at..];
        if (rest.len() as u64) < FRAME_RECORD_HEADER_LEN {
            return Err(shape("records end before its count", u64::from(position)));
        }
        let word = read_u32(rest, 0);
        let body_len = (word & RECORD_LEN_MASK) as usize;
        let headers_len = read_u32(rest, 4) as usize;
        let has_headers = word & RECORD_HEADERS != 0;
        if body_len > MAX_PAYLOAD_BYTES as usize {
            return Err(shape("record exceeds the size limit", body_len as u64));
        }
        if read_u32(rest, 8) != position {
            return Err(shape("record is out of place", u64::from(position)));
        }
        if (!has_headers && headers_len != 0) || headers_len > body_len {
            return Err(shape("record headers do not fit", headers_len as u64));
        }
        let start = at + FRAME_RECORD_HEADER_LEN as usize;
        let end = start + body_len;
        if end > body.len() {
            return Err(shape("record runs past the frame", u64::from(position)));
        }
        let mut payload_end = end;
        let publisher = if word & RECORD_PUBLISHER != 0 {
            let len = usize::from(body[end - 1]);
            if body_len < headers_len + len + 1 {
                return Err(shape("record publisher does not fit", body_len as u64));
            }
            payload_end = end - 1 - len;
            Some(body.slice(payload_end..end - 1))
        } else {
            None
        };
        records.push(FrameRecord {
            timestamp_micros: read_u64(rest, 12),
            headers: has_headers.then(|| body.slice(start..start + headers_len)),
            payload: body.slice(start + headers_len..payload_end),
            publisher,
        });
        at = end;
    }
    if at != body.len() {
        return Err(shape("records do not fill it", (body.len() - at) as u64));
    }
    Ok(records)
}

fn shape(detail: &'static str, found: u64) -> Corruption {
    Corruption::new(CorruptionKind::FrameShape { detail, found })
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
    let mut word = [0u8; 8];
    word.copy_from_slice(&buf[at..at + 8]);
    u64::from_be_bytes(word)
}

/// A frame segment's file name ends in this; the stem is its first index.
#[cfg(any(feature = "raft", feature = "sim"))]
pub(crate) const FRAME_SEGMENT_SUFFIX: &str = ".frames";

/// The first index a frame segment's file name names, if it is one.
#[cfg(any(feature = "raft", feature = "sim"))]
pub(crate) fn parse_frame_segment_file_name(name: &str) -> Option<Index> {
    name.strip_suffix(FRAME_SEGMENT_SUFFIX)?
        .parse()
        .ok()
        .map(Index::new)
}

/// A provisional frame segment's name starts with this, then its number: a
/// segment made ahead of a roll, or one whose predecessor is not yet
/// synced. [`parse_frame_segment_file_name`] does not take these names.
#[cfg(any(feature = "raft", feature = "sim"))]
pub(crate) const PROVISIONAL_PREFIX: &str = "pending-";

/// The name of provisional frame segment `number`.
#[cfg(feature = "raft")]
pub(crate) fn provisional_file_name(number: u64) -> String {
    format!("{PROVISIONAL_PREFIX}{number:020}{FRAME_SEGMENT_SUFFIX}")
}

/// The number a provisional file's name holds, and whether it is a segment
/// rather than something beside one, such as its index.
#[cfg(any(feature = "raft", feature = "sim"))]
pub(crate) fn parse_provisional_file_name(name: &str) -> Option<(u64, bool)> {
    let rest = name.strip_prefix(PROVISIONAL_PREFIX)?;
    let (number, suffix) = rest.split_once('.')?;
    Some((
        number.parse().ok()?,
        format!(".{suffix}") == FRAME_SEGMENT_SUFFIX,
    ))
}

#[cfg(test)]
mod tests;
