//! Binary event batches, the broker's delivery frames: one per subscriber, or
//! shared, encoded once for every subscriber of a stream.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use super::{
    checked_payload_count, min_record_len, present_blocks, take_extension, take_record_block,
};
use crate::client::flags::{
    EXT_PUBLISH_SHARD, EXT_RECORD_HEADERS, FLAG_BINARY_EVENT_BATCH, FLAG_BINARY_EVENT_BATCH_SHARED,
    FLAG_EVENT_BATCH_OFFSETS, FLAG_EVENT_BATCH_PUBLISHER, FLAG_EVENT_BATCH_SKIPPED,
    FLAG_EVENT_BATCH_TIMESTAMPS, FLAG_EXTENDED,
};
use crate::client::frame::{Frame, FrameHeader};
use crate::client::message::SkipReason;
use crate::error::{Error, Result};

/// Parsed representation of a binary event batch frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventBatch {
    pub subscription_id: u64,
    pub payloads: Vec<Bytes>,
    /// Offset of `payloads[0]`, when the sender negotiated
    /// `FLAG_EVENT_BATCH_OFFSETS`. Payload `i` is at `base_offset + i`.
    pub base_offset: Option<u64>,
    /// How many offsets immediately before `base_offset` hold no event, from
    /// `FLAG_EVENT_BATCH_SKIPPED`. Zero when the frame does not carry it.
    pub skipped_before: u64,
    /// Why those offsets hold no event. [`SkipReason::Removed`] when the
    /// frame carries no skip.
    pub skip_reason: SkipReason,
    /// The principal that published every event in the batch, from
    /// `FLAG_EVENT_BATCH_PUBLISHER`. `None` when the frame does not carry one.
    pub publisher: Option<Bytes>,
    /// When each payload's record was appended, in microseconds since the
    /// Unix epoch, from `FLAG_EVENT_BATCH_TIMESTAMPS`. One per payload, or
    /// `None` when the frame does not carry them.
    pub timestamps: Option<Vec<u64>>,
    /// Each payload's record headers block, raw and already validated, from
    /// `EXT_RECORD_HEADERS`. One per payload (`None` for a record with none),
    /// or `None` when the frame does not carry the extension. Parse a block
    /// with [`RecordHeaders::decode`](crate::RecordHeaders::decode).
    pub record_headers: Option<Vec<Option<Bytes>>>,
}

/// Parsed representation of a shared event batch frame. It names no
/// subscription: one encoding serves every subscriber of the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedEventBatch {
    pub payloads: Vec<Bytes>,
    /// Offset of `payloads[0]`, when negotiated. See [`EventBatch::base_offset`].
    pub base_offset: Option<u64>,
    /// See [`EventBatch::skipped_before`].
    pub skipped_before: u64,
    /// See [`EventBatch::skip_reason`].
    pub skip_reason: SkipReason,
    /// See [`EventBatch::publisher`].
    pub publisher: Option<Bytes>,
    /// See [`EventBatch::timestamps`].
    pub timestamps: Option<Vec<u64>>,
    /// See [`EventBatch::record_headers`].
    pub record_headers: Option<Vec<Option<Bytes>>>,
}

/// What an event batch says about its events besides their payloads. Each
/// field goes on the frame only when set, under its own flag, so a batch
/// with none of them is the plain frame.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EventBatchMeta<'a> {
    /// Offset of the first payload (`FLAG_EVENT_BATCH_OFFSETS`).
    pub base_offset: Option<u64>,
    /// Offsets before `base_offset` that hold no event
    /// (`FLAG_EVENT_BATCH_SKIPPED`). Written only when non-zero and with an
    /// offset.
    pub skipped_before: u64,
    /// Why those offsets hold no event, written with `skipped_before`.
    pub skip_reason: SkipReason,
    /// The principal that published every event in the batch
    /// (`FLAG_EVENT_BATCH_PUBLISHER`), at most 255 bytes.
    pub publisher: Option<&'a [u8]>,
    /// Each payload's append time in microseconds
    /// (`FLAG_EVENT_BATCH_TIMESTAMPS`). Must hold one per payload; any other
    /// length fails the encode with [`Error::Incomplete`].
    pub timestamps: Option<&'a [u64]>,
    /// Each payload's record headers block (`EXT_RECORD_HEADERS`), `None` for a
    /// record with none. Must hold one per payload; any other length fails the
    /// encode with [`Error::Incomplete`], and a block must not be empty. The
    /// extension goes on the frame only when at least one entry is `Some`.
    pub record_headers: Option<&'a [Option<Bytes>]>,
}

/// An event batch as segments, so a writer can send each payload's existing
/// [`Bytes`] without first copying them into one buffer.
#[derive(Debug, Clone)]
pub struct EncodedEventBatchParts {
    frame_len: usize,
    segments: Vec<Bytes>,
}

impl EncodedEventBatchParts {
    /// Total length of every segment, header included.
    pub fn frame_len(&self) -> usize {
        self.frame_len
    }

    /// The segments, in write order.
    pub fn segments(&self) -> &[Bytes] {
        &self.segments
    }

    /// The segments, in write order.
    pub fn into_segments(self) -> Vec<Bytes> {
        self.segments
    }
}

/// Encode binary event batch into a full framed payload.
pub fn encode_event_batch_bytes(subscription_id: u64, payloads: &[Bytes]) -> Result<Bytes> {
    let parts = encode_event_batch_parts(subscription_id, payloads)?;
    let mut buf = BytesMut::with_capacity(parts.frame_len());
    for segment in parts.segments() {
        buf.extend_from_slice(segment.as_ref());
    }
    Ok(buf.freeze())
}

/// Encode an event batch carrying the offset of its first payload.
///
/// Layout is the plain batch with a `u64 base_offset` inserted after the
/// subscription id, and the frame flagged `FLAG_EVENT_BATCH_OFFSETS` so a
/// decoder knows to expect it. Only sent to a peer that negotiated the bit; a
/// peer that did not gets [`encode_event_batch_bytes`] and is unable to tell
/// the difference.
pub fn encode_event_batch_bytes_with_offset(
    subscription_id: u64,
    payloads: &[Bytes],
    base_offset: u64,
) -> Result<Bytes> {
    encode_event_batch_bytes_with_meta(
        subscription_id,
        payloads,
        EventBatchMeta {
            base_offset: Some(base_offset),
            ..EventBatchMeta::default()
        },
    )
}

/// [`encode_event_batch_bytes_with_offset`], also saying how many offsets
/// immediately before `base_offset` hold no event, and why.
///
/// With `skipped_before` zero the frame is exactly the offsets-only one. Only
/// for a peer that negotiated `FLAG_EVENT_BATCH_SKIPPED`.
pub fn encode_event_batch_bytes_with_skip(
    subscription_id: u64,
    payloads: &[Bytes],
    base_offset: u64,
    skipped_before: u64,
    skip_reason: SkipReason,
) -> Result<Bytes> {
    encode_event_batch_bytes_with_meta(
        subscription_id,
        payloads,
        EventBatchMeta {
            base_offset: Some(base_offset),
            skipped_before,
            skip_reason,
            ..EventBatchMeta::default()
        },
    )
}

/// An event batch carrying whichever of [`EventBatchMeta`]'s fields are set.
/// Only for a peer that negotiated the flag of each one that is.
pub fn encode_event_batch_bytes_with_meta(
    subscription_id: u64,
    payloads: &[Bytes],
    meta: EventBatchMeta<'_>,
) -> Result<Bytes> {
    encode_meta_batch(Some(subscription_id), payloads, meta)
}

/// [`encode_event_batch_bytes`] as segments; see [`EncodedEventBatchParts`].
pub fn encode_event_batch_parts(
    subscription_id: u64,
    payloads: &[Bytes],
) -> Result<EncodedEventBatchParts> {
    encode_event_batch_parts_with_meta(subscription_id, payloads, EventBatchMeta::default())
}

/// [`encode_event_batch_bytes_with_meta`] as segments. Each payload and each
/// record headers block is its own segment, so a writer can send the [`Bytes`]
/// it already holds without copying them.
pub fn encode_event_batch_parts_with_meta(
    subscription_id: u64,
    payloads: &[Bytes],
    meta: EventBatchMeta<'_>,
) -> Result<EncodedEventBatchParts> {
    encode_parts_inner(Some(subscription_id), payloads, meta)
}

/// [`encode_shared_event_batch_bytes_with_meta`] as segments. Framing bytes
/// live in one pre-sized slab while payloads and record header blocks are
/// referenced zero-copy as [`Bytes`] clones for vectored QUIC writes (#3440).
pub fn encode_shared_event_batch_parts_with_meta(
    payloads: &[Bytes],
    meta: EventBatchMeta<'_>,
) -> Result<EncodedEventBatchParts> {
    encode_parts_inner(None, payloads, meta)
}

fn encode_parts_inner(
    subscription_id: Option<u64>,
    payloads: &[Bytes],
    meta: EventBatchMeta<'_>,
) -> Result<EncodedEventBatchParts> {
    let plan = plan_batch(subscription_id, payloads, meta)?;
    let per_record =
        usize::from(meta.timestamps.is_some()) * 8 + usize::from(plan.blocks.is_some()) * 4 + 4;
    let slab_len = plan.prefix_len(subscription_id, meta) + payloads.len() * per_record;
    // One contiguous slab for the frame header, batch prefix, and every
    // record's length/timestamp fields; `split().freeze()` hands out zero-copy
    // sub-slices around each referenced payload and header block.
    let mut slab = BytesMut::with_capacity(slab_len);
    plan.put_prefix(&mut slab, subscription_id, payloads.len(), meta);

    let extra_blocks = plan
        .blocks
        .map_or(0, |blocks| blocks.iter().filter(|b| b.is_some()).count());
    let mut segments = Vec::with_capacity(1 + payloads.len() * 2 + extra_blocks * 2);

    for (index, payload) in payloads.iter().enumerate() {
        if let Some(timestamps) = meta.timestamps {
            slab.put_u64(timestamps[index]);
        }
        if let Some(blocks) = plan.blocks {
            match &blocks[index] {
                Some(block) => {
                    slab.put_u32(block.len() as u32);
                    if !block.is_empty() {
                        segments.push(slab.split().freeze());
                        segments.push(block.clone());
                    }
                }
                None => slab.put_u32(0),
            }
        }
        slab.put_u32(payload.len() as u32);
        if !payload.is_empty() {
            segments.push(slab.split().freeze());
            segments.push(payload.clone());
        }
    }
    if !slab.is_empty() {
        segments.push(slab.freeze());
    }

    Ok(EncodedEventBatchParts {
        frame_len: FrameHeader::LEN + plan.payload_len,
        segments,
    })
}

/// Encode a shared (encode-once, fan-out-to-many) batch.
pub fn encode_shared_event_batch_bytes(payloads: &[Bytes]) -> Result<Bytes> {
    let mut payload_len = 4usize;
    for payload in payloads {
        let len = u32::try_from(payload.len()).map_err(|_| Error::FrameTooLarge)?;
        payload_len = payload_len
            .checked_add(4 + len as usize)
            .ok_or(Error::FrameTooLarge)?;
    }
    if payload_len > u32::MAX as usize {
        return Err(Error::FrameTooLarge);
    }

    let mut buf = BytesMut::with_capacity(FrameHeader::LEN + payload_len);
    FrameHeader::new(FLAG_BINARY_EVENT_BATCH_SHARED, payload_len as u32).encode(&mut buf);
    buf.extend_from_slice(&(payloads.len() as u32).to_be_bytes());
    for payload in payloads {
        let len = u32::try_from(payload.len()).map_err(|_| Error::FrameTooLarge)?;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(payload);
    }
    Ok(buf.freeze())
}

/// Encode a shared (encode-once, fan-out-to-many) batch carrying its base offset.
///
/// Offsets belong to the stream rather than the subscriber, so one encoding
/// still serves every subscriber that negotiated the bit -- which is what keeps
/// this off the per-subscriber cost model.
pub fn encode_shared_event_batch_bytes_with_offset(
    payloads: &[Bytes],
    base_offset: u64,
) -> Result<Bytes> {
    encode_shared_event_batch_bytes_with_meta(
        payloads,
        EventBatchMeta {
            base_offset: Some(base_offset),
            ..EventBatchMeta::default()
        },
    )
}

/// [`encode_shared_event_batch_bytes_with_offset`] with a skip count; see
/// [`encode_event_batch_bytes_with_skip`].
pub fn encode_shared_event_batch_bytes_with_skip(
    payloads: &[Bytes],
    base_offset: u64,
    skipped_before: u64,
    skip_reason: SkipReason,
) -> Result<Bytes> {
    encode_shared_event_batch_bytes_with_meta(
        payloads,
        EventBatchMeta {
            base_offset: Some(base_offset),
            skipped_before,
            skip_reason,
            ..EventBatchMeta::default()
        },
    )
}

/// [`encode_event_batch_bytes_with_meta`] for the shared frame.
pub fn encode_shared_event_batch_bytes_with_meta(
    payloads: &[Bytes],
    meta: EventBatchMeta<'_>,
) -> Result<Bytes> {
    encode_meta_batch(None, payloads, meta)
}

/// What an event batch's meta puts on its frame, worked out once so the
/// contiguous and the segmented encoders agree.
struct BatchPlan<'a> {
    flags: u16,
    skipped_before: u64,
    /// The blocks to write, when any record has one.
    blocks: Option<&'a [Option<Bytes>]>,
    /// Length of the frame's payload, header excluded.
    payload_len: usize,
}

/// Check `meta` against `payloads` and size the frame. The optional fields
/// follow the subscription id in a fixed order: offset, skip count and
/// reason, publisher.
/// Timestamps, then blocks, go before each payload's length.
fn plan_batch<'a>(
    subscription_id: Option<u64>,
    payloads: &[Bytes],
    meta: EventBatchMeta<'a>,
) -> Result<BatchPlan<'a>> {
    let (mut flags, mut payload_len) = match subscription_id {
        Some(_) => (FLAG_BINARY_EVENT_BATCH, 8usize + 4),
        None => (FLAG_BINARY_EVENT_BATCH_SHARED, 4usize),
    };
    let skipped_before = meta.base_offset.map_or(0, |_| meta.skipped_before);
    if meta.base_offset.is_some() {
        flags |= FLAG_EVENT_BATCH_OFFSETS;
        payload_len += 8;
    }
    if skipped_before > 0 {
        flags |= FLAG_EVENT_BATCH_SKIPPED;
        payload_len += SKIP_LEN;
    }
    if let Some(publisher) = meta.publisher {
        if publisher.len() > MAX_PUBLISHER_BYTES {
            return Err(Error::FrameTooLarge);
        }
        flags |= FLAG_EVENT_BATCH_PUBLISHER;
        payload_len += 1 + publisher.len();
    }
    if let Some(timestamps) = meta.timestamps {
        if timestamps.len() != payloads.len() {
            return Err(Error::Incomplete);
        }
        flags |= FLAG_EVENT_BATCH_TIMESTAMPS;
        payload_len = payload_len
            .checked_add(8 * payloads.len())
            .ok_or(Error::FrameTooLarge)?;
    }
    let blocks = present_blocks(meta.record_headers, payloads.len())?;
    if let Some(blocks) = blocks {
        flags |= FLAG_EXTENDED;
        payload_len += EXTENSION_LEN;
        for block in blocks {
            let len = block.as_ref().map_or(0, Bytes::len);
            u32::try_from(len).map_err(|_| Error::FrameTooLarge)?;
            payload_len = payload_len
                .checked_add(4 + len)
                .ok_or(Error::FrameTooLarge)?;
        }
    }
    for payload in payloads {
        let len = u32::try_from(payload.len()).map_err(|_| Error::FrameTooLarge)?;
        payload_len = payload_len
            .checked_add(4 + len as usize)
            .ok_or(Error::FrameTooLarge)?;
    }
    if payload_len > u32::MAX as usize {
        return Err(Error::FrameTooLarge);
    }
    Ok(BatchPlan {
        flags,
        skipped_before,
        blocks,
        payload_len,
    })
}

impl BatchPlan<'_> {
    /// Bytes from the frame header through the payload count.
    fn prefix_len(&self, subscription_id: Option<u64>, meta: EventBatchMeta<'_>) -> usize {
        FrameHeader::LEN
            + if self.blocks.is_some() {
                EXTENSION_LEN
            } else {
                0
            }
            + if subscription_id.is_some() { 8 } else { 0 }
            + if meta.base_offset.is_some() { 8 } else { 0 }
            + if self.skipped_before > 0 { SKIP_LEN } else { 0 }
            + meta.publisher.map_or(0, |publisher| 1 + publisher.len())
            + 4
    }

    /// The frame header, extension word, subscription id, optional fields and
    /// payload count.
    fn put_prefix(
        &self,
        buf: &mut BytesMut,
        subscription_id: Option<u64>,
        count: usize,
        meta: EventBatchMeta<'_>,
    ) {
        FrameHeader::new(self.flags, self.payload_len as u32).encode(buf);
        if self.blocks.is_some() {
            buf.put_u32(EXT_RECORD_HEADERS);
        }
        if let Some(subscription_id) = subscription_id {
            buf.put_u64(subscription_id);
        }
        if let Some(base_offset) = meta.base_offset {
            buf.put_u64(base_offset);
        }
        if self.skipped_before > 0 {
            buf.put_u64(self.skipped_before);
            buf.put_u8(meta.skip_reason.code());
        }
        if let Some(publisher) = meta.publisher {
            buf.put_u8(publisher.len() as u8);
            buf.extend_from_slice(publisher);
        }
        buf.put_u32(count as u32);
    }
}

/// An event batch: per-subscriber when `subscription_id` is set, shared
/// otherwise.
fn encode_meta_batch(
    subscription_id: Option<u64>,
    payloads: &[Bytes],
    meta: EventBatchMeta<'_>,
) -> Result<Bytes> {
    let plan = plan_batch(subscription_id, payloads, meta)?;
    let mut buf = BytesMut::with_capacity(FrameHeader::LEN + plan.payload_len);
    plan.put_prefix(&mut buf, subscription_id, payloads.len(), meta);
    for (index, payload) in payloads.iter().enumerate() {
        if let Some(timestamps) = meta.timestamps {
            buf.put_u64(timestamps[index]);
        }
        if let Some(blocks) = plan.blocks {
            let block = blocks[index].as_deref().unwrap_or_default();
            buf.put_u32(block.len() as u32);
            buf.extend_from_slice(block);
        }
        buf.put_u32(payload.len() as u32);
        buf.extend_from_slice(payload);
    }
    Ok(buf.freeze())
}

const EXTENSION_LEN: usize = 4;

/// `u64 skipped_before` and `u8 skip_reason`, under `FLAG_EVENT_BATCH_SKIPPED`.
const SKIP_LEN: usize = 8 + 1;

/// The longest publisher an event batch carries: its length is one byte.
pub const MAX_PUBLISHER_BYTES: usize = u8::MAX as usize;

/// Which optional fields an event batch's flags say it carries.
struct MetaFields {
    offsets: bool,
    skip: bool,
    publisher: bool,
    timestamps: bool,
}

/// A skip count means nothing without the offset it counts back from.
fn meta_fields(flags: u16) -> Result<MetaFields> {
    let fields = MetaFields {
        offsets: flags & FLAG_EVENT_BATCH_OFFSETS != 0,
        skip: flags & FLAG_EVENT_BATCH_SKIPPED != 0,
        publisher: flags & FLAG_EVENT_BATCH_PUBLISHER != 0,
        timestamps: flags & FLAG_EVENT_BATCH_TIMESTAMPS != 0,
    };
    if fields.skip && !fields.offsets {
        return Err(Error::UnknownFlags(flags));
    }
    Ok(fields)
}

/// What the payloads of a batch carry besides their bodies.
struct TakenPayloads {
    payloads: Vec<Bytes>,
    timestamps: Option<Vec<u64>>,
    record_headers: Option<Vec<Option<Bytes>>>,
}

/// The payloads after a batch's count. Each is preceded by its timestamp when
/// `timestamped`, and by its record headers block when `with_headers`.
fn take_payloads(buf: &mut Bytes, timestamped: bool, with_headers: bool) -> Result<TakenPayloads> {
    if buf.remaining() < 4 {
        return Err(Error::Incomplete);
    }
    let count = checked_payload_count(
        buf.get_u32() as usize,
        buf.remaining(),
        min_record_len(with_headers, timestamped),
    )?;
    let mut payloads = Vec::with_capacity(count);
    let mut timestamps = timestamped.then(|| Vec::with_capacity(count));
    let mut record_headers = with_headers.then(|| Vec::with_capacity(count));
    for _ in 0..count {
        if let Some(timestamps) = timestamps.as_mut() {
            if buf.remaining() < 8 {
                return Err(Error::Incomplete);
            }
            timestamps.push(buf.get_u64());
        }
        if let Some(record_headers) = record_headers.as_mut() {
            record_headers.push(take_record_block(buf)?);
        }
        if buf.remaining() < 4 {
            return Err(Error::Incomplete);
        }
        let len = buf.get_u32() as usize;
        if buf.remaining() < len {
            return Err(Error::Incomplete);
        }
        payloads.push(buf.copy_to_bytes(len));
    }
    Ok(TakenPayloads {
        payloads,
        timestamps,
        record_headers,
    })
}

/// Read the skip count and reason a batch carries when `present`.
fn take_skip(buf: &mut Bytes, present: bool) -> Result<(u64, SkipReason)> {
    if !present {
        return Ok((0, SkipReason::Removed));
    }
    if buf.remaining() < SKIP_LEN {
        return Err(Error::Incomplete);
    }
    let skipped_before = buf.get_u64();
    let code = buf.get_u8();
    Ok((skipped_before, SkipReason::from_code(code)))
}

/// Read the publisher a batch carries when `present`, after its fixed fields.
fn take_publisher(buf: &mut Bytes, present: bool) -> Result<Option<Bytes>> {
    if !present {
        return Ok(None);
    }
    if !buf.has_remaining() {
        return Err(Error::Incomplete);
    }
    let len = usize::from(buf.get_u8());
    if buf.remaining() < len {
        return Err(Error::Incomplete);
    }
    Ok(Some(buf.split_to(len)))
}

// An event batch's extension word: a named shard is a publish-only layout.
fn take_event_extension(flags: u16, buf: &mut Bytes) -> Result<u32> {
    let ext = take_extension(flags, buf)?;
    if ext & EXT_PUBLISH_SHARD != 0 {
        return Err(Error::UnknownExtension(ext));
    }
    Ok(ext)
}

/// Decode binary event batch frame into its structured form.
pub fn decode_event_batch(frame: &Frame) -> Result<EventBatch> {
    let mut buf = frame.payload.clone();
    let fields = meta_fields(frame.header.flags)?;
    let ext = take_event_extension(frame.header.flags, &mut buf)?;
    let fixed = 8 + if fields.offsets { 8 } else { 0 };
    if buf.remaining() < fixed {
        return Err(Error::Incomplete);
    }
    let subscription_id = buf.get_u64();
    let base_offset = fields.offsets.then(|| buf.get_u64());
    let (skipped_before, skip_reason) = take_skip(&mut buf, fields.skip)?;
    let publisher = take_publisher(&mut buf, fields.publisher)?;
    let taken = take_payloads(&mut buf, fields.timestamps, ext & EXT_RECORD_HEADERS != 0)?;
    Ok(EventBatch {
        subscription_id,
        payloads: taken.payloads,
        base_offset,
        skipped_before,
        skip_reason,
        publisher,
        timestamps: taken.timestamps,
        record_headers: taken.record_headers,
    })
}

/// Decode a shared event batch frame.
pub fn decode_shared_event_batch(frame: &Frame) -> Result<SharedEventBatch> {
    let mut buf = frame.payload.clone();
    let fields = meta_fields(frame.header.flags)?;
    let ext = take_event_extension(frame.header.flags, &mut buf)?;
    if fields.offsets && buf.remaining() < 8 {
        return Err(Error::Incomplete);
    }
    let base_offset = fields.offsets.then(|| buf.get_u64());
    let (skipped_before, skip_reason) = take_skip(&mut buf, fields.skip)?;
    let publisher = take_publisher(&mut buf, fields.publisher)?;
    let taken = take_payloads(&mut buf, fields.timestamps, ext & EXT_RECORD_HEADERS != 0)?;
    Ok(SharedEventBatch {
        payloads: taken.payloads,
        base_offset,
        skipped_before,
        skip_reason,
        publisher,
        timestamps: taken.timestamps,
        record_headers: taken.record_headers,
    })
}

/// The offset of an event batch's first record, read without decoding its
/// payloads. `None` for a frame that is not an event batch or carries no
/// offsets, or one too short to hold the field.
pub fn peek_event_batch_base_offset(frame: &Frame) -> Option<u64> {
    let flags = frame.header.flags;
    if flags & FLAG_EVENT_BATCH_OFFSETS == 0 {
        return None;
    }
    // A per-subscriber batch leads with its subscription id; a shared one
    // names no subscription.
    let at = if flags & FLAG_BINARY_EVENT_BATCH_SHARED != 0 {
        0
    } else if flags & FLAG_BINARY_EVENT_BATCH != 0 {
        8
    } else {
        return None;
    };
    // An extended frame leads with its extension word.
    let at = if flags & FLAG_EXTENDED != 0 {
        at + EXTENSION_LEN
    } else {
        at
    };
    let field = frame.payload.get(at..at + 8)?;
    Some(u64::from_be_bytes(field.try_into().ok()?))
}

#[cfg(test)]
mod tests;
