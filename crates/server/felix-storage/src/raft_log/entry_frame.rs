//! Entries as batch frames and back.
//!
//! An entry is one frame. A blank, a membership change, a trim and a group
//! write hold no record; a command holds one, and a batch entry
//! ([`RecordMark::Batch`]) several. The frame's base offset is
//! the one [`FrameLog`](super::frame_log::FrameLog) derives, never one the
//! entry brings, so every member that holds the same entries gives them the
//! same offsets.

use std::io;
use std::ops::Deref;

use bytes::Bytes;
use openraft::entry::{EntryPayload, RaftEntry};
use openraft::type_config::alias::CommittedLeaderIdOf;

use super::codec::record_from_entry;
use super::{EntryCodec, LogTypes, generation_of, invalid, log_id, term_of};
use crate::log::Index;
use crate::log::{
    AppendRecord, BatchPiece, CondPiece, EntryBatch, LogRecord, Offset, ProducerBatch, RecordMark,
};
use crate::segment::frame::{
    BodyRef, Frame, FrameBody, FrameKind, FrameRecord, FrameRef, PIECE_CONDITIONAL, PieceTag,
    ProducerTag, RecordRef, pack_records, stamp, unpack_records,
};

/// The frame that holds `entry` at `base_offset`.
///
/// A record of a batch stored as an entry per record (`Opens` of more than
/// one record, `Piece`, `CondPiece`) goes in a piece frame that keeps its
/// mark, so a reader still sees a conditional batch only once its last
/// piece is in. Refused for a mark nothing writes on a Raft log.
pub fn frame_from_entry<C, K>(
    codec: &K,
    entry: &C::Entry,
    base_offset: Offset,
    switched: bool,
    timestamp_micros: u64,
) -> io::Result<Frame>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    let (record, generation) =
        record_from_entry::<C, K>(codec, entry, base_offset, timestamp_micros, &mut || {
            Ok(None)
        })?;
    frame_from_record(
        record,
        generation,
        Index::new(entry.log_id.index),
        base_offset,
        switched,
    )
}

/// The frame that holds the record an entry was stored as, at `index` and
/// `base_offset`. `rule` is whether the entry below it is switched; the
/// frame is switched then, or when it is the offset-rule marker itself.
pub(crate) fn frame_from_record(
    record: AppendRecord,
    generation: u64,
    index: Index,
    base_offset: Offset,
    rule: bool,
) -> io::Result<Frame> {
    let (kind, holds_record) = kind_of(&record, index)?;
    let switched = stamp(rule, kind);
    let body = match record.mark {
        RecordMark::Batch(batch) => FrameBody::Packed {
            records: unpack_records(&record.payload, batch.count)
                .map_err(|why| invalid(format!("entry {index}: {why}")))?,
            bytes: record.payload,
        },
        _ if holds_record => one(record),
        _ => FrameBody::Opaque(record.payload),
    };
    let frame = Frame {
        kind,
        index,
        generation,
        base_offset,
        switched,
        body,
    };
    frame
        .check()
        .map_err(|why| invalid(format!("entry {index}: {why}")))?;
    Ok(frame)
}

/// [`frame_from_record`] borrowing `record`, for an append that writes it
/// at once, so it neither copies the record nor allocates. It is not
/// checked here, since the frame log checks every frame of an append before
/// it writes any.
pub(crate) fn frame_ref(
    record: &AppendRecord,
    generation: u64,
    index: Index,
    base_offset: Offset,
    rule: bool,
) -> io::Result<FrameRef<'_>> {
    let (kind, holds_record) = kind_of(record, index)?;
    let switched = stamp(rule, kind);
    let body = match record.mark {
        RecordMark::Batch(batch) => BodyRef::Packed {
            count: batch.count,
            body: &record.payload,
        },
        _ if holds_record => BodyRef::Record(RecordRef {
            timestamp_micros: record.timestamp_micros,
            payload: &record.payload,
            headers: record.headers.as_deref().map(|headers| &headers[..]),
            publisher: record.publisher.as_deref(),
        }),
        _ => BodyRef::Opaque(&record.payload),
    };
    Ok(FrameRef {
        kind,
        index,
        generation,
        base_offset,
        switched,
        body,
    })
}

/// The kind of frame `record` goes in, and whether the frame holds it as a
/// record rather than as an opaque body.
fn kind_of(record: &AppendRecord, index: Index) -> io::Result<(FrameKind, bool)> {
    let opaque = |kind| -> io::Result<(FrameKind, bool)> {
        if record.publisher.is_some() || record.headers.is_some() {
            return Err(invalid(format!(
                "entry {index}: a {kind:?} frame holds no publisher or headers"
            )));
        }
        Ok((kind, false))
    };
    Ok(match record.mark {
        RecordMark::GenerationStart => opaque(FrameKind::Blank)?,
        RecordMark::Membership => opaque(FrameKind::Membership)?,
        RecordMark::Trim { floor } => opaque(FrameKind::Trim { floor })?,
        RecordMark::Group => opaque(FrameKind::Group)?,
        RecordMark::OffsetRule => opaque(FrameKind::OffsetRule)?,
        RecordMark::Commit => (FrameKind::Commit, true),
        // A batch of one is stored as its record, so a packed batch holds
        // two or more, and its records carry their own publisher and headers.
        RecordMark::Batch(batch) => {
            let unnamed = batch.producer_id == 0 && batch.sequence == 0;
            if batch.count < 2
                || (!batch.sequenced && !unnamed)
                || record.publisher.is_some()
                || record.headers.is_some()
            {
                return Err(invalid(format!(
                    "entry {index}: {batch:?} is not a batch entry a frame holds"
                )));
            }
            let producer = batch.sequenced.then_some(ProducerTag {
                producer_id: batch.producer_id,
                first_sequence: batch.sequence,
            });
            (FrameKind::Data { producer }, true)
        }
        RecordMark::None => (FrameKind::Data { producer: None }, true),
        RecordMark::Opens(batch) if batch.len == 1 => {
            let producer = ProducerTag {
                producer_id: batch.producer_id,
                first_sequence: batch.sequence,
            };
            let kind = FrameKind::Data {
                producer: Some(producer),
            };
            (kind, true)
        }
        RecordMark::Opens(batch) => {
            let piece = PieceTag {
                producer_id: batch.producer_id,
                sequence: batch.sequence,
                position: 0,
                len: batch.len,
                flags: 0,
            };
            (FrameKind::Piece(piece), true)
        }
        RecordMark::Piece(at) => {
            let piece = PieceTag {
                producer_id: at.producer_id,
                sequence: at.sequence,
                position: at.position,
                len: at.len,
                flags: 0,
            };
            (FrameKind::Piece(piece), true)
        }
        RecordMark::CondPiece(at) => {
            let piece = PieceTag {
                producer_id: 0,
                sequence: 0,
                position: at.position,
                len: at.len,
                flags: PIECE_CONDITIONAL,
            };
            (FrameKind::Piece(piece), true)
        }
        mark => {
            return Err(invalid(format!(
                "entry {index}: a frame has no place for a {mark:?} record"
            )));
        }
    })
}

/// The entry `frame` holds. `first_index` is the log's first index: a frame
/// below it was purged and is never an entry.
pub fn entry_from_frame<C, K>(codec: &K, frame: Frame, first_index: Index) -> io::Result<C::Entry>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    let index = frame.index;
    if index < first_index {
        return Err(invalid(format!(
            "the frame at index {index} is below the log's first index {first_index}"
        )));
    }
    let term = term_of(frame.generation, index)?;
    let (offset, generation) = (frame.base_offset, frame.generation);
    let payload = match (frame.kind, frame.body) {
        (FrameKind::Blank, FrameBody::Opaque(body)) => {
            // The body repeats the generation. One that disagrees with the
            // header was not written as this term's blank entry.
            if body.as_ref() != generation_of(term)?.to_be_bytes().as_slice() {
                return Err(invalid(format!(
                    "the blank frame at index {index} names another generation than its header"
                )));
            }
            EntryPayload::Blank
        }
        (FrameKind::Membership, FrameBody::Opaque(body)) => {
            EntryPayload::Membership(codec.decode_membership(&body)?)
        }
        (kind, body) => {
            let record = record_of(kind, body, index, offset, generation)?;
            EntryPayload::Normal(codec.decode_data(record)?)
        }
    };
    Ok(C::Entry::new(log_id::<C>(term, index), payload))
}

/// The record `frame` was written from by [`frame_from_record`], as a read
/// of a record log returns it but for the checksum.
pub(crate) fn record_from_frame(frame: Frame) -> io::Result<LogRecord> {
    let (index, offset, generation) = (frame.index, frame.base_offset, frame.generation);
    let mark = match frame.kind {
        FrameKind::Blank => Some(RecordMark::GenerationStart),
        FrameKind::Membership => Some(RecordMark::Membership),
        _ => None,
    };
    match (mark, frame.body) {
        (Some(mark), FrameBody::Opaque(payload)) => Ok(LogRecord {
            mark,
            ..record_of(
                FrameKind::Group,
                FrameBody::Opaque(payload),
                index,
                offset,
                generation,
            )?
        }),
        (_, body) => record_of(frame.kind, body, index, offset, generation),
    }
}

/// Every record `frame` holds, as [`record_from_frame`] returns one. A
/// data frame of more than one record is a batch entry: its records take
/// offsets one after another from the frame's base, and a producer's batch
/// reads as the opening record and its pieces, as an entry per record does.
pub(crate) fn records_from_frame(frame: Frame) -> io::Result<Vec<LogRecord>> {
    let (index, base, generation) = (frame.index, frame.base_offset, frame.generation);
    let switched = frame.switched;
    let (producer, records) = match (frame.kind, frame.body) {
        (
            FrameKind::Data { producer },
            FrameBody::Records(records) | FrameBody::Packed { records, .. },
        ) if records.len() > 1 => (producer, records),
        (kind, body) => {
            let frame = Frame {
                kind,
                index,
                generation,
                base_offset: base,
                switched,
                body,
            };
            return record_from_frame(frame).map(|record| vec![record]);
        }
    };
    let len = u32::try_from(records.len())
        .map_err(|_| invalid(format!("the frame at index {index} holds too many records")))?;
    (0..len)
        .zip(records)
        .map(|(position, record)| {
            let mark = match producer {
                None => RecordMark::None,
                Some(tag) if position == 0 => RecordMark::Opens(ProducerBatch {
                    producer_id: tag.producer_id,
                    sequence: tag.first_sequence,
                    len,
                }),
                Some(tag) => RecordMark::Piece(BatchPiece {
                    producer_id: tag.producer_id,
                    sequence: tag.first_sequence,
                    position,
                    len,
                }),
            };
            Ok(LogRecord {
                offset: base + u64::from(position),
                timestamp_micros: record.timestamp_micros,
                checksum: 0,
                payload: record.payload,
                mark,
                publisher: record.publisher,
                headers: record.headers.map(Box::new),
                generation,
            })
        })
        .collect()
}

/// A batch entry's frame as one record: the packed records in `bytes`,
/// which `records` are slices of, under the frame's producer.
fn batch_record(
    producer: Option<ProducerTag>,
    records: &[FrameRecord],
    bytes: Bytes,
    index: Index,
    offset: Offset,
    generation: u64,
) -> io::Result<LogRecord> {
    let count = u32::try_from(records.len())
        .map_err(|_| invalid(format!("the frame at index {index} holds too many records")))?;
    let batch = EntryBatch {
        count,
        sequenced: producer.is_some(),
        producer_id: producer.map_or(0, |tag| tag.producer_id),
        sequence: producer.map_or(0, |tag| tag.first_sequence),
    };
    Ok(LogRecord {
        offset,
        timestamp_micros: records.first().map_or(0, |record| record.timestamp_micros),
        checksum: 0,
        payload: bytes,
        mark: RecordMark::Batch(batch),
        publisher: None,
        headers: None,
        generation,
    })
}

/// A command's frame as the record [`EntryCodec::decode_data`] reads.
fn record_of(
    kind: FrameKind,
    body: FrameBody,
    index: Index,
    offset: Offset,
    generation: u64,
) -> io::Result<LogRecord> {
    let (mark, record) = match (kind, body) {
        (FrameKind::Trim { floor }, FrameBody::Opaque(payload)) => {
            (RecordMark::Trim { floor }, bare(payload))
        }
        (FrameKind::Group, FrameBody::Opaque(payload)) => (RecordMark::Group, bare(payload)),
        (FrameKind::OffsetRule, FrameBody::Opaque(payload)) => {
            (RecordMark::OffsetRule, bare(payload))
        }
        // Only a batch entry writes a data frame of several records: a
        // batch stored as an entry per record is a frame per record.
        (FrameKind::Data { producer }, FrameBody::Packed { records, bytes }) => {
            return batch_record(producer, &records, bytes, index, offset, generation);
        }
        // Only a frame built by hand holds several records unpacked.
        (FrameKind::Data { producer }, FrameBody::Records(records)) if records.len() > 1 => {
            let bytes = pack_records(&records);
            return batch_record(producer, &records, bytes, index, offset, generation);
        }
        (kind, FrameBody::Records(mut records)) if records.len() == 1 => {
            let mark = match kind {
                FrameKind::Commit => RecordMark::Commit,
                FrameKind::Data { producer: None } => RecordMark::None,
                FrameKind::Data {
                    producer: Some(producer),
                } => RecordMark::Opens(ProducerBatch {
                    producer_id: producer.producer_id,
                    sequence: producer.first_sequence,
                    len: 1,
                }),
                FrameKind::Piece(piece) => mark_of(piece).ok_or_else(|| {
                    invalid(format!(
                        "the piece frame at index {index} has no place in its batch: {piece:?}"
                    ))
                })?,
                kind => {
                    return Err(invalid(format!(
                        "the {kind:?} frame at index {index} is not an entry this log writes"
                    )));
                }
            };
            (mark, records.pop().expect("one record"))
        }
        (kind, _) => {
            return Err(invalid(format!(
                "the {kind:?} frame at index {index} is not an entry this log writes"
            )));
        }
    };
    Ok(LogRecord {
        offset,
        timestamp_micros: record.timestamp_micros,
        checksum: 0,
        payload: record.payload,
        mark,
        publisher: record.publisher,
        headers: record.headers.map(Box::new),
        generation,
    })
}

/// The mark a piece frame was written from. `None` for a place no batch
/// has.
pub(crate) fn mark_of(piece: PieceTag) -> Option<RecordMark> {
    if !piece.well_formed() {
        return None;
    }
    Some(if piece.conditional() {
        RecordMark::CondPiece(CondPiece {
            position: piece.position,
            len: piece.len,
        })
    } else if piece.position == 0 {
        RecordMark::Opens(ProducerBatch {
            producer_id: piece.producer_id,
            sequence: piece.sequence,
            len: piece.len,
        })
    } else {
        RecordMark::Piece(BatchPiece {
            producer_id: piece.producer_id,
            sequence: piece.sequence,
            position: piece.position,
            len: piece.len,
        })
    })
}

fn one(record: AppendRecord) -> FrameBody {
    FrameBody::Records(vec![FrameRecord {
        timestamp_micros: record.timestamp_micros,
        payload: record.payload,
        headers: record.headers.map(|headers| *headers),
        publisher: record.publisher,
    }])
}

/// The record of a frame that holds one opaque body. Such a frame keeps no
/// timestamp, so a command stored in one must not depend on it.
fn bare(payload: Bytes) -> FrameRecord {
    FrameRecord {
        timestamp_micros: 0,
        payload,
        headers: None,
        publisher: None,
    }
}

#[cfg(test)]
mod tests;
