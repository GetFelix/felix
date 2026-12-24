//! What a broker answers, and the changes a cache watch delivers.

use bytes::Bytes;

use super::body::{Reader, Writer};
use super::request::{flag, when};
use super::{Head, Identity, open};
use crate::client::error_code::{ErrorCode, ErrorDetail, RetryClass};
use crate::client::frame::Frame;
use crate::client::message::{GroupRecord, LeaseToken, SkipReason};
use crate::error::{Error, Result};

const OK: u8 = 0x80;
const CACHE_VALUE: u8 = 0x82;
const CONDITION_RESULT: u8 = 0x83;
const COUNTER_VALUE: u8 = 0x84;
const GROUP_RECORDS: u8 = 0x85;
const GROUP_EXTENDED: u8 = 0x86;
const NOT_LEADER: u8 = 0x8E;
const ERROR: u8 = 0x8F;
const CACHE_CHANGES: u8 = 0x90;

const VALUE_FOUND: u8 = 0x01;
/// On a cache value and on a condition result.
const HAS_VERSION: u8 = 0x02;
const VALUE_IDENTITY: u8 = 0x04;
const RESULT_APPLIED: u8 = 0x01;
const RESULT_LEASE: u8 = 0x04;
const RESULT_LEASE_REFUSED: u8 = 0x08;
const RESULT_IDENTITY: u8 = 0x10;
const COUNTER_PRESENT: u8 = 0x01;
const RECORDS_IDENTITY: u8 = 0x01;
const RECORDS_TERM: u8 = 0x02;

// One group record's own flags.
const RECORD_SKIPPED: u8 = 0x01;
const RECORD_PUBLISHER: u8 = 0x02;
const RECORD_TIMESTAMP: u8 = 0x04;

// One cache change's own flags.
const CHANGE_VALUE: u8 = 0x01;
const CHANGE_EXPIRES: u8 = 0x02;
const CHANGE_SKIPPED: u8 = 0x04;

/// The fewest bytes a group record takes: flags, offset, attempts and a
/// payload length.
const MIN_RECORD_LEN: usize = 1 + 8 + 4 + 4;
/// The fewest bytes a cache change takes: flags, offset and a key length.
const MIN_CHANGE_LEN: usize = 1 + 8 + 4;
/// Room for a record's or a change's fixed fields.
const ENTRY_HINT: usize = 40;
/// Room for an answer's fixed fields and an identity.
const FIXED_HINT: usize = 96;

/// One answer, or one batch of a cache watch's changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpAnswer {
    /// The write or settle was applied.
    Ok,
    CacheValue {
        /// `None` is a missing key. An empty value is `Some`.
        value: Option<Bytes>,
        version: Option<u64>,
        /// The cache the version belongs to.
        identity: Option<Identity>,
    },
    CacheConditionResult {
        applied: bool,
        version: Option<u64>,
        /// The cache the version belongs to.
        identity: Option<Identity>,
        lease_token: Option<LeaseToken>,
        /// Why a put that asked for a lease token and applied has none.
        lease_refused: Option<String>,
    },
    /// `None` is a counter nothing was added to.
    CounterValue(Option<i64>),
    GroupRecords {
        /// The group the records were claimed from.
        identity: Option<Identity>,
        /// The term of the shard's leadership the poll was served in. A
        /// decoded record's own `term` is this one.
        term: Option<u64>,
        records: Vec<GroupRecord>,
    },
    GroupExtended {
        visible_ms: u64,
    },
    NotLeader {
        node_id: String,
        /// `None` when the cluster has not been told where clients reach it.
        addr: Option<String>,
        generation: u64,
    },
    Error {
        message: String,
        code: ErrorCode,
        retry: RetryClass,
        detail: Option<ErrorDetail>,
    },
    /// Changes on a cache watch's event stream, oldest first. The frame's
    /// request id is the subscription id.
    CacheChanges(Vec<CacheChange>),
}

/// One change to a watched cache key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheChange {
    pub key: String,
    /// The value the key now holds. `None` is a delete.
    pub value: Option<Bytes>,
    /// The cache-log offset of the change.
    pub offset: u64,
    /// When the value expires, in milliseconds since the Unix epoch. `None`
    /// is never.
    pub expires_at_millis: Option<u64>,
    /// How many offsets directly below this one hold nothing to deliver.
    pub skipped_before: u64,
    /// Why they hold nothing. There when `skipped_before` is not zero.
    pub skipped_reason: Option<SkipReason>,
}

/// Encode an answer into a full framed buffer (header included).
///
/// Zero in `retry_after_ms` or `limit_bytes`, an empty `reason` and an empty
/// `addr` read back as absent. Fails on text longer than its length field
/// holds, on a record whose `term` is not the answer's, and on a lease token
/// that was both given and refused.
pub fn encode_op_answer(request_id: u64, answer: &OpAnswer) -> Result<Bytes> {
    let body = match answer {
        OpAnswer::Ok => Writer::new(OK, 0, request_id, 0),
        OpAnswer::CacheValue {
            value,
            version,
            identity,
        } => {
            let flags = flag(VALUE_FOUND, value.is_some())
                | flag(HAS_VERSION, version.is_some())
                | flag(VALUE_IDENTITY, identity.is_some());
            let hint = FIXED_HINT + value.as_ref().map_or(0, Bytes::len);
            let mut body = Writer::new(CACHE_VALUE, flags, request_id, hint);
            write_version(&mut body, *version, identity.as_ref());
            if let Some(value) = value {
                body.raw(value);
            }
            body
        }
        OpAnswer::CacheConditionResult {
            applied,
            version,
            identity,
            lease_token,
            lease_refused,
        } => {
            if lease_token.is_some() && lease_refused.is_some() {
                return Err(LEASE_BOTH_WAYS);
            }
            let flags = flag(RESULT_APPLIED, *applied)
                | flag(HAS_VERSION, version.is_some())
                | flag(RESULT_IDENTITY, identity.is_some())
                | flag(RESULT_LEASE, lease_token.is_some())
                | flag(RESULT_LEASE_REFUSED, lease_refused.is_some());
            let hint = FIXED_HINT + lease_token.as_ref().map_or(0, |lease| lease.token.len());
            let mut body = Writer::new(CONDITION_RESULT, flags, request_id, hint);
            write_version(&mut body, *version, identity.as_ref());
            if let Some(lease) = lease_token {
                body.u64(lease.expires_at);
                body.str16(&lease.token)?;
            }
            if let Some(reason) = lease_refused {
                body.str16(reason)?;
            }
            body
        }
        OpAnswer::CounterValue(value) => {
            let flags = flag(COUNTER_PRESENT, value.is_some());
            let mut body = Writer::new(COUNTER_VALUE, flags, request_id, 8);
            if let Some(value) = value {
                body.i64(*value);
            }
            body
        }
        OpAnswer::GroupRecords {
            identity,
            term,
            records,
        } => {
            let flags =
                flag(RECORDS_IDENTITY, identity.is_some()) | flag(RECORDS_TERM, term.is_some());
            let payloads: usize = records.iter().map(|record| record.payload.len()).sum();
            let hint = FIXED_HINT + records.len() * ENTRY_HINT + payloads;
            let mut body = Writer::new(GROUP_RECORDS, flags, request_id, hint);
            if let Some(identity) = identity {
                body.identity(identity);
            }
            if let Some(term) = term {
                body.u64(*term);
            }
            write_count(&mut body, records.len())?;
            for record in records {
                if record.term.is_some() && record.term != *term {
                    return Err(Error::InvalidOperation("a record of another term"));
                }
                write_record(&mut body, record)?;
            }
            body
        }
        OpAnswer::GroupExtended { visible_ms } => {
            let mut body = Writer::new(GROUP_EXTENDED, 0, request_id, 8);
            body.u64(*visible_ms);
            body
        }
        OpAnswer::NotLeader {
            node_id,
            addr,
            generation,
        } => {
            let mut body = Writer::new(NOT_LEADER, 0, request_id, FIXED_HINT);
            body.str16(node_id)?;
            body.str16(addr.as_deref().unwrap_or(""))?;
            body.u64(*generation);
            body
        }
        OpAnswer::Error {
            message,
            code,
            retry,
            detail,
        } => {
            let mut body = Writer::new(ERROR, 0, request_id, FIXED_HINT + message.len());
            body.u16(code.to_u16());
            body.u8(retry.to_u8());
            body.str16(message)?;
            let detail = detail.as_ref();
            let reason = detail.and_then(|detail| detail.reason.as_deref());
            body.str16(reason.unwrap_or(""))?;
            body.u64(detail.and_then(|d| d.retry_after_ms).unwrap_or(0));
            body.u64(detail.and_then(|d| d.limit_bytes).unwrap_or(0));
            body
        }
        OpAnswer::CacheChanges(changes) => {
            let held: usize = changes
                .iter()
                .map(|change| change.key.len() + change.value.as_ref().map_or(0, Bytes::len))
                .sum();
            let hint = FIXED_HINT + changes.len() * ENTRY_HINT + held;
            let mut body = Writer::new(CACHE_CHANGES, 0, request_id, hint);
            write_count(&mut body, changes.len())?;
            for change in changes {
                write_change(&mut body, change)?;
            }
            body
        }
    };
    body.finish()
}

/// Decode an answer frame into the request id it answers and what it says.
///
/// A request's op is as unknown here as one no version has. Values and
/// payloads are slices of the frame, so keeping one keeps the frame.
pub fn decode_op_answer(frame: &Frame) -> Result<(u64, OpAnswer)> {
    let (head, mut body) = open(frame)?;
    let answer = match head.op {
        OK => {
            head.allow(0)?;
            OpAnswer::Ok
        }
        CACHE_VALUE => {
            head.allow(VALUE_FOUND | HAS_VERSION | VALUE_IDENTITY)?;
            let version = when(head.has(HAS_VERSION), || body.u64())?;
            let identity = when(head.has(VALUE_IDENTITY), || body.identity())?;
            let value = if head.has(VALUE_FOUND) {
                Some(body.rest_bytes())
            } else {
                body.finish()?;
                None
            };
            let answer = OpAnswer::CacheValue {
                value,
                version,
                identity,
            };
            return Ok((head.request_id, answer));
        }
        CONDITION_RESULT => {
            head.allow(
                RESULT_APPLIED
                    | HAS_VERSION
                    | RESULT_LEASE
                    | RESULT_LEASE_REFUSED
                    | RESULT_IDENTITY,
            )?;
            if head.has(RESULT_LEASE) && head.has(RESULT_LEASE_REFUSED) {
                return Err(LEASE_BOTH_WAYS);
            }
            OpAnswer::CacheConditionResult {
                applied: head.has(RESULT_APPLIED),
                version: when(head.has(HAS_VERSION), || body.u64())?,
                identity: when(head.has(RESULT_IDENTITY), || body.identity())?,
                lease_token: when(head.has(RESULT_LEASE), || {
                    Ok(LeaseToken {
                        expires_at: body.u64()?,
                        token: body.str16()?.to_owned(),
                    })
                })?,
                lease_refused: when(head.has(RESULT_LEASE_REFUSED), || {
                    body.str16().map(str::to_owned)
                })?,
            }
        }
        COUNTER_VALUE => {
            head.allow(COUNTER_PRESENT)?;
            OpAnswer::CounterValue(when(head.has(COUNTER_PRESENT), || body.i64())?)
        }
        GROUP_RECORDS => read_records(&head, &mut body)?,
        GROUP_EXTENDED => {
            head.allow(0)?;
            OpAnswer::GroupExtended {
                visible_ms: body.u64()?,
            }
        }
        NOT_LEADER => {
            head.allow(0)?;
            OpAnswer::NotLeader {
                node_id: body.str16()?.to_owned(),
                addr: unless_empty(body.str16()?),
                generation: body.u64()?,
            }
        }
        ERROR => {
            head.allow(0)?;
            let code = ErrorCode::from_u16(body.u16()?);
            let retry = RetryClass::from_u8(body.u8()?);
            let message = body.str16()?.to_owned();
            let detail = ErrorDetail {
                reason: unless_empty(body.str16()?),
                retry_after_ms: unless_zero(body.u64()?),
                limit_bytes: unless_zero(body.u64()?),
            };
            OpAnswer::Error {
                message,
                code,
                retry,
                detail: (detail != ErrorDetail::default()).then_some(detail),
            }
        }
        CACHE_CHANGES => {
            head.allow(0)?;
            let count = body.count(MIN_CHANGE_LEN)?;
            let mut changes = Vec::with_capacity(count);
            for _ in 0..count {
                changes.push(read_change(&mut body)?);
            }
            OpAnswer::CacheChanges(changes)
        }
        op => return Err(Error::UnknownOperation(op)),
    };
    body.finish()?;
    Ok((head.request_id, answer))
}

const LEASE_BOTH_WAYS: Error = Error::InvalidOperation("a lease token was both given and refused");

fn write_version(body: &mut Writer, version: Option<u64>, identity: Option<&Identity>) {
    if let Some(version) = version {
        body.u64(version);
    }
    if let Some(identity) = identity {
        body.identity(identity);
    }
}

fn read_records(head: &Head, body: &mut Reader<'_>) -> Result<OpAnswer> {
    head.allow(RECORDS_IDENTITY | RECORDS_TERM)?;
    let identity = when(head.has(RECORDS_IDENTITY), || body.identity())?;
    let term = when(head.has(RECORDS_TERM), || body.u64())?;
    let count = body.count(MIN_RECORD_LEN)?;
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        let flags = body.u8()?;
        if flags & !(RECORD_SKIPPED | RECORD_PUBLISHER | RECORD_TIMESTAMP) != 0 {
            return Err(Error::InvalidOperation("unknown group record flags"));
        }
        let offset = body.u64()?;
        let attempts = body.u32()?;
        let (skipped_before, skipped_reason) = read_skip(flags & RECORD_SKIPPED != 0, body)?;
        records.push(GroupRecord {
            offset,
            attempts,
            skipped_before,
            skipped_reason,
            publisher: when(flags & RECORD_PUBLISHER != 0, || {
                body.str16().map(str::to_owned)
            })?,
            timestamp_micros: when(flags & RECORD_TIMESTAMP != 0, || body.u64())?,
            payload: body.bytes32()?,
            term,
        });
    }
    Ok(OpAnswer::GroupRecords {
        identity,
        term,
        records,
    })
}

fn write_record(body: &mut Writer, record: &GroupRecord) -> Result<()> {
    body.u8(flag(RECORD_SKIPPED, record.skipped_before != 0)
        | flag(RECORD_PUBLISHER, record.publisher.is_some())
        | flag(RECORD_TIMESTAMP, record.timestamp_micros.is_some()));
    body.u64(record.offset);
    body.u32(record.attempts);
    write_skip(body, record.skipped_before, record.skipped_reason);
    if let Some(publisher) = &record.publisher {
        body.str16(publisher)?;
    }
    if let Some(timestamp) = record.timestamp_micros {
        body.u64(timestamp);
    }
    body.bytes32(&record.payload)
}

fn read_change(body: &mut Reader<'_>) -> Result<CacheChange> {
    let flags = body.u8()?;
    if flags & !(CHANGE_VALUE | CHANGE_EXPIRES | CHANGE_SKIPPED) != 0 {
        return Err(Error::InvalidOperation("unknown cache change flags"));
    }
    let offset = body.u64()?;
    let expires_at_millis = when(flags & CHANGE_EXPIRES != 0, || body.u64())?;
    let (skipped_before, skipped_reason) = read_skip(flags & CHANGE_SKIPPED != 0, body)?;
    Ok(CacheChange {
        key: body.str32()?.to_owned(),
        value: when(flags & CHANGE_VALUE != 0, || body.bytes32())?,
        offset,
        expires_at_millis,
        skipped_before,
        skipped_reason,
    })
}

fn write_change(body: &mut Writer, change: &CacheChange) -> Result<()> {
    body.u8(flag(CHANGE_VALUE, change.value.is_some())
        | flag(CHANGE_EXPIRES, change.expires_at_millis.is_some())
        | flag(CHANGE_SKIPPED, change.skipped_before != 0));
    body.u64(change.offset);
    if let Some(expires_at) = change.expires_at_millis {
        body.u64(expires_at);
    }
    write_skip(body, change.skipped_before, change.skipped_reason);
    body.bytes32(change.key.as_bytes())?;
    match &change.value {
        Some(value) => body.bytes32(value),
        None => Ok(()),
    }
}

/// A skip that covers nothing is refused: it would read back as no skip.
fn read_skip(present: bool, body: &mut Reader<'_>) -> Result<(u64, Option<SkipReason>)> {
    if !present {
        return Ok((0, None));
    }
    let skipped = body.u64()?;
    if skipped == 0 {
        return Err(Error::InvalidOperation("a skip of no offsets"));
    }
    Ok((skipped, Some(SkipReason::from_code(body.u8()?))))
}

fn write_skip(body: &mut Writer, skipped: u64, reason: Option<SkipReason>) {
    if skipped != 0 {
        body.u64(skipped);
        // Not a removal, which a reader takes for offsets that held nothing.
        body.u8(reason.unwrap_or(SkipReason::Unknown).code());
    }
}

fn write_count(body: &mut Writer, count: usize) -> Result<()> {
    body.u32(u32::try_from(count).map_err(|_| Error::FrameTooLarge)?);
    Ok(())
}

fn unless_empty(text: &str) -> Option<String> {
    (!text.is_empty()).then(|| text.to_owned())
}

fn unless_zero(value: u64) -> Option<u64> {
    (value != 0).then_some(value)
}
