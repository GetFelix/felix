//! What a client asks for.

use bytes::Bytes;

use super::body::{Reader, Writer};
use super::{Head, Identity, open};
use crate::client::frame::Frame;
use crate::error::{Error, Result};

const CACHE_PUT: u8 = 0x10;
const CACHE_GET: u8 = 0x11;
const CACHE_DELETE: u8 = 0x12;
const COUNTER_ADD: u8 = 0x13;
const COUNTER_GET: u8 = 0x14;
const GROUP_POLL: u8 = 0x20;
const GROUP_ACK: u8 = 0x21;
const GROUP_NACK: u8 = 0x22;
const GROUP_EXTEND: u8 = 0x23;
const GROUP_DEAD_LETTER: u8 = 0x24;

const PUT_TTL: u8 = 0x01;
const PUT_IF_ABSENT: u8 = 0x02;
/// On a put and on a delete.
const IF_VERSION: u8 = 0x04;
const PUT_LEASE_TOKEN: u8 = 0x08;
const POLL_CONSUMER: u8 = 0x01;
const POLL_RECLAIM: u8 = 0x02;
const POLL_VISIBILITY: u8 = 0x04;
const NACK_DELAY: u8 = 0x01;
const NACK_ATTEMPTS: u8 = 0x02;
/// The expected identity follows the names. The same bit on every op that
/// allows one.
const IDENTITY: u8 = 0x80;

/// Room for a body's fixed fields and an identity.
const FIXED_HINT: usize = 128;

/// One request. Text is borrowed: from the caller to encode, from the frame
/// once decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpRequest<'a> {
    /// `cache_put`, and `cache_put_if` when it has a condition.
    CachePut {
        cache: CacheName<'a>,
        key: &'a str,
        value: Bytes,
        /// `None` and `Some(0)` are different requests, as they are in JSON.
        ttl_ms: Option<u64>,
        condition: Option<PutCondition>,
        /// Ask for a lease token if the write applies. Refused without a
        /// condition.
        lease_token: bool,
    },
    CacheGet {
        cache: CacheName<'a>,
        key: &'a str,
    },
    /// `cache_delete`, and `cache_delete_if` when it expects a version.
    CacheDelete {
        cache: CacheName<'a>,
        key: &'a str,
        expected: Option<ExpectedVersion>,
    },
    CounterAdd {
        cache: CacheName<'a>,
        key: &'a str,
        delta: i64,
    },
    CounterGet {
        cache: CacheName<'a>,
        key: &'a str,
    },
    GroupPoll {
        group: GroupName<'a>,
        max_records: u32,
        wait_ms: u64,
        consumer: Option<&'a str>,
        reclaim: bool,
        /// `None` is the broker's own visibility timeout.
        visibility_ms: Option<u64>,
    },
    GroupAck {
        group: GroupName<'a>,
        identity: Option<Identity>,
        offset: u64,
    },
    GroupNack {
        group: GroupName<'a>,
        identity: Option<Identity>,
        offset: u64,
        /// `None` is at once.
        delay_ms: Option<u64>,
        /// The delivery handed back. `None` is whichever one stands.
        attempts: Option<u32>,
    },
    GroupExtend {
        group: GroupName<'a>,
        identity: Option<Identity>,
        offset: u64,
        attempts: u32,
        extend_ms: u64,
    },
    GroupDeadLetter {
        group: GroupName<'a>,
        identity: Option<Identity>,
        offset: u64,
    },
}

/// The cache a request names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheName<'a> {
    pub tenant_id: &'a str,
    pub namespace: &'a str,
    pub cache: &'a str,
}

/// The consumer group a request names, on one shard of its stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupName<'a> {
    pub tenant_id: &'a str,
    pub namespace: &'a str,
    pub stream: &'a str,
    pub shard: u32,
    pub group: &'a str,
}

/// What a cache put requires of the key's current entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutCondition {
    /// The key has no live entry.
    Absent,
    Version(ExpectedVersion),
}

/// The version a conditional write expects, and the cache it was read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpectedVersion {
    pub version: u64,
    /// `None` is no check that the cache is the one the version came from.
    pub identity: Option<Identity>,
}

/// Encode a request into a full framed buffer (header included).
///
/// Fails if a name is over 65,535 bytes or a consumer over 255, and on a lease
/// token without a condition.
pub fn encode_op_request(request_id: u64, request: &OpRequest<'_>) -> Result<Bytes> {
    match request {
        OpRequest::CachePut {
            cache,
            key,
            value,
            ttl_ms,
            condition,
            lease_token,
        } => {
            if *lease_token && condition.is_none() {
                return Err(LEASE_TOKEN_ALONE);
            }
            let expected = match condition {
                Some(PutCondition::Version(expected)) => Some(expected),
                Some(PutCondition::Absent) | None => None,
            };
            let flags = flag(PUT_TTL, ttl_ms.is_some())
                | flag(
                    PUT_IF_ABSENT,
                    matches!(condition, Some(PutCondition::Absent)),
                )
                | expected_flags(expected)
                | flag(PUT_LEASE_TOKEN, *lease_token);
            let hint = cache.len() + key.len() + value.len();
            let mut body = Writer::new(CACHE_PUT, flags, request_id, FIXED_HINT + hint);
            cache.write(&mut body)?;
            write_identity(&mut body, expected.and_then(|e| e.identity.as_ref()));
            if let Some(ttl_ms) = ttl_ms {
                body.u64(*ttl_ms);
            }
            if let Some(expected) = expected {
                body.u64(expected.version);
            }
            body.bytes32(key.as_bytes())?;
            body.raw(value);
            body.finish()
        }
        OpRequest::CacheGet { cache, key } => {
            encode_key_op(CACHE_GET, 0, request_id, cache, key, |_| {})
        }
        OpRequest::CacheDelete {
            cache,
            key,
            expected,
        } => {
            let expected = expected.as_ref();
            let flags = expected_flags(expected);
            encode_key_op(CACHE_DELETE, flags, request_id, cache, key, |body| {
                if let Some(expected) = expected {
                    write_identity(body, expected.identity.as_ref());
                    body.u64(expected.version);
                }
            })
        }
        OpRequest::CounterAdd { cache, key, delta } => {
            encode_key_op(COUNTER_ADD, 0, request_id, cache, key, |body| {
                body.i64(*delta);
            })
        }
        OpRequest::CounterGet { cache, key } => {
            encode_key_op(COUNTER_GET, 0, request_id, cache, key, |_| {})
        }
        OpRequest::GroupPoll {
            group,
            max_records,
            wait_ms,
            consumer,
            reclaim,
            visibility_ms,
        } => {
            let flags = flag(POLL_CONSUMER, consumer.is_some())
                | flag(POLL_RECLAIM, *reclaim)
                | flag(POLL_VISIBILITY, visibility_ms.is_some());
            let hint = group.len() + consumer.map_or(0, str::len);
            let mut body = Writer::new(GROUP_POLL, flags, request_id, FIXED_HINT + hint);
            group.write(&mut body)?;
            body.u32(*max_records);
            body.u64(*wait_ms);
            if let Some(consumer) = consumer {
                body.str8(consumer)?;
            }
            if let Some(visibility_ms) = visibility_ms {
                body.u64(*visibility_ms);
            }
            body.finish()
        }
        OpRequest::GroupAck {
            group,
            identity,
            offset,
        } => encode_settle(GROUP_ACK, 0, request_id, group, identity, *offset, |_| {}),
        OpRequest::GroupNack {
            group,
            identity,
            offset,
            delay_ms,
            attempts,
        } => {
            let flags =
                flag(NACK_DELAY, delay_ms.is_some()) | flag(NACK_ATTEMPTS, attempts.is_some());
            encode_settle(
                GROUP_NACK,
                flags,
                request_id,
                group,
                identity,
                *offset,
                |body| {
                    if let Some(delay_ms) = delay_ms {
                        body.u64(*delay_ms);
                    }
                    if let Some(attempts) = attempts {
                        body.u32(*attempts);
                    }
                },
            )
        }
        OpRequest::GroupExtend {
            group,
            identity,
            offset,
            attempts,
            extend_ms,
        } => encode_settle(
            GROUP_EXTEND,
            0,
            request_id,
            group,
            identity,
            *offset,
            |body| {
                body.u32(*attempts);
                body.u64(*extend_ms);
            },
        ),
        OpRequest::GroupDeadLetter {
            group,
            identity,
            offset,
        } => encode_settle(
            GROUP_DEAD_LETTER,
            0,
            request_id,
            group,
            identity,
            *offset,
            |_| {},
        ),
    }
}

/// Decode a request frame into its request id and what it asks for.
///
/// An answer's op is as unknown here as one no version has.
pub fn decode_op_request(frame: &Frame) -> Result<(u64, OpRequest<'_>)> {
    let (head, mut body) = open(frame)?;
    let request = match head.op {
        CACHE_PUT => decode_put(&head, body)?,
        CACHE_GET => {
            head.allow(0)?;
            OpRequest::CacheGet {
                cache: CacheName::read(&mut body)?,
                key: body.rest_str()?,
            }
        }
        CACHE_DELETE => {
            head.allow(IF_VERSION | IDENTITY)?;
            let cache = CacheName::read(&mut body)?;
            let identity = read_version_identity(&head, &mut body)?;
            let expected = if head.has(IF_VERSION) {
                Some(ExpectedVersion {
                    version: body.u64()?,
                    identity,
                })
            } else {
                None
            };
            OpRequest::CacheDelete {
                cache,
                key: body.rest_str()?,
                expected,
            }
        }
        COUNTER_ADD => {
            head.allow(0)?;
            OpRequest::CounterAdd {
                cache: CacheName::read(&mut body)?,
                delta: body.i64()?,
                key: body.rest_str()?,
            }
        }
        COUNTER_GET => {
            head.allow(0)?;
            OpRequest::CounterGet {
                cache: CacheName::read(&mut body)?,
                key: body.rest_str()?,
            }
        }
        GROUP_POLL => {
            head.allow(POLL_CONSUMER | POLL_RECLAIM | POLL_VISIBILITY)?;
            let request = OpRequest::GroupPoll {
                group: GroupName::read(&mut body)?,
                max_records: body.u32()?,
                wait_ms: body.u64()?,
                consumer: when(head.has(POLL_CONSUMER), || body.str8())?,
                reclaim: head.has(POLL_RECLAIM),
                visibility_ms: when(head.has(POLL_VISIBILITY), || body.u64())?,
            };
            body.finish()?;
            request
        }
        GROUP_ACK => {
            head.allow(IDENTITY)?;
            let request = OpRequest::GroupAck {
                group: GroupName::read(&mut body)?,
                identity: when(head.has(IDENTITY), || body.identity())?,
                offset: body.u64()?,
            };
            body.finish()?;
            request
        }
        GROUP_NACK => {
            head.allow(NACK_DELAY | NACK_ATTEMPTS | IDENTITY)?;
            let request = OpRequest::GroupNack {
                group: GroupName::read(&mut body)?,
                identity: when(head.has(IDENTITY), || body.identity())?,
                offset: body.u64()?,
                delay_ms: when(head.has(NACK_DELAY), || body.u64())?,
                attempts: when(head.has(NACK_ATTEMPTS), || body.u32())?,
            };
            body.finish()?;
            request
        }
        GROUP_EXTEND => {
            head.allow(IDENTITY)?;
            let request = OpRequest::GroupExtend {
                group: GroupName::read(&mut body)?,
                identity: when(head.has(IDENTITY), || body.identity())?,
                offset: body.u64()?,
                attempts: body.u32()?,
                extend_ms: body.u64()?,
            };
            body.finish()?;
            request
        }
        GROUP_DEAD_LETTER => {
            head.allow(IDENTITY)?;
            let request = OpRequest::GroupDeadLetter {
                group: GroupName::read(&mut body)?,
                identity: when(head.has(IDENTITY), || body.identity())?,
                offset: body.u64()?,
            };
            body.finish()?;
            request
        }
        op => return Err(Error::UnknownOperation(op)),
    };
    Ok((head.request_id, request))
}

const LEASE_TOKEN_ALONE: Error = Error::InvalidOperation("a lease token needs a condition");

fn decode_put<'a>(head: &Head, mut body: Reader<'a>) -> Result<OpRequest<'a>> {
    head.allow(PUT_TTL | PUT_IF_ABSENT | IF_VERSION | PUT_LEASE_TOKEN | IDENTITY)?;
    if head.has(PUT_IF_ABSENT) && head.has(IF_VERSION) {
        return Err(Error::InvalidOperation("a put has two conditions"));
    }
    let lease_token = head.has(PUT_LEASE_TOKEN);
    if lease_token && !head.has(PUT_IF_ABSENT | IF_VERSION) {
        return Err(LEASE_TOKEN_ALONE);
    }
    let cache = CacheName::read(&mut body)?;
    let identity = read_version_identity(head, &mut body)?;
    let ttl_ms = when(head.has(PUT_TTL), || body.u64())?;
    let condition = if head.has(IF_VERSION) {
        Some(PutCondition::Version(ExpectedVersion {
            version: body.u64()?,
            identity,
        }))
    } else {
        head.has(PUT_IF_ABSENT).then_some(PutCondition::Absent)
    };
    Ok(OpRequest::CachePut {
        cache,
        key: body.str32()?,
        value: body.rest_bytes(),
        ttl_ms,
        condition,
        lease_token,
    })
}

/// The identity of a conditional cache write, which only a version can have:
/// the identity says which cache the version was read from.
fn read_version_identity(head: &Head, body: &mut Reader<'_>) -> Result<Option<Identity>> {
    if head.has(IDENTITY) && !head.has(IF_VERSION) {
        return Err(Error::InvalidOperation("an identity needs a version"));
    }
    when(head.has(IDENTITY), || body.identity())
}

/// A request whose body is a cache's names, `fields`, and the key to the end.
fn encode_key_op(
    op: u8,
    flags: u8,
    request_id: u64,
    cache: &CacheName<'_>,
    key: &str,
    fields: impl FnOnce(&mut Writer),
) -> Result<Bytes> {
    let hint = FIXED_HINT + cache.len() + key.len();
    let mut body = Writer::new(op, flags, request_id, hint);
    cache.write(&mut body)?;
    fields(&mut body);
    body.raw(key.as_bytes());
    body.finish()
}

/// A request whose body is a group's names, the expected identity, the
/// record's offset, and `fields`.
fn encode_settle(
    op: u8,
    flags: u8,
    request_id: u64,
    group: &GroupName<'_>,
    identity: &Option<Identity>,
    offset: u64,
    fields: impl FnOnce(&mut Writer),
) -> Result<Bytes> {
    let flags = flags | flag(IDENTITY, identity.is_some());
    let mut body = Writer::new(op, flags, request_id, FIXED_HINT + group.len());
    group.write(&mut body)?;
    write_identity(&mut body, identity.as_ref());
    body.u64(offset);
    fields(&mut body);
    body.finish()
}

fn write_identity(body: &mut Writer, identity: Option<&Identity>) {
    if let Some(identity) = identity {
        body.identity(identity);
    }
}

fn expected_flags(expected: Option<&ExpectedVersion>) -> u8 {
    flag(IF_VERSION, expected.is_some())
        | flag(IDENTITY, expected.is_some_and(|e| e.identity.is_some()))
}

impl<'a> CacheName<'a> {
    fn read(body: &mut Reader<'a>) -> Result<Self> {
        Ok(Self {
            tenant_id: body.str16()?,
            namespace: body.str16()?,
            cache: body.str16()?,
        })
    }

    fn write(&self, body: &mut Writer) -> Result<()> {
        body.str16(self.tenant_id)?;
        body.str16(self.namespace)?;
        body.str16(self.cache)
    }

    fn len(&self) -> usize {
        self.tenant_id.len() + self.namespace.len() + self.cache.len()
    }
}

impl<'a> GroupName<'a> {
    fn read(body: &mut Reader<'a>) -> Result<Self> {
        Ok(Self {
            tenant_id: body.str16()?,
            namespace: body.str16()?,
            stream: body.str16()?,
            shard: body.u32()?,
            group: body.str16()?,
        })
    }

    fn write(&self, body: &mut Writer) -> Result<()> {
        body.str16(self.tenant_id)?;
        body.str16(self.namespace)?;
        body.str16(self.stream)?;
        body.u32(self.shard);
        body.str16(self.group)
    }

    fn len(&self) -> usize {
        self.tenant_id.len() + self.namespace.len() + self.stream.len() + self.group.len()
    }
}

/// `bit` if `set`.
pub(super) fn flag(bit: u8, set: bool) -> u8 {
    if set { bit } else { 0 }
}

/// Read a field that is there only when its flag is set.
pub(super) fn when<T>(present: bool, read: impl FnOnce() -> Result<T>) -> Result<Option<T>> {
    present.then(read).transpose()
}
