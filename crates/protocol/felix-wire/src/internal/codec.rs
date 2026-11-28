//! The byte layout of every internal body: `InternalMessage::encode` and
//! `decode`, and the length-checked primitives they are built from.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use super::replicate::GenerationStart;
use super::replicate::{
    ProducerMark, any_block, put_blocks, put_marks, take_blocks, take_marks, writers_well_formed,
};
use super::{
    AckMode, CacheOpKind, ErrorCode, Fence, FenceAttestation, FenceElection, FenceOk,
    ForwardCacheCondition, ForwardCacheError, ForwardCacheOk, ForwardCacheOp, ForwardCacheOutcome,
    ForwardLease, ForwardProducer, ForwardPublish, ForwardPublishError, ForwardPublishOk, Hello,
    HelloOk, InternalHeader, InternalMessage, Kind, LeaseForwardCacheOk, MAX_BATCH_PAYLOADS,
    MAX_BODY_BYTES, MAX_CREDENTIAL_BYTES, MAX_ENVELOPE_BYTES, MAX_IDENT_BYTES,
    MAX_INNER_BODY_BYTES, MAX_SET_MEMBERS, MAX_SET_NODE_BYTES, NotLeader, PeerCapabilities, Ping,
    Pong, PreVote, PreVoteAnswer, PreVoteRefusal, RaftAnswer, RaftCall, RefusalReason, ReplicaLog,
    ReplicaSetView, ReplicateBootstrap, ReplicateError, ReplicateFetch, ReplicateOk,
    ReplicateRebuild, ReplicateRecords, SetMember, ShardRef,
};
use super::{ClientCertified, MAX_CLIENT_CERTS, MAX_CLIENT_CHAIN_BYTES, RaftLayouts};
use super::{FROM_COPY_BYTES, FromCopy, SealAck, SealAckOk, SealFence, SealFenceOk, SealStarts};
use crate::error::{Error, Result};

/// Every payload is a 4-byte length prefix plus its bytes, so a body can never
/// hold more payloads than it has 4-byte groups left.
const LEN_PREFIX: usize = 4;

/// The most generations one labelled batch names: as many as a log's history
/// keeps.
const MAX_GENERATIONS: usize = 512;

/// One envelope: correlation id, the stamped value, the inner kind.
const ENVELOPE_BYTES: usize = 18;

/// Header plus both envelopes, reserved in front of every encoded body.
const PREFIX: usize = InternalHeader::LEN + MAX_ENVELOPE_BYTES as usize;

fn put_envelope(mut buf: &mut [u8], correlation_id: u64, value: u64, kind: Kind) {
    buf.put_u64(correlation_id);
    buf.put_u64(value);
    buf.put_u16(kind as u16);
}

/// A frame in two pieces, the bytes in front of its body and then the body,
/// so a large body can be written without copying it into the frame.
/// Concatenated they are exactly [`InternalMessage::encode`]'s bytes.
#[derive(Debug, Clone)]
pub struct EncodedFrame {
    head: Bytes,
    body: Bytes,
}

impl EncodedFrame {
    /// The frame's length on the wire.
    pub fn len(&self) -> usize {
        self.head.len() + self.body.len()
    }

    /// Whether the frame has no bytes; never true for an encoded frame.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The pieces in wire order. The second is empty for a frame with no
    /// borrowed body.
    pub fn into_chunks(self) -> [Bytes; 2] {
        [self.head, self.body]
    }
}

impl InternalMessage {
    /// [`Self::encode`], except that a Raft body is referenced rather than
    /// copied in behind the header.
    pub fn encode_frame(&self) -> Result<EncodedFrame> {
        if let Self::Raft(RaftCall {
            correlation_id,
            body,
        })
        | Self::RaftAnswer(RaftAnswer {
            correlation_id,
            body,
        }) = self
        {
            // The layout `encode` writes for these kinds: no envelope, the
            // correlation id, then the body.
            let length = 8 + body.len();
            if length > body_limit(false) {
                return Err(Error::FrameTooLarge);
            }
            let mut head = BytesMut::with_capacity(InternalHeader::LEN + 8);
            InternalHeader {
                kind: self.kind(),
                length: length as u32,
            }
            .encode(&mut head);
            head.put_u64(*correlation_id);
            return Ok(EncodedFrame {
                head: head.freeze(),
                body: body.clone(),
            });
        }
        Ok(EncodedFrame {
            head: self.encode()?,
            body: Bytes::new(),
        })
    }

    /// Encode a complete frame: header then body.
    pub fn encode(&self) -> Result<Bytes> {
        if let Self::FromCopy(m) = self {
            return encode_from_copy(m);
        }
        if let Self::ClientCertified(m) = self {
            return encode_client_certified(m);
        }
        // Room for the header and both envelopes goes in front, so wrapping a
        // batch writes a few bytes instead of copying its body. The unused
        // front is advanced past at the end.
        let mut body = BytesMut::new();
        body.put_bytes(0, PREFIX);
        // Set by the records arm, so the common frame pays one test of an
        // `Option` and not a second match on the message.
        let mut set_generation = None;
        match self {
            Self::ForwardPublish(m) => {
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.shard.tenant_id)?;
                put_str(&mut body, &m.shard.namespace)?;
                put_str(&mut body, &m.shard.stream)?;
                body.put_u32(m.shard.shard);
                body.put_u64(m.shard.generation);
                body.put_u8(m.ack as u8);
                if m.payloads.len() > MAX_BATCH_PAYLOADS {
                    return Err(Error::FrameTooLarge);
                }
                body.put_u32(m.payloads.len() as u32);
                for payload in &m.payloads {
                    body.put_u32(u32::try_from(payload.len()).map_err(|_| Error::FrameTooLarge)?);
                    body.extend_from_slice(payload);
                }
                // Last, and only on the authorized kind: the legacy layout in
                // front of it is frozen.
                let blocks = matches!(
                    self.kind(),
                    Kind::HeaderedForwardPublish | Kind::SequencedForwardPublish
                );
                let plain_sequenced = self.kind() == Kind::PlainSequencedForwardPublish;
                let per_record = self.kind() == Kind::RecordSequencedForwardPublish;
                if !m.credential.is_empty() || blocks || plain_sequenced || per_record {
                    put_credential(&mut body, &m.credential)?;
                }
                if per_record {
                    match m.headers.as_deref().filter(|headers| any_block(headers)) {
                        Some(headers) if headers.len() != m.payloads.len() => {
                            return Err(Error::InvalidRecordHeaders(
                                "headers count differs from payloads",
                            ));
                        }
                        Some(headers) => {
                            body.put_u8(1);
                            put_blocks(&mut body, headers);
                        }
                        None => body.put_u8(0),
                    }
                }
                if blocks {
                    let headers = m.headers.as_deref().unwrap_or_default();
                    if headers.len() != m.payloads.len() {
                        return Err(Error::InvalidRecordHeaders(
                            "headers count differs from payloads",
                        ));
                    }
                    // The decoder refuses a section with no block. `kind`
                    // never picks these kinds for such a batch.
                    if !any_block(headers) {
                        return Err(Error::InvalidRecordHeaders(
                            "a headered forward carries no block",
                        ));
                    }
                    put_blocks(&mut body, headers);
                }
                if let Some(producer) = m.producer {
                    body.put_u64(producer.producer_id);
                    body.put_u64(producer.sequence);
                }
            }
            Self::ForwardPublishOk(m) => {
                body.put_u64(m.correlation_id);
                body.put_u64(m.first_offset);
                body.put_u64(m.last_offset);
            }
            Self::ForwardPublishError(m) => {
                body.put_u64(m.correlation_id);
                body.put_u16(m.code as u16);
                put_str(&mut body, &m.detail)?;
            }
            Self::NotLeader(m) => {
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.node_id)?;
                put_str(&mut body, &m.advertise_addr)?;
                body.put_u64(m.generation);
            }
            Self::Hello(m) => {
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.node_id)?;
                if let Some(capabilities) = m.capabilities {
                    body.put_u64(capabilities.bits());
                }
            }
            Self::HelloOk(m) => {
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.node_id)?;
                if let Some(capabilities) = m.capabilities {
                    body.put_u64(capabilities.bits());
                }
                let carries_identity = m
                    .capabilities
                    .is_some_and(|c| c.contains(PeerCapabilities::STORAGE_IDENTITY));
                // The bit is what tells the decoder the bytes are there, so
                // the two must agree or the frame would not read back.
                match (carries_identity, m.identity) {
                    (true, Some(identity)) => body.put_slice(&identity),
                    (false, None) => {}
                    _ => return Err(Error::Incomplete),
                }
                let carries_incarnation = m
                    .capabilities
                    .is_some_and(|c| c.contains(PeerCapabilities::NODE_INCARNATION));
                match (carries_incarnation, m.incarnation) {
                    (true, Some(incarnation)) => {
                        body.put_u8(1);
                        body.put_u64(incarnation);
                    }
                    (true, None) => body.put_u8(0),
                    (false, None) => {}
                    (false, Some(_)) => return Err(Error::Incomplete),
                }
                let carries_layouts = m
                    .capabilities
                    .is_some_and(|c| c.contains(PeerCapabilities::RAFT_LAYOUTS));
                match (carries_layouts, m.raft_layouts) {
                    (true, Some(layouts)) => {
                        body.put_u8(layouts.lowest());
                        body.put_u8(layouts.highest());
                    }
                    (false, None) => {}
                    _ => return Err(Error::Incomplete),
                }
            }
            Self::Fence(m) => {
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.shard.tenant_id)?;
                put_str(&mut body, &m.shard.namespace)?;
                put_str(&mut body, &m.shard.stream)?;
                body.put_u32(m.shard.shard);
                body.put_u64(m.shard.generation);
                body.put_u8(m.log as u8);
                if let Some(election) = &m.election {
                    election.check()?;
                    body.put_u8(u8::from(election.candidate));
                    put_set(&mut body, &election.set);
                    match &election.leaving {
                        Some(leaving) => {
                            body.put_u8(1);
                            put_set(&mut body, leaving);
                        }
                        None => body.put_u8(0),
                    }
                    if !election.earlier.is_empty() {
                        body.put_u16(election.earlier.len() as u16);
                        for earlier in &election.earlier {
                            put_set(&mut body, earlier);
                        }
                    }
                }
            }
            Self::PreVote(m) => {
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.shard.tenant_id)?;
                put_str(&mut body, &m.shard.namespace)?;
                put_str(&mut body, &m.shard.stream)?;
                body.put_u32(m.shard.shard);
                body.put_u64(m.shard.generation);
                body.put_u8(m.log as u8);
                body.put_u64(m.last_generation);
                body.put_u64(m.log_end);
                body.put_u64(m.set_generation);
            }
            Self::PreVoteAnswer(m) => {
                body.put_u64(m.correlation_id);
                match m.refusal {
                    None => body.put_slice(&[1, 0]),
                    Some(reason) => body.put_slice(&[0, reason as u8]),
                }
            }
            Self::ReplicateFetch(m) => {
                // The stamped kind reads back as headered, so any other
                // combination would decode as a different fetch.
                if m.writers && !(m.labelled && m.timed && m.headers) {
                    return Err(Error::InvalidRecordHeaders(
                        "a fetch asking for writers must ask for headers",
                    ));
                }
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.shard.tenant_id)?;
                put_str(&mut body, &m.shard.namespace)?;
                put_str(&mut body, &m.shard.stream)?;
                body.put_u32(m.shard.shard);
                body.put_u64(m.shard.generation);
                body.put_u8(m.log as u8);
                body.put_u64(m.from_offset);
                body.put_u32(m.max_bytes);
                // `labelled` is the kind, not the body.
            }
            Self::Ping(Ping { correlation_id }) | Self::Pong(Pong { correlation_id }) => {
                body.put_u64(*correlation_id);
            }
            Self::SealFence(m) => {
                // The seal's fence is a promotion's, never an election's.
                if m.fence.election.is_some() {
                    return Err(Error::Incomplete);
                }
                body.put_u64(m.fence.correlation_id);
                put_str(&mut body, &m.fence.shard.tenant_id)?;
                put_str(&mut body, &m.fence.shard.namespace)?;
                put_str(&mut body, &m.fence.shard.stream)?;
                body.put_u32(m.fence.shard.shard);
                body.put_u64(m.fence.shard.generation);
                body.put_u8(m.fence.log as u8);
                body.put_slice(&m.sealer);
            }
            Self::SealFenceOk(m) => {
                if m.ok.attestation.is_some() {
                    return Err(Error::Incomplete);
                }
                body.put_u64(m.ok.correlation_id);
                body.put_u64(m.ok.log_end);
                body.put_u64(m.ok.commit_offset);
                body.put_u64(m.ok.last_generation);
                body.put_u8(u8::from(m.ok.kept_ballot));
                body.put_u64(m.starts.log);
                body.put_u64(m.starts.dead_letters);
                body.put_u64(m.starts.cursors);
            }
            Self::SealAck(m) => {
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.shard.tenant_id)?;
                put_str(&mut body, &m.shard.namespace)?;
                put_str(&mut body, &m.shard.stream)?;
                body.put_u32(m.shard.shard);
                body.put_u64(m.shard.generation);
                body.put_slice(&m.sealer);
                body.put_u64(m.offset);
                body.put_u64(m.timestamp_micros);
                body.extend_from_slice(&m.payload);
            }
            Self::SealAckOk(m) => {
                body.put_u64(m.correlation_id);
                body.put_slice(&m.copy);
            }
            Self::FromCopy(_) | Self::ClientCertified(_) => {
                unreachable!("encoded before the body")
            }
            Self::Raft(RaftCall {
                correlation_id,
                body: raft,
            })
            | Self::RaftAnswer(RaftAnswer {
                correlation_id,
                body: raft,
            }) => {
                body.put_u64(*correlation_id);
                body.extend_from_slice(raft);
            }
            Self::FenceOk(m) => {
                body.put_u64(m.correlation_id);
                body.put_u64(m.log_end);
                body.put_u64(m.commit_offset);
                body.put_u64(m.last_generation);
                // Without an attestation, `kept_ballot` is the kind, not the body.
                if let Some(attestation) = m.attestation {
                    body.put_u64(attestation.kept_from);
                    body.put_u8(
                        u8::from(attestation.trusted)
                            | (u8::from(m.kept_ballot) << 1)
                            | (u8::from(attestation.by_record) << 2),
                    );
                }
            }
            Self::ReplicateRecords(m)
            | Self::ReplicateCacheRecords(m)
            | Self::ReplicateGroupRecords(m)
            | Self::ReplicateDeadLetterRecords(m)
            | Self::ReplicateCounterRecords(m)
            | Self::ReplicateMarkedRecords(m) => {
                set_generation = m.set_generation;
                // Blocks ride only the headered kind. Sending the batch as
                // another would store its records without them.
                if m.headers.as_deref().is_some_and(any_block)
                    && !matches!(
                        self.kind(),
                        Kind::ReplicateHeaderedRecords | Kind::ReplicateStampedRecords
                    )
                {
                    return Err(Error::InvalidRecordHeaders(
                        "headers need generations and times",
                    ));
                }
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.shard.tenant_id)?;
                put_str(&mut body, &m.shard.namespace)?;
                put_str(&mut body, &m.shard.stream)?;
                body.put_u32(m.shard.shard);
                body.put_u64(m.shard.generation);
                body.put_u64(m.first_offset);
                body.put_u64(m.checksum);
                if m.payloads.len() > MAX_BATCH_PAYLOADS {
                    return Err(Error::FrameTooLarge);
                }
                body.put_u32(m.payloads.len() as u32);
                for payload in &m.payloads {
                    body.put_u32(u32::try_from(payload.len()).map_err(|_| Error::FrameTooLarge)?);
                    body.extend_from_slice(payload);
                }
                // Only the marked, committed and labelled kinds have the
                // section, and it has one mark per record however many are
                // unmarked; the other kinds' layout is frozen and cannot carry
                // any.
                let labelled = m.generations.as_deref();
                if matches!(self, Self::ReplicateMarkedRecords(_))
                    || m.commit_offset.is_some()
                    || labelled.is_some()
                    || !m.publishers.is_empty()
                {
                    let mut marks = m.marks.clone();
                    marks.resize(m.payloads.len(), ProducerMark::None);
                    put_marks(&mut body, &marks, &m.publishers);
                } else {
                    debug_assert!(
                        m.marks.iter().all(|mark| *mark == ProducerMark::None),
                        "producer marks travel only as ReplicateMarkedRecords",
                    );
                }
                if m.commit_offset.is_some() || labelled.is_some() {
                    let log = match self {
                        Self::ReplicateCacheRecords(_) => ReplicaLog::Cache,
                        Self::ReplicateGroupRecords(_) => ReplicaLog::GroupCursors,
                        Self::ReplicateDeadLetterRecords(_) => ReplicaLog::GroupDeadLetters,
                        Self::ReplicateCounterRecords(_) => ReplicaLog::Counters,
                        _ => ReplicaLog::Stream,
                    };
                    body.put_u8(log as u8);
                    match labelled {
                        Some(generations) => {
                            body.put_u8(u8::from(m.commit_offset.is_some()));
                            body.put_u64(m.commit_offset.unwrap_or(0));
                            if generations.len() > MAX_GENERATIONS {
                                return Err(Error::FrameTooLarge);
                            }
                            body.put_u32(generations.len() as u32);
                            for start in generations {
                                body.put_u64(start.generation);
                                body.put_u64(start.start_offset);
                            }
                        }
                        None => body.put_u64(m.commit_offset.unwrap_or(0)),
                    }
                }
                let stamped = self.kind() == Kind::ReplicateStampedRecords;
                if stamped && (m.generations.is_none() || m.times.is_none()) {
                    return Err(Error::InvalidRecordHeaders(
                        "writers need generations and times",
                    ));
                }
                let headered = stamped || self.kind() == Kind::ReplicateHeaderedRecords;
                if headered || self.kind() == Kind::ReplicateTimedRecords {
                    let times = m.times.as_deref().unwrap_or_default();
                    debug_assert_eq!(times.len(), m.payloads.len(), "one time per record");
                    for index in 0..m.payloads.len() {
                        body.put_u64(times.get(index).copied().unwrap_or(0));
                    }
                }
                if headered {
                    let none;
                    let headers = match m.headers.as_deref() {
                        Some(headers) => headers,
                        None if stamped => {
                            none = vec![None; m.payloads.len()];
                            &none
                        }
                        None => &[],
                    };
                    if headers.len() != m.payloads.len() {
                        return Err(Error::InvalidRecordHeaders(
                            "headers count differs from payloads",
                        ));
                    }
                    put_blocks(&mut body, headers);
                }
                if stamped {
                    let writers = m.writers.as_deref().unwrap_or_default();
                    if writers.len() > MAX_GENERATIONS
                        || !writers_well_formed(m.first_offset, m.payloads.len(), writers)
                    {
                        return Err(Error::InvalidRecordHeaders("writers are malformed"));
                    }
                    body.put_u32(writers.len() as u32);
                    for run in writers {
                        body.put_u64(run.generation);
                        body.put_u64(run.start_offset);
                    }
                }
            }
            Self::ReplicateOk(m) => {
                body.put_u64(m.correlation_id);
                body.put_u64(m.durable_offset);
            }
            Self::ReplicateError(m) => {
                body.put_u64(m.correlation_id);
                body.put_u16(m.code as u16);
                body.put_u64(m.expected_offset);
                put_str(&mut body, &m.detail)?;
                if let Some(reason) = &m.reason {
                    put_refusal_reason(&mut body, reason)?;
                }
            }
            Self::ReplicateBootstrap(m)
            | Self::ReplicateCacheBootstrap(m)
            | Self::ReplicateGroupBootstrap(m)
            | Self::ReplicateDeadLetterBootstrap(m)
            | Self::ReplicateCounterBootstrap(m) => {
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.shard.tenant_id)?;
                put_str(&mut body, &m.shard.namespace)?;
                put_str(&mut body, &m.shard.stream)?;
                body.put_u32(m.shard.shard);
                body.put_u64(m.shard.generation);
                body.put_u64(m.base_offset);
            }
            Self::ReplicateRebuild(m) => {
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.shard.tenant_id)?;
                put_str(&mut body, &m.shard.namespace)?;
                put_str(&mut body, &m.shard.stream)?;
                body.put_u32(m.shard.shard);
                body.put_u64(m.shard.generation);
                body.put_u8(m.log as u8);
                body.put_u64(m.base_offset);
            }
            Self::ForwardCacheOp(m) | Self::LeaseForwardCacheOp(m) => {
                // A lease op always has the conditional layout.
                let condition = match self {
                    Self::LeaseForwardCacheOp(_) => {
                        Some(m.condition.unwrap_or(ForwardCacheCondition::Unconditional))
                    }
                    _ => m.condition,
                };
                body.put_u64(m.correlation_id);
                put_str(&mut body, &m.shard.tenant_id)?;
                put_str(&mut body, &m.shard.namespace)?;
                put_str(&mut body, &m.shard.stream)?;
                body.put_u32(m.shard.shard);
                body.put_u64(m.shard.generation);
                body.put_u8(m.op as u8);
                put_str(&mut body, &m.key)?;
                body.put_u64(m.ttl_ms);
                body.put_u32(u32::try_from(m.value.len()).map_err(|_| Error::FrameTooLarge)?);
                body.extend_from_slice(&m.value);
                match condition {
                    // The conditional kind always has a credential slot; an
                    // empty one is what a broker without auth forwards.
                    Some(condition) => {
                        if m.credential.is_empty() {
                            body.put_u32(0);
                        } else {
                            put_credential(&mut body, &m.credential)?;
                        }
                        match condition {
                            ForwardCacheCondition::Unconditional => body.put_u8(0),
                            ForwardCacheCondition::Absent => body.put_u8(1),
                            ForwardCacheCondition::Version(version) => {
                                body.put_u8(2);
                                body.put_u64(version);
                            }
                        }
                    }
                    None if !m.credential.is_empty() => {
                        put_credential(&mut body, &m.credential)?;
                    }
                    None => {}
                }
            }
            Self::ForwardCacheOk(m) => {
                body.put_u64(m.correlation_id);
                if let Some(outcome) = m.outcome {
                    body.put_u8(u8::from(outcome.applied));
                    match outcome.version {
                        Some(version) => {
                            body.put_u8(1);
                            body.put_u64(version);
                        }
                        None => body.put_u8(0),
                    }
                }
                // A presence byte rather than a zero length, so an empty stored
                // value stays distinguishable from a miss.
                match &m.value {
                    Some(value) => {
                        body.put_u8(1);
                        body.put_u32(u32::try_from(value.len()).map_err(|_| Error::FrameTooLarge)?);
                        body.extend_from_slice(value);
                    }
                    None => body.put_u8(0),
                }
            }
            Self::ForwardCacheError(m) => {
                body.put_u64(m.correlation_id);
                body.put_u16(m.code as u16);
                put_str(&mut body, &m.detail)?;
            }
            Self::LeaseForwardCacheOk(m) => {
                body.put_u64(m.correlation_id);
                body.put_u8(u8::from(m.outcome.applied));
                match m.outcome.version {
                    Some(version) => {
                        body.put_u8(1);
                        body.put_u64(version);
                    }
                    None => body.put_u8(0),
                }
                match &m.lease {
                    ForwardLease::NotMinted => body.put_u8(0),
                    ForwardLease::Minted { token, expires_at } => {
                        body.put_u8(1);
                        put_credential(&mut body, token)?;
                        body.put_u64(*expires_at);
                    }
                    ForwardLease::Refused(detail) => {
                        body.put_u8(2);
                        put_str(&mut body, detail)?;
                    }
                }
            }
        }

        let incarnation = self.incarnated_shard().and_then(|shard| shard.incarnation);
        let inner_len = body.len() - PREFIX;
        if inner_len > body_limit(incarnation.is_some() || set_generation.is_some()) {
            return Err(Error::FrameTooLarge);
        }

        let mut start = PREFIX;
        let mut kind = self.kind();
        if let Some(incarnation) = incarnation {
            start -= ENVELOPE_BYTES;
            put_envelope(&mut body[start..], self.correlation_id(), incarnation, kind);
            kind = Kind::Incarnated;
        }
        // Outermost, so a stamped batch for an incarnated stream is a stamp
        // around the incarnation.
        if let Some(set_generation) = set_generation {
            start -= ENVELOPE_BYTES;
            put_envelope(
                &mut body[start..],
                self.correlation_id(),
                set_generation,
                kind,
            );
            kind = Kind::SetStamped;
        }
        let length = (body.len() - start) as u32;
        start -= InternalHeader::LEN;
        let mut header = BytesMut::with_capacity(InternalHeader::LEN);
        InternalHeader { kind, length }.encode(&mut header);
        body[start..start + InternalHeader::LEN].copy_from_slice(&header);
        body.advance(start);
        Ok(body.freeze())
    }

    /// Decode a complete frame.
    ///
    /// Every peer-provided length is checked against what remains before it is
    /// used to size anything. A broker is authenticated, not assumed correct.
    pub fn decode(buf: Bytes) -> Result<Self> {
        let header = InternalHeader::decode(&buf)?;
        let body = buf.slice(InternalHeader::LEN..);
        if body.len() != header.length as usize {
            return Err(Error::Incomplete);
        }
        Self::decode_body(header.kind, body)
    }

    /// Decode one body of `kind`. An envelope's inner body is a slice of the
    /// same buffer, so unwrapping it copies nothing.
    fn decode_body(kind: Kind, mut body: Bytes) -> Result<Self> {
        match kind {
            Kind::Incarnated => {
                let correlation_id = take_u64(&mut body)?;
                let incarnation = take_u64(&mut body)?;
                let kind = Kind::from_u16(take_u16(&mut body)?)?;
                // One incarnation envelope, never two, and a set stamp goes
                // around it, not inside.
                if kind == Kind::Incarnated || kind == Kind::SetStamped {
                    return Err(Error::Incomplete);
                }
                let mut message = Self::decode_body(kind, body)?;
                if message.correlation_id() != correlation_id {
                    return Err(Error::Incomplete);
                }
                let shard = message.incarnated_shard_mut().ok_or(Error::Incomplete)?;
                shard.incarnation = Some(incarnation);
                Ok(message)
            }
            Kind::SetStamped => {
                let correlation_id = take_u64(&mut body)?;
                let set_generation = take_u64(&mut body)?;
                let kind = Kind::from_u16(take_u16(&mut body)?)?;
                if kind == Kind::SetStamped {
                    return Err(Error::Incomplete);
                }
                let mut message = Self::decode_body(kind, body)?;
                if message.correlation_id() != correlation_id {
                    return Err(Error::Incomplete);
                }
                // Only a records batch is stamped.
                *message.set_generation_mut().ok_or(Error::Incomplete)? = Some(set_generation);
                Ok(message)
            }
            kind @ (Kind::ForwardPublish
            | Kind::AuthorizedForwardPublish
            | Kind::HeaderedForwardPublish
            | Kind::SequencedForwardPublish
            | Kind::PlainSequencedForwardPublish
            | Kind::RecordSequencedForwardPublish) => {
                let correlation_id = take_u64(&mut body)?;
                let tenant_id = take_str(&mut body)?;
                let namespace = take_str(&mut body)?;
                let stream = take_str(&mut body)?;
                let shard = take_u32(&mut body)?;
                let generation = take_u64(&mut body)?;
                let ack = AckMode::from_u8(take_u8(&mut body)?)?;

                let declared = take_u32(&mut body)? as usize;
                // Bounded against what the body could actually hold, before it
                // reaches `with_capacity`. Same trap the client binary path
                // documents: a tiny frame declaring u32::MAX payloads otherwise
                // reserves enough address space to abort the process.
                if declared > MAX_BATCH_PAYLOADS || declared > body.remaining() / LEN_PREFIX {
                    return Err(Error::Incomplete);
                }
                let mut payloads = Vec::with_capacity(declared);
                for _ in 0..declared {
                    let len = take_u32(&mut body)? as usize;
                    if len > body.remaining() {
                        return Err(Error::Incomplete);
                    }
                    payloads.push(body.split_to(len));
                }
                let credential = if kind == Kind::ForwardPublish {
                    String::new()
                } else {
                    take_credential(&mut body)?
                };
                let per_record = kind == Kind::RecordSequencedForwardPublish;
                let blocks = match kind {
                    Kind::HeaderedForwardPublish | Kind::SequencedForwardPublish => true,
                    Kind::RecordSequencedForwardPublish => match take_u8(&mut body)? {
                        0 => false,
                        1 => true,
                        _ => return Err(Error::Incomplete),
                    },
                    _ => false,
                };
                let headers = if blocks {
                    Some(take_blocks(&mut body, payloads.len(), true)?)
                } else {
                    None
                };
                let sequenced = matches!(
                    kind,
                    Kind::SequencedForwardPublish
                        | Kind::PlainSequencedForwardPublish
                        | Kind::RecordSequencedForwardPublish
                );
                let producer = if sequenced {
                    Some(ForwardProducer {
                        producer_id: take_u64(&mut body)?,
                        sequence: take_u64(&mut body)?,
                        per_record,
                    })
                } else {
                    None
                };
                if body.has_remaining() {
                    // Trailing bytes mean the body did not describe itself, so
                    // something is wrong with the peer, not merely with this
                    // message.
                    return Err(Error::Incomplete);
                }

                Ok(Self::ForwardPublish(ForwardPublish {
                    correlation_id,
                    shard: ShardRef {
                        tenant_id,
                        namespace,
                        stream,
                        shard,
                        generation,
                        incarnation: None,
                    },
                    ack,
                    payloads,
                    credential,
                    headers,
                    producer,
                }))
            }
            Kind::ForwardPublishOk => {
                let message = ForwardPublishOk {
                    correlation_id: take_u64(&mut body)?,
                    first_offset: take_u64(&mut body)?,
                    last_offset: take_u64(&mut body)?,
                };
                expect_empty(&body)?;
                Ok(Self::ForwardPublishOk(message))
            }
            Kind::ForwardPublishError => {
                let message = ForwardPublishError {
                    correlation_id: take_u64(&mut body)?,
                    code: ErrorCode::from_u16(take_u16(&mut body)?)?,
                    detail: take_str(&mut body)?,
                };
                expect_empty(&body)?;
                Ok(Self::ForwardPublishError(message))
            }
            Kind::NotLeader => {
                let message = NotLeader {
                    correlation_id: take_u64(&mut body)?,
                    node_id: take_str(&mut body)?,
                    advertise_addr: take_str(&mut body)?,
                    generation: take_u64(&mut body)?,
                };
                expect_empty(&body)?;
                Ok(Self::NotLeader(message))
            }
            Kind::Hello | Kind::HelloCapable => {
                let message = Hello {
                    correlation_id: take_u64(&mut body)?,
                    node_id: take_str(&mut body)?,
                    capabilities: match kind {
                        Kind::HelloCapable => {
                            Some(PeerCapabilities::from_bits(take_u64(&mut body)?))
                        }
                        _ => None,
                    },
                };
                expect_empty(&body)?;
                Ok(Self::Hello(message))
            }
            Kind::HelloOk | Kind::HelloCapableOk => {
                let correlation_id = take_u64(&mut body)?;
                let node_id = take_str(&mut body)?;
                let capabilities = match kind {
                    Kind::HelloCapableOk => Some(PeerCapabilities::from_bits(take_u64(&mut body)?)),
                    _ => None,
                };
                let identity = match capabilities {
                    Some(c) if c.contains(PeerCapabilities::STORAGE_IDENTITY) => {
                        Some(take_identity(&mut body)?)
                    }
                    _ => None,
                };
                let incarnation = match capabilities {
                    Some(c) if c.contains(PeerCapabilities::NODE_INCARNATION) => {
                        match take_u8(&mut body)? {
                            0 => None,
                            1 => Some(take_u64(&mut body)?),
                            _ => return Err(Error::Incomplete),
                        }
                    }
                    _ => None,
                };
                // A range no build writes is refused, not narrowed to one
                // this build would accept.
                let raft_layouts = match capabilities {
                    Some(c) if c.contains(PeerCapabilities::RAFT_LAYOUTS) => {
                        let lowest = take_u8(&mut body)?;
                        let highest = take_u8(&mut body)?;
                        Some(RaftLayouts::new(lowest, highest).ok_or(Error::Incomplete)?)
                    }
                    _ => None,
                };
                let message = HelloOk {
                    correlation_id,
                    node_id,
                    capabilities,
                    identity,
                    incarnation,
                    raft_layouts,
                };
                expect_empty(&body)?;
                Ok(Self::HelloOk(message))
            }
            Kind::Fence | Kind::ElectionFence | Kind::ElectionKeptFence => {
                let mut message = Fence {
                    correlation_id: take_u64(&mut body)?,
                    shard: ShardRef {
                        tenant_id: take_str(&mut body)?,
                        namespace: take_str(&mut body)?,
                        stream: take_str(&mut body)?,
                        shard: take_u32(&mut body)?,
                        generation: take_u64(&mut body)?,
                        incarnation: None,
                    },
                    log: ReplicaLog::from_u8(take_u8(&mut body)?)?,
                    election: None,
                };
                if kind != Kind::Fence {
                    let candidate = take_flag(&mut body)?;
                    let set = take_set(&mut body)?;
                    let leaving = if take_flag(&mut body)? {
                        Some(take_set(&mut body)?)
                    } else {
                        None
                    };
                    let mut earlier = Vec::new();
                    if kind == Kind::ElectionKeptFence {
                        // Zero would be a second encoding of kind 41.
                        let count = take_u16(&mut body)? as usize;
                        if count == 0 || count > super::election::MAX_EARLIER_SETS {
                            return Err(Error::Incomplete);
                        }
                        for _ in 0..count {
                            earlier.push(take_set(&mut body)?);
                        }
                    }
                    let election = FenceElection {
                        candidate,
                        set,
                        leaving,
                        earlier,
                    };
                    election.check()?;
                    message.election = Some(election);
                }
                expect_empty(&body)?;
                Ok(Self::Fence(message))
            }
            Kind::PreVote => {
                let message = PreVote {
                    correlation_id: take_u64(&mut body)?,
                    shard: ShardRef {
                        tenant_id: take_str(&mut body)?,
                        namespace: take_str(&mut body)?,
                        stream: take_str(&mut body)?,
                        shard: take_u32(&mut body)?,
                        generation: take_u64(&mut body)?,
                        incarnation: None,
                    },
                    log: ReplicaLog::from_u8(take_u8(&mut body)?)?,
                    last_generation: take_u64(&mut body)?,
                    log_end: take_u64(&mut body)?,
                    set_generation: take_u64(&mut body)?,
                };
                expect_empty(&body)?;
                Ok(Self::PreVote(message))
            }
            Kind::PreVoteAnswer => {
                let correlation_id = take_u64(&mut body)?;
                let granted = take_flag(&mut body)?;
                let reason = take_u8(&mut body)?;
                // A grant has no reason and a refusal has one, so each answer
                // has a single encoding.
                let refusal = match (granted, reason) {
                    (true, 0) => None,
                    (false, reason) => Some(PreVoteRefusal::from_u8(reason)?),
                    (true, _) => return Err(Error::Incomplete),
                };
                expect_empty(&body)?;
                Ok(Self::PreVoteAnswer(PreVoteAnswer {
                    correlation_id,
                    refusal,
                }))
            }
            Kind::ReplicateFetch
            | Kind::ReplicateLabelledFetch
            | Kind::ReplicateTimedFetch
            | Kind::ReplicateHeaderedFetch
            | Kind::ReplicateStampedFetch => {
                let message = ReplicateFetch {
                    correlation_id: take_u64(&mut body)?,
                    shard: ShardRef {
                        tenant_id: take_str(&mut body)?,
                        namespace: take_str(&mut body)?,
                        stream: take_str(&mut body)?,
                        shard: take_u32(&mut body)?,
                        generation: take_u64(&mut body)?,
                        incarnation: None,
                    },
                    log: ReplicaLog::from_u8(take_u8(&mut body)?)?,
                    from_offset: take_u64(&mut body)?,
                    max_bytes: take_u32(&mut body)?,
                    labelled: kind != Kind::ReplicateFetch,
                    timed: matches!(
                        kind,
                        Kind::ReplicateTimedFetch
                            | Kind::ReplicateHeaderedFetch
                            | Kind::ReplicateStampedFetch
                    ),
                    headers: matches!(
                        kind,
                        Kind::ReplicateHeaderedFetch | Kind::ReplicateStampedFetch
                    ),
                    writers: kind == Kind::ReplicateStampedFetch,
                };
                expect_empty(&body)?;
                Ok(Self::ReplicateFetch(message))
            }
            Kind::SealFence => {
                let fence = Fence {
                    correlation_id: take_u64(&mut body)?,
                    shard: ShardRef {
                        tenant_id: take_str(&mut body)?,
                        namespace: take_str(&mut body)?,
                        stream: take_str(&mut body)?,
                        shard: take_u32(&mut body)?,
                        generation: take_u64(&mut body)?,
                        incarnation: None,
                    },
                    log: ReplicaLog::from_u8(take_u8(&mut body)?)?,
                    election: None,
                };
                let sealer = take_identity(&mut body)?;
                expect_empty(&body)?;
                Ok(Self::SealFence(SealFence { fence, sealer }))
            }
            Kind::SealFenceOk => {
                let mut ok = FenceOk {
                    correlation_id: take_u64(&mut body)?,
                    log_end: take_u64(&mut body)?,
                    commit_offset: take_u64(&mut body)?,
                    last_generation: take_u64(&mut body)?,
                    kept_ballot: false,
                    attestation: None,
                };
                ok.kept_ballot = match take_u8(&mut body)? {
                    0 => false,
                    1 => true,
                    // An unknown bit may change what the answer means.
                    _ => return Err(Error::Incomplete),
                };
                let starts = SealStarts {
                    log: take_u64(&mut body)?,
                    dead_letters: take_u64(&mut body)?,
                    cursors: take_u64(&mut body)?,
                };
                expect_empty(&body)?;
                Ok(Self::SealFenceOk(SealFenceOk { ok, starts }))
            }
            Kind::SealAck => {
                let correlation_id = take_u64(&mut body)?;
                let shard = ShardRef {
                    tenant_id: take_str(&mut body)?,
                    namespace: take_str(&mut body)?,
                    stream: take_str(&mut body)?,
                    shard: take_u32(&mut body)?,
                    generation: take_u64(&mut body)?,
                    incarnation: None,
                };
                let sealer = take_identity(&mut body)?;
                let offset = take_u64(&mut body)?;
                let timestamp_micros = take_u64(&mut body)?;
                Ok(Self::SealAck(SealAck {
                    correlation_id,
                    shard,
                    sealer,
                    offset,
                    timestamp_micros,
                    payload: body,
                }))
            }
            Kind::SealAckOk => {
                let correlation_id = take_u64(&mut body)?;
                let copy = take_identity(&mut body)?;
                expect_empty(&body)?;
                Ok(Self::SealAckOk(SealAckOk {
                    correlation_id,
                    copy,
                }))
            }
            Kind::FromCopy => {
                let correlation_id = take_u64(&mut body)?;
                let copy = take_identity(&mut body)?;
                let kind = Kind::from_u16(take_u16(&mut body)?)?;
                // Outermost and once.
                if kind == Kind::FromCopy || kind == Kind::ClientCertified {
                    return Err(Error::Incomplete);
                }
                let message = Self::decode_body(kind, body)?;
                if message.correlation_id() != correlation_id {
                    return Err(Error::Incomplete);
                }
                Ok(Self::FromCopy(FromCopy {
                    copy,
                    message: Box::new(message),
                }))
            }
            Kind::ClientCertified => {
                let correlation_id = take_u64(&mut body)?;
                let count = usize::from(take_u8(&mut body)?);
                if count == 0 || count > MAX_CLIENT_CERTS {
                    return Err(Error::Incomplete);
                }
                let mut client_chain = Vec::with_capacity(count);
                let mut total = 0;
                for _ in 0..count {
                    let len = take_u32(&mut body)? as usize;
                    total += len;
                    if len == 0 || total > MAX_CLIENT_CHAIN_BYTES || len > body.remaining() {
                        return Err(Error::Incomplete);
                    }
                    client_chain.push(body.split_to(len));
                }
                let kind = Kind::from_u16(take_u16(&mut body)?)?;
                // Outermost and once, around a forward and nothing else. An
                // incarnation envelope is fine: it unwraps to the forward.
                if !matches!(
                    kind,
                    Kind::Incarnated
                        | Kind::AuthorizedForwardPublish
                        | Kind::HeaderedForwardPublish
                        | Kind::SequencedForwardPublish
                        | Kind::PlainSequencedForwardPublish
                        | Kind::RecordSequencedForwardPublish
                        | Kind::AuthorizedForwardCacheOp
                        | Kind::ConditionalForwardCacheOp
                        | Kind::LeaseForwardCacheOp
                ) {
                    return Err(Error::Incomplete);
                }
                let message = Self::decode_body(kind, body)?;
                if !certifiable(&message) || message.correlation_id() != correlation_id {
                    return Err(Error::Incomplete);
                }
                Ok(Self::ClientCertified(ClientCertified {
                    client_chain,
                    message: Box::new(message),
                }))
            }
            // The rest of the frame is the replication crate's to read, and
            // stays a slice of it.
            Kind::Raft | Kind::RaftAnswer => {
                let correlation_id = take_u64(&mut body)?;
                Ok(if kind == Kind::Raft {
                    Self::Raft(RaftCall {
                        correlation_id,
                        body,
                    })
                } else {
                    Self::RaftAnswer(RaftAnswer {
                        correlation_id,
                        body,
                    })
                })
            }
            Kind::Ping | Kind::Pong => {
                let correlation_id = take_u64(&mut body)?;
                expect_empty(&body)?;
                Ok(if kind == Kind::Ping {
                    Self::Ping(Ping { correlation_id })
                } else {
                    Self::Pong(Pong { correlation_id })
                })
            }
            Kind::FenceOk | Kind::FenceKeptOk | Kind::FenceAttestedOk => {
                let mut message = FenceOk {
                    correlation_id: take_u64(&mut body)?,
                    log_end: take_u64(&mut body)?,
                    commit_offset: take_u64(&mut body)?,
                    last_generation: take_u64(&mut body)?,
                    kept_ballot: kind == Kind::FenceKeptOk,
                    attestation: None,
                };
                if kind == Kind::FenceAttestedOk {
                    let kept_from = take_u64(&mut body)?;
                    let flags = take_u8(&mut body)?;
                    // A bit this build does not know may change what the
                    // answer means, so it is refused rather than dropped.
                    if flags & !7 != 0 {
                        return Err(Error::Incomplete);
                    }
                    message.kept_ballot = flags & 2 != 0;
                    message.attestation = Some(FenceAttestation {
                        kept_from,
                        trusted: flags & 1 != 0,
                        by_record: flags & 4 != 0,
                    });
                }
                expect_empty(&body)?;
                Ok(Self::FenceOk(message))
            }
            Kind::ReplicateRecords
            | Kind::ReplicateCacheRecords
            | Kind::ReplicateGroupRecords
            | Kind::ReplicateDeadLetterRecords
            | Kind::ReplicateCounterRecords
            | Kind::ReplicateMarkedRecords
            | Kind::ReplicateCommittedRecords
            | Kind::ReplicateLabelledRecords
            | Kind::ReplicateTimedRecords
            | Kind::ReplicateHeaderedRecords
            | Kind::ReplicateStampedRecords => {
                let correlation_id = take_u64(&mut body)?;
                let tenant_id = take_str(&mut body)?;
                let namespace = take_str(&mut body)?;
                let stream = take_str(&mut body)?;
                let shard = take_u32(&mut body)?;
                let generation = take_u64(&mut body)?;
                let first_offset = take_u64(&mut body)?;
                let checksum = take_u64(&mut body)?;

                let declared = take_u32(&mut body)? as usize;
                // Bounded against what the body could hold before it reaches
                // `with_capacity`, exactly as `ForwardPublish` documents.
                if declared > MAX_BATCH_PAYLOADS || declared > body.remaining() / LEN_PREFIX {
                    return Err(Error::Incomplete);
                }
                let mut payloads = Vec::with_capacity(declared);
                for _ in 0..declared {
                    let len = take_u32(&mut body)? as usize;
                    if len > body.remaining() {
                        return Err(Error::Incomplete);
                    }
                    payloads.push(body.split_to(len));
                }
                let stamped = kind == Kind::ReplicateStampedRecords;
                let headered = kind == Kind::ReplicateHeaderedRecords || stamped;
                let timed = kind == Kind::ReplicateTimedRecords || headered;
                let labelled = kind == Kind::ReplicateLabelledRecords || timed;
                let committed = kind == Kind::ReplicateCommittedRecords || labelled;
                let (mut marks, publishers) = if kind == Kind::ReplicateMarkedRecords || committed {
                    take_marks(&mut body, payloads.len())?
                } else {
                    (Vec::new(), Vec::new())
                };
                let (log, commit_offset) = if labelled {
                    let log = ReplicaLog::from_u8(take_u8(&mut body)?)?;
                    let present = take_u8(&mut body)?;
                    let commit = take_u64(&mut body)?;
                    // An absent offset still occupies the field, and it must be
                    // zero: the encoder writes zero, so accepting anything else
                    // lets two different frames decode to the same message.
                    let commit = match present {
                        0 if commit == 0 => None,
                        1 => Some(commit),
                        _ => return Err(Error::Incomplete),
                    };
                    (Some(log), commit)
                } else if committed {
                    let log = ReplicaLog::from_u8(take_u8(&mut body)?)?;
                    (Some(log), Some(take_u64(&mut body)?))
                } else {
                    (None, None)
                };
                let generations = if labelled {
                    let declared = take_u32(&mut body)? as usize;
                    if declared > MAX_GENERATIONS || declared > body.remaining() / 16 {
                        return Err(Error::Incomplete);
                    }
                    let mut generations = Vec::with_capacity(declared);
                    for _ in 0..declared {
                        generations.push(GenerationStart {
                            generation: take_u64(&mut body)?,
                            start_offset: take_u64(&mut body)?,
                        });
                    }
                    Some(generations)
                } else {
                    None
                };
                let times = if timed {
                    if body.remaining() / 8 < payloads.len() {
                        return Err(Error::Incomplete);
                    }
                    Some((0..payloads.len()).map(|_| body.get_u64()).collect())
                } else {
                    None
                };
                let headers = if headered {
                    // A stamped batch may hold no block; that reads as none.
                    let blocks = take_blocks(&mut body, payloads.len(), !stamped)?;
                    any_block(&blocks).then_some(blocks)
                } else {
                    None
                };
                let writers = if stamped {
                    let declared = take_u32(&mut body)? as usize;
                    if declared > MAX_GENERATIONS || declared > body.remaining() / 16 {
                        return Err(Error::Incomplete);
                    }
                    let mut runs = Vec::with_capacity(declared);
                    for _ in 0..declared {
                        runs.push(GenerationStart {
                            generation: take_u64(&mut body)?,
                            start_offset: take_u64(&mut body)?,
                        });
                    }
                    if !writers_well_formed(first_offset, payloads.len(), &runs) {
                        return Err(Error::Incomplete);
                    }
                    Some(runs)
                } else {
                    None
                };
                expect_empty(&body)?;
                // An unmarked batch has no marks, as the leader built it; the
                // checksum covers marks only when there are any.
                if (committed || !publishers.is_empty())
                    && marks.iter().all(|mark| *mark == ProducerMark::None)
                {
                    marks.clear();
                }

                let message = ReplicateRecords {
                    correlation_id,
                    shard: ShardRef {
                        tenant_id,
                        namespace,
                        stream,
                        shard,
                        generation,
                        incarnation: None,
                    },
                    first_offset,
                    checksum,
                    payloads,
                    marks,
                    publishers,
                    commit_offset,
                    generations,
                    times,
                    headers,
                    writers,
                    set_generation: None,
                };
                if let Some(log) = log {
                    return Ok(match log {
                        ReplicaLog::Stream if message.marks.is_empty() => {
                            Self::ReplicateRecords(message)
                        }
                        ReplicaLog::Stream => Self::ReplicateMarkedRecords(message),
                        ReplicaLog::Cache => Self::ReplicateCacheRecords(message),
                        ReplicaLog::GroupCursors => Self::ReplicateGroupRecords(message),
                        ReplicaLog::GroupDeadLetters => Self::ReplicateDeadLetterRecords(message),
                        ReplicaLog::Counters => Self::ReplicateCounterRecords(message),
                    });
                }
                Ok(match kind {
                    Kind::ReplicateCacheRecords => Self::ReplicateCacheRecords(message),
                    Kind::ReplicateGroupRecords => Self::ReplicateGroupRecords(message),
                    Kind::ReplicateDeadLetterRecords => Self::ReplicateDeadLetterRecords(message),
                    Kind::ReplicateCounterRecords => Self::ReplicateCounterRecords(message),
                    // Sent as marked only to carry its publishers.
                    Kind::ReplicateMarkedRecords
                        if message.marks.is_empty() && !message.publishers.is_empty() =>
                    {
                        Self::ReplicateRecords(message)
                    }
                    Kind::ReplicateMarkedRecords => Self::ReplicateMarkedRecords(message),
                    _ => Self::ReplicateRecords(message),
                })
            }
            Kind::ReplicateOk | Kind::ReplicateLearnerOk => {
                let message = ReplicateOk {
                    correlation_id: take_u64(&mut body)?,
                    durable_offset: take_u64(&mut body)?,
                    learner: kind == Kind::ReplicateLearnerOk,
                };
                expect_empty(&body)?;
                Ok(Self::ReplicateOk(message))
            }
            Kind::ReplicateError => {
                let message = ReplicateError {
                    correlation_id: take_u64(&mut body)?,
                    code: ErrorCode::from_u16(take_u16(&mut body)?)?,
                    expected_offset: take_u64(&mut body)?,
                    detail: take_str(&mut body)?,
                    reason: if body.has_remaining() {
                        Some(take_refusal_reason(&mut body)?)
                    } else {
                        None
                    },
                };
                expect_empty(&body)?;
                Ok(Self::ReplicateError(message))
            }
            Kind::ReplicateBootstrap
            | Kind::ReplicateCacheBootstrap
            | Kind::ReplicateGroupBootstrap
            | Kind::ReplicateDeadLetterBootstrap
            | Kind::ReplicateCounterBootstrap => {
                let message = ReplicateBootstrap {
                    correlation_id: take_u64(&mut body)?,
                    shard: ShardRef {
                        tenant_id: take_str(&mut body)?,
                        namespace: take_str(&mut body)?,
                        stream: take_str(&mut body)?,
                        shard: take_u32(&mut body)?,
                        generation: take_u64(&mut body)?,
                        incarnation: None,
                    },
                    base_offset: take_u64(&mut body)?,
                };
                expect_empty(&body)?;
                Ok(match kind {
                    Kind::ReplicateCacheBootstrap => Self::ReplicateCacheBootstrap(message),
                    Kind::ReplicateGroupBootstrap => Self::ReplicateGroupBootstrap(message),
                    Kind::ReplicateDeadLetterBootstrap => {
                        Self::ReplicateDeadLetterBootstrap(message)
                    }
                    Kind::ReplicateCounterBootstrap => Self::ReplicateCounterBootstrap(message),
                    _ => Self::ReplicateBootstrap(message),
                })
            }
            Kind::ReplicateRebuild => {
                let message = ReplicateRebuild {
                    correlation_id: take_u64(&mut body)?,
                    shard: ShardRef {
                        tenant_id: take_str(&mut body)?,
                        namespace: take_str(&mut body)?,
                        stream: take_str(&mut body)?,
                        shard: take_u32(&mut body)?,
                        generation: take_u64(&mut body)?,
                        incarnation: None,
                    },
                    log: ReplicaLog::from_u8(take_u8(&mut body)?)?,
                    base_offset: take_u64(&mut body)?,
                };
                expect_empty(&body)?;
                Ok(Self::ReplicateRebuild(message))
            }
            kind @ (Kind::ForwardCacheOp
            | Kind::AuthorizedForwardCacheOp
            | Kind::ConditionalForwardCacheOp
            | Kind::LeaseForwardCacheOp) => {
                let correlation_id = take_u64(&mut body)?;
                let shard = ShardRef {
                    tenant_id: take_str(&mut body)?,
                    namespace: take_str(&mut body)?,
                    stream: take_str(&mut body)?,
                    shard: take_u32(&mut body)?,
                    generation: take_u64(&mut body)?,
                    incarnation: None,
                };
                let op = CacheOpKind::from_u8(take_u8(&mut body)?)?;
                let key = take_str(&mut body)?;
                let ttl_ms = take_u64(&mut body)?;
                let len = take_u32(&mut body)? as usize;
                if len > body.remaining() {
                    return Err(Error::Incomplete);
                }
                let value = body.split_to(len);
                let (credential, condition) = match kind {
                    Kind::AuthorizedForwardCacheOp => (take_credential(&mut body)?, None),
                    Kind::ConditionalForwardCacheOp | Kind::LeaseForwardCacheOp => {
                        let credential = take_optional_credential(&mut body)?;
                        let condition = match take_u8(&mut body)? {
                            0 => ForwardCacheCondition::Unconditional,
                            1 => ForwardCacheCondition::Absent,
                            2 => ForwardCacheCondition::Version(take_u64(&mut body)?),
                            _ => return Err(Error::Incomplete),
                        };
                        (credential, Some(condition))
                    }
                    _ => (String::new(), None),
                };
                expect_empty(&body)?;
                let op = ForwardCacheOp {
                    correlation_id,
                    shard,
                    op,
                    key,
                    value,
                    ttl_ms,
                    credential,
                    condition,
                };
                Ok(match kind {
                    Kind::LeaseForwardCacheOp => Self::LeaseForwardCacheOp(op),
                    _ => Self::ForwardCacheOp(op),
                })
            }
            Kind::LeaseForwardCacheOk => {
                let correlation_id = take_u64(&mut body)?;
                let applied = take_flag(&mut body)?;
                let version = match take_u8(&mut body)? {
                    0 => None,
                    1 => Some(take_u64(&mut body)?),
                    _ => return Err(Error::Incomplete),
                };
                let lease = match take_u8(&mut body)? {
                    0 => ForwardLease::NotMinted,
                    1 => ForwardLease::Minted {
                        token: take_credential(&mut body)?,
                        expires_at: take_u64(&mut body)?,
                    },
                    2 => ForwardLease::Refused(take_str(&mut body)?),
                    _ => return Err(Error::Incomplete),
                };
                expect_empty(&body)?;
                Ok(Self::LeaseForwardCacheOk(LeaseForwardCacheOk {
                    correlation_id,
                    outcome: ForwardCacheOutcome { applied, version },
                    lease,
                }))
            }
            kind @ (Kind::ForwardCacheOk | Kind::ConditionalForwardCacheOk) => {
                let correlation_id = take_u64(&mut body)?;
                let outcome = if kind == Kind::ConditionalForwardCacheOk {
                    let applied = match take_u8(&mut body)? {
                        0 => false,
                        1 => true,
                        _ => return Err(Error::Incomplete),
                    };
                    let version = match take_u8(&mut body)? {
                        0 => None,
                        1 => Some(take_u64(&mut body)?),
                        _ => return Err(Error::Incomplete),
                    };
                    Some(ForwardCacheOutcome { applied, version })
                } else {
                    None
                };
                let value = match take_u8(&mut body)? {
                    0 => None,
                    1 => {
                        let len = take_u32(&mut body)? as usize;
                        if len > body.remaining() {
                            return Err(Error::Incomplete);
                        }
                        Some(body.split_to(len))
                    }
                    // Neither present nor absent is not a value this can guess
                    // at: a miss and an empty value mean different things.
                    _ => return Err(Error::Incomplete),
                };
                expect_empty(&body)?;
                Ok(Self::ForwardCacheOk(ForwardCacheOk {
                    correlation_id,
                    value,
                    outcome,
                }))
            }
            Kind::ForwardCacheError => {
                let message = ForwardCacheError {
                    correlation_id: take_u64(&mut body)?,
                    code: ErrorCode::from_u16(take_u16(&mut body)?)?,
                    detail: take_str(&mut body)?,
                };
                expect_empty(&body)?;
                Ok(Self::ForwardCacheError(message))
            }
        }
    }
}

fn put_refusal_reason(buf: &mut BytesMut, reason: &RefusalReason) -> Result<()> {
    match reason {
        RefusalReason::PromisedTo { generation, leader } => {
            buf.put_u8(1);
            buf.put_u64(*generation);
            put_str(buf, leader)?;
        }
        RefusalReason::Accepted { accepted, sender } => {
            buf.put_u8(2);
            buf.put_u64(*accepted);
            buf.put_u64(*sender);
        }
        RefusalReason::View { have, sender } => {
            buf.put_u8(3);
            buf.put_u64(*have);
            buf.put_u64(*sender);
        }
        RefusalReason::Assigned { assigned, sender } => {
            buf.put_u8(4);
            buf.put_u64(*assigned);
            buf.put_u64(*sender);
        }
        RefusalReason::NotAReplica => buf.put_u8(5),
        RefusalReason::NotVoter => buf.put_u8(6),
    }
    Ok(())
}

/// A reason this build does not know is refused, not skipped: it would be
/// read as no reason, and the detail may not say the same.
fn take_refusal_reason(buf: &mut Bytes) -> Result<RefusalReason> {
    Ok(match take_u8(buf)? {
        1 => RefusalReason::PromisedTo {
            generation: take_u64(buf)?,
            leader: take_str(buf)?,
        },
        2 => RefusalReason::Accepted {
            accepted: take_u64(buf)?,
            sender: take_u64(buf)?,
        },
        3 => RefusalReason::View {
            have: take_u64(buf)?,
            sender: take_u64(buf)?,
        },
        4 => RefusalReason::Assigned {
            assigned: take_u64(buf)?,
            sender: take_u64(buf)?,
        },
        5 => RefusalReason::NotAReplica,
        6 => RefusalReason::NotVoter,
        _ => return Err(Error::Incomplete),
    })
}

fn put_str(buf: &mut BytesMut, value: &str) -> Result<()> {
    if value.len() > MAX_IDENT_BYTES {
        return Err(Error::FrameTooLarge);
    }
    buf.put_u32(value.len() as u32);
    buf.extend_from_slice(value.as_bytes());
    Ok(())
}

/// A credential is a string with its own, larger bound.
fn put_credential(buf: &mut BytesMut, value: &str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_CREDENTIAL_BYTES {
        return Err(Error::FrameTooLarge);
    }
    buf.put_u32(value.len() as u32);
    buf.extend_from_slice(value.as_bytes());
    Ok(())
}

fn take_credential(buf: &mut Bytes) -> Result<String> {
    let len = take_u32(buf)? as usize;
    // An authorized kind with an empty credential is a contradiction, and
    // decoding it as the legacy kind would let a peer choose the weaker check
    // by sending the stronger kind.
    if len == 0 || len > MAX_CREDENTIAL_BYTES || len > buf.remaining() {
        return Err(Error::Incomplete);
    }
    let bytes = buf.split_to(len);
    String::from_utf8(bytes.to_vec()).map_err(|_| Error::Incomplete)
}

/// A credential that may be absent, written as a zero length.
fn take_optional_credential(buf: &mut Bytes) -> Result<String> {
    let len = take_u32(buf)? as usize;
    if len > MAX_CREDENTIAL_BYTES || len > buf.remaining() {
        return Err(Error::Incomplete);
    }
    let bytes = buf.split_to(len);
    String::from_utf8(bytes.to_vec()).map_err(|_| Error::Incomplete)
}

fn take_str(buf: &mut Bytes) -> Result<String> {
    let len = take_u32(buf)? as usize;
    if len > MAX_IDENT_BYTES || len > buf.remaining() {
        return Err(Error::Incomplete);
    }
    let bytes = buf.split_to(len);
    String::from_utf8(bytes.to_vec()).map_err(|_| Error::InvalidUtf8)
}

/// A strict boolean byte: anything but 0 or 1 would give two encodings.
fn take_flag(buf: &mut Bytes) -> Result<bool> {
    match take_u8(buf)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(Error::Incomplete),
    }
}

/// generation(8) + count(2), then per member: node length(2), the node id,
/// flags(1) and, when bit 0 is set, the storage id(16). The layout of the
/// replica-set file. The caller has checked the set.
fn put_set(buf: &mut BytesMut, set: &ReplicaSetView) {
    buf.put_u64(set.generation);
    buf.put_u16(set.members.len() as u16);
    for member in &set.members {
        buf.put_u16(member.node_id.len() as u16);
        buf.extend_from_slice(member.node_id.as_bytes());
        buf.put_u8(u8::from(member.storage_id.is_some()) | (u8::from(member.learner) << 1));
        if let Some(id) = &member.storage_id {
            buf.extend_from_slice(id);
        }
    }
}

fn take_set(buf: &mut Bytes) -> Result<ReplicaSetView> {
    let generation = take_u64(buf)?;
    let count = take_u16(buf)? as usize;
    // Each member is at least a length and a flags byte.
    if count > MAX_SET_MEMBERS || count > buf.remaining() / 3 {
        return Err(Error::Incomplete);
    }
    let mut members = Vec::with_capacity(count);
    for _ in 0..count {
        let len = take_u16(buf)? as usize;
        if len > MAX_SET_NODE_BYTES || len > buf.remaining() {
            return Err(Error::Incomplete);
        }
        let node_id =
            String::from_utf8(buf.split_to(len).to_vec()).map_err(|_| Error::InvalidUtf8)?;
        let flags = take_u8(buf)?;
        if flags & !3 != 0 {
            return Err(Error::Incomplete);
        }
        let storage_id = if flags & 1 != 0 {
            Some(take_identity(buf)?)
        } else {
            None
        };
        members.push(SetMember {
            node_id,
            storage_id,
            learner: flags & 2 != 0,
        });
    }
    Ok(ReplicaSetView {
        generation,
        members,
    })
}

fn take_u8(buf: &mut Bytes) -> Result<u8> {
    if buf.remaining() < 1 {
        return Err(Error::Incomplete);
    }
    Ok(buf.get_u8())
}

fn take_u16(buf: &mut Bytes) -> Result<u16> {
    if buf.remaining() < 2 {
        return Err(Error::Incomplete);
    }
    Ok(buf.get_u16())
}

fn take_u32(buf: &mut Bytes) -> Result<u32> {
    if buf.remaining() < 4 {
        return Err(Error::Incomplete);
    }
    Ok(buf.get_u32())
}

fn take_u64(buf: &mut Bytes) -> Result<u64> {
    if buf.remaining() < 8 {
        return Err(Error::Incomplete);
    }
    Ok(buf.get_u64())
}

/// A request from a named copy: the inner frame's body behind the copy id.
/// Copies the inner body once, which only a seal leader's batches pay.
fn encode_from_copy(m: &FromCopy) -> Result<Bytes> {
    if matches!(
        *m.message,
        InternalMessage::FromCopy(_) | InternalMessage::ClientCertified(_)
    ) {
        return Err(Error::Incomplete);
    }
    let inner = m.message.encode()?;
    let header = InternalHeader::decode(&inner)?;
    let inner_body = &inner[InternalHeader::LEN..];
    // The envelope's bytes count toward the frame limit, so a batch that
    // fits alone can be too large once it names its copy.
    if inner_body.len() > (MAX_BODY_BYTES - FROM_COPY_BYTES) as usize {
        return Err(Error::FrameTooLarge);
    }
    let mut body = BytesMut::with_capacity(FROM_COPY_BYTES as usize + inner_body.len());
    body.put_u64(m.message.correlation_id());
    body.put_slice(&m.copy);
    body.put_u16(header.kind as u16);
    body.extend_from_slice(inner_body);
    let mut frame = BytesMut::with_capacity(InternalHeader::LEN + body.len());
    InternalHeader {
        kind: Kind::FromCopy,
        length: body.len() as u32,
    }
    .encode(&mut frame);
    frame.extend_from_slice(&body);
    Ok(frame.freeze())
}

/// A forward with its client's chain in front of the inner frame's body.
/// Copies the inner body once, which only a forward from a client that
/// presented a certificate pays.
fn encode_client_certified(m: &ClientCertified) -> Result<Bytes> {
    if !certifiable(&m.message) {
        return Err(Error::Incomplete);
    }
    if m.client_chain.is_empty()
        || m.client_chain.len() > MAX_CLIENT_CERTS
        || m.client_chain.iter().any(Bytes::is_empty)
    {
        return Err(Error::Incomplete);
    }
    let chain_bytes: usize = m.client_chain.iter().map(Bytes::len).sum();
    if chain_bytes > MAX_CLIENT_CHAIN_BYTES {
        return Err(Error::FrameTooLarge);
    }
    let inner = m.message.encode()?;
    let header = InternalHeader::decode(&inner)?;
    let inner_body = &inner[InternalHeader::LEN..];
    // Correlation id, count, a length per certificate, inner kind.
    let envelope = 8 + 1 + LEN_PREFIX * m.client_chain.len() + chain_bytes + 2;
    // The envelope's bytes count toward the frame limit, as `FromCopy`'s do.
    if envelope + inner_body.len() > MAX_BODY_BYTES as usize {
        return Err(Error::FrameTooLarge);
    }
    let mut frame = BytesMut::with_capacity(InternalHeader::LEN + envelope + inner_body.len());
    InternalHeader {
        kind: Kind::ClientCertified,
        length: (envelope + inner_body.len()) as u32,
    }
    .encode(&mut frame);
    frame.put_u64(m.message.correlation_id());
    frame.put_u8(m.client_chain.len() as u8);
    for cert in &m.client_chain {
        frame.put_u32(cert.len() as u32);
        frame.extend_from_slice(cert);
    }
    frame.put_u16(header.kind as u16);
    frame.extend_from_slice(inner_body);
    Ok(frame.freeze())
}

/// What a [`ClientCertified`] envelope may carry: a forward with the client's
/// credential, since the chain is only read to bind that credential.
fn certifiable(message: &InternalMessage) -> bool {
    match message {
        InternalMessage::ForwardPublish(m) => !m.credential.is_empty(),
        InternalMessage::ForwardCacheOp(m) | InternalMessage::LeaseForwardCacheOp(m) => {
            !m.credential.is_empty()
        }
        _ => false,
    }
}

fn take_identity(buf: &mut Bytes) -> Result<[u8; 16]> {
    let mut identity = [0; 16];
    if buf.remaining() < identity.len() {
        return Err(Error::Incomplete);
    }
    buf.copy_to_slice(&mut identity);
    Ok(identity)
}

/// Reject trailing bytes: a body that does not describe itself exactly means
/// the peer and this decoder disagree about the layout.
fn expect_empty(buf: &Bytes) -> Result<()> {
    if buf.has_remaining() {
        return Err(Error::Incomplete);
    }
    Ok(())
}

/// Largest body to encode. Only a message that gets an envelope gives up the
/// envelope margin; a plain one keeps the full frame limit.
pub(super) fn body_limit(enveloped: bool) -> usize {
    if enveloped {
        MAX_INNER_BODY_BYTES as usize
    } else {
        MAX_BODY_BYTES as usize
    }
}
