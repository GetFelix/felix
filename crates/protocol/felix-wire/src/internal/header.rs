//! The frozen 12-byte header every internal frame starts with, and the kind
//! registry it carries.
//!
//! The header layout never changes; new messages arrive as new [`Kind`]s.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::{Error, Result};

/// `FLXI`. Distinct from the client protocol's `FLX1` so neither side can
/// decode the other's frames.
pub const INTERNAL_MAGIC: u32 = 0x464C_5849;

/// This protocol's version, independent of the client protocol's.
///
/// Additive change happens by adding a [`Kind`]. An older peer steps over a
/// frame whose kind it does not know — the frozen header says how long the body
/// is — and answers [`ErrorCode::UnsupportedKind`] against the correlation id
/// every body starts with, so the stream survives and the sender is told
/// plainly. This version exists for the change that cannot cover: the header,
/// or an existing body layout.
///
/// [`ErrorCode::UnsupportedKind`]: super::ErrorCode::UnsupportedKind
pub const INTERNAL_VERSION: u16 = 1;

/// Largest body this protocol will decode, before any allocation is sized from
/// a peer-provided number.
pub const MAX_BODY_BYTES: u32 = 64 * 1024 * 1024;

/// Most bytes envelopes add around a body. Room for two, as when the retired
/// set stamp could wrap the incarnation envelope, so the inner body limit did
/// not move when it went.
pub const MAX_ENVELOPE_BYTES: u32 = 36;

/// Largest body `encode` accepts before wrapping it, so a body that fits stays
/// under [`MAX_BODY_BYTES`] once an envelope goes around it.
pub const MAX_INNER_BODY_BYTES: u32 = MAX_BODY_BYTES - MAX_ENVELOPE_BYTES;

/// Fixed-size header preceding every internal body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InternalHeader {
    pub kind: Kind,
    pub length: u32,
}

impl InternalHeader {
    /// Encoded length in bytes.
    pub const LEN: usize = 12;

    /// Append the header to `buf`.
    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32(INTERNAL_MAGIC);
        buf.put_u16(INTERNAL_VERSION);
        buf.put_u16(self.kind as u16);
        buf.put_u32(self.length);
    }

    /// Parse a header, refusing an unknown kind or a body over
    /// [`MAX_BODY_BYTES`].
    pub fn decode(buf: &Bytes) -> Result<Self> {
        if buf.len() < Self::LEN {
            return Err(Error::Incomplete);
        }
        let mut head = buf.slice(0..Self::LEN);
        if head.get_u32() != INTERNAL_MAGIC {
            return Err(Error::InvalidMagic);
        }
        let version = head.get_u16();
        if version != INTERNAL_VERSION {
            return Err(Error::UnsupportedVersion(version));
        }
        let kind = Kind::from_u16(head.get_u16())?;
        let length = head.get_u32();
        if length > MAX_BODY_BYTES {
            return Err(Error::FrameTooLarge);
        }
        Ok(Self { kind, length })
    }
}

/// Message discriminant.
///
/// A discriminant rather than flag bits: the client protocol uses bits because
/// they modify one payload layout, whereas here each kind *is* a layout, so an
/// enum makes "unknown kind" one unambiguous check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum Kind {
    ForwardPublish = 1,
    ForwardPublishOk = 2,
    ForwardPublishError = 3,
    NotLeader = 4,
    Hello = 5,
    HelloOk = 6,
    /// A refusal. Once the hybrid's replication answer, now how a listener
    /// refuses a Raft message it is too busy for or could not answer in time.
    ReplicateError = 9,
    ForwardCacheOp = 11,
    ForwardCacheOk = 12,
    ForwardCacheError = 13,
    /// `ForwardPublish` plus the publisher's credential. A separate kind
    /// because existing body layouts are frozen: an owner that predates it
    /// refuses the kind, and one that knows it refuses the old kind instead,
    /// since a forward with no credential is the hole this closes.
    AuthorizedForwardPublish = 22,
    /// `ForwardCacheOp` plus the caller's credential, by the same reasoning.
    AuthorizedForwardCacheOp = 23,
    /// `Hello` followed by the caller's capability bits. A separate kind so a
    /// peer that predates the bits refuses it, and the caller learns that in
    /// one round trip instead of guessing.
    HelloCapable = 27,
    /// `HelloOk` followed by the responder's capability bits; the answer to
    /// `HelloCapable`.
    HelloCapableOk = 28,
    /// `ForwardCacheOp` with a condition, answered with
    /// `ConditionalForwardCacheOk`. A separate kind so an older owner refuses
    /// it instead of making the write unconditionally.
    ConditionalForwardCacheOp = 34,
    /// `ForwardCacheOk` with whether the write was made and a version.
    ConditionalForwardCacheOk = 35,
    /// A follower asks the broker leading one of its shards whether it is
    /// there. Sent only to a peer that offered [`PeerCapabilities::PING`].
    ///
    /// [`PeerCapabilities::PING`]: super::PeerCapabilities::PING
    Ping = 38,
    /// The answer to `Ping`, given by the broker's serving runtime.
    Pong = 39,
    /// A forwarded publish or cache op with the stream or cache incarnation
    /// it is for: the correlation id, the incarnation, the inner kind and the
    /// inner body. Sent only to a peer that offered
    /// [`PeerCapabilities::FORWARD_INCARNATION`], since a broker that
    /// predates it refuses the envelope around a forward.
    ///
    /// [`PeerCapabilities::FORWARD_INCARNATION`]: super::PeerCapabilities::FORWARD_INCARNATION
    Incarnated = 40,
    /// `ConditionalForwardCacheOp` for a put that asks the owner to mint a
    /// lease token if it applies, answered with `LeaseForwardCacheOk`. A
    /// separate kind so an older owner refuses it instead of writing without
    /// minting.
    LeaseForwardCacheOp = 45,
    /// The conditional write's outcome and the lease token, or why there is
    /// none.
    LeaseForwardCacheOk = 46,
    /// `AuthorizedForwardPublish` followed by each record's key-and-headers
    /// block. An older owner refuses it rather than writing the records
    /// without their blocks.
    HeaderedForwardPublish = 51,
    /// `HeaderedForwardPublish` followed by the producer id and batch
    /// sequence it is applied under. An older owner refuses it rather than
    /// writing the batch without the sequence check.
    SequencedForwardPublish = 52,
    /// One Raft message for a member of a per-shard group: the correlation
    /// id, then a body the replication crate lays out. Sent only to a peer
    /// that offered [`PeerCapabilities::RAFT`].
    ///
    /// [`PeerCapabilities::RAFT`]: super::PeerCapabilities::RAFT
    Raft = 57,
    /// The answer to `Raft`, laid out the same way.
    RaftAnswer = 58,
    /// `AuthorizedForwardPublish` followed by the producer id and batch
    /// sequence: a sequenced forward with no key-and-headers block, which
    /// `SequencedForwardPublish` has no encoding for. Sent only to a peer
    /// that offered [`PeerCapabilities::PLAIN_SEQUENCED_FORWARDS`].
    ///
    /// [`PeerCapabilities::PLAIN_SEQUENCED_FORWARDS`]: super::PeerCapabilities::PLAIN_SEQUENCED_FORWARDS
    PlainSequencedForwardPublish = 64,
    /// `AuthorizedForwardPublish`, a byte saying whether each record's
    /// key-and-headers block follows, the blocks if so, then the producer id
    /// and the first record's sequence: each record is a batch of its own at
    /// the next sequence. Sent only to a peer that offered
    /// [`PeerCapabilities::RECORD_SEQUENCED_FORWARDS`].
    ///
    /// [`PeerCapabilities::RECORD_SEQUENCED_FORWARDS`]: super::PeerCapabilities::RECORD_SEQUENCED_FORWARDS
    RecordSequencedForwardPublish = 65,
    /// A forwarded publish or cache operation with the certificate chain its
    /// client presented to the forwarding broker: the correlation id, a
    /// count byte, each certificate as a u32 length and its DER, the inner
    /// kind and the inner body. Outermost, never nested. Sent only to a peer
    /// that offered [`PeerCapabilities::CLIENT_CERTS`].
    ///
    /// [`PeerCapabilities::CLIENT_CERTS`]: super::PeerCapabilities::CLIENT_CERTS
    ClientCertified = 66,
}

impl Kind {
    /// An unknown kind is rejected, never skipped: the kind selects how to read
    /// the body, so ignoring one means confidently misparsing it.
    pub fn from_u16(value: u16) -> Result<Self> {
        match value {
            1 => Ok(Kind::ForwardPublish),
            2 => Ok(Kind::ForwardPublishOk),
            3 => Ok(Kind::ForwardPublishError),
            4 => Ok(Kind::NotLeader),
            5 => Ok(Kind::Hello),
            6 => Ok(Kind::HelloOk),
            9 => Ok(Kind::ReplicateError),
            11 => Ok(Kind::ForwardCacheOp),
            12 => Ok(Kind::ForwardCacheOk),
            13 => Ok(Kind::ForwardCacheError),
            22 => Ok(Kind::AuthorizedForwardPublish),
            23 => Ok(Kind::AuthorizedForwardCacheOp),
            27 => Ok(Kind::HelloCapable),
            28 => Ok(Kind::HelloCapableOk),
            34 => Ok(Kind::ConditionalForwardCacheOp),
            35 => Ok(Kind::ConditionalForwardCacheOk),
            38 => Ok(Kind::Ping),
            39 => Ok(Kind::Pong),
            40 => Ok(Kind::Incarnated),
            45 => Ok(Kind::LeaseForwardCacheOp),
            46 => Ok(Kind::LeaseForwardCacheOk),
            51 => Ok(Kind::HeaderedForwardPublish),
            52 => Ok(Kind::SequencedForwardPublish),
            57 => Ok(Kind::Raft),
            58 => Ok(Kind::RaftAnswer),
            64 => Ok(Kind::PlainSequencedForwardPublish),
            65 => Ok(Kind::RecordSequencedForwardPublish),
            66 => Ok(Kind::ClientCertified),
            other => Err(Error::UnsupportedInternalKind(other)),
        }
    }
}

/// The frame envelope, decoded without resolving the kind.
///
/// [`InternalHeader::decode`] refuses a kind it does not know, which is right
/// for deciding how to read a body and wrong for deciding whether to keep the
/// stream. This says only what the frozen header says: the framing is ours, the
/// version is one we speak, and the body is this many bytes — enough to step
/// over a frame this build cannot interpret and answer for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameEnvelope {
    /// The raw discriminant, whether or not [`Kind`] knows it.
    pub kind: u16,
    pub length: u32,
}

impl FrameEnvelope {
    /// Read the envelope, checking only the magic and version.
    pub fn decode(buf: &Bytes) -> Result<Self> {
        if buf.len() < InternalHeader::LEN {
            return Err(Error::Incomplete);
        }
        let mut head = buf.slice(0..InternalHeader::LEN);
        if head.get_u32() != INTERNAL_MAGIC {
            return Err(Error::InvalidMagic);
        }
        let version = head.get_u16();
        if version != INTERNAL_VERSION {
            return Err(Error::UnsupportedVersion(version));
        }
        Ok(Self {
            kind: head.get_u16(),
            length: head.get_u32(),
        })
    }
}

/// Every body begins with its correlation id, and nothing may be added before
/// it.
///
/// That is what lets a responder answer a frame whose *kind* it does not know:
/// without the correlation id the refusal could not be matched to the request,
/// and the only remaining option would be to drop the connection.
/// `every_body_begins_with_its_correlation_id` holds every kind to it.
pub fn correlation_id_in(body: &[u8]) -> Option<u64> {
    body.get(..8)
        .map(|head| u64::from_be_bytes(head.try_into().expect("eight bytes")))
}
