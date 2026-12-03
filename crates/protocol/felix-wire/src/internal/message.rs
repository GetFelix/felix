//! The decoded internal message, and the shard reference most of them carry.

use super::{
    ClientCertified, ForwardCacheError, ForwardCacheOk, ForwardCacheOp, ForwardPublish,
    ForwardPublishError, ForwardPublishOk, Hello, HelloOk, Kind, LeaseForwardCacheOk, NotLeader,
    PeerCapabilities, Ping, Pong, RaftAnswer, RaftCall, ReplicateError,
};

/// A decoded internal message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InternalMessage {
    ForwardPublish(ForwardPublish),
    ForwardPublishOk(ForwardPublishOk),
    ForwardPublishError(ForwardPublishError),
    NotLeader(NotLeader),
    Hello(Hello),
    HelloOk(HelloOk),
    ReplicateError(ReplicateError),
    ForwardCacheOp(ForwardCacheOp),
    ForwardCacheOk(ForwardCacheOk),
    ForwardCacheError(ForwardCacheError),
    Ping(Ping),
    Pong(Pong),
    /// A conditional put that asks the owner to mint a lease token. The body
    /// is `ForwardCacheOp`'s, always with a condition.
    LeaseForwardCacheOp(ForwardCacheOp),
    LeaseForwardCacheOk(LeaseForwardCacheOk),
    Raft(RaftCall),
    RaftAnswer(RaftAnswer),
    ClientCertified(ClientCertified),
}

impl InternalMessage {
    /// The kind this message is sent as.
    pub fn kind(&self) -> Kind {
        match self {
            // A named producer decides the kind first: dropping it would lose
            // the owner's duplicate check. Then the credential, so a
            // forwarder that has one always sends the kind an owner will
            // check it on.
            Self::ForwardPublish(m) if m.producer.is_some_and(|p| p.per_record) => {
                Kind::RecordSequencedForwardPublish
            }
            Self::ForwardPublish(m) if m.producer.is_some() => {
                if m.headers
                    .as_deref()
                    .is_some_and(super::replicate::any_block)
                {
                    Kind::SequencedForwardPublish
                } else {
                    Kind::PlainSequencedForwardPublish
                }
            }
            Self::ForwardPublish(m)
                if m.headers
                    .as_deref()
                    .is_some_and(super::replicate::any_block) =>
            {
                Kind::HeaderedForwardPublish
            }
            Self::ForwardPublish(m) if m.credential.is_empty() => Kind::ForwardPublish,
            Self::ForwardPublish(_) => Kind::AuthorizedForwardPublish,
            Self::ForwardPublishOk(_) => Kind::ForwardPublishOk,
            Self::ForwardPublishError(_) => Kind::ForwardPublishError,
            Self::NotLeader(_) => Kind::NotLeader,
            Self::Hello(m) if m.capabilities.is_none() => Kind::Hello,
            Self::Hello(_) => Kind::HelloCapable,
            Self::HelloOk(m) if m.capabilities.is_none() => Kind::HelloOk,
            Self::HelloOk(_) => Kind::HelloCapableOk,
            Self::ReplicateError(_) => Kind::ReplicateError,
            Self::ForwardCacheOp(m) if m.condition.is_some() => Kind::ConditionalForwardCacheOp,
            Self::ForwardCacheOp(m) if m.credential.is_empty() => Kind::ForwardCacheOp,
            Self::ForwardCacheOp(_) => Kind::AuthorizedForwardCacheOp,
            Self::ForwardCacheOk(m) if m.outcome.is_some() => Kind::ConditionalForwardCacheOk,
            Self::ForwardCacheOk(_) => Kind::ForwardCacheOk,
            Self::ForwardCacheError(_) => Kind::ForwardCacheError,
            Self::Ping(_) => Kind::Ping,
            Self::Pong(_) => Kind::Pong,
            Self::LeaseForwardCacheOp(_) => Kind::LeaseForwardCacheOp,
            Self::LeaseForwardCacheOk(_) => Kind::LeaseForwardCacheOk,
            Self::Raft(_) => Kind::Raft,
            Self::RaftAnswer(_) => Kind::RaftAnswer,
            Self::ClientCertified(_) => Kind::ClientCertified,
        }
    }

    /// The capability a peer must have offered to be sent this message, if
    /// any. The pool refuses to send one the peer did not offer.
    pub fn required_capability(&self) -> Option<PeerCapabilities> {
        match self {
            Self::ClientCertified(m) => Some(
                m.message
                    .required_capability()
                    .map_or(PeerCapabilities::CLIENT_CERTS, |inner| {
                        inner.union(PeerCapabilities::CLIENT_CERTS)
                    }),
            ),
            Self::Raft(_) | Self::RaftAnswer(_) => Some(PeerCapabilities::RAFT),
            _ => match self.kind() {
                Kind::HeaderedForwardPublish => Some(PeerCapabilities::RECORD_HEADERS),
                Kind::SequencedForwardPublish => Some(
                    PeerCapabilities::RECORD_HEADERS.union(PeerCapabilities::SEQUENCED_FORWARDS),
                ),
                Kind::PlainSequencedForwardPublish => Some(
                    PeerCapabilities::SEQUENCED_FORWARDS
                        .union(PeerCapabilities::PLAIN_SEQUENCED_FORWARDS),
                ),
                Kind::RecordSequencedForwardPublish => {
                    Some(PeerCapabilities::RECORD_SEQUENCED_FORWARDS)
                }
                _ => None,
            },
        }
    }

    /// Whether this is a forwarded publish or cache operation, bare or inside
    /// a [`ClientCertified`] envelope.
    pub fn is_forward_request(&self) -> bool {
        match self {
            Self::ForwardPublish(_) | Self::ForwardCacheOp(_) | Self::LeaseForwardCacheOp(_) => {
                true
            }
            Self::ClientCertified(m) => m.message.is_forward_request(),
            _ => false,
        }
    }

    /// The shard a forwarded request is about: the requests an
    /// [`Kind::Incarnated`] frame may carry.
    pub fn incarnated_shard(&self) -> Option<&ShardRef> {
        match self {
            Self::ForwardPublish(m) => Some(&m.shard),
            Self::ForwardCacheOp(m) | Self::LeaseForwardCacheOp(m) => Some(&m.shard),
            _ => None,
        }
    }

    pub(super) fn incarnated_shard_mut(&mut self) -> Option<&mut ShardRef> {
        match self {
            Self::ForwardPublish(m) => Some(&mut m.shard),
            Self::ForwardCacheOp(m) | Self::LeaseForwardCacheOp(m) => Some(&mut m.shard),
            _ => None,
        }
    }

    /// The id this message answers, or carries if it is a request.
    ///
    /// Every message has one, which is what makes the request lifecycle
    /// unambiguous: a response can always be matched or discarded, never left
    /// pending.
    pub fn correlation_id(&self) -> u64 {
        match self {
            Self::ForwardPublish(m) => m.correlation_id,
            Self::ForwardPublishOk(m) => m.correlation_id,
            Self::ForwardPublishError(m) => m.correlation_id,
            Self::NotLeader(m) => m.correlation_id,
            Self::Hello(m) => m.correlation_id,
            Self::HelloOk(m) => m.correlation_id,
            Self::ReplicateError(m) => m.correlation_id,
            Self::ForwardCacheOp(m) => m.correlation_id,
            Self::ForwardCacheOk(m) => m.correlation_id,
            Self::ForwardCacheError(m) => m.correlation_id,
            Self::Ping(m) => m.correlation_id,
            Self::Pong(m) => m.correlation_id,
            Self::LeaseForwardCacheOp(m) => m.correlation_id,
            Self::LeaseForwardCacheOk(m) => m.correlation_id,
            Self::Raft(m) => m.correlation_id,
            Self::RaftAnswer(m) => m.correlation_id,
            Self::ClientCertified(m) => m.message.correlation_id(),
        }
    }
}

/// Which shard a forwarded request is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardRef {
    pub tenant_id: String,
    pub namespace: String,
    pub stream: String,
    pub shard: u32,
    /// The assignment generation the requester resolved against.
    ///
    /// The owner compares this with its own. Equal proceeds; either mismatch is
    /// an explicit typed answer, and never a successful ownership claim.
    pub generation: u64,
    /// The stream or cache incarnation the request is for: the one the
    /// requester's route named on a forward. `Some` travels as
    /// [`Kind::Incarnated`] around the request's own kind; `None` is the
    /// request's kind byte for byte.
    pub incarnation: Option<u64>,
}
