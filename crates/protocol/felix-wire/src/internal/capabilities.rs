//! What a peer says it can do, in the handshake.
//!
//! Retired bits are listed in `retired.rs` and never used again.

/// What a peer can do beyond the protocol every build speaks.
///
/// Carried by `Hello` and `HelloOk` once a peer knows the bits exist. Unlike a
/// client frame's flags these select no layout: each bit says a peer answers
/// some request, so a bit this build does not know is kept, never asked
/// about, rather than refused.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct PeerCapabilities(u64);

impl PeerCapabilities {
    /// Nothing beyond the base protocol: what a peer that predates the bits
    /// can do.
    pub const NONE: Self = Self(0);
    /// Answers a forwarded publish with the offsets the batch landed at, and
    /// with an empty range when the stream has no log (see
    /// [`ForwardPublishOk::offsets`]). An owner without it answered an
    /// ephemeral stream's batch with `0..=0`, which reads as a real offset.
    ///
    /// [`ForwardPublishOk::offsets`]: super::ForwardPublishOk::offsets
    pub const FORWARD_OFFSETS: Self = Self(1 << 3);
    /// Answers [`Ping`](super::Ping), so a follower can tell a leader that
    /// is quiet from one it cannot reach.
    pub const PING: Self = Self(1 << 7);
    /// Answers a `HelloCapable` offering this bit with its storage identity,
    /// which a restart keeps and a wiped data directory changes
    /// ([`HelloOk::identity`]).
    ///
    /// [`HelloOk::identity`]: super::HelloOk::identity
    pub const STORAGE_IDENTITY: Self = Self(1 << 10);
    /// Answers a `HelloCapable` offering this bit with the node incarnation
    /// it holds from its last registration, or with none before it has
    /// registered ([`HelloOk::incarnation`]), and closes the connections
    /// it answered once its incarnation changes.
    ///
    /// [`HelloOk::incarnation`]: super::HelloOk::incarnation
    pub const NODE_INCARNATION: Self = Self(1 << 11);
    /// Offered by a caller that replaces a request stream it gets no answer
    /// on. A listener may then drop a stream whose handler overran the
    /// request timeout; to a caller without it, the stream is kept and the
    /// late answer still sent.
    pub const LANE_RENEWAL: Self = Self(1 << 12);
    /// Reads a forwarded publish or cache op in a [`Kind::Incarnated`]
    /// envelope, and refuses one whose incarnation is not the one its own
    /// route names for the shard.
    ///
    /// [`Kind::Incarnated`]: super::Kind::Incarnated
    pub const FORWARD_INCARNATION: Self = Self(1 << 13);
    /// Reads a forwarded publish that carries each record's key-and-headers
    /// block ([`ForwardPublish::headers`]). Kept when the hybrid's batch bits
    /// were retired: `HeaderedForwardPublish` and `SequencedForwardPublish`
    /// are sent only to a peer that offers it.
    ///
    /// [`ForwardPublish::headers`]: super::ForwardPublish::headers
    pub const RECORD_HEADERS: Self = Self(1 << 17);
    /// Reads a forwarded publish that names its producer id and batch
    /// sequence ([`ForwardPublish::producer`]) and applies it as that
    /// producer's idempotent batch, so a re-sent batch already in the log is
    /// answered with its offsets instead of written twice.
    ///
    /// [`ForwardPublish::producer`]: super::ForwardPublish::producer
    pub const SEQUENCED_FORWARDS: Self = Self(1 << 18);
    /// Offered by a caller that reads [`ReplicateError::reason`], so a
    /// refusal to it carries the reason as fields after its detail. To any
    /// other caller the refusal goes without them.
    ///
    /// [`ReplicateError::reason`]: super::ReplicateError::reason
    pub const REFUSAL_REASONS: Self = Self(1 << 19);
    /// Answers [`RaftCall`](super::RaftCall) for the per-shard Raft groups
    /// it holds. Offered only by a broker that runs the group runtime; a
    /// peer without it is never sent a Raft message.
    pub const RAFT: Self = Self(1 << 23);
    /// Reads `PlainSequencedForwardPublish`: a sequenced forward whose
    /// records carry no key-and-headers block. Offered with
    /// `SEQUENCED_FORWARDS`, whose kind cannot carry a batch without one.
    pub const PLAIN_SEQUENCED_FORWARDS: Self = Self(1 << 25);
    /// Reads `RecordSequencedForwardPublish`: a sequenced forward whose
    /// records each take their own sequence, from the one it names. An owner
    /// on Raft proposes them back to back and answers once all commit. A
    /// sender sends each record on its own to an owner without it.
    pub const RECORD_SEQUENCED_FORWARDS: Self = Self(1 << 26);
    /// Reads a forward wrapped in [`ClientCertified`](super::ClientCertified)
    /// and checks the client's chain against its own client CA. Offered only
    /// by a broker that binds token subjects to client certificates.
    pub const CLIENT_CERTS: Self = Self(1 << 27);
    /// Reads a Raft body that holds many groups' heartbeats for its members
    /// and answers it with one result per heartbeat, in order. Offered with
    /// `RAFT`; a peer without it is sent each heartbeat on its own.
    pub const RAFT_BEATS: Self = Self(1 << 28);
    /// Answers a `HelloCapable` offering this bit with the Raft body layouts
    /// it reads and writes ([`HelloOk::raft_layouts`]), when it offers
    /// `RAFT`. A caller sends a Raft message only in a layout the range
    /// holds.
    ///
    /// [`HelloOk::raft_layouts`]: super::HelloOk::raft_layouts
    pub const RAFT_LAYOUTS: Self = Self(1 << 29);
    /// Serves a re-formed stream group's base, the records from the floor
    /// through the base's last entry, to a learner that asks for it in
    /// bounded chunks. Offered with `RAFT`; a learner pulls only from a
    /// voter that offers it, and with none stays a learner.
    pub const RAFT_BASE_PULL: Self = Self(1 << 30);
    /// Answers a `HelloCapable` offering this bit with the port of a second
    /// listener for Raft heartbeats and votes, when it has one
    /// ([`HelloOk::raft_control`]). A caller may send those there, at the
    /// address it dialled, and everything else on the first.
    ///
    /// [`HelloOk::raft_control`]: super::HelloOk::raft_control
    pub const RAFT_CONTROL_PORT: Self = Self(1 << 31);
    /// Compares the incarnation a forward names with the Raft group it
    /// serves the forward through, and refuses another one's. A peer with
    /// `FORWARD_INCARNATION` alone reads the name and may ignore it on a
    /// Raft shard, as the 0.8 previews do. Offered so that a later release
    /// can require it; nothing asks for it yet.
    pub const RAFT_FORWARD_INCARNATION: Self = Self(1 << 32);
    /// Answers a follower's read index with the entry it stands for as well
    /// as the offset, which a head trim or a group write does not move.
    /// Offered with `RAFT`; a follower whose leader lacks it leaves its
    /// reads to the leader.
    pub const RAFT_READ_POINT: Self = Self(1 << 33);

    /// What every 0.8 broker offers as a listener, whatever its
    /// configuration. A caller refuses a peer whose `HelloOk` lacks any of
    /// it, so nothing below it needs a fallback for an older owner.
    pub const BASELINE: Self = Self::FORWARD_OFFSETS
        .union(Self::PING)
        .union(Self::FORWARD_INCARNATION)
        .union(Self::RECORD_HEADERS)
        .union(Self::SEQUENCED_FORWARDS)
        .union(Self::PLAIN_SEQUENCED_FORWARDS)
        .union(Self::RECORD_SEQUENCED_FORWARDS);

    pub fn from_bits(bits: u64) -> Self {
        Self(bits)
    }

    pub fn bits(self) -> u64 {
        self.0
    }

    /// Whether every bit of `other` is set here.
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}
