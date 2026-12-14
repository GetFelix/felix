//! The exchange that opens every peer connection.

use super::PeerCapabilities;

/// The first message on a peer connection, naming who is calling.
///
/// Sent before any request so a version or identity mismatch is found while the
/// connection is being established rather than on the first forwarded publish,
/// which would otherwise have to be failed and retried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hello {
    pub correlation_id: u64,
    /// The caller's cluster identity, as the catalog knows it.
    pub node_id: String,
    /// What the caller can do. `None` sends the original `Hello`, byte for
    /// byte; `Some` sends `HelloCapable`, which a peer that predates it
    /// refuses as an unknown kind, and the caller then says `Hello` instead.
    pub capabilities: Option<PeerCapabilities>,
}

/// The responder accepted the handshake and names itself.
///
/// The caller checks this against the node id it dialled. An address the
/// catalog has since reassigned answers with a different id, which is a
/// connection to the wrong broker regardless of whether it would have served
/// the request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HelloOk {
    pub correlation_id: u64,
    pub node_id: String,
    /// What the responder can do, answered only to a `HelloCapable`: a
    /// plain `Hello` gets the original `HelloOk`.
    pub capabilities: Option<PeerCapabilities>,
    /// The responder's storage identity: travels as 16 bytes after the
    /// capability bits, present exactly when those bits include
    /// [`PeerCapabilities::STORAGE_IDENTITY`].
    pub identity: Option<[u8; 16]>,
    /// The responder's node incarnation, when the capability bits include
    /// [`PeerCapabilities::NODE_INCARNATION`]: a byte after the identity, 1
    /// followed by the incarnation as 8 bytes, or 0 alone for a responder
    /// that has not registered yet. Must be `None` without the bit.
    pub incarnation: Option<u64>,
    /// The Raft body layouts the responder reads and writes, when the
    /// capability bits include [`PeerCapabilities::RAFT_LAYOUTS`]: two bytes
    /// after the incarnation, lowest then highest. Must be `None` without
    /// the bit.
    pub raft_layouts: Option<RaftLayouts>,
    /// The responder's listener for Raft heartbeats and votes, when the
    /// capability bits include [`PeerCapabilities::RAFT_CONTROL_PORT`]: four
    /// bytes after the layouts. Must be `None` without the bit.
    pub raft_control: Option<RaftControl>,
}

/// Where a responder takes Raft heartbeats and votes: `port`, on the address
/// that reached `listener`, the port its first listener bound. A caller that
/// dialled another port went through something that maps ports, which would
/// not carry the second one, and keeps to the first listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RaftControl {
    pub listener: u16,
    pub port: u16,
}

/// An inclusive range of Raft body layouts, as a peer states it in its
/// handshake. Never empty and never includes 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RaftLayouts {
    lowest: u8,
    highest: u8,
}

impl RaftLayouts {
    /// `None` for an empty range or one that starts at 0, which no build
    /// writes.
    pub const fn new(lowest: u8, highest: u8) -> Option<Self> {
        if lowest == 0 || lowest > highest {
            return None;
        }
        Some(Self { lowest, highest })
    }

    pub const fn lowest(self) -> u8 {
        self.lowest
    }

    pub const fn highest(self) -> u8 {
        self.highest
    }

    pub const fn contains(self, layout: u8) -> bool {
        self.lowest <= layout && layout <= self.highest
    }

    /// The highest layout both ranges hold, or `None` when they share none.
    pub fn common(self, other: Self) -> Option<u8> {
        let highest = self.highest.min(other.highest);
        (self.lowest.max(other.lowest) <= highest).then_some(highest)
    }
}

impl std::fmt::Display for RaftLayouts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.lowest == self.highest {
            write!(f, "{}", self.lowest)
        } else {
            write!(f, "{}..={}", self.lowest, self.highest)
        }
    }
}

/// A follower checking that the leader of a shard it follows is reachable.
/// Carries nothing else: the answer is the whole point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ping {
    pub correlation_id: u64,
}

/// The answer to [`Ping`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pong {
    pub correlation_id: u64,
}
