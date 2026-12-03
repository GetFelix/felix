//! The openraft type configuration for the metadata group.
//!
//! Commands (`D`) and responses (`R`) are opaque byte vectors here on
//! purpose: this layer moves and persists them, and only the application
//! state machine knows what they mean. That keeps the consensus core and the
//! command set (#338) evolvable independently — a new command variant is not
//! a change to anything in `raft/`.

/// A command's bytes. openraft wants its data to be `Display`; the serialized
/// form is the plain byte array a `Vec<u8>` has, which is what every stored
/// log entry already holds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub(crate) struct Command(pub(crate) Vec<u8>);

impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "command of {} bytes", self.0.len())
    }
}

/// A member as the membership records it: where it is reached, and which
/// incarnation of its data directory speaks for it (`super::incarnation`).
/// `incarnation` is `None` until the member records it, and in entries
/// written before incarnations existed. `retired` lists the incarnations it
/// replaced, which no member answers again. `claims` counts the
/// incarnations the slot has recorded, so a member that has not applied
/// the latest claim can tell a newer incarnation from an older one.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct MemberNode {
    pub(crate) addr: String,
    pub(crate) incarnation: Option<String>,
    pub(crate) retired: Vec<String>,
    #[serde(default)]
    pub(crate) claims: u64,
}

impl MemberNode {
    /// A member at `addr` whose incarnation is not recorded yet.
    pub(crate) fn at(addr: String) -> Self {
        Self {
            addr,
            ..Self::default()
        }
    }
}

// A log id is a term and an index, so the leader id is the standard one:
// one leader per term.
openraft::declare_raft_types!(
    pub(crate) TypeConfig:
        D = Command,
        R = Vec<u8>,
        NodeId = u64,
        Node = MemberNode,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
);

/// Built in memory, sent from the stored file, received into a file of its
/// own: a snapshot is never held whole on the way through.
pub(crate) type SnapshotData = felix_storage::raft_log::SnapshotData;
pub(crate) type Raft = openraft::Raft<TypeConfig, super::store::StateMachineStore>;
/// What a vote names.
pub(crate) type LeaderId = openraft::type_config::alias::LeaderIdOf<TypeConfig>;
/// What a log id names: the term alone.
pub(crate) type CommittedLeaderId = openraft::type_config::alias::CommittedLeaderIdOf<TypeConfig>;
pub(crate) type LogId = openraft::LogId<CommittedLeaderId>;
pub(crate) type Vote = openraft::impls::Vote<LeaderId>;
pub(crate) type Membership = openraft::impls::Membership<u64, MemberNode>;
pub(crate) type Entry = openraft::impls::Entry<CommittedLeaderId, EntryPayload>;
pub(crate) type EntryPayload = openraft::impls::EntryPayload<Command, Membership>;
pub(crate) type StoredMembership = openraft::StoredMembership<CommittedLeaderId, Membership>;
pub(crate) type SnapshotMeta = openraft::storage::SnapshotMeta<CommittedLeaderId, Membership>;
pub(crate) type Snapshot = openraft::storage::Snapshot<CommittedLeaderId, Membership, SnapshotData>;

/// The log id of `term` at `index`.
#[cfg(test)]
pub(crate) fn test_log_id(term: u64, index: u64) -> LogId {
    LogId::new(term.into(), index)
}
