//! What names a group and a member, and the openraft type config every
//! shard group shares.

use felix_storage::log::Index;
use felix_storage::log::position::one_per_entry;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::fmt;
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use felix_storage::log::{ProducerBatch, RecordMark};
use felix_storage::raft_log::WrittenToken;
use openraft::errors::MembershipError;
use openraft::impls::{ChangeMembers, EmptyNode};
use openraft::membership::{
    NodeRef, NodeRole, RaftMembership, RaftMembershipEdit, RaftMembershipEditOps,
};
use serde::{Deserialize, Serialize};

use super::membership::TargetVersion;
use crate::ShardKey;

/// One Raft group: a shard, and how many times its group has been re-formed.
///
/// The epoch starts at 0. Messages carry it, so members of two epochs of
/// one shard never hear each other. A stream shard's broker uses the
/// stream's incarnation.
///
/// openraft's router clones the id for every message, so the shard key is
/// shared and a clone allocates nothing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GroupId {
    pub shard: Arc<ShardKey>,
    pub epoch: u64,
}

impl GroupId {
    pub fn new(shard: ShardKey, epoch: u64) -> Self {
        Self {
            shard: Arc::new(shard),
            epoch,
        }
    }
}

impl fmt::Display for GroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ShardKey {
            tenant_id,
            namespace,
            stream,
            shard,
            kind,
        } = &*self.shard;
        write!(
            f,
            "{tenant_id}/{namespace}/{stream}/{shard} ({kind:?}, epoch {})",
            self.epoch
        )
    }
}

/// One member of a group: a broker, and which copy of the shard it holds.
///
/// The copy id is minted in the shard's directory when a member is first
/// made there, so a copy that lost its directory comes back as a member Raft
/// has never seen. `felix_storage::raft_copy` mints it, and
/// [`super::GroupRuntime::open_copy`] reads it from the directory.
///
/// openraft clones member ids many times per heartbeat (its metrics hold
/// several maps keyed by them), so the broker name is shared: a clone
/// allocates nothing.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MemberId {
    pub broker: Arc<str>,
    pub copy: u64,
}

impl MemberId {
    pub fn new(broker: impl Into<Arc<str>>, copy: u64) -> Self {
        Self {
            broker: broker.into(),
            copy,
        }
    }
}

impl fmt::Display for MemberId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}#{}", self.broker, self.copy)
    }
}

/// The idempotent producer's batch an entry holds: a single record, or a
/// batch entry's records ([`Command::packed`]). Stored as the record's
/// mark, so every member's log knows the producer's place the way the
/// leader's does.
///
/// A batch is always one entry, so it is held whole or not at all, and a
/// re-send is either a duplicate or new.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ProducerMark {
    pub(crate) producer_id: u64,
    pub(crate) sequence: u64,
}

impl ProducerMark {
    /// The mark a single record is stored with. A batch entry's mark is
    /// [`RecordMark::Batch`], made by `codec::batch_mark`.
    pub(crate) fn record_mark(mark: Option<Self>) -> RecordMark {
        match mark {
            None => RecordMark::None,
            Some(Self {
                producer_id,
                sequence,
            }) => RecordMark::Opens(ProducerBatch {
                producer_id,
                sequence,
                len: 1,
            }),
        }
    }

    /// The producer mark a stored single record carries, if it carries one.
    /// Only a batch of one record is stored with its own mark. A record
    /// that opens a batch of more, continues one, or is a piece of one is
    /// refused: no Raft leader writes one any more, and reading it as a
    /// plain record would let part of a batch pass for all of it.
    pub(crate) fn of_record(mark: RecordMark) -> io::Result<Option<Self>> {
        match mark {
            RecordMark::Opens(ProducerBatch {
                producer_id,
                sequence,
                len: 1,
            }) => Ok(Some(Self {
                producer_id,
                sequence,
            })),
            RecordMark::Opens(ProducerBatch { len, .. }) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("a Raft log holds a record that opens a batch of {len} records"),
            )),
            RecordMark::Continues => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a Raft log holds a record that continues a batch without naming it",
            )),
            RecordMark::Piece(_) | RecordMark::CondPiece(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a Raft log holds a piece of a batch, written by a build before batch entries",
            )),
            _ => Ok(None),
        }
    }
}

/// One record of a shard, as an entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Command {
    pub(crate) timestamp_micros: u64,
    pub(crate) payload: Bytes,
    /// Set on an idempotent producer's batch: a single record, or a batch
    /// entry's records.
    pub(crate) producer: Option<ProducerMark>,
    /// Set on a conditional publish: the offset the record must be written
    /// at. The propose task sends it with a precondition that makes any
    /// other index unreachable. Written at one all the same, the leader's
    /// log stores a blank entry there instead ([`Self::blank_at`]) and
    /// followers copy it. Never set
    /// on a command read back
    /// from the log, which holds only the outcome.
    pub(crate) expected: Option<u64>,
    /// Set on a head trim: the floor reads stop below once the entry is
    /// committed. The payload is the trim's headers. A client's trim is
    /// conditional, proposed with `expected` set; retention's is not, since
    /// its floor is at or below the tail it was proposed at, so at or below
    /// any index the entry takes. Read back from the log it holds `trim`
    /// alone.
    pub(crate) trim: Option<u64>,
    /// Set on an atomic commit: the payload is the encoded commit record (an
    /// event and its state updates), stored with the log's commit mark so
    /// every member's state view is rebuilt from the same record.
    pub(crate) commit: bool,
    /// Set on a consumer group's write: the payload is the encoded group
    /// entry (`felix_broker::GroupEntry`), stored with the log's group mark
    /// so every member folds the same writes into its group table.
    pub(crate) group: bool,
    /// The principal that published the record, stored with it.
    pub(crate) publisher: Option<Bytes>,
    /// The record's encoded key and headers block, stored as given. Boxed
    /// as the log's own record boxes it, so a command without one stays as
    /// small as before.
    pub(crate) headers: Option<Box<Bytes>>,
    /// Set by a proposer that waits to hear where the record was written.
    /// It rides on the entry from `client_write` to the leader's own append
    /// and nowhere else: it is not in the record and not in a message, so a
    /// follower's command, and one read back from the log, has none.
    #[serde(skip)]
    pub(crate) written: Option<WrittenToken>,
    /// Set on the offset-rule marker, which names nothing else and holds no
    /// record. Entries after the first marker in a log take one offset per
    /// record they hold, so an entry that holds none takes none; later
    /// markers change nothing. See `docs/per-shard-raft.md`, "The offset
    /// rule".
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) offset_rule: bool,
    /// Set on a publish of several records proposed as one entry: how many
    /// records `payload` packs, in a frame's record layout
    /// (`felix_storage::segment::frame::PackedRecords`), each with its own
    /// time, headers and publisher. Zero for an entry of one record, which
    /// is stored as it always was. A batch entry names no publisher or
    /// headers of its own, and its producer mark is the whole batch's.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(crate) packed: u32,
}

fn is_zero(count: &u32) -> bool {
    *count == 0
}

/// The same record, whoever waits on it.
impl PartialEq for Command {
    fn eq(&self, other: &Self) -> bool {
        // Destructured so a new field has to be placed here.
        let Self {
            timestamp_micros,
            payload,
            producer,
            expected,
            trim,
            commit,
            group,
            publisher,
            headers,
            written: _,
            offset_rule,
            packed,
        } = self;
        *timestamp_micros == other.timestamp_micros
            && *payload == other.payload
            && *producer == other.producer
            && *expected == other.expected
            && *trim == other.trim
            && *commit == other.commit
            && *group == other.group
            && *publisher == other.publisher
            && *headers == other.headers
            && *offset_rule == other.offset_rule
            && *packed == other.packed
    }
}

impl Eq for Command {}

impl Command {
    /// Whether the command, as an entry whose base offset is `offset`,
    /// holds no record: a conditional publish that did not land at its
    /// expected offset. It depends on the entry and the log below it alone,
    /// so the leader's append cannot store the record elsewhere, and an
    /// entry a later leader cuts takes its outcome with it.
    pub(crate) fn blank_at(&self, offset: u64) -> bool {
        self.expected.is_some_and(|expected| expected != offset)
    }

    /// Whether the command, as an entry whose base offset is `offset`,
    /// holds a client record. A trim holds only its floor and headers, and
    /// a group's write only the group's.
    pub(crate) fn holds_record_at(&self, offset: u64) -> bool {
        self.trim.is_none() && !self.group && !self.offset_rule && !self.blank_at(offset)
    }

    /// The records the command holds as an entry, when it holds any: the
    /// packed count for a batch entry, one otherwise.
    pub(crate) fn records(&self) -> u32 {
        self.packed.max(1)
    }

    /// The offset-rule marker a leader proposes once its fleet finalized
    /// `raft_snapshot_offsets`. Its frame stores no time, so it has none.
    pub(crate) fn offset_rule_marker() -> Self {
        Self {
            timestamp_micros: 0,
            payload: Bytes::new(),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
            offset_rule: true,
            packed: 0,
        }
    }

    /// Whether the command is a marker that names nothing else, the only
    /// marker the codec and the wire take.
    pub(crate) fn is_bare_marker(&self) -> bool {
        self.offset_rule
            && self.timestamp_micros == 0
            && self.payload.is_empty()
            && self.producer.is_none()
            && self.expected.is_none()
            && self.trim.is_none()
            && !self.commit
            && !self.group
            && self.publisher.is_none()
            && self.headers.is_none()
            && self.packed == 0
    }
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.trim {
            Some(before) => write!(f, "trim below {before}"),
            None if self.commit => write!(f, "commit of {} bytes", self.payload.len()),
            None if self.group => write!(f, "group write of {} bytes", self.payload.len()),
            None if self.offset_rule => write!(f, "offset-rule marker"),
            None if self.packed > 0 => write!(
                f,
                "batch of {} records in {} bytes",
                self.packed,
                self.payload.len()
            ),
            None => write!(f, "record of {} bytes", self.payload.len()),
        }
    }
}

/// What applying an entry answers: its base offset and the offset after
/// it, which the entry's index does not tell once an entry can take other
/// than one offset. Plain offsets rather than options, since the answer is
/// moved once per record and a larger one costs a copy each time.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Applied {
    pub(crate) base: u64,
    pub(crate) end: u64,
}

impl Applied {
    /// The answer of a group that keeps no offsets of its own, whose
    /// offsets are its indexes.
    pub(crate) fn of_index(index: u64) -> Self {
        Self {
            base: one_per_entry::offset_at(Index::new(index)),
            end: one_per_entry::offset_after(Index::new(index)),
        }
    }
}

/// The voter sets and learners of a group, as openraft's own type holds them.
pub(crate) type Sets = openraft::impls::Membership<MemberId, EmptyNode>;

/// A group's membership: who votes and who only receives the log, and the
/// version of the target it was made from. The version rides in the
/// membership entry itself, so it is committed, replicated and kept through
/// a snapshot with the sets it describes.
///
/// Quorums are openraft's, taken from the sets alone. The version changes
/// no vote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "StoredSets", into = "StoredSets")]
pub(crate) struct Membership {
    sets: Sets,
    version: TargetVersion,
    /// openraft's answer to `get_node` for every member, taken from `sets`
    /// when the value is built. openraft asks several times per append and
    /// derives roles and voter flags from the voter sets on each ask. The
    /// fields are private and never change after the build, so the table
    /// always describes these exact sets and there is nothing to invalidate.
    nodes: BTreeMap<MemberId, NodeFacts>,
}

/// One member's place in a membership, as openraft's `NodeRef` gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct NodeFacts {
    role: NodeRole,
    is_read_voter: bool,
    is_write_voter: bool,
}

/// How a membership is serialized: its sets and version, without the table
/// derived from them.
#[derive(Serialize, Deserialize)]
struct StoredSets {
    sets: Sets,
    version: TargetVersion,
}

/// The node every member carries. Members of a shard group carry no
/// metadata.
static EMPTY_NODE: EmptyNode = EmptyNode {};

#[cfg(test)]
thread_local! {
    /// How many times openraft's per-member derivation ran on this thread.
    /// A group's openraft tasks all run on its group thread, so a test
    /// reads one member's count there.
    pub(crate) static DERIVED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// openraft's own `get_node` on the sets: a map lookup and three scans of
/// the voter sets.
fn derive(sets: &Sets, node_id: &MemberId) -> Option<NodeFacts> {
    #[cfg(test)]
    DERIVED.set(DERIVED.get() + 1);
    let node = RaftMembership::get_node(sets, node_id)?;
    Some(NodeFacts {
        role: node.role,
        is_read_voter: node.is_read_voter,
        is_write_voter: node.is_write_voter,
    })
}

impl Membership {
    /// `voters` is one set, or two during a joint change. Every member of
    /// them and of `learners` is in the membership.
    pub(crate) fn new(
        voters: Vec<BTreeSet<MemberId>>,
        learners: BTreeSet<MemberId>,
        version: TargetVersion,
    ) -> Self {
        let members: BTreeSet<MemberId> =
            voters.iter().flatten().cloned().chain(learners).collect();
        Self::of(Sets::new_with_defaults(voters, members), version)
    }

    /// Every membership is built here, so its table is always the one its
    /// sets give.
    fn of(sets: Sets, version: TargetVersion) -> Self {
        let nodes = RaftMembership::node_ids(&sets)
            .filter_map(|id| derive(&sets, &id).map(|facts| (id, facts)))
            .collect();
        Self {
            sets,
            version,
            nodes,
        }
    }

    pub(crate) fn version(&self) -> TargetVersion {
        self.version
    }

    /// The voter sets: one, or two during a joint change.
    pub(crate) fn get_joint_config(&self) -> &Vec<BTreeSet<MemberId>> {
        self.sets.get_joint_config()
    }

    pub(crate) fn voter_ids(&self) -> impl Iterator<Item = MemberId> {
        self.sets.voter_ids()
    }

    /// The members that are not voters.
    pub(crate) fn learner_ids(&self) -> impl Iterator<Item = MemberId> + '_ {
        self.sets.non_write_voter_ids()
    }

    /// openraft's `get_node` answer worked out from the sets now, for tests
    /// that check the table against it.
    #[cfg(test)]
    pub(crate) fn derived_node(&self, node_id: &MemberId) -> Option<NodeRef<'_, EmptyNode>> {
        RaftMembership::get_node(&self.sets, node_id)
    }
}

impl Default for Membership {
    fn default() -> Self {
        Self::of(Sets::default(), TargetVersion::default())
    }
}

impl From<StoredSets> for Membership {
    fn from(stored: StoredSets) -> Self {
        Self::of(stored.sets, stored.version)
    }
}

impl From<Membership> for StoredSets {
    fn from(membership: Membership) -> Self {
        Self {
            sets: membership.sets,
            version: membership.version,
        }
    }
}

/// A group formed from its first set carries the zero version, which no
/// target is older than.
impl From<BTreeSet<MemberId>> for Membership {
    fn from(voters: BTreeSet<MemberId>) -> Self {
        Self::new(vec![voters], BTreeSet::new(), TargetVersion::default())
    }
}

impl fmt::Display for Membership {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} at version {}", self.sets, self.version)
    }
}

impl RaftMembership for Membership {
    type NodeId = MemberId;
    type Node = EmptyNode;
    type QuorumSet = <Sets as RaftMembership>::QuorumSet;
    type Iter = <Sets as RaftMembership>::Iter;

    fn read_quorum_set(&self) -> Self::QuorumSet {
        self.sets.read_quorum_set()
    }

    fn write_quorum_set(&self) -> Self::QuorumSet {
        self.sets.write_quorum_set()
    }

    // openraft's own answer. The version must never make a change direct
    // that the voter sets need a joint for.
    fn supports_direct_transition_to(&self, other: &Self) -> bool {
        self.sets.supports_direct_transition_to(&other.sets)
    }

    fn get_node(&self, node_id: &MemberId) -> Option<NodeRef<'_, EmptyNode>> {
        let facts = self.nodes.get(node_id)?;
        Some(NodeRef {
            node: &EMPTY_NODE,
            role: facts.role,
            is_read_voter: facts.is_read_voter,
            is_write_voter: facts.is_write_voter,
        })
    }

    fn node_ids(&self) -> Self::Iter {
        RaftMembership::node_ids(&self.sets)
    }

    // The joint on the way to `goal` is made from `goal`'s target, so it
    // carries that version: a leader that finds the joint must not take an
    // older target for newer than it.
    fn joint_with(&self, goal: &Self) -> Self {
        Self::of(self.sets.joint_with(&goal.sets), goal.version)
    }
}

/// A change to a group's membership, and the version the result carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MembershipEdit {
    change: ChangeMembers<MemberId, EmptyNode>,
    /// `None` keeps the version of the membership the edit is applied to.
    version: Option<TargetVersion>,
}

impl MembershipEdit {
    /// Add `member` as a learner, at the version the membership has.
    pub(crate) fn learner(member: MemberId) -> Self {
        <Self as RaftMembershipEditOps<Membership>>::add_learner(member, EmptyNode {})
    }

    /// Make `voters` the only voters, at `version`. Every one of them must
    /// already be a member.
    pub(crate) fn voters(voters: BTreeSet<MemberId>, version: TargetVersion) -> Self {
        Self {
            change: ChangeMembers::ReplaceAllVoters(voters),
            version: Some(version),
        }
    }

    /// Leave a joint membership for `voters`, its new set, at the version
    /// the joint carries.
    pub(crate) fn flatten(voters: BTreeSet<MemberId>) -> Self {
        Self {
            change: ChangeMembers::ReplaceAllVoters(voters),
            version: None,
        }
    }
}

impl fmt::Display for MembershipEdit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.version {
            Some(version) => write!(f, "{} at version {version}", self.change),
            None => write!(f, "{}", self.change),
        }
    }
}

impl RaftMembershipEdit<Membership> for MembershipEdit {
    type Error = Infallible;

    fn apply(
        self,
        membership: &Membership,
        _retain: bool,
    ) -> Result<Membership, MembershipError<MemberId, Infallible>> {
        // Never keep a voter that leaves as a learner, whatever the caller
        // asks. openraft lets a learner go on leading, and a leader that
        // wrote itself out would hold a lease on a set it is not in.
        let sets = self.change.apply(&membership.sets, false)?;
        Ok(Membership::of(
            sets,
            self.version.unwrap_or(membership.version),
        ))
    }
}

impl RaftMembershipEditOps<Membership> for MembershipEdit {
    fn add_learner(node_id: MemberId, node: EmptyNode) -> Self {
        Self {
            change:
                <ChangeMembers<MemberId, EmptyNode> as RaftMembershipEditOps<Sets>>::add_learner(
                    node_id, node,
                ),
            version: None,
        }
    }
}

openraft::declare_raft_types!(
    pub(crate) ShardTypes:
        D = Command,
        R = Applied,
        NodeId = MemberId,
        Node = EmptyNode,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, MemberId>,
        AsyncRuntime = super::draws::ShardRuntime,
        Membership = Membership,
        MembershipEdit = MembershipEdit,
        Responder<T> = super::propose::Respond<T>,
);
