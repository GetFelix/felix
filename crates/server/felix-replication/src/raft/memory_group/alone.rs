//! What keeps a memory group to its one member: a log that takes no
//! membership naming anyone else, and a network that reaches nobody.

use std::io;
use std::ops::RangeBounds;

use felix_storage::raft_log::memory::MemLog;
use openraft::entry::RaftEntry;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, v2::RaftNetworkV2};
use openraft::raft::{AppendEntriesRequest, SnapshotResponse, VoteRequest, VoteResponse};
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{LogIdOf, SnapshotOf, VoteOf};
use openraft::{EntryPayload, OptionalSend};

use super::super::types::{MemberId, ShardTypes};
use openraft::impls::EmptyNode;

/// A [`MemLog`] that refuses any membership entry naming a member other
/// than `me`, as a voter or a learner. The runtime never proposes one; this
/// stops the group if anything ever does, before the entry is in the log and
/// so before it takes effect.
pub(super) struct OneVoterLog {
    log: MemLog<ShardTypes>,
    me: MemberId,
}

impl OneVoterLog {
    pub(super) fn new(log: MemLog<ShardTypes>, me: MemberId) -> Self {
        Self { log, me }
    }
}

impl RaftLogReader<ShardTypes> for OneVoterLog {
    async fn try_get_log_entries<RB>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<<ShardTypes as openraft::RaftTypeConfig>::Entry>>
    where
        RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend,
    {
        self.log.try_get_log_entries(range).await
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<ShardTypes>>> {
        self.log.read_vote().await
    }
}

impl RaftLogStorage<ShardTypes> for OneVoterLog {
    type LogReader = MemLog<ShardTypes>;

    async fn get_log_state(&mut self) -> io::Result<LogState<ShardTypes>> {
        self.log.get_log_state().await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.log.get_log_reader().await
    }

    async fn save_vote(&mut self, vote: &VoteOf<ShardTypes>) -> io::Result<()> {
        self.log.save_vote(vote).await
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<ShardTypes>>) -> io::Result<()> {
        self.log.save_committed(committed).await
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<ShardTypes>>> {
        self.log.read_committed().await
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<ShardTypes>) -> io::Result<()>
    where
        I: IntoIterator<Item = <ShardTypes as openraft::RaftTypeConfig>::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        for entry in &entries {
            if let EntryPayload::Membership(membership) = &entry.payload
                && let Some(other) = membership
                    .voter_ids()
                    .chain(membership.learner_ids())
                    .find(|member| *member != self.me)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "a memory group has one member, {}; entry {} would add {other}",
                        self.me,
                        entry.index()
                    ),
                ));
            }
        }
        self.log.append(entries, callback).await
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<ShardTypes>>) -> io::Result<()> {
        self.log.truncate_after(last).await
    }

    async fn purge(&mut self, log_id: LogIdOf<ShardTypes>) -> io::Result<()> {
        self.log.purge(log_id).await
    }
}

/// The network of a group with no peers: every call is unreachable.
pub(super) struct NoPeers;

impl RaftNetworkFactory<ShardTypes> for NoPeers {
    type Network = NoPeers;

    async fn new_client(&mut self, _target: MemberId, _node: &EmptyNode) -> Self::Network {
        NoPeers
    }
}

impl RaftNetworkV2<ShardTypes> for NoPeers {
    type SnapshotData = ();

    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<ShardTypes>,
        _option: RPCOption,
    ) -> Result<openraft::raft::AppendResult<ShardTypes>, RPCError<ShardTypes>> {
        Err(unreachable())
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<ShardTypes>,
        _option: RPCOption,
    ) -> Result<VoteResponse<ShardTypes>, RPCError<ShardTypes>> {
        Err(unreachable())
    }

    async fn full_snapshot(
        &mut self,
        _vote: VoteOf<ShardTypes>,
        _snapshot: SnapshotOf<ShardTypes, ()>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<ShardTypes>, StreamingError<ShardTypes>> {
        Err(Unreachable::new(&NoPeerError).into())
    }
}

#[derive(Debug)]
struct NoPeerError;

impl std::fmt::Display for NoPeerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a memory group has no peers")
    }
}

impl std::error::Error for NoPeerError {}

fn unreachable() -> RPCError<ShardTypes> {
    Unreachable::new(&NoPeerError).into()
}
