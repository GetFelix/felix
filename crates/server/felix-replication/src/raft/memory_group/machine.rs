//! A memory group's state machine. The shard's state is its log, so this
//! keeps only what openraft asks of every state machine: the last applied
//! entry and the membership in force. Applying an entry lets the log drop
//! it once more than its bound are held.

use std::io;

use futures::{Stream, StreamExt};
use openraft::EntryPayload;
use openraft::OptionalSend;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine, SnapshotMeta};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};

use felix_storage::raft_log::memory::MemLog;

use super::super::types::{Applied, ShardTypes};

pub(crate) struct MemoryMachine {
    log: MemLog<ShardTypes>,
    last_applied: Option<LogIdOf<ShardTypes>>,
    membership: StoredMembershipOf<ShardTypes>,
}

impl MemoryMachine {
    pub(super) fn new(log: MemLog<ShardTypes>) -> Self {
        Self {
            log,
            last_applied: None,
            membership: StoredMembershipOf::<ShardTypes>::default(),
        }
    }

    fn meta(&self) -> SnapshotMetaOf<ShardTypes> {
        SnapshotMeta {
            last_log_id: self.last_applied,
            last_membership: self.membership.clone(),
        }
    }
}

impl RaftStateMachine<ShardTypes> for MemoryMachine {
    type SnapshotData = ();
    type SnapshotBuilder = Builder;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<ShardTypes>>, StoredMembershipOf<ShardTypes>)> {
        Ok((self.last_applied, self.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = io::Result<EntryResponder<ShardTypes>>> + Unpin + OptionalSend,
    {
        let mut answers = Vec::new();
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            if let EntryPayload::Membership(membership) = entry.payload {
                self.membership =
                    StoredMembershipOf::<ShardTypes>::new(Some(entry.log_id), membership);
            }
            self.last_applied = Some(entry.log_id);
            answers.extend(responder);
        }
        // Applied, so the log may drop what it holds past its bound.
        if let Some(applied) = &self.last_applied {
            self.log.applied(applied.index);
        }
        for responder in answers {
            responder.send(Applied);
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        Builder { meta: self.meta() }
    }

    /// A memory group has no other member to send one.
    async fn install_snapshot(
        &mut self,
        _meta: &SnapshotMetaOf<ShardTypes>,
        _snapshot: (),
    ) -> io::Result<()> {
        Err(io::Error::other("a memory group installs no snapshot"))
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<ShardTypes, ()>>> {
        Ok(None)
    }
}

/// A snapshot of nothing but where the group is. openraft builds one only
/// if asked; the policy never asks.
pub(crate) struct Builder {
    meta: SnapshotMetaOf<ShardTypes>,
}

impl RaftSnapshotBuilder<ShardTypes> for Builder {
    type SnapshotData = ();

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<ShardTypes, ()>> {
        Ok(SnapshotOf::<ShardTypes, ()> {
            meta: self.meta.clone(),
            snapshot: (),
        })
    }
}
