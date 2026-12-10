//! A memory group's state machine. The shard's state is its log, so this
//! keeps only what openraft asks of every state machine: the last applied
//! entry and the membership in force. Applying an entry lets the log drop
//! it once more than its bound are held.
//!
//! The last applied entry is kept by the log, because a direct write
//! applies there without openraft. Every clone is the same machine, so an
//! openraft started again over the log reads where the group is.

use std::io;
use std::sync::Arc;

use parking_lot::Mutex;

use futures::{Stream, StreamExt};
use openraft::EntryPayload;
use openraft::OptionalSend;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine, SnapshotMeta};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};

use felix_storage::raft_log::memory::MemLog;

use super::super::types::{Applied, ShardTypes};

#[derive(Clone)]
pub(crate) struct MemoryMachine {
    log: MemLog<ShardTypes>,
    membership: Arc<Mutex<StoredMembershipOf<ShardTypes>>>,
}

impl MemoryMachine {
    pub(super) fn new(log: MemLog<ShardTypes>) -> Self {
        Self {
            log,
            membership: Arc::default(),
        }
    }

    fn meta(&self) -> SnapshotMetaOf<ShardTypes> {
        SnapshotMeta {
            last_log_id: self.log.last_applied(),
            last_membership: self.membership.lock().clone(),
        }
    }
}

impl RaftStateMachine<ShardTypes> for MemoryMachine {
    type SnapshotData = ();
    type SnapshotBuilder = Builder;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<ShardTypes>>, StoredMembershipOf<ShardTypes>)> {
        Ok((self.log.last_applied(), self.membership.lock().clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = io::Result<EntryResponder<ShardTypes>>> + Unpin + OptionalSend,
    {
        let mut answers = Vec::new();
        let mut last = None;
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            if let EntryPayload::Membership(membership) = entry.payload {
                *self.membership.lock() =
                    StoredMembershipOf::<ShardTypes>::new(Some(entry.log_id), membership);
            }
            last = Some(entry.log_id);
            answers.extend(responder.map(|responder| (responder, entry.log_id.index)));
        }
        // Applied, so the log may drop what it holds past its bound.
        if let Some(applied) = last {
            self.log.applied(applied);
        }
        for (responder, index) in answers {
            responder.send(Applied::of_index(index));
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
