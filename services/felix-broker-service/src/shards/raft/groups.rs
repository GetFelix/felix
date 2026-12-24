//! Consumer groups on this broker's Raft stream shards: the
//! [`GroupConsensus`] the broker's [`RaftGroups`] reader runs over.
//!
//! An in-memory stream shard's memory group keeps a group table too. It has
//! one voter and applies a group write as it admits it, so its term is the
//! group's generation, a read needs no read-index round and a write is
//! applied by the time its proposal returns.

use std::sync::Arc;
use std::time::Instant;

use felix_broker::{
    BrokerError, FreshGroups, GroupConsensus, GroupEntry, GroupKey, NotReadable, Proposed,
    RaftGroups, ShardGroups, StorageGuard,
};
use felix_replication::engine::{CommitError, Written};
use felix_replication::raft::{
    GroupRuntime, GroupWriteError, MemoryRefusal, RaftEngine, RaftShard,
};
use parking_lot::RwLock;

use crate::shards::{ShardKey, ShardKind};

/// The consumer-group reader of this broker's Raft stream shards.
pub(crate) type Groups = RaftGroups<OnRaft>;

/// A shard's groups as its Raft group decides them.
pub(crate) struct OnRaft {
    engine: RaftEngine,
    /// The same runtime as `engine`'s, for the shards it runs as memory
    /// groups.
    runtime: GroupRuntime,
    /// Meters the group entries written for a tenant at its storage quota.
    storage_guard: Arc<StorageGuard>,
}

impl OnRaft {
    pub(super) fn new(runtime: GroupRuntime, storage_guard: Arc<StorageGuard>) -> Self {
        Self {
            storage_guard,
            engine: RaftEngine::new(runtime.clone()),
            runtime,
        }
    }

    /// `shard`'s groups when a memory group runs it here: the generation it
    /// serves at and its table, or the refusal. `None` for any other shard.
    fn in_memory(&self, shard: &ShardKey) -> Option<felix_broker::Result<FreshGroups>> {
        match self.runtime.memory_groups(shard) {
            Err(MemoryRefusal::NoGroup) => None,
            served => Some(
                served
                    .map(|(term, groups)| FreshGroups { term, groups })
                    .map_err(|_| BrokerError::StateNotReadable(NotReadable::Refused)),
            ),
        }
    }

    /// `shard`'s member here, looked up once for the steps of one call. A
    /// shard with none is refused as a read the member refused would be.
    fn member(&self, shard: &ShardKey) -> Result<RaftShard, BrokerError> {
        self.engine
            .shard(shard)
            .ok_or(BrokerError::StateNotReadable(NotReadable::Refused))
    }

    /// The term this broker serves `shard` in: led, and its stream at the
    /// committed tail. The member answers it, as for a publish.
    fn serving(&self, shard: &ShardKey) -> Result<u64, BrokerError> {
        self.member(shard)?
            .open_term()
            .ok_or(BrokerError::StateNotReadable(NotReadable::Refused))
    }
}

impl GroupConsensus for OnRaft {
    async fn fresh(&self, key: &GroupKey, deadline: Instant) -> felix_broker::Result<FreshGroups> {
        let shard = shard_of(key);
        if let Some(served) = self.in_memory(&shard) {
            return served;
        }
        let term = self.serving(&shard)?;
        let member = self.member(&shard)?;
        // A read-index round, then this member's apply up to it.
        within(deadline, member.confirm_read(term)).await?;
        let groups = member
            .groups()
            .ok_or(BrokerError::StateNotReadable(NotReadable::Refused))?;
        Ok(FreshGroups { term, groups })
    }

    fn leading(&self, key: &GroupKey) -> Option<FreshGroups> {
        let shard = shard_of(key);
        if let Some(served) = self.in_memory(&shard) {
            return served.ok();
        }
        let term = self.serving(&shard).ok()?;
        let groups = self.engine.shard(&shard)?.groups()?;
        Some(FreshGroups { term, groups })
    }

    fn folded(&self, key: &GroupKey) -> Option<Arc<RwLock<ShardGroups>>> {
        let shard = shard_of(key);
        if let Some(served) = self.in_memory(&shard) {
            return served.ok().map(|served| served.groups);
        }
        self.engine.shard(&shard)?.groups()
    }

    async fn caught_up(
        &self,
        key: &GroupKey,
        term: u64,
        deadline: Instant,
    ) -> felix_broker::Result<()> {
        let shard = shard_of(key);
        // Every write a memory group answered is applied already.
        if let Some(served) = self.in_memory(&shard) {
            return match served?.term == term {
                true => Ok(()),
                false => Err(BrokerError::StateNotReadable(NotReadable::Refused)),
            };
        }
        if self.serving(&shard)? != term {
            return Err(BrokerError::StateNotReadable(NotReadable::Refused));
        }
        let member = self.member(&shard)?;
        within(deadline, member.applied_own_term(term)).await
    }

    async fn propose(
        &self,
        key: &GroupKey,
        term: u64,
        entries: &[GroupEntry],
    ) -> felix_broker::Result<Proposed> {
        let shard = shard_of(key);
        if self.runtime.memory_generation(&shard).is_some() {
            let (generation, index) = self
                .runtime
                .write_memory_groups(&shard, term, entries)
                .map_err(memory_write_error)?;
            return Ok(Proposed {
                term: generation,
                index,
                end: index,
            });
        }
        // Refused by openraft unless this member leads `term`; an append
        // that may have happened closes the term before the error returns.
        let member = self.member(&shard)?;
        // Counted whether or not it lands: a write given up may be in the log.
        self.storage_guard
            .wrote_group_bytes(&shard.tenant_id, &shard.namespace, || {
                let copies = member.voters().map_or(1, |voters| voters.len().max(1));
                let bytes: usize = entries.iter().map(|entry| entry.encode().len()).sum();
                (bytes * copies) as u64
            });
        let written = member
            .propose_groups(term, now_micros(), entries)
            .await
            .map_err(proposal_error)?;
        proposed_of(written)
    }

    async fn applied(
        &self,
        key: &GroupKey,
        proposed: Proposed,
        deadline: Instant,
    ) -> felix_broker::Result<()> {
        let shard = shard_of(key);
        // Applied when it was proposed. Answered only while the group that
        // applied it still serves, so nothing is acknowledged once a close
        // or a lapse has begun.
        if self.runtime.memory_generation(&shard).is_some() {
            return match self.in_memory(&shard) {
                Some(Ok(served)) if served.term == proposed.term => Ok(()),
                _ => Err(BrokerError::StateNotReadable(NotReadable::Refused)),
            };
        }
        let written = written_of(proposed);
        let timeout = deadline.saturating_duration_since(Instant::now());
        // Returns once applied: the machine folds a group entry before the
        // commit table moves past it.
        self.member(&shard)?
            .await_commit(written, timeout)
            .await
            .map_err(broker_error)
    }
}

/// `work`, given up at `deadline`.
async fn within(
    deadline: Instant,
    work: impl Future<Output = Result<(), CommitError>>,
) -> felix_broker::Result<()> {
    match tokio::time::timeout_at(deadline.into(), work).await {
        Ok(done) => done.map_err(broker_error),
        Err(_) => Err(BrokerError::ProposalsStalled {
            waited: std::time::Duration::ZERO,
        }),
    }
}

/// Where a group write landed: its entry, as the engine names it, and the
/// offset after it. An entry need not take one offset, so neither is
/// derived from the other: a write that names no entry may still commit,
/// and is unsettled rather than waited for at a guessed one.
fn proposed_of(written: Written) -> felix_broker::Result<Proposed> {
    let Some(index) = written.index else {
        return Err(BrokerError::WriteUnsettled {
            timed_out: false,
            detail: NO_ENTRY.to_owned(),
        });
    };
    Ok(Proposed {
        term: written.generation,
        index,
        end: written.end,
    })
}

const NO_ENTRY: &str = "the group write was written but names no log entry to wait on";

/// The write `proposed` names, for the wait on its commit at its entry.
fn written_of(proposed: Proposed) -> Written {
    Written {
        first: proposed.end,
        end: proposed.end,
        generation: proposed.term,
        index: Some(proposed.index),
    }
}

fn broker_error(err: CommitError) -> BrokerError {
    match err {
        CommitError::TimedOut { timeout, .. } => BrokerError::ProposalsStalled { waited: timeout },
        _ => BrokerError::StateNotReadable(NotReadable::Refused),
    }
}

/// A proposal's error: retryable only when the entry was provably not
/// appended. Otherwise it may commit, and a retry could apply a redrive,
/// a delete or a claim twice.
fn proposal_error(err: GroupWriteError) -> BrokerError {
    if !err.may_commit {
        return broker_error(err.error);
    }
    BrokerError::WriteUnsettled {
        timed_out: matches!(err.error, CommitError::TimedOut { .. }),
        detail: err.error.to_string(),
    }
}

/// A memory group's group write error. Refused at admission, nothing was
/// applied and it is retryable; refused at the answer, it was applied and
/// its outcome is unknown.
fn memory_write_error(err: CommitError) -> BrokerError {
    match err {
        CommitError::NotAppended { .. } => BrokerError::StateNotReadable(NotReadable::Refused),
        applied => BrokerError::WriteUnsettled {
            timed_out: false,
            detail: applied.to_string(),
        },
    }
}

fn shard_of(key: &GroupKey) -> ShardKey {
    ShardKey {
        tenant_id: key.tenant_id.clone(),
        namespace: key.namespace.clone(),
        stream: key.stream.clone(),
        shard: key.shard,
        kind: ShardKind::Stream,
    }
}

/// The shard of `shard` as a group key, for [`RaftGroups::step_down`].
pub(super) fn any_group_of(shard: &ShardKey) -> GroupKey {
    GroupKey {
        tenant_id: shard.tenant_id.clone(),
        namespace: shard.namespace.clone(),
        stream: shard.stream.clone(),
        shard: shard.shard,
        group: String::new(),
    }
}

fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_micros() as u64)
}

#[cfg(test)]
mod tests;
