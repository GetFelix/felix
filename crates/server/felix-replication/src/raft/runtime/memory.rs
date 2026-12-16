//! The runtime's side of memory groups: opening and closing them, and the
//! calls a broker serves an in-memory shard through. See
//! `super::super::memory_group` and `docs/memory-groups-design.md`.

use std::num::NonZeroUsize;
use std::sync::Arc;

use felix_storage::raft_log::LogPoint;

use super::{GroupRuntime, OpenError, Slot};
use crate::ShardKey;
use crate::engine::CommitError;
use crate::raft::engine::{CacheOp, CacheReply};
use crate::raft::memory_group::{BrokerLease, MemoryGroup, MemoryRefusal, MemoryWrite};
use crate::raft::propose::Record;
use crate::raft::types::{GroupId, MemberId};

impl GroupRuntime {
    /// Open a memory group for `group`'s shard at the assignment's
    /// `generation`, and return once its one member leads. The member id
    /// takes a new random copy id, so a group opened after a restart never
    /// shares a voter with the one before it. `keep` bounds the applied
    /// entries its log holds; `lease` is the broker's control-plane lease,
    /// read before every write is admitted and answered and every new
    /// reader is served.
    pub async fn open_memory(
        &self,
        group: GroupId,
        generation: u64,
        keep: NonZeroUsize,
        lease: Arc<dyn BrokerLease>,
    ) -> Result<MemberId, OpenError> {
        let mut reserved = self.reserve(&group)?;
        let member = MemberId::new(
            self.inner.broker.clone(),
            felix_storage::raft_copy::random_copy_id(),
        );
        let clock = Arc::clone(&self.inner.clock.read());
        let opened =
            MemoryGroup::open(group, member.clone(), generation, keep, lease, clock).await?;
        let opened = Arc::new(opened);
        let registry = &self.inner.registry;
        let placed = {
            let mut slots = registry.slots.write();
            let placed = !slots.closed;
            if placed && let Some(shard) = reserved.shard.take() {
                slots
                    .by_shard
                    .insert(shard, Slot::Memory(Arc::clone(&opened)));
            }
            placed
        };
        if !placed {
            opened.shutdown().await;
            return Err(OpenError::Closed);
        }
        opened.start_expiry();
        Ok(member)
    }

    /// Apply a cache or counter write to `shard`'s memory group, routed at
    /// `generation` (zero takes any), and answer what it did.
    pub fn write_memory_cache(
        &self,
        shard: &ShardKey,
        generation: u64,
        op: CacheOp,
    ) -> Result<CacheReply, CommitError> {
        self.memory_cache(shard)?.cache_write(generation, op)
    }

    /// Remove `key` from `shard`'s memory group and answer the value it
    /// had, if it had an unexpired one.
    pub fn take_memory_cache(
        &self,
        shard: &ShardKey,
        generation: u64,
        key: &str,
    ) -> Result<Option<bytes::Bytes>, CommitError> {
        self.memory_cache(shard)?.cache_take(generation, key)
    }

    /// `key`'s unexpired value and version in `shard`'s memory group. Read
    /// only while the broker's lease holds.
    pub fn read_memory_cache(
        &self,
        shard: &ShardKey,
        key: &str,
    ) -> Result<Option<(bytes::Bytes, u64)>, CommitError> {
        self.memory_cache(shard)?.cache_read(key)
    }

    /// The counter `key`'s sum in `shard`'s memory group. Read only while
    /// the broker's lease holds.
    pub fn read_memory_counter(
        &self,
        shard: &ShardKey,
        key: &str,
    ) -> Result<Option<i64>, CommitError> {
        self.memory_cache(shard)?.counter_read(key)
    }

    fn memory_cache(&self, shard: &ShardKey) -> Result<Arc<MemoryGroup>, CommitError> {
        self.inner
            .registry
            .memory(shard)
            .ok_or(CommitError::NotAppended {
                what: "cache operation",
                detail: "this broker holds no memory group for the shard",
            })
    }

    /// Apply consumer-group `entries` to `shard`'s memory group, routed at
    /// `generation` (zero takes any). Returns the generation they were
    /// applied at and the last one's index. A `NotAppended` refusal applied
    /// nothing; any other error is an unknown outcome.
    pub fn write_memory_groups(
        &self,
        shard: &ShardKey,
        generation: u64,
        entries: &[felix_broker::GroupEntry],
    ) -> Result<(u64, u64), CommitError> {
        let Some(group) = self.inner.registry.memory(shard) else {
            return Err(CommitError::NotAppended {
                what: "group write",
                detail: "this broker holds no memory group for the shard",
            });
        };
        group.groups_write(generation, entries)
    }

    /// The generation `shard`'s memory group serves its consumer groups at,
    /// and their table. Refused, with the lease as the reason when it is
    /// one, unless the group would take a new reader.
    pub fn memory_groups(
        &self,
        shard: &ShardKey,
    ) -> Result<(u64, Arc<parking_lot::RwLock<felix_broker::ShardGroups>>), MemoryRefusal> {
        self.inner
            .registry
            .memory(shard)
            .ok_or(MemoryRefusal::NoGroup)?
            .groups_read()
    }

    /// Write `records` to `shard`'s memory group, routed at `generation`
    /// (zero takes any). Answered once they are in the group's log, and
    /// only if the broker's lease held both when the write was admitted and
    /// when it was answered.
    pub async fn write_memory<R>(
        &self,
        shard: &ShardKey,
        generation: u64,
        records: R,
    ) -> Result<LogPoint, CommitError>
    where
        R: IntoIterator<Item = Record>,
        R::IntoIter: ExactSizeIterator + DoubleEndedIterator,
    {
        let Some(group) = self.inner.registry.memory(shard) else {
            return Err(CommitError::NotAppended {
                what: "write",
                detail: "this broker holds no memory group for the shard",
            });
        };
        group.write(generation, records).await
    }

    /// [`Self::write_memory`], for a caller that fans the write out itself:
    /// the returned [`MemoryWrite`] holds the group's write order until it
    /// drops, so writes reach subscribers in log order, and it is asked
    /// [`MemoryWrite::answer`] before the write is acknowledged. Only the
    /// records the group's log keeps are taken from `records`.
    pub async fn write_memory_in_order<R>(
        &self,
        shard: &ShardKey,
        generation: u64,
        records: R,
    ) -> Result<MemoryWrite, CommitError>
    where
        R: IntoIterator<Item = Record>,
        R::IntoIter: ExactSizeIterator + DoubleEndedIterator,
    {
        let Some(group) = self.inner.registry.memory(shard) else {
            return Err(CommitError::NotAppended {
                what: "write",
                detail: "this broker holds no memory group for the shard",
            });
        };
        group.write_in_order(generation, records).await
    }

    /// The generation a new reader of `shard` is served at, or why it is
    /// not served. Reads the lease.
    pub fn memory_reads(&self, shard: &ShardKey) -> Result<u64, MemoryRefusal> {
        self.inner
            .registry
            .memory(shard)
            .ok_or(MemoryRefusal::NoGroup)?
            .serves_reads()
    }

    /// The generation `shard`'s memory group reports, if one is open here.
    /// It is the assignment's, never the group's Raft term.
    pub fn memory_generation(&self, shard: &ShardKey) -> Option<u64> {
        Some(self.inner.registry.memory(shard)?.generation())
    }

    /// The control plane assigned `shard` to this broker again at
    /// `generation`: its memory group carries on at it. False if no group
    /// is open or `generation` is not above the one it serves.
    pub fn continue_memory(&self, shard: &ShardKey, generation: u64) -> bool {
        self.inner
            .registry
            .memory(shard)
            .is_some_and(|group| group.continue_to(generation))
    }

    /// Whether `shard` runs as a memory group here.
    pub(crate) fn holds_memory(&self, shard: &ShardKey) -> bool {
        self.inner.registry.memory(shard).is_some()
    }

    #[cfg(test)]
    pub(crate) fn memory_group(&self, shard: &ShardKey) -> Option<Arc<MemoryGroup>> {
        self.inner.registry.memory(shard)
    }

    /// Stop `group` and free its slot. The group stops admitting first, so
    /// nothing is answered once the close has begun, then waits for the
    /// ordered writes already appended to finish their fanout.
    pub(super) async fn close_memory(&self, group: Arc<MemoryGroup>) {
        group.stop();
        let registry = Arc::clone(&self.inner.registry);
        // In its own task, so the slot is freed even if the caller stops
        // waiting.
        let stopped = tokio::spawn(async move {
            group.quiesce().await;
            group.shutdown().await;
            let mut slots = registry.slots.write();
            if matches!(slots.by_shard.get(&*group.id.shard), Some(Slot::Memory(held)) if Arc::ptr_eq(held, &group))
            {
                slots.by_shard.remove(&*group.id.shard);
            }
        });
        let _ = stopped.await;
    }
}
