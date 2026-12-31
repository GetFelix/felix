//! In-memory shards served by the Raft engine: in-memory stream shards, and
//! the cache shards of a broker whose cache keeps no logs.
//!
//! Each shard this broker owns runs as a memory group: a single-voter Raft
//! group over a log kept in memory. The group is the only gate a write
//! passes: it reads the broker's control-plane lease at admission and again
//! right before the answer, refuses a write routed at another generation,
//! and stops admitting the moment a close begins. Writes hold the group's
//! order through their fanout, so subscribers see them in log order.
//!
//! Ownership is the control plane's, as before: the assigned leader serves
//! at the assigned generation, the next generation on the same owner keeps
//! the group, any other change closes it and a new owner starts empty, and a
//! release is reported only once the group is closed. See
//! `docs/memory-groups-design.md`.

use std::sync::Arc;

use felix_broker::Broker;
use felix_common::random::HashMap;
use felix_replication::raft::{BrokerLease, GroupId, GroupRuntime, MemoryRefusal};

use crate::shards::lifecycle::{QUIESCE_BOUND, ShardReaders, no_owner};
use crate::shards::routing::{Dispatch, Reason};
use crate::shards::watch::ShardAssignment;
use crate::shards::{ShardKey, ShardKind};

/// The in-memory shards the engine serves here.
pub(crate) struct EngineMemory {
    local: String,
    broker: Arc<Broker>,
    runtime: GroupRuntime,
    /// The consumer-group reader, told when a group closes so it drops the
    /// trackers it hydrated from that group's table.
    groups: Arc<super::groups::Groups>,
    /// The control-plane lease every group reads. Without one the engine
    /// serves no in-memory shard: nothing would fence a group on a broker
    /// that was cut off.
    lease: std::sync::OnceLock<Arc<dyn BrokerLease>>,
    readers: std::sync::OnceLock<ShardReaders>,
    served: parking_lot::Mutex<HashMap<ShardKey, Served>>,
    /// Shards released from this broker and closed here, by the release's
    /// generation. The heartbeat reports them.
    released: parking_lot::Mutex<HashMap<ShardKey, u64>>,
    /// Held by each feed pass, by [`Self::serve_now`] and while
    /// [`Self::close_through`] picks its shards, so a shard is never opened
    /// and closed at once. A pass holds it through its closes, so an
    /// on-demand open can wait up to [`QUIESCE_BOUND`] behind another
    /// shard's close. A standalone broker's deletes close outside it.
    applying: tokio::sync::Mutex<()>,
}

/// The applied entries a memory group's log keeps. Nothing reads them back:
/// subscribers read the stream's ring. One, the last, is all the log needs,
/// and a write builds only the entries its log keeps, so a batch costs one
/// entry rather than one per record.
const GROUP_KEEPS: std::num::NonZeroUsize = std::num::NonZeroUsize::MIN;

impl EngineMemory {
    pub(super) fn new(
        local: String,
        broker: Arc<Broker>,
        runtime: GroupRuntime,
        groups: Arc<super::groups::Groups>,
    ) -> Self {
        Self {
            local,
            broker,
            runtime,
            groups,
            lease: std::sync::OnceLock::new(),
            readers: std::sync::OnceLock::new(),
            served: parking_lot::Mutex::default(),
            released: parking_lot::Mutex::default(),
            applying: tokio::sync::Mutex::default(),
        }
    }

    pub(super) fn follow_lease(&self, lease: Arc<dyn BrokerLease>) {
        let _ = self.lease.set(lease);
    }

    /// How readers of a closed shard are ended, with the next owner's client
    /// address looked up.
    pub(crate) fn set_readers(&self, readers: ShardReaders) {
        let _ = self.readers.set(readers);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.served.lock().is_empty()
    }

    /// The shards serving here and the generation each serves at.
    pub(super) fn servable(&self) -> Vec<(ShardKey, u64)> {
        let mut served: Vec<_> = self
            .served
            .lock()
            .iter()
            .map(|(key, served)| (key.clone(), served.generation))
            .collect();
        served.sort();
        served
    }

    /// The releases carried out here, listed only once each group closed.
    pub(super) fn released(&self) -> Vec<(ShardKey, u64)> {
        let mut released: Vec<_> = self
            .released
            .lock()
            .iter()
            .map(|(key, generation)| (key.clone(), *generation))
            .collect();
        released.sort();
        released
    }

    /// Whether the engine serves `key` in memory here.
    pub(crate) fn serves(&self, key: &ShardKey) -> bool {
        self.served.lock().contains_key(key)
    }

    /// Whether any shard of `kind` named `stream` at incarnation `through` or
    /// earlier is still served here in memory.
    pub(super) fn holds_through(
        &self,
        kind: ShardKind,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        through: u64,
    ) -> bool {
        self.served.lock().iter().any(|(key, served)| {
            key.kind == kind
                && key.tenant_id == tenant_id
                && key.namespace == namespace
                && key.stream == stream
                && served.incarnation <= through
        })
    }

    /// The incarnation of the stream or cache `key` is served for here. A
    /// close forgets it before it closes the group, so once a write has its
    /// turn in a group this never names an older one.
    pub(crate) fn incarnation(&self, key: &ShardKey) -> Option<u64> {
        Some(self.served.lock().get(key)?.incarnation)
    }

    /// Whether a new reader of `key` is served here, at which generation,
    /// or why not. `None` for a shard the engine does not serve in memory.
    pub(super) fn reads(&self, key: &ShardKey) -> Option<Result<u64, MemoryRefusal>> {
        if !self.served.lock().contains_key(key) {
            return None;
        }
        Some(self.runtime.memory_reads(key))
    }

    /// Where a request for `key` goes, when the engine serves it in memory
    /// here. A lapsed lease still answers local, so a write is refused with
    /// the lease's reason, by the group or before it.
    pub(super) fn dispatch(&self, key: &ShardKey) -> Option<Dispatch> {
        let generation = self.served.lock().get(key)?.generation;
        Some(match self.runtime.memory_reads(key) {
            Ok(generation) => Dispatch::Local { generation },
            Err(MemoryRefusal::LeaseLapsed) => Dispatch::Local { generation },
            Err(MemoryRefusal::NoGroup | MemoryRefusal::Stopped) => {
                Dispatch::Unavailable(Reason::NotReady)
            }
        })
    }

    /// Bring the shards served here in line with `assignments`: every
    /// in-memory stream shard of this pass's feed.
    pub(super) async fn apply(&self, assignments: &HashMap<ShardKey, ShardAssignment>) {
        let applying = self.applying.lock().await;
        self.apply_locked(assignments, &applying).await;
    }

    /// Take the lock a feed pass holds, for a caller that builds the pass's
    /// assignments under it and then calls [`Self::apply_locked`].
    pub(super) async fn lock_applying(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.applying.lock().await
    }

    /// [`Self::apply`], with the lock already held.
    pub(super) async fn apply_locked(
        &self,
        assignments: &HashMap<ShardKey, ShardAssignment>,
        _applying: &tokio::sync::MutexGuard<'_, ()>,
    ) {
        let mut keys: Vec<&ShardKey> = assignments.keys().collect();
        keys.sort();
        let mut closes = Vec::new();
        let mut opens = Vec::new();
        for key in keys {
            let assignment = &assignments[key];
            let current = self.served.lock().get(key).copied();
            let owned = assignment.leader == self.local && !assignment.is_draining();
            let registered = owned && self.in_memory_at(key, assignment.incarnation).await;
            if owned && !registered {
                self.broker.request_catalog_refresh();
            }
            if !registered {
                if let Some(served) = current {
                    closes.push((key.clone(), served, handoff(assignment, &self.local)));
                }
                continue;
            }
            let wanted = Served {
                generation: assignment.generation,
                incarnation: assignment.incarnation,
            };
            match current {
                Some(served) if served == wanted => {}
                // The next generation on the same owner: nobody served in
                // between, so the group carries on.
                Some(served)
                    if served.continues_to(wanted)
                        && self.runtime.continue_memory(key, wanted.generation) =>
                {
                    self.served.lock().insert(key.clone(), wanted);
                }
                // A skipped generation may have had another owner: start
                // empty, and tell every reader.
                Some(served) => {
                    closes.push((key.clone(), served, handoff(assignment, &self.local)));
                    opens.push((key.clone(), wanted));
                }
                None => opens.push((key.clone(), wanted)),
            }
        }
        let gone: Vec<(ShardKey, Served)> = {
            let served = self.served.lock();
            let mut gone: Vec<_> = served
                .iter()
                .filter(|(key, _)| !assignments.contains_key(*key))
                .map(|(key, served)| (key.clone(), *served))
                .collect();
            gone.sort_by(|a, b| a.0.cmp(&b.0));
            gone
        };
        for (key, served) in gone {
            closes.push((key, served, no_owner(served.generation)));
        }
        // Each closing shard leaves the served set first, so dispatch stops
        // answering local before any close waits. The waits share one
        // bound.
        for (key, _, _) in &closes {
            self.served.lock().remove(key);
        }
        let deadline = tokio::time::Instant::now() + QUIESCE_BOUND;
        futures::future::join_all(
            closes
                .iter()
                .map(|(key, served, to)| self.close(key, *served, to.clone(), deadline)),
        )
        .await;
        // After the closes, so a reopened key's old group is gone first.
        for (key, wanted) in opens {
            self.open(&key, wanted).await;
        }
        // After every close above has finished, so a release is never
        // reported for a shard whose group can still answer a write.
        let released: HashMap<ShardKey, u64> = assignments
            .iter()
            .filter(|(key, assignment)| {
                is_release(assignment, &self.local) && !self.served.lock().contains_key(*key)
            })
            .map(|(key, assignment)| (key.clone(), assignment.generation))
            .collect();
        *self.released.lock() = released;
    }

    /// Serve `key` now, ahead of the feed, if it is a shard of a stream or
    /// cache registered here in memory, at the generation `generation_of`
    /// gives its incarnation. Returns the generation it serves at, `None` if it is
    /// not served. For a standalone broker, whose feed would open the same
    /// group at the same generation.
    pub(super) async fn serve_now(
        &self,
        key: &ShardKey,
        generation_of: fn(u64) -> u64,
    ) -> Option<u64> {
        let _applying = self.applying.lock().await;
        // Read under the lock, so a delete or a recreate that lands first
        // is seen and no group opens for an incarnation already gone.
        let incarnation = self.in_memory_incarnation(key).await?;
        let current = self.served.lock().get(key).copied();
        if let Some(served) = current {
            return (served.incarnation == incarnation).then_some(served.generation);
        }
        self.open(
            key,
            Served {
                generation: generation_of(incarnation),
                incarnation,
            },
        )
        .await;
        self.served.lock().get(key).map(|served| served.generation)
    }

    /// Close the memory group of every shard of `kind` named `stream` served
    /// at incarnation `through` or an earlier one, as that incarnation is
    /// deleted or replaced. For a standalone broker: its feed would see the
    /// change only on its next pass, and a write to the new incarnation could
    /// meanwhile pass through the old group, whose close would then drop it.
    pub(super) async fn close_through(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        kind: ShardKind,
        through: u64,
    ) {
        let closing: Vec<(ShardKey, Served)> = {
            let _applying = self.applying.lock().await;
            let mut served = self.served.lock();
            let closing: Vec<(ShardKey, Served)> = served
                .iter()
                .filter(|(key, served)| {
                    key.kind == kind
                        && key.tenant_id == tenant_id
                        && key.namespace == namespace
                        && key.stream == stream
                        && served.incarnation <= through
                })
                .map(|(key, served)| (key.clone(), *served))
                .collect();
            for (key, _) in &closing {
                served.remove(key);
            }
            closing
        };
        // Outside the lock: the stream is unregistered by now, so nothing
        // reopens these until the next incarnation registers, which waits
        // for this. Its readers were ended when it was unregistered.
        let deadline = tokio::time::Instant::now() + QUIESCE_BOUND;
        futures::future::join_all(closing.iter().map(|(key, served)| async move {
            if tokio::time::timeout_at(deadline, self.runtime.close(key))
                .await
                .is_err()
            {
                tracing::warn!(
                    stream = %key.stream,
                    shard = key.shard,
                    "closing a deleted in-memory shard with writes still fanning out",
                );
            }
            self.forget_groups(key, served.generation);
        }))
        .await;
    }

    /// Whether `key` is a shard of a stream or cache registered here in
    /// memory, at `incarnation` when the assignment names one.
    async fn in_memory_at(&self, key: &ShardKey, incarnation: u64) -> bool {
        self.in_memory_incarnation(key)
            .await
            .is_some_and(|registered| incarnation == 0 || registered == incarnation)
    }

    /// The incarnation `key`'s stream or cache is registered here at, if the
    /// shard is one this broker keeps in memory. A cache is in memory only
    /// on a broker whose cache store keeps no logs, where it has one shard.
    async fn in_memory_incarnation(&self, key: &ShardKey) -> Option<u64> {
        let (tenant, namespace, name) = (&key.tenant_id, &key.namespace, &key.stream);
        match key.kind {
            ShardKind::Stream => self
                .broker
                .stream_metadata(tenant, namespace, name)
                .await
                .filter(|metadata| !metadata.durable && key.shard < metadata.shards.max(1))
                .map(|metadata| metadata.incarnation),
            ShardKind::Cache if key.shard == 0 && self.broker.cache().as_log_cache().is_none() => {
                self.broker
                    .cache_metadata(tenant, namespace, name)
                    .await
                    .map(|metadata| metadata.incarnation)
            }
            ShardKind::Cache => None,
        }
    }

    async fn open(&self, key: &ShardKey, wanted: Served) {
        let Some(lease) = self.lease.get() else {
            return;
        };
        let group = GroupId::new(key.clone(), 0);
        if let Err(err) = self
            .runtime
            .open_memory(group, wanted.generation, GROUP_KEEPS, Arc::clone(lease))
            .await
        {
            // Not served; the next pass tries again.
            tracing::warn!(
                stream = %key.stream,
                shard = key.shard,
                generation = wanted.generation,
                error = %err,
                "could not open an in-memory shard's memory group",
            );
            return;
        }
        self.served.lock().insert(key.clone(), wanted);
        // The perf gate reads this line to tell which path served the shard.
        tracing::info!(
            stream = %key.stream,
            shard = key.shard,
            generation = wanted.generation,
            memory_group = true,
            engine = "raft",
            "in-memory shard serving",
        );
    }

    /// Close `key`'s group, then end its readers with `to`. The group stops
    /// admitting and answering at once; the close waits for writes already
    /// in it to finish their fanout, up to `deadline`.
    async fn close(
        &self,
        key: &ShardKey,
        served: Served,
        to: felix_broker::ShardHandoff,
        deadline: tokio::time::Instant,
    ) {
        if tokio::time::timeout_at(deadline, self.runtime.close(key))
            .await
            .is_err()
        {
            tracing::warn!(
                stream = %key.stream,
                shard = key.shard,
                "closing an in-memory shard with writes still fanning out",
            );
        }
        self.forget_groups(key, served.generation);
        if let Err(err) = self.readers().close(key, Some(to)).await {
            tracing::warn!(
                stream = %key.stream,
                shard = key.shard,
                error = %err,
                "could not cleanly close an in-memory shard",
            );
        }
        tracing::info!(
            stream = %key.stream,
            shard = key.shard,
            generation = served.generation,
            "in-memory shard closed",
        );
    }

    /// Take `key` out of the served set without closing its group: the
    /// moment in a close between the two.
    #[cfg(test)]
    pub(crate) fn unserve_for_test(&self, key: &ShardKey) {
        self.served.lock().remove(key);
    }

    /// Serve `key` at `generation` with no group open: the moment between
    /// the shard joining the served set and its group opening, or after the
    /// group's open failed.
    #[cfg(test)]
    pub(crate) fn serve_without_group_for_test(&self, key: &ShardKey, generation: u64) {
        self.served.lock().insert(
            key.clone(),
            Served {
                generation,
                incarnation: 0,
            },
        );
    }

    /// Drop the consumer-group trackers hydrated from `key`'s group, which
    /// has stopped: its table goes with it, and a group served again starts
    /// from the next group's.
    fn forget_groups(&self, key: &ShardKey, generation: u64) {
        if key.kind == ShardKind::Stream {
            self.groups
                .step_down(&super::groups::any_group_of(key), generation);
        }
    }

    pub(super) fn readers(&self) -> &ShardReaders {
        self.readers
            .get_or_init(|| ShardReaders::new(Arc::clone(&self.broker)))
    }
}

/// What one shard serves at here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Served {
    generation: u64,
    incarnation: u64,
}

impl Served {
    /// Whether `next` is the generation right after this one, for the same
    /// stream. Every placement write bumps the generation by one, so no other
    /// broker can have owned the shard in between.
    fn continues_to(self, next: Served) -> bool {
        self.incarnation == next.incarnation && next.generation == self.generation + 1
    }
}

/// Whether `assignment` releases the shard from `local`: the control plane
/// names a successor and waits for this broker to report the shard closed
/// before it places it there. `docs/memory-groups-design.md`, "Moving a live
/// owner's shard".
fn is_release(assignment: &ShardAssignment, local: &str) -> bool {
    assignment.leader == local && assignment.is_draining() && assignment.successor.is_some()
}

/// Where a reader of a shard this broker stops serving resumes, by the
/// assignment that stopped it.
fn handoff(assignment: &ShardAssignment, local: &str) -> felix_broker::ShardHandoff {
    let node_id = if assignment.leader == local {
        assignment.successor.clone()
    } else {
        Some(assignment.leader.clone())
    };
    felix_broker::ShardHandoff {
        node_id,
        addr: None,
        generation: assignment.generation,
    }
}

#[cfg(test)]
mod tests;
