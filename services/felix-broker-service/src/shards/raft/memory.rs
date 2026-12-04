//! In-memory stream shards served by the Raft engine, once the fleet has
//! finalized `raft_memory_shards`.
//!
//! Each shard this broker owns runs as a memory group: a single-voter Raft
//! group over a log kept in memory. The group is the only gate a write
//! passes: it reads the broker's control-plane lease at admission and again
//! right before the answer, refuses a write routed at another generation,
//! and stops admitting the moment a close begins. Writes hold the group's
//! order through their fanout, so subscribers see them in log order. The
//! fence `shards::memory` serves through is not entered.
//!
//! Ownership is the control plane's, as before: the assigned leader serves
//! at the assigned generation, the next generation on the same owner keeps
//! the group, any other change closes it and a new owner starts empty, and a
//! release is reported only once the group is closed. See
//! `docs/memory-groups-design.md`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use felix_broker::Broker;
use felix_common::fleet::{self, FleetGate};
use felix_common::random::HashMap;
use felix_replication::raft::{BrokerLease, GroupId, GroupRuntime, MemoryRefusal};

use crate::shards::lifecycle::{QUIESCE_BOUND, ShardReaders, no_owner};
use crate::shards::memory::{GROUP_KEEPS, Served, handoff, is_release};
use crate::shards::routing::{Dispatch, Reason};
use crate::shards::watch::ShardAssignment;
use crate::shards::{ShardKey, ShardKind};

/// The in-memory shards the engine serves here.
pub(crate) struct EngineMemory {
    local: String,
    broker: Arc<Broker>,
    runtime: GroupRuntime,
    fleet: Arc<FleetGate>,
    /// The control-plane lease every group reads. Without one the engine
    /// serves no in-memory shard: nothing would fence a group on a broker
    /// that was cut off.
    lease: std::sync::OnceLock<Arc<dyn BrokerLease>>,
    readers: std::sync::OnceLock<ShardReaders>,
    /// The feed's last decision, from [`Self::decide`].
    wanted: AtomicBool,
    /// Whether this engine serves in-memory shards or still has groups to
    /// close from when it did. While it holds, a write to a shard this
    /// engine does not serve is refused, even if a group for it is still
    /// open here: that group is closing.
    runs: AtomicBool,
    served: parking_lot::Mutex<HashMap<ShardKey, Served>>,
    /// Shards released from this broker and closed here, by the release's
    /// generation, and shards held back by [`Self::superseded`], by the
    /// generation `shards::memory` served. The heartbeat reports them.
    released: parking_lot::Mutex<HashMap<ShardKey, u64>>,
    /// The generation `shards::memory` served each shard at when it handed
    /// it over. A group starts empty, so opening one at that generation
    /// would show a resuming reader offset 0 under the generation it read.
    /// The shard waits, reported, until the control plane names this
    /// broker again at the next one.
    superseded: parking_lot::Mutex<HashMap<ShardKey, u64>>,
}

impl EngineMemory {
    pub(super) fn new(
        local: String,
        broker: Arc<Broker>,
        runtime: GroupRuntime,
        fleet: Arc<FleetGate>,
    ) -> Self {
        Self {
            local,
            broker,
            runtime,
            fleet,
            lease: std::sync::OnceLock::new(),
            readers: std::sync::OnceLock::new(),
            wanted: AtomicBool::new(false),
            runs: AtomicBool::new(false),
            served: parking_lot::Mutex::default(),
            released: parking_lot::Mutex::default(),
            superseded: parking_lot::Mutex::default(),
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

    /// Decide for this feed pass whether the engine serves in-memory shards:
    /// once the fleet has finalized `raft_memory_shards`, and only with a
    /// lease to fence the groups. Until then `shards::memory` serves them,
    /// so a broker that predates the switch never serves beside one that
    /// made it.
    ///
    /// `None` while this broker cannot tell: it has a lease and has not yet
    /// taken a registration's answer. Neither path serves the shards then,
    /// since a new cluster finalizes the feature at its first registration
    /// and the answer may still be on its way.
    pub(super) fn decide(&self) -> Option<bool> {
        let runs = match self.lease.get() {
            Some(_) => self.fleet.view().decides(fleet::RAFT_MEMORY_SHARDS),
            None => Some(false),
        };
        let wanted = runs == Some(true);
        // Set at once, cleared only by the pass that has closed every group
        // ([`Self::apply`]): until then a write to a shard just unserved
        // would still find its group open.
        self.wanted.store(wanted, Ordering::Release);
        if wanted {
            self.runs.store(true, Ordering::Release);
        }
        runs
    }

    /// Note the generations `shards::memory` served, in the pass that hands
    /// its shards over.
    pub(super) fn supersede(&self, served: &HashMap<ShardKey, u64>) {
        let mut superseded = self.superseded.lock();
        for (key, generation) in served {
            let floor = superseded.entry(key.clone()).or_default();
            *floor = (*floor).max(*generation);
        }
    }

    /// Whether the engine serves in-memory shards as of the last pass.
    pub(crate) fn runs(&self) -> bool {
        self.runs.load(Ordering::Acquire)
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
        let mut keys: Vec<&ShardKey> = assignments.keys().collect();
        keys.sort();
        let mut closes = Vec::new();
        let mut opens = Vec::new();
        for key in keys {
            let assignment = &assignments[key];
            let current = self.served.lock().get(key).copied();
            let serves = key.kind == ShardKind::Stream
                && assignment.leader == self.local
                && !assignment.is_draining()
                && self.in_memory_at(key, assignment.incarnation).await;
            if !serves {
                // Another owner or a release comes at a later generation.
                self.superseded.lock().remove(key);
                if let Some(served) = current {
                    closes.push((key.clone(), served, handoff(assignment, &self.local)));
                }
                continue;
            }
            let wanted = Served {
                generation: assignment.generation,
                incarnation: assignment.incarnation,
            };
            {
                let mut superseded = self.superseded.lock();
                match superseded.get(key) {
                    Some(old) if wanted.generation <= *old => continue,
                    Some(_) => {
                        superseded.remove(key);
                    }
                    None => {}
                }
            }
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
        self.superseded
            .lock()
            .retain(|key, _| assignments.contains_key(key));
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
        // Turned off: every group this engine served is closed now, so a
        // write may take the old path again.
        if !self.wanted.load(Ordering::Acquire) && self.served.lock().is_empty() {
            self.runs.store(false, Ordering::Release);
        }
        // After the closes, so a reopened key's old group is gone first.
        for (key, wanted) in opens {
            self.open(&key, wanted).await;
        }
        // After every close above has finished, so a release is never
        // reported for a shard whose group can still answer a write.
        let mut released: HashMap<ShardKey, u64> = assignments
            .iter()
            .filter(|(key, assignment)| {
                is_release(assignment, &self.local) && !self.served.lock().contains_key(*key)
            })
            .map(|(key, assignment)| (key.clone(), assignment.generation))
            .collect();
        // Reported like a release: the control plane names this broker
        // again, at the next generation.
        released.extend(
            self.superseded
                .lock()
                .iter()
                .map(|(key, generation)| (key.clone(), *generation)),
        );
        *self.released.lock() = released;
    }

    /// Whether `key` is a shard of a stream registered here in memory, at
    /// `incarnation` when the assignment names one.
    async fn in_memory_at(&self, key: &ShardKey, incarnation: u64) -> bool {
        self.broker
            .stream_metadata(&key.tenant_id, &key.namespace, &key.stream)
            .await
            .is_some_and(|metadata| {
                !metadata.durable && (incarnation == 0 || metadata.incarnation == incarnation)
            })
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
        // A new owner starts empty; group state from an earlier term goes.
        self.readers().begin_term(key).await;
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

    fn readers(&self) -> &ShardReaders {
        self.readers
            .get_or_init(|| ShardReaders::new(Arc::clone(&self.broker)))
    }
}

#[cfg(test)]
mod tests;
