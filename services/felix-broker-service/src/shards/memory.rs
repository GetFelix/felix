//! The shards of in-memory streams on a broker whose durable shards run on
//! Raft.
//!
//! Each shard has one owner, the broker the control plane names leader. It
//! serves at the assigned generation while the routes name that generation
//! and the broker holds its control-plane lease; nothing is replicated, a
//! publish is acknowledged on enqueue, and a new owner starts empty. On a
//! broker that runs the Raft engine each served shard is a memory group, a
//! single-voter Raft group over a log kept in memory, which every write
//! passes through and which reads the lease itself
//! (`docs/memory-groups-design.md`).
//!
//! The routing feed hands this module every stream shard the Raft engine left
//! (`Durable::No` in `shards/raft.rs`). There is no fence round, no disk log
//! and no replication pass: the lease, the generation and the release are the
//! whole fence.
//! A broker that loses its lease refuses at the write fence
//! ([`ShardFence::admit`]) and its readers are ended
//! ([`ShardReaders::watch_leadership`]); the control plane places the shard
//! elsewhere only after that lease has run out. A broker that sees the shard
//! placed elsewhere closes it with `close_stream_shard`, which tells every
//! reader the generation it moved at. See `docs/hybrid-retirement.md`,
//! "In-memory shards".

use std::sync::Arc;

use felix_common::random::HashMap;

use super::lifecycle::fence::ShardFence;
use super::lifecycle::{Phase, QUIESCE_BOUND, ShardReaders, no_owner};
use super::watch::ShardAssignment;
use super::{ShardKey, ShardKind};

/// The in-memory stream shards this broker owns, and the fence they serve
/// through.
pub(crate) struct MemoryShards {
    local: String,
    broker: Arc<felix_broker::Broker>,
    /// The same fence every write path enters, so a memory shard is refused
    /// where any other shard is.
    fence: Arc<ShardFence>,
    readers: ShardReaders,
    /// Shards serving here, and what they serve at.
    served: parking_lot::Mutex<HashMap<ShardKey, Served>>,
    /// Shards the control plane released from this broker and that are
    /// closed here, by the release's generation. The heartbeat reports them.
    released: parking_lot::Mutex<HashMap<ShardKey, u64>>,
    /// The memory groups served shards run as. `None` on a broker without
    /// the Raft engine, where the fence alone gates the writes.
    #[cfg(feature = "raft")]
    groups: Option<MemoryGroups>,
}

/// Where a served shard's memory group is opened, and the lease it reads.
#[cfg(feature = "raft")]
pub(crate) struct MemoryGroups {
    pub(crate) runtime: felix_replication::raft::GroupRuntime,
    pub(crate) lease: Arc<dyn felix_replication::raft::BrokerLease>,
}

/// The applied entries a memory group's log keeps. Nothing reads them back:
/// subscribers read the stream's ring, and its records share their buffers.
#[cfg(feature = "raft")]
pub(super) const GROUP_KEEPS: std::num::NonZeroUsize =
    std::num::NonZeroUsize::new(64).expect("nonzero");

impl MemoryShards {
    pub(crate) fn new(
        local: impl Into<String>,
        broker: Arc<felix_broker::Broker>,
        fence: Arc<ShardFence>,
        readers: ShardReaders,
    ) -> Self {
        Self {
            local: local.into(),
            broker,
            fence,
            readers,
            served: parking_lot::Mutex::default(),
            released: parking_lot::Mutex::default(),
            #[cfg(feature = "raft")]
            groups: None,
        }
    }

    /// Run every shard served here as a memory group on `groups.runtime`.
    #[cfg(feature = "raft")]
    pub(crate) fn with_groups(mut self, groups: MemoryGroups) -> Self {
        self.groups = Some(groups);
        self
    }

    /// The releases this broker has carried out: each shard released from
    /// it and closed here, with the release's generation. Listed only once
    /// the close is done, writes in flight abandoned included, so the
    /// control plane may name the successor on reading it.
    pub(crate) fn released(&self) -> Vec<(ShardKey, u64)> {
        let mut released: Vec<_> = self
            .released
            .lock()
            .iter()
            .map(|(key, generation)| (key.clone(), *generation))
            .collect();
        released.sort();
        released
    }

    /// The shards serving here and the generation each serves at.
    pub(crate) fn servable(&self) -> HashMap<ShardKey, u64> {
        self.served
            .lock()
            .iter()
            .map(|(key, served)| (key.clone(), served.generation))
            .collect()
    }

    /// Take every stream shard out of `assignments`. Called with what the
    /// Raft engine left, which is only shards of streams registered in
    /// memory, so no durable shard reaches the hybrid lifecycle either.
    ///
    /// With `serves` false the Raft engine serves them, so the fence is
    /// told of none of them.
    pub(crate) fn take(
        &self,
        assignments: &mut HashMap<ShardKey, ShardAssignment>,
        serves: bool,
    ) -> HashMap<ShardKey, ShardAssignment> {
        let keys: Vec<ShardKey> = assignments
            .keys()
            .filter(|key| key.kind == ShardKind::Stream)
            .cloned()
            .collect();
        let mut taken = HashMap::default();
        for key in keys {
            if let Some(assignment) = assignments.remove(&key) {
                if serves {
                    self.fence.serve_in_memory(&key);
                }
                taken.insert(key, assignment);
            }
        }
        self.fence
            .retain_in_memory(|key| serves && taken.contains_key(key));
        taken
    }

    /// Bring the shards served here in line with `assignments`, the ones
    /// [`Self::take`] returned.
    pub(crate) async fn apply(&self, assignments: &HashMap<ShardKey, ShardAssignment>) {
        let mut keys: Vec<&ShardKey> = assignments.keys().collect();
        keys.sort();
        let mut closes = Vec::new();
        let mut opens = Vec::new();
        for key in keys {
            let assignment = &assignments[key];
            let current = self.served.lock().get(key).copied();
            let serves = assignment.leader == self.local
                && !assignment.is_draining()
                && self.in_memory_at(key, assignment.incarnation).await;
            if !serves {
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
                // between, so it carries on with what it holds.
                Some(served) if served.continues_to(wanted) => {
                    if self.continue_group(key, wanted.generation) {
                        self.fence.open(key, wanted.generation);
                        self.fence
                            .record_phase(key, Phase::Active, wanted.generation);
                        self.served.lock().insert(key.clone(), wanted);
                    } else {
                        // No group to carry on: close the shard, and the
                        // next pass opens it again from nothing served.
                        closes.push((key.clone(), served, handoff(assignment, &self.local)));
                    }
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
        // Every closing shard stops taking writes before anything waits, and
        // the waits share one bound, so a pass that closes many shards holds
        // up the feed (and the Raft shards it carries) for that bound at most.
        for (key, served, _) in &closes {
            self.shut(key, *served);
        }
        let closing: felix_common::random::HashSet<&ShardKey> =
            closes.iter().map(|(key, _, _)| key).collect();
        let (after, now): (Vec<_>, Vec<_>) = opens
            .into_iter()
            .partition(|(key, _)| closing.contains(key));
        for (key, wanted) in now {
            self.open(&key, wanted).await;
        }
        let deadline = tokio::time::Instant::now() + QUIESCE_BOUND;
        futures::future::join_all(
            closes
                .iter()
                .map(|(key, served, to)| self.finish_close(key, *served, to.clone(), deadline)),
        )
        .await;
        // A key reopened at a new generation only once its close is done.
        for (key, wanted) in after {
            self.open(&key, wanted).await;
        }
        // After every close above has finished, so a release is never
        // reported for a shard that can still answer a write.
        let released = assignments
            .iter()
            .filter(|(key, assignment)| {
                is_release(assignment, &self.local) && !self.served.lock().contains_key(*key)
            })
            .map(|(key, assignment)| (key.clone(), assignment.generation))
            .collect();
        *self.released.lock() = released;
    }

    /// Whether `key` is a shard of a stream registered here in memory, at
    /// `incarnation` when the assignment names one. Anything else is not
    /// served this pass: a stream recreated durable is the Raft engine's
    /// once the catalog says so.
    async fn in_memory_at(&self, key: &ShardKey, incarnation: u64) -> bool {
        self.broker
            .stream_metadata(&key.tenant_id, &key.namespace, &key.stream)
            .await
            .is_some_and(|metadata| {
                !metadata.durable && (incarnation == 0 || metadata.incarnation == incarnation)
            })
    }

    async fn open(&self, key: &ShardKey, wanted: Served) {
        // Before the fence opens, so no write is admitted that the group
        // cannot take. A shard whose group did not open is not served, and
        // the next pass tries again.
        let Some(opened) = self.open_group(key, wanted.generation).await else {
            return;
        };
        // A new owner starts empty; group state from an earlier term goes.
        self.readers.begin_term(key).await;
        self.fence.open(key, wanted.generation);
        self.fence
            .record_phase(key, Phase::Active, wanted.generation);
        self.served.lock().insert(key.clone(), wanted);
        // Named in the log so a perf run can show its shards ran as groups.
        let memory_group = opened.armed.is_some();
        opened.keep();
        tracing::info!(
            stream = %key.stream,
            shard = key.shard,
            generation = wanted.generation,
            memory_group,
            "in-memory shard serving",
        );
    }

    /// Stop serving `key`: no write enters from here on, and it is no
    /// longer servable.
    fn shut(&self, key: &ShardKey, served: Served) {
        self.fence.close(key);
        self.fence
            .record_phase(key, Phase::Closed, served.generation);
        self.served.lock().remove(key);
    }

    /// Drop what a [`Self::shut`] shard holds once the writes already in it
    /// are done, or at `deadline`. Readers are ended with `to`, which names
    /// the generation the shard moved at.
    async fn finish_close(
        &self,
        key: &ShardKey,
        served: Served,
        to: felix_broker::ShardHandoff,
        deadline: tokio::time::Instant,
    ) {
        if tokio::time::timeout_at(deadline, self.fence.quiesce(key))
            .await
            .is_err()
        {
            tracing::warn!(
                stream = %key.stream,
                shard = key.shard,
                "closing an in-memory shard with writes still in flight",
            );
        }
        // A write still unanswered now is refused at its answer: the
        // successor may open as soon as this close is reported.
        self.fence.abandon(key, served.generation);
        // The group stops admitting and answering before the close first
        // waits, so a write still inside it is not acknowledged even when
        // the shared bound has already run out. Only freeing its slot can
        // outlast the bound; a reopen that meets it tries again next pass.
        let _ = tokio::time::timeout_at(deadline, self.close_group(key)).await;
        if let Err(err) = self.readers.close(key, Some(to)).await {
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
}

#[cfg(feature = "raft")]
impl MemoryShards {
    /// Open `key`'s memory group at `generation`. `None` if it did not
    /// open. The group is closed again when the guard drops before
    /// [`OpenedGroup::keep`], so a pass dropped halfway leaves no slot taken.
    async fn open_group(&self, key: &ShardKey, generation: u64) -> Option<OpenedGroup> {
        let Some(groups) = &self.groups else {
            return Some(OpenedGroup { armed: None });
        };
        let group = felix_replication::raft::GroupId::new(key.clone(), 0);
        match groups
            .runtime
            .open_memory(group, generation, GROUP_KEEPS, Arc::clone(&groups.lease))
            .await
        {
            Ok(_) => Some(OpenedGroup {
                armed: Some((groups.runtime.clone(), key.clone())),
            }),
            Err(err) => {
                tracing::warn!(
                    stream = %key.stream,
                    shard = key.shard,
                    generation,
                    error = %err,
                    "could not open an in-memory shard's memory group",
                );
                None
            }
        }
    }

    /// Carry `key`'s memory group on at `generation`. False if there is no
    /// group to carry on.
    fn continue_group(&self, key: &ShardKey, generation: u64) -> bool {
        let Some(groups) = &self.groups else {
            return true;
        };
        let continued = groups.runtime.continue_memory(key, generation);
        if !continued {
            tracing::warn!(
                stream = %key.stream,
                shard = key.shard,
                generation,
                "an in-memory shard has no memory group to carry on; closing it",
            );
        }
        continued
    }

    async fn close_group(&self, key: &ShardKey) {
        if let Some(groups) = &self.groups {
            groups.runtime.close(key).await;
        }
    }
}

/// A memory group [`MemoryShards::open_group`] opened, closed on drop
/// unless kept.
struct OpenedGroup {
    #[cfg(feature = "raft")]
    armed: Option<(felix_replication::raft::GroupRuntime, ShardKey)>,
    #[cfg(not(feature = "raft"))]
    armed: Option<std::convert::Infallible>,
}

impl OpenedGroup {
    /// The shard is served now; its close closes the group.
    fn keep(mut self) {
        self.armed = None;
    }
}

#[cfg(feature = "raft")]
impl Drop for OpenedGroup {
    fn drop(&mut self) {
        if let Some((runtime, key)) = self.armed.take() {
            tokio::spawn(async move { runtime.close(&key).await });
        }
    }
}

#[cfg(not(feature = "raft"))]
impl MemoryShards {
    async fn open_group(&self, _key: &ShardKey, _generation: u64) -> Option<OpenedGroup> {
        Some(OpenedGroup { armed: None })
    }

    fn continue_group(&self, _key: &ShardKey, _generation: u64) -> bool {
        true
    }

    async fn close_group(&self, _key: &ShardKey) {}
}

/// What one shard serves at here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Served {
    pub(super) generation: u64,
    pub(super) incarnation: u64,
}

impl Served {
    /// Whether `next` is the generation right after this one, for the same
    /// stream. Every placement write bumps the generation by one, so no other
    /// broker can have owned the shard in between.
    pub(super) fn continues_to(self, next: Served) -> bool {
        self.incarnation == next.incarnation && next.generation == self.generation + 1
    }
}

/// Whether `assignment` releases the shard from `local`: the control plane
/// names a successor and waits for this broker to report the shard closed
/// before it places it there. `docs/memory-groups-design.md`, "Moving a live
/// owner's shard".
pub(super) fn is_release(assignment: &ShardAssignment, local: &str) -> bool {
    assignment.leader == local && assignment.is_draining() && assignment.successor.is_some()
}

/// Where a reader of a shard this broker stops serving resumes, by the
/// assignment that stopped it.
pub(super) fn handoff(assignment: &ShardAssignment, local: &str) -> felix_broker::ShardHandoff {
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
