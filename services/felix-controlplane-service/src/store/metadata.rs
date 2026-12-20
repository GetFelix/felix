//! The metadata store: the one type every caller holds.
//!
//! A store is three things. The applied state (an [`InMemoryStore`]) answers
//! reads. A read gate decides whether it may: a replicated member serves
//! nothing until it has caught up after a restart, because unavailable beats
//! stale. Writes are built once in [`writes`] and sent through a [`Propose`]
//! port, which is the only part that differs between a standalone store and a
//! member of the metadata group.
//!
//! The methods are grouped by what they act on: [`tenancy`] (tenants,
//! namespaces, streams, caches), [`fleet`] (nodes, features, audit),
//! [`shards`] (assignments and their epochs), [`placement`] (what placement
//! reads and keeps) and [`auth`] (issuers, keys, RBAC, refresh tokens).
use std::sync::Arc;

use super::memory::InMemoryStore;
use super::propose::{Propose, unexpected_shape};
use super::raft::state_machine::MetadataStateMachine;
use super::raft::{
    CACHE_INCARNATION_LEVEL, INCARNATION_LEVEL, PLACEMENT_INCARNATION_LEVEL, ROOT_SEQUENCE_LEVEL,
    RaftGroup, STREAM_FENCE_LEVEL,
};
use super::writes;
use super::{StoreConfig, StoreError, StoreResult};
use crate::raft::RaftHandle;
use crate::store::raft::command::MetaResponse;

mod auth;
mod fleet;
mod placement;
mod shards;
mod tenancy;

/// Tenants, namespaces, streams, caches, nodes, shard assignments and the
/// per-tenant auth state: every operation the API and the background loops
/// need.
///
/// Callers cannot tell a standalone store from a member of the metadata
/// group, so change ordering, conflicts and not-found behave the same on
/// both, and one contract suite runs against each.
pub struct MetadataStore {
    applied: Applied,
    gate: ReadGate,
    port: Arc<dyn Propose>,
    /// The metadata group this store is a member of, if any.
    group: Option<Arc<RaftGroup>>,
    /// Heartbeats carry a root sequence every time, so a group that keeps
    /// none is logged once per level.
    root_sequence_unkept: OncePerLevel,
}

/// Where reads are served from.
enum Applied {
    /// A store with no group owns its state.
    Standalone(Arc<InMemoryStore>),
    /// A group member reads what its state machine applied.
    Group(Arc<MetadataStateMachine>),
}

/// Whether the applied state may be read yet.
enum ReadGate {
    Open,
    /// Closed until this member has caught up after a restart.
    CaughtUp(Arc<RaftGroup>),
}

impl ReadGate {
    fn check(&self) -> StoreResult<()> {
        match self {
            Self::Open => Ok(()),
            Self::CaughtUp(group) => group.caught_up(),
        }
    }
}

impl MetadataStore {
    /// A store with no group: it applies every write in place and loses its
    /// state at restart. For tests, development, and a single instance that
    /// needs no durability.
    pub fn in_memory(config: StoreConfig) -> Self {
        Self::standalone(InMemoryStore::new(config))
    }

    /// [`Self::in_memory`] over state that was configured first, such as the
    /// engine it reports ([`InMemoryStore::with_shard_engine`]).
    pub fn standalone(state: impl Into<Arc<InMemoryStore>>) -> Self {
        let state = state.into();
        // Always at the newest level, so nothing waits on a group to start it.
        state.start_key_counter_standalone();
        Self {
            applied: Applied::Standalone(Arc::clone(&state)),
            gate: ReadGate::Open,
            port: state,
            group: None,
            root_sequence_unkept: OncePerLevel::default(),
        }
    }

    /// A standalone store reporting `shard_engine`, for tests that start from
    /// one built without it.
    #[cfg(test)]
    pub(crate) fn with_shard_engine(self, shard_engine: &str) -> Self {
        let Applied::Standalone(state) = self.applied else {
            panic!("a standalone store");
        };
        drop(self.port);
        let state = Arc::try_unwrap(state).unwrap_or_else(|_| panic!("an unshared store"));
        Self::standalone(state.with_shard_engine(shard_engine))
    }

    /// A member of the metadata group behind `handle`, applying into
    /// `machine`. Also registers this member's leader service with `handle`,
    /// so build one store per handle.
    pub fn raft(handle: RaftHandle, machine: Arc<MetadataStateMachine>) -> Self {
        Self::over_group(Arc::new(RaftGroup::new(handle, machine)))
    }

    /// A member of the metadata group, for a caller that also drives the
    /// member's background tasks through the group.
    pub fn over_group(group: Arc<RaftGroup>) -> Self {
        Self {
            applied: Applied::Group(group.machine()),
            gate: ReadGate::CaughtUp(Arc::clone(&group)),
            port: Arc::clone(&group) as Arc<dyn Propose>,
            group: Some(group),
            root_sequence_unkept: OncePerLevel::default(),
        }
    }

    /// The group this store is a member of, or `None` for a standalone store.
    pub fn group(&self) -> Option<&Arc<RaftGroup>> {
        self.group.as_ref()
    }

    /// The applied state once the gate lets it be read.
    fn applied(&self) -> StoreResult<&InMemoryStore> {
        let state = self.gated()?;
        #[cfg(test)]
        state.faults.refuse_reads()?;
        Ok(state)
    }

    /// [`Self::applied`] without the injected read failures, for the reads a
    /// request's credential and scope checks make.
    fn gated(&self) -> StoreResult<&InMemoryStore> {
        self.gate.check()?;
        Ok(self.applied_state())
    }

    /// The applied state, however far it has caught up.
    pub(crate) fn applied_state(&self) -> &InMemoryStore {
        match &self.applied {
            Applied::Standalone(state) => state,
            Applied::Group(machine) => machine.store(),
        }
    }

    /// The group member behind a store built over one.
    #[cfg(test)]
    pub(crate) fn member(&self) -> &Arc<RaftGroup> {
        self.group.as_ref().expect("a store over a group")
    }

    pub(crate) fn port(&self) -> &dyn Propose {
        &*self.port
    }

    /// Whether every member is known to be at the level that keeps placement
    /// acknowledgements. Below it a restore does not raise the incarnation,
    /// so an acknowledgement says nothing about what a broker would take as
    /// current.
    async fn acks_unproven(&self) -> bool {
        self.port
            .cluster_version_if_known()
            .await
            .is_none_or(|level| level < PLACEMENT_INCARNATION_LEVEL)
    }
}

/// Whether a condition seen on every request has already been logged at
/// this metadata level.
#[derive(Debug, Default)]
struct OncePerLevel(std::sync::atomic::AtomicU32);

impl OncePerLevel {
    /// True the first time it is called at `level`, and again after a call
    /// at another level.
    fn first_at(&self, level: u16) -> bool {
        let marked = u32::from(level) + 1;
        self.0.swap(marked, std::sync::atomic::Ordering::Relaxed) != marked
    }
}

/// The fences a leader answered with. A leader that predates the request
/// leads a group below level 57, whose deletes were proposed without a fence,
/// so there is none. At 57 or above no answer is refused: read locally, a
/// lagging member would answer a delete it has not applied as done.
fn fences_from(
    answer: Option<MetaResponse>,
    level: u16,
) -> StoreResult<Vec<crate::model::StreamDeleteFence>> {
    match answer {
        Some(MetaResponse::DeleteFences { fences }) => Ok(fences),
        Some(_) => Err(unexpected_shape("delete fences")),
        None if level < STREAM_FENCE_LEVEL => Ok(Vec::new()),
        None => Err(StoreError::Unexpected(anyhow::anyhow!(
            "the metadata leader did not read the delete fences"
        ))),
    }
}

#[cfg(test)]
mod tests;
