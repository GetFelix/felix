//! Where records are kept: a log-structured segment store, and the caches
//! projected from it.
//!
//! **Start at [`disk_log::DiskLog`].** That is the durable log a stream shard
//! is made of — append, read a range, recover a torn tail. [`segment`] is the
//! byte format underneath it, [`EphemeralCache`] is the in-memory store a
//! broker without durable storage uses instead, and [`LogCache`] is the
//! key-to-latest-value projection that makes a cache out of a log.
//!
//! Three properties everything here rests on, each explained in
//! `docs/durable-storage.md`:
//!
//! - **Records below the high-water mark are never rewritten**, which is what
//!   lets recovery trust "valid bytes end at EOF".
//! - **A torn tail is repaired; interior corruption is fatal.** Refusing to
//!   start beats silently losing acknowledged records.
//! - **Indexes are derived, never trusted** — a missing, short or stale index
//!   is rebuilt from the segment it describes.
//!
//! [`CommitSequencer`] is the odd one out: it orders publishes rather than
//! storing them, and lives here because the order is per durable log and is
//! shared with the cache write path.
//!
//! ## Modules
//!
//! - The log: [`log`] (the trait and its types), [`disk_log`] (the durable
//!   implementation), [`segment`] (one segment file and its index), and `io`
//!   (positioned reads, preallocation, flushes).
//! - Projections of a log: [`cache`] ([`StorageApi`] and its two stores) and
//!   [`counter_log`], which both compact in the background through `compaction`.
//! - `index_snapshot`: the key index a compaction pass writes to disk, so a
//!   restart replays only the log past it.
//! - `shard_slots`: the per-shard open and close every store above shares.
//!   `legacy_swap` settles, before that open, a compaction swap an older build
//!   left half done. `incarnation` picks which incarnation of a stream a store
//!   opens, retires a deleted one's directories, and measures the shard
//!   directories a Raft rotation kept aside.
//! - [`encryption`]: a shard's `keyring` of data keys and the keys segment
//!   bodies and whole files are sealed under, for encryption at rest.
//! - [`storage_identity`]: the random id a data directory keeps, so peers can
//!   tell a restarted disk from a wiped one. [`run_state`] gives it a new one
//!   when a crash may have lost what it acknowledged. [`controlplane_view`]
//!   keeps what the control plane last told this broker, for a start without
//!   it.
//! - `fs`: where every file and directory call goes, so a simulation can keep
//!   a broker's data directory in memory. `sim_fs`, behind the `sim` feature,
//!   registers those directories and cuts their power.
//! - Ordering and reporting: `commit_order` ([`CommitSequencer`]),
//!   [`metrics_names`], and the errors every call returns ([`StorageError`],
//!   [`Corruption`]). [`open_files`] raises the process's open-file limit
//!   and recognises an exhausted one.
//! - `raft_log`, behind the `raft` feature: a [`DiskLog`] as an openraft
//!   log, one record per entry. `metadata_store`, behind the same feature:
//!   the member file the control plane keeps beside that log, and whether a
//!   member may start on a data directory. `raft_copy`, behind the same
//!   feature: which copy of a shard a Raft member is, the marks the data root
//!   keeps for it, and the gate a restored root fails.
//! - [`waiters`]: tasks waiting on a watched position, woken only by the
//!   advance that reaches theirs.
//! - [`tiered`] is an interface with no implementation yet.
//! - `fuzzing`, behind the feature of that name, is how the targets in `fuzz/`
//!   reach decoders this crate does not export.

pub mod cache;
mod commit_order;
mod compaction;
pub mod controlplane_view;
pub mod counter_log;
pub mod disk_log;
pub mod disk_space;
pub mod encryption;
mod error;
#[cfg(any(debug_assertions, test, feature = "fault-injection"))]
pub mod fault;
pub(crate) mod fs;
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;
pub mod hops;
mod incarnation;
mod index_snapshot;
pub(crate) mod io;
mod legacy_swap;
pub mod log;
#[cfg(feature = "raft")]
pub mod metadata_store;
pub mod metrics_names;
pub mod open_files;
pub mod panic_guard;
#[cfg(feature = "raft")]
pub mod raft_copy;
#[cfg(feature = "raft")]
pub mod raft_log;
pub mod run_state;
pub mod segment;
mod shard_slots;
#[cfg(feature = "sim")]
pub mod sim_fs;
pub(crate) mod state_file;
pub mod storage_identity;
mod task;
pub mod tiered;
pub mod waiters;

pub use cache::{
    CacheChange, CacheCondition, CacheObserver, CacheSnapshotEntry, ConditionalWrite,
    EphemeralCache, LogCache, StorageApi, VersionedValue,
};
pub use commit_order::{CommitSequencer, CommitTurn, Superseded};
pub use counter_log::CounterStore;
pub use disk_log::{DiskLog, DiskLogProvider, inspect};
pub use error::{Corruption, CorruptionKind, CorruptionSite, Result, StorageError};
pub use incarnation::{MarkerRead, StreamMarker, kept_bytes_by_tenant};
pub use storage_identity::StorageId;
