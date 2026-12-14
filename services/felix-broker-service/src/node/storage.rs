//! Opening what the broker keeps on disk, and building the `Broker` over it.
//!
//! Durable storage is opened before the listener binds: recovering segments
//! can take time and can fail, and both are better surfaced as a startup
//! error than as a failed publish once traffic is arriving.

use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use felix_broker::{Broker, DurableStorage};
use felix_storage::StorageId;

use crate::cluster::membership::Registered;
use crate::config::{BrokerConfig, DurableStorageConfig};

/// Open durable storage, the cache, consumer groups and counters, and build
/// the broker over them. Without durable storage all of them are left out:
/// each cache then runs as a memory group ([`MemoryGroupCaches`]).
///
/// Durable storage comes with the lock on its root ([`lock_root`]), taken
/// before anything read or wrote there and held by the caller for as long as
/// the broker runs.
///
/// Also returns the data directory's storage id, read before the broker
/// registers so the control plane and peers only ever see the id of the data
/// it serves; whether this start rotated it: after a crash that may have
/// lost records the broker acknowledged, or because `registered`, the
/// control plane's record of this node, names a later incarnation than the
/// one the directory recorded; whether `registered` names another
/// storage id; and what the directory kept of its ballots ([`Kept`]).
pub(crate) fn open_with(
    config: &BrokerConfig,
    durable: Option<(DurableStorageConfig, &felix_storage::disk_log::RootLock)>,
    registered: Option<&Registered>,
) -> Result<(Broker, Option<DurableStorage>, StorageId, bool, bool, Kept)> {
    // Test-only: the cluster harness's power loss. Armed before any store
    // opens, since the model takes what is already on disk as durable.
    #[cfg(debug_assertions)]
    felix_storage::fault::arm_power_loss_from_env().context("arm the simulated power loss")?;
    if let Some((durable, lock)) = &durable {
        anyhow::ensure!(
            lock.dir() == durable.root,
            "{} is opened under the lock on {}",
            durable.root.display(),
            lock.dir().display()
        );
    }
    let durable_config = durable.map(|(durable, _)| durable);
    // Before any store opens: a store's recovery is the first write of this
    // run, and the record that a run is under way must already be on disk.
    let (storage_id, unclean, replaced, kept) = match &durable_config {
        Some(durable) => start_run(
            &durable.root,
            &durable.log,
            registered,
            witness_dir().as_deref(),
        )?,
        // Nothing on disk outlives the process, so a restart is a wipe.
        None => (storage_id(None)?, false, false, Kept::default()),
    };
    let hold = retention_hold(config);
    let durable_storage = match &durable_config {
        Some(durable) => {
            tracing::info!(config = %durable.summary(), "opening durable stream storage");
            let cluster_node = config.membership.as_ref().map(|m| m.node_id.as_str());
            let stream_log = felix_storage::log::LogConfig {
                retention_hold: hold,
                ..durable
                    .stream_log(cluster_node)
                    .context("resolve the node id for offloaded segments")?
            };
            let storage = DurableStorage::open(&durable.root, stream_log)
                .with_context(|| format!("open durable storage at {}", durable.root.display()))?;
            Some(storage)
        }
        None => {
            tracing::info!(
                "durable stream storage disabled (set FELIX_DURABLE_STORAGE_DIR to enable)"
            );
            None
        }
    };

    // The cache is a log when there is a disk to put one on.
    //
    // Under `caches/`, not the stream root: a shard directory is named from a
    // hash of its tenant, namespace and stream, so a cache and a stream sharing
    // a name would otherwise interleave their records. See
    // `docs/cache-on-log.md`.
    //
    // Without durable storage each cache is a memory group the engine runs,
    // and the store holds nothing.
    let cache: Box<dyn felix_storage::StorageApi + Send> = match &durable_config {
        Some(durable) => {
            let root = durable.root.join("caches");
            tracing::info!(root = %root.display(), "opening the cache on durable storage");
            Box::new(
                felix_storage::LogCache::open(
                    &root,
                    felix_storage::log::LogConfig {
                        retention_hold: hold,
                        ..durable.log.clone()
                    },
                )
                .with_context(|| format!("open the cache log at {}", root.display()))?,
            )
        }
        None => {
            tracing::info!("caches run as memory groups and are lost on restart");
            Box::new(MemoryGroupCaches)
        }
    };

    // Consumer-group positions live on their own root, for the same reason the
    // cache does: a stream named `orders` and a cache named `orders` must not
    // share a directory, and neither must the group state for either.
    //
    // Only with durable storage. A group whose position is lost on restart
    // redelivers everything it had already processed, so an in-memory version
    // would be worse than not offering queues at all.
    let consumer_groups = match &durable_config {
        Some(durable) => {
            let root = durable.root.join("groups");
            tracing::info!(root = %root.display(), "opening consumer-group state");
            let dead_root = durable.root.join("dead-letters");
            Some((
                std::sync::Arc::new(
                    felix_broker::ConsumerGroups::open(&root, durable.log.clone()).with_context(
                        || format!("open the consumer-group log at {}", root.display()),
                    )?,
                ),
                std::sync::Arc::new(
                    felix_broker::DeadLetters::open(&dead_root, durable.log.clone()).with_context(
                        || format!("open the dead-letter log at {}", dead_root.display()),
                    )?,
                ),
            ))
        }
        None => None,
    };

    let broker = Broker::new(cache)
        .with_topic_capacity(config.subscriber_queue_capacity.max(1))
        .context("configure subscriber queue depth")?
        .with_subscriber_queue_policy(config.subscriber_queue_policy)
        .with_subscriber_queue_max_bytes(config.subscriber_queue_max_bytes)
        .with_subscriber_queue_max_bytes_total(config.subscriber_queue_max_bytes_total)
        .with_replay_ring_max_bytes(
            config.replay_ring_max_bytes,
            config.replay_ring_max_bytes_total,
        )
        .with_cache_watch_max_bytes(
            config.cache_watch_max_bytes,
            config.cache_watch_max_bytes_total,
        );
    let broker = match consumer_groups {
        Some((groups, dead_letters)) => broker.with_consumer_groups(
            groups,
            dead_letters,
            Duration::from_millis(config.group_visibility_timeout_ms),
            config.group_max_attempts,
        ),
        None => broker,
    };
    if let Some(reader) = broker.group_reader() {
        reader.set_max_in_flight(config.group_max_in_flight);
    }
    let broker = match durable_storage.clone() {
        Some(storage) => broker.with_durable_storage(storage),
        None => broker,
    };
    // Counters on a root of their own, beside the cache's rather than inside
    // it: a counter record is a new durable shape, and a store of its own
    // keeps its blast radius to the counters. Only with durable storage — a
    // sum any restart resets is worse than refusing to count.
    let broker = match &durable_config {
        Some(durable) => {
            let root = durable.root.join("counters");
            tracing::info!(root = %root.display(), "opening counters");
            broker.with_counters(std::sync::Arc::new(
                felix_storage::CounterStore::open(&root, durable.log.clone())
                    .with_context(|| format!("open the counter log at {}", root.display()))?,
            ))
        }
        None => broker,
    };
    Ok((broker, durable_storage, storage_id, unclean, replaced, kept))
}

/// The cache store of a broker without durable storage. Each cache runs as
/// a memory group (`shards/raft/memory.rs`), so nothing is kept here and an
/// operation that reached it would be a routing bug: it is refused rather
/// than answered from a second copy.
#[derive(Debug)]
pub(crate) struct MemoryGroupCaches;

const IN_GROUPS: felix_storage::StorageError =
    felix_storage::StorageError::Unsupported("each cache of this broker runs as a memory group");

// The trait's arguments, unused: every operation is refused.
#[allow(clippy::too_many_arguments)]
#[async_trait::async_trait]
impl felix_storage::StorageApi for MemoryGroupCaches {
    async fn put(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: u32,
        _: &str,
        _: bytes::Bytes,
        _: Option<Duration>,
    ) -> felix_storage::Result<()> {
        Err(IN_GROUPS)
    }

    async fn get(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: u32,
        _: &str,
    ) -> felix_storage::Result<Option<bytes::Bytes>> {
        Err(IN_GROUPS)
    }

    async fn put_if(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: u32,
        _: &str,
        _: bytes::Bytes,
        _: Option<Duration>,
        _: felix_storage::CacheCondition,
    ) -> felix_storage::Result<felix_storage::ConditionalWrite> {
        Err(IN_GROUPS)
    }

    async fn delete_if(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: u32,
        _: &str,
        _: u64,
    ) -> felix_storage::Result<felix_storage::ConditionalWrite> {
        Err(IN_GROUPS)
    }

    async fn get_versioned(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: u32,
        _: &str,
    ) -> felix_storage::Result<Option<felix_storage::VersionedValue>> {
        Err(IN_GROUPS)
    }

    async fn delete(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: u32,
        _: &str,
    ) -> felix_storage::Result<Option<bytes::Bytes>> {
        Err(IN_GROUPS)
    }

    async fn len(&self) -> usize {
        0
    }

    async fn is_empty(&self) -> bool {
        true
    }
}

/// Lock the data directory at `root` for this process, creating it if it is
/// not there. Taken before anything reads or writes there: a second broker
/// on the directory would otherwise write its run record, and may rotate the
/// storage id, under the first. A filesystem that cannot lock a directory
/// fails here too, so the broker does not start on it.
pub(crate) fn lock_root(root: &Path) -> Result<felix_storage::disk_log::RootLock> {
    felix_storage::disk_log::RootLock::take(root)
        .with_context(|| format!("lock the data directory {}", root.display()))
}

/// Start a run on `root` and say what it started under: the storage id,
/// whether it was rotated, and whether the control plane last registered
/// this node under another id, now or at any start on this directory since.
/// That is the evidence of a wipe a copy cannot find in a set written since
/// (#1331): what the node held under the old id is gone or set aside. It is
/// kept on disk before the new id registers, so a restart after that still
/// knows. A node the control plane never registered, or one registered before
/// storage ids, held nothing under another id, so a new broker's copies vote
/// however new its directory is.
///
/// The last flag says the rotation was this directory's own crash, and that
/// the directory never replaced a lost copy ([`note_lost_copy`]). Ballots
/// are always synced, so such a crash kept every one. A restore rolls them
/// back, and a wiped directory's ballots may have been taken after the node
/// lost others, so neither keeps every promise it made. Without the control
/// plane's record of this node, or one without a storage id, nothing shows
/// the rotation was not a lost copy, so the flag is false (#2047).
///
/// Every run also writes a new run witness under `witness`, whether or not
/// the control plane answered, so a later start from the view never takes a
/// copy from before this run for the directory.
fn start_run(
    root: &Path,
    log: &felix_storage::log::LogConfig,
    registered: Option<&Registered>,
    witness: Option<&Path>,
) -> Result<(StorageId, bool, bool, Kept)> {
    // The id before this run rotates it: the control plane naming that one
    // is what tells a crash of this directory from a lost copy.
    let before = felix_storage::storage_identity::load(root)
        .with_context(|| format!("read the storage id under {}", root.display()))?;
    let copies = felix_storage::run_state::RootCopies {
        witness_dir: witness,
        control_plane: registered.and_then(|r| r.root_sequence),
    };
    let begun = begin_run_with(root, log, registered.map(|r| r.incarnation), copies)?;
    felix_storage::run_state::witness::witness(
        root,
        witness,
        this_boot_of(root),
        fresh_storage_id(),
    )
    .with_context(|| format!("write the run witness for {}", root.display()))?;
    let restored = begun.origin == felix_storage::storage_identity::Origin::Loaded
        && begun.recorded.behind(registered.map(|r| r.incarnation));
    let before_id =
        before.filter(|_| begun.origin == felix_storage::storage_identity::Origin::Loaded);
    let before = before_id.map(|id| id.to_hex());
    // Before `note_replaced`, which may write its marker for this crash.
    let lost = note_lost_copy(root, before.as_deref(), restored, registered)?;
    // An id a crash here rotated away with every ballot kept is the
    // directory's own too: a start may rotate twice before one registers.
    let rotated = felix_storage::run_state::rotated_ids(root)
        .with_context(|| format!("read the rotated storage ids under {}", root.display()))?;
    let own_id = registered
        .and_then(|r| r.storage_id.as_deref())
        .is_some_and(|prior| {
            before.as_deref() == Some(prior) || rotated.iter().any(|id| id.to_hex() == prior)
        });
    let rotation = last_rotation(root, begun.id, begun.rotated, registered)?;
    let minted_now = begun.origin != felix_storage::storage_identity::Origin::Loaded;
    let mint = last_mint(root, begun.id, minted_now, registered)?;
    let kept = Kept {
        promises: begun.rotated && !restored && own_id && !lost,
        // A record from before storage ids cannot tell this directory from a
        // wiped one, as for `promises` (#2047).
        ballots: !restored
            && !lost
            && (!begun.rotated || own_id)
            && registered.is_none_or(|r| r.storage_id.is_some()),
        // A set names a copy by the id the control plane registered, so
        // without one no set can readmit it.
        readmits: registered.is_some_and(|r| r.storage_id.is_some()),
        minted: begun.rotated
            || minted_now
            || credits(rotation, registered)
            || credits_mint(mint, registered),
        rotation,
        mint,
        deferred: false,
    };
    // Before the new id registers: a set written since names that one, and
    // one written before names this, still the directory's own copy.
    if kept.promises
        && let Some(before) = before_id
    {
        felix_storage::run_state::record_rotated_id(root, before)
            .with_context(|| format!("record the rotated storage id under {}", root.display()))?;
    }
    let replaced = note_replaced(root, begun.id, registered)?;
    Ok((begun.id, begun.rotated, replaced, kept))
}

/// The rotation that gave the directory `id`, if one did. A record that
/// names another id (a crash between it and the id's write) is removed, and
/// so is one the control plane's record gives no credit ([`credits`]): the
/// node registered since without this directory recording it, so sets from
/// before a loss may name `id`. A start that rotated just wrote the record,
/// bound to what the directory knew before this registration, so it stays
/// for the registration to move on.
fn last_rotation(
    root: &Path,
    id: StorageId,
    rotated: bool,
    registered: Option<&Registered>,
) -> Result<Option<felix_storage::run_state::Rotation>> {
    let context = || format!("read the rotation record under {}", root.display());
    let recorded = felix_storage::run_state::last_rotation(root).with_context(context)?;
    let kept = recorded.filter(|rotation| {
        let checked = registered.is_some_and(|r| r.storage_id.is_some());
        rotation.to == id && (rotated || !checked || credits(Some(*rotation), registered))
    });
    // Also clears a record that does not decode. Removing is a no-op when
    // there is none, and goes through the storage fs a simulation keeps.
    if kept.is_none() {
        felix_storage::run_state::forget_rotation(root)
            .with_context(|| format!("remove the rotation record under {}", root.display()))?;
    }
    Ok(kept)
}

/// The record of the start that wrote the directory's id `id` new, if one
/// did and it still counts. This start keeps the one it just wrote
/// (`minted_now`), unbound until this run registers. Any other start removes
/// an unbound record, since only the run that minted the id may bind it: a
/// crash before that registration loses the credit, which costs only a
/// readmission. A bound record is removed when it names another id or the
/// control plane's record gives it no credit ([`credits_mint`]).
fn last_mint(
    root: &Path,
    id: StorageId,
    minted_now: bool,
    registered: Option<&Registered>,
) -> Result<Option<felix_storage::run_state::Mint>> {
    let context = || format!("read the mint record under {}", root.display());
    let recorded = felix_storage::run_state::last_mint(root).with_context(context)?;
    let kept = recorded.filter(|mint| {
        let checked = registered.is_some_and(|r| r.storage_id.is_some());
        mint.id == id
            && (minted_now
                || (mint.bound.is_some() && (!checked || credits_mint(Some(*mint), registered))))
    });
    if kept.is_none() {
        felix_storage::run_state::forget_mint(root)
            .with_context(|| format!("remove the mint record under {}", root.display()))?;
    }
    Ok(kept)
}

/// Whether `mint` still says no set names the directory's id from before it
/// was written: the control plane names the minted id under the registration
/// the mint was bound to, or the next one, as [`credits`] reads a rotation's.
/// An unbound mint is never credited.
fn credits_mint(
    mint: Option<felix_storage::run_state::Mint>,
    registered: Option<&Registered>,
) -> bool {
    let Some((mint, registered)) = mint.zip(registered) else {
        return false;
    };
    registered.storage_id.as_deref() == Some(mint.id.to_hex().as_str())
        && bound_to(mint.bound, registered)
}

/// Whether the control plane's record is the registration `bound` names, or
/// the next one under the same node record.
fn bound_to(bound: Option<felix_storage::run_state::Binding>, registered: &Registered) -> bool {
    bound.is_some_and(|bound| {
        registered.registered_at_millis == Some(bound.registered_at_millis)
            && (registered.incarnation == bound.incarnation
                || Some(registered.incarnation) == bound.incarnation.checked_add(1))
    })
}

/// Whether `rotation` minted the directory's id with no registration since
/// that the directory did not record: the control plane names the id it
/// rotated from or to, under the node record the rotation was bound to, at
/// the bound incarnation or the next one. A rotation during a run (the Raft
/// restore gate, a deferred restore check) records a clean stop under the
/// new id, so the next start does not rotate again, and only this says no
/// set before it names the id.
///
/// Each registration this directory records moves the binding on, so a gap
/// means the node registered from another directory or an older release in
/// between, and a new registration time means the node was deleted and added
/// again. Neither is credited, nor is a rotation with no binding.
fn credits(
    rotation: Option<felix_storage::run_state::Rotation>,
    registered: Option<&Registered>,
) -> bool {
    let Some((rotation, registered)) = rotation.zip(registered) else {
        return false;
    };
    let names = registered
        .storage_id
        .as_deref()
        .is_some_and(|prior| prior == rotation.to.to_hex() || prior == rotation.from.to_hex());
    names && bound_to(rotation.bound, registered)
}

/// What a start found its directory kept of the ballots it took. Only
/// `promises` is read outside tests: the rest fed the hybrid's fence answers,
/// and goes with the records `start_run` keeps for them (#2263).
#[derive(Debug, Clone, Copy, Default)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct Kept {
    /// An unclean start whose crash kept every ballot: the flag
    /// [`start_run`]'s documentation describes.
    pub(crate) promises: bool,
    /// The directory kept every ballot it ever took, at a clean start or an
    /// unclean one: never restored, never a replacement for a lost copy,
    /// not registered under a record without a storage id, and after a
    /// rotation the control plane's record names the id it had before. What
    /// a fence answer attests as kept.
    pub(crate) ballots: bool,
    /// When `ballots` is false, a copy here counts again once a set
    /// introduced after the loss readmits it: the start was checked against
    /// a control plane record with a storage id.
    pub(crate) readmits: bool,
    /// This start minted the storage id, by rotating it or writing a new one, so
    /// no set written before it names the id. A lost copy with no recorded
    /// floor is readmitted only then. A rotation during an earlier run counts
    /// while the control plane's record shows no registration since that
    /// this directory did not record ([`credits`]), and so does an id an
    /// earlier start wrote new once that run's registration bound it
    /// ([`credits_mint`]).
    pub(crate) minted: bool,
    /// The rotation that gave the directory its id, for the deferred restore
    /// check to decide `minted` by.
    pub(crate) rotation: Option<felix_storage::run_state::Rotation>,
    /// The start that wrote the directory's id new, for the same.
    pub(crate) mint: Option<felix_storage::run_state::Mint>,
    /// A start from the view that kept it: what a fence answer attests is
    /// decided by the deferred restore check ([`Self::checked`]), and is
    /// nothing until then.
    pub(crate) deferred: bool,
}

#[cfg_attr(not(test), allow(dead_code))]
impl Kept {
    /// What a fence answer may attest as kept, or readmitted. A start from the view has not
    /// checked the directory against the control plane, and a restored one
    /// reads as kept until it has (`FelixRaftIdentityNoRestoreCheck.cfg` shows
    /// the loss without that check), so such a run attests nothing.
    pub(crate) fn attested(self, from_view: bool) -> Self {
        Self {
            promises: self.promises,
            ballots: self.ballots && !from_view,
            readmits: self.readmits && !from_view,
            ..self
        }
    }

    /// What a start from the view attests as kept once its deferred restore
    /// check found the directory current against `registered`: what a start
    /// that asked first would have. `self` is the run's own, not
    /// [`Self::attested`]. The check stops the broker on a restored or
    /// replaced directory, and the view is kept only by a run that did not
    /// rotate the id, so of [`start_run`]'s conditions only the record's
    /// storage id is left to apply. Readmission then follows the asked
    /// start's rule too: the run itself had no record to check it against.
    pub(crate) fn checked(self, registered: Option<&Registered>) -> Self {
        Self {
            ballots: self.ballots && registered.is_none_or(|r| r.storage_id.is_some()),
            readmits: registered.is_some_and(|r| r.storage_id.is_some()),
            minted: self.minted
                || credits(self.rotation, registered)
                || credits_mint(self.mint, registered),
            deferred: false,
            ..self
        }
    }
}

/// Whether the directory at `root` replaced a copy the node lost, now or at
/// any start since, recorded on disk before it returns. Now when `restored`,
/// or when `registered` names a storage id other than `before`, the id the
/// directory had before this start rotated it (`None` for a directory with
/// none), and other than one a crash here rotated away with every ballot
/// kept. That last is a start that rotated and stopped before its new id
/// registered: the next start finds the old id still registered. A directory
/// without the marker that has the replaced-storage one counts as lost: an
/// older build wrote that one after a crash too, so it cannot say which it
/// was.
pub(crate) fn note_lost_copy(
    root: &Path,
    before: Option<&str>,
    restored: bool,
    registered: Option<&Registered>,
) -> Result<bool> {
    let context = || format!("read the lost-copy marker under {}", root.display());
    let marked = felix_storage::run_state::lost_copy(root).with_context(context)?;
    let earlier = match marked {
        Some(lost) => lost,
        None => felix_storage::run_state::replaced(root).with_context(context)?,
    };
    let other = match registered.and_then(|r| r.storage_id.as_deref()) {
        Some(prior) if before != Some(prior) => {
            let rotated = felix_storage::run_state::rotated_ids(root).with_context(|| {
                format!("read the rotated storage ids under {}", root.display())
            })?;
            !rotated.iter().any(|id| id.to_hex() == prior)
        }
        _ => false,
    };
    let now = restored || other;
    let lost = earlier || now;
    if marked != Some(lost) {
        felix_storage::run_state::record_lost_copy(root, lost)
            .with_context(|| format!("record the lost-copy marker under {}", root.display()))?;
    }
    Ok(lost)
}

/// Whether the node held copies under a storage id other than `id`: the
/// control plane's record `registered` names another one, now or at any
/// earlier start on `root`. Recorded on disk before it returns.
pub(crate) fn note_replaced(
    root: &Path,
    id: StorageId,
    registered: Option<&Registered>,
) -> Result<bool> {
    let replaced_after = registered
        .filter(|r| {
            r.storage_id
                .as_deref()
                .is_some_and(|prior| prior != id.to_hex())
        })
        .map(|r| r.incarnation);
    let replaced_now = replaced_after.is_some();
    if let Some(after) = replaced_after {
        felix_storage::run_state::record_replaced(root, id, after)
            .with_context(|| format!("record a replaced storage id under {}", root.display()))?;
    }
    Ok(replaced_now
        || felix_storage::run_state::replaced(root).with_context(|| {
            format!("read the replaced-storage marker under {}", root.display())
        })?)
}

/// The id kept under the durable root, or, without durable storage, a random
/// one for this process that is never written down: a restart of such a
/// broker has lost everything, and a new id says so.
pub(crate) fn storage_id(root: Option<&Path>) -> Result<StorageId> {
    match root {
        Some(root) => felix_storage::storage_identity::load_or_create(root, fresh_storage_id)
            .map(|(id, _)| id)
            .with_context(|| format!("read the storage id under {}", root.display())),
        None => Ok(StorageId::from_bytes(fresh_storage_id())),
    }
}

/// Start a run on the data directory at `root` and return the id to announce.
/// A machine crash under `Periodic` or `None`, or after a Raft copy here
/// vouched for a record before syncing it, may have lost records peers
/// counted, and a directory older than the node's last registration may hold
/// fewer than they counted, so either comes back with a new id. On Linux a
/// process crash in the same boot keeps it. See `felix_storage::run_state`.
///
/// `copies` are the copies of the Raft root sequence kept outside the root,
/// which decide whether a relaxed crash keeps the Raft marks.
fn begin_run_with(
    root: &Path,
    log: &felix_storage::log::LogConfig,
    registered: Option<u64>,
    copies: felix_storage::run_state::RootCopies<'_>,
) -> Result<felix_storage::run_state::Begun> {
    let relaxed = felix_storage::run_state::relaxed(&log.fsync_mode);
    let begun = felix_storage::run_state::begin_with(
        root,
        relaxed,
        registered,
        copies,
        this_boot_of(root),
        || felix_storage::inspect::any_repair_pending(root, log),
        fresh_storage_id,
    )
    .with_context(|| format!("start a run on {}", root.display()))?;
    // A failed fsync may drop acknowledged pages with the machine still up.
    felix_storage::run_state::watch_poison(root);
    if begun.rotated {
        tracing::warn!(
            root = %root.display(),
            "starting under a new storage id, and leading no shard from the copy it led before"
        );
    }
    Ok(begun)
}

/// [`begin_run_with`] with no copy of the root sequence.
#[cfg(test)]
fn begin_run(
    root: &Path,
    log: &felix_storage::log::LogConfig,
    registered: Option<u64>,
) -> Result<felix_storage::run_state::Begun> {
    begin_run_with(root, log, registered, Default::default())
}

/// Where run witnesses are kept. See `felix_storage::run_state::witness`.
pub(crate) fn witness_dir() -> Option<std::path::PathBuf> {
    felix_storage::run_state::witness::default_dir()
}

/// The machine's boot id. Debug builds take it from the file
/// `FELIX_STORAGE_BOOT_ID_FILE` names when it exists, which is how the
/// cluster harness restarts a broker as if its machine had rebooted.
pub(crate) fn this_boot() -> Option<felix_storage::run_state::BootId> {
    #[cfg(debug_assertions)]
    if let Some(path) = std::env::var_os("FELIX_STORAGE_BOOT_ID_FILE")
        && let Ok(text) = std::fs::read_to_string(path)
    {
        return felix_storage::run_state::BootId::parse(&text);
    }
    felix_storage::run_state::this_boot()
}

/// The boot the machine holding `root` is in.
pub(crate) fn this_boot_of(root: &Path) -> Option<felix_storage::run_state::BootId> {
    let _ = root;
    this_boot()
}

/// Record that this run on `root` may have lost records it acknowledged with
/// the machine still up, so a crash before the next start rotates the id.
pub(crate) fn forget_boot(root: &Path) -> Result<()> {
    felix_storage::run_state::forget_boot(root)
        .with_context(|| format!("record an unsafe stop under {}", root.display()))
}

/// Record that this run on `root` stopped with everything it acknowledged
/// synced, so the next start keeps `id`.
pub(crate) fn mark_clean_stop(root: &Path, id: StorageId) -> Result<()> {
    felix_storage::run_state::mark_clean(root, id)
        .with_context(|| format!("record a clean stop under {}", root.display()))
}

/// Give the data directory under `root` a new storage id, for when its
/// contents have become an older copy of themselves: the restore tools. It
/// records the restore, so a standalone broker re-forms each group above
/// every offset it could have given out after the copy was taken.
pub(crate) fn rotate_storage_id(root: &Path) -> Result<StorageId> {
    felix_storage::run_state::rotate_for_restore(root, fresh_storage_id())
        .with_context(|| format!("write a new storage id under {}", root.display()))
}

/// Give the data directory under `root` a new storage id, running `before`
/// with the new id first. Unlike [`rotate_storage_id`] it records no restore.
pub(crate) fn rotate_storage_id_after(
    root: &Path,
    before: impl FnOnce(StorageId) -> Result<()>,
) -> Result<StorageId> {
    let fresh = fresh_storage_id();
    before(StorageId::from_bytes(fresh))?;
    felix_storage::run_state::rotate_storage_id(root, fresh)
        .with_context(|| format!("write a new storage id under {}", root.display()))
}

fn fresh_storage_id() -> [u8; 16] {
    felix_common::random::uuid_v4().into_bytes()
}

/// How stream and cache logs treat a retention hold they saved.
///
/// A broker with neither membership nor a peer transport never replicates:
/// nothing would ever advance a log's commit offset, and it has no follower
/// to protect, so a hold saved while it was clustered is lifted. Read from
/// configuration, so a clustered broker whose replication has not started
/// yet keeps its holds.
fn retention_hold(config: &BrokerConfig) -> felix_storage::log::RetentionHold {
    if config.membership.is_none() && config.peer_transport.is_none() {
        felix_storage::log::RetentionHold::Lifted
    } else {
        felix_storage::log::RetentionHold::AsSaved
    }
}

#[cfg(test)]
mod tests;
