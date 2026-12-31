//! `felix-broker restore-point`: cut a stopped broker's shard logs back to a
//! backup point.
//!
//! The point comes from `felixctl backup-point`, which read
//! each shard's committed offsets from its leader. A copy of the leader's
//! shard directories taken while it ran holds at least those records and
//! usually more; this cuts each log back to one past the furthest entry its
//! leader acknowledged (`restore_copy`), which then counts as committed, and
//! the group is re-formed from it at the point. Run with the broker
//! stopped, over the data directory its normal configuration names.
//!
//! Only a Raft copy can be restored. A root that holds data 0.7 wrote is
//! refused before anything in it changes, since no broker would start on it.
//!
//! The runbook is `docs-site/src/content/docs/deployment/backup-and-restore.md`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use felix_broker::LogKind;
use felix_storage::disk_log::engine_marker;
use felix_storage::disk_log::layout::incarnation_dir;
use felix_storage::encryption::{Keyring, KeyringSource, Keyrings, SegmentKeys};
use felix_storage::log::LogConfig;
use felix_storage::raft_copy::{check_copy, has_sealed_files, restore_copy};
use felix_storage::raft_log::SnapshotEnd;
use serde::Deserialize;

use crate::config::{BrokerConfig, DurableStorageConfig};

/// The only manifest layout this broker reads.
const FORMAT_VERSION: u32 = 1;

const USAGE: &str = "\
usage: felix-broker restore-point --point FILE [--node NODE]
       felix-broker restore-point --check DIR --point FILE [--node NODE]

Cuts every shard log in the broker's durable storage back to the backup
point in FILE. Run it with the broker stopped. With --node, only the shards
the point names NODE as leader of; without it, every shard in the point
whose data is present here. A backup of 0.7 is refused and left as it was.
For encrypted shards, set FELIX_ENCRYPTION_ROOT_KEY_FILE (or
FELIX_ENCRYPTION_TRANSIT_ADDR) and keep tenant_keys and controlplane_group
in the data directory.

--check changes nothing. It reads the copy of a broker's data directory in DIR
and says which shards could not be cut back to the point, so a copy made too
late or damaged is found when it is made. Exits 1 when any could not, or when
DIR holds none of the point's shards.";

/// Encryption keys opened offline from a broker's data directory.
#[derive(Default)]
pub(crate) struct RestoreKeys {
    has_root_key: bool,
    keyrings: Option<Keyrings>,
    unopened: Vec<String>,
}

impl RestoreKeys {
    /// Load offline tenant keys from `root` when `config` configures an
    /// encryption root key. Missing `tenant_keys` is tolerated here so
    /// plaintext-only backups still succeed without it; an encrypted shard
    /// without `tenant_keys` is refused during planning or checking.
    pub(crate) fn load(config: &BrokerConfig, root: &Path) -> Result<Self> {
        if !config.encrypts() {
            return Ok(Self::default());
        }
        if !root.join(crate::cluster::tenant_keys::FILE_NAME).exists() {
            return Ok(Self {
                has_root_key: true,
                keyrings: None,
                unopened: Vec::new(),
            });
        }
        let Some(offline) = crate::node::encryption::offline_keys(config, root).context(
            "open tenant encryption keys from the data directory (ensure controlplane_group and \
             tenant_keys were copied from the broker's data directory)",
        )?
        else {
            return Ok(Self {
                has_root_key: true,
                keyrings: None,
                unopened: Vec::new(),
            });
        };
        let keyrings = Keyrings::new(KeyringSource::new(
            offline.store.cluster(),
            Arc::clone(&offline.store) as _,
        ));
        Ok(Self {
            has_root_key: true,
            keyrings: Some(keyrings),
            unopened: offline.unopened,
        })
    }
}

/// Run `restore-point`; `args` starts after the subcommand.
pub async fn run(args: Vec<String>) -> Result<()> {
    let mut point = None;
    let mut node = None;
    let mut check = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--point" => point = Some(PathBuf::from(args.next().context("--point needs a file")?)),
            "--check" => {
                check = Some(PathBuf::from(
                    args.next().context("--check needs a directory")?,
                ));
            }
            "--node" => node = Some(args.next().context("--node needs a node id")?),
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown argument {other}\n\n{USAGE}"),
        }
    }
    let Some(point) = point else {
        bail!("{USAGE}");
    };
    let manifest = Manifest::read(&point)?;
    let broker_config =
        BrokerConfig::from_env_or_yaml_offline().context("load broker configuration")?;
    if let Some(copy) = check {
        // The settings a restore on this broker would open the copy with.
        let config = DurableStorageConfig::from_env()?.map_or_else(LogConfig::default, |d| d.log);
        let keys = RestoreKeys::load(&broker_config, &copy)?;
        let checked = check_copies_with_keys(&manifest, node.as_deref(), &copy, &config, &keys)?;
        println!(
            "all {checked} logs in {} can be restored to point {:?}",
            copy.display(),
            manifest.name
        );
        return Ok(());
    }
    let durable = DurableStorageConfig::from_env()?
        .context("FELIX_DURABLE_STORAGE_DIR is not set, so this broker keeps no logs to restore")?;
    let restored = restore_root(&manifest, node.as_deref(), &broker_config, durable).await?;
    println!(
        "restored {restored} logs to point {:?}; start this broker, and start its followers \
         without these shards' directories once restore-point has run on them too",
        manifest.name
    );
    Ok(())
}

/// [`restore`] over the data directory `durable` names, opening it first.
async fn restore_root(
    manifest: &Manifest,
    node: Option<&str>,
    config: &BrokerConfig,
    mut durable: DurableStorageConfig,
) -> Result<usize> {
    let root = durable.root.clone();
    // Held to the end, so a broker started meanwhile is refused.
    let lock = crate::node::storage::lock_root(&root)?;
    let keys = RestoreKeys::load(config, &root)?;
    // Opening storage records a run and can rotate the storage id, so a root
    // that will be refused (including any encrypted shard without its key) is
    // refused before that.
    raft_plan_with_keys(manifest, node, &root, &keys)?;
    durable.log.keyrings = keys.keyrings.clone();
    let (broker, storage, _, _, _, _) =
        crate::node::storage::open_with(config, Some((durable, &lock)), None)?;
    restore_with_keys(manifest, node, &root, &broker, storage, &keys).await
}

/// What [`restore_with_keys`] cuts under `root`, refusing a root this broker
/// could not start on afterwards: one where any of those logs, or any other, is
/// not a Raft copy, or where any encrypted shard in the plan cannot be opened
/// read-only under `keys`. Reads only and modifies nothing under `root`.
fn raft_plan_with_keys(
    manifest: &Manifest,
    node: Option<&str>,
    root: &Path,
    keys: &RestoreKeys,
) -> Result<Vec<Cut>> {
    let plan = manifest.plan(node, root)?;
    let mut refused = unservable_logs(root)?;
    for cut in &plan {
        let dir = log_dir(root, cut.kind, &cut.shard);
        if let Err(err) = ensure_raft_copy(&dir, &cut.shard.label()) {
            refused.insert(dir, format!("{err:#}"));
        } else if let Err(err) = key_for_copy(&dir, &cut.shard, root, keys) {
            refused.insert(dir, format!("{err:#}"));
        }
    }
    ensure_servable(root, &refused)?;
    Ok(plan)
}

/// Open `dir`'s existing `keyring` read-only if `dir` holds encrypted data.
/// Returns `Ok(None)` for a plaintext shard.
fn key_for_copy(
    dir: &Path,
    shard: &PointShard,
    root: &Path,
    keys: &RestoreKeys,
) -> Result<Option<SegmentKeys>> {
    let keyring_on_disk =
        Keyring::load(dir).with_context(|| format!("read keyring in {}", dir.display()))?;
    let is_encrypted = keyring_on_disk.is_some()
        || has_sealed_files(dir).with_context(|| format!("inspect {}", dir.display()))?;
    if !is_encrypted {
        return Ok(None);
    }
    if !keys.has_root_key {
        return Err(anyhow::Error::new(
            felix_storage::StorageError::Unsupported(
                "it is encrypted, and no encryption root key is configured (set \
             FELIX_ENCRYPTION_ROOT_KEY_FILE or FELIX_ENCRYPTION_TRANSIT_ADDR)",
            ),
        ));
    }
    if keys.unopened.iter().any(|t| t == &shard.tenant_id) {
        bail!(
            "{} is encrypted, and tenant {}'s key in {} could not be opened under the configured \
             root key",
            shard.label(),
            shard.tenant_id,
            root.join(crate::cluster::tenant_keys::FILE_NAME).display()
        );
    }
    let Some(keyrings) = &keys.keyrings else {
        bail!(
            "{} is encrypted, and {} has no {} file; copy it and controlplane_group from the \
             broker's data directory",
            shard.label(),
            root.display(),
            crate::cluster::tenant_keys::FILE_NAME
        );
    };
    if keyring_on_disk.is_none() {
        bail!(
            "{} holds sealed files in {} without a keyring file; copy the shard directory again",
            shard.label(),
            dir.display()
        );
    }
    keyrings
        .open_existing_read_only(dir, &shard.tenant_id)
        .with_context(|| format!("open the keyring of {} in {}", shard.label(), dir.display()))
}

/// The logs under `root` that a start refuses the whole root for, named by
/// the point or not, and why.
pub(crate) fn unservable_logs(root: &Path) -> Result<BTreeMap<PathBuf, String>> {
    let found = felix_storage::raft_copy::all_hybrid_data_under(root)?;
    let why = |dir: PathBuf| {
        let reason = match ensure_raft_copy(&dir, "a shard") {
            Err(err) => format!("{err:#}"),
            Ok(()) => format!(
                "{} has no `raft-copy` file, so no broker opens it; copy it again",
                dir.display()
            ),
        };
        (dir, reason)
    };
    Ok(found.into_iter().map(why).collect())
}

/// Refuse `root` if anything in it was `refused`, naming each directory.
pub(crate) fn ensure_servable(root: &Path, refused: &BTreeMap<PathBuf, String>) -> Result<()> {
    if refused.is_empty() {
        return Ok(());
    }
    let reasons: Vec<&str> = refused.values().map(String::as_str).collect();
    bail!(
        "cannot restore {}, and nothing in it was changed:\n  {}",
        root.display(),
        reasons.join("\n  ")
    )
}

/// Refuse `dir` unless a Raft member wrote it.
fn ensure_raft_copy(dir: &Path, label: &str) -> Result<()> {
    if engine_marker::copied_from_raft(dir, label)
        .with_context(|| format!("read {}", dir.display()))?
    {
        return Ok(());
    }
    if std::fs::read_dir(dir)?.next().is_none() {
        bail!("{} is empty; copy {label} again", dir.display());
    }
    bail!(
        "{} is not a Raft copy. Felix 0.8 and later cannot serve data written by 0.7, or a plain log",
        dir.display()
    )
}

/// Check that every log [`restore`] would cut under `root` can be cut, writing
/// nothing. Returns how many there are; the error names each that cannot.
#[cfg(test)]
pub(crate) fn check_copies(
    manifest: &Manifest,
    node: Option<&str>,
    root: &Path,
    config: &LogConfig,
) -> Result<usize> {
    check_copies_with_keys(manifest, node, root, config, &RestoreKeys::default())
}

/// [`check_copies`] opening encrypted shards read-only under `keys`.
pub(crate) fn check_copies_with_keys(
    manifest: &Manifest,
    node: Option<&str>,
    root: &Path,
    config: &LogConfig,
    keys: &RestoreKeys,
) -> Result<usize> {
    let plan = manifest.plan(node, root)?;
    if plan.is_empty() {
        bail!(
            "{} holds none of the point's shards, so there was nothing to check",
            root.display()
        );
    }
    let mut failed = 0;
    let mut encrypted = 0;
    for cut in &plan {
        let shard = &cut.shard;
        if let Err(err) = check_one_with_keys(cut, root, config, keys) {
            failed += 1;
            encrypted += usize::from(is_encrypted(&err));
            println!("{} {:?}: {err:#}", shard.label(), cut.kind);
        }
    }
    if failed > 0 {
        bail!(
            "{failed} of {} logs in {} cannot be restored to point {:?}; {}",
            plan.len(),
            root.display(),
            manifest.name,
            advice(failed, encrypted)
        );
    }
    Ok(plan.len())
}

/// What to do about `failed` logs, `encrypted` of them refused for that.
fn advice(failed: usize, encrypted: usize) -> String {
    match encrypted {
        0 => "copy them again, or take a new point".to_string(),
        _ if encrypted == failed => {
            "configure the broker's encryption root key (FELIX_ENCRYPTION_ROOT_KEY_FILE or \
             FELIX_ENCRYPTION_TRANSIT_ADDR) and include tenant_keys and controlplane_group in the \
             directory"
                .to_string()
        }
        _ => format!(
            "{encrypted} are encrypted and need the broker's encryption root key plus tenant_keys \
             and controlplane_group; copy the others again, or take a new point"
        ),
    }
}

/// Whether a log was refused for being encrypted, which no other copy mends.
fn is_encrypted(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<felix_storage::StorageError>(),
        Some(felix_storage::StorageError::Unsupported(_))
    )
}

fn check_one_with_keys(
    cut: &Cut,
    root: &Path,
    config: &LogConfig,
    keys: &RestoreKeys,
) -> Result<()> {
    let shard = &cut.shard;
    let dir = log_dir(root, cut.kind, shard);
    ensure_raft_copy(&dir, &shard.label())?;
    let segment_keys = key_for_copy(&dir, shard, root, keys)?;
    let config = LogConfig {
        keys: segment_keys,
        keyrings: keys.keyrings.clone(),
        tenant: Some(Arc::from(shard.tenant_id.as_str())),
        ..config.clone()
    };
    check_copy(
        &dir,
        &shard.label(),
        cut.offset,
        records_term(cut),
        &config,
        Some(snapshot_end_reader(shard.kind)),
    )?;
    Ok(())
}

/// The term a restore checks the entry below the cut against. Only the
/// records log has a Raft point; a point taken before terms were recorded
/// checks none.
fn records_term(cut: &Cut) -> Option<u64> {
    matches!(cut.kind, LogKind::Stream | LogKind::Cache)
        .then_some(cut.shard.end_term)
        .flatten()
}

/// Cut the logs under `root` back to `manifest` and give the directory a new
/// storage id. Returns how many logs were cut. A root [`raft_plan_with_keys`] refuses is
/// left as it was.
#[cfg(test)]
pub(crate) async fn restore(
    manifest: &Manifest,
    node: Option<&str>,
    root: &Path,
    broker: &felix_broker::Broker,
    storage: Option<felix_broker::DurableStorage>,
) -> Result<usize> {
    restore_with_keys(
        manifest,
        node,
        root,
        broker,
        storage,
        &RestoreKeys::default(),
    )
    .await
}

async fn restore_with_keys(
    manifest: &Manifest,
    node: Option<&str>,
    root: &Path,
    broker: &felix_broker::Broker,
    storage: Option<felix_broker::DurableStorage>,
    keys: &RestoreKeys,
) -> Result<usize> {
    let plan = raft_plan_with_keys(manifest, node, root, keys)?;
    // Before the first cut: a restore that fails or crashes part way must not
    // leave older data under the id peers know. A rotation with nothing cut
    // only makes peers resync.
    let id = crate::node::storage::rotate_storage_id(root)?;
    println!("new storage id {id}");
    if plan.is_empty() {
        println!("nothing in the point to restore here");
    }
    for cut in &plan {
        let shard = &cut.shard;
        // Cut where it lies and never opened as a plain log, so a re-form at
        // the point reads it as the base.
        let dir = log_dir(root, cut.kind, shard);
        let mut config = storage
            .as_ref()
            .context("a Raft copy needs durable storage")?
            .config()
            .clone();
        config.keyrings = keys.keyrings.clone().or(config.keyrings);
        config.tenant = Some(Arc::from(shard.tenant_id.as_str()));
        restore_copy(
            root,
            &dir,
            &shard.label(),
            cut.offset,
            records_term(cut),
            config,
            Some(snapshot_end_reader(shard.kind)),
        )
        .await
        .with_context(|| format!("restore the Raft copy of {}", shard.label()))?;
        println!("{} {:?} (raft): -> {}", shard.label(), cut.kind, cut.offset);
    }
    // The control plane is back at the point, so each stream's and cache's
    // incarnation is the point's again, even below one this broker registered
    // or saw deleted since; without this it would refuse the point's.
    for (kind, tenant_id, namespace, name, incarnation) in manifest.names() {
        let restored = match kind {
            PointKind::Stream => {
                broker
                    .restore_stream_marker(tenant_id, namespace, name, incarnation)
                    .await
            }
            PointKind::Cache => {
                broker
                    .restore_cache_marker(tenant_id, namespace, name, incarnation)
                    .await
            }
        };
        restored
            .with_context(|| format!("record the incarnation of {tenant_id}/{namespace}/{name}"))?;
    }
    // A restore that finished is a clean stop under the new id; one that
    // failed leaves the record of a run under way, read as a crash.
    if storage.is_some() {
        broker.shutdown_storage().await?;
        crate::node::storage::mark_clean_stop(root, id)?;
    }
    Ok(plan.len())
}

/// A backup point as `felixctl backup-point` writes it. Only
/// the fields a restore needs.
#[derive(Debug, Deserialize)]
pub(crate) struct Manifest {
    format_version: u32,
    name: String,
    shards: Vec<PointShard>,
}

impl Manifest {
    /// Each stream and cache the point names, with its incarnation, once.
    fn names(&self) -> std::collections::BTreeSet<(PointKind, &str, &str, &str, u64)> {
        self.shards
            .iter()
            .map(|shard| {
                (
                    shard.kind,
                    shard.tenant_id.as_str(),
                    shard.namespace.as_str(),
                    shard.name.as_str(),
                    shard.incarnation,
                )
            })
            .collect()
    }

    fn read(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("read the backup point {}", path.display()))?;
        let manifest: Self = serde_json::from_str(&text)
            .with_context(|| format!("parse the backup point {}", path.display()))?;
        if manifest.format_version != FORMAT_VERSION {
            bail!(
                "{} is format version {}; this broker reads version {FORMAT_VERSION}",
                path.display(),
                manifest.format_version
            );
        }
        Ok(manifest)
    }

    /// Which logs to cut, and where to.
    ///
    /// With a node, every shard it led at the point, and a missing log whose
    /// point is past zero is an error: the copy is incomplete, and starting
    /// the shard empty would drop records the point says were committed.
    /// Without one, only the shards whose records are here at all.
    pub(crate) fn plan(&self, node: Option<&str>, root: &Path) -> Result<Vec<Cut>> {
        let mut plan = Vec::new();
        for shard in &self.shards {
            if node.is_some_and(|node| node != shard.leader) {
                continue;
            }
            let logs = shard.logs();
            let present = |kind: LogKind| log_dir(root, kind, shard).exists();
            if node.is_none() && !present(logs[0].0) {
                continue;
            }
            for (kind, offset) in logs {
                if present(kind) {
                    plan.push(Cut {
                        shard: shard.clone(),
                        kind,
                        offset,
                    });
                } else if offset > 0 {
                    bail!(
                        "the point puts the {kind:?} log of {} at {offset}, and there is no \
                         copy of it under {}",
                        shard.label(),
                        root.display()
                    );
                }
            }
        }
        Ok(plan)
    }
}

/// One shard in a backup point.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct PointShard {
    tenant_id: String,
    namespace: String,
    name: String,
    shard: u32,
    kind: PointKind,
    leader: String,
    /// Absent from a point taken before incarnations, which is 0.
    #[serde(default)]
    incarnation: u64,
    /// For a Raft shard, the term of the entry below the records offset.
    #[serde(default)]
    end_term: Option<u64>,
    logs: PointLogs,
}

impl PointShard {
    /// Each log the point names, the records first.
    fn logs(&self) -> Vec<(LogKind, u64)> {
        let records = match self.kind {
            PointKind::Stream => LogKind::Stream,
            PointKind::Cache => LogKind::Cache,
        };
        let mut logs = vec![(records, self.logs.records)];
        logs.extend(self.logs.counters.map(|offset| (LogKind::Counters, offset)));
        logs
    }

    fn label(&self) -> String {
        format!(
            "{}/{}/{}/{}",
            self.tenant_id, self.namespace, self.name, self.shard
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
enum PointKind {
    Stream,
    Cache,
}

/// A point taken from a hybrid broker also names `group_cursors` and
/// `group_dead_letters`. They are ignored: nothing opens those logs.
#[derive(Debug, Clone, Deserialize)]
struct PointLogs {
    records: u64,
    #[serde(default)]
    counters: Option<u64>,
}

/// One log to cut back.
#[derive(Debug)]
pub(crate) struct Cut {
    shard: PointShard,
    kind: LogKind,
    offset: u64,
}

/// Where a shard's log of `kind` lives under the durable root; the same
/// layout `node::storage::open_with` gives each store.
/// Each kind's snapshot carries the offset after it in its own layout.
fn snapshot_end_reader(kind: PointKind) -> SnapshotEnd {
    match kind {
        PointKind::Stream => felix_replication::raft::stream_snapshot_end,
        PointKind::Cache => felix_replication::raft::cache_snapshot_end,
    }
}

fn log_dir(root: &Path, kind: LogKind, shard: &PointShard) -> PathBuf {
    let store = match kind {
        LogKind::Stream => root.to_path_buf(),
        LogKind::Cache => root.join("caches"),
        LogKind::Counters => root.join("counters"),
    };
    incarnation_dir(
        &store,
        &felix_storage::log::ShardKey {
            tenant: shard.tenant_id.clone(),
            namespace: shard.namespace.clone(),
            stream: shard.name.clone(),
            shard: shard.shard,
        },
        shard.incarnation,
    )
}

#[cfg(test)]
pub(crate) mod tests;
