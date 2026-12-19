//! `felix-broker reencrypt`: move a stopped broker's sealed shards off their
//! older data keys.
//!
//! For a data key believed exposed. Each shard's keyring gets a fresh data
//! key, every file sealed under an older one is sealed again under it, and
//! the older keys are dropped once nothing names them
//! (`felix_storage::encryption::reencrypt_shard`). It opens the tenant keys
//! from the copy the broker keeps under its data directory, with the root
//! key the broker's own settings name, and talks to nothing.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use felix_storage::encryption::{Keyring, KeyringSource, Reencrypted, TenantKeys, reencrypt_shard};

const USAGE: &str = "\
usage: felix-broker reencrypt [--dir DIR] [--tenant TENANT]...

Gives every sealed shard under the data directory a fresh data key and
seals its files again under it, then drops the older keys. Run it with the
broker stopped, configured as the broker is (FELIX_ENCRYPTION_ROOT_KEY_FILE
or FELIX_ENCRYPTION_TRANSIT_ADDR). --tenant limits it to those tenants'
shards. DIR defaults to FELIX_DURABLE_STORAGE_DIR. Copies kept under .kept/
are left as they are, and keep the keys they name.

A shard that fails is reported and the run goes on; it exits non-zero if any
failed. A segment whose tail a crash tore reports as damaged: start the
broker once, which repairs the tail, stop it, and run this again.";

/// Run `reencrypt`; `args` starts after the subcommand.
pub fn run(args: Vec<String>) -> Result<()> {
    let mut dir = None;
    let mut tenants = Vec::new();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" => dir = Some(PathBuf::from(args.next().context("--dir needs a path")?)),
            "--tenant" => tenants.push(args.next().context("--tenant needs a name")?),
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown argument {other}\n\n{USAGE}"),
        }
    }
    let config =
        crate::config::BrokerConfig::from_env_or_yaml().context("load the configuration")?;
    let root = match dir {
        Some(dir) => dir,
        None => {
            crate::config::DurableStorageConfig::from_env()?
                .context("FELIX_DURABLE_STORAGE_DIR is not set; pass --dir")?
                .root
        }
    };
    let ran = reencrypt(&config, &root, &tenants)?;
    if ran.failed > 0 {
        bail!(
            "{} shard(s) were not re-encrypted; see above. A shard reported damaged \
             after a crash may only have a torn tail: start the broker once to repair it, \
             stop it, and run this again",
            ran.failed
        );
    }
    Ok(())
}

/// How a run went, shard by shard.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Ran {
    /// Shards re-encrypted.
    pub(crate) done: usize,
    /// Shards that failed, each reported on stderr.
    pub(crate) failed: usize,
    /// Shards whose tenant could not be told, passed over because only
    /// named tenants were asked for.
    pub(crate) skipped: usize,
}

/// Re-encrypt the sealed shards under `root`, or only `tenants`' when any
/// are named. A shard that fails is reported and the run goes on.
pub(crate) fn reencrypt(
    config: &crate::config::BrokerConfig,
    root: &Path,
    tenants: &[String],
) -> Result<Ran> {
    anyhow::ensure!(
        root.is_dir(),
        "{} is not a directory; is it a broker's data directory?",
        root.display()
    );
    let _lock = crate::node::storage::lock_root(root)?;
    let crate::node::encryption::OfflineKeys {
        store,
        opened: known,
        unopened,
    } = crate::node::encryption::offline_keys(config, root)?.context(
        "no root key is configured, or the data directory keeps no tenant keys: nothing is sealed",
    )?;
    for tenant in tenants {
        anyhow::ensure!(
            !unopened.contains(tenant),
            "tenant {tenant}'s key does not open under the root keys configured"
        );
        anyhow::ensure!(
            known.contains(tenant),
            "tenant {tenant} has no encryption key in this data directory"
        );
    }
    let source = KeyringSource::new(store.cluster(), std::sync::Arc::clone(&store) as _);
    let mut ran = Ran::default();
    // Deepest first, so a shard nested in another names only its new key by
    // the time the outer one's older keys are pruned.
    let (dirs, unlisted) = shard_dirs(root);
    for err in &unlisted {
        eprintln!("{err:#}; shards under it were not re-encrypted");
    }
    ran.failed += unlisted.len();
    for dir in dirs.into_iter().rev() {
        let tenant = match tenant_of(&dir, store.as_ref(), &known) {
            Ok(Some(tenant)) => tenant,
            // With tenants named, a shard whose keyring is wrapped to a key
            // this directory does not hold is someone else's.
            Ok(None) if !tenants.is_empty() => {
                eprintln!(
                    "{}: its tenant key is not held, so it is no tenant named; skipped",
                    dir.display()
                );
                ran.skipped += 1;
                continue;
            }
            Ok(None) => {
                eprintln!(
                    "{}: its tenant key is not held; not re-encrypted",
                    dir.display()
                );
                ran.failed += 1;
                continue;
            }
            // An unreadable keyring may be a named tenant's own: a failure.
            Err(err) => {
                eprintln!("{}: {err:#}; not re-encrypted", dir.display());
                ran.failed += 1;
                continue;
            }
        };
        if !tenants.is_empty() && !tenants.contains(&tenant) {
            continue;
        }
        let keys = match source.open(&dir, &tenant) {
            Ok(Some(keys)) => keys,
            Ok(None) => continue,
            Err(err) => {
                eprintln!("{}: {err}", dir.display());
                ran.failed += 1;
                continue;
            }
        };
        match reencrypt_shard(&dir, &keys) {
            Ok(done) => {
                ran.done += 1;
                println!("{}: {}", dir.display(), report(&done));
            }
            Err(err) => {
                eprintln!("{}: {err}", dir.display());
                ran.failed += 1;
            }
        }
    }
    Ok(ran)
}

/// One line on what a shard's re-encryption did.
fn report(done: &Reencrypted) -> String {
    let mut line = format!(
        "data key {}, {} file(s) sealed again, {} key(s) dropped",
        done.key, done.rewritten, done.dropped
    );
    if done.plaintext > 0 {
        line += &format!(", {} segment(s) still in the clear", done.plaintext);
    }
    if done.removed > 0 {
        line += &format!(", {} leftover temporary file(s) removed", done.removed);
    }
    if !done.kept.is_empty() {
        line += &format!(", keys {:?} kept for copies under .kept/", done.kept);
    }
    if !done.remaining.is_empty() {
        line += &format!(
            ", keys {:?} still held: a file under a nested keyring names the same id, \
             or a file could not be read",
            done.remaining
        );
    }
    for nested in &done.nested {
        line += &format!(
            ", {} has its own keyring and is a shard of its own",
            nested.display()
        );
    }
    line
}

/// Every directory under `root` with a keyring, nested ones included, but
/// the copies `.kept/` holds, and the directories that could not be listed.
fn shard_dirs(root: &Path) -> (Vec<PathBuf>, Vec<anyhow::Error>) {
    let mut found = Vec::new();
    let mut unlisted = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        if dir.join(felix_storage::encryption::KEYRING_FILE).is_file() {
            found.push(dir.clone());
        }
        let listed = (|| -> std::io::Result<Vec<PathBuf>> {
            let mut subdirs = Vec::new();
            for entry in std::fs::read_dir(&dir)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() && entry.file_name() != ".kept" {
                    subdirs.push(entry.path());
                }
            }
            Ok(subdirs)
        })();
        match listed {
            Ok(subdirs) => pending.extend(subdirs),
            Err(err) => {
                unlisted.push(anyhow::Error::new(err).context(format!("list {}", dir.display())))
            }
        }
    }
    found.sort();
    (found, unlisted)
}

/// The tenant whose key the keyring in `dir` is wrapped to.
fn tenant_of(dir: &Path, keys: &dyn TenantKeys, tenants: &[String]) -> Result<Option<String>> {
    let keyring = Keyring::load(dir)
        .with_context(|| format!("read the keyring in {}", dir.display()))?
        .context("the keyring went")?;
    let wrapped = keyring.tenant_key();
    Ok(tenants
        .iter()
        .find(|tenant| keys.by_id(tenant, wrapped).is_some())
        .cloned())
}

#[cfg(test)]
mod tests;
