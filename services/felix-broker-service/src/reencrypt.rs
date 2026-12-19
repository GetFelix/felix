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
use felix_storage::encryption::{Keyring, KeyringSource, TenantKeys, reencrypt_shard};

const USAGE: &str = "\
usage: felix-broker reencrypt [--dir DIR] [--tenant TENANT]...

Gives every sealed shard under the data directory a fresh data key and
seals its files again under it, then drops the older keys. Run it with the
broker stopped, configured as the broker is (FELIX_ENCRYPTION_ROOT_KEY_FILE
or FELIX_ENCRYPTION_TRANSIT_ADDR). --tenant limits it to those tenants'
shards. DIR defaults to FELIX_DURABLE_STORAGE_DIR. Copies kept under .kept/
are left as they are, and keep the keys they name.";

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
    let failed = reencrypt(&config, &root, &tenants)?;
    if failed > 0 {
        bail!("{failed} shard(s) were not re-encrypted; see above");
    }
    Ok(())
}

/// Re-encrypt the sealed shards under `root`, or only `tenants`' when any
/// are named. Answers how many shards failed, each reported on stderr.
pub(crate) fn reencrypt(
    config: &crate::config::BrokerConfig,
    root: &Path,
    tenants: &[String],
) -> Result<usize> {
    anyhow::ensure!(
        root.is_dir(),
        "{} is not a directory; is it a broker's data directory?",
        root.display()
    );
    let _lock = crate::node::storage::lock_root(root)?;
    let (store, known) = crate::node::encryption::offline_keys(config, root)?.context(
        "no root key is configured, or the data directory keeps no tenant keys: nothing is sealed",
    )?;
    for tenant in tenants {
        anyhow::ensure!(
            known.contains(tenant),
            "tenant {tenant} has no encryption key in this data directory"
        );
    }
    let source = KeyringSource::new(store.cluster(), std::sync::Arc::clone(&store) as _);
    let mut failed = 0;
    for dir in shard_dirs(root)? {
        let Some(tenant) = tenant_of(&dir, store.as_ref(), &known)? else {
            eprintln!("{}: its tenant key is not held; skipped", dir.display());
            failed += 1;
            continue;
        };
        if !tenants.is_empty() && !tenants.contains(&tenant) {
            continue;
        }
        let keys = match source.open(&dir, &tenant) {
            Ok(Some(keys)) => keys,
            Ok(None) => continue,
            Err(err) => {
                eprintln!("{}: {err}", dir.display());
                failed += 1;
                continue;
            }
        };
        match reencrypt_shard(&dir, &keys) {
            Ok(done) => println!(
                "{}: data key {}, {} file(s) sealed again, {} key(s) dropped{}{}",
                dir.display(),
                done.key,
                done.rewritten,
                done.dropped,
                if done.plaintext > 0 {
                    format!(", {} segment(s) still in the clear", done.plaintext)
                } else {
                    String::new()
                },
                if done.kept.is_empty() {
                    String::new()
                } else {
                    format!(", keys {:?} kept for copies under .kept/", done.kept)
                },
            ),
            Err(err) => {
                eprintln!("{}: {err}", dir.display());
                failed += 1;
            }
        }
    }
    Ok(failed)
}

/// Every directory under `root` with a keyring, but the copies `.kept/`
/// holds.
fn shard_dirs(root: &Path) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        if dir.join(felix_storage::encryption::KEYRING_FILE).is_file() {
            found.push(dir);
            continue;
        }
        for entry in std::fs::read_dir(&dir).with_context(|| format!("list {}", dir.display()))? {
            let entry = entry?;
            if entry.file_type()?.is_dir() && entry.file_name() != ".kept" {
                pending.push(entry.path());
            }
        }
    }
    found.sort();
    Ok(found)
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
