//! The tenant encryption keys shards open under, filled before storage opens.
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use felix_keys::{KeyCustody, LocalCustody, RootSet, TransitCustody};
use felix_storage::encryption::{KeyringSource, Keyrings};
use tokio_util::sync::CancellationToken;

use crate::cluster::controlplane_group;
use crate::cluster::credential::NodeCredential;
use crate::cluster::tenant_keys::rootless::{self, RootlessTenants};
use crate::cluster::tenant_keys::{self, Source, TenantKeyStore};
use crate::config::BrokerConfig;

/// What a durable broker opens its shards under.
pub(super) struct Encryption {
    /// The keyring source for every log this broker opens.
    pub(super) keyrings: Keyrings,
    /// The tenant keys behind it, whose sealing gate is set once the fleet
    /// is known ([`TenantKeyStore::seal_when`]). `None` without a root key:
    /// the source then only refuses the tenants that encrypt.
    pub(super) keys: Option<Arc<TenantKeyStore>>,
}

impl std::fmt::Debug for Encryption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Encryption")
            .field("keyrings", &self.keyrings)
            .finish_non_exhaustive()
    }
}

/// What every log this broker opens is encrypted under, or `None` when it
/// has nothing durable to encrypt or no control plane to hear of keys from.
///
/// Without a root key nothing is asked before this returns, and nothing it
/// asks later can stop the broker: see [`rootless`].
///
/// Called once the data directory is admitted under the control plane's
/// group, so the group's id is recorded: it is the cluster each tenant key
/// is sealed for. The keys are read before this returns, and refreshed on
/// the catalog's interval until `shutdown`.
pub(super) async fn keyrings(
    config: &BrokerConfig,
    durable_root: Option<&Path>,
    credential: &Option<NodeCredential>,
    shutdown: &CancellationToken,
    status: &Arc<tenant_keys::Status>,
) -> Result<Option<Encryption>> {
    if !config.encrypts() {
        return without_root_key(config, durable_root, credential, shutdown, status);
    }
    let Some(root) = durable_root else {
        tracing::warn!(
            "an encryption root key is set but durable storage is off: nothing is \
             written to disk to encrypt"
        );
        return Ok(None);
    };
    let Some(custody) = custody(config)? else {
        return Ok(None);
    };
    // `validate` refuses a root key without a control plane.
    let base_url = config
        .controlplane_url
        .clone()
        .context("a root key needs a control plane")?;
    let cluster = cluster(root)?;
    let store = Arc::new(TenantKeyStore::with_status(
        custody.custody,
        cluster.clone(),
        Arc::clone(status),
    ));
    let source = || -> Result<Source> {
        Ok(Source {
            client: crate::cluster::controlplane_client::build()?,
            base_url: base_url.clone(),
            credential: credential.clone(),
            root: root.to_owned(),
        })
    };
    status.attach(&store);
    let answers = tenant_keys::load(&store, &source()?).await?;
    tracing::info!(
        root_key = %custody.describe,
        "tenant encryption keys loaded; shards of a tenant with a key open encrypted"
    );
    let keyrings = Keyrings::new(KeyringSource::new(cluster, Arc::clone(&store) as _));
    // A tenant key rotation reaches every open shard after the next refresh,
    // on a blocking thread; a failure is tried again after every later one.
    // Set before the follower starts: its first census counts through it.
    store.rewrap(Arc::clone(&keyrings.0));
    tokio::spawn(tenant_keys::follow(
        Arc::clone(&store),
        answers,
        source()?,
        Duration::from_millis(config.controlplane_sync_interval_ms),
        shutdown.clone(),
    ));
    Ok(Some(Encryption {
        keyrings,
        keys: Some(store),
    }))
}

/// [`keyrings`] on a broker without a root key: every shard opens in the
/// clear except those of a tenant that encrypts, which are refused.
fn without_root_key(
    config: &BrokerConfig,
    durable_root: Option<&Path>,
    credential: &Option<NodeCredential>,
    shutdown: &CancellationToken,
    status: &Arc<tenant_keys::Status>,
) -> Result<Option<Encryption>> {
    let (Some(root), Some(base_url)) = (durable_root, &config.controlplane_url) else {
        return Ok(None);
    };
    let tenants = Arc::new(RootlessTenants::open(root, Arc::clone(status))?);
    status.attach(&tenants);
    tokio::spawn(rootless::follow(
        Arc::clone(&tenants),
        Source {
            client: crate::cluster::controlplane_client::build()?,
            base_url: base_url.clone(),
            credential: credential.clone(),
            root: root.to_owned(),
        },
        Duration::from_millis(config.controlplane_sync_interval_ms),
        shutdown.clone(),
    ));
    // No keyring is made or opened, so the cluster they are bound to is not
    // needed.
    Ok(Some(Encryption {
        keyrings: Keyrings::new(KeyringSource::new("", tenants as _)),
        keys: None,
    }))
}

/// Keep what `status`'s store knows of each tenant in step with what the
/// control plane tells `broker`. Call it before the catalog sync and the
/// shard watch start.
pub(super) fn follow_tenants(broker: &felix_broker::Broker, status: &Arc<tenant_keys::Status>) {
    // A tenant the control plane deletes starts unknown if it is made again.
    broker.on_tenant_removed({
        let status = Arc::clone(status);
        move |tenant| status.tenant_deleted(tenant)
    });
    // One that appears drops any "no key" answer taken before it did ...
    broker.on_tenant_added({
        let status = Arc::clone(status);
        move |tenant| status.tenant_added(tenant)
    });
    // ... as does one a feed names as encrypting.
    broker.on_tenant_encrypts({
        let status = Arc::clone(status);
        move |tenant, seq| status.tenant_encrypts(tenant, seq)
    });
}

/// The tenant keys the copy under `root` holds, opened with the configured
/// root keys, for a tool that works on a stopped broker's data directory.
/// Every tenant that opened counts as encrypting, as the copy only lists
/// those with keys. `None` when no root key is configured or there is no
/// copy.
pub(crate) fn offline_keys(config: &BrokerConfig, root: &Path) -> Result<Option<OfflineKeys>> {
    let Some(custody) = custody(config)? else {
        return Ok(None);
    };
    let Some(copy) = tenant_keys::read(root)? else {
        return Ok(None);
    };
    let store = Arc::new(TenantKeyStore::with_status(
        custody.custody,
        cluster(root)?,
        Arc::default(),
    ));
    store.seal_when(|| true);
    let mut opened = Vec::new();
    let mut unopened = Vec::new();
    // One tenant at a time: a key that no longer opens, such as a deleted
    // tenant's after a root rotation, leaves only that tenant out, as it
    // does when the broker starts.
    for (tenant, keys) in copy.tenants {
        let one = tenant_keys::Snapshot {
            tenants: [(tenant.clone(), keys)].into(),
        };
        // The copy may come from a restored backup and name a retired
        // version as current, so nothing is moved to it.
        match store.apply_copy(&one) {
            Ok(()) => opened.push(tenant),
            Err(errors) => {
                for err in &errors {
                    eprintln!("{err:#}; its shards cannot be opened");
                }
                unopened.push(tenant);
            }
        }
    }
    Ok(Some(OfflineKeys {
        store,
        opened,
        unopened,
    }))
}

/// What [`offline_keys`] opened.
pub(crate) struct OfflineKeys {
    pub(crate) store: Arc<TenantKeyStore>,
    /// Tenants whose keys opened.
    pub(crate) opened: Vec<String>,
    /// Tenants the copy lists whose keys did not open under the root keys
    /// held.
    pub(crate) unopened: Vec<String>,
}

/// The root key and where it is held, for the start-up log.
struct Root {
    custody: Arc<dyn KeyCustody>,
    describe: String,
}

/// The root key the configuration names, from a file or a transit KMS,
/// with the earlier root files that still open tenant keys during a root
/// rotation. Neither is `None`; `validate` refuses both.
fn custody(config: &BrokerConfig) -> Result<Option<Root>> {
    let Some(current) = current_custody(config)? else {
        return Ok(None);
    };
    if config.encryption_previous_root_key_files.is_empty() {
        return Ok(Some(current));
    }
    let mut previous: Vec<Arc<dyn KeyCustody>> = Vec::new();
    let mut named = Vec::new();
    for path in &config.encryption_previous_root_key_files {
        let custody = LocalCustody::load(path)
            .with_context(|| format!("load the previous encryption root key {}", path.display()))?;
        previous.push(Arc::new(custody));
        named.push(path.display().to_string());
    }
    Ok(Some(Root {
        custody: Arc::new(RootSet::new(current.custody, previous)),
        describe: format!(
            "{}, opening keys under {} too",
            current.describe,
            named.join(", ")
        ),
    }))
}

/// The root key new tenant keys are sealed under.
fn current_custody(config: &BrokerConfig) -> Result<Option<Root>> {
    if let Some(path) = &config.encryption_root_key_file {
        let custody = LocalCustody::load(path)
            .with_context(|| format!("load the encryption root key {}", path.display()))?;
        return Ok(Some(Root {
            custody: Arc::new(custody),
            describe: path.display().to_string(),
        }));
    }
    if let Some(settings) = &config.encryption_transit {
        // Building the client blocks on nothing, but the first call does:
        // `tenant_keys` opens keys on a blocking thread.
        let custody = TransitCustody::new(settings.clone())
            .with_context(|| format!("reach the encryption root key in {}", settings.address))?;
        return Ok(Some(Root {
            custody: Arc::new(custody),
            describe: format!(
                "{}/v1/{}/keys/{}",
                settings.address, settings.mount, settings.key
            ),
        }));
    }
    Ok(None)
}

/// The metadata group the directory at `root` was admitted under: its id, or
/// empty when the control plane has none.
fn cluster(root: &Path) -> Result<String> {
    if let Some(id) = controlplane_group::read(root)? {
        return Ok(id);
    }
    if controlplane_group::checked_without_group(root) {
        return Ok(String::new());
    }
    anyhow::bail!(
        "{} records no control-plane group, so the cluster its tenant keys are sealed \
         for is unknown",
        root.display()
    )
}

#[cfg(test)]
mod tests;
