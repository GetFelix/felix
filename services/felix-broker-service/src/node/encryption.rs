//! The tenant encryption keys shards open under, filled before storage opens.
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use felix_keys::{KeyCustody, LocalCustody};
use felix_storage::encryption::{KeyringSource, Keyrings};
use tokio_util::sync::CancellationToken;

use crate::cluster::controlplane_group;
use crate::cluster::credential::NodeCredential;
use crate::cluster::tenant_keys::{self, Source, TenantKeyStore};
use crate::config::BrokerConfig;

/// What a broker with a root key opens its shards under.
pub(super) struct Encryption {
    /// The keyring source for every log this broker opens.
    pub(super) keyrings: Keyrings,
    /// The tenant keys behind it, whose sealing gate is set once the fleet
    /// is known ([`TenantKeyStore::seal_when`]).
    pub(super) keys: Arc<TenantKeyStore>,
}

impl std::fmt::Debug for Encryption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Encryption")
            .field("keyrings", &self.keyrings)
            .finish_non_exhaustive()
    }
}

/// What every log this broker opens is encrypted under, or `None` when it
/// has no root key or nothing durable to encrypt.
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
    let Some(path) = &config.encryption_root_key_file else {
        return Ok(None);
    };
    let Some(root) = durable_root else {
        tracing::warn!(
            "FELIX_ENCRYPTION_ROOT_KEY_FILE is set but durable storage is off: nothing is \
             written to disk to encrypt"
        );
        return Ok(None);
    };
    // `validate` refuses a root key without a control plane.
    let base_url = config
        .controlplane_url
        .clone()
        .context("a root key needs a control plane")?;
    let custody: Arc<dyn KeyCustody> = Arc::new(
        LocalCustody::load(path)
            .with_context(|| format!("load the encryption root key {}", path.display()))?,
    );
    let cluster = cluster(root)?;
    let store = Arc::new(TenantKeyStore::with_status(
        custody,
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
    tenant_keys::load(&store, &source()?).await?;
    tracing::info!(
        root_key = %path.display(),
        "tenant encryption keys loaded; shards of a tenant with a key open encrypted"
    );
    tokio::spawn(tenant_keys::follow(
        Arc::clone(&store),
        source()?,
        Duration::from_millis(config.controlplane_sync_interval_ms),
        shutdown.clone(),
    ));
    let keyrings = Keyrings::new(KeyringSource::new(cluster, Arc::clone(&store) as _));
    Ok(Some(Encryption {
        keyrings,
        keys: store,
    }))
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
