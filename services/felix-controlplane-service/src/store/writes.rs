//! Every write, built once as a [`MetaCommand`] and sent through a
//! [`Propose`] port. The flags a command carries come from the level the
//! port reports, so a group below a level sends what its older members apply
//! and a standalone store sends the newest form.
use crate::model::{Namespace, NamespaceKey, Tenant};
use crate::store::StoreResult;
use crate::store::propose::{DeleteFlags, Propose, unexpected_shape};
use crate::store::raft::command::{MetaCommand, MetaResponse};

pub(crate) async fn create_tenant(port: &dyn Propose, tenant: Tenant) -> StoreResult<Tenant> {
    match port.propose(MetaCommand::CreateTenant { tenant }).await? {
        MetaResponse::Tenant { tenant } => Ok(tenant),
        _ => Err(unexpected_shape("tenant")),
    }
}

pub(crate) async fn delete_tenant(port: &dyn Propose, tenant_id: &str) -> StoreResult<()> {
    let level = port.group_level().await?;
    let flags = DeleteFlags::at(level);
    port.propose_at(
        level,
        MetaCommand::DeleteTenant {
            tenant_id: tenant_id.to_string(),
            take_shards: flags.take_shards,
            incarnations: flags.incarnations,
            unassign: flags.unassign,
            names: flags.names,
            fence: flags.fence,
        },
    )
    .await
    .map(|_| ())
}

pub(crate) async fn create_namespace(
    port: &dyn Propose,
    namespace: Namespace,
) -> StoreResult<Namespace> {
    match port
        .propose(MetaCommand::CreateNamespace { namespace })
        .await?
    {
        MetaResponse::Namespace { namespace } => Ok(namespace),
        _ => Err(unexpected_shape("namespace")),
    }
}

pub(crate) async fn delete_namespace(port: &dyn Propose, key: &NamespaceKey) -> StoreResult<()> {
    let level = port.group_level().await?;
    let flags = DeleteFlags::at(level);
    port.propose_at(
        level,
        MetaCommand::DeleteNamespace {
            key: key.clone(),
            take_shards: flags.take_shards,
            incarnations: flags.incarnations,
            unassign: flags.unassign,
            names: flags.names,
            fence: flags.fence,
        },
    )
    .await
    .map(|_| ())
}
