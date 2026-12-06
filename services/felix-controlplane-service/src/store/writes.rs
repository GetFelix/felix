//! Every write, built once as a [`MetaCommand`] and sent through a
//! [`Propose`] port. The flags a command carries come from the level the
//! port reports, so a group below a level sends what its older members apply
//! and a standalone store sends the newest form.
use crate::model::{
    Cache, CacheKey, CachePatchRequest, Namespace, NamespaceKey, ShardKind, Stream, StreamKey,
    StreamPatchRequest, Tenant,
};
use crate::store::StoreResult;
use crate::store::propose::{
    DeleteFlags, Propose, caches_decide_at, decides_at, require_mount_level, unexpected_shape,
};
use crate::store::raft::command::{MetaCommand, MetaResponse};
use crate::store::raft::{DELETED_NAMES_LEVEL, PATCH_FENCE_LEVEL};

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

pub(crate) async fn create_stream(port: &dyn Propose, mut stream: Stream) -> StoreResult<Stream> {
    let level = port.group_level().await?;
    require_mount_level(level, stream.mount.is_some())?;
    let needs_identity = port.needs_identity(level).await?;
    let incarnations = decides_at(level);
    if incarnations && stream.incarnation == 0 && port.stamps_incarnations() {
        stream.incarnation = crate::model::proposed_incarnation();
    }
    match port
        .propose_at(
            level,
            MetaCommand::CreateStream {
                stream,
                incarnations,
                names: level >= DELETED_NAMES_LEVEL,
                needs_identity,
            },
        )
        .await?
    {
        MetaResponse::Stream { stream } => Ok(stream),
        _ => Err(unexpected_shape("stream")),
    }
}

pub(crate) async fn patch_stream(
    port: &dyn Propose,
    key: &StreamKey,
    patch: StreamPatchRequest,
) -> StoreResult<Stream> {
    // Only where it can matter, so other patches stay at level 0.
    let level = port.group_level().await?;
    require_mount_level(level, patch.mount.is_some())?;
    let fence =
        (patch.consistency.is_some() || patch.durable.is_some()) && level >= PATCH_FENCE_LEVEL;
    match port
        .propose_at(
            level,
            MetaCommand::PatchStream {
                key: key.clone(),
                patch,
                fence,
            },
        )
        .await?
    {
        MetaResponse::Stream { stream } => Ok(stream),
        _ => Err(unexpected_shape("stream")),
    }
}

pub(crate) async fn delete_stream(port: &dyn Propose, key: &StreamKey) -> StoreResult<()> {
    let level = port.group_level().await?;
    let flags = DeleteFlags::at(level);
    port.propose_at(
        level,
        MetaCommand::DeleteStream {
            key: key.clone(),
            take_reports: flags.take_shards,
            incarnations: flags.incarnations,
            unassign: flags.unassign,
            names: flags.names,
            fence: flags.fence,
        },
    )
    .await
    .map(|_| ())
}

pub(crate) async fn record_stream_stopped(
    port: &dyn Propose,
    node_id: &str,
    kind: ShardKind,
    key: &StreamKey,
    incarnation: u64,
) -> StoreResult<bool> {
    let command = MetaCommand::RecordStreamStopped {
        node_id: node_id.to_string(),
        kind,
        key: key.clone(),
        incarnation,
    };
    match port.propose(command).await? {
        MetaResponse::StreamStopped { fenced } => Ok(fenced),
        _ => Err(unexpected_shape("stream stopped")),
    }
}

pub(crate) async fn create_cache(port: &dyn Propose, mut cache: Cache) -> StoreResult<Cache> {
    let level = port.group_level().await?;
    let needs_identity = port.needs_identity(level).await?;
    let incarnations = caches_decide_at(level, std::slice::from_ref(&cache));
    if incarnations && cache.incarnation == 0 && port.stamps_incarnations() {
        cache.incarnation = crate::model::proposed_incarnation();
    }
    match port
        .propose_at(
            level,
            MetaCommand::CreateCache {
                cache,
                incarnations,
                names: level >= DELETED_NAMES_LEVEL,
                needs_identity,
            },
        )
        .await?
    {
        MetaResponse::Cache { cache } => Ok(cache),
        _ => Err(unexpected_shape("cache")),
    }
}

pub(crate) async fn patch_cache(
    port: &dyn Propose,
    key: &CacheKey,
    patch: CachePatchRequest,
) -> StoreResult<Cache> {
    match port
        .propose(MetaCommand::PatchCache {
            key: key.clone(),
            patch,
        })
        .await?
    {
        MetaResponse::Cache { cache } => Ok(cache),
        _ => Err(unexpected_shape("cache")),
    }
}

pub(crate) async fn delete_cache(port: &dyn Propose, key: &CacheKey) -> StoreResult<()> {
    let level = port.group_level().await?;
    let flags = DeleteFlags::at(level);
    port.propose_at(
        level,
        MetaCommand::DeleteCache {
            key: key.clone(),
            take_reports: flags.take_shards,
            incarnations: flags.incarnations,
            unassign: flags.unassign,
            names: flags.names,
            fence: flags.fence,
        },
    )
    .await
    .map(|_| ())
}

pub(crate) async fn create_resources(
    port: &dyn Propose,
    streams: Vec<Stream>,
    caches: Vec<Cache>,
) -> StoreResult<(Vec<Stream>, Vec<Cache>)> {
    let level = port.group_level().await?;
    require_mount_level(level, streams.iter().any(|s| s.mount.is_some()))?;
    let needs_identity = port.needs_identity(level).await?;
    let incarnations = caches_decide_at(level, &caches);
    let (mut streams, mut caches) = (streams, caches);
    if incarnations && port.stamps_incarnations() {
        for stream in streams.iter_mut().filter(|s| s.incarnation == 0) {
            stream.incarnation = crate::model::proposed_incarnation();
        }
        for cache in caches.iter_mut().filter(|c| c.incarnation == 0) {
            cache.incarnation = crate::model::proposed_incarnation();
        }
    }
    // Before a finalize, everything in the batch is stored at 0, and the
    // answer leaves out what has none.
    let at_zero = |caches: Vec<Cache>| {
        caches
            .into_iter()
            .map(|cache| Cache {
                incarnation: 0,
                ..cache
            })
            .collect::<Vec<_>>()
    };
    match port
        .propose_at(
            level,
            MetaCommand::CreateResources {
                streams: streams.clone(),
                caches: caches.clone(),
                incarnations,
                names: level >= DELETED_NAMES_LEVEL,
                needs_identity,
            },
        )
        .await?
    {
        MetaResponse::Resources { streams, caches } => Ok((streams, caches)),
        MetaResponse::Streams { streams } => Ok((streams, at_zero(caches))),
        MetaResponse::Unit => Ok((
            streams
                .into_iter()
                .map(|stream| Stream {
                    incarnation: 0,
                    ..stream
                })
                .collect(),
            at_zero(caches),
        )),
        _ => Err(unexpected_shape("streams")),
    }
}
