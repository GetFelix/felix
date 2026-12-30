//! `felixctl cache get|put|del|watch`. `ls` and `info` are control-plane
//! requests and live in [`crate::controlplane`]; `create`, `set` and `rm` in
//! [`crate::manage`].
//!
//! Gets, puts and deletes go through the cluster client, which sends each to
//! the owner of the key's shard when it knows it.

use felix_client::{
    CacheChange, CacheCondition, CacheWatchFilter, CacheWatchItem, ShardedCacheWatchItem,
};

use crate::cli::{CacheCommand, WatchFromArg};
use crate::connect::Broker;
use crate::context::Settings;
use crate::controlplane::{self, Api};
use crate::error::{Exit, MarkExit, fail};
use crate::manage;
use crate::output::{Output, payload_field};

pub(crate) async fn run(
    command: &CacheCommand,
    settings: &Settings,
    out: &Output,
) -> anyhow::Result<()> {
    match command {
        CacheCommand::Ls => return controlplane::list_caches(settings, out).await,
        CacheCommand::Info { cache } => {
            return controlplane::cache_info(settings, cache, out).await;
        }
        CacheCommand::Create(args) => {
            let api = Api::new(settings)?;
            return manage::create_cache(&api, settings, args, out).await;
        }
        CacheCommand::Set {
            cache,
            display_name,
        } => {
            let api = Api::new(settings)?;
            return manage::set_cache(&api, settings, cache, display_name, out).await;
        }
        CacheCommand::Rm { cache, confirm } => {
            let api = Api::new(settings)?;
            return manage::remove_cache(&api, settings, cache, *confirm, out).await;
        }
        _ => {}
    }
    let broker = Broker::connect(settings).await?;
    let client = &broker.cluster;
    let (tenant, namespace) = (broker.tenant.as_str(), broker.namespace.as_str());
    match command {
        CacheCommand::Get {
            cache,
            key,
            with_version,
        } => {
            let Some(found) = client
                .cache_get_versioned(tenant, namespace, cache, key)
                .await?
            else {
                return Err(fail(Exit::NotFound, format!("{cache}/{key} is not set")));
            };
            if out.json {
                let (field, payload) = payload_field(&found.value);
                let mut object = serde_json::json!({
                    "cache": cache,
                    "key": key,
                    "version": found.version,
                });
                object[field.replace("payload", "value")] = payload;
                out.json_value(&object)
            } else if *with_version {
                let mut line = format!("{}\t", found.version).into_bytes();
                line.extend_from_slice(&found.value);
                out.raw_line(&line)
            } else {
                out.raw_line(&found.value)
            }
        }
        CacheCommand::Put {
            cache,
            key,
            value,
            file,
            ttl_ms,
            if_absent,
            if_version,
        } => {
            let value = match (value, file) {
                (Some(value), _) => value.as_bytes().to_vec(),
                (None, Some(path)) => tokio::fs::read(path)
                    .await
                    .mark(Exit::Usage, format!("read {}", path.display()))?,
                (None, None) => {
                    let mut bytes = Vec::new();
                    std::io::Read::read_to_end(&mut std::io::stdin().lock(), &mut bytes)
                        .mark(Exit::Usage, "read stdin")?;
                    bytes
                }
            };
            let len = value.len();
            let condition = if *if_absent {
                Some(CacheCondition::Absent)
            } else {
                if_version.map(CacheCondition::Version)
            };
            if let Some(condition) = condition {
                let res = client
                    .cache_put_if(
                        tenant,
                        namespace,
                        cache,
                        key,
                        value.into(),
                        *ttl_ms,
                        condition,
                    )
                    .await?;
                if !res.applied {
                    return Err(condition_not_met(cache, key, res.version));
                }
                let version = res.version.unwrap_or(0);
                out.done(
                    &format!("set {cache}/{key} ({len} bytes, version {version})"),
                    serde_json::json!({
                        "cache": cache,
                        "key": key,
                        "bytes": len,
                        "ttl_ms": ttl_ms,
                        "applied": true,
                        "version": res.version,
                    }),
                )
            } else {
                client
                    .cache_put(tenant, namespace, cache, key, value.into(), *ttl_ms)
                    .await?;
                out.done(
                    &format!("set {cache}/{key} ({len} bytes)"),
                    serde_json::json!({ "cache": cache, "key": key, "bytes": len, "ttl_ms": ttl_ms }),
                )
            }
        }
        CacheCommand::Del {
            cache,
            key,
            if_version,
        } => {
            if let Some(expected) = *if_version {
                let res = client
                    .cache_delete_if(tenant, namespace, cache, key, expected)
                    .await?;
                if !res.applied {
                    return Err(condition_not_met(cache, key, res.version));
                }
                return out.done(
                    &format!("deleted {cache}/{key} (version {expected})"),
                    serde_json::json!({
                        "cache": cache,
                        "key": key,
                        "deleted": true,
                        "version": expected,
                    }),
                );
            }
            let previous = client.cache_delete(tenant, namespace, cache, key).await?;
            let text = if previous.is_some() {
                format!("deleted {cache}/{key}")
            } else {
                format!("{cache}/{key} was not set")
            };
            out.done(
                &text,
                serde_json::json!({ "cache": cache, "key": key, "deleted": previous.is_some() }),
            )
        }
        CacheCommand::Watch {
            cache,
            key,
            prefix,
            retained,
            from,
            count,
        } => {
            let limit = count.unwrap_or(u64::MAX);
            watch(
                &broker,
                out,
                cache,
                key,
                prefix,
                *retained,
                from.as_ref(),
                limit,
            )
            .await
        }
        CacheCommand::Ls
        | CacheCommand::Info { .. }
        | CacheCommand::Create(_)
        | CacheCommand::Set { .. }
        | CacheCommand::Rm { .. } => unreachable!("handled above"),
    }
}

fn condition_not_met(cache: &str, key: &str, current: Option<u64>) -> anyhow::Error {
    let reason = match current {
        Some(version) => format!("{cache}/{key} condition not met (current version {version})"),
        None => format!("{cache}/{key} condition not met (key is not set)"),
    };
    fail(Exit::Server, reason)
}

#[allow(clippy::too_many_arguments)]
async fn watch(
    broker: &Broker,
    out: &Output,
    cache: &str,
    key: &Option<String>,
    prefix: &Option<String>,
    retained: bool,
    from: Option<&WatchFromArg>,
    limit: u64,
) -> anyhow::Result<()> {
    if limit == 0 {
        return Ok(());
    }
    let (tenant, namespace) = (broker.tenant.as_str(), broker.namespace.as_str());
    let mut seen = 0;
    if let Some(key) = key {
        let from_offset = match from {
            None => None,
            Some(WatchFromArg::Single(offset)) => Some(*offset),
            Some(WatchFromArg::Shards(_)) => {
                return Err(fail(
                    Exit::Usage,
                    "--key watches one key; pass a single --from OFFSET",
                ));
            }
        };
        let filter = CacheWatchFilter::Key(key.clone());
        let mut watch = if retained {
            broker
                .cluster
                .watch_cache_retained(tenant, namespace, cache, filter)
                .await?
        } else {
            broker
                .cluster
                .watch_cache(tenant, namespace, cache, filter, from_offset)
                .await?
        };
        while let Some(item) = watch.recv().await {
            match item {
                CacheWatchItem::Change(change) => {
                    print_change(out, cache, None, &change)?;
                    seen += 1;
                    if seen >= limit {
                        break;
                    }
                }
                CacheWatchItem::Lagged { resume_from } => {
                    return Err(fail(
                        Exit::Server,
                        format!(
                            "the watch fell behind and the broker ended it; resume with --from {resume_from}"
                        ),
                    ));
                }
                CacheWatchItem::ShardMoved(moved) => eprintln!(
                    "shard moved to {}",
                    moved.node_id.as_deref().unwrap_or("another broker")
                ),
            }
        }
        return Ok(());
    }

    let resume = match from {
        None => None,
        Some(from) => {
            let shards = broker
                .cluster
                .client()
                .await
                .cache_shards(tenant, namespace, cache)
                .await?;
            if shards == 0 {
                return Err(fail(
                    Exit::NotFound,
                    format!("the broker knows no cache {cache:?} in {tenant}/{namespace}"),
                ));
            }
            Some(resolve_prefix_resume(cache, shards, from)?)
        }
    };
    let prefix = prefix.clone().unwrap_or_default();
    let mut watch = if retained {
        broker
            .cluster
            .watch_cache_sharded_retained(tenant, namespace, cache, &prefix)
            .await?
    } else {
        broker
            .cluster
            .watch_cache_sharded(tenant, namespace, cache, &prefix, resume)
            .await?
    };
    while let Some(item) = watch.recv().await {
        match item {
            ShardedCacheWatchItem::Change { shard, change } => {
                print_change(out, cache, Some(shard), &change)?;
                seen += 1;
                if seen >= limit {
                    break;
                }
            }
            ShardedCacheWatchItem::StateComplete => {
                if !out.json {
                    eprintln!("current values done; watching for changes");
                }
            }
            ShardedCacheWatchItem::Lagged { shard, resume_from } => {
                eprintln!(
                    "shard {shard} fell behind and its watch ended; resume from {shard}:{resume_from}"
                );
            }
            ShardedCacheWatchItem::ShardMoved { shard, moved } => eprintln!(
                "shard {shard} moved to {}",
                moved.node_id.as_deref().unwrap_or("another broker")
            ),
            ShardedCacheWatchItem::ShardClosed { shard, error } => match error {
                Some(error) => eprintln!("shard {shard}'s watch ended: {error}"),
                None => eprintln!("shard {shard}'s watch ended"),
            },
        }
    }
    Ok(())
}

pub(crate) fn resolve_prefix_resume(
    cache: &str,
    shards: u32,
    from: &WatchFromArg,
) -> anyhow::Result<felix_client::ShardOffsets> {
    match from {
        WatchFromArg::Single(0) => Ok((0..shards).map(|shard| (shard, 0)).collect()),
        WatchFromArg::Single(offset) if shards == 1 => Ok([(0, *offset)].into_iter().collect()),
        WatchFromArg::Single(offset) => Err(fail(
            Exit::Usage,
            format!(
                "cache {cache} has {shards} shards; pass per-shard offsets such as --from 0:{offset}"
            ),
        )),
        WatchFromArg::Shards(offsets) => {
            if let Some(&shard) = offsets.keys().find(|&&shard| shard >= shards) {
                return Err(fail(
                    Exit::Usage,
                    format!("cache {cache} has {shards} shard(s); shard {shard} is out of range"),
                ));
            }
            Ok(offsets.clone())
        }
    }
}

fn print_change(
    out: &Output,
    cache: &str,
    shard: Option<u32>,
    change: &CacheChange,
) -> anyhow::Result<()> {
    out.raw_line(&change_line(out.json, cache, shard, change))
}

/// One change as printed: `OFFSET<TAB>key<TAB>value` (or
/// `SHARD:OFFSET<TAB>key<TAB>value` for a prefix watch), `(deleted)` when
/// removed, or a JSON object.
pub(crate) fn change_line(
    json: bool,
    cache: &str,
    shard: Option<u32>,
    change: &CacheChange,
) -> Vec<u8> {
    if json {
        let mut object = serde_json::json!({
            "cache": cache,
            "shard": shard,
            "key": change.key,
            "offset": change.offset,
            "deleted": change.value.is_none(),
        });
        if let Some(value) = &change.value {
            let (field, payload) = payload_field(value);
            object[field.replace("payload", "value")] = payload;
        }
        return object.to_string().into_bytes();
    }
    let token = match shard {
        Some(shard) => format!("{shard}:{}", change.offset),
        None => change.offset.to_string(),
    };
    let mut line = format!("{token}\t{}\t", change.key).into_bytes();
    match &change.value {
        Some(value) => line.extend_from_slice(value),
        None => line.extend_from_slice(b"(deleted)"),
    }
    line
}

#[cfg(test)]
mod tests;
