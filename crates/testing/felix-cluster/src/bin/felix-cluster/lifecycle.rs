//! Commands that start a cluster in this process: `up`, `status` and `smoke`.

use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use felix_cluster::session;
use felix_cluster::{CacheSpec, Cluster, ClusterConfig, StreamSpec};

use crate::args::{flag, flag_usize};
use crate::census;
use crate::signals::stop_signal;
use crate::{STREAM, init_tracing};

pub(crate) async fn up(args: &[String]) -> Result<()> {
    init_tracing(true);
    let started = std::time::Instant::now();
    let nodes = flag_usize(args, "--nodes")?.unwrap_or(3);
    eprintln!("starting a {nodes}-node cluster...");
    let mut config = cluster_config(nodes, true);
    let spec = up_stream(args)?;
    config.streams = vec![spec.clone()];
    config.caches = up_cache(args)?.into_iter().collect();
    let census_secs = flag_usize(args, "--census")?;
    // The start does not wait for every hand-over to the placed leader; the census counts them.
    config.pending_raft_hand_overs = census_secs.is_some();
    config.broker_env = perf_broker_env(|name| std::env::var(name).ok());
    // The perf gate reads this line to show which kind of stream it measured.
    for stream in &config.streams {
        eprintln!(
            "stream {}: {} shard(s), replication factor {}, durable: {}",
            stream.name, stream.shards, stream.replication_factor, stream.durable
        );
    }
    for cache in &config.caches {
        eprintln!(
            "cache {}: {} shard(s), replication factor {}",
            cache.name, cache.shards, cache.replication_factor
        );
    }
    let cluster = Cluster::start(config).await?;

    let path = session::default_path();
    if let Some(existing) = session::live_session(&path).await {
        eprintln!(
            "\nwarning: a cluster is already running at {}.\n\
             \x20        it keeps its ports and processes, but `subscribe` and `publish`\n\
             \x20        will now talk to this one instead. stop it with Ctrl-C in its\n\
             \x20        own window.",
            existing.control_plane,
        );
    }
    let session = cluster.session();
    session.write(&path)?;

    eprintln!("\ncluster up.\n");
    if let Some(secs) = census_secs {
        census::run(&cluster, started, &spec, Duration::from_secs(secs as u64)).await;
    }
    print_topology(&cluster).await?;
    println!("\nsession   {}", path.display());
    println!("\n  felix-cluster subscribe        # in another window");
    println!("  felix-cluster publish hello    # in a third");
    eprintln!("\nholding the cluster. press Ctrl-C to tear it down.");

    hold(&cluster, &session, &path).await?;
    eprintln!("\ntearing down...");
    // Only if it still describes this cluster: a second cluster may have taken
    // the file over, and deleting that one leaves it running and unreachable.
    session.remove_if_ours(&path);
    cluster.shutdown().await;
    Ok(())
}

/// Wait for a stop signal, rewriting the session file with fresh tokens every
/// renewal interval so `publish` and `subscribe` keep working past the first
/// token's lifetime.
async fn hold(cluster: &Cluster, session: &session::Session, path: &Path) -> Result<()> {
    let every = cluster.credentials().renew_interval();
    let mut renew = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    let stop = stop_signal();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            result = &mut stop => return result,
            _ = renew.tick() => {
                // Only while the file still describes this cluster; a second
                // cluster may have taken it over.
                let ours = session::Session::read(path)
                    .is_ok_and(|current| current.control_plane == session.control_plane);
                if ours && let Err(err) = cluster.session().write(path) {
                    eprintln!("could not renew the session file: {err:#}");
                }
            }
        }
    }
}

pub(crate) async fn status(args: &[String]) -> Result<()> {
    init_tracing(false);
    let nodes = flag_usize(args, "--nodes")?.unwrap_or(3);
    let cluster = Cluster::start(cluster_config(nodes, false)).await?;
    print_topology(&cluster).await?;
    cluster.shutdown().await;
    Ok(())
}

pub(crate) async fn smoke_command(args: &[String]) -> Result<()> {
    init_tracing(false);
    let nodes = flag_usize(args, "--nodes")?.unwrap_or(3);
    let mut cluster = Cluster::start(cluster_config(nodes, false)).await?;
    print_topology(&cluster).await?;
    let result = smoke(&mut cluster).await;
    cluster.shutdown().await;
    result
}

/// The stream `up` creates. `--stream`, `--shards` and `--replication-factor`
/// let a perf run measure a replicated stream; a factor above 1 is
/// quorum-acknowledged. `--in-memory` makes it an in-memory stream.
pub(crate) fn up_stream(args: &[String]) -> Result<StreamSpec> {
    let name = flag(args, "--stream")?.unwrap_or_else(|| STREAM.to_string());
    let shards = flag_usize(args, "--shards")?.unwrap_or(1);
    let factor = flag_usize(args, "--replication-factor")?.unwrap_or(1);
    if shards == 0 || factor == 0 {
        bail!("--shards and --replication-factor must be at least 1");
    }
    let (shards, factor) = (shards as u32, factor as u32);
    let spec = if factor == 1 {
        StreamSpec::new(name, shards)
    } else {
        StreamSpec::quorum(name, shards, factor)
    };
    Ok(if args.iter().any(|arg| arg == "--in-memory") {
        spec.in_memory()
    } else {
        spec
    })
}

/// The cache `up` creates beside the stream, if `--cache` names one: one
/// shard with the stream's replication factor, quorum-acknowledged above 1,
/// so a perf run can measure a replicated cache.
pub(crate) fn up_cache(args: &[String]) -> Result<Option<CacheSpec>> {
    let Some(name) = flag(args, "--cache")? else {
        return Ok(None);
    };
    let factor = flag_usize(args, "--replication-factor")?.unwrap_or(1);
    if factor == 0 {
        bail!("--replication-factor must be at least 1");
    }
    Ok(Some(if factor == 1 {
        CacheSpec::new(name, 1)
    } else {
        CacheSpec::quorum(name, 1, factor as u32)
    }))
}

/// The engine and fsync choices a perf run makes, taken from the caller's
/// environment. They go through `broker_env`, not just inheritance: the
/// harness reads `FELIX_SHARD_ENGINE` there to know a Raft shard reports no
/// replicas to the control plane.
pub(crate) fn perf_broker_env(lookup: impl Fn(&str) -> Option<String>) -> Vec<(String, String)> {
    ["FELIX_SHARD_ENGINE", "FELIX_DURABLE_FSYNC_MODE"]
        .into_iter()
        .filter_map(|name| lookup(name).map(|value| (name.to_string(), value)))
        .collect()
}

pub(crate) fn cluster_config(nodes: usize, inherit_output: bool) -> ClusterConfig {
    ClusterConfig {
        nodes,
        streams: vec![StreamSpec::new(STREAM, 1)],
        // Something for `felixctl cache` to try out.
        caches: vec![CacheSpec::new("users", 1)],
        inherit_output: inherit_output && std::env::var("FELIX_CLUSTER_VERBOSE").is_ok(),
        ..Default::default()
    }
}

async fn print_topology(cluster: &Cluster) -> Result<()> {
    println!("control plane   {}", cluster.control_plane_url());
    println!();
    println!("{:<10} {:<22} metrics", "node", "client");
    for node in &cluster.nodes {
        println!(
            "{:<10} {:<22} {}",
            node.node_id,
            node.client_addr.to_string(),
            node.metrics_addr,
        );
    }
    println!();
    println!("placeable: {}", cluster.placeable_nodes().await?.join(", "));
    println!("shard ownership:");
    let mut owners: Vec<_> = cluster.shard_owners().await?.into_iter().collect();
    owners.sort();
    for (shard, leader) in owners {
        println!("  {shard} -> {leader}");
    }
    Ok(())
}

/// The scenario the harness exists to make easy: a publish that arrives at a
/// broker which does not own the shard still reaches a subscriber on the one
/// that does.
async fn smoke(cluster: &mut Cluster) -> Result<()> {
    let (owner, non_owner) = cluster.owner_and_non_owner(STREAM).await?;
    println!("\nsmoke: publishing via {non_owner}, subscribing on {owner}");

    let (_client, mut subscription) = cluster.subscribe_on(&owner, STREAM).await?;
    let payload = b"cross-broker".to_vec();
    cluster
        .publish_via(&non_owner, STREAM, payload.clone())
        .await?;

    let forwarded = cluster
        .metric(&non_owner, "felix_broker_forwards_total")
        .await?;
    match forwarded {
        Some(count) if count > 0.0 => println!("smoke: {non_owner} forwarded {count} publish(es)"),
        _ => bail!(
            "{non_owner} did not forward anything: the publish was served locally by a broker \
             that does not own the shard"
        ),
    }

    let event = tokio::time::timeout(Duration::from_secs(10), subscription.next_event())
        .await
        .context("timed out waiting for the forwarded record")?
        .context("subscription failed")?
        .context("subscription closed before the record arrived")?;

    if event.payload != payload {
        bail!(
            "expected {:?}, received {:?}",
            String::from_utf8_lossy(&payload),
            String::from_utf8_lossy(&event.payload),
        );
    }
    println!("smoke: ok — the record crossed the node boundary");
    Ok(())
}

#[cfg(test)]
mod tests;
