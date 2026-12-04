//! Whether the cluster serves again once a fault is healed.
//!
//! The checker judges safety after the run; this judges liveness during it.
//! After every heal, within [`RECOVERY`], each of the workload's shards must
//! have a running leader that takes a write (a list) or answers a get (the
//! cache). The group's own members say whether it does: a member leads by its
//! own report and a majority holds the log through its commit index. A
//! cluster that does not get there ends the run with a report naming each
//! stuck shard and what it is stuck in.
//!
//! The probes are recorded as operations of a client of their own, so the
//! checker holds them to the same rules as the workload's.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use super::campaign::Campaign;
use super::model::Opened;
use super::workload::Workload;
use crate::cluster::ShardStatus;
use crate::{Cluster, wait};

/// How long after a heal every shard has to be serving again. It covers a
/// failover, a move started before the heal running to its end, and a
/// restarted follower catching up under the workload.
pub(super) const RECOVERY: Duration = Duration::from_secs(60);

/// How often a cluster that has not recovered yet is looked at again.
const RETRY: Duration = Duration::from_millis(500);

/// How long after a leader is killed with the control plane down some other
/// broker must serve each of its shards: the suspect window, a pre-vote, a
/// place delay or two, the ballot and one fence, with room for a split
/// round's backoff.
pub(super) const ELECTED_WITHIN: Duration = Duration::from_secs(20);

/// How long a leader about to be killed has for its shards to be ready to
/// elect from.
const READY_TO_ELECT: Duration = Duration::from_secs(30);

/// Wait until every shard of the workload serves, returning how long that
/// took, or fail naming the shards that never got there.
pub(super) async fn await_recovery(
    cluster: &Cluster,
    campaign: &Campaign,
    workload: &Workload,
) -> Result<Duration> {
    let started = Instant::now();
    let bound = wait::budget(RECOVERY);
    let mut served = BTreeSet::new();
    loop {
        let stuck = stuck_shards(cluster, campaign, workload, &mut served).await;
        if stuck.is_empty() {
            return Ok(started.elapsed());
        }
        if started.elapsed() >= bound {
            bail!(
                "liveness: {} shard(s) not serving {bound:?} after the heal:\n  {}",
                stuck.len(),
                stuck.join("\n  ")
            );
        }
        tokio::time::sleep(RETRY).await;
    }
}

/// One line per shard that is not serving yet. Each shard needs a member that
/// leads by its own report, a majority holding the log through its commit
/// index, and a probe that leader serves. `served` holds the shards whose
/// probe has already succeeded, so each is probed once per heal.
async fn stuck_shards(
    cluster: &Cluster,
    campaign: &Campaign,
    workload: &Workload,
    served: &mut BTreeSet<(&'static str, String)>,
) -> Vec<String> {
    let mut stuck = Vec::new();
    for (kind, name) in campaign.shard_names() {
        let (leader, term) = match cluster.raft_serving(kind, name).await {
            Ok(found) => found,
            Err(why) => {
                stuck.push(format!("{kind} {name}/0: {why}"));
                continue;
            }
        };
        if served.contains(&(kind, name.to_string())) {
            continue;
        }
        let shard = format!("{kind} {name}/0 (leader {leader}, term {term})");
        let Some(addr) = cluster.node(&leader).map(|node| node.client_addr) else {
            stuck.push(format!(
                "{shard}: its leader is not a broker of this cluster"
            ));
            continue;
        };
        match probe(campaign, workload, kind, name, addr).await {
            Ok(()) => {
                served.insert((kind, name.to_string()));
            }
            Err(err) => stuck.push(format!("{shard}: its leader refused a probe: {err:#}")),
        }
    }
    stuck
}

/// The shards `node` leads, once every shard of the workload has a leader with
/// a majority holding its commit index. Each is returned with its term as the
/// generation. Called with the control plane up, just before
/// [`FaultKind::ElectWithoutControlPlane`] crashes it.
///
/// [`FaultKind::ElectWithoutControlPlane`]: super::FaultKind::ElectWithoutControlPlane
pub(super) async fn ready_to_elect(
    cluster: &Cluster,
    campaign: &Campaign,
    node: &str,
) -> Result<Vec<ShardStatus>> {
    let last = std::sync::Mutex::new(Vec::new());
    let found = wait::until_some(
        READY_TO_ELECT,
        &format!("the shards {node} leads to be ready to elect"),
        || async {
            let mut led = Vec::new();
            let mut waiting = Vec::new();
            for (kind, name) in campaign.shard_names() {
                match cluster.raft_serving(kind, name).await {
                    Ok((leader, term)) if leader == node => led.push(ShardStatus {
                        kind,
                        name: name.to_string(),
                        shard: 0,
                        generation: term,
                    }),
                    Ok(_) => {}
                    Err(why) => waiting.push(format!("{kind} {name}/0: {why}")),
                }
            }
            let ready = waiting.is_empty();
            *last.lock().expect("ready lock") = waiting;
            ready.then_some(led)
        },
    )
    .await;
    let led = found.with_context(|| {
        format!(
            "still waiting on {}",
            last.lock().expect("ready lock").join("; ")
        )
    })?;
    if led.is_empty() {
        bail!("{node} leads none of the workload's shards");
    }
    Ok(led)
}

/// Wait until each shard in `led`, which `killed` led until it was killed,
/// has a member other than `killed` that leads at a later term, holds a
/// majority through its commit index, serves a probe and logged its open at
/// that term, all while the control plane stays down. Returns one line per
/// shard naming who serves it and how soon. The opens come from the broker
/// logs, so rule 21 sees every member that opened a term, not just the one
/// probed.
pub(super) async fn await_election(
    cluster: &Cluster,
    campaign: &Campaign,
    workload: &Workload,
    killed: &str,
    led: &[ShardStatus],
    opens: &mut BTreeSet<Opened>,
) -> Result<Vec<String>> {
    let started = Instant::now();
    let bound = wait::budget(ELECTED_WITHIN);
    let mut lines = Vec::new();
    let mut pending: Vec<&ShardStatus> = led.iter().collect();
    let mut last = std::collections::BTreeMap::new();
    while !pending.is_empty() {
        if cluster.control_plane_running() {
            bail!("the control plane came back before the election was checked");
        }
        let mut still = Vec::new();
        for status in pending {
            let shard = format!("{} {}/{}", status.kind, status.name, status.shard);
            let (leader, term) = match cluster.raft_serving(status.kind, &status.name).await {
                Ok((leader, term)) if leader != killed && term > status.generation => {
                    (leader, term)
                }
                Ok((leader, term)) => {
                    last.insert(shard, format!("{leader} still leads at term {term}"));
                    still.push(status);
                    continue;
                }
                Err(why) => {
                    last.insert(shard, why);
                    still.push(status);
                    continue;
                }
            };
            let Some(addr) = cluster
                .node(&leader)
                .filter(|node| node.is_running())
                .map(|node| node.client_addr)
            else {
                still.push(status);
                continue;
            };
            match probe(campaign, workload, status.kind, &status.name, addr).await {
                Ok(()) => {
                    // Rule 21 reads only what the brokers logged. The
                    // leader that took the probe must have logged its open.
                    let mut stood = BTreeSet::new();
                    super::leaders::read_current(cluster, opens, &mut stood);
                    let logged = Opened {
                        name: status.name.clone(),
                        shard: status.shard,
                        generation: term,
                        node: leader.clone(),
                    };
                    if !opens.contains(&logged) {
                        last.insert(
                            shard,
                            format!("{leader} serves at term {term} but logged no open for it"),
                        );
                        still.push(status);
                        continue;
                    }
                    lines.push(format!(
                        "{shard}: {leader} elected at term {term} (was {killed} at {}), serving \
                         {:.1}s after the kill with the control plane down",
                        status.generation,
                        started.elapsed().as_secs_f64()
                    ));
                }
                Err(err) => {
                    last.insert(shard, format!("{leader} refused a probe: {err:#}"));
                    still.push(status);
                }
            }
        }
        pending = still;
        if pending.is_empty() {
            break;
        }
        if started.elapsed() >= bound {
            let stuck: Vec<String> = pending
                .iter()
                .map(|status| {
                    let shard = format!("{} {}/{}", status.kind, status.name, status.shard);
                    let why = last.get(&shard).cloned().unwrap_or_default();
                    format!("{shard} (term {}): {why}", status.generation)
                })
                .collect();
            bail!(
                "liveness: with the control plane down, {} shard(s) {killed} led had no elected \
                 leader serving {bound:?} after the kill:\n  {}",
                stuck.len(),
                stuck.join("\n  ")
            );
        }
        tokio::time::sleep(RETRY).await;
    }
    Ok(lines)
}

/// A write to list `name`, or a get from the cache, through `addr`, as the
/// prober numbered after the workload's clients.
async fn probe(
    campaign: &Campaign,
    workload: &Workload,
    kind: &str,
    name: &str,
    addr: std::net::SocketAddr,
) -> Result<()> {
    let prober = campaign.clients;
    match kind {
        "cache" => {
            let key = campaign.keys.first().map_or("k0", String::as_str);
            workload.probe_get(prober, addr, key).await
        }
        _ => workload.probe_append(prober, addr, name).await,
    }
}
