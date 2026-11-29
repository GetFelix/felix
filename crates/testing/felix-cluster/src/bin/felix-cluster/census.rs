//! `up --census SECS`: count the shards of the `up` stream that take writes.
//!
//! Every few seconds each broker is asked for its own view of every shard
//! (`shard_inspect`), one task per broker. A shard is available when some
//! broker serves it, and led as placed when that broker is the one the control
//! plane's assignment names, which is where clients are sent. Both read the
//! same answers on every release, so the no-regression gate times a v0.7 broker
//! and a Raft broker the same way.
//! Lines are `census elapsed=S total=T serving=A placed=P sweep_ms=M`, then
//! `census done balanced` or `census done bound`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use felix_cluster::{Cluster, StreamSpec};
use felix_wire::ShardInspection;

/// Who serves one shard, by the brokers' own answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Serving {
    /// The broker its assignment names serves it.
    Placed,
    /// Another broker serves it.
    Elsewhere,
    /// No broker takes writes for it yet.
    Nobody,
}

pub(crate) fn classify(placed: Option<&str>, views: &[ShardInspection]) -> Serving {
    match views.iter().find(|view| view.serving) {
        None => Serving::Nobody,
        Some(view) if Some(view.node_id.as_str()) == placed => Serving::Placed,
        Some(_) => Serving::Elsewhere,
    }
}

/// Counts of one sweep over every shard.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tally {
    pub(crate) total: usize,
    pub(crate) serving: usize,
    pub(crate) placed: usize,
}

/// `answers[b][s]` is broker `b`'s view of shard `s`, or `None` when it did not answer.
/// `owners[s]` is the broker placement names for shard `s`.
pub(crate) fn tally(
    owners: &HashMap<u32, String>,
    answers: &[Vec<Option<ShardInspection>>],
    shards: usize,
) -> Tally {
    let mut tally = Tally {
        total: shards,
        ..Tally::default()
    };
    for shard in 0..shards {
        let views: Vec<ShardInspection> = answers
            .iter()
            .filter_map(|broker| broker.get(shard).cloned().flatten())
            .collect();
        match classify(owners.get(&(shard as u32)).map(String::as_str), &views) {
            Serving::Placed => {
                tally.serving += 1;
                tally.placed += 1;
            }
            Serving::Elsewhere => tally.serving += 1,
            Serving::Nobody => {}
        }
    }
    tally
}

/// Sweep every few seconds until all shards are led as placed or `bound` passes.
/// `elapsed` counts from `started`, the start of `up`.
pub(crate) async fn run(cluster: &Cluster, started: Instant, spec: &StreamSpec, bound: Duration) {
    let deadline = Instant::now() + bound;
    let shards = spec.shards as usize;
    loop {
        let sweep = Instant::now();
        let tally = sweep_once(cluster, spec).await;
        println!(
            "census elapsed={} total={} serving={} placed={} sweep_ms={}",
            started.elapsed().as_secs(),
            tally.total,
            tally.serving,
            tally.placed,
            sweep.elapsed().as_millis()
        );
        if tally.placed == shards {
            println!("census done balanced");
            return;
        }
        if Instant::now() >= deadline {
            println!("census done bound");
            return;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn sweep_once(cluster: &Cluster, spec: &StreamSpec) -> Tally {
    let session = cluster.session();
    let token = cluster.inspector_token();
    let mut tasks = tokio::task::JoinSet::new();
    for (index, node) in session.nodes.iter().enumerate() {
        let (addr, tenant, namespace, name, token) = (
            node.client_addr,
            session.tenant_id.clone(),
            session.namespace.clone(),
            spec.name.clone(),
            token.clone(),
        );
        let shards = spec.shards;
        tasks.spawn(async move {
            let mut views = vec![None; shards as usize];
            if let Ok(client) = felix_cluster::client::connect(addr, &tenant, &token).await {
                for shard in 0..shards {
                    views[shard as usize] = client
                        .inspect_shard(
                            felix_client::ShardKind::Stream,
                            &tenant,
                            &namespace,
                            &name,
                            shard,
                        )
                        .await
                        .ok();
                }
            }
            (index, views)
        });
    }
    let mut answers = vec![Vec::new(); session.nodes.len()];
    while let Some(done) = tasks.join_next().await {
        if let Ok((index, views)) = done {
            answers[index] = views;
        }
    }
    // A failed read of the assignments counts nothing as placed rather than guessing.
    let owners = cluster
        .shard_owners_for(&spec.name)
        .await
        .unwrap_or_default();
    tally(&owners, &answers, spec.shards as usize)
}

#[cfg(test)]
mod tests;
