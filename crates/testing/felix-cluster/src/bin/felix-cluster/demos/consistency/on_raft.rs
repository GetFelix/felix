//! `consistency` on the Raft shard engine.
//!
//! The fault is a leader cut off from its followers and then lost, but the
//! followers and then lost, but the cost of `Leader` is different. A Raft
//! group's two followers are a majority, so they elect one of themselves and
//! the shard stays available. What `Leader` gives up is the records its old
//! leader acknowledged alone, on its lease.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use felix_cluster::{Cluster, ClusterConfig, StreamSpec, wait};

use super::super::replay::{self, Record};
use super::super::{beat, step};

const STREAM: &str = "orders";

/// How long a healthy group may take to elect a leader or catch a member up.
const SETTLES_WITHIN: Duration = Duration::from_secs(30);

/// A publish not answered this soon is counted as unanswered. Well under the
/// leader lease (1.5 s by default), so a publisher stops inside it.
const ANSWERED_WITHIN: Duration = Duration::from_secs(1);

/// What one run of the fault did to one stream.
struct Outcome {
    /// Records the publisher was told were written, in order.
    acknowledged: Vec<Record>,
    /// The acknowledged records the new leader does not hold.
    missing: Vec<Record>,
}

pub(super) async fn consistency(pace: Duration) -> Result<()> {
    step("Two streams, identical but for one field");
    println!("  Each gets its own three-broker cluster and is replicated three ways.");
    println!("  The only difference is `consistency`:");
    println!("    Quorum   acknowledged once a majority holds the record");
    println!("    Leader   acknowledged from the leader's own log while its lease");
    println!("             holds, which is the default");
    beat(pace).await;

    let quorum = run("Quorum", StreamSpec::quorum(STREAM, 1, 3), pace).await?;
    let leader = run("Leader", StreamSpec::replicated(STREAM, 1, 3), pace).await?;

    step("The trade, stated plainly");
    println!("  The same fault, a leader cut off from its followers and then lost:");
    println!();
    println!(
        "    Quorum   {} acknowledged, {} missing afterwards.",
        quorum.acknowledged.len(),
        quorum.missing.len()
    );
    println!(
        "    Leader   {} acknowledged, {} missing afterwards.",
        leader.acknowledged.len(),
        leader.missing.len()
    );
    println!();
    println!("  Both shards stayed available: the two followers are a majority, so");
    println!("  they elected a new leader. Quorum stopped answering the moment the");
    println!("  leader was alone, so nothing it acknowledged could be lost with it.");
    if leader.missing.is_empty() {
        println!("  Leader lost nothing this time: its leader was cut off between two");
        println!("  publishes and answered none alone. It can, for as long as the lease.");
    } else {
        println!("  Leader kept answering from its own log until its lease ran out, and");
        println!("  \x1b[1mthose acknowledged records went with the leader\x1b[0m.");
    }
    println!();
    println!("  `Leader` is the default because one round trip beats two and most");
    println!("  streams would rather have the latency than the guarantee. Set");
    println!("  `consistency: Quorum` on the ones that must keep every acknowledged");
    println!("  record across a failover.");

    if !quorum.missing.is_empty() {
        bail!(
            "a Quorum stream lost {} acknowledged record(s), the first {}",
            quorum.missing.len(),
            quorum.missing[0].place()
        );
    }
    Ok(())
}

/// Cut a stream's leader off while a publisher is publishing to it, kill the
/// leader, and compare what the publisher was told with what the next leader
/// holds.
async fn run(level: &str, stream: StreamSpec, pace: Duration) -> Result<Outcome> {
    step(&format!("{level}: a publisher on the leader"));
    let mut cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: vec![stream],
        ..Default::default()
    })
    .await?;
    let leader = cluster.serving_leader(STREAM, SETTLES_WITHIN).await?;
    println!("  {STREAM} is led by {leader}. Publishing a record every 20 ms.");

    // Publishing before the cut and on through it: the records answered just
    // after it are the ones the two levels treat differently.
    let client = cluster.client_on(&leader).await?;
    let (tenant, namespace) = (cluster.tenant_id.clone(), cluster.namespace.clone());
    let prefix = level.to_string();
    let publishing = tokio::spawn(async move {
        let mut published = Published::default();
        let publisher = match client.publisher().await {
            Ok(publisher) => publisher,
            Err(err) => {
                published.stopped_by = format!("its publisher did not open: {err:#}");
                return published;
            }
        };
        for index in 1..=100_000u32 {
            let payload = format!("{prefix}-{index:04}");
            let publish = publisher.publish(
                &tenant,
                &namespace,
                STREAM,
                payload.clone().into_bytes(),
                felix_wire::AckMode::PerMessage,
            );
            match tokio::time::timeout(ANSWERED_WITHIN, publish).await {
                Ok(Ok(offset)) => published.acknowledged.push(Record::new(offset, payload)),
                Ok(Err(err)) => {
                    published.stopped_by = format!("{payload} was refused: {err:#}");
                    break;
                }
                Err(_) => {
                    published.stopped_by = format!("{payload} went unanswered");
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        published
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    beat(pace).await;

    step(&format!("{level}: cutting {leader} off from its followers"));
    cluster.partition_node(&leader)?;
    println!("  {leader} is running and reachable by clients. It cannot reach the");
    println!("  other two brokers, and they cannot reach it.");
    let acknowledged = tokio::time::timeout(wait::budget(SETTLES_WITHIN), publishing)
        .await
        .context("the publisher was still being answered long after the cut")?
        .context("the publisher task failed")?
        .acknowledged_some(level)?;
    println!(
        "  The publisher stopped at its first unanswered publish, with {} acknowledged.",
        acknowledged.len()
    );
    beat(pace).await;

    step(&format!("{level}: killing {leader}"));
    cluster.kill_node(&leader)?;
    cluster.heal_partitions()?;
    let elected = cluster
        .promoted_leader(STREAM, &leader, SETTLES_WITHIN)
        .await?;
    println!("  Gone. The two brokers left are a majority, and elected {elected}.");
    // Proof the new leader serves before its log is read back, and the
    // record a whole replay has to reach: it is written after every other.
    let payload = format!("{level}-after-failover");
    let offset = wait::until_some(
        SETTLES_WITHIN,
        "the new leader to take a publish",
        || async {
            cluster
                .publish_via_at(&elected, STREAM, payload.clone().into_bytes())
                .await
                .ok()
        },
    )
    .await?;
    let marker = Record::new(offset, payload);
    beat(pace).await;

    step(&format!("{level}: reading the stream back from {elected}"));
    // A replay on a broker that has just taken over can stop short of its
    // log's end (#3112). One that reaches the marker has read past every
    // acknowledged record, so what it does not hold is gone.
    let held = replay::through(&cluster, &elected, STREAM, &marker, SETTLES_WITHIN).await?;
    let missing = replay::missing(&acknowledged, &held);
    match (missing.first(), missing.last()) {
        (Some(first), Some(last)) => {
            println!(
                "  \x1b[1m{} of {} acknowledged records are gone\x1b[0m: {} to {}.",
                missing.len(),
                acknowledged.len(),
                first.payload,
                last.payload
            );
            println!("  {leader} answered them alone, and they were only ever on its disk.");
        }
        _ => println!(
            "  All {} acknowledged records are here.",
            acknowledged.len()
        ),
    }
    beat(pace).await;
    cluster.shutdown().await;
    Ok(Outcome {
        acknowledged,
        missing,
    })
}

/// What the publisher was told before it stopped, and what stopped it.
#[derive(Default)]
struct Published {
    acknowledged: Vec<Record>,
    stopped_by: String,
}

impl Published {
    /// The acknowledged records, or an error when there are none. A run that
    /// acknowledged nothing has nothing to lose, and would otherwise read as
    /// a stream that kept everything.
    fn acknowledged_some(self, level: &str) -> Result<Vec<Record>> {
        if self.acknowledged.is_empty() {
            bail!(
                "{level}: no publish was acknowledged before the cut, so this run shows nothing ({})",
                self.stopped_by
            );
        }
        Ok(self.acknowledged)
    }
}

#[cfg(test)]
mod tests;
