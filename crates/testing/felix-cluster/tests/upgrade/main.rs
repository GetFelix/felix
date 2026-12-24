//! A cluster of released 0.8.0 brokers and brokers built from this tree.
//!
//! Every test here returns at once unless `FELIX_UPGRADE_OLD_BROKER` names a
//! released 0.8.0 `felix-broker`. `.github/workflows/upgrade-080.yml` runs
//! them; they need Linux, where the link proxy can tell the brokers apart.
//!
//! Lines starting `upgrade:` are the observations. The assertions cover what
//! must hold; what a 0.8.0 follower does is printed, not asserted.

mod observe;
mod pairings;
mod roll;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use felix_cluster::{Cluster, ClusterConfig, StreamSpec, broker_binary};

pub(crate) const STREAM: &str = "orders";
pub(crate) const WAIT: Duration = Duration::from_secs(90);

/// Which build a broker runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Build {
    Released,
    Branch,
}

impl Build {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Released => "0.8.0",
            Self::Branch => "branch",
        }
    }

    pub(crate) fn binary(self, released: &std::path::Path) -> Option<PathBuf> {
        match self {
            Self::Released => Some(released.to_path_buf()),
            Self::Branch => None,
        }
    }
}

/// The released broker, or `None` with a note that the test did nothing.
pub(crate) fn released() -> Option<PathBuf> {
    let path = std::env::var_os("FELIX_UPGRADE_OLD_BROKER").map(PathBuf::from);
    match &path {
        Some(path) => {
            assert!(path.is_file(), "no broker at {}", path.display());
            let built = broker_binary().expect("the branch's broker is built");
            println!(
                "upgrade: 0.8.0 = {}, branch = {}",
                path.display(),
                built.display()
            );
        }
        None => println!("upgrade: skipped, FELIX_UPGRADE_OLD_BROKER is not set"),
    }
    path
}

/// Three brokers, `builds[i]` at index `i`, and one `Quorum` stream at RF 3.
pub(crate) async fn start(
    released: &std::path::Path,
    builds: [Build; 3],
    proxy_links: bool,
    extra_env: &[(&str, &str)],
) -> Cluster {
    let mut env = vec![
        // Retention passes are what purge a Raft log below its floor.
        ("FELIX_DURABLE_RETENTION_INTERVAL_SECONDS", "1"),
        (
            "RUST_LOG",
            "info,felix_broker_service::shards::raft::retention=debug",
        ),
    ];
    env.extend_from_slice(extra_env);
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::quorum(STREAM, 1, 3)],
        node_binaries: builds.iter().map(|b| b.binary(released)).collect(),
        proxy_links,
        broker_env: env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        ..Default::default()
    })
    .await
    .expect("start cluster");
    cluster
        .finalize_fleet_features(&["head_trim", "raft_stream_purge"], WAIT)
        .await
        .expect("finalize head_trim and raft_stream_purge");
    let enabled = cluster
        .fleet_features_enabled("broker-0")
        .await
        .expect("fleet features");
    println!("upgrade: fleet features {enabled:?}");
    for node in &cluster.nodes {
        // What is running, not what was asked for.
        let exe = node
            .pid()
            .and_then(|pid| std::fs::read_link(format!("/proc/{pid}/exe")).ok());
        println!("upgrade: {} runs {:?}", node.node_id, exe);
    }
    cluster
}

pub(crate) async fn leader(cluster: &Cluster) -> String {
    cluster
        .serving_leader(STREAM, WAIT)
        .await
        .expect("a serving leader")
}

pub(crate) fn since(start: Instant) -> String {
    format!("{:.3}s", start.elapsed().as_secs_f64())
}
