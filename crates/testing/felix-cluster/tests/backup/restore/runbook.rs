//! The runbook's "Taking a backup" and "Restoring a Raft cluster", run from
//! start to finish with its own commands, onto empty data directories.
//!
//! The control plane keeps its metadata, as restore step 1 allows. It is a
//! metadata group, so each broker records its id in `controlplane_group`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

use felix_cluster::{CacheSpec, Cluster, ClusterConfig, StreamSpec, broker_binary, built_binary};
use felix_storage::disk_log::layout::incarnation_dir;
use felix_storage::log::ShardKey;
use felix_wire::AckMode;
use serial_test::serial;

use super::copy_live_shard;
use crate::{Manifest, PointShard, point_shard};

const STREAMS: [&str; 2] = ["orders", "payments"];
const CACHE: &str = "sessions";
const POINT: &str = "raft-restore";
const MANIFEST: &str = "raft-restore.backup-point.json";
const GROUP_FILE: &str = "controlplane_group";
const RECORDS: usize = 20;
const KEYS: usize = 10;
/// The re-form's default offset gap.
const OFFSET_GAP: u64 = 1 << 40;
const STOPPED_WITHIN: Duration = Duration::from_secs(60);
const COMMAND_WITHIN: Duration = Duration::from_secs(360);

/// **The documented restore brings back every record acknowledged before the
/// backup point, at its offset, and the cluster takes writes again.**
#[serial]
#[tokio::test(flavor = "multi_thread")]
async fn the_documented_raft_restore_brings_every_acknowledged_record_back() {
    let mut backup = back_up().await;
    restore_the_directories(&mut backup, true).await;
    let Backup {
        cluster,
        scratch,
        point,
        acked,
    } = &mut backup;
    let nodes = cluster.node_ids();

    // Step 4: start every broker.
    for node in &nodes {
        cluster.start_node_unready(node).expect("start");
    }
    for node in &nodes {
        cluster.await_node_ready(node).await.expect("ready");
    }

    // Step 5: plan the re-form from the point.
    let manifest = scratch.path().join(MANIFEST);
    let planned = reform(
        cluster,
        scratch.path(),
        &[
            "plan",
            "--restore-point",
            manifest.to_str().expect("utf8 path"),
        ],
    )
    .await;
    let shards = point.shards.len();
    let id = planned
        .strip_prefix("plan ")
        .and_then(|rest| rest.split_whitespace().next())
        .unwrap_or_else(|| panic!("no plan id in:\n{planned}"))
        .to_string();
    assert!(
        planned.contains(&format!("{shards} to re-form, 0 blocked")),
        "every shard in the point is re-formed:\n{planned}"
    );

    // Step 6: apply it, one command per shard, as the page shows.
    for shard in &point.shards {
        let (name, listed) = shard_names(shard);
        let applied = reform(
            cluster,
            scratch.path(),
            &["apply", &id, "--accept-loss", &name],
        )
        .await;
        assert!(
            applied.lines().any(|line| {
                line.starts_with(&listed) && line.split_whitespace().any(|w| w == "started")
            }),
            "{name} did not start:\n{applied}"
        );
    }

    // Step 7: verify.
    let left_alone = format!("0 to re-form, 0 blocked, {shards} left alone");
    let deadline = tokio::time::Instant::now() + felix_cluster::wait::budget(STOPPED_WITHIN);
    loop {
        let verified = reform(cluster, scratch.path(), &["plan"]).await;
        if verified.contains(&left_alone) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "not every shard is left alone:\n{verified}"
        );
        eprintln!("not every shard is left alone yet:\n{verified}");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }

    let data = DataPlane::new(cluster, scratch.path());
    for (stream, records) in STREAMS.iter().zip(acked.iter()) {
        assert_eq!(&data.sub(stream, records.len()).await, records, "{stream}");
    }
    for n in 0..KEYS {
        let key = format!("key-{n}");
        let got = data.run(&["cache", "get", CACHE, &key]).await;
        assert_eq!(got.trim_end(), format!("value-{n}"), "{key}");
    }

    // And it takes writes again, past the offsets the lost records had.
    for (stream, records) in STREAMS.iter().zip(acked.iter_mut()) {
        let end = point_shard(point, stream, 0).logs.records;
        let payload = format!("{stream}-restored");
        let offset = publish(cluster, stream, &payload).await;
        assert!(
            offset >= end + OFFSET_GAP,
            "{stream}: {offset} is below the point {end} plus the gap"
        );
        records.push((offset, payload));
        assert_eq!(&data.sub(stream, records.len()).await, records, "{stream}");
    }
    backup.cluster.shutdown().await;
}

/// **Without `controlplane_group` a restored broker refuses to start, and
/// with the file put back it starts.**
#[serial]
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_without_controlplane_group_is_refused_until_it_is_back() {
    let mut backup = back_up().await;
    restore_the_directories(&mut backup, false).await;
    let leaders = leaders(&backup.point);
    let cluster = &mut backup.cluster;
    for node in cluster.node_ids() {
        cluster.start_node_unready(&node).expect("start");
    }
    for node in &leaders {
        let status = cluster
            .wait_for_exit(node, felix_cluster::wait::budget(STOPPED_WITHIN))
            .await
            .expect("a broker with shard data and no group record must not run");
        assert!(!status.success(), "{node}: {status}");
        let log = cluster
            .node(node)
            .expect("node")
            .data_dir
            .join("broker.log");
        let log = std::fs::read_to_string(log).expect("the broker's log");
        assert!(
            log.contains("records no control-plane metadata group"),
            "{node} stopped for another reason:\n{log}"
        );
    }

    // The file was all that was missing.
    for node in &leaders {
        let storage = cluster.node(node).expect("node").storage_dir();
        let copy = backup.scratch.path().join(node);
        std::fs::copy(copy.join(GROUP_FILE), storage.join(GROUP_FILE))
            .expect("put back the group file");
        cluster.start_node_unready(node).expect("start");
    }
    for node in &leaders {
        cluster.await_node_ready(node).await.expect("ready");
    }
    backup.cluster.shutdown().await;
}

struct Backup {
    cluster: Cluster,
    /// Holds the manifest at its top and one copy directory per broker.
    scratch: tempfile::TempDir,
    point: Manifest,
    /// Per stream, what was acknowledged before the point.
    acked: Vec<Vec<(u64, String)>>,
}

/// A loaded cluster and its backup, by "Taking a backup" steps 1 to 4. Step 5
/// is the control plane's own volumes, which stay.
async fn back_up() -> Backup {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: STREAMS
            .iter()
            .map(|name| StreamSpec::quorum(*name, 1, 3))
            .collect(),
        caches: vec![CacheSpec::quorum(CACHE, 1, 3)],
        metadata_group: true,
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start");

    let mut acked = Vec::new();
    for stream in STREAMS {
        let mut records = Vec::new();
        for n in 0..RECORDS {
            let payload = format!("{stream}-{n}");
            records.push((publish(&cluster, stream, &payload).await, payload));
        }
        acked.push(records);
    }
    for n in 0..KEYS {
        put(&cluster, &format!("key-{n}"), &format!("value-{n}")).await;
    }

    // Step 1: take the point.
    let scratch = tempfile::tempdir().expect("tempdir");
    let token = cluster.admin_token();
    let brokers: Vec<String> = cluster
        .nodes
        .iter()
        .map(|node| format!("{}=http://{}", node.node_id, node.metrics_addr))
        .collect();
    let mut args = vec!["backup-point", POINT];
    for broker in &brokers {
        args.extend(["--broker", broker]);
    }
    let url = cluster.control_plane_url();
    felixctl(
        scratch.path(),
        &[
            ("FELIX_CONTROLPLANE_URL", url),
            ("FELIX_CONTROLPLANE_TOKEN", &token),
        ],
        &args,
    )
    .await;
    let point: Manifest = serde_json::from_slice(
        &std::fs::read(scratch.path().join(MANIFEST)).expect("the manifest"),
    )
    .expect("parse the manifest");
    assert_eq!(point.shards.len(), STREAMS.len() + 1, "{point:?}");

    // Acknowledged after the point, so the restore drops them.
    for stream in STREAMS {
        publish(&cluster, stream, &format!("{stream}-after-the-point")).await;
    }
    put(&cluster, "key-0", "after-the-point").await;

    // Step 2: copy each leader's shard directories, caches first, and its
    // `controlplane_group`, while it runs.
    let mut shards: Vec<&PointShard> = point.shards.iter().collect();
    shards.sort_by_key(|shard| shard.kind != "cache");
    for shard in shards {
        let live = cluster.node(&shard.leader).expect("leader").storage_dir();
        copy_live_shard(
            &dir_of(&live, shard),
            &dir_of(&scratch.path().join(&shard.leader), shard),
        );
    }
    for leader in leaders(&point) {
        let status = Command::new("sh")
            .args([
                "-c",
                r#"cp -p "$root/controlplane_group" "$backup/controlplane_group""#,
            ])
            .env("root", cluster.node(&leader).expect("leader").storage_dir())
            .env("backup", scratch.path().join(&leader))
            .status()
            .expect("run cp");
        assert!(status.success(), "copy {GROUP_FILE} from {leader}");
    }

    // Step 3 stores the manifest with the copies; step 4 checks them.
    for leader in leaders(&point) {
        let copy = scratch.path().join(&leader);
        let checked = felixctl(
            scratch.path(),
            &[],
            &[
                "data",
                "restore-point",
                "--check",
                copy.to_str().expect("utf8 path"),
                "--point",
                MANIFEST,
                "--node",
                &leader,
            ],
        )
        .await;
        assert!(checked.contains("can be restored to point"), "{checked}");
    }

    Backup {
        cluster,
        scratch,
        point,
        acked,
    }
}

/// Restore steps 1 to 3: stop every broker, put the leaders' copies on empty
/// directories and cut them to the point.
async fn restore_the_directories(backup: &mut Backup, with_group_file: bool) {
    let Backup {
        cluster,
        scratch,
        point,
        ..
    } = backup;
    let nodes = cluster.node_ids();
    for node in &nodes {
        cluster.terminate_node(node).expect("stop");
    }
    for node in &nodes {
        cluster
            .wait_for_exit(node, felix_cluster::wait::budget(STOPPED_WITHIN))
            .await
            .expect("stopped");
    }

    for node in &nodes {
        let storage = cluster.node(node).expect("node").storage_dir();
        // The old directory is kept until the restore is verified.
        let old = storage.with_extension("old");
        std::fs::rename(&storage, old).expect("keep the old directory");
        std::fs::create_dir(&storage).expect("an empty directory");
        let copy = scratch.path().join(node);
        for shard in point.shards.iter().filter(|shard| &shard.leader == node) {
            let to = dir_of(&storage, shard);
            std::fs::create_dir_all(to.parent().expect("parent")).expect("create");
            let status = Command::new("cp")
                .arg("-Rp")
                .arg(dir_of(&copy, shard))
                .arg(&to)
                .status()
                .expect("run cp");
            assert!(status.success(), "put back {}", to.display());
        }
        if with_group_file && leaders(point).contains(node) {
            std::fs::copy(copy.join(GROUP_FILE), storage.join(GROUP_FILE))
                .expect("put back the group file");
        }
    }

    for leader in leaders(point) {
        let storage = cluster.node(&leader).expect("node").storage_dir();
        let cut = felixctl(
            scratch.path(),
            &[(
                "FELIX_DURABLE_STORAGE_DIR",
                storage.to_str().expect("utf8 path"),
            )],
            &[
                "data",
                "restore-point",
                "--point",
                MANIFEST,
                "--node",
                &leader,
            ],
        )
        .await;
        assert!(cut.contains("logs to point"), "{cut}");
    }
}

/// Run `felixctl` in `dir` with only `env` set, and return its stdout.
async fn felixctl(dir: &Path, env: &[(&str, &str)], args: &[&str]) -> String {
    let exe = built_binary("felixctl")
        .unwrap_or_else(|err| panic!("{err}; build it with `cargo build -p felixctl`"));
    let mut command = tokio::process::Command::new(exe);
    command
        .args(args)
        .current_dir(dir)
        .env_clear()
        .env("HOME", dir)
        .env("FELIX_CLI_CONFIG", dir.join("config.toml"))
        .env("FELIX_BROKER_BIN", broker_binary().expect("felix-broker"))
        .envs(env.iter().copied())
        .kill_on_drop(true);
    let output: Output = tokio::time::timeout(
        felix_cluster::wait::budget(COMMAND_WITHIN),
        command.output(),
    )
    .await
    .unwrap_or_else(|_| panic!("felixctl {args:?} did not finish"))
    .expect("run felixctl");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    eprintln!("$ felixctl {}\n{stdout}", args.join(" "));
    assert!(
        output.status.success(),
        "felixctl {args:?}: {}\n{stdout}{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
}

/// `felixctl raft reform ARGS`. Planning needs `node.manage:cluster:*`.
async fn reform(cluster: &Cluster, dir: &Path, args: &[&str]) -> String {
    let (url, token) = (cluster.control_plane_url(), cluster.operator_token());
    let words: Vec<&str> = ["raft", "reform"].iter().chain(args).copied().collect();
    felixctl(
        dir,
        &[
            ("FELIX_CONTROLPLANE_URL", url),
            ("FELIX_CONTROLPLANE_TOKEN", &token),
        ],
        &words,
    )
    .await
}

/// `felixctl` against the brokers, as a client.
struct DataPlane {
    dir: PathBuf,
    env: Vec<(&'static str, String)>,
}

impl DataPlane {
    fn new(cluster: &Cluster, dir: &Path) -> Self {
        let brokers: Vec<String> = cluster
            .nodes
            .iter()
            .map(|node| node.client_addr.to_string())
            .collect();
        // Each broker signs its own certificate, anew at every start.
        let bundle: String = cluster
            .nodes
            .iter()
            .map(|node| {
                std::fs::read_to_string(node.client_certificate()).expect("a broker certificate")
            })
            .collect();
        let ca = dir.join("brokers.pem");
        std::fs::write(&ca, bundle).expect("write the bundle");
        Self {
            dir: dir.to_path_buf(),
            env: vec![
                ("FELIX_BROKERS", brokers.join(",")),
                ("FELIX_CA_FILE", ca.to_str().expect("utf8 path").to_string()),
                ("FELIX_AUTH_TENANT", cluster.tenant_id.clone()),
                ("FELIX_NAMESPACE", cluster.namespace.clone()),
                ("FELIX_AUTH_TOKEN", cluster.client_token()),
            ],
        }
    }

    async fn run(&self, args: &[&str]) -> String {
        let env: Vec<(&str, &str)> = self.env.iter().map(|(k, v)| (*k, v.as_str())).collect();
        felixctl(&self.dir, &env, args).await
    }

    /// The first `count` records of the stream's shard, with their offsets.
    async fn sub(&self, stream: &str, count: usize) -> Vec<(u64, String)> {
        let count = count.to_string();
        let out = self
            .run(&[
                "sub", stream, "--shard", "0", "--from", "earliest", "--format", "offsets",
                "--count", &count,
            ])
            .await;
        out.lines()
            .map(|line| {
                let mut fields = line.splitn(3, '\t').skip(1);
                let offset = fields.next().and_then(|field| field.parse().ok());
                let (Some(offset), Some(payload)) = (offset, fields.next()) else {
                    panic!("not an offsets line: {line:?}");
                };
                (offset, payload.to_string())
            })
            .collect()
    }
}

/// Publish until acknowledged and return the offset. A shard between leaders
/// refuses for a moment.
async fn publish(cluster: &Cluster, stream: &str, payload: &str) -> u64 {
    let node = cluster.node_ids().remove(0);
    felix_cluster::wait::until_some(STOPPED_WITHIN, "a publish to be acknowledged", || async {
        let client = cluster.client_on(&node).await.ok()?;
        let publisher = client.publisher().await.ok()?;
        publisher
            .publish(
                &cluster.tenant_id,
                &cluster.namespace,
                stream,
                payload.as_bytes().to_vec(),
                AckMode::PerMessage,
            )
            .await
            .inspect_err(|err| eprintln!("publish {payload}: {err:#}"))
            .ok()
    })
    .await
    .unwrap_or_else(|err| panic!("publish {payload}: {err:#}"))
    .expect("a durable stream acknowledges with an offset")
}

async fn put(cluster: &Cluster, key: &str, value: &str) {
    let node = cluster.node_ids().remove(0);
    let client = cluster.client_on(&node).await.expect("connect");
    client
        .cache_put(
            &cluster.tenant_id,
            &cluster.namespace,
            CACHE,
            key,
            bytes::Bytes::from(value.to_string()),
            None,
        )
        .await
        .expect("cache put");
}

fn leaders(point: &Manifest) -> BTreeSet<String> {
    point.shards.iter().map(|s| s.leader.clone()).collect()
}

/// Where `shard` lives under a data directory, or a copy of one.
fn dir_of(root: &Path, shard: &PointShard) -> PathBuf {
    let root = match shard.kind.as_str() {
        "cache" => root.join("caches"),
        _ => root.to_path_buf(),
    };
    let key = ShardKey {
        tenant: shard.tenant_id.clone(),
        namespace: shard.namespace.clone(),
        stream: shard.name.clone(),
        shard: shard.shard,
    };
    incarnation_dir(&root, &key, shard.incarnation)
}

/// `shard` as `--accept-loss` takes it, and as the apply table lists it.
fn shard_names(shard: &PointShard) -> (String, String) {
    let name = format!(
        "{}/{}/{}/{}",
        shard.tenant_id, shard.namespace, shard.name, shard.shard
    );
    match shard.kind.as_str() {
        "cache" => (format!("cache:{name}"), format!("{name} (cache)")),
        _ => (name.clone(), name),
    }
}
