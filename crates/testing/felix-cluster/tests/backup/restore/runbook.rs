//! The runbook's "Taking a backup" and "Restoring a Raft cluster", run from
//! start to finish with its own commands, onto empty data directories.
//!
//! The control plane keeps its metadata, as restore step 1 allows. It is a
//! metadata group, so each broker records its id in `controlplane_group`.
//! The backup is taken while publishes, cache puts and counter adds go on.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use felix_cluster::{CacheSpec, Cluster, ClusterConfig, StreamSpec, broker_binary, built_binary};
use felix_controlplane_service::model::{ShardKey as PlacedKey, ShardKind};
use felix_storage::disk_log::layout::incarnation_dir;
use felix_storage::log::ShardKey;
use felix_wire::AckMode;
use felix_wire::routing::shard_for;
use serial_test::serial;
use tokio::io::{AsyncBufReadExt, BufReader};

use super::copy_live_shard;
use crate::{Manifest, PointShard, now_millis, point_shard};

/// Each stream and its shard count.
const STREAMS: [(&str, u32); 2] = [("orders", 3), ("payments", 1)];
const CACHE: &str = "sessions";
const COUNTER: &str = "hits";
const POINT: &str = "raft-restore";
const MANIFEST: &str = "raft-restore.backup-point.json";
const GROUP_FILE: &str = "controlplane_group";
const KEYS: usize = 10;
/// Added once the point is taken, so the restored counter must not hold it.
const LATE_ADD: i64 = 1_000_000;
/// Acknowledgements each writer collects before the point is taken.
const WARMUP_ACKS: usize = 40;
/// Between two writes of one writer, to keep the logs small.
const PACE: Duration = Duration::from_millis(20);
/// The re-form's default offset gap.
const OFFSET_GAP: u64 = 1 << 40;
const STOPPED_WITHIN: Duration = Duration::from_secs(60);
const REPLICATED_WITHIN: Duration = Duration::from_secs(180);
const COMMAND_WITHIN: Duration = Duration::from_secs(360);
const READ_WITHIN: Duration = Duration::from_secs(60);

/// **The documented restore brings back every record acknowledged before the
/// backup point, at its offset, on every replica, and the cluster takes
/// writes again.**
#[serial]
#[tokio::test(flavor = "multi_thread")]
async fn the_documented_raft_restore_brings_every_acknowledged_record_back() {
    let inherit = std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok();
    let mut backup = back_up(inherit).await;
    restore_the_directories(&mut backup, true).await;

    // Step 4: start every broker.
    let nodes = backup.cluster.node_ids();
    for node in &nodes {
        backup.cluster.start_node_unready(node).expect("start");
    }
    for node in &nodes {
        backup.cluster.await_node_ready(node).await.expect("ready");
    }

    reform_and_verify(&backup).await;
    backup.cluster.shutdown().await;
}

/// **Without `controlplane_group` a restored broker refuses to start, and
/// with the file put back the restore goes through.**
#[serial]
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_without_controlplane_group_is_refused_until_it_is_back() {
    // Never inherited: the refusal is read from the broker's log file.
    let mut backup = back_up(false).await;
    restore_the_directories(&mut backup, false).await;
    let leaders = leaders(&backup.point);
    let cluster = &mut backup.cluster;
    let nodes = cluster.node_ids();
    for node in &nodes {
        cluster.start_node_unready(node).expect("start");
    }
    for node in &leaders {
        let status = cluster
            .wait_for_exit(node, felix_cluster::wait::budget(STOPPED_WITHIN))
            .await
            .expect("a broker with shard data and no group record must not run");
        assert!(!status.success(), "{node}: {status}");
        let broker = cluster.node(node).expect("node");
        let file = broker.storage_dir().join(GROUP_FILE);
        let log =
            std::fs::read_to_string(broker.data_dir.join("broker.log")).expect("the broker's log");
        assert!(
            log.contains("records no control-plane metadata group"),
            "{node} stopped for another reason:\n{log}"
        );
        assert!(
            log.contains(&file.display().to_string()),
            "{node} does not name the missing file:\n{log}"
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
    for node in &nodes {
        cluster.await_node_ready(node).await.expect("ready");
    }

    reform_and_verify(&backup).await;
    backup.cluster.shutdown().await;
}

/// Restore steps 5 to 7, then writes to the restored cluster.
async fn reform_and_verify(backup: &Backup) {
    let Backup {
        cluster,
        scratch,
        point,
        written,
    } = backup;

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
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    every_replica_votes(cluster, scratch.path(), point).await;

    let data = DataPlane::new(cluster, scratch.path());
    for (stream, width) in STREAMS {
        for shard in 0..width {
            let shard = shard.to_string();
            data.run(&[
                "sub", stream, "--shard", &shard, "--from", "earliest", "--format", "offsets",
                "--count", "5",
            ])
            .await;
        }
    }
    for n in 0..KEYS {
        let key = format!("key-{n}");
        let got = data.run(&["cache", "get", CACHE, &key]).await;
        assert_eq!(got.trim_end(), format!("value-{n}"), "{key}");
    }
    cache_holds_what_was_acknowledged(cluster, point, written).await;
    let count: i64 = data
        .run(&["counter", "get", CACHE, COUNTER])
        .await
        .trim()
        .parse()
        .expect("a counter's sum");
    let cut_at = point.taken_at_millis;
    let before = written.adds.iter().filter(|at| **at < cut_at).count();
    assert!(
        (before as i64..=written.adds_tried as i64).contains(&count),
        "the counter reads {count}: {before} adds were acknowledged before the point and \
         {} were sent in all before the late one",
        written.adds_tried
    );

    // And it takes writes again, past the offsets the lost records had.
    for (stream, width) in STREAMS {
        let mut held_payloads = HashSet::new();
        for shard in 0..width {
            let end = point_shard(point, stream, shard).logs.records;
            let (offset, sentinel) = publish_to_shard(cluster, stream, width, shard).await;
            assert!(
                offset >= end + OFFSET_GAP,
                "{stream}/{shard}: {offset} is below the point {end} plus the gap"
            );
            let held = data.sub_until(stream, shard, &sentinel).await;
            assert!(
                held.contains(&(offset, sentinel.clone())),
                "{stream}/{shard}: {sentinel} is not at {offset}"
            );
            let acked: HashMap<&str, u64> = written
                .records
                .iter()
                .filter(|r| r.stream == stream && r.shard == shard)
                .map(|r| (r.payload.as_str(), r.offset))
                .collect();
            let mut here = HashSet::new();
            let mut probes = 0;
            for (at, payload) in &held {
                // The harness's startup record: once, and below the point.
                if payload == "harness-probe" && *at < end {
                    probes += 1;
                    assert!(probes <= 1, "{stream}/{shard}: {payload} is held twice");
                    continue;
                }
                // Written since the restore.
                if *at >= end + OFFSET_GAP && payload != "harness-probe" {
                    continue;
                }
                assert!(*at < end, "{stream}/{shard}: {payload} at {at}, past {end}");
                assert!(
                    written.sent.contains(payload),
                    "{stream}/{shard}: {payload} was never sent"
                );
                if let Some(offset) = acked.get(payload.as_str()) {
                    assert_eq!(at, offset, "{stream}/{shard}: {payload} moved");
                }
                assert!(
                    held_payloads.insert(payload.clone()),
                    "{stream}: {payload} is held twice"
                );
                here.insert((*at, payload.as_str()));
            }
            // Everything acknowledged below the point, before the barrier or
            // during the collection, is in the cut copy.
            for (payload, offset) in acked {
                if offset < end {
                    assert!(
                        here.contains(&(offset, payload)),
                        "{stream}/{shard}: {payload} at {offset} is below the point and gone"
                    );
                }
            }
        }
        for record in written.records.iter().filter(|r| r.stream == stream) {
            assert!(
                record.at_millis >= cut_at || held_payloads.contains(&record.payload),
                "{} was acknowledged before the point and is gone",
                record.payload
            );
        }
    }
    put(cluster, "after-restore", "new").await;
    let got = data.run(&["cache", "get", CACHE, "after-restore"]).await;
    assert_eq!(got.trim_end(), "new");
    let (sum, tries) = add_to_counter(cluster, 1).await;
    assert!(
        (count + 1..=count + tries).contains(&sum),
        "the counter went from {count} to {sum} in {tries} tries"
    );
}

/// Restore step 2's promise: the emptied copies come back and vote, so no
/// shard is left on its one cut copy.
async fn every_replica_votes(cluster: &Cluster, dir: &Path, point: &Manifest) {
    let nodes: BTreeSet<String> = cluster.node_ids().into_iter().collect();
    let control_plane = cluster.control_plane.as_ref().expect("control plane");
    for shard in &point.shards {
        let key = PlacedKey {
            tenant_id: shard.tenant_id.clone(),
            namespace: shard.namespace.clone(),
            stream: shard.name.clone(),
            shard: shard.shard,
            kind: match shard.kind.as_str() {
                "cache" => ShardKind::Cache,
                _ => ShardKind::Stream,
            },
        };
        let what = format!("every broker to vote in {}", shard_names(shard).1);
        felix_cluster::wait::until(REPLICATED_WITHIN, &what, || async {
            let Ok(record) = control_plane.shard_record(&key).await else {
                return false;
            };
            // A report from the re-formed group: until one arrives, the
            // shard counts as fully replicated whatever it runs on.
            record
                .raft
                .voters()
                .is_some_and(|voters| voters.epoch > 0 && voters.members.keys().eq(nodes.iter()))
        })
        .await
        .unwrap_or_else(|err| panic!("{err:#}"));
    }
    let (url, token) = (cluster.control_plane_url(), cluster.operator_token());
    let short = felixctl(
        dir,
        &[
            ("FELIX_CONTROLPLANE_URL", url),
            ("FELIX_CONTROLPLANE_TOKEN", &token),
        ],
        &["placement", "replication"],
    )
    .await;
    assert!(
        short.contains("every shard has its replication factor"),
        "under-replicated:\n{short}"
    );
}

/// Every put acknowledged before the point reads back.
async fn cache_holds_what_was_acknowledged(cluster: &Cluster, point: &Manifest, written: &Written) {
    let node = cluster.node_ids().remove(0);
    let owed = written
        .puts
        .iter()
        .filter(|(_, at)| *at < point.taken_at_millis);
    let client = cluster.client_on(&node).await.expect("connect");
    for (n, _) in owed {
        let key = format!("load-{n}");
        let got = felix_cluster::wait::until_some(READ_WITHIN, "a cache read", || async {
            client
                .cache_get(&cluster.tenant_id, &cluster.namespace, CACHE, &key)
                .await
                .ok()
        })
        .await
        .unwrap_or_else(|err| panic!("get {key}: {err:#}"));
        assert_eq!(
            got.as_deref(),
            Some(n.to_string().as_bytes()),
            "{key} was acknowledged before the point"
        );
    }
}

struct Backup {
    cluster: Cluster,
    /// Holds the manifest at its top and one copy directory per broker.
    scratch: tempfile::TempDir,
    point: Manifest,
    written: Written,
}

/// What the load wrote while the backup was taken.
#[derive(Default)]
struct Written {
    records: Vec<Record>,
    /// Every stream payload sent, acknowledged or not.
    sent: HashSet<String>,
    /// Acknowledged puts of `load-{n}`, with when.
    puts: Vec<(usize, u64)>,
    /// When each counter add was acknowledged.
    adds: Vec<u64>,
    adds_tried: usize,
}

struct Record {
    stream: &'static str,
    shard: u32,
    offset: u64,
    payload: String,
    /// Read after the acknowledgement arrived.
    at_millis: u64,
}

/// Writers that run until stopped. A write is never sent twice, so a failed
/// one is left in doubt and cannot turn into a duplicate.
struct Load {
    stop: Arc<AtomicBool>,
    /// Acknowledgements per writer.
    acks: Vec<Arc<AtomicUsize>>,
    tasks: Vec<tokio::task::JoinHandle<Written>>,
}

impl Load {
    /// A keyed publisher per stream, a cache writer and a counter adder.
    async fn start(cluster: &Cluster) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let nodes = cluster.node_ids();
        let mut load = Self {
            stop: Arc::clone(&stop),
            acks: Vec::new(),
            tasks: Vec::new(),
        };
        for (i, (stream, width)) in STREAMS.into_iter().enumerate() {
            let client = cluster.client_on(&nodes[i]).await.expect("connect");
            let publisher = client.publisher().await.expect("publisher");
            let (tenant, namespace) = (cluster.tenant_id.clone(), cluster.namespace.clone());
            let (stop, acks) = (Arc::clone(&stop), load.counter());
            load.tasks.push(tokio::spawn(async move {
                let _client = client;
                let mut written = Written::default();
                for n in 0.. {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let (key, payload) = (format!("k{n}"), format!("{stream}-{n}"));
                    written.sent.insert(payload.clone());
                    let published = publisher
                        .publish_keyed(
                            &tenant,
                            &namespace,
                            stream,
                            bytes::Bytes::from(key.clone()),
                            payload.clone().into_bytes(),
                            AckMode::PerMessage,
                        )
                        .await;
                    if let Ok(offset) = published {
                        written.records.push(Record {
                            stream,
                            shard: shard_for(width, Some(key.as_bytes())),
                            offset: offset.expect("a durable stream acknowledges with an offset"),
                            payload,
                            at_millis: now_millis(),
                        });
                        acks.fetch_add(1, Ordering::Relaxed);
                    }
                    tokio::time::sleep(PACE).await;
                }
                written
            }));
        }

        let client = cluster.client_on(&nodes[2]).await.expect("connect");
        let (tenant, namespace) = (cluster.tenant_id.clone(), cluster.namespace.clone());
        let (stopped, acks) = (Arc::clone(&stop), load.counter());
        load.tasks.push(tokio::spawn(async move {
            let mut written = Written::default();
            for n in 0.. {
                if stopped.load(Ordering::Relaxed) {
                    break;
                }
                let key = format!("load-{n}");
                let value = bytes::Bytes::from(n.to_string());
                let put = client.cache_put(&tenant, &namespace, CACHE, &key, value, None);
                if put.await.is_ok() {
                    written.puts.push((n, now_millis()));
                    acks.fetch_add(1, Ordering::Relaxed);
                }
                tokio::time::sleep(PACE).await;
            }
            written
        }));

        let client = cluster.client_on(&nodes[0]).await.expect("connect");
        let (tenant, namespace) = (cluster.tenant_id.clone(), cluster.namespace.clone());
        let acks = load.counter();
        load.tasks.push(tokio::spawn(async move {
            let mut written = Written::default();
            while !stop.load(Ordering::Relaxed) {
                written.adds_tried += 1;
                let add = client.counter_add(&tenant, &namespace, CACHE, COUNTER, 1);
                if add.await.is_ok() {
                    written.adds.push(now_millis());
                    acks.fetch_add(1, Ordering::Relaxed);
                }
                tokio::time::sleep(PACE).await;
            }
            written
        }));
        load
    }

    fn counter(&mut self) -> Arc<AtomicUsize> {
        let acks = Arc::new(AtomicUsize::new(0));
        self.acks.push(Arc::clone(&acks));
        acks
    }

    /// Wait until every writer has `more` acknowledgements past its count now.
    async fn advance(&self, more: usize) {
        for acks in &self.acks {
            let target = acks.load(Ordering::Relaxed) + more;
            felix_cluster::wait::until(STOPPED_WITHIN, "the load to keep writing", || async {
                acks.load(Ordering::Relaxed) >= target
            })
            .await
            .expect("every writer keeps being acknowledged");
        }
    }

    async fn stop(self) -> Written {
        self.stop.store(true, Ordering::Relaxed);
        let mut all = Written::default();
        for task in self.tasks {
            let written = task.await.expect("writer");
            all.records.extend(written.records);
            all.sent.extend(written.sent);
            all.puts.extend(written.puts);
            all.adds.extend(written.adds);
            all.adds_tried += written.adds_tried;
        }
        all
    }
}

/// A loaded cluster and its backup, by "Taking a backup" steps 1 to 4, taken
/// while the load runs. Step 5 is the control plane's own volumes, which stay.
async fn back_up(inherit_output: bool) -> Backup {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: STREAMS
            .iter()
            .map(|(name, shards)| StreamSpec::quorum(*name, *shards, 3))
            .collect(),
        caches: vec![CacheSpec::quorum(CACHE, 1, 3)],
        metadata_group: true,
        inherit_output,
        ..Default::default()
    })
    .await
    .expect("start");

    for n in 0..KEYS {
        put(&cluster, &format!("key-{n}"), &format!("value-{n}")).await;
    }
    let load = Load::start(&cluster).await;
    load.advance(WARMUP_ACKS).await;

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
    let shards: u32 = STREAMS.iter().map(|(_, width)| width).sum();
    assert_eq!(point.shards.len(), shards as usize + 1, "{point:?}");

    // Written after the point, so the restore drops them.
    put(&cluster, "key-0", "after-the-point").await;
    add_to_counter(&cluster, LATE_ADD).await;
    load.advance(20).await;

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

    load.advance(20).await;
    let written = load.stop().await;
    let cut_at = point.taken_at_millis;
    for (stream, width) in STREAMS {
        for shard in 0..width {
            let end = point_shard(&point, stream, shard).logs.records;
            let mine = || {
                written
                    .records
                    .iter()
                    .filter(|r| r.stream == stream && r.shard == shard)
            };
            assert!(
                mine().any(|r| r.at_millis < cut_at) && mine().any(|r| r.offset >= end),
                "{stream}/{shard}: the point at {end} did not fall inside the load"
            );
        }
    }
    assert!(written.puts.iter().any(|(_, at)| *at < cut_at));
    assert!(written.adds.iter().any(|at| *at < cut_at));

    Backup {
        cluster,
        scratch,
        point,
        written,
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

/// `felixctl` in `dir` with only `env` set.
fn felixctl_command(dir: &Path, env: &[(&str, &str)], args: &[&str]) -> tokio::process::Command {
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
    command
}

/// Run it once: its stdout, or how it failed.
async fn try_felixctl(
    dir: &Path,
    env: &[(&str, &str)],
    args: &[&str],
    within: Duration,
) -> Result<String, String> {
    let mut command = felixctl_command(dir, env, args);
    let output: Output =
        tokio::time::timeout(felix_cluster::wait::budget(within), command.output())
            .await
            .map_err(|_| format!("felixctl {args:?} did not finish"))?
            .expect("run felixctl");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    eprintln!("$ felixctl {}\n{stdout}", args.join(" "));
    if output.status.success() {
        return Ok(stdout);
    }
    Err(format!(
        "felixctl {args:?}: {}\n{stdout}{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    ))
}

async fn felixctl(dir: &Path, env: &[(&str, &str)], args: &[&str]) -> String {
    try_felixctl(dir, env, args, COMMAND_WITHIN)
        .await
        .unwrap_or_else(|err| panic!("{err}"))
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

    fn env(&self) -> Vec<(&str, &str)> {
        self.env.iter().map(|(k, v)| (*k, v.as_str())).collect()
    }

    /// A read, tried again while a slow runner settles.
    async fn run(&self, args: &[&str]) -> String {
        let deadline = tokio::time::Instant::now() + felix_cluster::wait::budget(READ_WITHIN);
        loop {
            match try_felixctl(&self.dir, &self.env(), args, READ_WITHIN).await {
                Ok(out) => return out,
                Err(err) => assert!(tokio::time::Instant::now() < deadline, "{err}"),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// The shard from its start up to `last`, with offsets, read by
    /// `felixctl sub`.
    async fn sub_until(&self, stream: &str, shard: u32, last: &str) -> Vec<(u64, String)> {
        let shard = shard.to_string();
        let args = [
            "sub", stream, "--shard", &shard, "--from", "earliest", "--format", "offsets",
        ];
        for attempt in 1.. {
            let mut command = felixctl_command(&self.dir, &self.env(), &args);
            let mut child = command
                .stdout(Stdio::piped())
                .spawn()
                .expect("run felixctl sub");
            let mut lines = BufReader::new(child.stdout.take().expect("stdout")).lines();
            let mut held = Vec::new();
            let read = tokio::time::timeout(felix_cluster::wait::budget(READ_WITHIN), async {
                while let Ok(Some(line)) = lines.next_line().await {
                    let mut fields = line.splitn(3, '\t').skip(1);
                    let offset = fields.next().and_then(|field| field.parse().ok());
                    let (Some(offset), Some(payload)) = (offset, fields.next()) else {
                        panic!("not an offsets line: {line:?}");
                    };
                    held.push((offset, payload.to_string()));
                    if payload == last {
                        return true;
                    }
                }
                false
            })
            .await;
            if read == Ok(true) {
                return held;
            }
            assert!(
                attempt < 3,
                "felixctl sub {stream}/{shard} never reached {last}; {} records, the last {:?}",
                held.len(),
                held.last()
            );
        }
        unreachable!()
    }
}

/// Publish to `shard` until acknowledged, and return the offset and the
/// payload that got it. Each try sends another payload, so one that was
/// written without an answer is not mistaken for the acknowledged one.
async fn publish_to_shard(
    cluster: &Cluster,
    stream: &str,
    width: u32,
    shard: u32,
) -> (u64, String) {
    let node = cluster.node_ids().remove(0);
    let key = (0..)
        .map(|n| format!("after-{n}"))
        .find(|key| shard_for(width, Some(key.as_bytes())) == shard)
        .expect("a key for the shard");
    let tries = AtomicUsize::new(0);
    felix_cluster::wait::until_some(STOPPED_WITHIN, "a publish to be acknowledged", || async {
        let client = cluster.client_on(&node).await.ok()?;
        let publisher = client.publisher().await.ok()?;
        let payload = format!(
            "{stream}-{shard}-restored/{}",
            tries.fetch_add(1, Ordering::Relaxed)
        );
        let offset = publisher
            .publish_keyed(
                &cluster.tenant_id,
                &cluster.namespace,
                stream,
                bytes::Bytes::from(key.clone()),
                payload.clone().into_bytes(),
                AckMode::PerMessage,
            )
            .await
            .inspect_err(|err| eprintln!("publish {payload}: {err:#}"))
            .ok()?;
        Some((
            offset.expect("a durable stream acknowledges with an offset"),
            payload,
        ))
    })
    .await
    .unwrap_or_else(|err| panic!("publish to {stream}/{shard}: {err:#}"))
}

/// Add to the counter until a try is acknowledged; the sum and the tries.
/// A try without an answer may have been added all the same.
async fn add_to_counter(cluster: &Cluster, delta: i64) -> (i64, i64) {
    let node = cluster.node_ids().remove(0);
    let tries = AtomicUsize::new(0);
    let sum = felix_cluster::wait::until_some(STOPPED_WITHIN, "a counter add", || async {
        tries.fetch_add(1, Ordering::Relaxed);
        cluster
            .counter_add_via(&node, CACHE, COUNTER, delta)
            .await
            .inspect_err(|err| eprintln!("counter add: {err:#}"))
            .ok()
    })
    .await
    .unwrap_or_else(|err| panic!("counter add: {err:#}"));
    (sum, tries.load(Ordering::Relaxed) as i64)
}

async fn put(cluster: &Cluster, key: &str, value: &str) {
    let node = cluster.node_ids().remove(0);
    felix_cluster::wait::until_some(STOPPED_WITHIN, "a cache put", || async {
        let client = cluster.client_on(&node).await.ok()?;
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
            .ok()
    })
    .await
    .unwrap_or_else(|err| panic!("put {key}: {err:#}"));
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
