//! A rolling upgrade, then a rollback of one follower and of one leader, all
//! under publishing and every kind of read.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use felix_client::{Client, ConditionalTrim, StartPosition};
use felix_cluster::Cluster;

use crate::observe::{Answer, ids, page, resume};
use crate::{Build, STREAM, WAIT, leader, released, since, start};

/// How long a single read or publish may take before it counts as stuck.
const STUCK: Duration = Duration::from_secs(20);

/// What the load saw.
#[derive(Default)]
struct Seen {
    /// Payload by the offset its publish was acknowledged at.
    acked: BTreeMap<u64, String>,
    failed_publishes: Vec<String>,
    /// Offset and payload, in the order the long-lived subscription delivered.
    delivered: Vec<(u64, String)>,
    subscription_errors: Vec<String>,
    /// Each direct read.
    probes: Vec<Probe>,
    client_reads: u64,
    client_read_errors: Vec<String>,
    longest_publish: Duration,
    longest_client_read: Duration,
    longest_delivery_gap: Duration,
}

struct Probe {
    at: f64,
    node: String,
    kind: &'static str,
    /// The floor in force when the read was sent.
    floor: u64,
    answer: Answer,
}

struct Load {
    seen: Arc<Mutex<Seen>>,
    stop: Arc<AtomicBool>,
    /// One past the last acknowledged offset.
    tail: Arc<AtomicU64>,
    floor: Arc<AtomicU64>,
    started: Instant,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Load {
    async fn start(cluster: &Cluster, floor: u64) -> Self {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let tail = Arc::new(AtomicU64::new(floor));
        let floor = Arc::new(AtomicU64::new(floor));
        let started = Instant::now();
        let ids = ids(cluster);
        let token = cluster.client_token();
        let seeds = cluster.broker_addrs();
        let client = Arc::new(
            felix_cluster::client::connect_cluster(&seeds, &ids.0, &token)
                .await
                .expect("cluster client"),
        );
        let mut tasks = vec![
            tokio::spawn(publisher(
                client.clone(),
                ids.clone(),
                seen.clone(),
                stop.clone(),
                tail.clone(),
            )),
            tokio::spawn(follower(
                client.clone(),
                ids.clone(),
                floor.load(Ordering::SeqCst),
                seen.clone(),
                stop.clone(),
            )),
            tokio::spawn(history(
                client,
                ids.clone(),
                seen.clone(),
                stop.clone(),
                tail.clone(),
                floor.clone(),
            )),
        ];
        for node in &cluster.nodes {
            tasks.push(tokio::spawn(prober(
                node.node_id.clone(),
                node.client_addr,
                ids.clone(),
                token.clone(),
                seen.clone(),
                stop.clone(),
                tail.clone(),
                floor.clone(),
                started,
            )));
        }
        Self {
            seen,
            stop,
            tail,
            floor,
            started,
            tasks,
        }
    }

    /// Wait until the load has moved on: more acknowledged records, more
    /// deliveries and more reads of every broker.
    async fn progress(&self) {
        let count = |seen: &Seen| (seen.acked.len(), seen.delivered.len(), seen.probes.len());
        let before = count(&self.seen.lock().unwrap());
        let deadline = Instant::now() + WAIT;
        loop {
            let now = count(&self.seen.lock().unwrap());
            if now.0 >= before.0 + 150 && now.1 >= before.1 + 100 && now.2 >= before.2 + 90 {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the load stalled: {before:?} -> {now:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn finish(self) -> Seen {
        // The subscription must reach the last acknowledged record first.
        let last = self.tail.load(Ordering::SeqCst);
        self.stop.store(true, Ordering::SeqCst);
        let deadline = Duration::from_secs(120);
        for task in self.tasks {
            tokio::time::timeout(deadline, task)
                .await
                .expect("a load task is stuck")
                .expect("a load task panicked");
        }
        println!("upgrade: load stopped with tail {last}");
        std::mem::take(&mut *self.seen.lock().unwrap())
    }
}

type Ids = (String, String);

async fn publisher(
    client: Arc<Client>,
    ids: Ids,
    seen: Arc<Mutex<Seen>>,
    stop: Arc<AtomicBool>,
    tail: Arc<AtomicU64>,
) {
    let mut sequence = 0u64;
    while !stop.load(Ordering::SeqCst) {
        let payload = format!("s{sequence}");
        sequence += 1;
        let began = Instant::now();
        // Never re-sent here, so a payload at two offsets was doubled below.
        let answer = tokio::time::timeout(
            STUCK,
            client.publish(
                &ids.0,
                &ids.1,
                STREAM,
                payload.clone().into_bytes(),
                felix_wire::AckMode::PerMessage,
            ),
        )
        .await;
        {
            let mut seen = seen.lock().unwrap();
            seen.longest_publish = seen.longest_publish.max(began.elapsed());
            match answer {
                Ok(Ok(Some(offset))) => {
                    let other = seen.acked.insert(offset, payload.clone());
                    assert_eq!(other, None, "offset {offset} acked twice, then {payload}");
                    tail.fetch_max(offset + 1, Ordering::SeqCst);
                }
                Ok(Ok(None)) => seen
                    .failed_publishes
                    .push(format!("{payload}: acked without an offset")),
                Ok(Err(err)) => seen.failed_publishes.push(format!("{payload}: {err:#}")),
                Err(_) => seen.failed_publishes.push(format!("{payload}: stuck")),
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// One subscription held across the whole run, resuming through the client.
async fn follower(
    client: Arc<Client>,
    ids: Ids,
    from: u64,
    seen: Arc<Mutex<Seen>>,
    stop: Arc<AtomicBool>,
) {
    let mut subscription = client
        .subscribe_from(&ids.0, &ids.1, STREAM, Some(StartPosition::Offset(from)))
        .await
        .expect("subscribe");
    let mut last = Instant::now();
    let mut stopping = None;
    loop {
        if stop.load(Ordering::SeqCst) {
            let since = *stopping.get_or_insert_with(Instant::now);
            let guard = seen.lock().unwrap();
            let caught_up =
                guard.delivered.last().map(|d| d.0) >= guard.acked.keys().next_back().copied();
            if caught_up || since.elapsed() > WAIT {
                return;
            }
        }
        match tokio::time::timeout(Duration::from_secs(1), subscription.next_event()).await {
            Err(_) => {}
            Ok(Ok(Some(event))) => {
                let mut seen = seen.lock().unwrap();
                seen.longest_delivery_gap = seen.longest_delivery_gap.max(last.elapsed());
                last = Instant::now();
                seen.delivered.push((
                    event.offset.unwrap_or(u64::MAX),
                    String::from_utf8_lossy(&event.payload).into_owned(),
                ));
            }
            Ok(Ok(None)) => {
                seen.lock()
                    .unwrap()
                    .subscription_errors
                    .push("the subscription ended".to_string());
                return;
            }
            Ok(Err(err)) => {
                seen.lock()
                    .unwrap()
                    .subscription_errors
                    .push(format!("{err:#}"));
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// History pages through the client, which follows redirects.
async fn history(
    client: Arc<Client>,
    ids: Ids,
    seen: Arc<Mutex<Seen>>,
    stop: Arc<AtomicBool>,
    tail: Arc<AtomicU64>,
    floor: Arc<AtomicU64>,
) {
    while !stop.load(Ordering::SeqCst) {
        let floor = floor.load(Ordering::SeqCst);
        let from = tail.load(Ordering::SeqCst).saturating_sub(40).max(floor);
        let began = Instant::now();
        let answer = tokio::time::timeout(
            STUCK,
            client.read(&ids.0, &ids.1, STREAM, 0, from, None, 64),
        )
        .await;
        {
            let mut seen = seen.lock().unwrap();
            seen.longest_client_read = seen.longest_client_read.max(began.elapsed());
            match answer {
                Ok(Ok(_)) => seen.client_reads += 1,
                Ok(Err(err)) => seen.client_read_errors.push(format!("{err:#}")),
                Err(_) => seen.client_read_errors.push("stuck".to_string()),
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Reads of one broker, redirects not followed: a history page and a resume
/// near the tail, and both below the floor.
#[allow(clippy::too_many_arguments)]
async fn prober(
    node: String,
    addr: SocketAddr,
    ids: Ids,
    token: String,
    seen: Arc<Mutex<Seen>>,
    stop: Arc<AtomicBool>,
    tail: Arc<AtomicU64>,
    floor: Arc<AtomicU64>,
    started: Instant,
) {
    let bound = Duration::from_secs(8);
    let mut connection = None;
    while !stop.load(Ordering::SeqCst) {
        let low = floor.load(Ordering::SeqCst);
        let record = |kind, answer| {
            seen.lock().unwrap().probes.push(Probe {
                at: started.elapsed().as_secs_f64(),
                node: node.clone(),
                kind,
                floor: low,
                answer,
            });
        };
        if connection.is_none() {
            let connect = felix_cluster::client::connect(addr, &ids.0, &token);
            match tokio::time::timeout(Duration::from_secs(1), connect).await {
                Ok(Ok(conn)) => connection = Some(conn),
                _ => {
                    record("history", Answer::Failed("cannot connect".into()));
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
            }
        }
        let conn = connection.as_ref().expect("connected");
        let from = tail.load(Ordering::SeqCst).saturating_sub(40).max(low);
        let answers = [
            ("history", page(&ids, conn, from, bound).await),
            ("resume", resume(&ids, conn, from, bound).await),
            ("below-floor", page(&ids, conn, low - 5, bound).await),
            ("below-floor", resume(&ids, conn, low - 5, bound).await),
        ];
        let broken = answers
            .iter()
            .any(|(_, a)| matches!(a, Answer::Failed(_) | Answer::Silent));
        for (kind, answer) in answers {
            record(kind, answer);
        }
        if broken {
            connection = None;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

struct Roll {
    cluster: Cluster,
    builds: HashMap<String, Build>,
    load: Load,
}

impl Roll {
    /// Stop `node` with SIGTERM and start it again as `build` on the same
    /// ports and data directory.
    async fn swap(&mut self, released: &Path, node: &str, build: Build, what: &str) {
        let before = leader(&self.cluster).await;
        let role = if before == node { "leader" } else { "follower" };
        println!(
            "upgrade: {what} t={} {node} ({role}) -> {}; leader {before} is {}",
            since(self.load.started),
            build.label(),
            self.builds[&before].label()
        );
        let began = Instant::now();
        self.cluster.terminate_node(node).expect("terminate");
        let status = self
            .cluster
            .wait_for_exit(node, Duration::from_secs(60))
            .await
            .expect("exit");
        println!("upgrade:   exited {status} after {}", since(began));
        self.cluster
            .set_node_binary(node, build.binary(released))
            .expect("set binary");
        self.cluster
            .start_node_unready_in_place(node)
            .expect("start");
        self.builds.insert(node.to_string(), build);
        self.cluster
            .await_node_ready(node)
            .await
            .expect("ready again");
        println!("upgrade:   ready after {}", since(began));
        self.cluster
            .wait_for_every_member_level(STREAM, WAIT)
            .await
            .expect("caught up");
        self.cluster
            .await_raft_leaders_placed(WAIT)
            .await
            .expect("leader placed");
        let now = leader(&self.cluster).await;
        println!(
            "upgrade:   level after {}; leader {now} is {}",
            since(began),
            self.builds[&now].label()
        );
        self.load.progress().await;
    }

    /// A resume from the floor on each of `nodes` holds every acknowledged
    /// record once, and they agree. A resume, because a history page is only
    /// served by the leader.
    async fn replicas_hold_everything(&self, nodes: &[String], what: &str) {
        let floor = self.load.floor.load(Ordering::SeqCst);
        let mut first: Option<BTreeMap<u64, String>> = None;
        for node in nodes {
            // Publishing goes on, so only what was acknowledged by now is due.
            let due: BTreeMap<u64, String> = self.load.seen.lock().unwrap().acked.clone();
            let top = due.keys().next_back().copied().unwrap_or(floor);
            let deadline = Instant::now() + WAIT;
            let held = loop {
                match replay(&self.cluster, node, floor, top).await {
                    Ok(held) => break held,
                    Err(why) => {
                        assert!(Instant::now() < deadline, "{what}: {node}: {why}");
                        println!("upgrade:   {node} replay again: {why}");
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            };
            for (offset, payload) in due.range(floor..) {
                assert_eq!(
                    held.get(offset),
                    Some(payload),
                    "{what}: {node} lost or changed offset {offset}"
                );
            }
            if let Some(first) = &first {
                for (offset, payload) in first {
                    assert_eq!(held.get(offset), Some(payload), "{what}: {node} differs");
                }
            }
            println!(
                "upgrade: {what}: {node} ({}) holds all {} acknowledged records from {floor}",
                self.builds[node].label(),
                due.range(floor..).count()
            );
            first = Some(held);
        }
    }
}

/// Everything a resume at `from` on `node` delivers, through offset `top`.
async fn replay(
    cluster: &Cluster,
    node: &str,
    from: u64,
    top: u64,
) -> Result<BTreeMap<u64, String>, String> {
    let (tenant, namespace) = ids(cluster);
    let conn = cluster
        .client_on(node)
        .await
        .map_err(|e| format!("{e:#}"))?;
    let mut subscription = conn
        .subscribe_from(
            &tenant,
            &namespace,
            STREAM,
            Some(StartPosition::Offset(from)),
        )
        .await
        .map_err(|e| Answer::of_error(&e).short())?;
    let mut held = BTreeMap::new();
    while held.keys().next_back().is_none_or(|last| *last < top) {
        let event = match tokio::time::timeout(STUCK, subscription.next_event()).await {
            Ok(Ok(Some(event))) => event,
            other => {
                let why = match other {
                    Err(_) => "nothing came".to_string(),
                    Ok(Err(err)) => format!("{err:#}"),
                    Ok(Ok(_)) => "the subscription ended".to_string(),
                };
                return Err(format!("stopped after {} records: {why}", held.len()));
            }
        };
        let offset = event.offset.ok_or("an event without an offset")?;
        let payload = String::from_utf8_lossy(&event.payload).into_owned();
        assert_eq!(held.insert(offset, payload), None, "{node}: {offset} twice");
    }
    Ok(held)
}

async fn trim_to(cluster: &Cluster, before: u64) {
    let deadline = Instant::now() + WAIT;
    loop {
        let serving = leader(cluster).await;
        let attempt = async {
            let writer = felix_cluster::client::connect(
                cluster.node(&serving).expect("leader").client_addr,
                &cluster.tenant_id,
                &cluster.trimmer_token(),
            )
            .await?;
            let (tenant, namespace) = ids(cluster);
            // A stale tail is answered with the right one.
            let tail = match writer
                .trim_before(&tenant, &namespace, STREAM, 0, before, u64::MAX, None)
                .await?
            {
                ConditionalTrim::Refused { tail } => tail,
                done => return anyhow::Ok(done),
            };
            writer
                .trim_before(&tenant, &namespace, STREAM, 0, before, tail, None)
                .await
        }
        .await;
        if let Ok(ConditionalTrim::Trimmed { oldest, .. }) = attempt {
            assert_eq!(oldest, before);
            return;
        }
        // Under load the tail moves between the two; try again.
        assert!(Instant::now() < deadline, "trim: {attempt:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn report(seen: &Seen) {
    println!(
        "upgrade: acked {} records, {} publishes failed, longest publish {:?}",
        seen.acked.len(),
        seen.failed_publishes.len(),
        seen.longest_publish
    );
    for failure in seen.failed_publishes.iter().take(10) {
        println!("upgrade:   failed publish {failure}");
    }
    println!(
        "upgrade: subscription delivered {}, longest gap {:?}, errors {}",
        seen.delivered.len(),
        seen.longest_delivery_gap,
        seen.subscription_errors.len()
    );
    for error in seen.subscription_errors.iter().take(10) {
        println!("upgrade:   subscription {error}");
    }
    println!(
        "upgrade: client history reads {} ok, {} failed, longest {:?}",
        seen.client_reads,
        seen.client_read_errors.len(),
        seen.longest_client_read
    );
    for error in seen.client_read_errors.iter().take(10) {
        println!("upgrade:   client read {error}");
    }
    // Per broker and kind, how long it went without serving, and with what.
    let mut nodes: Vec<&String> = seen.probes.iter().map(|p| &p.node).collect();
    nodes.sort();
    nodes.dedup();
    for node in nodes {
        for kind in ["history", "resume"] {
            let mut run: Option<(f64, BTreeMap<String, u64>)> = None;
            let probes = seen
                .probes
                .iter()
                .filter(|p| &p.node == node && p.kind == kind);
            for Probe { at, answer, .. } in probes {
                // Only the leader serves a history page, so a follower's
                // redirect for one is not a refusal.
                let redirected = kind == "history" && matches!(answer, Answer::Redirect(_));
                if redirected || matches!(answer, Answer::Served(_)) {
                    if let Some((from, why)) = run.take() {
                        println!(
                            "upgrade: {node} {kind} not served t={from:.2}..{at:.2} ({:.2}s): {why:?}",
                            at - from
                        );
                    }
                } else {
                    let why = run.get_or_insert_with(|| (*at, BTreeMap::new()));
                    *why.1.entry(answer.short()).or_default() += 1;
                }
            }
            if let Some((from, why)) = run {
                println!("upgrade: {node} {kind} not served from t={from:.2} to the end: {why:?}");
            }
        }
    }
    let stale: Vec<&Probe> = seen
        .probes
        .iter()
        .filter(|p| p.answer.below(p.floor))
        .collect();
    println!(
        "upgrade: reads that served below the floor: {}",
        stale.len()
    );
    for probe in stale.iter().take(10) {
        println!(
            "upgrade:   t={:.2} {} {} below {}: {}",
            probe.at,
            probe.node,
            probe.kind,
            probe.floor,
            probe.answer.short()
        );
    }
}

fn check(seen: &Seen, floor: u64) {
    assert!(
        seen.subscription_errors
            .iter()
            .all(|e| !e.contains("ended")),
        "the subscription ended"
    );
    let mut offsets = HashSet::new();
    let mut payloads: HashMap<&str, u64> = HashMap::new();
    let mut previous = None;
    for (offset, payload) in &seen.delivered {
        assert!(offsets.insert(*offset), "offset {offset} delivered twice");
        assert!(previous < Some(*offset), "out of order at {offset}");
        previous = Some(*offset);
        if let Some(first) = payloads.insert(payload, *offset) {
            println!("upgrade: {payload} is in the log twice, at {first} and {offset}");
            assert!(
                !seen.acked.values().any(|p| p == payload),
                "acknowledged record {payload} doubled"
            );
        }
    }
    let delivered: HashMap<u64, &String> = seen.delivered.iter().map(|d| (d.0, &d.1)).collect();
    for (offset, payload) in seen.acked.range(floor..) {
        assert_eq!(
            delivered.get(offset),
            Some(&payload),
            "acknowledged offset {offset} not delivered"
        );
    }
    for Probe {
        at,
        node,
        kind,
        answer,
        ..
    } in &seen.probes
    {
        if let Answer::Redirect(to) = answer {
            assert_ne!(to, node, "t={at:.2} {node} redirected to itself");
        }
        // Every member had the first trim before the load began.
        assert!(
            !answer.below(floor),
            "t={at:.2} {node} {kind} served below the first floor"
        );
        let Answer::Served(records) = answer else {
            continue;
        };
        for (offset, payload) in records {
            if let Some(acked) = seen.acked.get(offset) {
                assert_eq!(acked, payload, "t={at:.2} {node} {kind} at {offset}");
            }
        }
        assert!(
            records.windows(2).all(|w| w[0].0 + 1 == w[1].0),
            "t={at:.2} {node} {kind} served a page with a hole or a repeat"
        );
    }
    assert!(
        !seen.client_read_errors.iter().any(|e| e == "stuck"),
        "a history read was stuck"
    );
}

/// **0.8.0 to the branch one broker at a time, then one broker back.** The
/// order puts a branch follower under a 0.8.0 leader first, then a 0.8.0
/// follower under a branch leader.
#[serial_test::serial]
#[tokio::test]
async fn rolling_upgrade_and_rollback() {
    let Some(released) = released() else { return };
    let cluster = start(&released, [Build::Released; 3], false, &[]).await;
    cluster.run_placement(Duration::from_millis(200));
    let serving = leader(&cluster).await;
    let mut base = None;
    for i in 0..30 {
        let offset = cluster
            .publish_via_at(&serving, STREAM, format!("seed-{i}").into_bytes())
            .await
            .expect("publish")
            .expect("offset");
        base.get_or_insert(offset);
    }
    let floor = base.expect("published") + 10;
    trim_to(&cluster, floor).await;
    cluster
        .wait_for_every_member_level(STREAM, WAIT)
        .await
        .expect("level");

    let followers: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| id != &serving)
        .collect();
    let all = cluster.node_ids();
    let builds = all.iter().map(|id| (id.clone(), Build::Released)).collect();
    let load = Load::start(&cluster, floor).await;
    let mut roll = Roll {
        cluster,
        builds,
        load,
    };
    roll.load.progress().await;
    for node in [&followers[0], &serving, &followers[1]] {
        roll.swap(&released, node, Build::Branch, "upgrade").await;
    }
    roll.replicas_hold_everything(&all, "upgraded").await;

    // A trim written by the upgraded cluster is in the log a rolled-back
    // broker opens.
    let floor = roll.load.tail.load(Ordering::SeqCst).saturating_sub(100);
    trim_to(&roll.cluster, floor).await;
    roll.load.floor.store(floor, Ordering::SeqCst);
    roll.load.progress().await;

    roll.swap(&released, &followers[0], Build::Released, "rollback")
        .await;
    let readable = [serving.clone(), followers[0].clone()];
    roll.replicas_hold_everything(&readable, "follower rolled back")
        .await;
    roll.swap(&released, &followers[0], Build::Branch, "upgrade again")
        .await;
    roll.swap(&released, &serving, Build::Released, "rollback")
        .await;
    let readable = [serving.clone()];
    roll.replicas_hold_everything(&readable, "leader rolled back")
        .await;
    roll.swap(&released, &serving, Build::Branch, "upgrade again")
        .await;
    roll.replicas_hold_everything(&all, "end").await;

    let Roll { cluster, load, .. } = roll;
    let seen = load.finish().await;
    // The first floor: what the long-lived subscription started at.
    let first_floor = base.expect("published") + 10;
    report(&seen);
    check(&seen, first_floor);
    cluster.shutdown().await;
}
