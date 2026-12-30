//! `felixctl ui` against a real three-node cluster: session, overview,
//! publish + read, live SSE stream tail, versioned cache + CAS, counters,
//! gap-free SSE cache watch, consumer groups, and CSRF enforcement.

use std::process::Stdio;
use std::time::Duration;

use felix_cluster::{CacheSpec, Cluster, ClusterConfig, StreamSpec};
use serial_test::serial;
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::Env;

async fn spawn_ui(
    env: &Env,
    cluster: &Cluster,
    broker_token: &str,
    cp_token: Option<&str>,
) -> (tokio::process::Child, String) {
    let mut args = vec![
        "--json".to_string(),
        "ui".to_string(),
        "--bind".to_string(),
        "127.0.0.1:0".to_string(),
    ];
    for node in &cluster.nodes {
        args.push("--broker-metrics".to_string());
        args.push(format!("{}=http://{}", node.node_id, node.metrics_addr));
    }
    let mut flags = env.flags(cluster);
    if let Some(pos) = flags.iter().position(|f| f == "--token") {
        flags[pos + 1] = broker_token.to_string();
    }
    if let Some(cp) = cp_token
        && let Some(pos) = flags.iter().position(|f| f == "--controlplane-token")
    {
        flags[pos + 1] = cp.to_string();
    }
    args.extend(flags);
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_felixctl"));
    cmd.args(&args)
        .env_clear()
        .env("HOME", env.dir.path())
        .env("FELIX_CLI_CONFIG", env.config())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Ok(profile) = std::env::var("LLVM_PROFILE_FILE") {
        cmd.env("LLVM_PROFILE_FILE", profile);
    }
    let mut child = cmd.spawn().expect("spawn felixctl ui");

    let stdout = child.stdout.take().expect("piped stdout");
    let mut lines = BufReader::new(stdout).lines();
    let startup_line = tokio::time::timeout(Duration::from_secs(15), lines.next_line())
        .await
        .expect("ui prints bound url in time")
        .expect("read line")
        .expect("startup json line");
    let startup: serde_json::Value =
        serde_json::from_str(&startup_line).expect("startup output is JSON");
    let base = startup["url"].as_str().expect("url field").to_string();
    (child, base)
}

async fn stop_ui(mut child: tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        let _ = std::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status();
        if tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .is_ok()
        {
            return;
        }
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

#[tokio::test]
#[serial]
async fn mission_control_ui_end_to_end_against_real_cluster() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::quorum("orders", 2, 3)],
        caches: vec![CacheSpec::quorum("config", 1, 3)],
        ..Default::default()
    })
    .await
    .expect("start cluster");
    let env = Env::new(&cluster);
    let http = reqwest::Client::new();

    // Part A: Client token (stream publish/subscribe + cache read/write).
    let client_token = cluster.client_token();
    let (client_ui, base) = spawn_ui(&env, &cluster, &client_token, None).await;

    // 1. Session metadata is present and never leaks broker or admin tokens.
    let session_text = http
        .get(format!("{base}/api/session"))
        .send()
        .await
        .expect("get session")
        .text()
        .await
        .unwrap();
    assert!(!session_text.contains(&client_token));
    assert!(!session_text.contains(&cluster.admin_token()));
    let session: serde_json::Value = serde_json::from_str(&session_text).unwrap();
    assert_eq!(session["tenant"], cluster.tenant_id);
    assert_eq!(session["has_controlplane"], true);

    // 2. Overview sees all 3 brokers, orders stream, config cache, and shard assignments.
    let overview: serde_json::Value = http
        .get(format!(
            "{base}/api/overview?namespace={}",
            cluster.namespace
        ))
        .send()
        .await
        .expect("get overview")
        .json()
        .await
        .unwrap();
    assert_eq!(overview["nodes"].as_array().unwrap().len(), 3, "{overview}");
    assert!(
        overview["streams"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["stream"] == "orders"),
        "{overview}"
    );
    assert!(
        overview["caches"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["cache"] == "config"),
        "{overview}"
    );

    // 3. CSRF guard refuses publish without X-Felix-UI header.
    let refused = http
        .post(format!(
            "{base}/api/streams/{}/orders/publish",
            cluster.namespace
        ))
        .json(&serde_json::json!({ "payload": "blocked" }))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), reqwest::StatusCode::FORBIDDEN);

    // 4. Publish with X-Felix-UI header and read it back via bounded read.
    let pub_res: serde_json::Value = http
        .post(format!(
            "{base}/api/streams/{}/orders/publish",
            cluster.namespace
        ))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({
            "payload": "{\"order\":42,\"status\":\"placed\"}",
            "encoding": "utf8"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let offset = pub_res["offset"].as_u64().expect("durable publish offset");

    let page: serde_json::Value = http
        .get(format!(
            "{base}/api/streams/{}/orders/read?shard=0&from={offset}&limit=10",
            cluster.namespace
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let records = page["records"].as_array().unwrap();
    assert_eq!(records.len(), 1, "{page}");
    assert_eq!(records[0]["offset"], offset);
    assert_eq!(
        records[0]["payload_utf8"],
        "{\"order\":42,\"status\":\"placed\"}"
    );

    // 5. Live SSE stream tail delivers the existing record from earliest.
    let mut sse_res = http
        .get(format!(
            "{base}/api/streams/{}/orders/tail?shard=0&from=earliest",
            cluster.namespace
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_res.status(), reqwest::StatusCode::OK);
    let mut sse_buf = String::new();
    let found_record = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(chunk) = sse_res.chunk().await.unwrap() {
            sse_buf.push_str(&String::from_utf8_lossy(&chunk));
            if sse_buf.contains("event: record") && sse_buf.contains("placed") {
                return true;
            }
        }
        false
    })
    .await
    .expect("SSE record arrives in time");
    assert!(found_record, "SSE stream did not yield record:\n{sse_buf}");
    drop(sse_res);

    // 6. Cache versioned put/get + CAS conflict check + counter add.
    let put1: serde_json::Value = http
        .put(format!(
            "{base}/api/caches/{}/config/key?key=feature/dark",
            cluster.namespace
        ))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({ "value": "on", "if_absent": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(put1["applied"], true, "{put1}");

    let conflict: serde_json::Value = http
        .put(format!(
            "{base}/api/caches/{}/config/key?key=feature/dark",
            cluster.namespace
        ))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({ "value": "off", "if_absent": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(conflict["applied"], false, "{conflict}");

    let got: serde_json::Value = http
        .get(format!(
            "{base}/api/caches/{}/config/key?key=feature/dark",
            cluster.namespace
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(got["found"], true, "{got}");
    assert_eq!(got["value_utf8"], "on", "{got}");

    let ctr: serde_json::Value = http
        .post(format!(
            "{base}/api/caches/{}/config/counter?key=requests",
            cluster.namespace
        ))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({ "delta": 7 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ctr["value"], 7, "{ctr}");

    // 7. Live SSE retained cache watch receives current key state.
    let mut watch_res = http
        .get(format!(
            "{base}/api/caches/{}/config/watch?prefix=feature/&retained=true",
            cluster.namespace
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(watch_res.status(), reqwest::StatusCode::OK);
    let mut watch_buf = String::new();
    let found_watch = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(chunk) = watch_res.chunk().await.unwrap() {
            watch_buf.push_str(&String::from_utf8_lossy(&chunk));
            if watch_buf.contains("event: change") && watch_buf.contains("feature/dark") {
                return true;
            }
        }
        false
    })
    .await
    .expect("SSE cache watch delivers retained key");
    assert!(found_watch, "watch output:\n{watch_buf}");
    drop(watch_res);

    // 8. Real broker RBAC is enforced: client_token cannot manage consumer groups.
    let forbidden_grp = http
        .post(format!(
            "{base}/api/groups/{}/orders/billing/create",
            cluster.namespace
        ))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({ "from": "earliest" }))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden_grp.status(), reqwest::StatusCode::FORBIDDEN);

    // 9. Activity strip captured both successful and refused actions.
    let activity: serde_json::Value = http
        .get(format!("{base}/api/activity"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let entries = activity["entries"].as_array().unwrap();
    assert!(entries.len() >= 4, "{activity}");
    assert!(entries.iter().any(|e| e["outcome"] == "ok"), "{activity}");
    assert!(
        entries.iter().any(|e| e["outcome"] == "refused"),
        "{activity}"
    );

    // 10. Built-in live metrics scraper collects Prometheus telemetry from all 3 brokers.
    let metrics_snap: serde_json::Value = http
        .get(format!("{base}/api/metrics/snapshot"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let scraped_brokers = metrics_snap["brokers"].as_array().unwrap();
    assert_eq!(scraped_brokers.len(), 3, "{metrics_snap}");
    assert!(
        scraped_brokers.iter().all(|b| b["ok"] == true),
        "all 3 brokers should scrape cleanly: {metrics_snap}"
    );
    assert_eq!(metrics_snap["latest"]["brokers_up"], 3, "{metrics_snap}");

    let mut metrics_sse = http
        .get(format!("{base}/api/metrics/stream"))
        .send()
        .await
        .unwrap();
    assert_eq!(metrics_sse.status(), reqwest::StatusCode::OK);
    let mut metrics_buf = String::new();
    let got_metrics_snap = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(chunk) = metrics_sse.chunk().await.unwrap() {
            metrics_buf.push_str(&String::from_utf8_lossy(&chunk));
            if metrics_buf.contains("event: snapshot") && metrics_buf.contains("brokers_up") {
                return true;
            }
        }
        false
    })
    .await
    .expect("metrics SSE sends initial snapshot");
    assert!(got_metrics_snap, "metrics SSE output:\n{metrics_buf}");
    drop(metrics_sse);

    // 11. Interactive benchmark runner executes a real felix-loadgen latency run and records results.
    let bench_refused = http
        .post(format!("{base}/api/bench/start"))
        .json(&serde_json::json!({ "scenario": "latency", "target": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bench_refused.status(), reqwest::StatusCode::FORBIDDEN);

    let bench_start = http
        .post(format!("{base}/api/bench/start"))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({
            "scenario": "latency",
            "namespace": cluster.namespace,
            "target": "orders",
            "total": 100,
            "warmup": 20,
            "payload_bytes": 128
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bench_start.status(), reqwest::StatusCode::ACCEPTED);
    let started_run: serde_json::Value = bench_start.json().await.unwrap();
    let run_id = started_run["id"].as_u64().expect("run id");

    let finished_run = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let st: serde_json::Value = http
                .get(format!("{base}/api/bench"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(found) = st["history"]
                .as_array()
                .and_then(|arr| arr.iter().find(|r| r["id"] == run_id))
            {
                return found.clone();
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("benchmark run finishes in time");
    assert_eq!(finished_run["status"], "completed", "{finished_run}");
    let summary = finished_run["summary"].as_array().unwrap();
    assert!(summary.len() >= 2, "{finished_run}");
    assert!(
        summary[0]["rate"].as_f64().unwrap_or(0.0) > 0.0,
        "{finished_run}"
    );
    assert!(summary[0]["p50_us"].is_u64(), "{finished_run}");
    assert!(summary[1]["p99_us"].is_u64(), "{finished_run}");
    // Part B: Group operator token manages consumer groups; client token describes them.
    let (group_ui, group_base) =
        spawn_ui(&env, &cluster, &cluster.group_operator_token(), None).await;
    let create_grp = http
        .post(format!(
            "{group_base}/api/groups/{}/orders/billing/create",
            cluster.namespace
        ))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({ "from": "earliest" }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_grp.status(), reqwest::StatusCode::OK);

    let grp: serde_json::Value = http
        .get(format!(
            "{base}/api/groups/{}/orders/billing",
            cluster.namespace
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(grp["shards"].as_array().unwrap().len(), 2, "{grp}");

    let seek_grp = http
        .post(format!(
            "{group_base}/api/groups/{}/orders/billing/seek",
            cluster.namespace
        ))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({ "from": "latest" }))
        .send()
        .await
        .unwrap();
    assert_eq!(seek_grp.status(), reqwest::StatusCode::OK);

    // Non-operator control-plane token cannot pause placement (real RBAC 403).
    let pause_refused = http
        .post(format!("{base}/api/placement/pause"))
        .header("X-Felix-UI", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(pause_refused.status(), reqwest::StatusCode::FORBIDDEN);

    // Additional read/delete endpoints for full route coverage.
    let counter_val: serde_json::Value = http
        .get(format!(
            "{base}/api/caches/{}/config/counter?key=requests",
            cluster.namespace
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(counter_val["value"], 7, "{counter_val}");

    let del_res = http
        .delete(format!(
            "{base}/api/caches/{}/config/key?key=feature/dark",
            cluster.namespace
        ))
        .header("X-Felix-UI", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(del_res.status(), reqwest::StatusCode::OK);

    let oft_res = http
        .get(format!(
            "{base}/api/streams/{}/orders/offset-for-time?shard=0&at_ms=0",
            cluster.namespace
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(oft_res.status(), reqwest::StatusCode::OK);

    stop_ui(client_ui).await;
    stop_ui(group_ui).await;

    // Part C: Inspector token reads multi-broker Raft shard state and live subscriptions.
    let (inspect_ui, inspect_base) =
        spawn_ui(&env, &cluster, &cluster.inspector_token(), None).await;
    let shard_res = http
        .get(format!(
            "{inspect_base}/api/inspect/shard?kind=stream&namespace={}&name=orders&shard=0",
            cluster.namespace
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(shard_res.status(), reqwest::StatusCode::OK);
    let shard_report: serde_json::Value = shard_res.json().await.unwrap();
    let reports = shard_report["reports"].as_array().unwrap();
    assert_eq!(reports.len(), 1, "{shard_report}");
    assert_eq!(reports[0]["leader"]["serving"], true, "{shard_report}");
    assert_eq!(
        reports[0]["replicas"].as_array().unwrap().len(),
        2,
        "{shard_report}"
    );
    assert!(
        reports[0]["unreachable"].as_array().unwrap().is_empty(),
        "{shard_report}"
    );

    let subs_res = http
        .get(format!(
            "{inspect_base}/api/inspect/subs?namespace={}",
            cluster.namespace
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(subs_res.status(), reqwest::StatusCode::OK);
    stop_ui(inspect_ui).await;

    // Part D: Operator token views placement, toggles pause/resume, previews a shard move,
    // and drains a broker.
    let op_token = cluster.operator_token();
    let (op_ui, op_base) = spawn_ui(&env, &cluster, &client_token, Some(&op_token)).await;

    let pl: serde_json::Value = http
        .get(format!("{op_base}/api/placement"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pl["paused"], false, "{pl}");
    assert!(
        pl["under_replicated"].as_array().unwrap().is_empty(),
        "{pl}"
    );

    let paused_res = http
        .post(format!("{op_base}/api/placement/pause"))
        .header("X-Felix-UI", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(paused_res.status(), reqwest::StatusCode::OK);
    let pl_paused: serde_json::Value = http
        .get(format!("{op_base}/api/placement"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pl_paused["paused"], true, "{pl_paused}");

    // Dry-run shard move of orders#0 to a non-leader broker.
    let leader0 = reports[0]["leader"]["node_id"]
        .as_str()
        .unwrap()
        .to_string();
    let dest = ["broker-0", "broker-1", "broker-2"]
        .into_iter()
        .find(|n| *n != leader0)
        .unwrap();
    let dry_move = http
        .post(format!("{op_base}/api/shard-moves"))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({
            "namespace": cluster.namespace,
            "name": "orders",
            "shard": 0,
            "kind": "stream",
            "destination": dest,
            "dry_run": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(dry_move.status(), reqwest::StatusCode::OK);
    let dry_json: serde_json::Value = dry_move.json().await.unwrap();
    assert_eq!(dry_json["dry_run"], true, "{dry_json}");

    let resumed_res = http
        .post(format!("{op_base}/api/placement/resume"))
        .header("X-Felix-UI", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(resumed_res.status(), reqwest::StatusCode::OK);

    let drain_res = http
        .post(format!("{op_base}/api/nodes/{dest}/drain"))
        .header("X-Felix-UI", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(drain_res.status(), reqwest::StatusCode::OK);
    let drain_json: serde_json::Value = drain_res.json().await.unwrap();
    assert_eq!(drain_json["lifecycle"], "draining", "{drain_json}");

    for path in ["/api/nodes", "/api/shards", "/api/activity"] {
        let res = http.get(format!("{op_base}{path}")).send().await.unwrap();
        assert_eq!(res.status(), reqwest::StatusCode::OK, "{path}");
    }
    let audit_res = http
        .get(format!("{op_base}/api/audit?limit=10"))
        .send()
        .await
        .unwrap();
    assert_eq!(audit_res.status(), reqwest::StatusCode::FORBIDDEN);
    stop_ui(op_ui).await;

    // Part E: RBAC admin token reads tenant policies and groupings.
    let rbac_token = cluster.credentials().rbac_admin_token();
    let (rbac_ui, rbac_base) = spawn_ui(&env, &cluster, &client_token, Some(&rbac_token)).await;
    let rbac_res = http
        .get(format!("{rbac_base}/api/rbac"))
        .send()
        .await
        .unwrap();
    assert_eq!(rbac_res.status(), reqwest::StatusCode::OK);
    let rbac_json: serde_json::Value = rbac_res.json().await.unwrap();
    assert_eq!(rbac_json["tenant"], cluster.tenant_id, "{rbac_json}");
    assert!(rbac_json["policies"].is_array(), "{rbac_json}");
    assert!(rbac_json["groupings"].is_array(), "{rbac_json}");
    stop_ui(rbac_ui).await;
}
