//! What the tests of Kafka and MQTT on a Raft shard share.
//!
//! Every broker runs with `FELIX_SHARD_ENGINE=raft`, which needs a broker
//! built with the `raft` feature, so these tests are opt-in as in
//! `tests/raft_shards.rs`.
use std::time::Duration;

use felix_cluster::Cluster;

const OPT_IN: &str = "FELIX_TEST_RAFT_SHARDS";

/// Whether this run asked for the Raft tests. Says so when it did not.
pub(crate) fn opted_in() -> bool {
    let asked = std::env::var_os(OPT_IN).is_some();
    if !asked {
        eprintln!("skipped: set {OPT_IN}=1 and build felix-broker with --features raft");
    }
    asked
}

pub(crate) fn engine() -> (String, String) {
    ("FELIX_SHARD_ENGINE".to_string(), "raft".to_string())
}

/// The broker among `among` that leads the shard's Raft group, once
/// exactly one says so and the same one still says so a little later. The
/// broker that forms a group leads it only until the group-start transfer
/// hands leadership to placement's leader.
pub(crate) async fn leader_among(cluster: &Cluster, among: &[String]) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let first = one_leader(cluster, among).await;
        tokio::time::sleep(LEADER_SETTLES).await;
        if one_leader(cluster, among).await == first {
            return first;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no stable Raft leader"
        );
    }
}

/// How long a leader must keep leading before [`leader_among`] names it.
const LEADER_SETTLES: Duration = Duration::from_secs(2);

async fn one_leader(cluster: &Cluster, among: &[String]) -> String {
    felix_cluster::wait::until_some(Duration::from_secs(60), "a Raft leader", || async {
        let mut leading = Vec::new();
        for node in among {
            let led = cluster
                .metric(node, "felix_broker_raft_shards_led")
                .await
                .ok()
                .flatten();
            if led.is_some_and(|led| led >= 1.0) {
                leading.push(node.clone());
            }
        }
        (leading.len() == 1).then(|| leading.remove(0))
    })
    .await
    .expect("a leader")
}

/// CI runs the gated tests of this binary by this part of their names.
const CI_FILTER: &str = "on_a_raft_shard";

/// One function of a test source.
struct Function {
    name: String,
    test: bool,
    body: String,
}

fn functions(source: &str) -> Vec<Function> {
    let mut found: Vec<Function> = Vec::new();
    let mut test = false;
    for line in source.lines().map(str::trim_start) {
        if line.starts_with("//") {
            continue;
        }
        test |= line.starts_with("#[test]") || line.starts_with("#[tokio::test");
        let item = line.trim_start_matches("pub(crate) ");
        let item = item.trim_start_matches("async ");
        if let Some(rest) = item.strip_prefix("fn ") {
            let name = rest.split(['(', '<']).next().expect("a name");
            found.push(Function {
                name: name.to_string(),
                test: std::mem::take(&mut test),
                body: String::new(),
            });
        } else if let Some(function) = found.last_mut() {
            function.body.push_str(line);
            function.body.push('\n');
        }
    }
    found
}

/// The tests that ask [`opted_in`], themselves or through a helper.
fn gated_tests(functions: &[Function]) -> Vec<&str> {
    let mut asks = vec!["opted_in"];
    loop {
        let next = functions.iter().find(|function| {
            !asks.contains(&function.name.as_str())
                && asks
                    .iter()
                    .any(|name| function.body.contains(&format!("{name}(")))
        });
        match next {
            Some(function) => asks.push(&function.name),
            None => break,
        }
    }
    functions
        .iter()
        .filter(|function| function.test && asks.contains(&function.name.as_str()))
        .map(|function| function.name.as_str())
        .collect()
}

/// **Every gated test is one CI runs.** Without the opt-in it passes having
/// done nothing, and the job that opts in picks tests by name.
#[test]
fn every_gated_test_says_on_a_raft_shard() {
    let sources = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/failures");
    let mut all = Vec::new();
    for entry in std::fs::read_dir(sources).expect("the sources") {
        let path = entry.expect("an entry").path();
        all.extend(functions(&std::fs::read_to_string(path).expect("a source")));
    }
    let gated = gated_tests(&all);
    assert!(gated.len() >= 5, "gated tests were missed: {gated:?}");
    let missed: Vec<_> = gated
        .iter()
        .filter(|name| !name.contains(CI_FILTER))
        .collect();
    assert!(
        missed.is_empty(),
        "CI never runs these; put {CI_FILTER} in their names: {missed:?}"
    );
}
