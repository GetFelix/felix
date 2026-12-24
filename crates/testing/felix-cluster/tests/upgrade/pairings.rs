//! Each pairing of leader and follower build, with a follower that misses a
//! head trim and the purge after it; and the bug on 0.8.0 alone.

use std::path::Path;
use std::time::{Duration, Instant};

use felix_client::{ConditionalTrim, Connection};
use felix_cluster::Cluster;

use crate::observe::{Answer, ids, page, resume};
use crate::{Build, STREAM, WAIT, leader, released, since, start};

const RECORDS: u64 = 20;
const TRIMMED: u64 = 10;
/// How long a read may go unanswered before it counts as held.
const HELD: Duration = Duration::from_secs(5);
const PURGED: &str = "purged the Raft log below its floor";

/// A cluster whose serving leader runs `lead` and whose other two brokers
/// include one that runs `follow`. Placement picks the leader's index, so a
/// start that guessed it wrong is thrown away.
async fn paired(
    released: &Path,
    lead: Build,
    follow: Build,
    env: &[(&str, &str)],
) -> (Cluster, String, String) {
    let mut at = 0;
    for _ in 0..4 {
        let mut builds = [lead; 3];
        builds[(at + 1) % 3] = follow;
        let cluster = start(released, builds, true, env).await;
        let serving = leader(&cluster).await;
        let index = cluster
            .nodes
            .iter()
            .position(|n| n.node_id == serving)
            .expect("leader is a node");
        if index == at {
            let follower = cluster.nodes[(at + 1) % 3].node_id.clone();
            return (cluster, serving, follower);
        }
        at = index;
        cluster.shutdown().await;
    }
    panic!("the leader's index kept changing between starts");
}

struct Shard {
    base: u64,
    floor: u64,
    tail: u64,
}

async fn fill(cluster: &Cluster, leader: &str) -> Shard {
    let mut base = None;
    for i in 0..RECORDS {
        let offset = cluster
            .publish_via_at(leader, STREAM, format!("r{i}").into_bytes())
            .await
            .expect("publish")
            .expect("offset");
        base.get_or_insert(offset);
    }
    let base: u64 = base.expect("published");
    cluster
        .wait_for_every_member_level(STREAM, WAIT)
        .await
        .expect("every member level");
    Shard {
        base,
        floor: base + TRIMMED,
        tail: base + RECORDS,
    }
}

async fn connections(cluster: &Cluster, leader: &str, follower: &str) -> (Connection, Connection) {
    let trimmer = felix_cluster::client::connect(
        cluster.node(leader).expect("leader").client_addr,
        &cluster.tenant_id,
        &cluster.trimmer_token(),
    )
    .await
    .expect("connect to the leader");
    let reader = cluster
        .client_on(follower)
        .await
        .expect("connect to the follower");
    (trimmer, reader)
}

async fn trim(cluster: &Cluster, trimmer: &Connection, shard: &Shard) {
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        trimmer.trim_before(
            &cluster.tenant_id,
            &cluster.namespace,
            STREAM,
            0,
            shard.floor,
            shard.tail,
            None,
        ),
    )
    .await
    .expect("the trim was answered")
    .expect("trim");
    assert!(
        matches!(outcome, ConditionalTrim::Trimmed { oldest, .. } if oldest == shard.floor),
        "{outcome:?}"
    );
}

/// A history page and a resume from below the floor, at once.
async fn below_floor(cluster: &Cluster, conn: &Connection, shard: &Shard) -> [Answer; 2] {
    let ids = ids(cluster);
    let from = shard.base + 2;
    let (a, b) = tokio::join!(page(&ids, conn, from, HELD), resume(&ids, conn, from, HELD));
    [a, b]
}

fn print(label: &str, when: &str, answers: &[Answer; 2]) {
    println!(
        "upgrade: {label} {when}: history: {} | resume: {}",
        answers[0].short(),
        answers[1].short()
    );
}

fn served_below(answers: &[Answer; 2], floor: u64) -> bool {
    answers.iter().any(|a| a.below(floor))
}

/// Wait until the leader's log says it purged.
async fn purged(cluster: &Cluster, leader: &str) {
    let log = cluster
        .node(leader)
        .expect("leader")
        .data_dir
        .join("broker.log");
    let deadline = Instant::now() + WAIT;
    loop {
        let body = std::fs::read_to_string(&log).unwrap_or_default();
        if let Some(line) = body.lines().find(|line| line.contains(PURGED)) {
            println!("upgrade: leader {line}");
            return;
        }
        assert!(Instant::now() < deadline, "{leader} never purged");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Keep asking `conn` below the floor until it says `too_old`. Returns whether
/// any answer on the way held a record below the floor.
async fn settles(cluster: &Cluster, conn: &Connection, shard: &Shard, label: &str) -> bool {
    let started = Instant::now();
    let mut stale = false;
    loop {
        let answers = below_floor(cluster, conn, shard).await;
        stale |= served_below(&answers, shard.floor);
        // A follower that leaves the read to an older leader answers with a
        // redirect for good.
        let done = answers
            .iter()
            .all(|a| matches!(a, Answer::TooOld(_) | Answer::Redirect(_)));
        if done {
            print(
                label,
                &format!("healed, after {}", since(started)),
                &answers,
            );
            return stale;
        }
        assert!(
            started.elapsed() < WAIT,
            "{label}: never settled: {answers:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn pairing(released: &Path, lead: Build, follow: Build) {
    let label = format!("[leader {}, follower {}]", lead.label(), follow.label());
    // A follower that stops hearing its leader campaigns within seconds and
    // then refuses everything, which would hide what it holds.
    let env = [("FELIX_TEST_RAFT_ELECTION_MAX_MS", "60000")];
    let (cluster, serving, follower) = paired(released, lead, follow, &env).await;
    println!("upgrade: {label} leader={serving} lagging follower={follower}");
    let shard = fill(&cluster, &serving).await;
    let (trimmer, reader) = connections(&cluster, &serving, &follower).await;

    let healthy = page(&ids(&cluster), &reader, shard.floor, HELD).await;
    println!(
        "upgrade: {label} healthy follower read: {}",
        healthy.short()
    );

    cluster.cut_dialled(&serving, &follower, true).expect("cut");
    let cut = Instant::now();
    trim(&cluster, &trimmer, &shard).await;
    println!(
        "upgrade: {label} trim answered {} after the cut",
        since(cut)
    );
    let after_trim = below_floor(&cluster, &reader, &shard).await;
    print(
        &label,
        &format!("after the trim (+{})", since(cut)),
        &after_trim,
    );
    // `too_old` here would mean the follower has the trim and the cut failed.
    assert!(
        !after_trim.iter().any(|a| matches!(a, Answer::TooOld(_))),
        "{label}: the follower got the trim, so nothing was tested"
    );

    purged(&cluster, &serving).await;
    let after_purge = below_floor(&cluster, &reader, &shard).await;
    print(
        &label,
        &format!("after the purge (+{})", since(cut)),
        &after_purge,
    );
    let more = cluster
        .publish_via_at(&serving, STREAM, b"after-the-trim".to_vec())
        .await
        .expect("publish with one follower cut");
    println!("upgrade: {label} published past the trim at {more:?}");

    let on_leader = below_floor(&cluster, &trimmer, &shard).await;
    print(&label, "on the leader", &on_leader);
    assert!(!served_below(&on_leader, shard.floor), "{label}: leader");

    cluster
        .cut_dialled(&serving, &follower, false)
        .expect("heal");
    let stale_while_healing = settles(&cluster, &reader, &shard, &label).await;

    let stale = served_below(&after_trim, shard.floor)
        || served_below(&after_purge, shard.floor)
        || stale_while_healing;
    println!("upgrade: {label} VERDICT follower served trimmed records: {stale}");
    if follow == Build::Branch {
        assert!(!stale, "{label}: a new follower served below the floor");
    }
    assert_eq!(cluster.unattributed_datagrams(), 0);
    cluster.shutdown().await;
}

macro_rules! pairing_test {
    ($name:ident, $lead:ident, $follow:ident) => {
        #[serial_test::serial]
        #[tokio::test]
        async fn $name() {
            let Some(released) = released() else { return };
            pairing(&released, Build::$lead, Build::$follow).await;
        }
    };
}

pairing_test!(pairing_old_leader_old_follower, Released, Released);
pairing_test!(pairing_old_leader_new_follower, Released, Branch);
pairing_test!(pairing_new_leader_old_follower, Branch, Released);
pairing_test!(pairing_new_leader_new_follower, Branch, Branch);

/// **The bug, on 0.8.0 alone with default timers.** The follower misses a
/// trim the leader answered and serves what it removed. Fails when no
/// attempt shows it.
#[serial_test::serial]
#[tokio::test]
async fn control_080_serves_trimmed_records() {
    let Some(released) = released() else { return };
    for attempt in 1..=5 {
        let (cluster, serving, follower) =
            paired(&released, Build::Released, Build::Released, &[]).await;
        let shard = fill(&cluster, &serving).await;
        let (trimmer, reader) = connections(&cluster, &serving, &follower).await;
        cluster.cut_dialled(&serving, &follower, true).expect("cut");
        let cut = Instant::now();
        trim(&cluster, &trimmer, &shard).await;
        let answers = below_floor(&cluster, &reader, &shard).await;
        let label = format!("[control 0.8.0, attempt {attempt}]");
        print(&label, &format!("+{}", since(cut)), &answers);
        let shown = served_below(&answers, shard.floor);
        cluster.shutdown().await;
        if shown {
            println!("upgrade: {label} REPRODUCED below floor {}", shard.floor);
            return;
        }
    }
    panic!("could not show the bug on 0.8.0");
}
