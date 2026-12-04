//! How long a planned hand-over keeps a Raft shard from acknowledging
//! publishes, and what publishers are told meanwhile (#3330).
//!
//! The contract on a planned hand-over: no acknowledged write is lost, no
//! write is applied twice and no write gets a final refusal. A write in
//! flight at the hand-over may be answered outcome-unknown, and its record
//! is then in the log at most once. New writes are refused as retryable and
//! land when sent again.
//!
//! Each test prints one `handover window:` line with what it measured.
//!
//! Run with `cargo test -p felix-cluster --test routing handover_window::`.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use felix_cluster::{Cluster, ClusterConfig, StreamSpec};
use serial_test::serial;
use tokio::sync::Mutex;

const STREAM: &str = "orders";
const GROUP: &str = "workers";

/// The longest a planned hand-over may go with no publish acknowledged.
/// Not scaled by `FELIX_TEST_TIMEOUT_SCALE`: the window is what is measured.
const WINDOW_BOUND: Duration = Duration::from_secs(2);

/// The longest a group poll and ack on the new leader may take to land once
/// it leads, counting retries. A `ProposalsStalled` refusal alone takes the
/// read's 2 s bound, so a stall does not fit.
const GROUP_CALL_BOUND: Duration = Duration::from_secs(2);

/// The longest from placement naming the destination to its group leading.
/// The transfer first waits until the old leader has led its term for
/// `led_min` (10 s) and the destination has been caught up for `settle` (5 s).
const LEAD_BOUND: Duration = Duration::from_secs(30);

/// Four brokers and one `Quorum` shard at RF 3, fsynced on commit, so each
/// hand-over meets a real majority.
fn config() -> ClusterConfig {
    ClusterConfig {
        nodes: 4,
        streams: vec![StreamSpec::quorum(STREAM, 1, 3)],
        sync_interval_ms: 2_000,
        broker_env: vec![(
            "FELIX_DURABLE_FSYNC_MODE".to_string(),
            "on_commit".to_string(),
        )],
        ..Default::default()
    }
}

/// **An operator move of the leader's seat keeps publishes unavailable for
/// a bounded time.** Eight publishers write through the leader and the
/// broker outside the set while the seat moves there. The longest stretch
/// with no publish acknowledged is under [`WINDOW_BOUND`]. A consumer group
/// is polled and acknowledged on the destination from the moment placement
/// names it, retrying only what the client marks retryable. It leads within
/// [`LEAD_BOUND`], and from then the ack lands within [`GROUP_CALL_BOUND`]
/// with no `ProposalsStalled` refusal.
#[serial]
#[tokio::test]
async fn a_planned_move_keeps_the_hand_over_window_bounded() {
    if !felix_cluster::suite_runs_on_raft() {
        return;
    }
    let cluster = Cluster::start(config()).await.expect("start cluster");
    let owner = cluster.owner(STREAM).await.expect("owner");
    let assignment = cluster
        .shard_assignments()
        .await
        .expect("assignments")
        .into_values()
        .find(|a| a.leader == owner)
        .expect("the shard's assignment");
    let set = assignment.replicas.len() + 1;
    let destination = cluster
        .node_ids()
        .into_iter()
        .find(|id| *id != owner && !assignment.replicas.contains(id))
        .expect("a broker outside the set");

    // The group has state before the move: some records claimed and acked.
    let mut seeded = Vec::new();
    for i in 0..10 {
        let payload = format!("seed-{i}").into_bytes();
        cluster
            .publish_via(&owner, STREAM, payload.clone())
            .await
            .expect("seed publish");
        seeded.push(payload);
    }
    let claimed = cluster
        .group_poll_records_via(&owner, STREAM, 0, GROUP, 5)
        .await
        .expect("poll before the move");
    for record in &claimed {
        cluster
            .group_ack_via(&owner, STREAM, 0, GROUP, record.offset)
            .await
            .expect("ack before the move");
    }

    let log = Log::default();
    log.0.lock().await.acknowledged.extend(seeded);
    let stop = AtomicBool::new(false);
    let mover = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let started = Instant::now();
        let step = cluster
            .start_move(STREAM, 0, &destination)
            .await
            .unwrap_or_else(|err| panic!("start the move to {destination}: {err:#}"));
        assert_eq!(step, "raft_replace", "the move to {destination}");
        felix_cluster::wait::until(
            Duration::from_secs(60),
            &format!("placement to name {destination}"),
            || async {
                cluster.place_shards().await;
                cluster
                    .owner(STREAM)
                    .await
                    .is_ok_and(|now| now == destination)
            },
        )
        .await
        .expect("placement to name the destination");
        let named = started.elapsed();
        let group = group_call_after_hand_over(&cluster, &destination).await;
        felix_cluster::wait::until(
            Duration::from_secs(60),
            &format!("a set of {set} without {owner}"),
            || async {
                cluster.place_shards().await;
                cluster
                    .raft_target(STREAM, 0)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|members| {
                        members.len() == set
                            && members.contains_key(&destination)
                            && !members.contains_key(&owner)
                    })
                    && cluster
                        .shard_moves()
                        .await
                        .is_ok_and(|moves| moves["items"] == serde_json::json!([]))
            },
        )
        .await
        .expect("the move to end");
        // Keep publishing past the hand-over, while routes catch up.
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        stop.store(true, Ordering::Release);
        (named, group)
    };
    let ((named, group), (), ()) = tokio::join!(
        mover,
        four_through(&cluster, &owner, &stop, &log),
        four_through(&cluster, &destination, &stop, &log),
    );

    let log = log.0.lock().await;
    let measured = log.measure();
    println!(
        "handover window: move {measured}, named in placement after {named:?}, \
         led after {:?}, first group ack {:?} after that ({} retried, {} redirected, {} stalled)",
        group.led_after, group.landed_after, group.retried, group.redirected, group.stalled
    );
    let got = read_whole_log(&cluster, &destination).await;
    log.assert_contract(&got);
    assert!(
        measured.window < WINDOW_BOUND,
        "no publish was acknowledged for {:?}, over {WINDOW_BOUND:?}: {measured}",
        measured.window
    );
    assert!(
        group.led_after < LEAD_BOUND,
        "the destination led {:?} after placement named it, over {LEAD_BOUND:?}",
        group.led_after
    );
    assert!(
        group.stalled == 0 && group.landed_after < GROUP_CALL_BOUND,
        "the first group ack on the new leader took {:?} once it led, bound \
         {GROUP_CALL_BOUND:?} ({} retried, {} stalled)",
        group.landed_after,
        group.retried,
        group.stalled
    );
    cluster.shutdown().await;
}

/// **A graceful shutdown hands the shard over within the same bound.** The
/// leader of one `Quorum` shard at RF 3 gets SIGTERM while eight publishers
/// write through the three brokers that stay up. Placement is stepped until
/// the shard has a new leader and the broker has exited. The longest stretch with no publish acknowledged is
/// under [`WINDOW_BOUND`], and the contract holds.
#[serial]
#[tokio::test]
async fn a_graceful_shutdown_keeps_the_hand_over_window_bounded() {
    if !felix_cluster::suite_runs_on_raft() {
        return;
    }
    let mut cluster = Cluster::start(config()).await.expect("start cluster");
    let owner = cluster.owner(STREAM).await.expect("owner");
    let others: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != owner)
        .collect();

    let log = Log::default();
    let stop = Arc::new(AtomicBool::new(false));
    let mut publishers = tokio::task::JoinSet::new();
    for n in 0..8 {
        let addr = cluster
            .node(&others[n % others.len()])
            .expect("node")
            .client_addr;
        let (tenant, namespace, token) = (
            cluster.tenant_id.clone(),
            cluster.namespace.clone(),
            cluster.client_token(),
        );
        let (log, stop) = (Arc::clone(&log.0), Arc::clone(&stop));
        publishers.spawn(async move {
            let client = felix_cluster::client::connect_cluster(&[addr], &tenant, &token)
                .await
                .expect("connect");
            let target = Target {
                client: &client,
                tenant: &tenant,
                namespace: &namespace,
            };
            publish_loop(target, &format!("pub-{n}"), &stop, &log).await;
        });
    }

    tokio::time::sleep(Duration::from_millis(500)).await;
    let signalled = Instant::now();
    cluster.terminate_node(&owner).expect("SIGTERM");
    let (mut moved_at, mut exited) = (None, None);
    while moved_at.is_none() || exited.is_none() {
        cluster.place_shards().await;
        if moved_at.is_none() && cluster.owner(STREAM).await.is_ok_and(|now| now != owner) {
            moved_at = Some(signalled.elapsed());
        }
        if exited.is_none() {
            exited = cluster
                .exit_status(&owner)
                .expect("node")
                .map(|status| (status, signalled.elapsed()));
        }
        assert!(
            signalled.elapsed() < Duration::from_secs(65),
            "after {:?}: exited {exited:?}, moved at {moved_at:?}",
            signalled.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (status, exited_after) = exited.expect("exited");
    let moved_at = moved_at.expect("moved");
    assert!(status.success(), "the broker should exit cleanly: {status}");
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    stop.store(true, Ordering::Release);
    while let Some(done) = publishers.join_next().await {
        done.expect("publisher");
    }

    let log = Arc::try_unwrap(log.0)
        .unwrap_or_else(|_| panic!("publishers still hold the log"))
        .into_inner();
    let measured = log.measure();
    println!(
        "handover window: shutdown {measured}, moved {moved_at:?} and exited \
         {exited_after:?} after SIGTERM"
    );
    let leader = cluster.owner(STREAM).await.expect("the new owner");
    let got = read_whole_log(&cluster, &leader).await;
    log.assert_contract(&got);
    assert!(
        measured.window < WINDOW_BOUND,
        "no publish was acknowledged for {:?}, over {WINDOW_BOUND:?}: {measured}",
        measured.window
    );
    cluster.shutdown().await;
}

/// A group call on the move's destination, from when placement names it.
struct GroupCall {
    /// From placement naming the destination to its first answer that is
    /// not a redirect: the group's own hand-over, paced by `led_min` and
    /// `settle`.
    led_after: Duration,
    /// From that answer to the first ack that landed.
    landed_after: Duration,
    retried: usize,
    /// Retries told the shard is still led elsewhere.
    redirected: usize,
    /// Retries that were `ProposalsStalled`: a read-index round that found
    /// no majority within the read's bound.
    stalled: usize,
}

impl GroupCall {
    /// Count a refusal, which must be one the client marks retryable.
    fn refused(&mut self, err: &anyhow::Error, what: &str, started: Instant) {
        assert!(
            answer(err) == Answer::Retryable && started.elapsed() < Duration::from_secs(90),
            "{what} on the new leader: {}",
            describe(err)
        );
        self.retried += 1;
        if err
            .chain()
            .any(|cause| cause.is::<felix_client::NotLeaderError>())
        {
            self.redirected += 1;
        } else {
            self.leads(started);
        }
        if format!("{err:#}").contains("has not settled a batch") {
            self.stalled += 1;
        }
    }

    /// The destination answered as the shard's leader.
    fn leads(&mut self, started: Instant) {
        if self.led_after.is_zero() {
            self.led_after = started.elapsed();
        }
    }
}

/// Poll one record and ack it on `leader`, through a connection pinned to
/// it, so no client retry hides a refusal. Anything the client marks
/// retryable is sent again; anything else fails the test.
async fn group_call_after_hand_over(cluster: &Cluster, leader: &str) -> GroupCall {
    let started = Instant::now();
    let addr = cluster.node(leader).expect("node").client_addr;
    let client = felix_cluster::client::connect(addr, &cluster.tenant_id, &cluster.client_token())
        .await
        .expect("connect to the new leader");
    let mut call = GroupCall {
        led_after: Duration::ZERO,
        landed_after: Duration::ZERO,
        retried: 0,
        redirected: 0,
        stalled: 0,
    };
    loop {
        let polled = client
            .group_poll(&cluster.tenant_id, &cluster.namespace, STREAM, 0, GROUP, 1)
            .await;
        let record = match polled {
            Ok(records) => {
                call.leads(started);
                records.into_iter().next()
            }
            Err(err) => {
                call.refused(&err, "group poll", started);
                None
            }
        };
        if let Some(record) = record {
            match client
                .group_ack(
                    &cluster.tenant_id,
                    &cluster.namespace,
                    STREAM,
                    0,
                    GROUP,
                    record.offset,
                )
                .await
            {
                Ok(()) => break,
                Err(err) => call.refused(&err, "group ack", started),
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    call.landed_after = started.elapsed() - call.led_after;
    call
}

/// Every publish answer, in the order they came.
#[derive(Default)]
struct Log(Arc<Mutex<Answers>>);

#[derive(Default)]
struct Answers {
    /// When each acknowledgement arrived.
    acked_at: Vec<Instant>,
    acknowledged: Vec<Vec<u8>>,
    /// Answered as possibly applied; never sent again.
    unknown: Vec<Vec<u8>>,
    /// Final refusals, and retryable ones that never landed, described.
    refused: Vec<String>,
    /// Retryable refusals that were sent again.
    retried: usize,
    /// The longest a record took from its first send to its ack.
    slowest: Duration,
}

/// What [`Answers::measure`] found.
struct Measured {
    /// The longest stretch with no publish acknowledged.
    window: Duration,
    slowest: Duration,
    acknowledged: usize,
    retried: usize,
    unknown: usize,
    refused: usize,
}

impl std::fmt::Display for Measured {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "window_ms={} slowest_ms={} acknowledged={} retried={} unknown={} refused={}",
            self.window.as_millis(),
            self.slowest.as_millis(),
            self.acknowledged,
            self.retried,
            self.unknown,
            self.refused
        )
    }
}

impl Answers {
    fn measure(&self) -> Measured {
        let mut at = self.acked_at.clone();
        at.sort();
        let window = at
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .max()
            .unwrap_or_default();
        Measured {
            window,
            slowest: self.slowest,
            acknowledged: self.acknowledged.len(),
            retried: self.retried,
            unknown: self.unknown.len(),
            refused: self.refused.len(),
        }
    }

    /// Enough acknowledged to prove anything, and [`Self::assert_log`].
    fn assert_contract(&self, got: &[Vec<u8>]) {
        assert!(
            self.acknowledged.len() > 50,
            "too little was acknowledged to prove anything: {}",
            self.acknowledged.len()
        );
        self.assert_log(got);
    }

    /// No acknowledged record lost, none stored twice, nothing stored that
    /// was neither acknowledged nor answered outcome-unknown, and no final
    /// refusal. `got` is the whole log in offset order.
    fn assert_log(&self, got: &[Vec<u8>]) {
        let mut copies = std::collections::HashMap::<&[u8], usize>::new();
        for payload in got {
            *copies.entry(payload.as_slice()).or_default() += 1;
        }
        let count = |payload: &[u8]| copies.get(payload).copied().unwrap_or(0);
        let lost: Vec<String> = self
            .acknowledged
            .iter()
            .filter(|payload| count(payload) == 0)
            .map(|payload| String::from_utf8_lossy(payload).into_owned())
            .collect();
        assert!(
            lost.is_empty(),
            "{} acknowledged records lost, first {:?}",
            lost.len(),
            lost.iter().take(5).collect::<Vec<_>>()
        );
        let twice: Vec<String> = copies
            .iter()
            .filter(|(_, n)| **n > 1)
            .map(|(payload, n)| format!("{} x{n}", String::from_utf8_lossy(payload)))
            .collect();
        assert!(
            twice.is_empty(),
            "records stored twice (acknowledged, retried or outcome unknown): {twice:?}"
        );
        let owed: std::collections::HashSet<&[u8]> = self
            .acknowledged
            .iter()
            .chain(&self.unknown)
            .map(Vec::as_slice)
            .collect();
        let stray: Vec<String> = copies
            .keys()
            .filter(|payload| !owed.contains(*payload))
            .map(|payload| String::from_utf8_lossy(payload).into_owned())
            .collect();
        assert!(
            stray.is_empty(),
            "records stored that nobody was owed (a refusal that was applied): {stray:?}"
        );
        assert!(
            self.refused.is_empty(),
            "{} publishes were refused for good during a planned hand-over: {:?}",
            self.refused.len(),
            self.refused.iter().take(5).collect::<Vec<_>>()
        );
    }
}

/// Where a publisher sends.
struct Target<'a> {
    client: &'a felix_client::Client,
    tenant: &'a str,
    namespace: &'a str,
}

/// Four publishers through `via` at once, so some are always in flight.
async fn four_through(cluster: &Cluster, via: &str, stop: &AtomicBool, log: &Log) {
    tokio::join!(
        publish_until(cluster, via, format!("via-{via}-0"), stop, log),
        publish_until(cluster, via, format!("via-{via}-1"), stop, log),
        publish_until(cluster, via, format!("via-{via}-2"), stop, log),
        publish_until(cluster, via, format!("via-{via}-3"), stop, log),
    );
}

/// Publish through a cluster client whose entry broker is `via` until `stop`
/// is set. See [`publish_loop`].
async fn publish_until(cluster: &Cluster, via: &str, prefix: String, stop: &AtomicBool, log: &Log) {
    let addr = cluster.node(via).expect("node").client_addr;
    let client = felix_cluster::client::connect_cluster(
        &[addr],
        &cluster.tenant_id,
        &cluster.client_token(),
    )
    .await
    .expect("connect");
    let target = Target {
        client: &client,
        tenant: &cluster.tenant_id,
        namespace: &cluster.namespace,
    };
    publish_loop(target, &prefix, stop, &log.0).await;
}

/// Publish unique records one at a time until `stop` is set. A retryable
/// refusal is sent again, past `stop` if need be, until it lands or a minute
/// has passed; an outcome-unknown answer is recorded and never sent again.
async fn publish_loop(target: Target<'_>, prefix: &str, stop: &AtomicBool, log: &Mutex<Answers>) {
    let mut i = 0usize;
    while !stop.load(Ordering::Acquire) {
        let payload = format!("{prefix}-{i}").into_bytes();
        i += 1;
        let first_sent = Instant::now();
        let gives_up = first_sent + felix_cluster::wait::budget(Duration::from_secs(60));
        loop {
            let err = match target
                .client
                .publish(
                    target.tenant,
                    target.namespace,
                    STREAM,
                    payload.clone(),
                    felix_wire::AckMode::PerMessage,
                )
                .await
            {
                Ok(_) => {
                    let now = Instant::now();
                    let mut log = log.lock().await;
                    log.acked_at.push(now);
                    log.slowest = log.slowest.max(now - first_sent);
                    log.acknowledged.push(payload);
                    break;
                }
                Err(err) => err,
            };
            let mut log = log.lock().await;
            match answer(&err) {
                Answer::Retryable if Instant::now() < gives_up => {
                    log.retried += 1;
                    drop(log);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Answer::Retryable => {
                    log.refused.push(format!(
                        "retried for a minute, never landed: {}",
                        describe(&err)
                    ));
                    break;
                }
                Answer::OutcomeUnknown => {
                    log.unknown.push(payload);
                    break;
                }
                Answer::Final => {
                    log.refused.push(describe(&err));
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// What a failed call means for its write, as the client classifies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    /// Nothing was applied, and the client is meant to send it again.
    Retryable,
    /// It may have been applied, so sending it again could store it twice.
    OutcomeUnknown,
    /// The client is told sending it again fails the same way.
    Final,
}

pub(super) fn answer(err: &anyhow::Error) -> Answer {
    if felix_client::outcome_unknown(err) {
        return Answer::OutcomeUnknown;
    }
    // A single-broker connection answers a shard led elsewhere with this,
    // uncoded: nothing was applied, and the leader it names takes it.
    if err
        .chain()
        .any(|cause| cause.is::<felix_client::NotLeaderError>())
    {
        return Answer::Retryable;
    }
    match err
        .chain()
        .find_map(|cause| cause.downcast_ref::<felix_client::BrokerError>())
    {
        Some(broker) => match broker.retry {
            felix_wire::RetryClass::Retry
            | felix_wire::RetryClass::RetryAfter
            | felix_wire::RetryClass::Redirect => Answer::Retryable,
            felix_wire::RetryClass::OutcomeUnknown => Answer::OutcomeUnknown,
            felix_wire::RetryClass::Fatal => Answer::Final,
        },
        // A write lost after the send is an `AckLost`, caught above; the
        // client documents no uncoded error as safe to send again.
        None => Answer::Final,
    }
}

pub(super) fn describe(err: &anyhow::Error) -> String {
    match err
        .chain()
        .find_map(|cause| cause.downcast_ref::<felix_client::BrokerError>())
    {
        Some(broker) => format!(
            "{} ({}, reason {:?}): {err:#}",
            broker.code,
            broker.retry.as_str(),
            broker.reason(),
        ),
        None => format!("{err:#}"),
    }
}

/// The whole log of the stream on `node_id`, in offset order, checked to
/// account for every offset Raft skipped.
async fn read_whole_log(cluster: &Cluster, node_id: &str) -> Vec<Vec<u8>> {
    let events = cluster
        .whole_replay_on(
            node_id,
            STREAM,
            Duration::from_secs(2),
            Duration::from_secs(60),
        )
        .await
        .unwrap_or_else(|err| panic!("no whole replay from {node_id}: {err:#}"));
    let offsets: Vec<(u64, u64)> = events
        .iter()
        .map(|event| {
            let offset = event.offset.expect("a durable stream delivers offsets");
            (offset, event.skipped_before)
        })
        .collect();
    felix_cluster::replay::assert_offsets_account_for_skips(
        &offsets,
        &format!("{node_id}'s replay"),
    );
    events.iter().map(|e| e.payload.to_vec()).collect()
}

/// The log check refuses a record that was neither acknowledged nor
/// answered outcome-unknown: a write refused as retryable that was applied
/// anyway, or one written twice under another payload.
#[test]
#[should_panic(expected = "nobody was owed")]
fn a_record_nobody_was_owed_fails_the_log_check() {
    let answers = Answers {
        acknowledged: vec![b"acked".to_vec()],
        unknown: vec![b"in-doubt".to_vec()],
        ..Default::default()
    };
    answers.assert_log(&[b"acked".to_vec(), b"stray".to_vec()]);
}

#[test]
fn acknowledged_and_outcome_unknown_records_pass_the_log_check() {
    let answers = Answers {
        acknowledged: vec![b"acked".to_vec()],
        unknown: vec![b"in-doubt".to_vec(), b"not-applied".to_vec()],
        ..Default::default()
    };
    answers.assert_log(&[b"acked".to_vec(), b"in-doubt".to_vec()]);
}
