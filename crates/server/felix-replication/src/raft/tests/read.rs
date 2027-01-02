//! Reads sharing read-index rounds, and a follower catching up in few
//! appends. The two `#[ignore]` benchmarks at the end are what
//! `.github/workflows/raft-read-perf.yml` runs.

use std::sync::atomic::Ordering::Relaxed;
use std::time::Instant;

use openraft::ReadPolicy;

use super::commit::{Led, led};
use super::*;

/// Reads that arrive together are confirmed by a few rounds, not one each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_that_arrive_together_share_read_index_rounds() {
    let mut led = led().await;
    let member = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    let before = member.read_rounds_asked();
    let key = shard(0);
    let raft = led.engine.shard(&key).expect("a member here");
    let reads = (0..64).map(|_| raft.confirm_read(led.term));
    for confirmed in futures::future::join_all(reads).await {
        assert_eq!(confirmed, Ok(()));
    }
    let asked = member.read_rounds_asked() - before;
    // All 64 enter in one poll, so one or two rounds is the usual count.
    assert!((1..8).contains(&asked), "{asked} rounds for 64 reads");
    led.cluster.stop().await;
}

/// While a read waits on a round, the leader's heartbeats go on their own,
/// so no other group's answer cuts them short (#3032). With none waiting
/// they go in batches again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heartbeats_go_alone_only_while_a_read_waits() {
    let mut led = led().await;
    let alone = || led.cluster.net.alone_beats.load(Relaxed);
    let quiet = alone();
    tokio::time::sleep(timers().heartbeat * 5).await;
    assert_eq!(alone(), quiet, "heartbeats went alone with no read waiting");

    led.cut_followers();
    let key = shard(0);
    let raft = led.engine.shard(&key).expect("a member here");
    let read = raft.confirm_read(led.term);
    let waited = async {
        tokio::time::sleep(timers().heartbeat * 3).await;
        alone()
    };
    let (_, during) = tokio::join!(read, waited);
    led.heal();
    assert!(
        during > quiet,
        "no heartbeat went alone while the read waited"
    );

    let after = alone();
    tokio::time::sleep(timers().heartbeat * 5).await;
    assert_eq!(alone(), after, "heartbeats stayed alone after the read");
    led.cluster.stop().await;
}

/// A read stops counting as waiting however it ends: refused, or dropped by
/// its caller mid-round (a client timeout, a closed connection). A count left
/// behind would keep the group's heartbeats out of batches for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_stops_waiting_when_refused_or_dropped() {
    let mut led = led().await;
    let member = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    let key = shard(0);
    let raft = led.engine.shard(&key).expect("a member here");
    led.cut_followers();

    // Dropped by its caller while the round is out.
    let read = raft.confirm_read(led.term);
    let dropped = tokio::time::timeout(timers().heartbeat * 2, read).await;
    assert!(
        dropped.is_err(),
        "the read finished with its followers cut off"
    );
    assert!(
        !member.reads_waiting(),
        "a dropped read still counts as waiting"
    );

    // Refused: no majority answers within its bound.
    let refused = raft.confirm_read(led.term).await;
    assert!(refused.is_err(), "{refused:?}");
    assert!(
        !member.reads_waiting(),
        "a refused read still counts as waiting"
    );

    led.heal();
    led.cluster.stop().await;
}

/// Cut the leader off from its followers, which cannot stand either, so
/// each round finds no majority and nobody else takes the shard.
fn isolate_leader(led: &Led) {
    led.cluster
        .net
        .unheard_candidates
        .lock()
        .extend(led.followers());
    led.cut_followers();
}

/// A round that found no majority does not end a read that still has time:
/// it asks a fresh round, and one answered by a majority confirms it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_asks_again_after_a_round_without_a_majority() {
    let mut led = led().await;
    let member = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    let key = shard(0);
    let raft = led.engine.shard(&key).expect("a member here");
    let before = member.read_rounds_asked();
    isolate_leader(&led);
    let read = raft.confirm_read(led.term);
    let heal = async {
        // Past the first round, which waits one lease, and short of the
        // read's own bound.
        tokio::time::sleep(timers().lease + timers().heartbeat).await;
        led.heal();
    };
    let (confirmed, ()) = tokio::join!(read, heal);
    led.cluster.net.unheard_candidates.lock().clear();
    assert_eq!(confirmed, Ok(()));
    let asked = member.read_rounds_asked() - before;
    assert!(asked >= 2, "{asked} rounds: the first did not fail");
    led.cluster.stop().await;
}

/// With no majority in any round, the read fails at its bound, not at the
/// end of the first round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_with_no_majority_fails_at_its_bound() {
    let mut led = led().await;
    let key = shard(0);
    let raft = led.engine.shard(&key).expect("a member here");
    isolate_leader(&led);
    let started = Instant::now();
    let refused = raft.confirm_read(led.term).await;
    let waited = started.elapsed();
    led.heal();
    led.cluster.net.unheard_candidates.lock().clear();
    assert!(refused.is_err(), "{refused:?}");
    assert!(
        waited >= timers().election_max,
        "refused after {waited:?}, before the bound"
    );
    led.cluster.stop().await;
}

/// Timers where `election_max` leaves headroom past `lease + peer_deadline`,
/// so slow-majority retry widening and early cut-off refusal are distinct.
fn slow_read_timers() -> RuntimeConfig {
    RuntimeConfig {
        tick: Duration::from_millis(25),
        heartbeat: Duration::from_millis(50),
        lease: Duration::from_millis(200),
        max_peer_deadline: Duration::from_millis(300),
        election_min: Duration::from_millis(1200),
        election_max: Duration::from_millis(1500),
        ..timers()
    }
}

/// A majority whose heartbeat answers slower than `round_limit` hits
/// `QuorumNotEnough` on the first round, proves it is still present before
/// `unanswered_by`, and succeeds on the widened retry round (#3080).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_retries_and_succeeds_when_a_majority_answers_slower_than_a_round() {
    let mut led = super::commit::led_with(slow_read_timers()).await;
    let member = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    let raft = led.engine.shard(&shard(0)).expect("a member here");
    led.cluster
        .net
        .unheard_candidates
        .lock()
        .extend(led.followers());
    *led.cluster.net.answer_after.lock() = Some(Duration::from_millis(260));
    let before = member.read_rounds_asked();
    let confirmed = raft.confirm_read(led.term).await;
    *led.cluster.net.answer_after.lock() = None;
    led.cluster.net.unheard_candidates.lock().clear();
    assert_eq!(confirmed, Ok(()));
    let asked = member.read_rounds_asked() - before;
    assert!(
        asked >= 2,
        "{asked} rounds: the first round did not time out"
    );
    led.cluster.stop().await;
}

/// With no majority present and `election_max` well past
/// `lease + peer_deadline`, a cut-off leader still refuses near one lease
/// rather than waiting out `election_max` (#3080).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_off_leader_still_refuses_near_one_lease_when_election_max_is_larger() {
    let mut led = super::commit::led_with(slow_read_timers()).await;
    let raft = led.engine.shard(&shard(0)).expect("a member here");
    isolate_leader(&led);
    let started = Instant::now();
    let refused = raft.confirm_read(led.term).await;
    let waited = started.elapsed();
    led.heal();
    led.cluster.net.unheard_candidates.lock().clear();
    assert!(refused.is_err(), "{refused:?}");
    assert!(
        waited < Duration::from_millis(1000),
        "cut-off leader waited {waited:?}, too close to election_max (1500ms)"
    );
    led.cluster.stop().await;
}

/// Only a round no majority answered is `Silent`. A term this member does
/// not lead is `Lost`, so a placement transfer is not counted as cut off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_placement_round_tells_silence_from_a_lost_term() {
    use crate::raft::group::driver::{Heard, Member};
    let mut led = led().await;
    let member = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    assert_eq!(member.heard_by_majority(led.term).await, Heard::Majority);
    assert_eq!(member.heard_by_majority(led.term + 1).await, Heard::Lost);
    isolate_leader(&led);
    assert_eq!(member.heard_by_majority(led.term).await, Heard::Silent);
    led.heal();
    led.cluster.net.unheard_candidates.lock().clear();
    led.cluster.stop().await;
}

/// 1 KiB records, written while one follower was cut off.
const CATCH_UP_RECORD: usize = 1024;

/// Write `records` records of 1 KiB while one follower is cut off, and
/// return that follower and the last index.
async fn leave_one_behind(led: &Led, records: usize) -> (String, u64) {
    let behind = led.followers().next().expect("a follower");
    led.cluster.net.cut.lock().insert(behind.clone());
    let record = Record {
        timestamp_micros: 1_700_000_000,
        payload: Bytes::from(vec![7u8; CATCH_UP_RECORD]),
        headers: None,
    };
    let mut left = records;
    while left > 0 {
        let n = left.min(1000);
        let batch = Batch {
            expected: None,
            trim: None,
            commit: false,
            records: vec![record.clone(); n],
            ack: AckAt::Flushed,
            term: None,
            producer: None,
            publisher: None,
        };
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .propose(batch)
            .await
            .expect("written");
        left -= n;
    }
    let last = eventually(|| {
        let status = led.status();
        let last = status.last_index?;
        (status.committed >= Some(last)).then_some(last)
    })
    .await;
    (behind, last)
}

/// A follower behind by 6,000 records of 1 KiB catches up in a few
/// appends of about 1 MiB each. openraft's default of 300 entries an
/// append would take 20.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_behind_by_small_records_catches_up_in_few_appends() {
    let mut led = led().await;
    let (_, last) = leave_one_behind(&led, 6000).await;
    led.cluster.net.appends.store(0, Relaxed);
    led.heal();
    led.cluster.committed_everywhere(0, last).await;
    let appends = led.cluster.net.appends.load(Relaxed);
    assert!(appends <= 10, "{appends} appends to catch up 6,000 records");
    led.cluster.stop().await;
}

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let at = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[at]
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    values.get(values.len() / 2).copied().unwrap_or(0.0)
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

/// One trial of the read benchmark: reads/s, p50 ms, p99 ms.
type Trial = (f64, f64, f64);

/// One reader's loop: confirm reads one after another until `until`.
async fn read_loop(led: Arc<Led>, shared: bool, until: Instant) -> Vec<Duration> {
    let member = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    let mut took = Vec::new();
    while Instant::now() < until {
        let start = Instant::now();
        if shared {
            led.engine
                .shard(&shard(0))
                .expect("a member here")
                .confirm_read(led.term)
                .await
                .expect("confirmed");
        } else {
            // A round per read: what `confirm_read` did before reads shared
            // rounds, without the lapsed-lease retry no run here needs.
            let (read, _) = member
                .raft()
                .get_read_log_id(ReadPolicy::ReadIndex)
                .await
                .expect("confirmed");
            assert_eq!(**read.committed_leader_id(), led.term);
        }
        took.push(start.elapsed());
    }
    took
}

/// Confirmed reads per second and latency, with a round per read and with
/// shared rounds, at several numbers of concurrent readers. The sides
/// alternate, and the one that goes first flips each round.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run by raft-read-perf.yml"]
async fn read_index_rounds_benchmark() {
    let seconds: f64 = env_or("RAFT_READ_BENCH_SECONDS", 5.0);
    let rounds: usize = env_or("RAFT_READ_BENCH_ROUNDS", 6);
    let readers = [1usize, 16, 128];
    let led = Arc::new(led().await);
    let member = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    // (shared, readers) -> per round: reads/s, p50 ms, p99 ms.
    let mut results: HashMap<(bool, usize), Vec<Trial>> = HashMap::new();
    for round in 0..rounds {
        let sides = if round % 2 == 0 {
            [false, true]
        } else {
            [true, false]
        };
        for shared in sides {
            for &n in &readers {
                let asked = member.read_rounds_asked();
                let until = Instant::now() + Duration::from_secs_f64(seconds);
                let tasks: Vec<_> = (0..n)
                    .map(|_| tokio::spawn(read_loop(Arc::clone(&led), shared, until)))
                    .collect();
                let mut took = Vec::new();
                for task in tasks {
                    took.extend(task.await.expect("reader"));
                }
                took.sort_unstable();
                let rate = took.len() as f64 / seconds;
                let (p50, p99) = (ms(percentile(&took, 0.5)), ms(percentile(&took, 0.99)));
                let side = if shared { "shared" } else { "per-read" };
                let per_round = if shared {
                    let asked = member.read_rounds_asked() - asked;
                    format!(
                        ", {:.1} reads a round",
                        took.len() as f64 / asked.max(1) as f64
                    )
                } else {
                    String::new()
                };
                println!(
                    "read round {round} {side} readers={n}: {rate:.0} reads/s, p50 {p50:.3} ms, p99 {p99:.3} ms{per_round}"
                );
                results
                    .entry((shared, n))
                    .or_default()
                    .push((rate, p50, p99));
            }
        }
    }
    println!("read summary (medians over {rounds} rounds of {seconds} s):");
    println!("| readers | side | reads/s | p50 ms | p99 ms |");
    println!("| --- | --- | --- | --- | --- |");
    for &n in &readers {
        for shared in [false, true] {
            let runs = &results[&(shared, n)];
            let side = if shared { "shared" } else { "per-read" };
            println!(
                "| {n} | {side} | {:.0} | {:.3} | {:.3} |",
                median(runs.iter().map(|run| run.0).collect()),
                median(runs.iter().map(|run| run.1).collect()),
                median(runs.iter().map(|run| run.2).collect()),
            );
        }
    }
    match Arc::try_unwrap(led) {
        Ok(mut led) => led.cluster.stop().await,
        Err(_) => panic!("a reader still holds the cluster"),
    }
}

/// How long a follower behind by `RAFT_CATCH_UP_RECORDS` records of 1 KiB
/// takes to catch up over a simulated 1 Gbit/s link, and in how many
/// appends, at openraft's default of 300 entries an append and at the
/// runtime's. A fresh cluster per run; the sides alternate.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run by raft-read-perf.yml"]
async fn catch_up_benchmark() {
    let records: usize = env_or("RAFT_CATCH_UP_RECORDS", 50_000);
    let rounds: usize = env_or("RAFT_CATCH_UP_ROUNDS", 4);
    let sides = [300u64, RuntimeConfig::default().append_entries];
    let mut results: HashMap<u64, Vec<(f64, u64)>> = HashMap::new();
    for round in 0..rounds {
        let order = if round % 2 == 0 {
            sides
        } else {
            [sides[1], sides[0]]
        };
        for entries in order {
            let mut led = super::commit::led_with(RuntimeConfig {
                append_entries: entries,
                ..timers()
            })
            .await;
            let (_, last) = leave_one_behind(&led, records).await;
            led.cluster.net.appends.store(0, Relaxed);
            led.cluster.net.gigabit.store(true, Relaxed);
            let start = Instant::now();
            led.heal();
            led.cluster.committed_everywhere(0, last).await;
            let took = start.elapsed().as_secs_f64();
            let appends = led.cluster.net.appends.load(Relaxed);
            println!(
                "catch-up round {round} entries={entries}: {records} records in {took:.3} s, {appends} appends"
            );
            results.entry(entries).or_default().push((took, appends));
            led.cluster.stop().await;
        }
    }
    println!("catch-up summary (medians over {rounds} rounds, {records} records of 1 KiB):");
    println!("| entries an append | seconds | appends | records/s |");
    println!("| --- | --- | --- | --- |");
    for entries in sides {
        let runs = &results[&entries];
        let took = median(runs.iter().map(|run| run.0).collect());
        let appends = median(runs.iter().map(|run| run.1 as f64).collect());
        println!(
            "| {entries} | {took:.3} | {appends:.0} | {:.0} |",
            records as f64 / took
        );
    }
}

/// A consumer-group write, which past the offset-rule marker takes no
/// offset. Answers its entry's index.
async fn write_group_entry(led: &Led) -> u64 {
    use felix_broker::{CreatedBy, CreationToken, GroupEntry, GroupOp};
    let write = GroupEntry {
        group: "g".to_owned(),
        op: GroupOp::Advance {
            cre: CreationToken {
                term: 0,
                index: 0,
                by: CreatedBy::Hydrate,
            },
            to: 1,
        },
    };
    led.engine
        .shard(&shard(0))
        .expect("a member here")
        .propose_group(led.term, 1_700_000_000, &write)
        .await
        .expect("written")
        .index
        .expect("an index")
}

/// **A read waits for a committed entry that takes no offset.** The entry
/// leaves the applied offset where it was, so a read that waited for the
/// offset alone would go ahead without it: on a follower, below a head
/// trim's floor; on a leader, without a group's last write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_waits_for_an_entry_that_takes_no_offset() {
    let mut led = super::commit::led_switched().await;
    let follower = led.followers().next().expect("a follower");
    for broker in [led.leader.broker.to_string(), follower] {
        let runtime = led.cluster.runtime(&broker);
        let member = runtime.group(&shard(0)).expect("group");
        eventually(|| {
            let status = runtime.status(&shard(0))?;
            let applied = member.commits().borrow().applied()?.index.get();
            (Some(applied) == led.status().last_index).then_some(status)
        })
        .await;

        let held = Arc::clone(&member.apply_hold).lock_owned().await;
        let end = member.commits().borrow().applied_end();
        let entry = write_group_entry(&led).await;
        eventually(|| (led.status().committed >= Some(entry)).then_some(())).await;
        let refused = runtime.read_barrier(&shard(0)).await;
        assert!(refused.is_err(), "{broker} read without the entry");
        if broker == *led.leader.broker {
            let refused = member.confirm_read(led.term).await;
            assert!(refused.is_err(), "{broker} confirmed without the entry");
        }

        drop(held);
        eventually(|| {
            let applied = member.commits().borrow().applied()?.index.get();
            (applied >= entry).then_some(())
        })
        .await;
        assert_eq!(runtime.read_barrier(&shard(0)).await, Ok(()), "{broker}");
        let now = member.commits().borrow().applied_end();
        assert_eq!(now, end, "the entry took an offset, so it proves nothing");
    }
    led.cluster.stop().await;
}

/// **A follower whose leader cannot name the entry leaves the read to the
/// leader**, rather than trust an offset that may not cover a trim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_of_a_leader_without_read_points_leaves_the_read_to_it() {
    let mut led = led().await;
    let follower = led.followers().next().expect("a follower");
    let runtime = led.cluster.runtime(&follower);
    assert_eq!(runtime.read_barrier(&shard(0)).await, Ok(()));
    led.cluster.net.no_read_points.store(true, Relaxed);
    assert_eq!(
        runtime.read_barrier(&shard(0)).await,
        Err(crate::raft::ReadRefused::OnLeader)
    );
    let leader = led.cluster.runtime(&led.leader.broker);
    assert_eq!(leader.read_barrier(&shard(0)).await, Ok(()));
    led.cluster.stop().await;
}
