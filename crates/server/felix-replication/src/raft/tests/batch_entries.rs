//! A publish of several records as one Raft entry, once the fleet finalized
//! `raft_batch_entries`. See `docs/raft-batch-entries-design.md`.

use felix_storage::log::{Index, ReadRange, RecordMark};

use std::sync::atomic::{AtomicBool, Ordering};

use super::commit::{led, led_batched, led_batched_by, led_batched_when, led_switched};
use super::*;

/// The offsets the entry at `index` takes in `broker`'s log of shard 0.
fn taken(cluster: &Cluster, broker: &str, index: u64) -> u64 {
    let log = &cluster.logs[&(broker.to_string(), 0)];
    let at = |index| log.start_of(index).expect("read").expect("held").end;
    at(Index::new(index + 1)) - at(Index::new(index))
}

/// What a reader of `broker`'s log of shard 0 gets from `from` on.
async fn read(cluster: &Cluster, broker: &str, from: u64) -> Vec<(u64, RecordMark)> {
    let log = &cluster.logs[&(broker.to_string(), 0)];
    let range = ReadRange {
        start: from,
        max_bytes: 1 << 20,
    };
    let page = log.read_range(range).await.expect("read");
    page.records
        .into_iter()
        .map(|record| (record.offset, record.mark))
        .collect()
}

/// Wait until every member applied through `index`, then check that its
/// commit table counts the same end as its log.
async fn applied_everywhere(cluster: &Cluster, index: u64) {
    cluster.committed_everywhere(0, index).await;
    for broker in BROKERS {
        eventually(|| (cluster.last_applied(broker, 0)?.index >= Index::new(index)).then_some(()))
            .await;
        let log = &cluster.logs[&(broker.to_string(), 0)];
        let group = cluster.runtime(broker).group(&shard(0)).expect("group");
        assert_eq!(
            group.commits().borrow().applied_end(),
            log.next_position().1,
            "{broker}: the commit table and the log agree"
        );
    }
}

/// **With the fleet finalized, a publish of three records is one entry
/// that takes three offsets on every member.** The answer spans all three,
/// a reader on any member gets each record at its own offset, and the next
/// publish starts after them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finalized_fleet_writes_a_publish_as_one_entry() {
    let mut led = led_batched().await;
    let written = led.propose(3).await;
    let index = written.index.expect("proposed here");
    assert_eq!(written.end - written.first, 3, "{written:?}");
    let next = led.propose(1).await;
    assert_eq!(next.first, written.end);
    assert_eq!(next.index, Some(index + 1), "one entry for the three");
    applied_everywhere(&led.cluster, index + 1).await;
    for broker in BROKERS {
        assert_eq!(taken(&led.cluster, broker, index), 3, "{broker}");
        let offsets: Vec<_> = read(&led.cluster, broker, written.first)
            .await
            .into_iter()
            .map(|(offset, mark)| {
                assert_eq!(mark, RecordMark::None, "{broker}: a plain record");
                offset
            })
            .collect();
        let expected: Vec<_> = (written.first..next.end).collect();
        assert_eq!(offsets, expected, "{broker}");
    }
    led.cluster.stop().await;
}

/// **Until the fleet finalizes, a publish is an entry per record**, which a
/// member that predates batch entries applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unfinalized_fleet_writes_an_entry_per_record() {
    for switched in [false, true] {
        let mut led = if switched {
            led_switched().await
        } else {
            led().await
        };
        let written = led.propose(3).await;
        let index = written.index.expect("proposed here");
        assert_eq!(written.end - written.first, 3, "{written:?}");
        let next = led.propose(1).await;
        assert_eq!(next.index, Some(index + 1));
        applied_everywhere(&led.cluster, index + 1).await;
        for broker in BROKERS {
            for at in index - 2..=index {
                assert_eq!(taken(&led.cluster, broker, at), 1, "{broker}: {at}");
            }
        }
        led.cluster.stop().await;
    }
}

/// **Entries proposed before the fleet finalized still apply as before
/// beside batch entries.** The log holds a publish as an entry per record,
/// then the gate opens and the next publish is one entry. A member away for
/// both replays the whole run and counts every offset as the others did.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn old_entries_and_batch_entries_apply_alike_on_every_member() {
    let gate = Arc::new(AtomicBool::new(false));
    let mut led = led_batched_when(Arc::clone(&gate)).await;
    let follower = led.followers().next().expect("a follower");
    led.cluster.net.cut.lock().insert(follower);
    let old = led.propose(3).await;
    gate.store(true, Ordering::Release);
    let batch = led.propose(4).await;
    let after = led.propose(1).await;
    let (old_at, batch_at) = (old.index.expect("index"), batch.index.expect("index"));
    assert_eq!(batch_at, old_at + 1, "the batch is one entry");
    assert_eq!(after.index, Some(batch_at + 1));
    led.heal();
    applied_everywhere(&led.cluster, batch_at + 1).await;
    let expected: Vec<_> = (old.first..after.end).collect();
    for broker in BROKERS {
        let offsets: Vec<_> = read(&led.cluster, broker, old.first)
            .await
            .into_iter()
            .map(|(offset, _)| offset)
            .collect();
        assert_eq!(offsets, expected, "{broker}");
        for at in old_at - 2..=old_at {
            assert_eq!(taken(&led.cluster, broker, at), 1, "{broker}: {at}");
        }
        assert_eq!(taken(&led.cluster, broker, batch_at), 4, "{broker}");
    }
    led.cluster.stop().await;
}

/// **A conditional publish of several records is one entry, decided once at
/// its base offset.** Expected where the log ends, all three land; expected
/// anywhere else, none do and the log does not move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conditional_publish_lands_whole_or_not_at_all() {
    let mut led = led_batched().await;
    let shard = led.engine.shard(&shard(0)).expect("a member here");
    let batch = |at| Batch {
        expected: Some(at),
        trim: None,
        commit: false,
        records: vec![
            Record {
                timestamp_micros: 1_700_000_000,
                payload: Bytes::from_static(b"piece"),
                headers: None,
            };
            3
        ],
        ack: AckAt::Flushed,
        term: shard.open_term(),
        producer: None,
        publisher: None,
    };
    let at = led.propose(1).await.end;
    let written = shard.propose(batch(at)).await.expect("written");
    assert_eq!((written.first, written.end), (at, at + 3));
    let index = written.index.expect("proposed here");
    let missed = shard.propose(batch(at)).await;
    assert!(missed.is_err(), "{missed:?}");
    let after = led.propose(1).await;
    assert_eq!(after.first, at + 3, "the miss took no offset");
    applied_everywhere(&led.cluster, after.index.expect("index")).await;
    for broker in BROKERS {
        assert_eq!(taken(&led.cluster, broker, index), 3, "{broker}");
    }
    led.cluster.stop().await;
}

/// Three records proposed on `engine`'s member of shard 0 as one publish,
/// conditional on `expected` or idempotent as `producer`.
fn three(expected: Option<u64>, producer: Option<Sequenced>, term: Option<u64>) -> Batch {
    Batch {
        expected,
        trim: None,
        commit: false,
        records: vec![
            Record {
                timestamp_micros: 1_700_000_000,
                payload: Bytes::from_static(b"batched"),
                headers: None,
            };
            3
        ],
        ack: AckAt::Flushed,
        term,
        producer,
        publisher: None,
    }
}

/// The payloads a reader of `broker`'s log of shard 0 gets from `from` on.
async fn payloads(cluster: &Cluster, broker: &str, from: u64) -> Vec<Bytes> {
    let log = &cluster.logs[&(broker.to_string(), 0)];
    let range = ReadRange {
        start: from,
        max_bytes: 1 << 20,
    };
    let page = log.read_range(range).await.expect("read");
    page.records
        .into_iter()
        .map(|record| record.payload)
        .collect()
}

/// An engine on `leader`, once it has opened the shard: its term and end.
async fn opened(cluster: &Cluster, leader: &MemberId) -> (RaftEngine, u64) {
    let runtime = cluster.runtime(&leader.broker);
    let term = runtime.status(&shard(0)).expect("status").term;
    let engine = RaftEngine::new(runtime);
    eventually(|| {
        (engine.shard(&shard(0)).and_then(|raft| raft.open_term()) == Some(term)).then_some(())
    })
    .await;
    (engine, term)
}

/// **A reader that starts inside a batch entry gets the rest of it**, from
/// the offset it asked for, on every member.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_from_inside_a_batch_entry_starts_at_its_offset() {
    let mut led = led_batched().await;
    let written = led.propose(4).await;
    let index = written.index.expect("proposed here");
    applied_everywhere(&led.cluster, index).await;
    for broker in BROKERS {
        for from in written.first + 1..written.end {
            let offsets: Vec<_> = read(&led.cluster, broker, from)
                .await
                .into_iter()
                .map(|(offset, _)| offset)
                .collect();
            let expected: Vec<_> = (from..written.end).collect();
            assert_eq!(offsets, expected, "{broker} from {from}");
        }
    }
    led.cluster.stop().await;
}

/// **A member whose own gate is shut applies a leader's batch entry, and
/// once it leads it proposes an entry per record.** Only the leader's split
/// reads the gate, so a fleet partway through finalizing, where a follower
/// has not yet heard, agrees on every offset either way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_with_the_gate_shut_applies_batch_entries_and_proposes_per_record() {
    let gates: HashMap<&str, Arc<AtomicBool>> = BROKERS
        .iter()
        .map(|broker| (*broker, Arc::new(AtomicBool::new(true))))
        .collect();
    let mut led = led_batched_by(|broker| Arc::clone(&gates[broker])).await;
    for follower in led.followers() {
        gates[follower.as_str()].store(false, Ordering::Release);
    }
    let batch = led.propose(3).await;
    let batch_at = batch.index.expect("proposed here");
    applied_everywhere(&led.cluster, batch_at).await;
    for broker in BROKERS {
        assert_eq!(taken(&led.cluster, broker, batch_at), 3, "{broker}");
    }

    let old = led.leader.broker.to_string();
    led.cluster.net.muted.lock().insert(old.clone());
    *led.cluster.net.cut.lock() = HashSet::from([old.clone()]);
    led.cluster.write(0, b"theirs").await;
    let next = led.cluster.elected(0).await;
    assert_ne!(next.broker.as_ref(), old.as_str());
    led.heal();
    let (engine, term) = opened(&led.cluster, &next).await;
    let shard = engine.shard(&shard(0)).expect("a member here");
    let written = shard
        .propose(three(None, None, Some(term)))
        .await
        .expect("written");
    let last = written.index.expect("proposed here");
    assert_eq!(written.end - written.first, 3, "{written:?}");
    applied_everywhere(&led.cluster, last).await;
    let expected: Vec<_> = (batch.first..written.end).collect();
    for broker in BROKERS {
        for at in last - 2..=last {
            assert_eq!(taken(&led.cluster, broker, at), 1, "{broker}: {at}");
        }
        let offsets: Vec<_> = read(&led.cluster, broker, batch.first)
            .await
            .into_iter()
            .map(|(offset, _)| offset)
            .collect();
        assert_eq!(offsets, expected, "{broker}");
    }
    led.cluster.stop().await;
}

/// **A conditional or idempotent batch entry a leader change cuts is lost
/// whole, and its resend lands whole.** The old leader wrote it on no
/// follower; the next leader commits another record at its offset and the
/// old leader's copy is truncated. No member holds any of its records, and
/// the resend to the new leader is one entry of all three.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_entry_cut_by_a_leader_change_is_lost_whole_and_resent_whole() {
    for idempotent in [false, true] {
        let mut led = led_batched().await;
        let producer = idempotent.then_some(Sequenced {
            producer_id: 41,
            sequence: 0,
            position: 0,
            len: 3,
            per_record: false,
        });
        let at = led.propose(1).await.end;
        let old = led.leader.broker.to_string();
        let log = &led.cluster.logs[&(old.clone(), 0)];
        let (before, _) = log.next_position();
        led.cut_followers();
        let shard_here = led.engine.shard(&shard(0)).expect("a member here");
        let expected = (!idempotent).then_some(at);
        let cut =
            tokio::spawn(async move { shard_here.propose(three(expected, producer, None)).await });
        eventually(|| (log.next_position().0 > before).then_some(())).await;

        led.cluster.net.muted.lock().insert(old.clone());
        *led.cluster.net.cut.lock() = HashSet::from([old.clone()]);
        let theirs = led.cluster.write(0, b"theirs").await;
        let next = led.cluster.elected(0).await;
        assert_ne!(next.broker.as_ref(), old.as_str());
        led.heal();
        // Answered once written on the old leader, or refused; either way
        // the publisher waits on a commit that never comes.
        let _ = cut.await.expect("the proposal");
        led.cluster.committed_everywhere(0, theirs).await;
        for broker in BROKERS {
            eventually(|| {
                (led.cluster.last_applied(broker, 0)?.index >= Index::new(theirs)).then_some(())
            })
            .await;
            let held = payloads(&led.cluster, broker, at).await;
            assert_eq!(
                held,
                [Bytes::from_static(b"theirs")],
                "idempotent {idempotent}: {broker} holds none of the cut batch"
            );
        }

        let (engine, term) = opened(&led.cluster, &next).await;
        let shard = engine.shard(&shard(0)).expect("a member here");
        let end = shard.read_bound();
        let expected = (!idempotent).then_some(end);
        let resent = shard
            .propose(three(expected, producer, Some(term)))
            .await
            .expect("written");
        assert_eq!(
            (resent.first, resent.end),
            (end, end + 3),
            "idempotent {idempotent}"
        );
        let index = resent.index.expect("proposed here");
        applied_everywhere(&led.cluster, index).await;
        for broker in BROKERS {
            assert_eq!(taken(&led.cluster, broker, index), 3, "{broker}");
        }
        led.cluster.stop().await;
    }
}

/// **A member behind a purge installs a snapshot that ends at a batch
/// entry, and resumes at the entry's end offset.** The others snapshot and
/// purge their logs exactly through the entry, so the follower they left
/// behind can only take the snapshot their leader sends. Its log then
/// continues at the offset where the leader puts the next publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_ending_at_a_batch_entry_installs_at_its_end_offset() {
    let mut led = led_batched().await;
    let behind = led.followers().next().expect("a follower");
    led.cluster.net.cut.lock().insert(behind.clone());
    led.cluster.net.muted.lock().insert(behind.clone());
    let batch = led.propose(5).await;
    let index = batch.index.expect("proposed here");
    let holders: Vec<String> = BROKERS
        .iter()
        .map(|broker| broker.to_string())
        .filter(|broker| *broker != behind)
        .collect();
    for broker in &holders {
        eventually(|| {
            (led.cluster.last_applied(broker, 0)?.index >= Index::new(index)).then_some(())
        })
        .await;
        led.cluster.snapshot(broker, 0, index).await;
        let member = led.cluster.runtime(broker).group(&shard(0)).expect("group");
        member
            .raft()
            .trigger()
            .purge_log(index)
            .await
            .expect("purge");
        eventually(|| led.cluster.purged(broker, 0).filter(|at| *at >= index)).await;
    }
    // What a leader whose log is purged past a member sends it.
    let group = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    let snapshot = group.raft().get_snapshot().await.expect("read");
    let snapshot = snapshot.expect("snapshot");
    assert_eq!(snapshot.meta.last_log_id.map(|id| id.index), Some(index));
    let leads = LeaderIdOf::<ShardTypes>::new(group.status().term, led.leader.clone());
    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leads, true);
    let installed = led
        .cluster
        .runtime(&behind)
        .group(&shard(0))
        .expect("group");
    installed
        .raft()
        .install_full_snapshot(vote, snapshot)
        .await
        .expect("install");
    let table = installed.commits().borrow().clone();
    assert_eq!(table.applied().map(|at| at.index), Some(Index::new(index)));
    assert_eq!(
        table.applied_end(),
        batch.end,
        "{behind}: the snapshot ends at the entry's last offset"
    );

    // Its log restarts after the entry, at the entry's end offset, where
    // the leader puts the next publish.
    let log = &led.cluster.logs[&(behind.clone(), 0)];
    assert_eq!(log.next_position(), (Index::new(index + 1), batch.end));
    let after = led.propose(2).await;
    assert_eq!(after.first, batch.end, "the next publish follows the entry");
    led.heal();
    led.cluster.stop().await;
}
