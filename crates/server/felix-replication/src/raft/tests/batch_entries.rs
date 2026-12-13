//! A publish of several records as one Raft entry, once the fleet finalized
//! `raft_batch_entries`. See `docs/raft-batch-entries-design.md`.

use felix_storage::log::{Index, ReadRange, RecordMark};

use std::sync::atomic::{AtomicBool, Ordering};

use super::commit::{led, led_batched, led_batched_when, led_switched};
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
