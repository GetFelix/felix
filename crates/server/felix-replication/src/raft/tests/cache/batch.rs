//! A cache shard's writes drained together go as one entry once the fleet
//! finalized `raft_batch_entries`. Each write's version is the entry's base
//! offset plus its place, refused or not. See
//! `docs/raft-batch-entries-design.md`, "Consumer groups and cache shards".

use felix_storage::log::Offset;

use super::*;

fn put_absent(key: &str, value: &'static [u8], sequence: u64) -> CacheCommand {
    CacheCommand::Put {
        key: key.into(),
        value: Bytes::from_static(value),
        expires_at: 0,
        cond: Condition::Absent,
        request: request(sequence),
    }
}

/// A cluster whose members propose batch entries, formed. Both fleet
/// features are finalized.
async fn batching() -> Cluster {
    let mut cluster = Cluster::new(true);
    for runtime in cluster.runtimes() {
        runtime.propose_batch_entries_when(|| true);
        runtime.propose_cache_batch_entries_when(|| true);
    }
    cluster.form(N).await;
    cluster
}

/// `broker`'s log of the cache shard: its next index and offset.
fn next_position(cluster: &Cluster, broker: &str) -> (Index, Offset) {
    cluster.logs[&(broker.to_string(), N)].next_position()
}

/// Hold the leader's next drain at its stamp, queue `writes` behind it in
/// order, then let both go. Returns the held write's answer, the others'
/// in order, and the leader's log position from before the held write.
async fn behind_a_held_write(
    cluster: &Cluster,
    writes: Vec<CacheCommand>,
) -> (Answer, Vec<Answer>, (Index, Offset)) {
    use std::sync::atomic::Ordering::Relaxed;
    let (_, group) = leading(cluster).await;
    let before = next_position(cluster, &group.member.broker);
    let gate = Arc::clone(&group.gate);
    let shut = gate.shut.lock().await;
    let stamped = gate.stamped.load(Relaxed);
    let held = {
        let group = Arc::clone(&group);
        tokio::spawn(async move { group.cache_write(put("held", b"h", 1), 0, PATIENCE).await })
    };
    eventually(|| (gate.stamped.load(Relaxed) > stamped).then_some(())).await;
    // `join_all` polls each write once, in order, before any is answered:
    // the first poll queues it, so the queue holds them in this order.
    let queued = futures::future::join_all(
        writes
            .into_iter()
            .map(|command| group.cache_write(command, 0, PATIENCE)),
    );
    let release = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(shut);
    };
    let (answers, ()) = tokio::join!(queued, release);
    let held = held.await.expect("task").expect("held write");
    let answers = answers
        .into_iter()
        .map(|answer| answer.expect("write"))
        .collect();
    (held, answers, before)
}

/// **Writes queued while the leader appends go as one entry, each at its
/// own offset.** Four writes behind a held one take one entry and four
/// consecutive versions. The refused put-if-absent takes its offset too, so
/// the put after it is two past the first, and every member counts the
/// same offsets and holds the same answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_drained_together_are_one_entry_with_consecutive_versions() {
    let mut cluster = batching().await;
    let writes = vec![
        put("a", b"one", 2),
        put_absent("a", b"two", 3),
        put("b", b"three", 4),
        add("n", 1, 5),
    ];
    let (held, answers, (index, offset)) = behind_a_held_write(&cluster, writes).await;
    let Answer::Written { version: first } = answers[0] else {
        panic!("{answers:?}");
    };
    assert_eq!(held, Answer::Written { version: first - 1 });
    assert_eq!(
        answers,
        vec![
            Answer::Written { version: first },
            Answer::Refused {
                version: Some(first)
            },
            Answer::Written { version: first + 2 },
            Answer::Sum(1),
        ]
    );
    assert_eq!(first - 1, offset, "the held write is the next offset");
    // The held write's entry, then one for the four.
    let last = index.forward(1);
    cluster.committed_everywhere(N, last.get()).await;
    agreed(&cluster).await;
    for broker in BROKERS {
        eventually(|| {
            let applied = cluster.last_applied(broker, N)?;
            (applied.index >= last).then_some(())
        })
        .await;
        assert_eq!(
            next_position(&cluster, broker),
            (index.forward(2), first + 4),
            "{broker}: two entries, five offsets"
        );
        let member = cluster.runtime(broker).group(&shard(N)).expect("group");
        let cache = member.cache().read();
        assert_eq!(cache.answer(7, 3), Some(answers[1]), "{broker}");
        assert_eq!(cache.answer(7, 4), Some(answers[2]), "{broker}");
        assert_eq!(cache.applied(), first + 3, "{broker}");
    }
    cluster.stop().await;
}

/// **A watch resumes inside a batch.** Replayed from the log, a resume at
/// the batch's first offset gets both puts at their own offsets, and one
/// past it gets only the second: the refused write's offset holds no
/// change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_watch_resumes_from_an_offset_inside_a_batch() {
    let mut cluster = batching().await;
    let writes = vec![
        put("a", b"one", 2),
        put_absent("a", b"two", 3),
        put("b", b"three", 4),
    ];
    let (_, answers, (index, _)) = behind_a_held_write(&cluster, writes).await;
    let Answer::Written { version: first } = answers[0] else {
        panic!("{answers:?}");
    };
    let (_, group) = leading(&cluster).await;
    // The held write's entry, then one for the three.
    assert_eq!(
        next_position(&cluster, &group.member.broker),
        (index.forward(2), first + 3)
    );
    let tail = group.cache().read().applied() + 1;
    assert_eq!(tail, first + 3);
    let offsets = |changes: Option<Vec<super::super::super::cache::Change>>| {
        changes
            .expect("kept in the log")
            .into_iter()
            .map(|change| (change.key, change.offset))
            .collect::<Vec<_>>()
    };
    let from_first = group.replay_from_log(first, tail).await.expect("read");
    assert_eq!(
        offsets(from_first),
        vec![("a".to_string(), first), ("b".to_string(), first + 2)]
    );
    let from_refused = group.replay_from_log(first + 1, tail).await.expect("read");
    assert_eq!(offsets(from_refused), vec![("b".to_string(), first + 2)]);
    cluster.stop().await;
}

/// **A snapshot past a batch carries its end, and a restart from it gives
/// out no version twice.** The snapshot's next offset is not one past its
/// index once an entry holds several writes, so it is stored with the
/// data, the log restarts there after the purge, and the next write takes
/// the offset after the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_past_a_batch_resumes_its_offsets() {
    let mut cluster = batching().await;
    let writes = vec![put("a", b"one", 2), put("b", b"two", 3), add("n", 1, 4)];
    let (_, answers, _) = behind_a_held_write(&cluster, writes).await;
    let Answer::Written { version: first } = answers[0] else {
        panic!("{answers:?}");
    };
    let (_, group) = leading(&cluster).await;
    let last = next_position(&cluster, &group.member.broker).0.get() - 1;
    cluster.committed_everywhere(N, last).await;
    for broker in BROKERS {
        cluster.snapshot(broker, N, last).await;
        let member = cluster.runtime(broker).group(&shard(N)).expect("group");
        let stored = member.raft().get_snapshot().await.expect("read");
        let data = stored.expect("snapshot").snapshot.bytes;
        let end = super::super::super::cache::cache_snapshot_end(&data).map(|end| end.end);
        assert_eq!(
            end,
            Some(first + 3),
            "{broker}: the snapshot carries its end"
        );
        member
            .raft()
            .trigger()
            .purge_log(last)
            .await
            .expect("purge");
        eventually(|| cluster.purged(broker, N).filter(|purged| *purged >= last)).await;
    }
    let before = agreed(&cluster).await;

    cluster.stop().await;
    cluster.start(true);
    for runtime in cluster.runtimes() {
        runtime.propose_cache_batch_entries_when(|| true);
    }
    cluster.open(N).await;
    cluster.elected(N).await;
    for broker in BROKERS {
        eventually(|| (state(&cluster, broker) == before).then_some(())).await;
        let member = cluster.runtime(broker).group(&shard(N)).expect("group");
        assert!(member.cache().read().applied() >= first + 2, "{broker}");
    }
    let (_, group) = leading(&cluster).await;
    let answer = group
        .cache_write(put("c", b"after", 5), 0, PATIENCE)
        .await
        .expect("write");
    let Answer::Written { version } = answer else {
        panic!("{answer:?}");
    };
    // Past the batch and the new term's blank, never inside the batch.
    assert!(version > first + 2, "{version} after {first}");
    agreed(&cluster).await;
    cluster.stop().await;
}

/// **Without `raft_cache_batch_entries`, each write is an entry**, even
/// with `raft_batch_entries` finalized: a member that has only that
/// feature refuses a packed cache entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_the_cache_gate_shut_each_write_is_an_entry() {
    let mut cluster = Cluster::new(true);
    for runtime in cluster.runtimes() {
        runtime.propose_batch_entries_when(|| true);
    }
    cluster.form(N).await;
    let writes = vec![put("a", b"one", 2), put("b", b"two", 3)];
    let (_, answers, (index, offset)) = behind_a_held_write(&cluster, writes).await;
    assert_eq!(
        answers,
        vec![
            Answer::Written {
                version: offset + 1
            },
            Answer::Written {
                version: offset + 2
            },
        ]
    );
    let leader = cluster.elected(N).await;
    assert_eq!(
        next_position(&cluster, &leader.broker),
        (index.forward(3), offset + 3)
    );
    cluster.stop().await;
}

/// **A packed entry keeps the last write's token**, so a leader that loses
/// its term can still tell the entry was written, and the first token is
/// dropped with the packing.
#[test]
fn a_packed_entry_keeps_the_last_writes_token() {
    use super::super::super::propose::{Unstamped, pack_cache, split_cache};
    let write = || Unstamped {
        command: CacheCommand::Watched,
        ttl: 0,
    };
    let (proposal, waiting) = split_cache(vec![write(), write(), write()], true).expect("split");
    assert!(waiting.first.is_none());
    let commands = proposal.commands();
    assert!(commands[0].written.is_some());
    assert!(commands[1].written.is_none());
    assert!(commands[2].written.is_some());
    let packed = pack_cache(commands.to_vec());
    assert!(packed.written.is_some());
}

/// **A replay that starts from a stored snapshot past a batch counts
/// offsets from the end the snapshot carries.** The log holds the entries
/// above the snapshot, and the one write there is at the offset after the
/// batch, not at its index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replay_from_a_snapshot_past_a_batch_keeps_true_offsets() {
    let mut cluster = batching().await;
    let writes = vec![put("a", b"one", 2), put("b", b"two", 3), add("n", 1, 4)];
    let (_, answers, _) = behind_a_held_write(&cluster, writes).await;
    let Answer::Written { version: first } = answers[0] else {
        panic!("{answers:?}");
    };
    let (_, group) = leading(&cluster).await;
    let last = next_position(&cluster, &group.member.broker).0.get() - 1;
    cluster.committed_everywhere(N, last).await;
    cluster.snapshot(&group.member.broker, N, last).await;
    let after = write(&cluster, 1_000, put("c", b"after", 5)).await;
    cluster.committed_everywhere(N, after).await;
    let tail = group.cache().read().applied() + 1;
    assert_eq!(tail, first + 4);
    let replayed = group
        .replay_from_log(first + 3, tail)
        .await
        .expect("read")
        .expect("kept in the log")
        .into_iter()
        .map(|change| (change.key, change.offset))
        .collect::<Vec<_>>();
    assert_eq!(replayed, vec![("c".to_string(), first + 3)]);
    cluster.stop().await;
}
