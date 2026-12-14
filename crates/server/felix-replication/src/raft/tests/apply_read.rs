//! Apply reads committed entries back through the log reader. Those it has
//! not applied yet stay in the tail cache, so it reads them from memory
//! however far commit runs ahead (#3428).

use super::*;

fn command(payload: Bytes) -> Command {
    Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 1_700_000_000,
        payload,
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
        cond: None,
    }
}

/// A lone member's writes commit at once. With apply held, 10 MB of them
/// stay in memory past the 4 MiB the cache keeps of applied entries, and
/// once applied they go back down to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn entries_still_to_apply_stay_in_memory() {
    let cluster = Cluster::new(false);
    let runtime = cluster.runtime("a");
    let log = open_log(cluster.root.path(), "a", 0, log_config());
    runtime.open(group(0), 1, log).await.expect("open");
    runtime
        .initialize(&shard(0), [MemberId::new("a", 1)].into())
        .await
        .expect("initialize");
    eventually(|| {
        let status = runtime.status(&shard(0))?;
        (status.role == Role::Leader).then_some(())
    })
    .await;
    let member = runtime.group(&shard(0)).expect("group");
    member
        .raft()
        .client_write(command(Bytes::from_static(b"first")))
        .await
        .expect("a write");

    let held = Arc::clone(&member.apply_hold).lock_owned().await;
    let payload = Bytes::from(vec![7u8; 100_000]);
    let writes: Vec<_> = (0..100)
        .map(|_| {
            let member = Arc::clone(&member);
            let payload = payload.clone();
            tokio::spawn(async move { member.raft().client_write(command(payload)).await })
        })
        .collect();
    eventually(|| (runtime.tail_cache_bytes() >= 9_000_000).then_some(())).await;

    drop(held);
    for write in writes {
        write.await.expect("the write").expect("written");
    }
    member
        .raft()
        .client_write(command(Bytes::from_static(b"last")))
        .await
        .expect("a write");
    let held = runtime.tail_cache_bytes();
    assert!(held <= 5 << 20, "applied entries kept: {held} bytes");
    runtime.shutdown().await;
}
