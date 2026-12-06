//! #3709: openraft drops the join handle of the task that runs the state
//! machine, so a panic in an apply left the core waiting forever. The
//! member must stop on a storage failure instead, which the broker's
//! not-ready path reports.

use super::*;

/// **A panic in apply stops the member and says why.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_in_apply_stops_the_member() {
    let mut cluster = Cluster::new(true);
    cluster.form(77).await;
    let committed = cluster.write(77, b"before").await;
    cluster.committed_everywhere(77, committed).await;

    // The log label the test cluster opens group 77's logs under.
    *machine::PANIC_NEXT_APPLY.lock() = Some("t/ns/orders/77".to_owned());
    let leader = cluster.elected(77).await;
    let member = cluster
        .runtime(&leader.broker)
        .group(&shard(77))
        .expect("group");
    let _ = member
        .raft()
        .client_write(Command {
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from_static(b"panics"),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
            cond: None,
        })
        .await;

    let deadline = tokio::time::Instant::now() + PATIENCE;
    let failure = loop {
        let stopped = cluster
            .runtimes()
            .iter()
            .find_map(|runtime| runtime.storage_failure(&shard(77)));
        if let Some(failure) = stopped {
            break failure;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no member stopped after an apply panicked"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(
        failure.contains("state machine apply panicked: apply asked to panic"),
        "{failure}"
    );
}
