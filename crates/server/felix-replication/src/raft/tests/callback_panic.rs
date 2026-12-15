//! #3709: openraft drops the join handle of the task that runs the state
//! machine, so a panic in an apply left the core waiting forever. The
//! member must stop on a storage failure instead, which the broker's
//! not-ready path reports.

use super::*;

/// No other test opens this group, so no parallel cluster can consume the
/// panic trigger, which is keyed on the group's log label.
const GROUP: u32 = 77;

/// **A panic in apply stops the member and says why.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_in_apply_stops_the_member() {
    let mut cluster = Cluster::new(true);
    cluster.form(GROUP).await;
    let committed = cluster.write(GROUP, b"before").await;
    cluster.committed_everywhere(GROUP, committed).await;

    // The log label the test cluster opens the group's logs under.
    *machine::PANIC_NEXT_APPLY.lock() = Some(format!("t/ns/orders/{GROUP}"));
    let leader = cluster.elected(GROUP).await;
    let member = cluster
        .runtime(&leader.broker)
        .group(&shard(GROUP))
        .expect("group");
    let write = member.raft().client_write(Command {
        offset_rule: false,
        packed: 0,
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
    });
    // The core stops mid-apply, so the write never answers.
    let _ = tokio::time::timeout(PATIENCE, write).await;

    let deadline = tokio::time::Instant::now() + PATIENCE;
    let failure = loop {
        let stopped = cluster
            .runtimes()
            .iter()
            .find_map(|runtime| runtime.storage_failure(&shard(GROUP)));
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
