//! The Raft path's syncs run off the runtime. A sync on the thread that polls
//! a vote, an append or a commit save stalls every task that thread runs, so
//! each must go to the blocking pool or the log's own flush thread.

use std::time::Duration;

use openraft::storage::RaftLogStorage;
use openraft::type_config::alias::VoteOf;
use openraft::vote::{RaftLeaderId, RaftVote};

use super::writes::append_flushed;
use super::{Codec, Types, log_id, normal};
use crate::raft_copy::LogMarkMode;
use crate::raft_copy::tests::{Root, SHARD, config, point};
use crate::raft_log::RaftLog;

fn raft_vote(term: u64, node: u64, committed: bool) -> VoteOf<Types> {
    let leader = <Types as openraft::RaftTypeConfig>::LeaderId::new(term, node);
    VoteOf::<Types>::from_leader_id(leader, committed)
}

fn syncs_here() -> u64 {
    crate::io::SYNCS.with(std::cell::Cell::get)
}

/// On a current-thread runtime every task runs on the test's thread, so a
/// sync counted there is one a broker's runtime worker would have issued.
#[tokio::test(flavor = "current_thread")]
async fn the_raft_write_path_syncs_nothing_on_the_runtime_thread() {
    for mode in [
        LogMarkMode::Exact,
        LogMarkMode::Batched(Duration::from_millis(10)),
    ] {
        let root = Root::new();
        let copies = root.open();
        let opened = copies
            .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", config())
            .await
            .expect("open copy");
        let mut log = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
            opened.log.clone(),
            Codec,
            crate::raft_log::TailBudget::process(),
        )
        .expect("a Raft log");
        log.mark_with(opened.marks.clone(), mode).expect("marks");
        let before = syncs_here();

        log.save_vote(&raft_vote(1, 1, false)).await.expect("vote");
        log.save_vote(&raft_vote(1, 1, true)).await.expect("vote");
        let entries: Vec<_> = (0..12).map(|index| normal(1, index, "x")).collect();
        append_flushed(&mut log, &entries).await;
        log.save_committed(Some(log_id(1, 8)))
            .await
            .expect("commit");
        log.truncate_after(Some(log_id(1, 9)))
            .await
            .expect("truncate");
        log.save_vote(&raft_vote(2, 2, true)).await.expect("vote");
        append_flushed(&mut log, &[normal(2, 10, "y"), normal(2, 11, "y")]).await;
        log.purge(log_id(1, 4)).await.expect("purge");
        log.drain_flushes().await.expect("the removal");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while root.marks_on_disk().expect("marks").log != Some(point(2, 11)) {
            assert!(tokio::time::Instant::now() < deadline, "no mark");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let on_runtime = syncs_here() - before;
        assert_eq!(on_runtime, 0, "{mode:?}: {on_runtime} syncs on the runtime");
        log.frame_store().close().await.expect("close");
    }
}
