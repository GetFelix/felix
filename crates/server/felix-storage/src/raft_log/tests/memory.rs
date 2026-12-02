//! [`MemLog`]: openraft's storage suite over it, what it keeps once entries
//! are applied, and what an empty one costs.

use openraft::StorageError;
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::TypeConfigExt;
use tempfile::TempDir;

use super::machine::Machine;
use super::{Types, blank, log_id, normal};
use crate::raft_log::memory::MemLog;

struct Builder;

impl StoreBuilder<Types, MemLog<Types>, Machine, TempDir> for Builder {
    async fn build(&self) -> Result<(TempDir, MemLog<Types>, Machine), StorageError<Types>> {
        let dir = tempfile::tempdir().expect("dir");
        let machine = Machine::open(dir.path());
        Ok((dir, MemLog::new(usize::MAX), machine))
    }
}

#[test]
fn a_memory_log_passes_the_whole_storage_suite() {
    Types::run(async {
        Suite::test_all(Builder).await.expect("suite");
    });
}

async fn indexes(log: &mut MemLog<Types>) -> Vec<u64> {
    log.try_get_log_entries(..)
        .await
        .expect("read")
        .iter()
        .map(|entry| entry.index())
        .collect()
}

async fn append(log: &mut MemLog<Types>, from: u64, to: u64) {
    let entries = (from..to).map(|index| normal(1, index, "x"));
    log.append(entries, IOFlushed::noop())
        .await
        .expect("append");
}

#[tokio::test]
async fn a_memory_log_keeps_only_the_newest_entries_past_applied() {
    let mut log = MemLog::<Types>::new(3);
    log.append([blank(0, 0)], IOFlushed::noop())
        .await
        .expect("append");
    append(&mut log, 1, 10).await;
    // Nothing is applied, so nothing goes, however far past `keep`.
    assert_eq!(indexes(&mut log).await, (0..10).collect::<Vec<_>>());

    // Applied entries go, oldest first, but never one not yet applied.
    log.applied(5);
    assert_eq!(indexes(&mut log).await, vec![6, 7, 8, 9]);
    let state = log.get_log_state().await.expect("state");
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 5)));
    assert_eq!(state.last_log_id, Some(log_id(1, 9)));

    log.applied(9);
    assert_eq!(indexes(&mut log).await, vec![7, 8, 9]);

    // An append past `keep` pushes out the oldest applied entries.
    append(&mut log, 10, 12).await;
    assert_eq!(indexes(&mut log).await, vec![9, 10, 11]);
    log.applied(11);
    assert_eq!(indexes(&mut log).await, vec![9, 10, 11]);

    // An older applied index, or openraft purging below what went, changes
    // nothing.
    log.applied(2);
    log.purge(log_id(1, 4)).await.expect("purge");
    assert_eq!(indexes(&mut log).await, vec![9, 10, 11]);
    let state = log.get_log_state().await.expect("state");
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 8)));
}

#[tokio::test]
async fn an_append_that_leaves_a_hole_is_refused() {
    let mut log = MemLog::<Types>::new(3);
    append(&mut log, 0, 2).await;
    let refused = log
        .append([normal(1, 3, "x")], IOFlushed::noop())
        .await
        .expect_err("a hole");
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(indexes(&mut log).await, vec![0, 1]);
}

/// What an empty log costs, so a memory group's budget can count it.
const EMPTY_BUDGET: usize = 256;

#[tokio::test]
async fn an_empty_memory_log_holds_no_entry_buffer() {
    let log = MemLog::<Types>::new(1024);
    let held = log.held_bytes() + size_of::<MemLog<Types>>();
    println!("an empty MemLog holds {held} bytes");
    assert!(held <= EMPTY_BUDGET, "{held} bytes");

    // A burst grows the buffer; once it is applied and dropped the buffer
    // goes back down, so an idle log does not keep its peak.
    let mut log = MemLog::<Types>::new(4);
    append(&mut log, 0, 10_000).await;
    let peak = log.held_bytes();
    log.applied(9_999);
    assert_eq!(indexes(&mut log).await, vec![9_996, 9_997, 9_998, 9_999]);
    let idle = log.held_bytes();
    assert!(
        idle * 100 < peak,
        "{idle} bytes held after a {peak} byte peak"
    );
}
