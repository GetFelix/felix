//! [`MemLog`]: openraft's storage suite over it, what it keeps once entries
//! are applied, and what an empty one costs.

use std::num::NonZeroUsize;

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
        Ok((dir, MemLog::for_suite(keep(usize::MAX)), machine))
    }
}

#[test]
fn a_memory_log_passes_the_whole_storage_suite() {
    Types::run(async {
        Suite::test_all(Builder).await.expect("suite");
    });
}

fn keep(entries: usize) -> NonZeroUsize {
    NonZeroUsize::new(entries).expect("keep")
}

async fn indexes(log: &mut MemLog<Types>) -> Vec<u64> {
    log.held()
}

async fn read(log: &mut MemLog<Types>, start: u64, end: u64) -> std::io::Result<Vec<u64>> {
    let entries = log.try_get_log_entries(start..end).await?;
    Ok(entries.iter().map(|entry| entry.index()).collect())
}

async fn append(log: &mut MemLog<Types>, from: u64, to: u64) {
    let entries = (from..to).map(|index| normal(1, index, "x"));
    log.append(entries, IOFlushed::noop())
        .await
        .expect("append");
}

#[tokio::test]
async fn a_memory_log_keeps_only_the_newest_entries_past_applied() {
    let mut log = MemLog::<Types>::new(keep(3));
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
    let mut log = MemLog::<Types>::new(keep(3));
    append(&mut log, 0, 2).await;
    let refused = log
        .append([normal(1, 3, "x")], IOFlushed::noop())
        .await
        .expect_err("a hole");
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(indexes(&mut log).await, vec![0, 1]);
}

#[tokio::test]
async fn a_first_append_must_follow_what_was_purged() {
    let mut log = MemLog::<Types>::new(keep(3));
    let refused = log.append([normal(1, 1, "x")], IOFlushed::noop()).await;
    assert!(refused.is_err(), "a first entry past 0 on a new log");

    log.purge(log_id(1, 4)).await.expect("purge");
    let refused = log
        .append([normal(1, 9, "x")], IOFlushed::noop())
        .await
        .expect_err("an append at purged + 5");
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
    append(&mut log, 5, 6).await;
    assert_eq!(indexes(&mut log).await, vec![5]);
}

/// openraft never learns of entries the log dropped on its own, so it would
/// replicate from them if the group ever had a second member. That read
/// must fail, not come back short.
#[tokio::test]
async fn a_read_into_entries_openraft_was_not_told_went_fails() {
    let mut log = MemLog::<Types>::new(keep(2));
    append(&mut log, 0, 6).await;
    log.applied(5);
    assert_eq!(indexes(&mut log).await, vec![4, 5]);

    assert!(read(&mut log, 0, 6).await.is_err());
    assert!(read(&mut log, 3, 4).await.is_err());
    assert!(log.limited_get_log_entries(2, 6).await.is_err());
    assert_eq!(read(&mut log, 4, 6).await.expect("read"), vec![4, 5]);

    // Once openraft purges past them, or reads the log state, it knows.
    log.purge(log_id(1, 1)).await.expect("purge");
    assert!(read(&mut log, 2, 6).await.is_err());
    assert_eq!(read(&mut log, 0, 2).await.expect("read"), Vec::<u64>::new());
    log.get_log_state().await.expect("state");
    assert_eq!(read(&mut log, 0, 6).await.expect("read"), vec![4, 5]);
}

/// What an empty log costs on a 64-bit build, pinned so a change to it is
/// seen. A memory group's budget counts it.
const EMPTY_BYTES: usize = 184;

#[tokio::test]
async fn an_empty_memory_log_holds_no_entry_buffer() {
    let log = MemLog::<Types>::new(keep(1024));
    let held = log.held_bytes() + size_of::<MemLog<Types>>();
    println!("an empty MemLog holds {held} bytes");
    #[cfg(target_pointer_width = "64")]
    assert_eq!(held, EMPTY_BYTES);

    // A burst grows the buffer; once it is applied and dropped the buffer
    // goes back down, so an idle log does not keep its peak.
    let mut log = MemLog::<Types>::new(keep(4));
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
