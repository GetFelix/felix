use felix_storage::log::Index;
use std::sync::Arc;

use bytes::Bytes;
use felix_storage::log::{FsyncMode, LogConfig};
use felix_storage::raft_copy::{EpochBase, EpochLogId};
use felix_storage::raft_log::{FrameStore, FrameStoreConfig};
use felix_storage::raft_log::{RaftLog, TailBudget};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::{CommittedLeaderIdOf, EntryOf, LogIdOf};

use super::*;
use crate::raft::types::Command;

fn log_id(term: u64, index: u64) -> LogIdOf<ShardTypes> {
    LogIdOf::<ShardTypes> {
        leader_id: CommittedLeaderIdOf::<ShardTypes> { term },
        index,
    }
}

fn record(index: u64, payload: &'static [u8]) -> EntryOf<ShardTypes> {
    EntryOf::<ShardTypes>::new_normal(
        log_id(2, index),
        Command {
            offset_rule: false,
            packed: 0,
            timestamp_micros: 7,
            payload: Bytes::from_static(payload),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
            cond: None,
        },
    )
}

/// A log holding a blank at 0 and records 1..=9, all in term 2.
async fn log(dir: &std::path::Path) -> RaftLog<ShardTypes, ShardCodec, FrameStore> {
    let config = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        raft_log: true,
        ..LogConfig::default()
    };
    let disk =
        FrameStore::open(dir, "t/ns/orders/0", FrameStoreConfig::from(&config)).expect("open");
    let mut raft = RaftLog::on_frames(disk, ShardCodec, TailBudget::process()).expect("raft log");
    let mut entries = vec![EntryOf::<ShardTypes>::new_blank(log_id(2, 0))];
    entries.extend((1..10).map(|index| record(index, b"a record of some bytes")));
    let (tx, rx) = ShardTypes::oneshot();
    raft.append(entries, IOFlushed::signal(tx))
        .await
        .expect("append");
    rx.await.expect("callback").expect("flush");
    raft
}

/// A base ending at 7 in term 2, with the epoch starting at 20.
fn base() -> Option<EpochBase> {
    Some(EpochBase {
        base_last: Some(EpochLogId {
            index: 7,
            epoch: 0,
            term: 2,
        }),
        first_index: 20,
        first_offset: None,
        lost_end: None,
    })
}

fn indexes(chunk: &BaseChunk) -> Vec<u64> {
    chunk
        .entries
        .iter()
        .map(|entry| entry.log_id.index)
        .collect()
}

#[tokio::test]
async fn a_chunk_stops_at_the_base_and_at_its_count() {
    let dir = tempfile::tempdir().expect("dir");
    let raft = log(dir.path()).await;
    let mut reader = raft.reader();
    let chunk = serve(&mut reader, |_| 0, at_index, base(), 2, u32::MAX, u32::MAX)
        .await
        .expect("served");
    // Entries 8 and 9 are in the log but past the base: never served.
    assert_eq!(indexes(&chunk), (2..=7).collect::<Vec<_>>());
    assert_eq!(chunk.floor, 0);
    let chunk = serve(&mut reader, |_| 0, at_index, base(), 1, u32::MAX, 3)
        .await
        .expect("served");
    assert_eq!(indexes(&chunk), vec![1, 2, 3]);
    // A count of 0 still moves.
    let chunk = serve(&mut reader, |_| 0, at_index, base(), 4, u32::MAX, 0)
        .await
        .expect("served");
    assert_eq!(indexes(&chunk), vec![4]);
}

#[tokio::test]
async fn a_chunk_stops_at_its_bytes_but_carries_its_first_entry() {
    let dir = tempfile::tempdir().expect("dir");
    let raft = log(dir.path()).await;
    let mut reader = raft.reader();
    let one = entry_bytes(&record(1, b"a record of some bytes")) as u32;
    let chunk = serve(&mut reader, |_| 0, at_index, base(), 1, 1, u32::MAX)
        .await
        .expect("served");
    assert_eq!(indexes(&chunk), vec![1]);
    let chunk = serve(
        &mut reader,
        |_| 0,
        at_index,
        base(),
        1,
        2 * one + 1,
        u32::MAX,
    )
    .await
    .expect("served");
    assert_eq!(indexes(&chunk), vec![1, 2]);
}

#[tokio::test]
async fn a_pull_past_the_base_or_without_one_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let raft = log(dir.path()).await;
    let mut reader = raft.reader();
    let past = serve(&mut reader, |_| 0, at_index, base(), 8, u32::MAX, u32::MAX).await;
    assert!(past.expect_err("refused").contains("past the base"));
    let none = serve(&mut reader, |_| 0, at_index, None, 1, u32::MAX, u32::MAX).await;
    assert!(none.expect_err("refused").contains("no re-form base"));
    let empty = Some(EpochBase {
        base_last: None,
        first_index: 20,
        first_offset: None,
        lost_end: None,
    });
    let empty = serve(&mut reader, |_| 0, at_index, empty, 0, u32::MAX, u32::MAX).await;
    assert!(empty.expect_err("refused").contains("no re-form base"));
}

/// Below the voter's first index the chunk is empty and names that index,
/// so the learner restarts there instead of taking a hole.
#[tokio::test]
async fn a_pull_below_the_first_index_names_it() {
    let dir = tempfile::tempdir().expect("dir");
    let raft = log(dir.path()).await;
    let mut reader = raft.reader();
    let chunk = serve(&mut reader, |_| 4, at_index, base(), 2, u32::MAX, u32::MAX)
        .await
        .expect("served");
    assert_eq!(chunk.floor, 4);
    assert!(chunk.entries.is_empty());
}

/// A purge or trim that raises the floor under the read answers an empty
/// chunk at the new floor, not entries the voter may have cut.
#[tokio::test]
async fn a_floor_that_moves_under_the_read_restarts_the_pull() {
    let dir = tempfile::tempdir().expect("dir");
    let raft = log(dir.path()).await;
    let mut reader = raft.reader();
    let reads = std::cell::Cell::new(0);
    let floor = |at: u64| {
        // The floor is the one in force at the base.
        assert_eq!(at, 7);
        reads.set(reads.get() + 1);
        if reads.get() == 1 { 0 } else { 5 }
    };
    let chunk = serve(&mut reader, floor, at_index, base(), 2, u32::MAX, u32::MAX)
        .await
        .expect("served");
    assert_eq!(chunk.floor, 5);
    assert!(chunk.entries.is_empty());
    // A floor at or below the start does not stop the chunk.
    let chunk = serve(&mut reader, |_| 2, at_index, base(), 2, u32::MAX, u32::MAX)
        .await
        .expect("served");
    assert_eq!(chunk.floor, 2);
    assert_eq!(indexes(&chunk), (2..=7).collect::<Vec<_>>());
}

/// A voter as the fake source serves it: its entries, a floor that is
/// `raised` from the `after`th chunk on, and a cap of two entries a chunk.
struct FakeVoter {
    entries: Vec<EntryOf<ShardTypes>>,
    /// Where the entry at an index starts in this voter's log.
    starts: fn(u64) -> CarriedEnd,
    floor: u64,
    raised: Option<(usize, u64)>,
    refuses: bool,
}

struct FakeSource {
    voters: std::collections::HashMap<Arc<str>, FakeVoter>,
    asked: parking_lot::Mutex<Vec<(Arc<str>, u64)>>,
}

#[async_trait]
impl ChunkSource for FakeSource {
    async fn chunk(
        &self,
        voter: &MemberId,
        start: u64,
        _max_bytes: u32,
        _max_count: u32,
    ) -> Result<BaseChunk, String> {
        let asked = {
            let mut asked = self.asked.lock();
            asked.push((Arc::clone(&voter.broker), start));
            asked.iter().filter(|(b, _)| *b == voter.broker).count()
        };
        let fake = self.voters.get(&voter.broker).ok_or("unknown voter")?;
        if fake.refuses {
            return Err("it has not offered base pulls".into());
        }
        let floor = match fake.raised {
            Some((after, floor)) if asked > after => floor,
            _ => fake.floor,
        };
        if floor > start {
            return Ok(BaseChunk {
                floor,
                entries: Vec::new(),
                start: (fake.starts)(floor),
            });
        }
        let entries = fake
            .entries
            .iter()
            .filter(|entry| entry.log_id.index >= start && entry.log_id.index <= 7)
            .take(2)
            .cloned()
            .collect();
        Ok(BaseChunk {
            floor,
            entries,
            start: (fake.starts)(start),
        })
    }
}

fn history(term_at: impl Fn(u64) -> u64) -> Vec<EntryOf<ShardTypes>> {
    (0..10)
        .map(|index| {
            let mut entry = record(index, b"a record of some bytes");
            entry.log_id = log_id(term_at(index), index);
            entry
        })
        .collect()
}

fn voter(name: &str) -> MemberId {
    MemberId::new(name, 1)
}

fn source(voters: Vec<(&str, FakeVoter)>) -> FakeSource {
    FakeSource {
        voters: voters
            .into_iter()
            .map(|(name, fake)| (Arc::from(name), fake))
            .collect(),
        asked: parking_lot::Mutex::new(Vec::new()),
    }
}

fn good() -> FakeVoter {
    FakeVoter {
        entries: history(|_| 2),
        starts: |index| CarriedEnd {
            end: index,
            switched: false,
        },
        floor: 0,
        raised: None,
        refuses: false,
    }
}

fn quick() -> PullPace {
    PullPace {
        rounds: 2,
        backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(1),
    }
}

fn staging_config() -> FrameStoreConfig {
    FrameStoreConfig::from(&LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        ..LogConfig::default()
    })
}

/// The indexes and terms the finished staging log holds.
async fn staged(copy: &std::path::Path) -> Vec<(u64, u64)> {
    let dir = copy.join("base-staging");
    assert!(
        dir.join("base-staged").exists(),
        "the staging log is marked"
    );
    let disk = FrameStore::open(&dir, "staged", staging_config()).expect("open staged");
    let raft = RaftLog::on_frames(disk, ShardCodec, TailBudget::process()).expect("raft log");
    let mut reader = raft.reader();
    reader
        .limited_get_log_entries(0, 20)
        .await
        .expect("read")
        .iter()
        .map(|entry| (entry.log_id.index, entry.log_id.leader_id.term))
        .collect()
}

/// Where a log that holds the entry starts it, while every entry takes one
/// offset.
fn at_index(index: u64) -> Result<Option<CarriedEnd>, String> {
    Ok(Some(CarriedEnd {
        end: index,
        switched: false,
    }))
}

fn base_last() -> EpochLogId {
    base().and_then(|base| base.base_last).expect("base")
}

#[tokio::test]
async fn a_pull_stages_the_whole_base_from_its_floor() {
    let dir = tempfile::tempdir().expect("dir");
    let source = source(vec![("a", good())]);
    let base = base().expect("base");
    let pulled = pull(
        &source,
        &[voter("a")],
        &base,
        1,
        dir.path(),
        &staging_config(),
        quick(),
    )
    .await
    .expect("pull");
    assert_eq!(pulled, Pulled::Staged(base_last()));
    assert_eq!(
        staged(dir.path()).await,
        (1..=7).map(|i| (i, 2)).collect::<Vec<_>>()
    );
}

/// A voter whose entries are of another history fails the check partway;
/// what it served is dropped and the next voter serves the whole base.
#[tokio::test]
async fn a_voter_of_another_history_is_abandoned_for_the_next() {
    let dir = tempfile::tempdir().expect("dir");
    let other = FakeVoter {
        entries: history(|index| if index < 4 { 2 } else { 3 }),
        ..good()
    };
    let source = source(vec![("other", other), ("a", good())]);
    let base = base().expect("base");
    let voters = [voter("other"), voter("a")];
    let pulled = pull(
        &source,
        &voters,
        &base,
        0,
        dir.path(),
        &staging_config(),
        quick(),
    )
    .await
    .expect("pull");
    assert_eq!(pulled, Pulled::Staged(base_last()));
    assert_eq!(
        staged(dir.path()).await,
        (0..=7).map(|i| (i, 2)).collect::<Vec<_>>()
    );
    let asked = source.asked.lock();
    assert!(asked.iter().any(|(b, at)| &**b == "other" && *at == 4));
    assert_eq!(asked.iter().filter(|(b, _)| &**b == "a").count(), 4);
}

/// A floor that rises under the pull restarts it there, so the staged log
/// starts at the new floor with no hole.
#[tokio::test]
async fn a_raised_floor_restarts_the_pull_there() {
    let dir = tempfile::tempdir().expect("dir");
    let raising = FakeVoter {
        raised: Some((1, 5)),
        ..good()
    };
    let source = source(vec![("a", raising)]);
    let base = base().expect("base");
    let pulled = pull(
        &source,
        &[voter("a")],
        &base,
        0,
        dir.path(),
        &staging_config(),
        quick(),
    )
    .await
    .expect("pull");
    assert_eq!(pulled, Pulled::Staged(base_last()));
    assert_eq!(
        staged(dir.path()).await,
        (5..=7).map(|i| (i, 2)).collect::<Vec<_>>()
    );
}

/// No voter that serves base pulls: nothing is staged, and the pull gives
/// up after its rounds.
#[tokio::test]
async fn no_capable_voter_means_no_pull() {
    let dir = tempfile::tempdir().expect("dir");
    let refusing = FakeVoter {
        refuses: true,
        ..good()
    };
    let source = source(vec![("a", refusing)]);
    let base = base().expect("base");
    let pulled = pull(
        &source,
        &[voter("a")],
        &base,
        0,
        dir.path(),
        &staging_config(),
        quick(),
    )
    .await
    .expect("pull");
    assert_eq!(pulled, Pulled::GaveUp);
    assert!(!dir.path().join("base-staging").exists());
    assert_eq!(source.asked.lock().len(), 2, "one ask a round");
    let none = pull(
        &source,
        &[],
        &base,
        0,
        dir.path(),
        &staging_config(),
        quick(),
    )
    .await
    .expect("pull");
    assert_eq!(none, Pulled::GaveUp);
    assert!(!dir.path().join("base-staging").exists());
}

/// **A member that took a snapshot or entries is never told to adopt a
/// base**: once its pull is abandoned, a staged base no longer signals and
/// no other pull starts.
#[tokio::test]
async fn an_abandoned_pull_signals_nothing_and_starts_no_other() {
    let dir = tempfile::tempdir().expect("dir");
    let state = Arc::new(PullState::default());
    state.staged.store(true, Ordering::Release);
    assert!(state.staged());
    state.abandon();
    assert!(!state.staged(), "an abandoned pull still signals its base");
    state.staged.store(false, Ordering::Release);
    spawn(
        &tokio::runtime::Handle::current(),
        Arc::clone(&state),
        source(vec![("a", good())]),
        vec![voter("a")],
        dir.path().to_path_buf(),
        staging_config(),
        0,
        CancellationToken::new(),
        "learner".into(),
    );
    // On this one-thread runtime a started pull is still running here.
    assert!(
        !state.running.load(Ordering::Acquire),
        "a pull started after the member caught up another way"
    );
}

/// **A copy that spent its discards says so once**, not at every refused
/// snapshot after.
#[test]
fn spent_discards_are_reported_once() {
    let state = PullState::default();
    assert!(state.exhausted());
    assert!(!state.exhausted());
    assert!(!state.exhausted());
}

/// **A voter names where its chunk starts, read from its log.** Its
/// offsets run four ahead of its indexes, so entry 2 starts at 6.
#[tokio::test]
async fn a_chunk_names_where_its_first_entry_starts() {
    let dir = tempfile::tempdir().expect("dir");
    let config = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        raft_log: true,
        ..LogConfig::default()
    };
    let disk = FrameStore::open(dir.path(), "t/ns/orders/0", FrameStoreConfig::from(&config))
        .expect("open");
    disk.reset_to_at_for_tests(Index::new(1), 5)
        .await
        .expect("reset");
    let mut raft =
        RaftLog::on_frames(disk.clone(), ShardCodec, TailBudget::process()).expect("raft log");
    let entries: Vec<_> = (1..10).map(|index| record(index, b"r")).collect();
    let (tx, rx) = ShardTypes::oneshot();
    raft.append(entries, IOFlushed::signal(tx))
        .await
        .expect("append");
    rx.await.expect("callback").expect("flush");
    let mut reader = raft.reader();
    let start_of = |index: u64| {
        disk.start_of(Index::new(index))
            .map_err(|err| err.to_string())
    };
    let chunk = serve(&mut reader, |_| 0, start_of, base(), 2, u32::MAX, 2)
        .await
        .expect("served");
    assert_eq!(indexes(&chunk), vec![2, 3]);
    assert_eq!(
        chunk.start,
        CarriedEnd {
            end: 6,
            switched: false
        }
    );
    disk.close().await.expect("close");
}

/// **A learner stages a base past the offset-rule marker at the voter's
/// offsets.** The voter's entry 1 starts at 101 and the blank at 3 takes
/// no offset there, so entry 4 starts at 103. Staged from the index, entry
/// 4 would start at 4 and the gap's end would part from the voters'.
#[tokio::test]
async fn a_learner_stages_a_switched_base_at_the_voters_offsets() {
    let dir = tempfile::tempdir().expect("dir");
    let mut entries = history(|_| 2);
    entries[3] = EntryOf::<ShardTypes>::new_blank(log_id(2, 3));
    let voter_starts = |index: u64| CarriedEnd {
        end: 100 + index - u64::from(index > 3),
        switched: true,
    };
    let switched = FakeVoter {
        entries,
        starts: voter_starts,
        ..good()
    };
    let source = source(vec![("a", switched)]);
    let base = base().expect("base");
    let pulled = pull(
        &source,
        &[voter("a")],
        &base,
        1,
        dir.path(),
        &staging_config(),
        quick(),
    )
    .await
    .expect("pull");
    assert_eq!(pulled, Pulled::Staged(base_last()));
    let staged = FrameStore::open(&dir.path().join("base-staging"), "staged", staging_config())
        .expect("open staged");
    for index in 1..=7 {
        assert_eq!(
            staged.start_of(Index::new(index)).expect("read"),
            Some(voter_starts(index)),
            "entry {index}"
        );
    }
    staged.close().await.expect("close");
}

/// **A voter whose chunk starts where the staged log does not end is left
/// for the next.** Its second chunk claims the blank took an offset.
#[tokio::test]
async fn a_chunk_that_starts_apart_from_the_staged_log_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let mut entries = history(|_| 2);
    entries[3] = EntryOf::<ShardTypes>::new_blank(log_id(2, 3));
    let parted = FakeVoter {
        entries,
        starts: |index| CarriedEnd {
            end: 100 + index,
            switched: true,
        },
        ..good()
    };
    let source = source(vec![("a", parted)]);
    let base = base().expect("base");
    let pulled = pull(
        &source,
        &[voter("a")],
        &base,
        1,
        dir.path(),
        &staging_config(),
        quick(),
    )
    .await
    .expect("pull");
    assert_eq!(pulled, Pulled::GaveUp);
}
