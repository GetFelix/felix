//! The adapter's rules, run over every store: each test here runs once on a
//! record log and once on a frame log, and both must answer the same. A
//! re-form's gap is the exception, since only a frame log takes one.

use crate::log::Index;
use openraft::storage::RaftLogStorage;
use openraft::type_config::alias::VoteOf;
use openraft::vote::{RaftLeaderId, RaftVote};

use super::writes::{append, append_flushed};
use super::*;
use crate::raft_copy::epoch_file::{self, EpochBase, EpochFile, EpochLogId};
use crate::raft_log::LogPoint;
use crate::raft_log::purged::{self, Purged};

/// Run each generic test over both stores.
macro_rules! over_both {
    ($($test:ident),* $(,)?) => {
        $(
            mod $test {
                #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
                async fn disk_log() {
                    super::$test::<crate::DiskLog>().await;
                }

                #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
                async fn frame_log() {
                    super::$test::<crate::raft_log::FrameStore>().await;
                }
            }
        )*
    };
}

over_both!(
    entries_keep_their_term_and_kind_across_a_reopen,
    a_truncation_is_on_disk_when_it_returns,
    a_purge_inside_and_past_the_end,
    the_vote_and_commit_id_come_back,
    an_epoch_append_over_a_log_not_at_its_base_is_refused,
);

/// Only a frame log takes a re-form's gap: a record log is the metadata
/// log, which never re-forms.
mod a_re_formed_voters_base_stays_below_the_gap {
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn frame_log() {
        super::a_re_formed_voters_base_stays_below_the_gap::<crate::raft_log::FrameStore>().await;
    }
}

fn mixed() -> Vec<TestEntry> {
    let mut entries = vec![membership(0, 0), blank(1, 1)];
    entries.extend((2..14).map(|index| normal(1, index, &format!("command-{index}"))));
    entries.extend([blank(3, 14), membership(3, 15), normal(3, 16, "last")]);
    entries
}

async fn entries_keep_their_term_and_kind_across_a_reopen<S: Backend>() {
    let dir = tempdir().expect("dir");
    let mut raft = S::open_raft(&dir);
    let entries = mixed();
    append_flushed(&mut raft, &entries).await;
    assert_eq!(all(&raft).await.expect("read"), entries);
    S::close(raft).await;

    let mut raft = S::open_raft(&dir);
    assert_eq!(all(&raft).await.expect("read"), entries);
    let state = raft.log_state().await.expect("state");
    assert_eq!(state.last_log_id, Some(log_id(3, 16)));
    assert_eq!(state.last_purged_log_id, None);
    // A page of a range is a prefix of it.
    let page = raft
        .reader()
        .limited_get_log_entries(3, 17)
        .await
        .expect("page");
    assert_eq!(page, entries[3..3 + page.len()]);
    append_flushed(&mut raft, &[normal(3, 17, "after")]).await;
}

async fn a_truncation_is_on_disk_when_it_returns<S: Backend>() {
    let dir = tempdir().expect("dir");
    let mut raft = S::open_raft(&dir);
    let entries = mixed();
    append_flushed(&mut raft, &entries).await;
    raft.truncate_after(Some(log_id(1, 8)))
        .await
        .expect("truncate");
    raft.truncate_after(Some(log_id(2, 4)))
        .await
        .expect_err("another term's entry at that index");
    assert_eq!(all(&raft).await.expect("read"), entries[..9]);
    assert_eq!(
        raft.positions().borrow().flushed,
        Some(LogPoint {
            term: 1,
            index: Index::new(8)
        })
    );
    S::close(raft).await;

    let mut raft = S::open_raft(&dir);
    assert_eq!(all(&raft).await.expect("read"), entries[..9]);
    append_flushed(&mut raft, &[blank(4, 9), normal(4, 10, "new")]).await;
    let mut expected = entries[..9].to_vec();
    expected.extend([blank(4, 9), normal(4, 10, "new")]);
    assert_eq!(all(&raft).await.expect("read"), expected);
}

async fn a_purge_inside_and_past_the_end<S: Backend>() {
    let dir = tempdir().expect("dir");
    let mut raft = S::open_raft(&dir);
    let entries = mixed();
    append_flushed(&mut raft, &entries).await;
    raft.purge(log_id(1, 9)).await.expect("purge inside");
    raft.drain_flushes().await.expect("drain");
    assert_eq!(all(&raft).await.expect("read"), entries[10..]);
    let state = raft.log_state().await.expect("state");
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 9)));

    raft.purge(log_id(5, 40)).await.expect("purge past the end");
    raft.drain_flushes().await.expect("drain");
    assert_eq!(all(&raft).await.expect("read"), []);
    append_flushed(&mut raft, &[blank(6, 41)]).await;
    S::close(raft).await;

    let raft = S::open_raft(&dir);
    assert_eq!(all(&raft).await.expect("read"), [blank(6, 41)]);
    let state = raft.log_state().await.expect("state");
    assert_eq!(state.last_purged_log_id, Some(log_id(5, 40)));
    assert_eq!(state.last_log_id, Some(log_id(6, 41)));
}

fn vote(term: u64, node: u64, committed: bool) -> VoteOf<Types> {
    let leader = <Types as openraft::RaftTypeConfig>::LeaderId::new(term, node);
    VoteOf::<Types>::from_leader_id(leader, committed)
}

async fn the_vote_and_commit_id_come_back<S: Backend>() {
    let dir = tempdir().expect("dir");
    let mut raft = S::open_raft(&dir);
    assert!(raft.is_blank().await.expect("blank"));
    raft.save_vote(&vote(2, 7, false)).await.expect("vote");
    raft.save_vote(&vote(2, 8, false))
        .await
        .expect_err("a second leader in one term");
    raft.save_vote(&vote(2, 7, true)).await.expect("committed");
    append_flushed(&mut raft, &mixed()).await;
    raft.save_committed(Some(log_id(1, 5)))
        .await
        .expect("committed id");
    S::close(raft).await;

    let mut raft = S::open_raft(&dir);
    assert!(!raft.is_blank().await.expect("blank"));
    assert_eq!(
        raft.reader().read_vote().await.expect("vote"),
        Some(vote(2, 7, true))
    );
    // Written at most once a second, so a reopen reads it or an older one.
    let committed = raft.read_committed().await.expect("committed");
    assert!(committed.is_none_or(|id| id.index <= 5), "{committed:?}");
}

/// The copy as a re-form leaves it: a base of `0..12`, `raft-epoch` naming
/// a base that ends at `base_end` and an epoch from 20, and the purged id
/// at 19.
async fn re_formed<S: Backend>(base_end: u64) -> TempDir {
    let dir = tempdir().expect("dir");
    let mut raft = S::open_raft(&dir);
    append_flushed(&mut raft, &mixed()[..12]).await;
    S::close(raft).await;
    epoch_file::store(
        dir.path(),
        &EpochFile {
            incarnation: 1,
            bases: vec![EpochBase {
                base_last: Some(EpochLogId {
                    index: base_end - 1,
                    epoch: 0,
                    term: 1,
                }),
                first_index: 20,
                first_offset: None,
                lost_end: None,
            }],
        },
    )
    .expect("epoch");
    purged::store(
        dir.path(),
        &Purged {
            switched: false,
            index: Index::new(19),
            generation: 2,
            end: None,
        },
    )
    .expect("purged");
    dir
}

/// The epoch's first append lands past the gap, and the base stays readable
/// below it across a reopen.
async fn a_re_formed_voters_base_stays_below_the_gap<S: Backend>() {
    let dir = re_formed::<S>(12).await;
    let mut raft = S::open_raft(&dir);
    let next = normal(3, 20, "next");
    append_flushed(&mut raft, std::slice::from_ref(&next)).await;
    assert_eq!(all(&raft).await.expect("read"), std::slice::from_ref(&next));
    S::close(raft).await;

    let raft = S::open_raft(&dir);
    assert_eq!(all(&raft).await.expect("read"), std::slice::from_ref(&next));
    assert_eq!(base(&raft).await, mixed()[..12]);
    let state = raft.log_state().await.expect("state");
    assert_eq!(state.last_log_id, Some(log_id(3, 20)));
}

/// A base that does not end where the log does is no base this epoch
/// started from: the append is refused and the log is left as it was.
async fn an_epoch_append_over_a_log_not_at_its_base_is_refused<S: Backend>() {
    let dir = re_formed::<S>(11).await;
    let mut raft = S::open_raft(&dir);
    let next = normal(3, 20, "next");
    assert!(
        append(&mut raft, std::slice::from_ref(&next))
            .await
            .is_err(),
        "not at the base's end"
    );
    S::close(raft).await;
    let raft = S::open_raft(&dir);
    assert_eq!(base(&raft).await, mixed()[..12]);
}

/// The base below the purged id, a page at a time.
async fn base<S: Backend>(raft: &RaftLog<Types, Codec, S>) -> Vec<TestEntry> {
    let mut base: Vec<TestEntry> = Vec::new();
    loop {
        let page = raft
            .reader()
            .base_page(Index::new(base.len() as u64), Index::new(12))
            .await
            .expect("base");
        if page.is_empty() {
            return base;
        }
        base.extend(page);
    }
}
