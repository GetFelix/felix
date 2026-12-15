use felix_storage::log::Index;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use felix_storage::raft_log::memory::MemLog;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::impls::EmptyNode;
use openraft::raft::VoteRequest;
use openraft::storage::{RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{LeaderIdOf, LogIdOf, VoteOf};
use openraft::vote::{RaftLeaderId, RaftVote};

use super::{BrokerLease, MemoryRefusal};
use crate::engine::CommitError;
use crate::raft::membership::{Target, TargetVersion};
use crate::raft::network::{Ask, Beat, RaftReply, RaftRequest, RaftTransport, Refused, Request};
use crate::raft::propose::Record;
use crate::raft::runtime::{GroupRuntime, InitializeError, RuntimeConfig};
use crate::raft::types::{GroupId, MemberId, ShardTypes};
use crate::{ShardKey, ShardKind};

/// A broker lease a test sets. It holds for its next `left` reads and then
/// lapses; `u64::MAX` holds for good.
struct Lease {
    left: AtomicU64,
}

impl Lease {
    fn holding() -> Arc<Self> {
        Arc::new(Self {
            left: AtomicU64::new(u64::MAX),
        })
    }

    fn hold(&self) {
        self.left.store(u64::MAX, Ordering::SeqCst);
    }

    fn lapse(&self) {
        self.left.store(0, Ordering::SeqCst);
    }

    /// Hold for the next `reads` reads only.
    fn hold_for(&self, reads: u64) {
        self.left.store(reads, Ordering::SeqCst);
    }
}

impl BrokerLease for Lease {
    fn holds(&self) -> bool {
        self.left
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| match left {
                0 => None,
                u64::MAX => Some(u64::MAX),
                left => Some(left - 1),
            })
            .is_ok()
    }
}

/// A memory group sends nothing, so nothing should ever reach this.
struct NoNet;

#[async_trait]
impl RaftTransport for NoNet {
    async fn send(&self, _request: RaftRequest) -> Result<RaftReply, Refused> {
        Err(Refused::Unreachable("no network in this test".into()))
    }
}

fn shard() -> ShardKey {
    ShardKey {
        tenant_id: "t".into(),
        namespace: "ns".into(),
        stream: "presence".into(),
        shard: 0,
        kind: ShardKind::Stream,
    }
}

fn records(count: usize) -> Vec<Record> {
    (0..count)
        .map(|n| Record {
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from(format!("record {n}")),
            headers: None,
        })
        .collect()
}

async fn open(generation: u64) -> (GroupRuntime, Arc<Lease>, MemberId) {
    open_keeping(generation, 64).await
}

async fn open_keeping(generation: u64, keep: usize) -> (GroupRuntime, Arc<Lease>, MemberId) {
    let runtime =
        GroupRuntime::start("a", RuntimeConfig::default(), Arc::new(NoNet)).expect("timers");
    let lease = Lease::holding();
    let member = runtime
        .open_memory(
            GroupId::new(shard(), 1),
            generation,
            NonZeroUsize::new(keep).expect("nonzero"),
            lease.clone(),
        )
        .await
        .expect("open");
    (runtime, lease, member)
}

/// The indexes a memory log holds.
async fn held(log: &MemLog<ShardTypes>) -> Vec<u64> {
    let mut log = log.clone();
    let state = log.get_log_state().await.expect("state");
    let from = state
        .last_purged_log_id
        .map_or(0, |purged| purged.index + 1);
    let entries = log.try_get_log_entries(from..).await.expect("read");
    entries.iter().map(|entry| entry.log_id.index).collect()
}

/// A vote from `from`, a member of the shard on broker b.
fn vote_from(from: MemberId, to: MemberId) -> RaftRequest {
    let candidate = LeaderIdOf::<ShardTypes>::new(5, from);
    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(candidate, false);
    RaftRequest {
        group: GroupId::new(shard(), 1),
        reform_epoch: 0,
        to,
        beat: Beat::default(),
        report: Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: Request::Vote(VoteRequest::new(vote, None)),
    }
}

/// A memory group has one voter for good. The runtime's membership calls
/// find no Raft member for the shard, because its slot holds none. A peer's
/// message is refused before any member sees it, and a membership naming
/// another member stops the group before it is in the log.
#[tokio::test]
async fn a_memory_group_refuses_a_second_voter() {
    let (runtime, _lease, member) = open(3).await;
    let other = MemberId::new("b", 1);
    let both = BTreeSet::from([member.clone(), other.clone()]);

    let formed = runtime.initialize(&shard(), both.clone()).await;
    assert!(
        matches!(formed, Err(InitializeError::NoSuchGroup)),
        "a second member was not refused: {formed:?}"
    );
    let target = Target {
        voters: both,
        version: TargetVersion {
            incarnation: 1,
            counter: 1,
        },
    };
    assert!(!runtime.retarget(&shard(), target, 1));

    let heard = runtime
        .handle_from("b", vote_from(other.clone(), member.clone()))
        .await;
    assert!(
        matches!(&heard, Err(Refused::Unreachable(why)) if why.contains("memory group")),
        "a peer's vote was not refused as one for a memory group: {:?}",
        heard.err()
    );

    let group = runtime.memory_group(&shard()).expect("open");
    assert_eq!(group.members(), BTreeSet::from([member.clone()]));
    let added = group
        .raft()
        .add_learner(other.clone(), EmptyNode {}, false)
        .await;
    assert!(
        added.is_err(),
        "a memory group took a second member: {added:?}"
    );
    let written = runtime.write_memory(&shard(), 0, records(1)).await;
    assert!(
        written.is_err(),
        "a memory group that was offered a second member still admits: {written:?}"
    );
    runtime.shutdown().await;
}

/// The lease is read at admission and again at the answer. A write refused
/// at admission is never appended; one admitted under the lease and
/// answered after it lapsed is not acknowledged.
#[tokio::test]
async fn a_memory_group_stops_admitting_when_the_broker_lease_lapses() {
    let (runtime, lease, _) = open(1).await;
    let first = runtime
        .write_memory(&shard(), 0, records(1))
        .await
        .expect("written under the lease");

    lease.lapse();
    let refused = runtime.write_memory(&shard(), 0, records(1)).await;
    assert!(
        matches!(refused, Err(CommitError::NotAppended { .. })),
        "a lapsed group admitted a write: {refused:?}"
    );
    lease.hold();
    let next = runtime
        .write_memory(&shard(), 0, records(1))
        .await
        .expect("written once the lease is back");
    assert_eq!(
        next.index,
        Index::new(first.index.get() + 1),
        "a write refused for the lease was appended"
    );

    // Holds for the admission's read and has lapsed by the answer's.
    lease.hold_for(1);
    let unanswered = runtime.write_memory(&shard(), 0, records(1)).await;
    assert!(
        matches!(unanswered, Err(CommitError::LeadershipLost { .. })),
        "a write answered after the lease lapsed was acknowledged: {unanswered:?}"
    );
    runtime.shutdown().await;
}

/// A lapsed group would still lead, and a new subscriber would be taken and
/// then hang. It is refused with the lease as the reason instead.
#[tokio::test]
async fn a_lapsed_memory_group_refuses_a_new_subscribe() {
    let (runtime, lease, _) = open(4).await;
    assert_eq!(runtime.memory_reads(&shard()), Ok(4));
    lease.lapse();
    assert_eq!(
        runtime.memory_reads(&shard()),
        Err(MemoryRefusal::LeaseLapsed),
        "a lapsed memory group took a new reader"
    );
    lease.hold();
    assert_eq!(runtime.memory_reads(&shard()), Ok(4));
    assert!(runtime.close(&shard()).await);
    assert_eq!(runtime.memory_reads(&shard()), Err(MemoryRefusal::NoGroup));
    runtime.shutdown().await;
}

/// openraft starts the group at term 0 and leads it at term 1 whatever the
/// assignment's generation. The generation is what the group reports and
/// what a forwarded write must carry.
#[tokio::test]
async fn a_memory_group_reports_the_generation_not_the_term() {
    let (runtime, _lease, _) = open(7).await;
    let group = runtime.memory_group(&shard()).expect("open");
    assert_eq!(group.term(), 1);
    assert_eq!(runtime.memory_generation(&shard()), Some(7));
    assert_eq!(runtime.memory_reads(&shard()), Ok(7));
    assert_eq!(runtime.led_term(&shard()), None, "reported as a Raft group");

    runtime
        .write_memory(&shard(), 7, records(1))
        .await
        .expect("written at its generation");
    let stale = runtime.write_memory(&shard(), 6, records(1)).await;
    assert!(
        matches!(stale, Err(CommitError::NotAppended { .. })),
        "a write routed at another generation was admitted: {stale:?}"
    );

    // The same owner at the next generation keeps its group.
    assert!(runtime.continue_memory(&shard(), 8));
    assert!(!runtime.continue_memory(&shard(), 8));
    assert!(!runtime.continue_memory(&shard(), 5));
    assert_eq!(runtime.memory_generation(&shard()), Some(8));
    assert_eq!(group.term(), 1);
    let older = runtime.write_memory(&shard(), 7, records(1)).await;
    assert!(matches!(older, Err(CommitError::NotAppended { .. })));
    runtime
        .write_memory(&shard(), 0, records(2))
        .await
        .expect("a write with no generation takes the current one");
    runtime.shutdown().await;
}

/// A shard has one group here, of either kind, and a closed memory group
/// frees its slot for the next.
#[tokio::test]
async fn a_closed_memory_group_frees_its_shard() {
    let (runtime, lease, first) = open(1).await;
    let again = runtime
        .open_memory(
            GroupId::new(shard(), 1),
            2,
            NonZeroUsize::new(64).expect("nonzero"),
            lease.clone(),
        )
        .await;
    assert!(again.is_err(), "a second group opened on the shard");
    assert!(runtime.close(&shard()).await);
    let written = runtime.write_memory(&shard(), 0, records(1)).await;
    assert!(matches!(written, Err(CommitError::NotAppended { .. })));
    let second = runtime
        .open_memory(
            GroupId::new(shard(), 1),
            2,
            NonZeroUsize::new(64).expect("nonzero"),
            lease,
        )
        .await
        .expect("reopened");
    assert_ne!(first, second, "a new group reused the old member id");
    assert_eq!(runtime.memory_generation(&shard()), Some(2));
    runtime.shutdown().await;
    assert_eq!(runtime.memory_generation(&shard()), None);
}

/// One batch is one append: two written at once each take a run of
/// consecutive indexes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_batches_each_land_contiguous() {
    const RECORDS: u64 = 200;
    let (runtime, _lease, _) = open(1).await;
    let first = runtime
        .write_memory(&shard(), 0, records(1))
        .await
        .expect("written");
    let write = |runtime: GroupRuntime| {
        tokio::spawn(async move {
            runtime
                .write_memory(&shard(), 0, records(RECORDS as usize))
                .await
                .expect("written")
        })
    };
    let (a, b) = (write(runtime.clone()), write(runtime.clone()));
    let (a, b) = (a.await.expect("a"), b.await.expect("b"));
    let (low, high) = (a.index.min(b.index), a.index.max(b.index));
    assert_eq!(
        (low, high),
        (
            first.index.forward(RECORDS),
            first.index.forward(2 * RECORDS),
        ),
        "the two batches interleaved"
    );
    runtime.shutdown().await;
}

/// A group that keeps one entry, as the broker opens them, builds one entry
/// for a batch of many records: the records it does not keep are never
/// built. The batch still takes one index per record.
#[tokio::test]
async fn a_batch_builds_only_the_entries_its_log_keeps() {
    const RECORDS: u64 = 64;
    let (runtime, _lease, _) = open_keeping(1, 1).await;
    let group = runtime.memory_group(&shard()).expect("open");
    let before = held(group.log()).await.last().copied().expect("formed");
    let built = std::sync::atomic::AtomicU64::new(0);
    let batch = records(RECORDS as usize);
    let lazy = batch.iter().map(|record| {
        built.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        record.clone()
    });
    let last = runtime
        .write_memory(&shard(), 0, lazy)
        .await
        .expect("written");
    assert_eq!(last.index.get(), before + RECORDS);
    assert_eq!(built.into_inner(), 1, "built records the log drops at once");
    assert_eq!(held(group.log()).await, vec![before + RECORDS]);
    // The next write follows on.
    let next = runtime
        .write_memory(&shard(), 0, records(2))
        .await
        .expect("written");
    assert_eq!(next.index.get(), before + RECORDS + 2);
    runtime.shutdown().await;
}

/// Writers on many tasks at once each get their own run of indexes. Together
/// they fill the log with no gap and no index taken twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_direct_writes_never_share_an_index() {
    const WRITERS: u64 = 8;
    const WRITES: u64 = 200;
    let (runtime, _lease, _) = open_keeping(1, 1 << 16).await;
    let group = runtime.memory_group(&shard()).expect("open");
    let before = held(group.log()).await.last().copied().expect("formed");
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let runtime = runtime.clone();
            tokio::spawn(async move {
                let mut runs = Vec::new();
                for write in 0..WRITES {
                    let count = 1 + (writer + write) % 3;
                    let last = runtime
                        .write_memory(&shard(), 0, records(count as usize))
                        .await
                        .expect("written");
                    runs.push((last.index.get() + 1 - count, last.index));
                }
                runs
            })
        })
        .collect();
    let mut runs = Vec::new();
    for writer in writers {
        runs.extend(writer.await.expect("writer"));
    }
    runs.sort_unstable();
    let mut next = before + 1;
    for (first, last) in runs {
        assert_eq!(
            first, next,
            "a write took an index another took, or left a gap"
        );
        next = last.get() + 1;
    }
    assert_eq!(held(group.log()).await, (0..next).collect::<Vec<_>>());
    runtime.shutdown().await;
}

/// openraft started over a log written directly reads the last entry, the
/// committed mark and the applied mark the direct writes left, and its next
/// entry lands at the next index. A client write it then makes is stored in
/// the same bytes a direct write of the same record is.
#[tokio::test]
async fn openraft_started_over_direct_writes_carries_on_at_the_next_index() {
    let (runtime, _lease, _) = open(1).await;
    let group = runtime.memory_group(&shard()).expect("open");
    let mut last = None;
    for count in 1..=4 {
        last = Some(
            runtime
                .write_memory(&shard(), 0, records(count))
                .await
                .expect("written"),
        );
    }
    let last = last.expect("written");

    let raft = group.reopen_openraft().await;
    let started = raft
        .wait(Some(Duration::from_secs(5)))
        .log_index(Some(last.index.get()), "openraft read the log")
        .await
        .expect("started");
    let point = |id: Option<LogIdOf<ShardTypes>>| id.map(|id| (id.leader_id.term, id.index));
    let at = Some((last.term, last.index.get()));
    assert_eq!(started.last_log_index, Some(last.index.get()));
    assert_eq!(point(started.local_committed), at, "committed diverged");
    assert_eq!(point(started.last_applied), at, "applied diverged");

    raft.trigger().elect(false).await.expect("elect");
    raft.wait(Some(Duration::from_secs(5)))
        .state(openraft::ServerState::Leader, "leads again")
        .await
        .expect("leads");
    let record = records(1).remove(0);
    let wrote = raft
        .client_write(super::command(record.clone()))
        .await
        .expect("openraft wrote");
    // Its blank entry for the new term, then the write.
    assert_eq!(wrote.log_id.index, last.index.get() + 2);
    raft.wait(Some(Duration::from_secs(5)))
        .applied_index(Some(wrote.log_id.index), "applied")
        .await
        .expect("applied");

    // Held again, a direct write of the same record is the entry openraft
    // wrote, one index on.
    group.log().hold_for_direct().expect("held again");
    let direct = group
        .log()
        .append_direct([super::payload(record)])
        .expect("direct");
    assert_eq!(direct.index, wrote.log_id.index + 1);
    let mut reader = group.log().clone();
    let entries = reader
        .try_get_log_entries(wrote.log_id.index..=direct.index)
        .await
        .expect("read");
    let (theirs, ours) = (&entries[0], &entries[1]);
    assert_eq!(ours.log_id.leader_id, theirs.log_id.leader_id);
    let mut moved = serde_json::to_value(theirs).expect("encode");
    moved["log_id"]["index"] = direct.index.into();
    assert_eq!(
        serde_json::to_value(ours).expect("encode"),
        moved,
        "a direct entry differs from openraft's"
    );
    let _ = raft.shutdown().await;
    runtime.shutdown().await;
}

/// A group's openraft stops at the open. Were it ever to propose again, its
/// view would be stale, so the log refuses its append rather than let it
/// take an index a direct write took, and the group admits nothing more.
#[tokio::test]
async fn openraft_cannot_append_to_a_log_held_for_direct_writes() {
    let (runtime, _lease, _) = open(1).await;
    let group = runtime.memory_group(&shard()).expect("open");
    let before = held(group.log()).await;
    let wrote = group
        .raft()
        .client_write(super::command(records(1).remove(0)))
        .await;
    assert!(wrote.is_err(), "openraft appended to a held log: {wrote:?}");
    assert_eq!(held(group.log()).await, before, "openraft's append landed");
    let written = runtime.write_memory(&shard(), 0, records(1)).await;
    assert!(
        matches!(written, Err(CommitError::NotAppended { .. })),
        "a group whose openraft stopped admitted a write: {written:?}"
    );
    runtime.shutdown().await;
}

/// The log is given back to openraft only when it is started again over the
/// log; even then a membership naming a second member is refused.
#[tokio::test]
async fn a_reopened_memory_group_still_refuses_a_second_voter() {
    let (runtime, _lease, member) = open(1).await;
    let group = runtime.memory_group(&shard()).expect("open");
    runtime
        .write_memory(&shard(), 0, records(3))
        .await
        .expect("written");
    let raft = group.reopen_openraft().await;
    raft.trigger().elect(false).await.expect("elect");
    raft.wait(Some(Duration::from_secs(5)))
        .state(openraft::ServerState::Leader, "leads again")
        .await
        .expect("leads");
    let other = MemberId::new("b", 1);
    let added = raft.add_learner(other, EmptyNode {}, false).await;
    assert!(
        added.is_err(),
        "a memory group took a second member: {added:?}"
    );
    // The refusal stops openraft before the entry is in the log.
    let mut log = group.log().clone();
    let state = log.get_log_state().await.expect("state");
    let last = log
        .try_get_log_entries(state.last_log_id.expect("written").index..)
        .await
        .expect("read");
    assert!(
        last.iter().all(
            |entry| entry.get_membership().is_none_or(|membership| membership
                .voter_ids()
                .chain(membership.learner_ids())
                .all(|id| id == member))
        ),
        "a membership naming a second member is in the log"
    );
    assert!(raft.metrics().borrow_watched().running_state.is_err());
    let _ = raft.shutdown().await;
    runtime.shutdown().await;
}

/// A lease that holds, and closes the group the moment the write's answer
/// reads it: a move that lands while a direct write is in flight.
struct MovesAtAnswer {
    reads: AtomicU64,
    group: std::sync::OnceLock<Arc<super::MemoryGroup>>,
}

impl BrokerLease for MovesAtAnswer {
    fn holds(&self) -> bool {
        // The open reads nothing; a write's admission is read 1, its answer
        // read 2.
        if self.reads.fetch_add(1, Ordering::SeqCst) == 1
            && let Some(group) = self.group.get()
        {
            group.stop();
        }
        true
    }
}

/// A group closed for a move while a write is in flight does not
/// acknowledge it, though the write is in its log.
#[tokio::test]
async fn a_move_during_a_direct_write_is_not_acknowledged() {
    let runtime =
        GroupRuntime::start("a", RuntimeConfig::default(), Arc::new(NoNet)).expect("timers");
    let lease = Arc::new(MovesAtAnswer {
        reads: AtomicU64::new(0),
        group: std::sync::OnceLock::new(),
    });
    runtime
        .open_memory(
            GroupId::new(shard(), 1),
            1,
            NonZeroUsize::new(64).expect("nonzero"),
            lease.clone(),
        )
        .await
        .expect("open");
    let group = runtime.memory_group(&shard()).expect("open");
    let before = held(group.log()).await.len();
    assert!(lease.group.set(Arc::clone(&group)).is_ok());

    let written = runtime.write_memory(&shard(), 0, records(1)).await;
    assert!(
        matches!(written, Err(CommitError::LeadershipLost { .. })),
        "a write in flight across a move was acknowledged: {written:?}"
    );
    assert_eq!(
        held(group.log()).await.len(),
        before + 1,
        "the write is in the log"
    );
    let after = runtime.write_memory(&shard(), 0, records(1)).await;
    assert!(matches!(after, Err(CommitError::NotAppended { .. })));
    runtime.shutdown().await;
}

/// **An ordered write holds the group's order until its fanout is done**, so
/// the next write is appended only after it: subscribers fanned out under the
/// order see writes in log order, however the writers race.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordered_write_holds_the_next_until_its_fanout_is_done() {
    let (runtime, _lease, _) = open(1).await;
    let first = runtime
        .write_memory_in_order(&shard(), 0, records(1))
        .await
        .expect("first");
    let second = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.write_memory_in_order(&shard(), 0, records(1)).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !second.is_finished(),
        "a second write was appended while the first still held the order",
    );
    let first_index = first.point().index;
    drop(first);
    let second = second.await.expect("joined").expect("second");
    assert_eq!(second.point().index, Index::new(first_index.get() + 1));
    runtime.shutdown().await;
}

/// **An ordered write is not acknowledged once the group begins to close**,
/// and the close waits for its fanout before the group is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_close_waits_for_an_ordered_write_and_refuses_its_answer() {
    let (runtime, _lease, _) = open(1).await;
    let written = runtime
        .write_memory_in_order(&shard(), 0, records(1))
        .await
        .expect("written");
    written.answer().expect("answerable before the close");
    let closing = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.close(&shard()).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        matches!(written.answer(), Err(CommitError::LeadershipLost { .. })),
        "a write was answerable after its group began to close",
    );
    assert!(
        !closing.is_finished(),
        "the close finished while a write was still fanning out",
    );
    drop(written);
    assert!(closing.await.expect("joined"));
    assert_eq!(runtime.memory_generation(&shard()), None);
    runtime.shutdown().await;
}

/// **An ordered write reads the lease at admission and at the answer**, as
/// a plain one does.
#[tokio::test]
async fn an_ordered_write_reads_the_lease_at_admission_and_answer() {
    let (runtime, lease, _) = open(1).await;
    let written = runtime
        .write_memory_in_order(&shard(), 0, records(1))
        .await
        .expect("under the lease");
    lease.lapse();
    assert!(matches!(
        written.answer(),
        Err(CommitError::LeadershipLost { .. })
    ));
    drop(written);
    assert!(matches!(
        runtime.write_memory_in_order(&shard(), 0, records(1)).await,
        Err(CommitError::NotAppended { .. })
    ));
    lease.hold();
    runtime.shutdown().await;
}
