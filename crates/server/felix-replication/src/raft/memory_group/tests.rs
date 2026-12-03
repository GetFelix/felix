use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use openraft::impls::EmptyNode;
use openraft::raft::VoteRequest;
use openraft::type_config::alias::{LeaderIdOf, VoteOf};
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
    let runtime =
        GroupRuntime::start("a", RuntimeConfig::default(), Arc::new(NoNet)).expect("timers");
    let lease = Lease::holding();
    let member = runtime
        .open_memory(
            GroupId::new(shard(), 1),
            generation,
            NonZeroUsize::new(64).expect("nonzero"),
            lease.clone(),
        )
        .await
        .expect("open");
    (runtime, lease, member)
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
        first.index + 1,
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
        (first.index + RECORDS, first.index + 2 * RECORDS),
        "the two batches interleaved"
    );
    runtime.shutdown().await;
}

/// openraft refuses a batch whole before appending any of it. A refusal
/// after one of its entries was applied leaves that entry written, so the
/// outcome is unknown and the write must not be retried as if nothing landed.
#[test]
fn a_refusal_after_an_applied_entry_is_outcome_unknown() {
    let forward = || {
        openraft::error::ClientWriteError::<ShardTypes>::ForwardToLeader(
            openraft::error::ForwardToLeader::new(MemberId::new("a", 1), EmptyNode {}),
        )
    };
    assert!(matches!(
        super::refused(&forward(), false),
        CommitError::NotAppended { .. }
    ));
    assert!(matches!(
        super::refused(&forward(), true),
        CommitError::LeadershipLost { .. }
    ));
}
