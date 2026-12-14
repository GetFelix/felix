use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use felix_broker::{GroupEntry, GroupOp};

use crate::engine::CommitError;
use crate::raft::memory_group::{BrokerLease, MemoryRefusal};
use crate::raft::network::{RaftReply, RaftRequest, RaftTransport, Refused};
use crate::raft::runtime::{GroupRuntime, RuntimeConfig};
use crate::raft::types::GroupId;
use crate::{ShardKey, ShardKind};

/// A lease that holds for its next `left` reads; `u64::MAX` holds for good.
struct Lease(AtomicU64);

impl Lease {
    fn set(&self, left: u64) {
        self.0.store(left, Ordering::SeqCst);
    }
}

impl BrokerLease for Lease {
    fn holds(&self) -> bool {
        self.0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| match left {
                0 => None,
                u64::MAX => Some(u64::MAX),
                left => Some(left - 1),
            })
            .is_ok()
    }
}

struct NoNet;

#[async_trait]
impl RaftTransport for NoNet {
    async fn send(&self, _request: RaftRequest) -> Result<RaftReply, Refused> {
        Err(Refused::Unreachable("no network in this test".into()))
    }
}

fn shard(kind: ShardKind) -> ShardKey {
    ShardKey {
        tenant_id: "t".into(),
        namespace: "ns".into(),
        stream: "jobs".into(),
        shard: 0,
        kind,
    }
}

async fn open(kind: ShardKind, generation: u64) -> (GroupRuntime, Arc<Lease>) {
    let runtime =
        GroupRuntime::start("a", RuntimeConfig::default(), Arc::new(NoNet)).expect("timers");
    let lease = Arc::new(Lease(AtomicU64::new(u64::MAX)));
    runtime
        .open_memory(
            GroupId::new(shard(kind), 0),
            generation,
            NonZeroUsize::new(4).expect("nonzero"),
            lease.clone(),
        )
        .await
        .expect("open");
    (runtime, lease)
}

fn seek(group: &str, to: u64) -> GroupEntry {
    GroupEntry {
        group: group.to_string(),
        op: GroupOp::Seek { to, if_new: false },
    }
}

fn cursor(runtime: &GroupRuntime, group: &str) -> Option<u64> {
    let (_, groups) = runtime
        .memory_groups(&shard(ShardKind::Stream))
        .expect("served");
    groups.read().table().group(group).map(|state| state.cursor)
}

/// **A group write is applied at once, at the next indexes, and read back
/// at the group's generation.**
#[tokio::test]
async fn a_group_write_applies_and_is_visible() {
    let (runtime, _lease) = open(ShardKind::Stream, 5).await;
    let stream = shard(ShardKind::Stream);
    assert_eq!(
        runtime.write_memory_groups(&stream, 5, &[seek("workers", 3)]),
        Ok((5, 1))
    );
    assert_eq!(cursor(&runtime, "workers"), Some(3));
    assert_eq!(
        runtime.write_memory_groups(&stream, 0, &[seek("workers", 7), seek("audit", 1)]),
        Ok((5, 3)),
        "a write routed at no generation takes the group's"
    );
    let (generation, groups) = runtime.memory_groups(&stream).expect("served");
    assert_eq!(generation, 5);
    assert_eq!(groups.read().table().applied(), 3);
    assert_eq!(cursor(&runtime, "workers"), Some(7));
    assert_eq!(cursor(&runtime, "audit"), Some(1));
    runtime.shutdown().await;
}

/// A write routed at another generation is refused with nothing applied.
#[tokio::test]
async fn a_group_write_at_another_generation_is_refused() {
    let (runtime, _lease) = open(ShardKind::Stream, 5).await;
    let refused = runtime.write_memory_groups(&shard(ShardKind::Stream), 4, &[seek("workers", 3)]);
    assert!(
        matches!(refused, Err(CommitError::NotAppended { .. })),
        "{refused:?}"
    );
    assert_eq!(cursor(&runtime, "workers"), None);
    runtime.shutdown().await;
}

/// A lapsed lease refuses a group write before it applies and a reader of
/// the table with the lease as the reason. One that lapses between the
/// apply and the answer is applied but not acknowledged.
#[tokio::test]
async fn a_lapsed_lease_refuses_group_writes_and_reads() {
    let (runtime, lease) = open(ShardKind::Stream, 5).await;
    let stream = shard(ShardKind::Stream);
    lease.set(0);
    let refused = runtime.write_memory_groups(&stream, 5, &[seek("workers", 3)]);
    assert!(
        matches!(refused, Err(CommitError::NotAppended { .. })),
        "{refused:?}"
    );
    assert_eq!(
        runtime
            .memory_groups(&stream)
            .map(|(generation, _)| generation),
        Err(MemoryRefusal::LeaseLapsed)
    );

    // Holds for the admission's read and has lapsed by the answer's.
    lease.set(1);
    let unanswered = runtime.write_memory_groups(&stream, 5, &[seek("workers", 3)]);
    assert!(
        matches!(unanswered, Err(CommitError::LeadershipLost { .. })),
        "{unanswered:?}"
    );
    lease.set(u64::MAX);
    assert_eq!(
        cursor(&runtime, "workers"),
        Some(3),
        "applied before the answer"
    );
    runtime.shutdown().await;
}

/// A stopped group takes no group write and serves no table.
#[tokio::test]
async fn a_stopped_group_refuses_group_writes_and_reads() {
    let (runtime, _lease) = open(ShardKind::Stream, 5).await;
    let stream = shard(ShardKind::Stream);
    runtime.memory_group(&stream).expect("open").stop();
    let refused = runtime.write_memory_groups(&stream, 5, &[seek("workers", 3)]);
    assert!(
        matches!(refused, Err(CommitError::NotAppended { .. })),
        "{refused:?}"
    );
    assert_eq!(
        runtime
            .memory_groups(&stream)
            .map(|(generation, _)| generation),
        Err(MemoryRefusal::Stopped)
    );
    assert!(runtime.close(&stream).await);
    assert_eq!(
        runtime
            .memory_groups(&stream)
            .map(|(generation, _)| generation),
        Err(MemoryRefusal::NoGroup)
    );
    runtime.shutdown().await;
}

/// A cache shard's memory group keeps no group table.
#[tokio::test]
async fn a_cache_shard_has_no_group_table() {
    let (runtime, _lease) = open(ShardKind::Cache, 5).await;
    let cache = shard(ShardKind::Cache);
    let refused = runtime.write_memory_groups(&cache, 5, &[seek("workers", 3)]);
    assert!(
        matches!(refused, Err(CommitError::NotAppended { .. })),
        "{refused:?}"
    );
    assert_eq!(
        runtime
            .memory_groups(&cache)
            .map(|(generation, _)| generation),
        Err(MemoryRefusal::NoGroup)
    );
    runtime.shutdown().await;
}
