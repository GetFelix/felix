use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;

use crate::engine::CommitError;
use crate::raft::engine::{CacheCondition, CacheOp, CacheReply};
use crate::raft::memory_group::BrokerLease;
use crate::raft::network::{RaftReply, RaftRequest, RaftTransport, Refused};
use crate::raft::runtime::{GroupRuntime, RuntimeConfig};
use crate::raft::types::GroupId;
use crate::{ShardKey, ShardKind};

struct Lease(std::sync::atomic::AtomicBool);

impl BrokerLease for Lease {
    fn holds(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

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
        stream: "sessions".into(),
        shard: 0,
        kind: ShardKind::Cache,
    }
}

/// A clock a test moves, in microseconds.
struct TestClock(AtomicU64);

impl TestClock {
    fn advance(&self, by: Duration) {
        self.0.fetch_add(by.as_micros() as u64, Ordering::SeqCst);
    }
}

async fn open_at(clock: Option<Arc<TestClock>>) -> (GroupRuntime, Arc<Lease>) {
    let runtime =
        GroupRuntime::start("a", RuntimeConfig::default(), Arc::new(NoNet)).expect("timers");
    if let Some(clock) = clock {
        runtime.set_clock(Arc::new(move || clock.0.load(Ordering::SeqCst)));
    }
    let lease = Arc::new(Lease(true.into()));
    runtime
        .open_memory(
            GroupId::new(shard(), 0),
            7,
            NonZeroUsize::new(4).expect("nonzero"),
            lease.clone(),
        )
        .await
        .expect("open");
    (runtime, lease)
}

async fn open() -> (GroupRuntime, Arc<Lease>) {
    open_at(None).await
}

fn put(
    key: &str,
    value: &'static str,
    ttl: Option<Duration>,
    condition: CacheCondition,
) -> CacheOp {
    CacheOp::Put {
        key: key.into(),
        value: Bytes::from_static(value.as_bytes()),
        ttl,
        condition,
    }
}

fn written(reply: CacheReply) -> u64 {
    match reply {
        CacheReply::Written { version } => version,
        other => panic!("expected a write, got {other:?}"),
    }
}

#[tokio::test]
async fn a_memory_cache_answers_puts_and_reads_with_versions() {
    let (runtime, _lease) = open().await;
    let first = written(
        runtime
            .write_memory_cache(&shard(), 7, put("k", "v1", None, CacheCondition::None))
            .expect("put"),
    );
    let second = written(
        runtime
            .write_memory_cache(&shard(), 0, put("k", "v2", None, CacheCondition::None))
            .expect("put"),
    );
    assert_eq!(second, first + 1, "one version an entry");
    assert_eq!(
        runtime.read_memory_cache(&shard(), "k").expect("read"),
        Some((Bytes::from_static(b"v2"), second))
    );
    assert_eq!(
        runtime.read_memory_cache(&shard(), "none").expect("read"),
        None
    );
}

/// A version names a value written by this group only: a group opened
/// again starts its versions past every one the closed group gave out.
#[tokio::test]
async fn a_reopened_memory_cache_never_reuses_a_version() {
    let (runtime, lease) = open().await;
    let before = written(
        runtime
            .write_memory_cache(&shard(), 7, put("k", "old", None, CacheCondition::None))
            .expect("put"),
    );
    runtime.close(&shard()).await;
    runtime
        .open_memory(
            GroupId::new(shard(), 0),
            7,
            NonZeroUsize::new(4).expect("nonzero"),
            lease,
        )
        .await
        .expect("reopen");
    let refused = runtime
        .write_memory_cache(
            &shard(),
            7,
            put("k", "new", None, CacheCondition::Version(before)),
        )
        .expect("put if");
    assert_eq!(refused, CacheReply::Refused { version: None });
    let after = written(
        runtime
            .write_memory_cache(&shard(), 7, put("k", "new", None, CacheCondition::None))
            .expect("put"),
    );
    assert!(after > before, "{after} is not past {before}");
}

#[tokio::test]
async fn conditional_writes_check_the_version_they_name() {
    let (runtime, _lease) = open().await;
    let created = written(
        runtime
            .write_memory_cache(&shard(), 7, put("k", "a", None, CacheCondition::Absent))
            .expect("create"),
    );
    assert_eq!(
        runtime
            .write_memory_cache(&shard(), 7, put("k", "b", None, CacheCondition::Absent))
            .expect("create again"),
        CacheReply::Refused {
            version: Some(created)
        }
    );
    let swapped = written(
        runtime
            .write_memory_cache(
                &shard(),
                7,
                put("k", "b", None, CacheCondition::Version(created)),
            )
            .expect("swap"),
    );
    let stale = CacheOp::Delete {
        key: "k".into(),
        version: Some(created),
    };
    assert_eq!(
        runtime
            .write_memory_cache(&shard(), 7, stale)
            .expect("stale delete"),
        CacheReply::Refused {
            version: Some(swapped)
        }
    );
    let current = CacheOp::Delete {
        key: "k".into(),
        version: Some(swapped),
    };
    assert_eq!(
        runtime
            .write_memory_cache(&shard(), 7, current)
            .expect("delete"),
        CacheReply::Removed { version: swapped }
    );
    assert_eq!(
        runtime.read_memory_cache(&shard(), "k").expect("read"),
        None
    );
}

#[tokio::test]
async fn a_take_answers_the_value_it_removed() {
    let (runtime, _lease) = open().await;
    runtime
        .write_memory_cache(&shard(), 7, put("k", "v", None, CacheCondition::None))
        .expect("put");
    assert_eq!(
        runtime.take_memory_cache(&shard(), 7, "k").expect("take"),
        Some(Bytes::from_static(b"v"))
    );
    assert_eq!(
        runtime.take_memory_cache(&shard(), 7, "k").expect("take"),
        None
    );
    assert_eq!(
        runtime.read_memory_cache(&shard(), "k").expect("read"),
        None
    );
}

#[tokio::test]
async fn counters_add_up_in_the_group() {
    let (runtime, _lease) = open().await;
    let add = |delta| CacheOp::Add {
        key: "hits".into(),
        delta,
    };
    assert_eq!(
        runtime
            .write_memory_cache(&shard(), 7, add(2))
            .expect("add"),
        CacheReply::Sum(2)
    );
    assert_eq!(
        runtime
            .write_memory_cache(&shard(), 7, add(3))
            .expect("add"),
        CacheReply::Sum(5)
    );
    assert_eq!(
        runtime.read_memory_counter(&shard(), "hits").expect("read"),
        Some(5)
    );
    assert_eq!(
        runtime
            .read_memory_counter(&shard(), "misses")
            .expect("read"),
        None
    );
}

/// A read past a value's expiry finds it gone, and the delete is written
/// before the answer, so nothing finds it again.
#[tokio::test]
async fn a_read_past_the_ttl_deletes_the_value() {
    let clock = Arc::new(TestClock(AtomicU64::new(1_000_000_000)));
    let (runtime, _lease) = open_at(Some(Arc::clone(&clock))).await;
    let version = written(
        runtime
            .write_memory_cache(
                &shard(),
                7,
                put("k", "v", Some(Duration::from_secs(1)), CacheCondition::None),
            )
            .expect("put"),
    );
    assert!(
        runtime
            .read_memory_cache(&shard(), "k")
            .expect("read")
            .is_some()
    );
    clock.advance(Duration::from_secs(2));
    assert_eq!(
        runtime.read_memory_cache(&shard(), "k").expect("read"),
        None
    );
    let group = runtime.memory_group(&shard()).expect("group");
    assert_eq!(
        group.cache_next_expiry(),
        None,
        "the expired value is deleted"
    );
    // A conditional write sees it as absent too.
    assert_eq!(
        runtime
            .write_memory_cache(
                &shard(),
                7,
                put("k", "w", None, CacheCondition::Version(version))
            )
            .expect("put if"),
        CacheReply::Refused { version: None }
    );
}

/// A value nobody reads again is still deleted once it expires.
#[tokio::test]
async fn the_expiry_task_deletes_a_value_when_it_expires() {
    let (runtime, _lease) = open().await;
    runtime
        .write_memory_cache(
            &shard(),
            7,
            put(
                "k",
                "v",
                Some(Duration::from_millis(30)),
                CacheCondition::None,
            ),
        )
        .expect("put");
    let group = runtime.memory_group(&shard()).expect("group");
    assert!(group.cache_next_expiry().is_some());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while group.cache_next_expiry().is_some() {
        assert!(tokio::time::Instant::now() < deadline, "never expired");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Keys spread over the cache's stripes all expire, and a put that
/// expires sooner wakes the task sleeping toward a later value in another
/// stripe.
#[tokio::test]
async fn the_expiry_task_deletes_values_in_every_stripe() {
    let (runtime, _lease) = open().await;
    let later = put(
        "later",
        "v",
        Some(Duration::from_secs(3600)),
        CacheCondition::None,
    );
    runtime.write_memory_cache(&shard(), 7, later).expect("put");
    let group = runtime.memory_group(&shard()).expect("group");
    // Let the task go to sleep toward the hour-long value.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let hour = group.cache_next_expiry().expect("one value expires");
    for key in 0..32 {
        let soon = put(
            &format!("k{key}"),
            "v",
            Some(Duration::from_millis(30)),
            CacheCondition::None,
        );
        runtime.write_memory_cache(&shard(), 7, soon).expect("put");
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while group.cache_next_expiry() != Some(hour) {
        assert!(tokio::time::Instant::now() < deadline, "never expired");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_memory_cache_follows_the_lease_and_the_generation() {
    let (runtime, lease) = open().await;
    runtime
        .write_memory_cache(&shard(), 7, put("k", "v", None, CacheCondition::None))
        .expect("put");
    let other = runtime.write_memory_cache(&shard(), 8, put("k", "w", None, CacheCondition::None));
    assert!(
        matches!(other, Err(CommitError::NotAppended { .. })),
        "{other:?}"
    );
    lease.0.store(false, Ordering::SeqCst);
    let lapsed = runtime.write_memory_cache(&shard(), 7, put("k", "w", None, CacheCondition::None));
    assert!(
        matches!(lapsed, Err(CommitError::NotAppended { .. })),
        "{lapsed:?}"
    );
    let read = runtime.read_memory_cache(&shard(), "k");
    assert!(
        matches!(read, Err(CommitError::NotAppended { .. })),
        "{read:?}"
    );
    let sum = runtime.read_memory_counter(&shard(), "k");
    assert!(
        matches!(sum, Err(CommitError::NotAppended { .. })),
        "{sum:?}"
    );
    lease.0.store(true, Ordering::SeqCst);
    assert_eq!(
        runtime
            .read_memory_cache(&shard(), "k")
            .expect("read")
            .map(|(value, _)| value),
        Some(Bytes::from_static(b"v"))
    );
}

/// **The expiry task does not keep its group alive.** It holds the group
/// only for each pass, so a group dropped while the task waits is freed
/// rather than kept until its cache is stopped.
#[tokio::test]
async fn the_expiry_task_lets_a_dropped_group_go() {
    let clock: crate::raft::propose::Clock = Arc::new(|| 0);
    let group = super::MemoryGroup::open(
        GroupId::new(shard(), 0),
        crate::raft::types::MemberId::new("a", 1),
        7,
        NonZeroUsize::new(4).expect("nonzero"),
        Arc::new(Lease(true.into())),
        clock,
    )
    .await
    .expect("open");
    let group = Arc::new(group);
    group.start_expiry();
    // Let the task make its first pass and start waiting.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    let weak = Arc::downgrade(&group);
    drop(group);
    tokio::time::timeout(Duration::from_secs(5), async {
        while weak.strong_count() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the expiry task kept the dropped group alive");
}
