//! Served in-memory shards run as memory groups on the Raft runtime, and
//! every write to one passes through its group.

use felix_replication::engine::CommitError;
use felix_replication::raft::{BrokerLease, GroupRuntime, Record};

use super::*;
use crate::shards::engine::StreamEngine;
use crate::shards::raft::RaftShards;
use crate::shards::raft::standalone::NoPeers;

/// A broker serving through memory groups, the engine its write paths call,
/// and the lease the groups read.
struct Served {
    memory: MemoryShards,
    fence: Arc<ShardFence>,
    engine: StreamEngine,
    runtime: GroupRuntime,
    lease: Arc<LeaseState>,
}

async fn served(root: &std::path::Path) -> Served {
    let broker = broker(root).await;
    let (fence, lease) = leased();
    let runtime =
        GroupRuntime::start(LOCAL, Default::default(), Arc::new(NoPeers)).expect("runtime");
    let memory = memory(&broker, &fence).with_groups(MemoryGroups {
        runtime: runtime.clone(),
        lease: Arc::clone(&lease) as Arc<dyn BrokerLease>,
    });
    let router = Arc::new(ShardRouter::new(
        LOCAL,
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let engine = StreamEngine::new(Some(Arc::new(IngressRouter::new(
        router,
        Arc::clone(&fence),
    ))));
    engine.set_raft(RaftShards::new(
        Arc::clone(&broker),
        runtime.clone(),
        LOCAL.to_string(),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));
    Served {
        memory,
        fence,
        engine,
        runtime,
        lease,
    }
}

async fn apply(memory: &MemoryShards, of: &[ShardAssignment]) {
    let mut fed = assignments(of);
    let taken = memory.take(&mut fed);
    memory.apply(&taken).await;
}

async fn write(engine: &StreamEngine, generation: u64) -> Result<(), CommitError> {
    engine
        .write_in_memory(
            Some(&key(0)),
            generation,
            &[bytes::Bytes::from_static(b"tick")],
            None,
        )
        .await
}

fn record() -> Vec<Record> {
    vec![Record {
        timestamp_micros: 0,
        payload: bytes::Bytes::from_static(b"tick"),
        headers: None,
    }]
}

/// **A served shard runs as a memory group at the assigned generation, and
/// a write the fence admits is still refused by the group once the lease
/// has lapsed.** The group reads the lease itself, so a write path that
/// skips the fence's check cannot write past a lapse.
#[tokio::test]
async fn a_memory_group_refuses_a_write_once_the_lease_lapses() {
    let root = tempfile::tempdir().expect("tempdir");
    let served = served(root.path()).await;
    apply(&served.memory, &[assigned(LOCAL, 5)]).await;
    assert_eq!(served.runtime.memory_generation(&key(0)), Some(5));
    write(&served.engine, 5)
        .await
        .expect("a write under the lease");

    served.lease.surrender();
    let refused = write(&served.engine, 5).await;
    assert!(
        matches!(refused, Err(CommitError::NotAppended { .. })),
        "a write passed the memory group after the lease lapsed: {refused:?}",
    );
}

/// **On a broker with memory groups, a shard without one takes no write**,
/// whatever the fence says: the check fails closed.
#[tokio::test]
async fn a_shard_without_a_memory_group_takes_no_write() {
    let root = tempfile::tempdir().expect("tempdir");
    let served = served(root.path()).await;
    served.fence.serve_in_memory(&key(0));
    served.fence.open(&key(0), 5);
    assert!(served.fence.admit(&key(0), 5).is_ok());
    assert!(
        matches!(
            write(&served.engine, 5).await,
            Err(CommitError::NotAppended { .. })
        ),
        "a write went in without a memory group",
    );
}

/// **Once the control plane places the shard on another broker, the old
/// owner's group is closed**: a write routed at the generation it served is
/// refused, and nothing serves the shard here.
#[tokio::test]
async fn an_old_owner_closes_its_group_when_the_shard_moves() {
    let root = tempfile::tempdir().expect("tempdir");
    let served = served(root.path()).await;
    apply(&served.memory, &[assigned(LOCAL, 5)]).await;
    write(&served.engine, 5).await.expect("served");

    apply(&served.memory, &[assigned("broker-b", 7)]).await;
    assert_eq!(served.runtime.memory_generation(&key(0)), None);
    assert!(
        served
            .runtime
            .write_memory(&key(0), 5, record())
            .await
            .is_err(),
        "the old owner's memory group still took a write after the move",
    );
}

/// **A release closes the group before the release is reported**, so the
/// control plane never names the successor while this group can still
/// answer a write.
#[tokio::test]
async fn a_released_group_is_closed_before_it_is_reported() {
    let root = tempfile::tempdir().expect("tempdir");
    let served = served(root.path()).await;
    apply(&served.memory, &[assigned(LOCAL, 5)]).await;

    let mut release = assigned(LOCAL, 6);
    release.state = "draining".to_string();
    release.successor = Some("broker-b".to_string());
    release.replicas = vec!["broker-b".to_string()];
    apply(&served.memory, &[release]).await;

    assert_eq!(served.memory.released(), vec![(key(0), 6)]);
    assert_eq!(served.runtime.memory_generation(&key(0)), None);
    assert!(
        served
            .runtime
            .write_memory(&key(0), 0, record())
            .await
            .is_err(),
        "a released shard's memory group still took a write",
    );
}

/// **The next generation on the same owner keeps its group** and serves at
/// the new generation, refusing the old one.
#[tokio::test]
async fn the_next_generation_keeps_the_group() {
    let root = tempfile::tempdir().expect("tempdir");
    let served = served(root.path()).await;
    apply(&served.memory, &[assigned(LOCAL, 5)]).await;
    apply(&served.memory, &[assigned(LOCAL, 6)]).await;
    assert_eq!(served.runtime.memory_generation(&key(0)), Some(6));
    write(&served.engine, 6)
        .await
        .expect("served at the new generation");
    assert!(write(&served.engine, 5).await.is_err());
}

/// **A group that cannot carry on to the next generation closes the shard**,
/// rather than leaving it served with nothing behind the fence, and the
/// next pass opens a fresh group.
#[tokio::test]
async fn a_shard_whose_group_cannot_carry_on_reopens_next_pass() {
    let root = tempfile::tempdir().expect("tempdir");
    let served = served(root.path()).await;
    apply(&served.memory, &[assigned(LOCAL, 5)]).await;
    // Lost behind the shard's back.
    assert!(served.runtime.close(&key(0)).await);

    apply(&served.memory, &[assigned(LOCAL, 6)]).await;
    assert_eq!(
        served.memory.servable().get(&key(0)),
        None,
        "served at the next generation with no memory group",
    );
    apply(&served.memory, &[assigned(LOCAL, 6)]).await;
    assert_eq!(served.memory.servable().get(&key(0)), Some(&6));
    assert_eq!(served.runtime.memory_generation(&key(0)), Some(6));
    write(&served.engine, 6).await.expect("served again");
}

/// **A group opened by a pass that is dropped before it serves the shard is
/// closed again**, so the slot is free for the next pass.
#[tokio::test]
async fn a_group_opened_by_a_dropped_pass_frees_its_slot() {
    let root = tempfile::tempdir().expect("tempdir");
    let served = served(root.path()).await;
    let opened = served.memory.open_group(&key(0), 5).await.expect("opened");
    drop(opened);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while served.runtime.memory_generation(&key(0)).is_some()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    apply(&served.memory, &[assigned(LOCAL, 5)]).await;
    assert_eq!(
        served.memory.servable().get(&key(0)),
        Some(&5),
        "the slot a dropped pass opened kept the shard from opening",
    );
}
