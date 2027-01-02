use felix_storage::log::Index;
use std::net::SocketAddr;
use std::path::Path;

use felix_broker::{ConsistencyLevel, StreamMetadata};
use felix_replication::raft::{
    AgreeingPeers, MembershipProgress, RaftReply, RaftRequest, RaftTransport, Refused, Role,
    RuntimeConfig,
};

use super::*;
use crate::shards::write::{ShardWrite, WriteAt, WriteFailure};

pub(crate) const INCARNATION: u64 = 3;

pub(crate) fn key(stream: &str, shard: u32) -> ShardKey {
    ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: stream.to_string(),
        shard,
        kind: ShardKind::Stream,
    }
}

pub(crate) fn assigned(key: ShardKey, incarnation: u64) -> ShardAssignment {
    ShardAssignment {
        key,
        leader: "broker-a".to_string(),
        replicas: vec!["broker-a".to_string()],
        generation: 1,
        state: "active".to_string(),
        successor: None,
        routing: Default::default(),
        incarnation,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        target: None,
        targets_withheld: false,
        raft_formed: None,
        raft_voters: None,
        raft_bases: None,
        raft_seed: None,
        raft_floor: None,
        move_reason: None,
        placed: None,
    }
}

pub(crate) fn assignments(
    all: impl IntoIterator<Item = ShardAssignment>,
) -> HashMap<ShardKey, ShardAssignment> {
    let mut map = HashMap::default();
    for assignment in all {
        map.insert(assignment.key.clone(), assignment);
    }
    map
}

/// `assignment` with the target the control plane stores once each broker
/// in `all` has reported the copy id its member opened with. A group forms
/// only on a stored target, so every test that forms one feeds this.
pub(crate) fn stored(mut assignment: ShardAssignment, all: &[&Arc<RaftShards>]) -> ShardAssignment {
    let members = all
        .iter()
        .map(|shards| {
            let member = shards
                .runtime
                .status(&assignment.key)
                .expect("an open member")
                .member;
            (member.broker.to_string(), member.copy)
        })
        .collect();
    // The oldest version, so every target a test feeds later is newer.
    assignment.target = Some(crate::shards::watch::RaftTarget {
        version: crate::shards::watch::RaftTargetVersion {
            incarnation: 0,
            counter: 0,
        },
        members,
    });
    assignment
}

/// Feed `assignment` to every broker in `all`, so each opens its member and
/// mints its copy id, then feed it with the target those ids make, as the
/// control plane would, until the group forms. The lowest broker forms it
/// off the pass and asks again only on a later pass, as the feed does.
pub(crate) async fn form_on(all: &[&Arc<RaftShards>], assignment: ShardAssignment) {
    for shards in all {
        shards.take(&mut assignments([assignment.clone()])).await;
    }
    let key = assignment.key.clone();
    let stored = stored(assignment.clone(), all);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        for shards in all {
            shards.take(&mut assignments([stored.clone()])).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        let formed = all.iter().any(|shards| {
            shards
                .runtime
                .status(&key)
                .is_some_and(|status| status.term > 0 || status.last_index.is_some())
        });
        if formed {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out: the group to form"
        );
    }
    // Back to the view with no target the tests that follow are written
    // against: a held target waits for a fresh enough view to be told.
    for shards in all {
        shards.take(&mut assignments([assignment.clone()])).await;
    }
}

/// [`form_on`] for a group of one.
pub(crate) async fn take_formed(shards: &Arc<RaftShards>, assignment: ShardAssignment) {
    form_on(&[shards], assignment).await;
}

/// A broker that leaves durable streams to their engines, with the durable
/// stream `orders` at [`INCARNATION`] and the in-memory stream `scratch`.
pub(crate) async fn broker(root: &Path) -> Arc<Broker> {
    broker_of(root, 1).await
}

/// [`broker`], with `orders` asking for `replicas` brokers a shard.
pub(crate) async fn broker_of(root: &Path, replicas: u32) -> Arc<Broker> {
    broker_at(
        root,
        replicas,
        INCARNATION,
        ConsistencyLevel::Leader,
        FsyncMode::None,
    )
    .await
}

/// [`broker_of`], with `orders` at `incarnation` and `consistency`, and
/// the storage at `fsync`.
pub(crate) async fn broker_at(
    root: &Path,
    replicas: u32,
    incarnation: u64,
    consistency: ConsistencyLevel,
    fsync: FsyncMode,
) -> Arc<Broker> {
    let config = LogConfig {
        fsync_mode: fsync,
        preallocate_segments: false,
        ..LogConfig::default()
    };
    broker_with_config(root, replicas, incarnation, consistency, config).await
}

/// [`broker_at`], with the storage opened on `config`.
pub(crate) async fn broker_with_config(
    root: &Path,
    replicas: u32,
    incarnation: u64,
    consistency: ConsistencyLevel,
    config: LogConfig,
) -> Arc<Broker> {
    let broker = Broker::new(felix_storage::EphemeralCache::new().into());
    registered(broker, root, replicas, incarnation, consistency, config).await
}

/// [`broker_with_config`] on `broker`, for a test that needs it built
/// another way.
pub(crate) async fn registered(
    broker: Broker,
    root: &Path,
    replicas: u32,
    incarnation: u64,
    consistency: ConsistencyLevel,
    config: LogConfig,
) -> Arc<Broker> {
    raise_open_file_limit();
    let storage = felix_broker::DurableStorage::open(root, config).expect("storage");
    let broker = broker.with_durable_storage(storage);
    broker.require_registered_streams();
    broker.leave_durable_streams_to_engines();
    broker.register_tenant("t1").await.expect("tenant");
    broker.register_namespace("t1", "ns").await.expect("ns");
    broker
        .register_stream(
            "t1",
            "ns",
            "orders",
            StreamMetadata {
                durable: true,
                incarnation,
                replication_factor: Some(replicas),
                consistency,
                ..StreamMetadata::default()
            },
        )
        .await
        .expect("orders");
    broker
        .register_stream(
            "t1",
            "ns",
            "scratch",
            StreamMetadata {
                durable: false,
                ..StreamMetadata::default()
            },
        )
        .await
        .expect("scratch");
    Arc::new(broker)
}

/// [`broker`] on a durable cache store with counters, with `cache`
/// registered at [`INCARNATION`] on one broker a shard.
pub(crate) async fn cache_broker(root: &Path, cache: &str) -> Arc<Broker> {
    cache_broker_of(root, cache, 1).await
}

/// [`cache_broker`], with `cache` asking for `replicas` brokers a shard.
pub(crate) async fn cache_broker_of(root: &Path, cache: &str, replicas: u32) -> Arc<Broker> {
    let config = || LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        ..LogConfig::default()
    };
    let store = felix_storage::LogCache::open(root.join("caches"), config()).expect("cache");
    let counters =
        felix_storage::CounterStore::open(root.join("counters"), config()).expect("counters");
    let broker = Broker::new(Box::new(store)).with_counters(Arc::new(counters));
    let broker = registered(
        broker,
        root,
        1,
        INCARNATION,
        ConsistencyLevel::Quorum,
        config(),
    )
    .await;
    let metadata = felix_broker::CacheMetadata {
        consistency: ConsistencyLevel::Quorum,
        incarnation: INCARNATION,
        replication_factor: Some(replicas),
    };
    broker
        .register_cache("t1", "ns", cache, metadata)
        .await
        .expect("cache registered");
    broker
}

/// Take the hard open-file limit, as a broker's start does. These tests run
/// many brokers in one process at once, together past a soft limit of 1,024
/// (256 on macOS), and a member that cannot open a file never serves.
fn raise_open_file_limit() {
    felix_storage::open_files::raise_soft_limit_once();
}

/// **The brokers these tests start run at the hard open-file limit**, as a
/// started broker does, not at whatever soft limit the test process got.
#[tokio::test]
async fn test_brokers_run_at_the_hard_open_file_limit() {
    let root = tempfile::tempdir().expect("tempdir");
    let _broker = broker(root.path()).await;
    let (before, after) = felix_storage::open_files::raise_soft_limit().expect("the limit");
    assert_eq!(before, after, "a broker was started below the hard limit");
}

/// `broker`'s Raft shards, with its readers bound by them as startup does.
pub(crate) fn shards(broker: &Arc<Broker>) -> Arc<RaftShards> {
    let shards = unbound_shards(broker);
    broker.set_read_bounds(Arc::new(crate::shards::routing::CommittedReads::new(
        Arc::new(engine(&shards)),
    )));
    shards
}

/// [`shards`] on a broker nothing tells what its groups committed.
fn unbound_shards(broker: &Arc<Broker>) -> Arc<RaftShards> {
    let shards = held_shards(broker);
    open_root(broker, &shards);
    shards
}

/// A fleet that has finalized nothing: every member fsyncs on commit.
pub(crate) fn no_fleet() -> Arc<felix_common::fleet::FleetGate> {
    Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new()))
}

/// [`unbound_shards`] whose data root has not passed the restore gate.
pub(crate) fn held_shards(broker: &Arc<Broker>) -> Arc<RaftShards> {
    held_shards_in(broker, no_fleet())
}

fn held_shards_in(
    broker: &Arc<Broker>,
    fleet: Arc<felix_common::fleet::FleetGate>,
) -> Arc<RaftShards> {
    let runtime =
        GroupRuntime::start("broker-a", timers(), Arc::new(AgreeingPeers)).expect("runtime");
    RaftShards::new(Arc::clone(broker), runtime, "broker-a".to_string(), fleet)
}

/// [`shards`] whose fleet finalized `raft_batch_entries`, on a broker that
/// then takes conditional and idempotent batches of several records: each
/// is one entry.
pub(crate) fn batched_shards(broker: &Arc<Broker>) -> Arc<RaftShards> {
    broker.allow_raft_batch_entries_when(|| true);
    let features = [felix_common::fleet::RAFT_BATCH_ENTRIES.name()];
    let fleet = Arc::new(felix_common::fleet::FleetGate::seeded(features, features));
    let shards = held_shards_in(broker, fleet);
    open_root(broker, &shards);
    broker.set_read_bounds(Arc::new(crate::shards::routing::CommittedReads::new(
        Arc::new(engine(&shards)),
    )));
    shards
}

/// Pass `broker`'s data root through the restore gate and let `shards` open
/// members on it, as a start does. The control plane's copy is one from
/// before any mark, so a root a test opens a second time passes too.
pub(crate) fn open_root(broker: &Arc<Broker>, shards: &RaftShards) {
    use felix_storage::raft_copy::{ControlPlaneCopy, Evidence, Gate, check, random_copy_id};
    let root = broker
        .durable_storage()
        .expect("storage")
        .root()
        .to_path_buf();
    let (storage_id, _) = felix_storage::storage_identity::load_or_create(&root, || {
        felix_common::random::uuid_v4().into_bytes()
    })
    .expect("storage id");
    let gate = check(
        &root,
        Evidence {
            witness_dir: None,
            control_plane: Some(ControlPlaneCopy {
                storage_id,
                sequence: 0,
            }),
            restored: false,
        },
    )
    .expect("gate");
    let Gate::Passed(passed) = gate else {
        panic!("the root did not pass the gate: {gate:?}");
    };
    shards.set_root(Arc::new(CopyRoot::open(root, passed, random_copy_id)));
}

/// The directory `orders` shard 0 opens on.
fn orders_dir(broker: &Arc<Broker>) -> std::path::PathBuf {
    let storage = broker.durable_storage().expect("storage");
    storage
        .claim_for_raft("t1", "ns", "orders", 0, INCARNATION)
        .expect("directory")
        .0
}

/// Take `orders` and wait until its group of one is led and served.
async fn lead_orders(shards: &Arc<RaftShards>) {
    let orders = key("orders", 0);
    take_formed(shards, assigned(orders.clone(), INCARNATION)).await;
    until("the led term to be served", || {
        shards.leading(&orders).is_some()
    })
    .await;
}

/// **The copy id report names the copy the open member votes under.** It
/// is read from the member, which opened only once its copy file was
/// synced, and carries what the view's target says of this broker, so the
/// report stops once the control plane names the copy.
#[tokio::test]
async fn an_open_member_is_held_for_the_copy_id_report() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    assert!(shards.held_copies().is_empty());
    lead_orders(&shards).await;
    let copy = shards.runtime.status(&orders).expect("status").member.copy;
    let held = |in_target, withheld| copy_id::Held {
        key: orders.clone(),
        incarnation: INCARNATION,
        copy,
        epoch: 0,
        set: ["broker-a".to_string()].into(),
        in_target,
        withheld,
    };
    assert_eq!(shards.held_copies(), vec![held(None, false)]);

    let mut named = assigned(orders.clone(), INCARNATION);
    named.target = Some(crate::shards::watch::RaftTarget {
        version: crate::shards::watch::RaftTargetVersion {
            incarnation: 0,
            counter: 1,
        },
        members: [("broker-a".to_string(), copy)].into(),
    });
    shards.take(&mut assignments([named.clone()])).await;
    assert_eq!(shards.held_copies(), vec![held(Some(copy), false)]);

    // A withheld view says nothing of the target.
    named.targets_withheld = true;
    shards.take(&mut assignments([named])).await;
    assert_eq!(shards.held_copies(), vec![held(None, true)]);
    shards.shutdown().await;
}

/// **A copy the record's epoch has left is closed, and its open is
/// refused** (#3289). This one holds a log and no `raft-epoch`, as a copy
/// a re-form never read does: past epoch 0 it is of epoch 0, it would
/// elect itself in its old membership, and the group's floor and target
/// never hear of it.
#[tokio::test]
async fn a_copy_the_records_epoch_has_left_is_closed() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    lead_orders(&shards).await;
    until("a floor at epoch 0", || {
        shards
            .led_floors()
            .iter()
            .any(|led| led.key == orders && led.epoch == 0)
    })
    .await;
    assert_eq!(shards.held_copies().len(), 1);

    // Bases that kept the log: not an abandon.
    let mut reformed = assigned(orders.clone(), INCARNATION);
    reformed.placed = Some(crate::shards::watch::PlacedEpoch {
        epoch: 1,
        ..Default::default()
    });
    reformed.raft_bases = Some(reformed_once());
    shards.take(&mut assignments([reformed.clone()])).await;
    assert!(shards.runtime.status(&orders).is_none(), "closed");
    assert!(shards.led_floors().is_empty());
    assert!(shards.held_copies().is_empty());
    // The same pass opens it again unless the open refuses it.
    shards.take(&mut assignments([reformed])).await;
    assert!(shards.runtime.status(&orders).is_none(), "refused");
    assert_eq!(
        felix_storage::raft_copy::group_epoch(&orders_dir(&broker)).expect("read"),
        None,
        "its data is left as it was"
    );

    // A view with no record, as from a control plane that predates it, is
    // at epoch 0, and the copy opens in it.
    shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    assert!(shards.runtime.status(&orders).is_some(), "open at epoch 0");
    shards.shutdown().await;
}

/// **A copy whose cached epoch is missing is still closed** once the
/// record passes its epoch: the close reads the open group's epoch, not the
/// cache, which a failed read leaves empty (#3289).
#[tokio::test]
async fn a_copy_with_no_cached_epoch_is_closed_when_the_record_leaves_it() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    lead_orders(&shards).await;
    shards.epochs.lock().clear();

    let mut reformed = assigned(orders.clone(), INCARNATION);
    reformed.placed = Some(crate::shards::watch::PlacedEpoch {
        epoch: 1,
        ..Default::default()
    });
    reformed.raft_bases = Some(reformed_once());
    shards.take(&mut assignments([reformed])).await;
    assert!(shards.runtime.status(&orders).is_none(), "closed");
    shards.shutdown().await;
}

/// **A copy ahead of the record stays open.** The record only moves on, so
/// a view behind the copy is stale, and closing on it would shut out a
/// member of the current epoch.
#[tokio::test]
async fn a_copy_ahead_of_the_record_stays_open() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    let mut placed = assigned(orders.clone(), INCARNATION);
    placed.placed = Some(crate::shards::watch::PlacedEpoch {
        epoch: 1,
        ..Default::default()
    });
    placed.raft_bases = Some(reformed_once());
    shards.take(&mut assignments([placed])).await;
    assert!(shards.runtime.status(&orders).is_some(), "open");
    shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    assert!(shards.runtime.status(&orders).is_some(), "still open");
    shards.shutdown().await;
}

fn reformed_once() -> crate::shards::watch::RaftBases {
    use crate::shards::watch::{RaftBases, RaftEpochBase, RaftLogId};
    RaftBases {
        incarnation: INCARNATION,
        bases: vec![RaftEpochBase {
            base_last: Some(RaftLogId {
                index: 9,
                epoch: 0,
                term: 1,
            }),
            first_index: 20,
            first_offset: None,
            lost_end: None,
        }],
    }
}

/// **A copy placed fresh past epoch 0 takes the record's epoch before its
/// member opens.** Without a `raft-epoch` it would never send its copy id,
/// so it would stay a learner for good (#2882).
#[tokio::test]
async fn a_fresh_copy_past_epoch_zero_takes_the_records_epoch() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    let mut placed = assigned(orders.clone(), INCARNATION);
    placed.placed = Some(crate::shards::watch::PlacedEpoch {
        epoch: 1,
        ..Default::default()
    });
    placed.raft_bases = Some(reformed_once());
    shards.take(&mut assignments([placed])).await;
    assert!(shards.runtime.status(&orders).is_some(), "open");
    assert_eq!(
        felix_storage::raft_copy::group_epoch(&orders_dir(&broker)).expect("read"),
        Some(1)
    );
    let held = shards.held_copies();
    assert_eq!(held.len(), 1, "the copy id is reported");
    assert_eq!(held[0].epoch, 1);
    shards.shutdown().await;
}

/// **A blank copy of a group past epoch 0 never forms it from index 0.**
/// An abandoned epoch has an empty base, so its only copy is blank and its
/// set is full; forming would give out offsets the lost epoch may have
/// acknowledged.
#[tokio::test]
async fn a_blank_copy_past_epoch_zero_does_not_form_the_group() {
    blank_copy_past_epoch_zero(1).await;
}

/// The same with a record whose bases do not cover its epoch: they say
/// nothing of the epoch's first index, so the copy still does not form.
#[tokio::test]
async fn a_blank_copy_does_not_form_the_group_when_the_bases_are_short() {
    blank_copy_past_epoch_zero(2).await;
}

async fn blank_copy_past_epoch_zero(epoch: u64) {
    use crate::shards::watch::{RaftBases, RaftEpochBase};
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    let mut placed = assigned(orders.clone(), INCARNATION);
    placed.placed = Some(crate::shards::watch::PlacedEpoch {
        epoch,
        ..Default::default()
    });
    placed.raft_bases = Some(RaftBases {
        incarnation: INCARNATION,
        bases: vec![RaftEpochBase {
            base_last: None,
            first_index: 1 << 30,
            first_offset: None,
            lost_end: None,
        }],
    });
    shards.take(&mut assignments([placed.clone()])).await;
    // Bases short of the epoch keep the blank copy closed from the start.
    let stored = if shards.runtime.status(&orders).is_some() {
        stored(placed, &[&shards])
    } else {
        placed
    };
    for _ in 0..10 {
        shards.take(&mut assignments([stored.clone()])).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let status = shards.runtime.status(&orders);
    assert!(
        status
            .as_ref()
            .is_none_or(|status| (status.term, status.last_index) == (0, None)),
        "formed a group past epoch 0 from index 0: {status:?}"
    );
    shards.shutdown().await;
}

/// **A blank copy of an abandoned epoch starts at the epoch's first index
/// once its report seeds the epoch.** It leads a group of one there, with
/// nothing below the first index, under the copy id the seed names.
#[tokio::test]
async fn a_blank_copy_of_an_abandoned_epoch_starts_at_its_first_index() {
    use crate::shards::watch::{RaftBases, RaftEpochBase, RaftVoters};
    const FIRST: u64 = 1 << 30;
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    let mut placed = assigned(orders.clone(), INCARNATION);
    placed.placed = Some(crate::shards::watch::PlacedEpoch {
        epoch: 1,
        ..Default::default()
    });
    placed.raft_bases = Some(RaftBases {
        incarnation: INCARNATION,
        bases: vec![RaftEpochBase {
            base_last: None,
            first_index: FIRST,
            first_offset: None,
            lost_end: None,
        }],
    });
    shards.take(&mut assignments([placed.clone()])).await;
    let copy = shards.runtime.status(&orders).expect("open").member.copy;
    let mut seeded = stored(placed, &[&shards]);
    seeded.raft_seed = Some(RaftVoters {
        incarnation: INCARNATION,
        epoch: 1,
        index: 0,
        members: std::collections::BTreeMap::from([("broker-a".to_string(), copy)]),
        starts: Default::default(),
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while shards.leading(&orders).is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out: the abandoned epoch to start"
        );
        shards.take(&mut assignments([seeded.clone()])).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let status = shards.runtime.status(&orders).expect("open");
    assert_eq!(status.member.copy, copy, "the copy id the seed names");
    assert!(
        status.last_index >= Some(FIRST),
        "the group's first entry is below the epoch's first index: {:?}",
        status.last_index
    );
    let log = shards.log_of(&orders).await.expect("open member");
    assert!(
        felix_storage::log::AppendOnlyLog::tail_offset(&log)
            .await
            .expect("tail")
            > FIRST
    );
    shards.shutdown().await;
}

/// **A broker of an abandoned epoch that comes back never leads its old
/// group.** The record has moved the shard to another broker's empty epoch;
/// an old member that elected itself would serve, and take writes for, a
/// group the operator gave up.
#[tokio::test]
async fn a_copy_of_an_abandoned_epoch_does_not_lead_when_it_returns() {
    abandoned_copy_returns(1).await;
}

/// The same with a record whose bases do not cover its epoch: they cannot
/// say the later epochs kept the copy's log, so an open member is closed
/// and a restarted one is not opened.
#[tokio::test]
async fn a_copy_behind_a_record_with_short_bases_does_not_lead() {
    abandoned_copy_returns(2).await;
}

async fn abandoned_copy_returns(epoch: u64) {
    use crate::shards::watch::{RaftBases, RaftEpochBase, RaftVoters};
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    until("the old epoch to be led", || {
        shards.leading(&orders).is_some()
    })
    .await;

    let mut abandoned = assigned(orders.clone(), INCARNATION);
    abandoned.leader = "broker-b".to_string();
    abandoned.replicas = vec!["broker-b".to_string()];
    abandoned.generation = 2;
    abandoned.placed = Some(crate::shards::watch::PlacedEpoch {
        epoch,
        ..Default::default()
    });
    abandoned.raft_bases = Some(RaftBases {
        incarnation: INCARNATION,
        bases: vec![RaftEpochBase {
            base_last: None,
            first_index: 1 << 30,
            first_offset: None,
            lost_end: None,
        }],
    });
    abandoned.raft_seed = Some(RaftVoters {
        incarnation: INCARNATION,
        epoch,
        index: 0,
        members: std::collections::BTreeMap::from([("broker-b".to_string(), 7)]),
        starts: Default::default(),
    });
    // Still open when the record moves on, as on a broker cut off while
    // the operator abandoned the group.
    shards.take(&mut assignments([abandoned.clone()])).await;
    assert!(
        shards.runtime.status(&orders).is_none(),
        "the old epoch's member stayed open"
    );
    shards.shutdown().await;
    drop(shards);
    drop(broker);

    // Restarted.
    let broker = self::broker(root.path()).await;
    let back = self::shards(&broker);
    for _ in 0..40 {
        back.take(&mut assignments([abandoned.clone()])).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            back.leading(&orders).is_none(),
            "the old epoch's copy leads a group the operator abandoned"
        );
        assert!(
            !matches!(route(&back, &orders), Some(Dispatch::Local { .. })),
            "the old epoch's copy serves a group the operator abandoned"
        );
    }
    back.shutdown().await;
}

/// **A shard restored from an export has no placed record, but its bases
/// still say it re-formed.** Read as epoch 0, a copy without `raft-epoch`
/// would send its copy id and could vote (#2882).
#[tokio::test]
async fn a_view_without_a_placed_record_reads_the_epoch_off_its_bases() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    lead_orders(&shards).await;
    assert_eq!(shards.held_copies().len(), 1);

    let mut restored = assigned(orders.clone(), INCARNATION);
    restored.raft_bases = Some(reformed_once());
    assert_eq!(restored.group_epoch(), 1);
    shards.take(&mut assignments([restored.clone()])).await;
    assert!(
        shards.held_copies().is_empty(),
        "no copy id at an unknown epoch"
    );

    // Bases of another incarnation say nothing of this one.
    restored.raft_bases.as_mut().expect("bases").incarnation = INCARNATION + 1;
    assert_eq!(restored.group_epoch(), 0);
    shards.take(&mut assignments([restored])).await;
    assert_eq!(shards.held_copies().len(), 1);
    shards.shutdown().await;
}

/// **A member placement moved off is not reported.** It stays open a
/// while, but the control plane refuses a broker outside the set, and each
/// refused report is an entry in its log.
#[tokio::test]
async fn a_member_off_placement_is_not_held_for_the_copy_id_report() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    lead_orders(&shards).await;
    assert_eq!(shards.held_copies().len(), 1);

    let mut moved = assigned(orders.clone(), INCARNATION);
    moved.leader = "broker-b".to_string();
    moved.replicas = vec!["broker-b".to_string()];
    shards.take(&mut assignments([moved])).await;
    assert!(shards.runtime.status(&orders).is_some(), "still open");
    assert!(shards.held_copies().is_empty());
    shards.shutdown().await;
}

/// **An off-placement member closes once reported voters past its local voter
/// membership index omit it, stays closed across subsequent passes, and lets
/// QuietPass settle (#3195).**
#[tokio::test]
async fn an_off_placement_member_closes_once_reported_voters_omit_it_and_stays_closed() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    lead_orders(&shards).await;
    let (_, voter_index) = shards
        .runtime
        .removal_basis(&orders)
        .await
        .expect("removal basis");
    let at = voter_index.expect("sole voter locally");

    let mut moved = assigned(orders.clone(), INCARNATION);
    moved.leader = "broker-b".to_string();
    moved.replicas = vec!["broker-b".to_string()];
    moved.raft_voters = Some(crate::shards::watch::RaftVoters {
        incarnation: INCARNATION,
        epoch: 0,
        index: at,
        members: std::collections::BTreeMap::from([("broker-b".to_string(), 2)]),
        starts: Default::default(),
    });
    shards.take(&mut assignments([moved.clone()])).await;
    assert!(
        shards.runtime.status(&orders).is_some(),
        "stale voter index must not close the member"
    );

    moved.raft_voters = Some(crate::shards::watch::RaftVoters {
        incarnation: INCARNATION,
        epoch: 0,
        index: at + 1,
        members: std::collections::BTreeMap::from([("broker-b".to_string(), 2)]),
        starts: Default::default(),
    });
    shards.take(&mut assignments([moved.clone()])).await;
    assert!(
        shards.runtime.status(&orders).is_none(),
        "removed member must close promptly"
    );
    assert!(
        shards.unplaced.lock().is_empty(),
        "closed member leaves unplaced set"
    );

    // Subsequent pass must not reopen from the claimed directory and must settle quiet pass.
    let catalog = Arc::new(crate::cluster::node_catalog::NodeCatalog::default());
    shards.begin_pass(1, &catalog);
    shards.take(&mut assignments([moved])).await;
    assert!(
        shards.runtime.status(&orders).is_none(),
        "removed member must not reopen from its claimed directory"
    );
    assert!(
        shards.quiet.lock().is_some(),
        "removed member should count as settled for QuietPass"
    );
    shards.shutdown().await;
}

/// **A blank off-placement member (never a local voter) must not close on
/// pre-move `reported_voters` that omit it, because the leader may still be
/// replicating a joint membership to it before undoing a cancelled move.**
#[tokio::test]
async fn a_blank_off_placement_member_does_not_close_on_pre_move_reported_voters() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);

    // Open `broker-a` as a blank replacement alongside an already-formed group on `broker-b`.
    let mut staged = assigned(orders.clone(), INCARNATION);
    staged.leader = "broker-b".to_string();
    staged.replicas = vec!["broker-b".to_string(), "broker-a".to_string()];
    staged.raft_formed = Some(crate::shards::watch::RaftFormed {
        incarnation: INCARNATION,
        epoch: 0,
    });
    staged.raft_voters = Some(crate::shards::watch::RaftVoters {
        incarnation: INCARNATION,
        epoch: 0,
        index: 0,
        members: std::collections::BTreeMap::from([("broker-b".to_string(), 2)]),
        starts: Default::default(),
    });
    shards.take(&mut assignments([staged])).await;
    assert!(
        shards.runtime.status(&orders).is_some(),
        "blank replacement member should open"
    );
    assert_eq!(
        shards.runtime.removal_basis(&orders).await,
        Some((false, None)),
        "blank member has no local voter membership index yet"
    );

    // Undo the move before `broker-a` ever becomes a local voter: pre-move
    // `raft_voters` still names only `broker-b`, and must not close `broker-a`.
    let mut undone = assigned(orders.clone(), INCARNATION);
    undone.leader = "broker-b".to_string();
    undone.replicas = vec!["broker-b".to_string()];
    undone.raft_formed = Some(crate::shards::watch::RaftFormed {
        incarnation: INCARNATION,
        epoch: 0,
    });
    undone.raft_voters = Some(crate::shards::watch::RaftVoters {
        incarnation: INCARNATION,
        epoch: 0,
        index: 0,
        members: std::collections::BTreeMap::from([("broker-b".to_string(), 2)]),
        starts: Default::default(),
    });
    shards.take(&mut assignments([undone])).await;
    assert!(
        shards.runtime.status(&orders).is_some(),
        "blank member must stay open so a leader in joint config can finish shrinking"
    );
    shards.shutdown().await;
}

/// **No member opens on a data root the restore gate has not passed.** A
/// held root may be a restored one, whose copies would vote a second time
/// in a term they already voted in. The shard answers "not ready", and the
/// pass after the gate passes the root opens the member.
#[tokio::test]
async fn no_member_opens_before_the_restore_gate_passes_the_root() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = held_shards(&broker);
    let orders = key("orders", 0);
    let fed = || assignments([assigned(orders.clone(), INCARNATION)]);

    let mut left = fed();
    shards.take(&mut left).await;
    assert!(left.is_empty(), "a held Raft shard was left to the hybrid");
    assert!(shards.shard_for(&orders).is_none());
    assert!(matches!(
        shards.dispatch(&orders, &|_| None),
        Some(Dispatch::Unavailable(Reason::NotReady))
    ));

    // The feed is woken, so the members do not wait for a placement change.
    let wake = Arc::new(tokio::sync::Notify::new());
    shards.wake_with(Arc::clone(&wake));
    open_root(&broker, &shards);
    tokio::time::timeout(Duration::from_secs(5), wake.notified())
        .await
        .expect("the feed was not woken");
    shards.take(&mut fed()).await;
    assert!(shards.shard_for(&orders).is_some());
    shards.runtime.shutdown().await;
}

/// **A copy the restore check refuses does not open as the member it was.**
/// A data root that got a new storage id (a restore, an unsafe crash, the
/// operator command) may hold older votes and logs than its copies gave
/// out. The directory is moved aside and the shard opens as a member with
/// a new copy id, no vote and no entry, which the old group does not know.
#[tokio::test]
async fn a_copy_the_restore_check_refuses_opens_as_a_new_member() {
    let root = tempfile::tempdir().expect("tempdir");
    let orders = key("orders", 0);
    let (old, dir) = {
        let broker = broker(root.path()).await;
        let shards = shards(&broker);
        lead_orders(&shards).await;
        let old = shards.runtime.status(&orders).expect("status").member;
        assert_ne!(old.copy, 0);
        shards.shutdown().await;
        (old, orders_dir(&broker))
    };

    felix_storage::run_state::rotate_storage_id(
        root.path(),
        felix_common::random::uuid_v4().into_bytes(),
    )
    .expect("rotate");
    let broker = broker(root.path()).await;
    // Held, so the new member forms no group before it is looked at.
    let shards = held_shards(&broker);
    open_root(&broker, &shards);
    let mut alone = assigned(orders.clone(), INCARNATION);
    alone.replicas.push("broker-b".to_string());
    shards.take(&mut assignments([alone])).await;

    let status = shards.runtime.status(&orders).expect("a member");
    assert_eq!(status.member.broker, old.broker);
    assert_ne!(status.member.copy, old.copy);
    assert_eq!((status.term, status.last_index), (0, None));
    let kept = felix_storage::raft_copy::kept_copies(&dir).expect("kept");
    assert_eq!(
        kept.iter().map(|kept| kept.copy).collect::<Vec<_>>(),
        vec![Some(old.copy)],
        "the refused copy's records are kept"
    );
    shards.shutdown().await;
}

/// **A shard directory written before members had copy ids is refused.**
/// It holds a Raft log and no copy file. Opened as a copy it would rotate,
/// on every broker of its group, and the brokers would then form the group
/// again on empty logs. It stays closed and untouched until an operator
/// removes it.
#[tokio::test]
async fn a_directory_from_before_copy_ids_is_not_opened() {
    let root = tempfile::tempdir().expect("tempdir");
    let orders = key("orders", 0);
    let dir = {
        let broker = broker(root.path()).await;
        let shards = shards(&broker);
        lead_orders(&shards).await;
        shards.shutdown().await;
        orders_dir(&broker)
    };
    std::fs::remove_file(dir.join("raft-copy")).expect("no copy file");
    let listing = || {
        let mut names: Vec<_> = std::fs::read_dir(&dir)
            .expect("directory")
            .map(|entry| entry.expect("entry").file_name())
            .collect();
        names.sort();
        names
    };
    let before = listing();

    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let mut left = assignments([assigned(orders.clone(), INCARNATION)]);
    shards.take(&mut left).await;
    assert!(left.is_empty(), "the refused shard was left to the hybrid");
    assert!(shards.shard_for(&orders).is_none());
    assert_eq!(listing(), before);
    assert_eq!(
        felix_storage::raft_copy::kept_copies(&dir).expect("kept"),
        Vec::new()
    );

    // Removed by the operator, the shard opens as a new member.
    std::fs::remove_dir_all(&dir).expect("remove");
    shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    assert!(shards.shard_for(&orders).is_some());
    shards.shutdown().await;
}

fn timers() -> RuntimeConfig {
    RuntimeConfig {
        // A vote is fsynced, and a loaded disk takes longer than a short
        // election timeout to do it: groups then keep timing out each
        // other's rounds and none wins. Placement hands over within the
        // shortest election timeout too.
        election_min: Duration::from_millis(600),
        election_max: Duration::from_millis(1200),
        heartbeat: Duration::from_millis(50),
        tick: Duration::from_millis(10),
        // Inside the shortest election timeout, as the runtime requires.
        lease: Duration::from_millis(100),
        // Production pacing (10 s led_min, 30 s backoff) outlasts `until`.
        placement: felix_replication::raft::Placement {
            settle: Duration::from_millis(200),
            led_min: Duration::from_secs(1),
            backoff: Duration::from_secs(1),
            backoff_cap: Duration::from_secs(5),
            ..felix_replication::raft::Placement::default()
        },
        // `0` runs every group on the test's runtime, as a broker under four
        // cores does.
        group_threads: test_group_threads().unwrap_or(RuntimeConfig::default().group_threads),
        cache_threads: test_group_threads().unwrap_or(RuntimeConfig::default().cache_threads),
        ..RuntimeConfig::default()
    }
}

/// `FELIX_TEST_RAFT_GROUP_THREADS`, which sets cache group threads too.
fn test_group_threads() -> Option<usize> {
    std::env::var("FELIX_TEST_RAFT_GROUP_THREADS")
        .ok()
        .and_then(|threads| threads.parse().ok())
}

/// The index of the last entry `shard`'s log on `shards` has written.
pub(crate) fn written(shards: &RaftShards, shard: &ShardKey) -> u64 {
    let status = shards.runtime.status(shard).expect("a member");
    status.written.map_or(0, |point| point.index.get())
}

pub(crate) async fn until(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !check() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// **A durable stream shard is taken from the hybrid and opened as a Raft
/// member on its incarnation's directory**, which the storage provider then
/// refuses to open: one shard never has two engines on its log.
#[tokio::test]
async fn a_durable_stream_shard_opens_as_a_raft_member() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    let mut cache = key("orders", 0);
    cache.kind = ShardKind::Cache;
    let mut left = assignments([
        assigned(orders.clone(), INCARNATION),
        assigned(key("scratch", 0), 0),
        assigned(key("unknown", 0), 0),
        assigned(cache.clone(), 0),
    ]);

    shards.take(&mut left).await;
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;

    // The in-memory stream is the hybrid's. The stream and the cache not
    // registered yet are nobody's this pass: a cache is never in memory.
    let kept: Vec<_> = left.into_keys().collect();
    assert_eq!(kept, vec![key("scratch", 0)]);
    assert!(shards.shard_for(&key("unknown", 0)).is_none());
    assert!(shards.shard_for(&cache).is_none());
    assert!(shards.shard_for(&key("scratch", 0)).is_none());

    until("the member to lead its group of one", || {
        shards
            .runtime
            .status(&orders)
            .is_some_and(|status| status.role == Role::Leader)
    })
    .await;
    until("the led term to be served", || {
        shards.leading(&orders).is_some()
    })
    .await;
    assert_eq!(
        shards.leading(&orders),
        shards.shard_for(&orders).and_then(|raft| raft.open_term())
    );
    assert!(shards.shard_for(&orders).is_some());

    let storage = broker.durable_storage().expect("storage");
    assert!(
        storage
            .open_stream_for("t1", "ns", "orders", 0, None, INCARNATION)
            .is_err(),
        "the provider opened a Raft member's directory"
    );
    assert!(
        broker
            .resolve_stream_handle("t1", "ns", "orders", 0)
            .await
            .is_ok(),
        "the stream is not open on the member's log"
    );
    shards.runtime.shutdown().await;
}

/// **Broker-wide retention does not stop a Raft shard from opening.** A Raft
/// log refuses retention bounds, and the member's config is the broker's.
#[tokio::test]
async fn broker_wide_retention_does_not_stop_a_shard_opening() {
    let root = tempfile::tempdir().expect("tempdir");
    let config = LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        retention_bytes: Some(1 << 30),
        retention_age: Some(Duration::from_secs(3600)),
        ..LogConfig::default()
    };
    let broker = broker_with_config(
        root.path(),
        1,
        INCARNATION,
        ConsistencyLevel::Leader,
        config,
    )
    .await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    let mut left = assignments([assigned(orders.clone(), INCARNATION)]);

    shards.take(&mut left).await;
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;

    until("the member to lead its group of one", || {
        shards
            .runtime
            .status(&orders)
            .is_some_and(|status| status.role == Role::Leader)
    })
    .await;
    until("the led term to be served", || {
        shards.leading(&orders).is_some()
    })
    .await;
    shards.runtime.shutdown().await;
}

/// **A deleted stream's Raft member is stopped and its log closed before
/// the directory is retired.** The provider never opened that log, so its
/// own close misses it, and the member would go on writing deleted files.
#[tokio::test]
async fn a_deleted_stream_closes_its_raft_log_before_the_directory_goes() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    let log = shards.log_of(&orders).await.expect("open member");
    assert!(!log.is_closed());

    let removed = broker
        .remove_stream_from_catalog("t1", "ns", "orders", Some(INCARNATION))
        .await
        .expect("delete");

    assert!(removed);
    assert!(log.is_closed(), "the member's log outlived its directory");
    assert!(shards.runtime.status(&orders).is_none());
    assert!(shards.log_of(&orders).await.is_none());
    // The assignment is still in the feed: nothing is opened for a stream
    // that is gone.
    shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    assert!(shards.runtime.status(&orders).is_none());
    shards.runtime.shutdown().await;
}

/// **A member placement drops keeps running.** Its group counts it as a
/// voter until a membership change says otherwise, and placement cannot make
/// one: closing it would take a vote from a group that still needs it.
#[tokio::test]
async fn a_member_placement_drops_keeps_serving() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    let log = shards.log_of(&orders).await.expect("open member");
    until("the led term to be served", || {
        shards.leading(&orders).is_some()
    })
    .await;
    let term = shards.leading(&orders);

    // Assigned to another broker only.
    let mut elsewhere = assigned(orders.clone(), INCARNATION);
    elsewhere.leader = "broker-b".to_string();
    elsewhere.replicas = vec!["broker-b".to_string()];
    let mut left = assignments([elsewhere.clone()]);
    shards.take(&mut left).await;

    assert!(
        left.is_empty(),
        "a Raft shard held elsewhere went to the hybrid"
    );
    assert!(!log.is_closed(), "the dropped member's log was closed");
    assert_eq!(shards.leading(&orders), term);
    assert!(matches!(
        route(&shards, &orders),
        Some(Dispatch::Local { .. })
    ));
    let placed = BTreeSet::from(["broker-b"]);
    assert!(
        shards.off_placement(&orders, &placed),
        "a group whose voters placement does not name was not reported"
    );
    shards.runtime.shutdown().await;
}

/// **A member opened by an earlier run is opened again, whatever placement
/// says now.** A dropped voter that restarted would otherwise leave its
/// group one short for good.
#[tokio::test]
async fn a_dropped_member_reopens_after_a_restart() {
    let root = tempfile::tempdir().expect("tempdir");
    let orders = key("orders", 0);
    let mut elsewhere = assigned(orders.clone(), INCARNATION);
    elsewhere.leader = "broker-b".to_string();
    elsewhere.replicas = vec!["broker-b".to_string()];
    {
        let broker = broker(root.path()).await;
        let shards = shards(&broker);
        // Never held here: nothing opens.
        shards.take(&mut assignments([elsewhere.clone()])).await;
        assert!(shards.runtime.status(&orders).is_none());
        take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
        until("the led term to be served", || {
            shards.leading(&orders).is_some()
        })
        .await;
        EngineShards::shutdown(&*shards).await;
    }
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    shards.take(&mut assignments([elsewhere])).await;
    until("the member to lead again", || {
        shards.leading(&orders).is_some()
    })
    .await;
    shards.runtime.shutdown().await;
}

/// **A failed read of whether a member was opened here, or a stream not yet
/// at the assignment's incarnation, is read again on the next pass.** Taken
/// for "never opened" for good, either would keep a dropped voter closed.
#[tokio::test]
async fn a_dropped_member_reopens_after_a_failed_read() {
    let root = tempfile::tempdir().expect("tempdir");
    let orders = key("orders", 0);
    let mut elsewhere = assigned(orders.clone(), INCARNATION);
    elsewhere.leader = "broker-b".to_string();
    elsewhere.replicas = vec!["broker-b".to_string()];
    {
        let broker = broker(root.path()).await;
        let shards = shards(&broker);
        take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
        until("the led term to be served", || {
            shards.leading(&orders).is_some()
        })
        .await;
        EngineShards::shutdown(&*shards).await;
    }
    let broker = broker(root.path()).await;
    let storage = broker.durable_storage().expect("storage");
    let (dir, _) = storage
        .claim_for_raft("t1", "ns", "orders", 0, INCARNATION)
        .expect("claimed");
    // A directory where the marker file should be fails the read.
    let marker = dir.join("engine");
    let raft = std::fs::read(&marker).expect("marker");
    std::fs::remove_file(&marker).expect("remove the marker");
    std::fs::create_dir(&marker).expect("unreadable marker");
    let shards = shards(&broker);
    shards.take(&mut assignments([elsewhere.clone()])).await;
    assert!(shards.runtime.status(&orders).is_none());
    std::fs::remove_dir(&marker).expect("readable again");
    std::fs::write(&marker, raft).expect("marker");

    storage.set_stream_incarnation("t1", "ns", "orders", Some(INCARNATION - 1));
    shards.take(&mut assignments([elsewhere.clone()])).await;
    assert!(shards.runtime.status(&orders).is_none());
    storage.set_stream_incarnation("t1", "ns", "orders", Some(INCARNATION));

    shards.take(&mut assignments([elsewhere])).await;
    until("the member to lead again", || {
        shards.leading(&orders).is_some()
    })
    .await;
    shards.runtime.shutdown().await;
}

/// **A slow marker read holds up no other shard.** A pass reads markers
/// before it takes the lock that other passes and a deleted stream's close
/// wait on.
#[tokio::test]
async fn a_slow_marker_read_does_not_hold_up_other_shards() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    broker
        .register_stream(
            "t1",
            "ns",
            "invoices",
            StreamMetadata {
                durable: true,
                incarnation: INCARNATION,
                replication_factor: Some(1),
                ..StreamMetadata::default()
            },
        )
        .await
        .expect("invoices");
    let shards = shards(&broker);
    let (orders, invoices) = (key("orders", 0), key("invoices", 0));
    let mut elsewhere = assigned(orders.clone(), INCARNATION);
    elsewhere.leader = "broker-b".to_string();
    elsewhere.replicas = vec!["broker-b".to_string()];

    shards.stall_reads(true);
    let slow = tokio::spawn({
        let shards = Arc::clone(&shards);
        async move {
            shards.take(&mut assignments([elsewhere])).await;
        }
    });
    until("the marker read to start", || {
        shards.stall_reads.receiver_count() > 0
    })
    .await;
    tokio::time::timeout(
        Duration::from_secs(5),
        shards.take(&mut assignments([assigned(invoices.clone(), INCARNATION)])),
    )
    .await
    .expect("a pass waited on another shard's marker read");
    assert!(shards.runtime.status(&invoices).is_some());
    tokio::time::timeout(
        Duration::from_secs(5),
        felix_broker::EngineLogs::close_through(&*shards, "t1", "ns", "invoices", INCARNATION),
    )
    .await
    .expect("a close waited on another shard's marker read");
    assert!(shards.runtime.status(&invoices).is_none());
    assert!(!slow.is_finished());

    shards.stall_reads(false);
    slow.await.expect("the slow pass");
    assert!(shards.runtime.status(&orders).is_none());
    shards.runtime.shutdown().await;
}

/// **A pass's own opens keep its marker reads.** Otherwise a restart that
/// opens members placed here reads every other marker under the lock.
#[tokio::test]
async fn a_pass_that_opens_members_reads_no_marker_under_the_lock() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    // Several on each side, so the pass's map order almost always puts an
    // open before a check of a shard placed elsewhere.
    let here: Vec<String> = (0..4).map(|n| format!("here-{n}")).collect();
    let away: Vec<String> = (0..8).map(|n| format!("away-{n}")).collect();
    for stream in here.iter().chain(&away) {
        broker
            .register_stream(
                "t1",
                "ns",
                stream,
                StreamMetadata {
                    durable: true,
                    incarnation: INCARNATION,
                    replication_factor: Some(1),
                    ..StreamMetadata::default()
                },
            )
            .await
            .expect("stream");
    }
    let shards = shards(&broker);
    let placed = here
        .iter()
        .map(|stream| assigned(key(stream, 0), INCARNATION))
        .chain(away.iter().map(|stream| {
            let mut elsewhere = assigned(key(stream, 0), INCARNATION);
            elsewhere.leader = "broker-b".to_string();
            elsewhere.replicas = vec!["broker-b".to_string()];
            elsewhere
        }));

    shards.take(&mut assignments(placed)).await;
    for stream in &here {
        assert!(shards.runtime.status(&key(stream, 0)).is_some());
    }
    for stream in &away {
        assert!(shards.runtime.status(&key(stream, 0)).is_none());
    }
    assert_eq!(shards.reads_under_lock.load(Ordering::Relaxed), 0);
    EngineShards::shutdown(&*shards).await;
}

/// **Only a durable registered stream's marker is read.** No other shard
/// reaches the check, so its read would be made again on every pass.
#[tokio::test]
async fn no_marker_is_read_for_a_stream_that_cannot_be_a_member() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    broker
        .register_stream(
            "t1",
            "ns",
            "memory",
            StreamMetadata {
                durable: false,
                incarnation: INCARNATION,
                ..StreamMetadata::default()
            },
        )
        .await
        .expect("memory");
    let shards = shards(&broker);
    let elsewhere = |stream: &str| {
        let mut assignment = assigned(key(stream, 0), INCARNATION);
        assignment.leader = "broker-b".to_string();
        assignment.replicas = vec!["broker-b".to_string()];
        assignment
    };

    for _ in 0..2 {
        shards
            .take(&mut assignments([
                elsewhere("memory"),
                elsewhere("unknown"),
            ]))
            .await;
    }
    assert_eq!(shards.marker_reads.load(Ordering::Relaxed), 0);
    assert_eq!(shards.reads_under_lock.load(Ordering::Relaxed), 0);
    EngineShards::shutdown(&*shards).await;
}

/// **A marker read as unmarked before a claim is not trusted after it.**
/// Remembered, it would keep the claimed member closed for good once its
/// placement dropped this broker.
#[tokio::test]
async fn a_marker_claimed_during_a_read_is_read_again() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    let mut elsewhere = assigned(orders.clone(), INCARNATION);
    elsewhere.leader = "broker-b".to_string();
    elsewhere.replicas = vec!["broker-b".to_string()];

    shards.stall_reads(true);
    let slow = tokio::spawn({
        let shards = Arc::clone(&shards);
        async move {
            shards.take(&mut assignments([elsewhere])).await;
        }
    });
    // Read as unmarked; held there while another pass claims the directory.
    until("the marker to be read", || {
        shards.stall_reads.receiver_count() > 0
    })
    .await;
    tokio::time::timeout(
        Duration::from_secs(5),
        shards.take(&mut assignments([assigned(orders.clone(), INCARNATION)])),
    )
    .await
    .expect("a pass waited on another pass's marker read");
    felix_broker::EngineLogs::close_through(&*shards, "t1", "ns", "orders", INCARNATION).await;
    broker
        .close_stream_shard("t1", "ns", "orders", 0, None)
        .await
        .expect("close the stream");
    assert!(shards.runtime.status(&orders).is_none());

    shards.stall_reads(false);
    slow.await.expect("the slow pass");
    assert!(
        shards.runtime.status(&orders).is_some(),
        "a stale unmarked read kept the claimed member closed"
    );
    EngineShards::shutdown(&*shards).await;
}

/// **A led term is not served while the stream could not be moved to the
/// committed tail.** Here nothing tells the broker what the group committed,
/// so the move does nothing, and that is not taken for a stream at its tail.
#[tokio::test]
async fn a_term_is_not_served_while_nothing_says_what_committed() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = unbound_shards(&broker);
    let orders = key("orders", 0);
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    until("the member to lead its group of one", || {
        shards
            .runtime
            .status(&orders)
            .is_some_and(|status| status.role == Role::Leader)
    })
    .await;
    tokio::time::sleep(LEAD_RETRY * 10).await;
    assert_eq!(shards.leading(&orders), None);
    assert_eq!(shards.runtime.led_term(&orders), None);
    shards.runtime.shutdown().await;
}

/// How long a group that must not form is watched.
const NOT_FORMED_FOR: Duration = Duration::from_secs(1);

fn formed(member: &Member) -> bool {
    member
        .shards
        .runtime
        .status(&key("orders", 0))
        .is_some_and(|status| status.term > 0 || status.last_index.is_some())
}

/// **A set short of the stream's replica count forms no group, and the
/// full set forms one.** A group of the one broker placed first would
/// acknowledge on its own, and the brokers placed later would form the set
/// again on empty logs and overwrite what it acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_short_placement_forms_no_group() {
    let net = Arc::new(Loopback::default());
    let first = Member::start(&net, "broker-a").await;
    let orders = key("orders", 0);
    first
        .shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    tokio::time::sleep(NOT_FORMED_FOR).await;
    assert!(!formed(&first), "one broker of three formed a group");
    assert_eq!(first.shards.leading(&orders), None);
    assert_eq!(
        route(&first.shards, &orders),
        Some(Dispatch::Unavailable(Reason::NotReady))
    );

    let mut members = vec![first];
    for name in ["broker-b", "broker-c"] {
        members.push(Member::start(&net, name).await);
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, replicated()).await;
    let leader = served(&members).await;
    let term = members[leader].shards.leading(&orders).expect("term");
    members[leader].publish(term, b"after the set filled").await;
    stop(&members).await;
}

/// **Only the lowest broker of the set forms the group, and only once every
/// other member has answered.** The others never form one, even when every
/// member answers them: two brokers forming at once could each be the lowest
/// of a different set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_forms_only_when_every_member_answers_the_lowest() {
    let net = Arc::new(Loopback::default());
    let orders = key("orders", 0);
    // The lowest broker still sees the short set, so it is open, answers,
    // and forms nothing itself.
    let lowest = Member::start(&net, "broker-a").await;
    lowest
        .shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    let mut members = Vec::new();
    for name in ["broker-b", "broker-c"] {
        let member = Member::start(&net, name).await;
        member.shards.take(&mut assignments([replicated()])).await;
        members.push(member);
    }
    let full = stored(
        replicated(),
        &[&lowest.shards, &members[0].shards, &members[1].shards],
    );
    for member in &members {
        member.shards.take(&mut assignments([full.clone()])).await;
    }
    tokio::time::sleep(NOT_FORMED_FOR).await;
    assert!(
        !members.iter().any(formed) && !formed(&lowest),
        "a broker other than the lowest formed the group"
    );

    // The lowest broker with one member silent forms nothing either.
    let silent = net.runtimes.lock().remove("broker-c").expect("runtime");
    lowest.shards.take(&mut assignments([full.clone()])).await;
    tokio::time::sleep(NOT_FORMED_FOR).await;
    assert!(!formed(&lowest), "formed with a member that never answered");
    assert!(!members.iter().any(formed));

    net.runtimes.lock().insert("broker-c".to_string(), silent);
    lowest.shards.take(&mut assignments([full])).await;
    members.insert(0, lowest);
    served(&members).await;
    stop(&members).await;
}

/// **A group forms only on the target the control plane stored.** A
/// re-form counts the voter sets the control plane ordered in the epoch, so
/// a first set no record holds could lose a majority with no re-form
/// source seeing it. The lowest broker forms nothing while no target is
/// stored, while the view withholds it, or while it names a copy the
/// members asked are not; it forms the stored one once that matches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_forms_only_on_the_stored_target() {
    let net = Arc::new(Loopback::default());
    let orders = key("orders", 0);
    let mut members = Vec::new();
    for name in BROKERS {
        let member = Member::start(&net, name).await;
        member.shards.take(&mut assignments([replicated()])).await;
        members.push(member);
    }
    let lowest = &members[0];
    let held = |what: &str| {
        assert!(!members.iter().any(formed), "formed with {what}");
    };

    lowest.shards.take(&mut assignments([replicated()])).await;
    tokio::time::sleep(NOT_FORMED_FOR).await;
    held("no stored target");

    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    let target = stored(replicated(), &all);
    let mut withheld = target.clone();
    withheld.targets_withheld = true;
    lowest.shards.take(&mut assignments([withheld])).await;
    tokio::time::sleep(NOT_FORMED_FOR).await;
    held("a withheld target");

    let mut other = target.clone();
    let copies = &mut other.target.as_mut().expect("target").members;
    *copies.get_mut("broker-c").expect("broker-c") ^= 1;
    lowest.shards.take(&mut assignments([other])).await;
    tokio::time::sleep(NOT_FORMED_FOR).await;
    held("a target naming another copy");

    lowest.shards.take(&mut assignments([target.clone()])).await;
    served(&members).await;
    let voters = lowest.shards.runtime.voters(&orders).expect("voters");
    let stored: BTreeSet<_> = target
        .target
        .expect("target")
        .members
        .into_iter()
        .map(|(node, copy)| MemberId::new(node, copy))
        .collect();
    assert_eq!(voters, stored);
    stop(&members).await;
}

/// **A form whose placement moved while it asked forms nothing.** With
/// {a,b,c} moved to {b,c,d}, b asks c and d while a holds blank answers
/// from b and c; if a formed now, both sets could win a term. The lowest
/// broker re-checks the fed set and stored target just before it
/// initializes, so the move lands between its ask and its initialize here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_form_whose_placement_moved_while_it_asked_forms_nothing() {
    let net = Arc::new(Loopback::default());
    let mut members = Vec::new();
    for name in BROKERS {
        let member = Member::start(&net, name).await;
        member.shards.take(&mut assignments([replicated()])).await;
        members.push(member);
    }
    let lowest = &members[0];
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    let target = stored(replicated(), &all);

    lowest.shards.stall_forms(true);
    lowest.shards.take(&mut assignments([target.clone()])).await;
    until("the form to hold its answers", || {
        lowest.shards.stall_forms.receiver_count() > 0
    })
    .await;
    let mut moved = target.clone();
    moved.leader = "broker-b".to_string();
    moved.replicas = ["broker-b", "broker-c", "broker-d"]
        .map(str::to_string)
        .to_vec();
    lowest.shards.take(&mut assignments([moved])).await;
    lowest.shards.stall_forms(false);
    until("the form to end", || {
        !lowest.shards.forming.lock().contains(&key("orders", 0))
    })
    .await;
    tokio::time::sleep(NOT_FORMED_FOR).await;
    assert!(
        !members.iter().any(formed),
        "formed a set placement had moved off"
    );

    // Put off, not given up: the set fed again forms.
    lowest.shards.take(&mut assignments([target])).await;
    served(&members).await;
    stop(&members).await;
}

/// **A broker placed on a shard whose group has formed does not form it
/// again.** It is the lowest broker of its set and its log is empty, but
/// the members it asks hold the group's entries. It serves nothing until a
/// membership change adds it, and the group keeps the members it formed with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broker_placed_on_a_formed_group_does_not_form_it_again() {
    let (net, mut members, leader) = trio().await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    members[leader].publish(term, b"acknowledged").await;

    // Placement replaces broker-a with a broker that sorts before the rest.
    let mut replaced = replicated();
    replaced.leader = "broker-0".to_string();
    replaced.replicas = vec![
        "broker-0".to_string(),
        "broker-b".to_string(),
        "broker-c".to_string(),
    ];
    let late = Member::start(&net, "broker-0").await;
    late.shards.take(&mut assignments([replaced.clone()])).await;
    // Stored, so the late broker is refused for the entries it is told of
    // and not for a missing target.
    let replaced = stored(
        replaced,
        &[&late.shards, &members[1].shards, &members[2].shards],
    );
    late.shards.take(&mut assignments([replaced.clone()])).await;
    for member in &members {
        member
            .shards
            .take(&mut assignments([replaced.clone()]))
            .await;
    }
    tokio::time::sleep(NOT_FORMED_FOR).await;

    assert!(!formed(&late), "a late broker formed the group again");
    assert_eq!(
        route(&late.shards, &orders),
        Some(Dispatch::Unavailable(Reason::NotReady))
    );
    for member in &members {
        assert!(
            member.shards.runtime.status(&orders).is_some(),
            "{} closed its member",
            member.name
        );
    }
    let leader = served(&members).await;
    let term = members[leader].shards.leading(&orders).expect("term");
    members[leader].publish(term, b"still one group").await;
    members.push(late);
    stop(&members).await;
}

/// **The broker that forms a group hands its first leadership to the
/// broker placement names as leader.** `broker-a` forms every set it is
/// lowest in, so without the hand-over it would lead them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_formed_group_is_led_by_the_placed_leader() {
    let net = Arc::new(Loopback::default());
    let orders = key("orders", 0);
    let mut placed = replicated();
    placed.leader = "broker-b".to_string();
    let mut members = Vec::new();
    for name in BROKERS {
        let member = Member::start(&net, name).await;
        members.push(member);
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, placed.clone()).await;
    until("placement's leader serves its term", || {
        members[1].shards.leading(&orders).is_some()
    })
    .await;
    let term = members[1].shards.leading(&orders).expect("term");
    assert_eq!(members[0].shards.leading(&orders), None);
    members[1].publish(term, b"on the placed leader").await;
    stop(&members).await;
}

/// **A backup point reads a Raft shard on its leader.** Only the member
/// serving its term gives an end, one past the furthest entry it
/// acknowledged, with that entry's term, so every acknowledged offset is
/// below it; the others give their term only (#2995).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_point_reads_the_leaders_acknowledged_end() {
    use crate::shards::routing::EngineShards;
    let net = Arc::new(Loopback::default());
    let orders = key("orders", 0);
    let mut placed = replicated();
    placed.leader = "broker-b".to_string();
    let mut members = Vec::new();
    for name in BROKERS {
        members.push(Member::start(&net, name).await);
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, placed.clone()).await;
    until("placement's leader serves its term", || {
        members[1].shards.leading(&orders).is_some()
    })
    .await;
    let term = members[1].shards.leading(&orders).expect("term");
    let mut acknowledged = 0;
    for payload in [&b"one"[..], b"two", b"three"] {
        acknowledged = members[1].publish(term, payload).await;
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        for member in &members {
            while member.shards.backup_members().await.len() != 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .expect("every member holds the group");
    for (at, member) in members.iter().enumerate() {
        let [read] = member
            .shards
            .backup_members()
            .await
            .try_into()
            .expect("one");
        assert_eq!(read.key, orders);
        assert_eq!(read.incarnation, INCARNATION);
        // What the collector counts a majority against (#3179).
        assert_eq!(*read.member.broker, *member.name);
        let [voters] = &read.voter_sets[..] else {
            panic!("one voter set: {:?}", read.voter_sets);
        };
        assert_eq!(voters.len(), BROKERS.len(), "{voters:?}");
        assert!(voters.contains(&read.member), "{voters:?}");
        assert!(read.membership_at.is_some(), "the forming entry");
        if at == 1 {
            assert_eq!(read.term, term);
            let end = read.committed_end.expect("the leader gives an end");
            assert!(end > acknowledged, "{end} <= acknowledged {acknowledged}");
            assert_eq!(read.end_term, Some(term), "the entry below the end");
        } else {
            assert_eq!(
                read.committed_end, None,
                "{} is not the leader",
                member.name
            );
        }
    }
    stop(&members).await;
}

/// **A backup point lists every member open here, not only the ones the
/// copy id report holds.** One off placement is left out of that report
/// but still votes and may lead. Left out of the point too, its shard was
/// read as a hybrid one on placement's leader, which answered "not led
/// there" (#2995). A member the record's epoch has left is closed, so it
/// is in neither (#3289).
#[tokio::test]
async fn a_member_the_copy_id_report_leaves_out_is_still_in_a_backup_point() {
    use crate::shards::routing::EngineShards;
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    lead_orders(&shards).await;
    let term = shards.runtime.status(&orders).expect("open").term;

    let mut moved = assigned(orders.clone(), INCARNATION);
    moved.leader = "broker-b".to_string();
    moved.replicas = vec!["broker-b".to_string()];
    shards.take(&mut assignments([moved])).await;
    assert!(shards.held_copies().is_empty(), "off placement");
    let [read] = shards.backup_members().await.try_into().expect("listed");
    assert_eq!(read.key, orders);
    assert_eq!(read.incarnation, INCARNATION);
    assert_eq!(read.term, term);

    let mut reformed = assigned(orders.clone(), INCARNATION);
    reformed.placed = Some(crate::shards::watch::PlacedEpoch {
        epoch: 1,
        ..Default::default()
    });
    reformed.raft_bases = Some(reformed_once());
    shards.take(&mut assignments([reformed])).await;
    assert!(shards.held_copies().is_empty(), "left behind");
    assert!(shards.backup_members().await.is_empty(), "closed");
    shards.shutdown().await;
}

/// The end the leader of `orders` gives a backup point.
async fn backup_end(member: &Member) -> u64 {
    use crate::shards::routing::EngineShards;
    let [read] = member
        .shards
        .backup_members()
        .await
        .try_into()
        .expect("one");
    read.committed_end.expect("the leader gives an end")
}

/// **A backup point covers a `Quorum` write answered on a written majority
/// before its commit.** With every follower's fsync held the commit cannot
/// pass the write, so a point at the commit index would leave out a write
/// the publisher saw acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_point_covers_a_write_answered_before_its_commit() {
    let periodic = FsyncMode::Periodic {
        interval: Duration::from_millis(250),
    };
    let (_net, members, leader) = trio_fsync(ConsistencyLevel::Quorum, periodic).await;
    let term = members[leader].shards.leading(&key("orders", 0));
    let term = term.expect("term");
    members[leader].publish(term, b"q0").await;

    let logs = follower_logs(&members, leader).await;
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let answered = members[leader].publish_within(term, b"q1", Duration::from_secs(10));
    let offset = answered.await.expect("answered before its commit");
    assert!(members[leader].bound() <= offset, "it committed");
    let end = backup_end(&members[leader]).await;
    assert!(end > offset, "{end} <= acknowledged {offset}");
    drop(held);
    stop(&members).await;
}

/// **A backup point covers a `Leader` write answered on the lease before
/// any follower holds it**: the point is what the leader acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_point_covers_a_write_answered_on_the_lease() {
    let (net, members, _) = trio_at(ConsistencyLevel::Leader).await;
    let (leader, _, offset, _) = answered_alone(&net, &members, "l1").await;
    assert!(
        members[leader].bound() <= offset,
        "committed with nobody reachable"
    );
    let end = backup_end(&members[leader]).await;
    assert!(end > offset, "{end} <= acknowledged {offset}");
    net.cut.lock().clear();
    stop(&members).await;
}

/// **A cache group on three brokers serves its placed leader's term**, as
/// a stream's does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replicated_cache_group_serves_its_leaders_term() {
    let net = Arc::new(Loopback::default());
    let sessions = ShardKey {
        kind: ShardKind::Cache,
        ..key("sessions", 0)
    };
    let mut placed = assigned(sessions.clone(), INCARNATION);
    placed.replicas = BROKERS.iter().map(|name| name.to_string()).collect();
    placed.leader = "broker-b".to_string();
    let mut members = Vec::new();
    for name in BROKERS {
        members.push(Member::start_cache(&net, name).await);
    }
    // Each member is owed to the copy id reporter, as a stream's is: the
    // group forms only on the target the control plane writes from them.
    for member in &members {
        member.shards.take(&mut assignments([placed.clone()])).await;
        let copy = member
            .shards
            .runtime
            .status(&sessions)
            .expect("open")
            .member
            .copy;
        let held = member.shards.held_copies();
        assert!(
            held.iter()
                .any(|held| held.key == sessions && held.copy == copy),
            "{held:?}"
        );
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, placed).await;
    until("placement's leader serves its term", || {
        members[1].shards.leading(&sessions).is_some()
    })
    .await;
    stop(&members).await;
}

/// **A shard whose every copy rotated is not formed again.** Each copy
/// comes back with a new copy id, no vote and an empty log, as after
/// `rotate-storage-id` on every broker or a fleet-wide restore. Formed from
/// those, the group would start at index 0 and give out offsets it already
/// acknowledged. The kept copies say a group was there, so the shard waits
/// for a re-form.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_whose_every_copy_rotated_is_not_formed_again() {
    not_formed_after_rotating(&[]).await;
}

/// **Nor is it formed by a broker whose disk was replaced.** The lowest
/// broker has no kept copy to go by, so the others refuse its question.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rotated_copy_does_not_answer_that_it_is_blank() {
    not_formed_after_rotating(&["broker-a"]).await;
}

/// **Nor by the one rotated copy among replaced disks.** The others have
/// nothing to go by, so the lowest broker's kept copy is the only evidence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rotated_copy_forms_no_group_among_replaced_disks() {
    not_formed_after_rotating(&["broker-b", "broker-c"]).await;
}

/// Acknowledge a record on a trio, rotate every copy except on `wiped`,
/// which get an empty data root, and check no group forms.
async fn not_formed_after_rotating(wiped: &[&str]) {
    let orders = key("orders", 0);
    let (net, members, leader) = trio().await;
    let term = members[leader].shards.leading(&orders).expect("term");
    let acknowledged = members[leader].publish(term, b"acknowledged").await;
    stop(&members).await;
    drop(net);

    let net = Arc::new(Loopback::default());
    let mut rotated = Vec::new();
    // The lowest broker last, so every member it asks is up.
    for member in members.into_iter().rev() {
        let Member { name, mut root, .. } = member;
        if wiped.contains(&name) {
            root = tempfile::tempdir().expect("tempdir");
        } else {
            felix_storage::run_state::rotate_storage_id(
                root.path(),
                felix_common::random::uuid_v4().into_bytes(),
            )
            .expect("rotate");
        }
        let member = Member::start_on(
            &net,
            name,
            root,
            INCARNATION,
            ConsistencyLevel::Quorum,
            FsyncMode::None,
            false,
        )
        .await;
        member.shards.take(&mut assignments([replicated()])).await;
        rotated.push(member);
    }
    rotated.reverse();
    tokio::time::sleep(NOT_FORMED_FOR).await;
    rotated[0]
        .shards
        .take(&mut assignments([replicated()]))
        .await;
    tokio::time::sleep(NOT_FORMED_FOR).await;

    if rotated.iter().any(formed) {
        let leader = served(&rotated).await;
        let term = rotated[leader].shards.leading(&orders).expect("term");
        let offset = rotated[leader].publish(term, b"after the rotation").await;
        panic!(
            "formed again on rotated copies: offset {offset}, after {acknowledged} was acknowledged"
        );
    }
    assert_eq!(
        route(&rotated[0].shards, &orders),
        Some(Dispatch::Unavailable(Reason::NotReady))
    );
    stop(&rotated).await;
}

/// **A member of an earlier incarnation does not answer for a later one.**
/// The stream was recreated with a full set, and one broker's feed still
/// has the old incarnation, so its member there is blank. Taken as an
/// answer, the new group would append into the old incarnation's directory
/// on that broker and count it, and the broker drops that directory when
/// its feed catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_of_an_earlier_incarnation_does_not_answer_for_a_later_one() {
    let net = Arc::new(Loopback::default());
    let mut members = Vec::new();
    for name in ["broker-b", "broker-c"] {
        let member = Member::start(&net, name).await;
        member.shards.take(&mut assignments([replicated()])).await;
        members.push(member);
    }
    let recreated = INCARNATION + 1;
    let lowest = Member::start_at(&net, "broker-a", recreated).await;
    let mut assignment = replicated();
    assignment.incarnation = recreated;
    lowest.shards.take(&mut assignments([assignment])).await;
    tokio::time::sleep(NOT_FORMED_FOR).await;

    assert!(
        !formed(&lowest),
        "formed on blank answers from an earlier incarnation"
    );
    assert!(!members.iter().any(formed));
    members.push(lowest);
    stop(&members).await;
}

pub(crate) fn engine(shards: &Arc<RaftShards>) -> crate::shards::routing::StreamEngine {
    let engine = crate::shards::routing::StreamEngine::default();
    engine.set_raft(Arc::clone(shards));
    engine
}

/// Close `shard`'s group and leave its stream open: where a shard's close
/// stands before it gets to the stream.
pub(crate) async fn close_group(shards: &RaftShards, shard: &ShardKey) {
    shards.runtime.close(shard).await;
}

/// **A durable shard with no group here has no read bound at any level**, a
/// consumer group's (`None`) included: only the group knows what is
/// committed. An in-memory stream on the same broker is still read freely.
#[tokio::test]
async fn a_closed_group_leaves_its_shard_unreadable() {
    use felix_replication::engine::Unreadable;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    until("the term is served", || shards.leading(&orders).is_some()).await;
    let engine = engine(&shards);
    let levels = [
        None,
        Some(ConsistencyLevel::Leader),
        Some(ConsistencyLevel::Quorum),
    ];
    for level in levels {
        assert!(matches!(engine.read_bound(level, &orders), Ok(Some(_))));
    }

    close_group(&shards, &orders).await;

    for level in levels {
        let bound = engine.read_bound(level, &orders);
        assert_eq!(bound, Err(Unreadable::NotServed), "{level:?}");
    }
    let bound = |stream: &'static str| {
        let handle = broker.resolve_stream_handle("t1", "ns", stream, 0);
        async move { handle.await.expect("handle").read_bound() }
    };
    assert_eq!(bound("orders").await, felix_broker::ReadBound::Refused);
    assert_eq!(bound("scratch").await, felix_broker::ReadBound::Unbounded);
    EngineShards::shutdown(&*shards).await;
}

/// Write `payload` to `shard`'s group as `producer_id`'s one-record batch
/// `sequence`, with no check against the log. Returns its offset.
pub(crate) async fn write_batch(
    shards: &RaftShards,
    shard: &ShardKey,
    producer_id: u64,
    sequence: u64,
    payload: &'static [u8],
) -> u64 {
    let record = (
        bytes::Bytes::from_static(payload),
        Some((producer_id, sequence)),
    );
    let written = shards.runtime.write_unchecked(shard, vec![record]).await;
    written.expect("written")[0]
}

/// Routes that ask `shards` first and know every broker's address, with a
/// broker lease that was never granted: a Raft shard must not need it.
pub(crate) fn ingress(shards: &Arc<RaftShards>) -> Arc<crate::shards::routing::IngressRouter> {
    routes(shards).1
}

/// [`ingress`], with the router under it.
pub(crate) fn routes(
    shards: &Arc<RaftShards>,
) -> (
    Arc<felix_router::ShardRouter>,
    Arc<crate::shards::routing::IngressRouter>,
) {
    use felix_router::{NodeRef, RegionRouter, RoutingTable, ShardRouter};
    let router = Arc::new(ShardRouter::new(
        shards.local.clone(),
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let nodes: HashMap<String, NodeRef> = BROKERS
        .iter()
        .map(|name| {
            let node = NodeRef {
                node_id: name.to_string(),
                advertise_addr: addr_of(name).expect("addr"),
                region: "us-west-2".to_string(),
                live: true,
            };
            (name.to_string(), node)
        })
        .collect();
    router.publish(RoutingTable::default(), &nodes);
    let ingress = crate::shards::routing::IngressRouter::new(Arc::clone(&router));
    ingress.bind_lease(Arc::new(crate::cluster::lease::LeaseState::new(
        Duration::from_secs(10),
    )));
    ingress.set_engine_shards(Arc::clone(shards) as Arc<dyn EngineShards>);
    (router, Arc::new(ingress))
}

fn route(shards: &RaftShards, key: &ShardKey) -> Option<Dispatch> {
    EngineShards::dispatch(shards, key, &|_| None)
}

fn target(
    handle: felix_broker::StreamHandle,
    key: &ShardKey,
    term: u64,
) -> crate::serving::direct_publish::LocalTarget {
    crate::serving::direct_publish::LocalTarget {
        handle,
        shard: Some(key.clone()),
        generation: term,
    }
}

/// **A led term takes no write and is not routed here until the stream is
/// at the committed tail.** A batch the last term committed and this one
/// delivered after its own would reach a resuming reader twice.
#[tokio::test]
async fn a_led_term_is_served_only_after_the_stream_is_at_the_committed_tail() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let engine = engine(&shards);
    let orders = key("orders", 0);
    shards.stall_leading(true);
    let mut all = assignments([assigned(orders.clone(), INCARNATION)]);
    shards.take(&mut all).await;
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    until("the member leads", || {
        shards
            .runtime
            .status(&orders)
            .is_some_and(|status| status.role == Role::Leader)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let term = shards.runtime.status(&orders).expect("status").term;
    assert_eq!(shards.leading(&orders), None);
    assert_eq!(
        route(&shards, &orders),
        Some(Dispatch::Unavailable(Reason::NotReady))
    );
    let handle = broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");
    let refused = engine
        .write(
            &orders,
            WriteAt {
                broker: &broker,
                handle: &handle,
                term,
                timeout: Duration::from_secs(5),
            },
            plain(&[b"early"]),
        )
        .err();
    assert!(
        matches!(refused, Some(WriteFailure::NotLeading(_))),
        "{refused:?}"
    );

    shards.stall_leading(false);
    until("the term is served", || {
        shards.leading(&orders) == Some(term)
    })
    .await;
    assert_eq!(
        route(&shards, &orders),
        Some(Dispatch::Local { generation: term })
    );
    EngineShards::shutdown(&*shards).await;
}

/// **A publish to a Raft shard is proposed to its group and answered at the
/// commit, and readers are bound by the commit index.** It never enters the
/// hybrid's fence or claims on the hybrid's log, which refuses the stream.
#[tokio::test]
async fn a_publish_on_a_raft_shard_commits_through_its_group() {
    use crate::serving::direct_publish::{DirectPublishError, publish_direct};

    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let engine = engine(&shards);
    let orders = key("orders", 0);
    let mut all = assignments([assigned(orders.clone(), INCARNATION)]);
    shards.take(&mut all).await;
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    until("the term is served", || shards.leading(&orders).is_some()).await;
    let term = shards.leading(&orders).expect("term");
    let handle = broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");
    let payloads = [
        bytes::Bytes::from_static(b"one"),
        bytes::Bytes::from_static(b"two"),
    ];
    let timeout = Duration::from_secs(10);

    let first = publish_direct(
        &broker,
        None,
        &engine,
        target(handle.clone(), &orders, term),
        &payloads,
        None,
        timeout,
    )
    .await
    .expect("published")
    .expect("an offset");
    // `orders` is a `Leader` stream here, answered inside the lease before
    // the commit shows.
    until("the batch commits", || {
        engine.committed_bound(&orders) == felix_broker::ReadBound::Committed(first + 2)
    })
    .await;
    assert_eq!(engine.read_bound(None, &orders).ok(), Some(Some(first + 2)));

    // Routed at a term this broker does not serve: nothing is proposed.
    let stale = publish_direct(
        &broker,
        None,
        &engine,
        target(handle, &orders, term + 1),
        &payloads,
        None,
        timeout,
    )
    .await;
    assert!(matches!(stale, Err(DirectPublishError::NotWritten(_))));
    assert_eq!(
        engine.committed_bound(&orders),
        felix_broker::ReadBound::Committed(first + 2)
    );
    EngineShards::shutdown(&*shards).await;
}

/// **A member whose core stopped on a storage error opens again once the
/// disk heals**, from disk as after a crash, and serves what it held. A
/// pass while the disk still refuses writes closes it and opens nothing.
#[tokio::test]
async fn a_member_stopped_on_a_storage_error_reopens_once_the_disk_heals() {
    use crate::serving::direct_publish::publish_direct;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let engine = engine(&shards);
    let orders = key("orders", 0);
    let mut all = assignments([assigned(orders.clone(), INCARNATION)]);
    shards.take(&mut all).await;
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    until("the term is served", || shards.leading(&orders).is_some()).await;
    let timeout = Duration::from_secs(10);
    let publish = |payload: &'static [u8]| {
        let (broker, engine, orders, shards) = (&broker, &engine, &orders, &shards);
        async move {
            let term = shards.leading(orders)?;
            let handle = broker
                .resolve_stream_handle("t1", "ns", "orders", 0)
                .await
                .ok()?;
            publish_direct(
                broker,
                None,
                engine,
                target(handle, orders, term),
                &[bytes::Bytes::from_static(payload)],
                None,
                timeout,
            )
            .await
            .ok()
            .flatten()
        }
    };
    let first = publish(b"before").await.expect("published");

    let marks = shards.root.get().expect("root").mark_log().clone();
    marks.fail_writes(true);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while shards.runtime.storage_failure(&orders).is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the member never stopped"
        );
        let _ = publish(b"refused").await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    take_again(&shards, &orders).await;
    assert!(
        !shards.runtime.holds(&orders),
        "a member opened on a disk that refuses writes"
    );

    marks.fail_writes(false);
    take_again(&shards, &orders).await;
    until("the reopened member serves", || {
        shards.leading(&orders).is_some()
    })
    .await;
    let after = publish(b"after").await.expect("published after healing");
    assert!(after > first);
    EngineShards::shutdown(&*shards).await;
}

/// Run a pass with `key` assigned.
async fn take_again(shards: &Arc<RaftShards>, key: &ShardKey) {
    let mut all = assignments([assigned(key.clone(), INCARNATION)]);
    shards.take(&mut all).await;
}

/// **Stopping the broker stops every member and closes its log**, so the
/// storage flush that follows is not racing a group still writing.
#[tokio::test]
async fn shutdown_stops_the_members_and_closes_their_logs() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    let mut all = assignments([assigned(orders.clone(), INCARNATION)]);
    shards.take(&mut all).await;
    assert!(shards.log_of(&orders).await.is_some());

    assert!(EngineShards::shutdown(&*shards).await, "every log closed");

    assert!(shards.log_of(&orders).await.is_none());
    assert_eq!(shards.runtime.status(&orders), None);
    assert_eq!(shards.leading(&orders), None);
    assert_eq!(route(&shards, &orders), None);
}

/// **A member log whose close fails makes the stop unclean**: its last sync
/// may not have run, so the broker must not record a clean stop.
#[tokio::test]
async fn shutdown_reports_a_log_that_failed_to_close() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    let mut all = assignments([assigned(orders.clone(), INCARNATION)]);
    shards.take(&mut all).await;
    shards
        .log_of(&orders)
        .await
        .expect("open")
        .fail_next_flush();

    assert!(!EngineShards::shutdown(&*shards).await);
}

/// **Stopping the broker writes the last batch of log marks**, after it
/// closed every member, so a planned stop leaves each batched log mark at
/// the flushed log rather than up to a batch interval behind it.
#[tokio::test]
async fn shutdown_writes_the_last_batched_log_marks() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let config = RuntimeConfig {
        log_mark: felix_replication::raft::LogMarkMode::Batched(Duration::from_secs(3600)),
        ..timers()
    };
    let runtime =
        GroupRuntime::start("broker-a", config, Arc::new(AgreeingPeers)).expect("runtime");
    let shards = RaftShards::new(
        Arc::clone(&broker),
        runtime,
        "broker-a".to_string(),
        no_fleet(),
    );
    broker.set_read_bounds(Arc::new(crate::shards::routing::CommittedReads::new(
        Arc::new(engine(&shards)),
    )));
    open_root(&broker, &shards);
    lead_orders(&shards).await;
    let orders = key("orders", 0);
    for sequence in 0..3 {
        write_batch(&shards, &orders, 1, sequence, b"one").await;
    }
    let last = written(&shards, &orders);
    let marks = shards.root.get().expect("root").mark_log().clone();
    let name = felix_replication::raft::mark_name(&orders);
    let mark = || {
        marks
            .marks(&name)
            .and_then(|marks| marks.log)
            .map(|at| at.index)
    };
    assert!(
        mark() < Some(Index::new(last)),
        "the batch ran before the stop"
    );

    EngineShards::shutdown(&*shards).await;

    assert_eq!(mark(), Some(Index::new(last)));
}

/// **A member's log directory is locked while the member is open**, so a
/// second broker started on the same data directory cannot recover and
/// write a log this one is writing. Closing the member lets it go.
#[tokio::test]
async fn an_open_member_holds_its_log_directory() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    assert!(shards.log_of(&orders).await.is_some());
    let storage = broker.durable_storage().expect("storage");
    let (dir, label) = storage
        .claim_for_raft("t1", "ns", "orders", 0, INCARNATION)
        .expect("claimed");
    let config = LogConfig {
        raft_log: true,
        fsync_mode: FsyncMode::OnCommit,
        ..storage.config().clone()
    };

    let frames = felix_storage::raft_log::FrameStoreConfig::from(&config);
    let second = felix_storage::raft_log::FrameStore::open(&dir, &label, frames.clone());
    assert!(
        matches!(second, Err(felix_storage::StorageError::Io(ref err))
            if err.kind() == std::io::ErrorKind::ResourceBusy),
        "a second open of an open member's directory was let in"
    );

    EngineShards::shutdown(&*shards).await;
    let reopened = felix_storage::raft_log::FrameStore::open(&dir, &label, frames)
        .expect("open after the member closed");
    reopened.close().await.expect("close");
}

/// Carries Raft messages between the runtimes of one process. A broker
/// taken out of it, or in `cut`, is unreachable.
#[derive(Default)]
pub(crate) struct Loopback {
    runtimes: parking_lot::Mutex<HashMap<String, GroupRuntime>>,
    cut: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// Brokers cut off right after the next append with entries reaches
    /// them, so they hold the entries but never hear them committed.
    cut_after_entries: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// Brokers sent no append that carries entries. Everything else reaches
    /// them, and they reach everyone.
    pub(crate) starved: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// Brokers whose answers to appends that carry entries are lost: they
    /// write the entries, and the leader never counts them.
    pub(crate) unheard: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// The fleet has not finalized `raft_follower_read`: followers leave
    /// reads that could start below a floor to the leader.
    pub(crate) follower_reads_off: std::sync::atomic::AtomicBool,
    /// Brokers whose own requests reach nobody. With `cut` as well, a
    /// leader in here is cut off without hearing that it was deposed.
    pub(crate) muted: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// Requests that reached each broker's runtime and were answered.
    answered: parking_lot::Mutex<HashMap<String, u64>>,
    /// Brokers that answer no learner's base pull.
    pub(crate) no_base: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// Brokers whose base chunks come back from another history.
    pub(crate) bent_base: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// Base pulls sent to each broker.
    pub(crate) bases_asked: parking_lot::Mutex<HashMap<String, u64>>,
    /// Brokers whose base pulls wait here, unanswered, until taken out.
    pub(crate) held_base: parking_lot::Mutex<std::collections::HashSet<String>>,
}

/// One broker's way onto a [`Loopback`], so the net knows who sent what.
struct Sender {
    from: String,
    net: Arc<Loopback>,
}

#[async_trait::async_trait]
impl RaftTransport for Sender {
    async fn send(&self, request: RaftRequest) -> Result<RaftReply, Refused> {
        if self.net.muted.lock().contains(&self.from) {
            return Err(Refused::Unreachable(format!(
                "broker {} is muted",
                self.from
            )));
        }
        self.net.send(request).await
    }
}

impl Loopback {
    /// Take `broker` out: nothing reaches it from now on.
    pub(crate) fn forget(&self, broker: &str) {
        self.runtimes.lock().remove(broker);
    }

    /// How many requests `broker` has answered so far.
    pub(crate) fn answered_by(&self, broker: &str) -> u64 {
        self.answered.lock().get(broker).copied().unwrap_or(0)
    }
}

#[async_trait::async_trait]
impl RaftTransport for Loopback {
    async fn send(&self, request: RaftRequest) -> Result<RaftReply, Refused> {
        let to = request.to().broker.to_string();
        if self.cut.lock().contains(&to) {
            return Err(Refused::Unreachable(format!("broker {to} is cut off")));
        }
        if request.carries_entries() && self.starved.lock().contains(&to) {
            return Err(Refused::Unreachable(format!("broker {to} gets no entries")));
        }
        let cut_after = request.carries_entries() && self.cut_after_entries.lock().remove(&to);
        if cut_after {
            self.cut.lock().insert(to.clone());
        }
        let unheard = request.carries_entries() && self.unheard.lock().contains(&to);
        let base = request.asks_for_base();
        if base {
            *self.bases_asked.lock().entry(to.clone()).or_default() += 1;
        }
        if base && self.no_base.lock().contains(&to) {
            return Err(Refused::Unreachable(format!("broker {to} serves no base")));
        }
        while base && self.held_base.lock().contains(&to) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let runtime = self.runtimes.lock().get(&to).cloned();
        if base && let Some(runtime) = &runtime {
            let mut reply = runtime.handle_unchecked(request).await;
            if let Ok(reply) = &mut reply
                && self.bent_base.lock().contains(&to)
            {
                reply.bend_base();
            }
            return reply;
        }
        match runtime {
            Some(runtime) if unheard => {
                let _ = runtime.handle_unchecked(request).await;
                Err(Refused::Unreachable(format!(
                    "the answer from {to} was lost"
                )))
            }
            Some(runtime) => {
                let reply = runtime.handle_unchecked(request).await;
                *self.answered.lock().entry(to).or_default() += 1;
                reply
            }
            None => Err(Refused::Unreachable(format!("broker {to} is down"))),
        }
    }
}

pub(crate) const BROKERS: [&str; 3] = ["broker-a", "broker-b", "broker-c"];

pub(crate) struct Member {
    pub(crate) name: &'static str,
    pub(crate) broker: Arc<Broker>,
    pub(crate) shards: Arc<RaftShards>,
    pub(crate) engine: Arc<crate::shards::routing::StreamEngine>,
    pub(crate) root: tempfile::TempDir,
}

impl Member {
    /// A broker on `net` whose readers are bound the way startup binds them.
    /// `orders` is a `Quorum` stream.
    async fn start(net: &Arc<Loopback>, name: &'static str) -> Self {
        Self::start_at(net, name, INCARNATION).await
    }

    /// [`Self::start`], with `orders` at `incarnation`.
    async fn start_at(net: &Arc<Loopback>, name: &'static str, incarnation: u64) -> Self {
        Self::start_with(
            net,
            name,
            incarnation,
            ConsistencyLevel::Quorum,
            FsyncMode::None,
            false,
        )
        .await
    }

    /// With `written_commit`, the fleet has finalized `raft_written_commit`
    /// and the root's run began relaxed, as a relaxed broker's start does.
    async fn start_with(
        net: &Arc<Loopback>,
        name: &'static str,
        incarnation: u64,
        consistency: ConsistencyLevel,
        fsync: FsyncMode,
        written_commit: bool,
    ) -> Self {
        let root = tempfile::tempdir().expect("tempdir");
        Self::start_on(
            net,
            name,
            root,
            incarnation,
            consistency,
            fsync,
            written_commit,
        )
        .await
    }

    /// [`Self::start_with`] on a data root an earlier member left.
    async fn start_on(
        net: &Arc<Loopback>,
        name: &'static str,
        root: tempfile::TempDir,
        incarnation: u64,
        consistency: ConsistencyLevel,
        fsync: FsyncMode,
        written_commit: bool,
    ) -> Self {
        let broker = broker_at(root.path(), 3, incarnation, consistency, fsync).await;
        let fleet = if written_commit {
            let relaxed = felix_storage::run_state::relaxed(&fsync);
            felix_storage::run_state::begin(
                root.path(),
                relaxed,
                None,
                None,
                || false,
                || felix_common::random::uuid_v4().into_bytes(),
            )
            .expect("begin the run");
            // What this build reports, so a build that stops reporting the
            // feature leaves it off here too.
            let reported = felix_common::fleet::FleetGate::for_this_build().reported();
            let fleet = felix_common::fleet::FleetGate::new(reported);
            fleet.restart([felix_common::fleet::RAFT_WRITTEN_COMMIT.name()]);
            Arc::new(fleet)
        } else {
            no_fleet()
        };
        Self::assemble(net, name, root, broker, fleet)
    }

    /// A broker on `net` holding `sessions`, a `Quorum` cache on three
    /// brokers.
    pub(crate) async fn start_cache(net: &Arc<Loopback>, name: &'static str) -> Self {
        Self::start_cache_on(net, name, tempfile::tempdir().expect("tempdir")).await
    }

    /// [`Self::start_cache`] on a data root an earlier member left.
    async fn start_cache_on(
        net: &Arc<Loopback>,
        name: &'static str,
        root: tempfile::TempDir,
    ) -> Self {
        let broker = cache_broker_of(root.path(), "sessions", 3).await;
        Self::assemble(net, name, root, broker, no_fleet())
    }

    /// A member of a quorum `orders` whose fleet finalized
    /// `raft_stream_purge`, so its retention timer trims and then purges,
    /// with the storage opened on `config`.
    pub(crate) async fn start_purging(
        net: &Arc<Loopback>,
        name: &'static str,
        config: LogConfig,
    ) -> Self {
        use felix_common::fleet::{HEAD_TRIM, RAFT_HEAD_TRIM, RAFT_STREAM_PURGE};
        let root = tempfile::tempdir().expect("tempdir");
        let broker = broker_with_config(
            root.path(),
            3,
            INCARNATION,
            ConsistencyLevel::Quorum,
            config,
        )
        .await;
        broker.allow_raft_head_trims_when(|| true);
        let features = [HEAD_TRIM, RAFT_HEAD_TRIM, RAFT_STREAM_PURGE].map(|feature| feature.name());
        let fleet = Arc::new(felix_common::fleet::FleetGate::seeded(features, features));
        Self::assemble(net, name, root, broker, fleet)
    }

    fn assemble(
        net: &Arc<Loopback>,
        name: &'static str,
        root: tempfile::TempDir,
        broker: Arc<Broker>,
        fleet: Arc<felix_common::fleet::FleetGate>,
    ) -> Self {
        Self::assemble_with(net, name, root, broker, fleet, timers())
    }

    fn assemble_with(
        net: &Arc<Loopback>,
        name: &'static str,
        root: tempfile::TempDir,
        broker: Arc<Broker>,
        fleet: Arc<felix_common::fleet::FleetGate>,
        config: RuntimeConfig,
    ) -> Self {
        let sender = Arc::new(Sender {
            from: name.to_string(),
            net: Arc::clone(net),
        });
        let runtime =
            GroupRuntime::start(name, config, sender as Arc<dyn RaftTransport>).expect("runtime");
        net.runtimes
            .lock()
            .insert(name.to_string(), runtime.clone());
        let shards = RaftShards::new(Arc::clone(&broker), runtime, name.to_string(), fleet);
        let reads = Arc::downgrade(net);
        broker.allow_raft_follower_reads_when(move || {
            reads.upgrade().is_some_and(|net| {
                !net.follower_reads_off
                    .load(std::sync::atomic::Ordering::Acquire)
            })
        });
        open_root(&broker, &shards);
        let engine = Arc::new(engine(&shards));
        broker.set_read_bounds(Arc::new(crate::shards::routing::CommittedReads::new(
            Arc::clone(&engine),
        )));
        Self {
            name,
            broker,
            shards,
            engine,
            root,
        }
    }

    pub(crate) async fn publish(&self, term: u64, payload: &'static [u8]) -> u64 {
        use crate::serving::direct_publish::publish_direct;
        let orders = key("orders", 0);
        let handle = self
            .broker
            .resolve_stream_handle("t1", "ns", "orders", 0)
            .await
            .expect("handle");
        // The error is kept, so a failure says why the publish was refused.
        publish_direct(
            &self.broker,
            None,
            &self.engine,
            target(handle, &orders, term),
            &[bytes::Bytes::from_static(payload)],
            None,
            Duration::from_secs(10),
        )
        .await
        .unwrap_or_else(|err| panic!("{} refused a publish: {err:?}", self.name))
        .expect("an offset")
    }

    /// The offset, or `None` when no answer came within `timeout`.
    async fn publish_within(
        &self,
        term: u64,
        payload: &'static [u8],
        timeout: Duration,
    ) -> Option<u64> {
        use crate::serving::direct_publish::publish_direct;
        let orders = key("orders", 0);
        let handle = self
            .broker
            .resolve_stream_handle("t1", "ns", "orders", 0)
            .await
            .expect("handle");
        publish_direct(
            &self.broker,
            None,
            &self.engine,
            target(handle, &orders, term),
            &[bytes::Bytes::from_static(payload)],
            None,
            timeout,
        )
        .await
        .ok()?
    }

    /// One past the last offset this member knows committed.
    fn bound(&self) -> u64 {
        match self.engine.committed_bound(&key("orders", 0)) {
            felix_broker::ReadBound::Committed(bound) => bound,
            other => panic!("no bound: {other:?}"),
        }
    }

    /// Publish `payload` as batch `sequence` of producer 5 and return its
    /// offset: where it was written, or where the batch it repeats was.
    async fn publish_idempotent(&self, term: u64, sequence: u64, payload: &'static [u8]) -> u64 {
        let orders = key("orders", 0);
        let handle = self
            .broker
            .resolve_stream_handle("t1", "ns", "orders", 0)
            .await
            .expect("handle");
        let turn = self.broker.producer_turn(&handle, 5).await;
        let at = WriteAt {
            broker: &self.broker,
            handle: &handle,
            term,
            timeout: Duration::from_secs(10),
        };
        let write = ShardWrite::Idempotent {
            turn,
            sequence,
            reuse: felix_broker::SequenceReuse::Refuse,
            payloads: vec![bytes::Bytes::from_static(payload)],
            attribution: Default::default(),
        };
        let proposed = self.engine.write(&orders, at, write).expect("proposed");
        let written = proposed.complete().await.expect("committed");
        written.first().expect("an offset")
    }
}

/// A plain publish of `payloads`.
pub(crate) fn plain(payloads: &[&'static [u8]]) -> ShardWrite {
    ShardWrite::Plain {
        payloads: payloads
            .iter()
            .map(|payload| bytes::Bytes::from_static(payload))
            .collect(),
        attribution: Default::default(),
    }
}

/// `orders` on three brokers, placed with `broker-a` as leader.
pub(crate) fn replicated() -> ShardAssignment {
    let mut assignment = assigned(key("orders", 0), INCARNATION);
    assignment.replicas = BROKERS.iter().map(|name| name.to_string()).collect();
    assignment
}

/// Three brokers holding a member each, and the one whose term is served.
/// `orders` is a `Quorum` stream on `FsyncMode::None`: a publish is
/// answered on a written majority.
pub(crate) async fn trio() -> (Arc<Loopback>, Vec<Member>, usize) {
    trio_at(ConsistencyLevel::Quorum).await
}

async fn trio_at(consistency: ConsistencyLevel) -> (Arc<Loopback>, Vec<Member>, usize) {
    trio_fsync(consistency, FsyncMode::None).await
}

async fn trio_fsync(
    consistency: ConsistencyLevel,
    fsync: FsyncMode,
) -> (Arc<Loopback>, Vec<Member>, usize) {
    trio_with(consistency, fsync, false).await
}

/// [`trio_fsync`], with `written_commit` as [`Member::start_with`] takes it.
async fn trio_with(
    consistency: ConsistencyLevel,
    fsync: FsyncMode,
    written_commit: bool,
) -> (Arc<Loopback>, Vec<Member>, usize) {
    let net = Arc::new(Loopback::default());
    let mut members = Vec::new();
    for name in BROKERS {
        let member =
            Member::start_with(&net, name, INCARNATION, consistency, fsync, written_commit).await;
        members.push(member);
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, replicated()).await;
    let leader = served(&members).await;
    (net, members, leader)
}

/// [`trio`] in a fleet that finalized `raft_snapshot_offsets`, once every
/// member's log holds the offset-rule marker: from here an entry that holds no
/// record, a head trim included, takes no offset.
async fn trio_past_the_marker() -> (Arc<Loopback>, Vec<Member>, usize) {
    use felix_common::fleet::{FleetGate, RAFT_SNAPSHOT_OFFSETS};
    let net = Arc::new(Loopback::default());
    let mut members = Vec::new();
    for name in BROKERS {
        let root = tempfile::tempdir().expect("tempdir");
        let broker = broker_at(
            root.path(),
            3,
            INCARNATION,
            ConsistencyLevel::Quorum,
            FsyncMode::None,
        )
        .await;
        let offsets = [RAFT_SNAPSHOT_OFFSETS.name()];
        let fleet = Arc::new(FleetGate::seeded(offsets, offsets));
        members.push(Member::assemble(&net, name, root, broker, fleet));
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, replicated()).await;
    let leader = served(&members).await;
    let orders = key("orders", 0);
    for member in &members {
        let log = member.shards.log_of(&orders).await.expect("log");
        until("the member has the marker", || {
            let (next, _) = log.next_position();
            next.prev()
                .is_some_and(|last| matches!(log.switched_after(last), Ok(Some(true))))
        })
        .await;
    }
    (net, members, leader)
}

async fn served(members: &[Member]) -> usize {
    let orders = key("orders", 0);
    let mut leader = None;
    until("a member serves its term", || {
        leader = members
            .iter()
            .position(|member| member.shards.leading(&orders).is_some());
        leader.is_some()
    })
    .await;
    leader.expect("a leader")
}

pub(crate) async fn stop(members: &[Member]) {
    for member in members {
        EngineShards::shutdown(&*member.shards).await;
    }
}

pub(crate) fn addr_of(name: &str) -> Option<SocketAddr> {
    let at = BROKERS.iter().position(|broker| *broker == name)?;
    Some(SocketAddr::from(([10, 0, 0, at as u8 + 1], 7001)))
}

/// [`addr_of`], for a broker the cluster reports live.
pub(crate) fn node_of(name: &str) -> Option<NodeAt> {
    addr_of(name).map(|addr| NodeAt { addr, live: true })
}

/// **A follower sends a request to the leader its group elected, and a
/// broker with no member sends it to the placement's leader.** Neither
/// reads the hybrid's routes, which never saw the shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_off_the_leader_is_routed_to_it() {
    let (net, members, leader) = trio().await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    let follower = &members[(leader + 1) % 3];
    let to_leader = Dispatch::Forward {
        node_id: members[leader].name.to_string(),
        advertise_addr: addr_of(members[leader].name).expect("addr"),
        generation: term,
        incarnation: INCARNATION,
    };
    until("the follower knows its leader", || {
        EngineShards::dispatch(&*follower.shards, &orders, &node_of) == Some(to_leader.clone())
    })
    .await;
    assert_eq!(
        route(&follower.shards, &orders),
        Some(Dispatch::Unavailable(Reason::OwnerUnavailable(
            members[leader].name.to_string()
        )))
    );
    // A client that connects to the leader itself (Kafka) is told it, even
    // where this broker has no address to forward to (#3105).
    assert_eq!(
        EngineShards::elected_leader(&*follower.shards, &orders).as_deref(),
        Some(members[leader].name)
    );
    assert_eq!(
        EngineShards::elected_leader(&*members[leader].shards, &orders),
        None
    );

    let outside = Member::start(&net, "broker-d").await;
    assert_eq!(route(&outside.shards, &orders), None);
    let mut all = assignments([replicated()]);
    outside.shards.take(&mut all).await;
    assert!(
        all.is_empty(),
        "a Raft shard held elsewhere went to the hybrid"
    );
    assert!(outside.shards.shard_for(&orders).is_none());
    assert_eq!(
        EngineShards::elected_leader(&*outside.shards, &orders),
        None
    );
    assert_eq!(
        EngineShards::dispatch(&*outside.shards, &orders, &node_of),
        Some(Dispatch::Forward {
            node_id: "broker-a".to_string(),
            advertise_addr: addr_of("broker-a").expect("addr"),
            generation: 0,
            incarnation: INCARNATION,
        })
    );
    assert_eq!(
        route(&outside.shards, &orders),
        Some(Dispatch::Unavailable(Reason::OwnerUnavailable(
            "broker-a".to_string()
        )))
    );
    stop(&members).await;
    EngineShards::shutdown(&*outside.shards).await;
}

/// **A Raft shard's leader follows placement.** The feed names another
/// leader, and the group hands it the leadership; publishes go on there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_placement_leader_change_moves_the_raft_leader() {
    let (_net, members, leader) = trio().await;
    let orders = key("orders", 0);
    assert_eq!(members[leader].name, "broker-a");
    let mut moved = replicated();
    moved.leader = "broker-c".to_string();
    for member in &members {
        member.shards.take(&mut assignments([moved.clone()])).await;
    }
    until("placement's leader serves the shard", || {
        members[2].shards.leading(&orders).is_some()
    })
    .await;
    publishes_again(&members).await;
    stop(&members).await;
}

/// **A restarted follower forwards to the leader its stored vote names,
/// before it hears from it.** It serves no reader until it does: the hint
/// is enough to forward to, not to read from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_follower_forwards_before_it_hears_its_leader() {
    let (net, mut members, leader) = trio().await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    let Member {
        name, root, shards, ..
    } = members.remove((leader + 1) % 3);
    let leader = members
        .iter()
        .find(|member| member.shards.leading(&orders).is_some())
        .expect("the leader");
    EngineShards::shutdown(&*shards).await;
    net.forget(name);
    // Back up, but nothing reaches it, so it takes no append.
    net.cut.lock().insert(name.to_string());
    let restarted = Member::start_on(
        &net,
        name,
        root,
        INCARNATION,
        ConsistencyLevel::Quorum,
        FsyncMode::None,
        false,
    )
    .await;
    restarted
        .shards
        .take(&mut assignments([replicated()]))
        .await;
    let to_leader = Dispatch::Forward {
        node_id: leader.name.to_string(),
        advertise_addr: addr_of(leader.name).expect("addr"),
        generation: term,
        incarnation: INCARNATION,
    };
    until("the restarted follower forwards to its leader", || {
        EngineShards::dispatch(&*restarted.shards, &orders, &node_of) == Some(to_leader.clone())
    })
    .await;
    assert!(!EngineShards::serves_reads(&*restarted.shards, &orders));
    stop(&members).await;
    EngineShards::shutdown(&*restarted.shards).await;
}

/// **A placed member that is not open yet answers not ready**, and never
/// falls through to the hybrid's routes.
#[tokio::test]
async fn a_shard_placed_here_with_no_member_open_is_not_ready() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    shards.placed.lock().insert(
        orders.clone(),
        Placed {
            leader: "broker-a".to_string(),
            voters: Default::default(),
            incarnation: INCARNATION,
            ..Placed::default()
        },
    );

    assert_eq!(
        route(&shards, &orders),
        Some(Dispatch::Unavailable(Reason::NotReady))
    );
    EngineShards::shutdown(&*shards).await;
}

/// **An MQTT subscription over a Raft shard whose leader this member has not
/// heard is paused, not ended**: nothing is read from a commit index that may
/// have stopped moving, and the session survives a missed heartbeat round.
#[tokio::test]
async fn an_mqtt_reader_of_a_leaderless_raft_member_waits() {
    use felix_mqtt::{ReadError, Reads};

    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    shards.placed.lock().insert(
        orders.clone(),
        Placed {
            leader: "broker-a".to_string(),
            voters: Default::default(),
            incarnation: INCARNATION,
            ..Placed::default()
        },
    );
    let reads = crate::serving::mqtt::BrokerReads::new(Arc::clone(&broker), Some(ingress(&shards)));

    assert_eq!(
        reads.tail("t1", "ns", "orders", 0).await,
        Err(ReadError::Unavailable)
    );
    assert_eq!(
        reads
            .read(
                "t1",
                "ns",
                "orders",
                0,
                0,
                1 << 20,
                Duration::from_millis(50)
            )
            .await
            .map(|_| ()),
        Err(ReadError::Unavailable)
    );
    EngineShards::shutdown(&*shards).await;
}

pub(crate) async fn delivered(
    receiver: &mut felix_broker::SubscriptionReceiver,
) -> (u64, bytes::Bytes) {
    let got = tokio::time::timeout(Duration::from_secs(20), receiver.recv()).await;
    let envelope = got.expect("delivered in time").expect("subscription open");
    (
        envelope.base_offset().expect("an offset"),
        envelope.payloads()[0].clone(),
    )
}

/// **A Raft shard's subscribers on its leader get each record once it is
/// committed, at the offset the group gave it, and a follower's readers
/// are bound by its own member's commit index.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_of_a_raft_shard_get_what_committed() {
    let (_net, members, leader) = trio().await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    let follower = &members[(leader + 1) % 3];
    let (mut receiver, _guard) = {
        let subscription = members[leader].broker.subscribe("t1", "ns", "orders", 0);
        subscription.await.expect("subscribe").into_parts()
    };

    let first = members[leader].publish(term, b"one").await;
    let second = members[leader].publish(term, b"two").await;

    assert_eq!(second, first + 1);
    let one = (first, bytes::Bytes::from_static(b"one"));
    assert_eq!(delivered(&mut receiver).await, one);
    let two = (second, bytes::Bytes::from_static(b"two"));
    assert_eq!(delivered(&mut receiver).await, two);
    // What the follower's broker hands its readers, as startup wires it.
    let handle = follower
        .broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");
    let committed = felix_broker::ReadBound::Committed(second + 1);
    until("the follower applies both", || {
        handle.read_bound() == committed
    })
    .await;
    assert_eq!(follower.engine.committed_bound(&orders), committed);
    assert_eq!(
        follower.engine.read_bound(None, &orders).ok(),
        Some(Some(second + 1))
    );
    stop(&members).await;
}

/// **When the leader stops, another member leads and takes publishes, and
/// nothing acknowledged before is lost**: the new leader's log holds every
/// acknowledged offset, so its first record lands above them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_leader_is_replaced_and_no_acked_record_is_lost() {
    let (net, mut members, leader) = trio().await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    let mut acked = Vec::new();
    for payload in [b"a1", b"a2", b"a3"] {
        acked.push(members[leader].publish(term, payload).await);
    }
    let last = *acked.last().expect("acked");
    assert_eq!(acked, [last - 2, last - 1, last]);

    let old = members.remove(leader);
    net.runtimes.lock().remove(old.name);
    EngineShards::shutdown(&*old.shards).await;

    let next = served(&members).await;
    let next_term = members[next].shards.leading(&orders).expect("term");
    assert!(next_term > term);
    assert_eq!(
        route(&members[next].shards, &orders),
        Some(Dispatch::Local {
            generation: next_term
        })
    );
    let (mut receiver, _guard) = {
        let subscription = members[next]
            .broker
            .subscribe("t1", "ns", "orders", 0)
            .await;
        subscription.expect("subscribe").into_parts()
    };
    let after = members[next].publish(next_term, b"b1").await;
    assert!(after > last, "offset {after} reused an acknowledged one");
    assert_eq!(
        delivered(&mut receiver).await,
        (after, bytes::Bytes::from_static(b"b1"))
    );
    // Every acknowledged payload reads back from the new leader's log.
    let read = members[next]
        .broker
        .read_durable("t1", "ns", "orders", 0, acked[0], 1 << 20)
        .await
        .expect("read");
    let payloads: Vec<&[u8]> = read.iter().map(|record| &record.payload[..]).collect();
    assert_eq!(payloads, [&b"a1"[..], b"a2", b"a3", b"b1"]);
    // The other survivor holds the acknowledged records and the new one.
    let other = &members[1 - next];
    until("the follower applies the new record", || {
        other.engine.committed_bound(&orders) == felix_broker::ReadBound::Committed(after + 1)
    })
    .await;
    stop(&members).await;
}

/// **An idempotent batch sent again after its leader stopped is answered by
/// the next leader with the offset it first got, and the producer carries
/// on in sequence.** The next leader knows the producer from the entries in
/// its own log. Known only to the leader that took it, the batch would be
/// written twice, or the producer refused as unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idempotent_batch_sent_again_after_its_leader_stopped_is_written_once() {
    let (net, mut members, leader) = trio().await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    let zero = members[leader].publish_idempotent(term, 0, b"zero").await;
    let one = members[leader].publish_idempotent(term, 1, b"one").await;
    assert_eq!(one, zero + 1);

    let old = members.remove(leader);
    net.runtimes.lock().remove(old.name);
    EngineShards::shutdown(&*old.shards).await;
    let next = served(&members).await;
    let next_term = members[next].shards.leading(&orders).expect("term");
    assert!(next_term > term);

    let again = members[next].publish_idempotent(next_term, 1, b"one").await;
    assert_eq!(again, one, "the re-send was written again");
    let two = members[next].publish_idempotent(next_term, 2, b"two").await;
    assert!(two > one);
    let read = members[next]
        .broker
        .read_durable("t1", "ns", "orders", 0, zero, 1 << 20)
        .await
        .expect("read");
    let payloads: Vec<&[u8]> = read.iter().map(|record| &record.payload[..]).collect();
    assert_eq!(payloads, [&b"zero"[..], b"one", b"two"]);
    stop(&members).await;
}

/// **A leader that is deposed lets its term's subscribers go.** A batch
/// the term was handed may settle as a gap, which they would read as a
/// drop. One registering after is served from the log, as a follower's.
#[tokio::test]
async fn a_deposed_leader_lets_its_subscribers_go() {
    use crate::serving::quic::handlers::redirect::stopped_serving;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let ingress = ingress(&shards);
    let orders = key("orders", 0);
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    until("the term is served", || shards.leading(&orders).is_some()).await;
    let term = shards.leading(&orders).expect("term");
    let (mut receiver, _guard) = {
        let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
        subscription.expect("subscribe").into_parts()
    };
    // Served on the term alone: the broker's lease was never granted.
    assert!(stopped_serving(Some(&ingress), &orders).is_none());

    shards.leading.term_ended(&orders, term);

    let ended = tokio::time::timeout(Duration::from_secs(20), receiver.recv()).await;
    assert!(
        ended.expect("ended in time").is_none(),
        "a record reached a deposed leader's subscriber"
    );
    // Told the shard moved, so a client follows it; no resume offset, since
    // the next leader may cut this log past what the reader was offered.
    let moved = receiver
        .moved()
        .expect("the subscriber was told the shard moved");
    assert_eq!(moved.resume_from, None);
    // The member still follows a leader, so a reader registering now is
    // served from the log.
    assert!(
        stopped_serving(Some(&ingress), &orders).is_none(),
        "a subscriber registered after the deposal was refused"
    );
    let (mut later, _later_guard) = {
        let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
        subscription.expect("subscribe").into_parts()
    };
    let kept = tokio::time::timeout(Duration::from_millis(300), later.recv()).await;
    assert!(
        kept.is_err(),
        "a subscriber registered after the deposal was ended"
    );
    EngineShards::shutdown(&*shards).await;
}

/// **A term started straight after a deposal keeps its own subscribers.**
/// The deposed term's subscribers are ended by a task; `Leading` does not
/// get the next term ready, so the member does not serve it and it takes no
/// subscriber, until that task is done.
#[tokio::test]
async fn a_term_led_again_keeps_its_subscribers() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let orders = key("orders", 0);
    take_formed(&shards, assigned(orders.clone(), INCARNATION)).await;
    until("the term is served", || shards.leading(&orders).is_some()).await;
    let term = shards.leading(&orders).expect("term");
    let (mut old, _old_guard) = {
        let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
        subscription.expect("subscribe").into_parts()
    };

    shards.stall_ends(true);
    shards.leading.term_ended(&orders, term);
    let mut starting = shards.leading.term_starting(&orders, term + 1);
    let early = tokio::time::timeout(Duration::from_millis(300), &mut starting).await;
    assert!(
        early.is_err(),
        "a term was ready before the deposed term's subscribers were ended"
    );

    shards.stall_ends(false);
    let ready = tokio::time::timeout(Duration::from_secs(20), starting).await;
    assert!(ready.expect("ready in time"), "the next term was refused");
    let ended = tokio::time::timeout(Duration::from_secs(20), old.recv()).await;
    assert!(ended.expect("ended in time").is_none());
    let (mut new, _new_guard) = {
        let subscription = broker.subscribe("t1", "ns", "orders", 0).await;
        subscription.expect("subscribe").into_parts()
    };
    let kept = tokio::time::timeout(Duration::from_millis(300), new.recv()).await;
    assert!(kept.is_err(), "the next term's subscriber was ended");
    EngineShards::shutdown(&*shards).await;
}

/// How long a publish that must wait for a commit nobody can give is
/// watched before it counts as not answered.
const UNANSWERED: Duration = Duration::from_millis(400);

/// No member reaches another. A leader stays one, since it hears of no
/// election, and the others can elect nobody.
/// Cut `broker` off both ways. It hears nothing, so a leader keeps
/// believing it leads.
pub(crate) fn isolate(net: &Loopback, broker: &str) {
    net.cut.lock().insert(broker.to_string());
    net.muted.lock().insert(broker.to_string());
}

fn cut_all(net: &Loopback) {
    net.cut.lock().extend(BROKERS.map(String::from));
}

/// Publish on the leader while no member reaches another, until one is
/// answered. Returns the leader, its term, the offset and the payload
/// answered, with everyone still cut off. An attempt that falls outside the
/// lease is not answered, and may cost the leader its term once the others
/// are back. It can still commit then, so each attempt has its own payload.
async fn answered_alone(
    net: &Loopback,
    members: &[Member],
    name: &str,
) -> (usize, u64, u64, &'static [u8]) {
    let orders = key("orders", 0);
    for attempt in 0..40 {
        let payload: &'static [u8] = format!("{name}-{attempt}").into_bytes().leak();
        net.cut.lock().clear();
        // A heartbeat or two, so a majority has answered inside the lease.
        tokio::time::sleep(timers().heartbeat * 2).await;
        let leader = served(members).await;
        let Some(term) = members[leader].shards.leading(&orders) else {
            continue;
        };
        cut_all(net);
        let answered = members[leader].publish_within(term, payload, UNANSWERED);
        if let Some(offset) = answered.await {
            return (leader, term, offset, payload);
        }
    }
    panic!("no publish was answered while the leader reached nobody");
}

/// The shard takes a publish again on whichever member leads now. Until
/// the batches held through the cut settle, or a new leader is elected, a
/// publish is refused at once, so attempts are spread over a deadline
/// rather than counted.
async fn publishes_again(members: &[Member]) {
    let orders = key("orders", 0);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        let leader = served(members).await;
        if let Some(term) = members[leader].shards.leading(&orders) {
            let answered = members[leader].publish_within(term, b"again", Duration::from_secs(2));
            if answered.await.is_some() {
                return;
            }
        }
        tokio::time::sleep(timers().heartbeat).await;
    }
    panic!("the shard took no publish once its members were back");
}

/// **A publish to a `Leader` stream is answered on its leader's log inside
/// the group's lease, before any follower holds it, and its subscribers
/// get it once it commits.** Mapped to the commit, the level would cost a
/// round to the followers on every publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_stream_is_answered_on_its_leaders_log() {
    let (net, members, _) = trio_at(ConsistencyLevel::Leader).await;
    let (leader, _, offset, payload) = answered_alone(&net, &members, "l1").await;
    let leader = &members[leader];
    assert!(leader.bound() <= offset, "committed with nobody reachable");
    let subscription = leader.broker.subscribe("t1", "ns", "orders", 0);
    let (mut receiver, _guard) = subscription.await.expect("subscribe").into_parts();
    let early = tokio::time::timeout(Duration::from_millis(20), receiver.recv()).await;
    assert!(early.is_err(), "delivered before its commit: {early:?}");

    // Back before a follower's election timeout, so the leader keeps its
    // term and commits the record.
    net.cut.lock().clear();
    let got = delivered(&mut receiver).await;
    assert_eq!(got, (offset, bytes::Bytes::from_static(payload)));
    assert!(leader.bound() > offset);
    stop(&members).await;
}

/// **A publish to a `Quorum` stream is not answered while no follower
/// has it, lease or no lease.** With every follower cut there is no
/// majority, and an answer on the leader's log alone could be lost with
/// one broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quorum_stream_is_not_answered_without_a_majority() {
    let (net, members, leader) = trio().await;
    let term = members[leader].shards.leading(&key("orders", 0));
    let term = term.expect("term");
    members[leader].publish(term, b"q0").await;

    // Straight after a commit, so the lease holds.
    cut_all(&net);
    for _ in 0..3 {
        let answered = members[leader].publish_within(term, b"q1", UNANSWERED);
        assert_eq!(answered.await, None, "answered with nobody reachable");
    }
    net.cut.lock().clear();
    publishes_again(&members).await;
    stop(&members).await;
}

/// The logs of every member but `leader`, to hold their flushes.
async fn follower_logs(
    members: &[Member],
    leader: usize,
) -> Vec<felix_storage::raft_log::FrameStore> {
    let orders = key("orders", 0);
    let mut logs = Vec::new();
    for (at, member) in members.iter().enumerate() {
        if at != leader {
            logs.push(member.shards.log_of(&orders).await.expect("open"));
        }
    }
    logs
}

/// **A publish to a `Quorum` stream on a periodic fsync is answered once a
/// majority has written it, before any follower fsyncs it.** That is the
/// hybrid's periodic promise; answered at the commit, every publish would
/// wait for a follower's fsync the stream does not ask for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_periodic_quorum_stream_is_answered_on_a_written_majority() {
    let periodic = FsyncMode::Periodic {
        interval: Duration::from_millis(250),
    };
    let (_net, members, leader) = trio_fsync(ConsistencyLevel::Quorum, periodic).await;
    let term = members[leader].shards.leading(&key("orders", 0));
    let term = term.expect("term");
    // Asks the followers for their written positions from then on.
    members[leader].publish(term, b"q0").await;

    let logs = follower_logs(&members, leader).await;
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let answered = members[leader].publish_within(term, b"q1", Duration::from_secs(10));
    let offset = answered.await.expect("answered before its commit");
    assert!(members[leader].bound() <= offset, "it committed");
    drop(held);
    until("the answered publish commits", || {
        members[leader].bound() > offset
    })
    .await;
    stop(&members).await;
}

/// **A member that applied a committed record serves it to a read even
/// before its own copy is synced (#3115), leader or follower, at every
/// level.** A majority already holds a committed record, so a page cut at
/// this member's sync would answer an acknowledged publish with an empty
/// page.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_shows_a_committed_record_the_member_has_not_synced() {
    let cases = [ConsistencyLevel::Quorum, ConsistencyLevel::Leader]
        .into_iter()
        .flat_map(|level| [(level, false), (level, true)]);
    for (level, lagging_leader) in cases {
        let (_net, members, leader) = trio_at(level).await;
        let term = members[leader].shards.leading(&key("orders", 0));
        let term = term.expect("term");
        members[leader].publish(term, b"s0").await;

        let lagging = if lagging_leader {
            leader
        } else {
            (leader + 1) % members.len()
        };
        let log = members[lagging].shards.log_of(&key("orders", 0)).await;
        let log = log.expect("open");
        let held = log.hold_flushes().await;
        let offset = members[leader].publish(term, b"s1").await;
        until("the unsynced member applies the publish", || {
            members[lagging].bound() > offset
        })
        .await;
        let page = members[lagging]
            .broker
            .read_range("t1", "ns", "orders", 0, offset, None, 10, 1 << 20)
            .await
            .expect("read");
        let first = page.records.first().map(|record| record.offset);
        assert_eq!(
            first,
            Some(offset),
            "an acknowledged record was not read ({level:?}, leader unsynced: {lagging_leader})"
        );
        drop(held);
        stop(&members).await;
    }
}

/// **A relaxed broker's shard commits before any follower fsyncs once the
/// fleet finalized `raft_written_commit`.** Its Raft logs open with the
/// broker's own mode, so a written majority is a commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relaxed_shard_commits_on_a_written_majority_once_the_fleet_allows_it() {
    let periodic = FsyncMode::Periodic {
        interval: Duration::from_secs(3600),
    };
    let (_net, members, leader) = trio_with(ConsistencyLevel::Quorum, periodic, true).await;
    let term = members[leader].shards.leading(&key("orders", 0));
    let term = term.expect("term");
    members[leader].publish(term, b"w0").await;

    let logs = follower_logs(&members, leader).await;
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let offset = members[leader].publish(term, b"w1").await;
    until("the publish commits with every follower fsync held", || {
        members[leader].bound() > offset
    })
    .await;
    drop(held);
    stop(&members).await;
}

/// **On a relaxed broker of this build, `Quorum` commits share the periodic
/// fsync instead of taking one each.** A new cluster finalizes
/// `raft_written_commit`, so every copy's log opens on the broker's
/// `periodic` mode, and the commits leave the fsync to its timer. A log
/// that fsyncs on commit flushes at least once per commit here, since each
/// waits for the last.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_quorum_commits_share_the_periodic_fsync() {
    const COMMITS: u64 = 32;
    let periodic = FsyncMode::Periodic {
        interval: Duration::from_secs(3600),
    };
    let (_net, members, leader) = trio_with(ConsistencyLevel::Quorum, periodic, true).await;
    let term = members[leader].shards.leading(&key("orders", 0));
    let term = term.expect("term");
    members[leader].publish(term, b"p0").await;

    let orders = key("orders", 0);
    let mut logs = Vec::new();
    for member in &members {
        logs.push(member.shards.log_of(&orders).await.expect("open"));
    }
    let flushes = |logs: &[felix_storage::raft_log::FrameStore]| {
        logs.iter().map(|log| log.flushes()).sum::<u64>()
    };
    let before = flushes(&logs);
    let durable: Vec<_> = logs.iter().map(|log| log.durable_offset()).collect();
    for _ in 0..COMMITS {
        let offset = members[leader].publish(term, b"p").await;
        until("the publish commits", || members[leader].bound() > offset).await;
    }
    let taken = flushes(&logs) - before;
    assert_eq!(
        taken, 0,
        "{COMMITS} commits on three copies took {taken} fsyncs"
    );
    // `flushes` counts the commit path only; a sync from anywhere else
    // would move the durable offset. The hour-long tick has not come.
    let after: Vec<_> = logs.iter().map(|log| log.durable_offset()).collect();
    assert_eq!(after, durable, "no flush of any kind covered the commits");
    stop(&members).await;
}

/// **A publish to a `Quorum` stream fsynced on commit is answered only at
/// its commit, though a majority has written it.** Answered on the written
/// count, a power cut on two brokers could take a write the stream's
/// policy promised was on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quorum_stream_fsynced_on_commit_is_not_answered_on_a_written_majority() {
    let (_net, members, leader) = trio_fsync(ConsistencyLevel::Quorum, FsyncMode::OnCommit).await;
    let term = members[leader].shards.leading(&key("orders", 0));
    let term = term.expect("term");
    members[leader].publish(term, b"q0").await;

    let logs = follower_logs(&members, leader).await;
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let answered = members[leader].publish_within(term, b"q1", Duration::from_secs(2));
    assert_eq!(answered.await, None, "answered before its commit");
    drop(held);
    publishes_again(&members).await;
    stop(&members).await;
}

/// **Raising a stream to `Quorum` reaches a shard other than 0: a publish to
/// it then waits for the commit.** Left at `Leader`, it is answered on the
/// leader's log while no follower holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raised_level_makes_another_shard_wait_for_the_commit() {
    use crate::serving::direct_publish::publish_direct;

    let net = Arc::new(Loopback::default());
    let mut members = Vec::new();
    let orders = |consistency| StreamMetadata {
        durable: true,
        shards: 2,
        incarnation: INCARNATION,
        replication_factor: Some(3),
        consistency,
        ..StreamMetadata::default()
    };
    for name in BROKERS {
        let (leader, fsync) = (ConsistencyLevel::Leader, FsyncMode::OnCommit);
        let member = Member::start_with(&net, name, INCARNATION, leader, fsync, false).await;
        member
            .broker
            .register_stream("t1", "ns", "orders", orders(leader))
            .await
            .expect("two shards");
        members.push(member);
    }
    // Shard 1 alone: no broker here has shard 0 open.
    let shard = key("orders", 1);
    let mut assignment = assigned(shard.clone(), INCARNATION);
    assignment.replicas = BROKERS.iter().map(|name| name.to_string()).collect();
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, assignment).await;
    let mut leader = None;
    until("a member serves its term", || {
        leader = members
            .iter()
            .position(|member| member.shards.leading(&shard).is_some());
        leader.is_some()
    })
    .await;
    let leader = leader.expect("a leader");

    for member in &members {
        member
            .broker
            .register_stream("t1", "ns", "orders", orders(ConsistencyLevel::Quorum))
            .await
            .expect("raised");
    }

    let member = &members[leader];
    let term = member.shards.leading(&shard).expect("term");
    let handle = member
        .broker
        .resolve_stream_handle("t1", "ns", "orders", 1)
        .await
        .expect("handle");
    let publish = |payload: &'static [u8]| {
        let (handle, shard) = (handle.clone(), shard.clone());
        async move {
            publish_direct(
                &member.broker,
                None,
                &member.engine,
                target(handle, &shard, term),
                &[bytes::Bytes::from_static(payload)],
                None,
                Duration::from_secs(10),
            )
            .await
        }
    };
    publish(b"first").await.expect("committed");

    let mut logs = Vec::new();
    for (at, member) in members.iter().enumerate() {
        if at != leader {
            logs.push(member.shards.log_of(&shard).await.expect("open"));
        }
    }
    let held = futures::future::join_all(logs.iter().map(|log| log.hold_flushes())).await;
    let mut waiting = std::pin::pin!(publish(b"second"));
    let early = tokio::time::timeout(Duration::from_millis(500), &mut waiting).await;
    assert!(early.is_err(), "answered before its commit: {early:?}");
    drop(held);
    waiting.await.expect("committed once the followers flushed");
    stop(&members).await;
}

/// **A leader nobody has answered for several leases answers no publish
/// to a `Leader` stream, and the shard stays open.** The others may have
/// elected by then. The group takes no write this late, so the lease is
/// not what refuses here: its own rules are tested where a write can be
/// held on the log, in felix-replication's `raft/tests/deliver.rs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_cut_off_past_its_lease_answers_no_leader_publish() {
    let (net, members, leader) = trio_at(ConsistencyLevel::Leader).await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    members[leader].publish(term, b"l0").await;

    cut_all(&net);
    tokio::time::sleep(timers().lease * 4).await;
    let answered = members[leader].publish_within(term, b"l1", UNANSWERED);
    assert_eq!(answered.await, None, "answered outside the lease");
    assert_eq!(members[leader].shards.leading(&orders), Some(term));

    net.cut.lock().clear();
    publishes_again(&members).await;
    stop(&members).await;
}

/// **A record acknowledged on the lease is lost with its leader if no
/// follower held it, and the next leader answers on a lease of its own.**
/// The loss is what the `Leader` level allows. The next leader must not
/// inherit a lease: its own starts with its term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_acknowledgement_does_not_outlive_its_leader() {
    let (net, mut members, _) = trio_at(ConsistencyLevel::Leader).await;
    let (leader, term, lost, lost_payload) = answered_alone(&net, &members, "lost").await;

    let old = members.remove(leader);
    net.runtimes.lock().remove(old.name);
    EngineShards::shutdown(&*old.shards).await;
    net.cut.lock().clear();

    let (next, next_term, kept, kept_payload) = answered_alone(&net, &members, "kept").await;
    assert!(next_term > term);
    net.cut.lock().clear();
    until("the new leader's record commits", || {
        members[next].bound() > kept
    })
    .await;
    let read = members[next]
        .broker
        .read_durable("t1", "ns", "orders", 0, 0, 1 << 20)
        .await
        .expect("read");
    assert!(
        read.iter()
            .any(|record| &record.payload[..] == kept_payload)
    );
    assert!(
        read.iter()
            .all(|record| &record.payload[..] != lost_payload),
        "offset {lost} was acknowledged by the old leader alone"
    );
    stop(&members).await;
}

/// **A member fsyncs on commit unless the fleet finalized
/// `raft_written_commit` and the root's run rotates on a crash.** Either
/// missing, a written entry counted toward a commit could be lost unseen.
#[test]
fn a_member_counts_written_entries_only_on_a_relaxed_run_the_fleet_allows() {
    use felix_storage::run_state;
    let none = FsyncMode::None;
    let root = tempfile::tempdir().expect("tempdir");
    let dir = root.path().join("shard");
    let fresh = || felix_common::random::uuid_v4().into_bytes();
    run_state::begin(root.path(), true, None, None, || false, fresh).expect("begin");
    // Flushed on a timer even so, or its flushed position would never move.
    assert_eq!(
        super::raft_fsync_mode(none, true, &dir),
        FsyncMode::Periodic {
            interval: super::NONE_RAFT_FLUSH
        }
    );
    let periodic = FsyncMode::Periodic {
        interval: Duration::from_millis(250),
    };
    assert_eq!(super::raft_fsync_mode(periodic, true, &dir), periodic);
    assert_eq!(
        super::raft_fsync_mode(none, false, &dir),
        FsyncMode::OnCommit
    );
    run_state::begin(root.path(), false, None, None, || false, fresh).expect("begin");
    assert_eq!(
        super::raft_fsync_mode(none, true, &dir),
        FsyncMode::OnCommit
    );
}

mod alone_in_cluster;
mod backup_copy;
mod commit_trims;
mod delete_fence;
mod diskless;
mod failed_open;
mod fleet_wait;
mod groups;
mod low_disk;
mod purge;
mod quiet_feed;
mod reform;
mod restore;
mod retarget;
mod retention;
mod routes_hold;
mod same_name;
mod seat_move;
mod short_placement;
mod stopped_copy;
mod trim;

/// A blank copy hears from the brokers in the group now: the placement,
/// target, successor and pending set, and the voters the leader reported
/// at this epoch. A broker removed from all of them is not admitted, and
/// voters reported for another epoch count for nothing.
#[test]
fn a_blank_copy_admits_only_the_brokers_in_the_group_now() {
    use crate::shards::watch::RaftVoters;
    let names = |names: &[&str]| -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    };
    let mut moved = assigned(key("orders", 0), INCARNATION);
    moved.leader = "broker-d".to_string();
    moved.replicas = vec!["broker-b".to_string()];
    let voters = |epoch: u64| RaftVoters {
        incarnation: INCARNATION,
        epoch,
        index: 0,
        members: [("broker-a".to_string(), 1), ("broker-b".to_string(), 1)].into(),
        starts: Default::default(),
    };
    moved.raft_voters = Some(voters(0));
    let (blank, current) = admitted(&moved);
    assert_eq!(current, names(&["broker-b", "broker-d"]));
    // broker-a still leads the group while it moves broker-d in.
    assert_eq!(blank, names(&["broker-a", "broker-b", "broker-d"]));
    moved.raft_voters = Some(voters(1));
    assert_eq!(admitted(&moved).0, current, "another epoch's voters");
    moved.raft_voters = Some(RaftVoters {
        incarnation: INCARNATION + 1,
        ..voters(0)
    });
    assert_eq!(admitted(&moved).0, current, "another incarnation's voters");
    moved.raft_voters = None;
    assert!(!admitted(&moved).0.contains("broker-a"), "a removed broker");
    // The epoch's placed record names every broker ever placed in it, and
    // admits none of them.
    moved.placed = serde_json::from_value(serde_json::json!({
        "epoch": 0,
        "brokers": ["broker-a", "broker-b", "broker-d", "broker-x"],
    }))
    .expect("placed record");
    moved.raft_voters = Some(voters(0));
    assert_eq!(
        admitted(&moved).0,
        names(&["broker-a", "broker-b", "broker-d"])
    );
    // A move's successor is placed before it is sent anything.
    moved.successor = Some("broker-e".to_string());
    assert!(admitted(&moved).0.contains("broker-e"));
    assert!(admitted(&moved).1.contains("broker-e"));
}

/// **A leaderless member that placement moved off routes by placement.** A
/// member removed from its group is not told, so it stays open here hearing
/// no leader. Its requests go to the leader placement names, not to the
/// stale hint, and not "not ready", which would keep a client that enters
/// here retrying here. Placed here again, it routes as a member.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaderless_member_placement_moved_off_routes_by_placement() {
    let (net, members, leader) = trio().await;
    let orders = key("orders", 0);
    let follower = (0..members.len())
        .find(|&at| at != leader)
        .expect("a follower");
    let other = (0..members.len())
        .find(|&at| at != leader && at != follower)
        .expect("another follower");
    let removed = &members[follower];
    // Elected is not heard: until its first heartbeat lands the member
    // already reads as hearing no leader.
    until("the follower hears the leader", || {
        removed.shards.runtime.hears_leader(&orders) == Some(true)
    })
    .await;

    // Moved off while it still hears the leader: it serves readers from its
    // log until the group lets it go.
    let mut moved = replicated();
    moved.leader = members[other].name.to_string();
    moved.replicas = vec![
        members[leader].name.to_string(),
        members[other].name.to_string(),
        "broker-d".to_string(),
    ];
    removed.shards.take(&mut assignments([moved.clone()])).await;
    assert!(!EngineShards::placed_elsewhere(&*removed.shards, &orders));

    isolate(&net, removed.name);
    until("the removed member hears no leader", || {
        removed.shards.runtime.hears_leader(&orders) == Some(false)
    })
    .await;
    removed.shards.take(&mut assignments([moved.clone()])).await;
    assert!(
        removed.shards.runtime.status(&orders).is_some(),
        "still open"
    );
    assert!(EngineShards::placed_elsewhere(&*removed.shards, &orders));
    match EngineShards::dispatch(&*removed.shards, &orders, &node_of) {
        Some(Dispatch::Forward { node_id, .. }) => assert_eq!(node_id, members[other].name),
        dispatched => panic!("not routed by placement: {dispatched:?}"),
    }

    removed.shards.take(&mut assignments([replicated()])).await;
    assert!(!EngineShards::placed_elsewhere(&*removed.shards, &orders));
    for member in &members {
        member.shards.shutdown().await;
    }
}
