//! Quiet routing feed pass tests (#4065): skip full passes when nothing moved,
//! and wake on the next timer tick whenever any tracked input changes.

use std::sync::Arc;
use std::time::Duration;

use felix_broker::{ConsistencyLevel, StreamMetadata};
use felix_common::fleet::FleetGate;
use felix_replication::controlplane_link::HttpControlPlaneLink;
use felix_router::{RegionRouter, ShardRouter};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::shards::routing::{EngineShards, FeedState, IngressRouter, spawn_feed};
use crate::shards::watch::ShardOwnership;

fn no_catalog() -> Option<crate::shards::routing::CatalogSource<HttpControlPlaneLink>> {
    None
}

async fn single_member(name: &'static str) -> Member {
    let net = Arc::new(Loopback::default());
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let fleet = Arc::new(FleetGate::new([] as [&str; 0]));
    Member::assemble(&net, name, root, broker, fleet)
}

type SpawnedFeed = (
    Arc<tokio::sync::RwLock<ShardOwnership>>,
    Arc<IngressRouter>,
    Arc<ShardRouter>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
);

fn spawn_for(member: &Member, initial: Vec<ShardAssignment>, interval: Duration) -> SpawnedFeed {
    let router = Arc::new(ShardRouter::new(
        member.name,
        "us-west-2",
        RegionRouter::new("us-west-2".to_string()),
    ));
    let ingress = Arc::new(IngressRouter::new(Arc::clone(&router)));
    let ownership = Arc::new(tokio::sync::RwLock::new({
        let mut owned = ShardOwnership::default();
        owned.reset(initial);
        owned
    }));
    let shutdown = CancellationToken::new();
    let handle = spawn_feed(
        FeedState {
            ownership: Arc::clone(&ownership),
            ingress: Arc::clone(&ingress),
            client_endpoints: None,
            assignments_changed: Arc::default(),
            routes_changed: Arc::default(),
            joint_fence: None,
            nodes: HashMap::default(),
            engine_shards: Some(Arc::clone(&member.shards) as Arc<dyn EngineShards>),
        },
        no_catalog(),
        interval,
        shutdown.clone(),
    );
    (ownership, ingress, router, shutdown, handle)
}

fn single_assignment(shard: u32, generation: u64) -> ShardAssignment {
    let mut a = assigned(key("orders", shard), INCARNATION);
    a.generation = generation;
    a
}

async fn settle_single(member: &Member, list: &[ShardAssignment]) {
    member.shards.take(&mut assignments(list.to_vec())).await;
    let stored_list: Vec<ShardAssignment> = list
        .iter()
        .map(|a| stored(a.clone(), &[&member.shards]))
        .collect();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        member
            .shards
            .take(&mut assignments(stored_list.clone()))
            .await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        if list.iter().all(|a| member.shards.leading(&a.key).is_some()) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out: the single member leads"
        );
    }
}

/// An idle feed with settled members performs zero shard lookups and keeps the
/// exact same `Arc<Routes>` across ten timer ticks, while still confirming
/// `routes_current` when ownership advances without a wake.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_feed_looks_no_shard_up() {
    let member = single_member("broker-a").await;
    let list = vec![single_assignment(0, 1), single_assignment(1, 1)];
    settle_single(&member, &list).await;

    let (ownership, ingress, router, shutdown, feed) =
        spawn_for(&member, list, Duration::from_millis(20));
    let lease = Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
        60,
    )));
    ingress.bind_lease(Arc::clone(&lease));
    lease.follow_routes();
    until("the feed settles quietly", || {
        member.shards.quiet.lock().is_some()
    })
    .await;

    let before_routes = router.routes();
    let before_lookups = member.shards.engine.lookups();
    tokio::time::sleep(Duration::from_millis(260)).await;
    let after_lookups = member.shards.engine.lookups();
    assert_eq!(
        after_lookups - before_lookups,
        0,
        "quiet feed ticks must not look up shards"
    );
    assert!(
        Arc::ptr_eq(&router.routes(), &before_routes),
        "quiet feed ticks must keep the same Routes Arc"
    );

    lease.renew();
    lease.surrender();
    lease.renew_at(lease.now(), Some(9));
    ownership
        .write()
        .await
        .answered(tokio::time::Instant::now(), 9);
    until(
        "routes_current confirms the renewed lease on a quiet tick",
        || lease.is_valid_now(),
    )
    .await;
    assert!(Arc::ptr_eq(&router.routes(), &before_routes));

    shutdown.cancel();
    let _ = feed.await;
    member.shards.shutdown().await;
}

/// Changing an assignment bumps `ShardOwnership::changes()` and ends the quiet
/// on the very next timer tick even without notifying `assignments_changed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_assignment_ends_the_quiet() {
    let member = single_member("broker-a").await;
    let initial = single_assignment(0, 1);
    settle_single(&member, std::slice::from_ref(&initial)).await;

    let (ownership, _ingress, router, shutdown, feed) =
        spawn_for(&member, vec![initial], Duration::from_millis(20));
    until("the feed settles quietly", || {
        member.shards.quiet.lock().is_some()
    })
    .await;
    let before_routes = router.routes();

    let updated = single_assignment(0, 2);
    let updated_key = updated.key.clone();
    ownership.write().await.apply(&updated_key, Some(updated));
    until("a new Routes Arc is published on the next tick", || {
        !Arc::ptr_eq(&router.routes(), &before_routes)
    })
    .await;

    shutdown.cancel();
    let _ = feed.await;
    member.shards.shutdown().await;
}

/// A stream registered after the feed started prevents quiet mode until it is
/// registered, then opens on the next timer tick without any wake.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_registered_late_opens_on_the_next_tick() {
    let member = single_member("broker-a").await;
    let orders = single_assignment(0, 1);
    settle_single(&member, std::slice::from_ref(&orders)).await;
    let late_key = key("late", 0);
    let late = assigned(late_key.clone(), INCARNATION);

    let (_ownership, _ingress, _router, shutdown, feed) =
        spawn_for(&member, vec![orders, late], Duration::from_millis(20));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        member.shards.quiet.lock().is_none(),
        "an unregistered stream must keep the feed awake"
    );
    assert!(member.shards.runtime.status(&late_key).is_none());

    member
        .broker
        .register_stream(
            "t1",
            "ns",
            "late",
            StreamMetadata {
                shards: 1,
                consistency: ConsistencyLevel::Leader,
                durable: true,
                incarnation: INCARNATION,
                ..Default::default()
            },
        )
        .await
        .expect("register late");
    until("the late stream opens on the next tick", || {
        member.shards.runtime.status(&late_key).is_some()
    })
    .await;

    shutdown.cancel();
    let _ = feed.await;
    member.shards.shutdown().await;
}

/// A member whose core stops on a storage failure breaks the fingerprint on
/// the next timer tick and is closed and reopened without any wake.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_failed_on_storage_reopens_on_the_next_tick() {
    use crate::serving::direct_publish::publish_direct;

    let member = single_member("broker-a").await;
    let orders_key = key("orders", 0);
    let initial = single_assignment(0, 1);
    settle_single(&member, std::slice::from_ref(&initial)).await;

    let (_ownership, _ingress, router, shutdown, feed) =
        spawn_for(&member, vec![initial], Duration::from_millis(20));
    until("the feed settles quietly", || {
        member.shards.quiet.lock().is_some()
    })
    .await;
    let before_routes = router.routes();
    let term = member.shards.leading(&orders_key).expect("term");
    let handle = member
        .broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");

    member
        .shards
        .log_of(&orders_key)
        .await
        .expect("orders log")
        .fail_next_flush();
    // Drive writes so the injected fsync error trips the Raft core.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if !Arc::ptr_eq(&router.routes(), &before_routes) {
            break;
        }
        let _ = publish_direct(
            &member.broker,
            None,
            &member.engine,
            target(handle.clone(), &orders_key, term),
            &[bytes::Bytes::from_static(b"trip")],
            None,
            Duration::from_secs(2),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !Arc::ptr_eq(&router.routes(), &before_routes),
        "storage failure did not break the quiet feed"
    );
    until("the failed member is reopened", || {
        member.shards.runtime.status(&orders_key).is_some()
            && member.shards.runtime.storage_failure(&orders_key).is_none()
    })
    .await;

    shutdown.cancel();
    let _ = feed.await;
    member.shards.shutdown().await;
}

/// A follower that loses contact with its leader breaks the fingerprint on the
/// next timer tick so the full pass ends its subscribers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaderless_member_ends_its_subscribers_on_the_next_tick() {
    let (net, members, leader) = trio().await;
    let orders = key("orders", 0);
    let follower_idx = (0..members.len())
        .find(|&at| at != leader)
        .expect("a follower");
    let follower = &members[follower_idx];
    until("the follower hears the leader", || {
        follower.shards.runtime.hears_leader(&orders) == Some(true)
    })
    .await;

    let (_ownership, _ingress, _router, shutdown, feed) =
        spawn_for(follower, vec![replicated()], Duration::from_millis(20));
    until("the follower feed settles quietly", || {
        follower.shards.quiet.lock().is_some()
    })
    .await;
    let (mut receiver, _guard) = follower
        .broker
        .subscribe("t1", "ns", "orders", 0)
        .await
        .expect("subscribe")
        .into_parts();

    isolate(&net, follower.name);
    until("the follower hears no leader", || {
        follower.shards.runtime.hears_leader(&orders) == Some(false)
    })
    .await;
    let ended = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .expect("subscriber ended on next tick");
    assert!(ended.is_none(), "subscriber should have been ended");

    shutdown.cancel();
    let _ = feed.await;
    for member in &members {
        member.shards.shutdown().await;
    }
}

/// A re-formed learner whose staged base appears while the feed is quiet
/// reopens on the next timer tick and catches up without any wake.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_base_reopens_on_the_next_tick() {
    let orders = key("orders", 0);
    let re = super::reform::re_formed(&orders).await;
    let (leader, learner) = (&re.members[re.leader], &re.members[re.learner]);
    let other = re
        .members
        .iter()
        .find(|member| member.name != leader.name && member.name != "broker-c")
        .expect("the other voter");
    re.net.no_base.lock().insert(leader.name.to_string());
    re.net.held_base.lock().insert(other.name.to_string());

    super::reform::rejoin(
        &re.members,
        &orders,
        &re.next,
        re.leader,
        re.target.clone(),
        false,
    )
    .await;

    let fed = super::reform::with_target(&re.next, re.target.clone());
    let (_ownership, _ingress, _router, shutdown, feed) =
        spawn_for(learner, vec![fed], Duration::from_millis(20));
    until(
        "the learner feed settles quietly while pull is held",
        || learner.shards.quiet.lock().is_some(),
    )
    .await;

    re.net.no_base.lock().clear();
    re.net.held_base.lock().clear();
    until("the learner adopts the staged base and catches up", || {
        learner.engine.committed_bound(&orders) == leader.engine.committed_bound(&orders)
    })
    .await;

    shutdown.cancel();
    let _ = feed.await;
    for member in &re.members {
        member.shards.shutdown().await;
    }
}

/// Even with no input changing, `QUIET_MAX_AGE` (30 s) forces a backstop full
/// pass once every thirty seconds.
#[tokio::test(start_paused = true)]
async fn a_quiet_feed_runs_a_full_pass_every_thirty_seconds() {
    let member = single_member("broker-a").await;
    let initial = single_assignment(0, 1);
    let catalog = Arc::new(crate::cluster::node_catalog::NodeCatalog::default());
    take_formed(&member.shards, initial.clone()).await;

    member.shards.begin_pass(0, &catalog);
    member
        .shards
        .take(&mut assignments([initial.clone()]))
        .await;
    assert!(
        member.shards.unchanged(0, &catalog),
        "settled member should be quiet"
    );

    tokio::time::advance(QUIET_MAX_AGE - Duration::from_millis(1)).await;
    assert!(
        member.shards.unchanged(0, &catalog),
        "should stay quiet before 30s"
    );

    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(
        !member.shards.unchanged(0, &catalog),
        "backstop must end quiet at 30s"
    );

    member.shards.begin_pass(0, &catalog);
    member.shards.take(&mut assignments([initial])).await;
    assert!(
        member.shards.unchanged(0, &catalog),
        "re-enters quiet after backstop pass"
    );
    member.shards.shutdown().await;
}
