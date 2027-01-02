use super::*;
use crate::model::RaftGroupRecord;
use crate::model::{
    Cache, CacheChangeOp, ConsistencyLevel, DeliveryGuarantee, Namespace, NamespaceChangeOp,
    RetentionPolicy, Stream, StreamChangeOp, StreamKind, Tenant, TenantChangeOp,
};
use crate::store::MetadataStore;
use crate::store::StoreError;

/// The same suite Raft runs, so parity is enforced rather than assumed.
#[tokio::test]
async fn satisfies_the_node_store_contract() {
    let fresh = || async { std::sync::Arc::new(store_with_limits(100, 1000)) };
    crate::store::contract::nodes::run_node_contract(fresh).await;
    crate::store::contract::nodes::run_node_concurrency_contract(fresh).await;
    crate::store::contract::nodes::run_fleet_contract(fresh).await;
    crate::store::contract::root_sequences::run_root_sequence_contract(fresh().await).await;
}

/// On a store of its own: the fleet contract leaves a feature enabled that
/// its brokers would have to carry.
#[tokio::test]
async fn satisfies_the_placement_ack_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::placement_acks::run_placement_ack_contract(store).await;
}

/// On a store of its own: the last case leaves the incarnation raised.
#[tokio::test]
async fn satisfies_the_raft_target_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::raft_targets::run_raft_target_contract(store).await;
}

#[tokio::test]
async fn satisfies_the_raft_native_target_contract() {
    let store = std::sync::Arc::new(store_with_engine(100, 1000, "raft"));
    crate::store::contract::raft_targets::run_raft_native_target_contract(store).await;
}

#[tokio::test]
async fn satisfies_the_reform_epoch_contract() {
    let store = std::sync::Arc::new(store_with_engine(100, 1000, "raft"));
    crate::store::contract::reform_epochs::run_reform_epoch_contract(store).await;
}

#[tokio::test]
async fn satisfies_the_abandon_epoch_contract() {
    let store = std::sync::Arc::new(store_with_engine(100, 1000, "raft"));
    crate::store::contract::abandon_epochs::run_abandon_epoch_contract(store).await;
}

#[tokio::test]
async fn satisfies_the_raft_floor_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::raft_floors::run_raft_floor_contract(store).await;
}

/// The contract allows a backend to leave a future stamp; this one must not,
/// or a broker dying after a clock step back stays live for the step.
#[tokio::test]
async fn a_clamp_pulls_a_future_stamp_back_to_now() {
    let store = store_with_limits(100, 1000);
    let mut ahead = crate::store::contract::nodes::node("broker-ahead", 7001);
    ahead.status.last_heartbeat_at_millis = 2_000_000;
    store.register_node(ahead).await.expect("register");

    assert_eq!(
        store
            .clamp_future_heartbeats(1_000_000)
            .await
            .expect("clamp"),
        1
    );
    let node = store.get_node("broker-ahead").await.expect("get");
    assert_eq!(node.status.last_heartbeat_at_millis, 1_000_000);
}

/// The same suite Raft runs. These are the security properties —
/// single use, replay detection, revocation — so parity is not a nicety.
#[tokio::test]
async fn satisfies_the_refresh_token_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::refresh_tokens::run_refresh_contract(store).await;
}

/// The same suite Raft runs.
#[tokio::test]
async fn satisfies_the_revocation_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::revocations::run_revocation_contract(store).await;
}

/// The same suite Raft runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_signing_key_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::signing_keys::run_signing_key_contract(store).await;
}

/// The same suite Raft runs.
#[tokio::test]
async fn satisfies_the_encryption_key_contract() {
    let store = store_with_limits(100, 1000);
    crate::store::contract::encryption_keys::run_encryption_key_contract(&store).await;
}

/// The same suite Raft runs.
#[tokio::test]
async fn satisfies_the_key_census_contract() {
    use crate::store::contract::key_census;
    key_census::run_key_census_contract(&store_with_limits(100, 1000)).await;
    key_census::run_key_retirement_contract(&store_with_limits(100, 1000)).await;
    key_census::run_key_import_contract(&store_with_limits(100, 1000)).await;
    key_census::run_key_retire_contract(&store_with_limits(100, 1000)).await;
    key_census::run_key_retire_cap_contract(&store_with_limits(100, 1000)).await;
}

/// The same suite Raft runs.
#[tokio::test]
async fn satisfies_the_rbac_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::rbac::run_rbac_contract(store).await;
}

/// The same suite Raft runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_shard_store_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::shards::run_shard_contract(store.clone()).await;
    crate::store::contract::shards::run_shard_concurrency_contract(store.clone()).await;
    crate::store::contract::shards::run_node_delete_race_contract(store, 5000).await;
}

/// The same suite Raft runs.
#[tokio::test]
async fn satisfies_the_pagination_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::pagination::run_pagination_contract(store).await;
}

/// The same suite Raft runs, with both instances on one store.
#[tokio::test]
async fn satisfies_the_placement_contract() {
    let store: std::sync::Arc<MetadataStore> = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::placement::run_placement_contract(store.clone(), store.clone()).await;
    crate::store::contract::placement::run_expiring_lease_contract(store.clone(), store).await;
}

fn store_with_engine(changes_limit: u64, retention: i64, shard_engine: &str) -> MetadataStore {
    MetadataStore::standalone(
        InMemoryStore::new(StoreConfig {
            changes_limit,
            change_retention_max_rows: Some(retention),
        })
        .with_shard_engine(shard_engine),
    )
}

fn store_with_limits(changes_limit: u64, retention: i64) -> MetadataStore {
    MetadataStore::in_memory(StoreConfig {
        changes_limit,
        change_retention_max_rows: Some(retention),
    })
}

#[tokio::test]
async fn tenant_conflict_and_change_window() {
    let store = store_with_limits(1, 1);
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");

    let err = store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One Duplicate".to_string(),
        })
        .await
        .expect_err("conflict");
    assert!(matches!(err, StoreError::Conflict(_)));

    store
        .create_tenant(Tenant {
            tenant_id: "t2".to_string(),
            display_name: "Tenant Two".to_string(),
        })
        .await
        .expect("tenant");

    let changes = store.tenant_changes(0).await.expect("changes");
    assert_eq!(changes.items.len(), 1);
    assert_eq!(changes.items[0].tenant_id, "t2");
    assert_eq!(changes.next_seq, 2);
}

#[tokio::test]
async fn namespace_stream_cache_errors_and_cascades() {
    let store = store_with_limits(10, 10);

    let err = store
        .create_namespace(Namespace {
            tenant_id: "missing".to_string(),
            namespace: "default".to_string(),
            display_name: "Default".to_string(),
        })
        .await
        .expect_err("missing tenant");
    assert!(matches!(err, StoreError::NotFound(_)));

    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");

    store
        .create_namespace(Namespace {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            display_name: "Default".to_string(),
        })
        .await
        .expect("namespace");

    let err = store
        .create_namespace(Namespace {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            display_name: "Default Duplicate".to_string(),
        })
        .await
        .expect_err("namespace conflict");
    assert!(matches!(err, StoreError::Conflict(_)));

    let err = store
        .get_stream(&StreamKey {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            stream: "missing".to_string(),
        })
        .await
        .expect_err("stream missing");
    assert!(matches!(err, StoreError::NotFound(_)));

    store
        .create_stream(Stream {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            stream: "orders".to_string(),
            kind: StreamKind::Stream,
            shards: 1,
            replication_factor: 1,
            retention: RetentionPolicy {
                max_age_seconds: Some(3600),
                max_size_bytes: None,
            },
            consistency: ConsistencyLevel::Leader,
            delivery: DeliveryGuarantee::AtLeastOnce,
            durable: false,
            region: None,
            routing: Default::default(),
            incarnation: 0,
            mount: None,
        })
        .await
        .expect("stream");

    store
        .create_cache(Cache {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            cache: "primary".to_string(),
            display_name: "Primary".to_string(),
            shards: 1,
            replication_factor: 1,
            consistency: crate::model::ConsistencyLevel::Leader,
            incarnation: 0,
        })
        .await
        .expect("cache");

    store
        .delete_namespace(&NamespaceKey {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
        })
        .await
        .expect("delete namespace");

    let stream_err = store
        .get_stream(&StreamKey {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            stream: "orders".to_string(),
        })
        .await
        .expect_err("stream deleted");
    assert!(matches!(stream_err, StoreError::NotFound(_)));

    let cache_err = store
        .get_cache(&CacheKey {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            cache: "primary".to_string(),
        })
        .await
        .expect_err("cache deleted");
    assert!(matches!(cache_err, StoreError::NotFound(_)));

    let changes = store.stream_changes(0).await.expect("stream changes");
    assert!(
        changes
            .items
            .iter()
            .any(|item| matches!(item.op, StreamChangeOp::Deleted))
    );
    let cache_changes = store.cache_changes(0).await.expect("cache changes");
    assert!(
        cache_changes
            .items
            .iter()
            .any(|item| matches!(item.op, CacheChangeOp::Deleted))
    );
}

#[tokio::test]
async fn backend_health_and_identity() {
    let store = store_with_limits(10, 10);
    store.health_check().await.expect("health");
    assert!(!store.is_durable());
    assert_eq!(store.backend_name(), "memory");
}

/// The same suite Raft runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_incarnation_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::incarnations::run_incarnation_contract(store).await;
}

/// The same suite Raft runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_cache_incarnation_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::cache_incarnations::run_cache_incarnation_contract(store).await;
}

/// The same suite Raft runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_resources_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::resources::run_resources_contract(store.clone()).await;
    crate::store::contract::resources::run_resources_race_contract(store, 200).await;
}

/// The same suite Raft runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_mount_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::mounts::run_mount_contract(store.clone()).await;
    crate::store::contract::mounts::run_mount_race_contract(store, 200).await;
}

/// The same suite Raft runs, at a page of two so every feed spans pages.
#[tokio::test]
async fn satisfies_the_change_feed_contract() {
    let store = std::sync::Arc::new(store_with_limits(2, 1000));
    crate::store::contract::change_feeds::run_change_feed_contract(store, 2).await;
}

/// A snapshot holds its rows while it reads `next_seq`. Otherwise a writer can
/// land between the two reads: its change is counted in `next_seq`, so the
/// consumer never polls for it, but its row is missing from the snapshot.
///
/// Deterministic: the test holds the change log, which parks the snapshot
/// between its two reads, and then plays a writer that wants the rows.
#[tokio::test]
async fn a_snapshot_never_counts_a_change_its_rows_do_not_show() {
    macro_rules! case {
        ($rows:ident, $changes:ident, $snapshot:ident, $key:expr, $row:expr, $change:expr) => {{
            let store = std::sync::Arc::new(store_with_limits(100, 1000));
            let mut changes = store.applied_state().$changes.write().await;
            let snapshot = tokio::spawn({
                let store = store.clone();
                async move { store.$snapshot().await }
            });
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            if let Ok(mut rows) = store.applied_state().$rows.try_write() {
                rows.insert($key, $row);
                changes.record($change);
            }
            drop(changes);
            let snapshot = snapshot.await.expect("join").expect("snapshot");
            assert_eq!(
                snapshot.items.len() as u64,
                snapshot.next_seq,
                "{}: next_seq counts a create the rows do not show",
                stringify!($snapshot),
            );
        }};
    }

    let tenant = Tenant {
        tenant_id: "t".to_string(),
        display_name: "t".to_string(),
    };
    case!(
        tenants,
        tenant_changes,
        tenant_snapshot,
        "t".to_string(),
        tenant.clone(),
        |seq| TenantChange {
            seq,
            op: TenantChangeOp::Created,
            tenant_id: "t".to_string(),
            tenant: Some(tenant.clone()),
        }
    );

    let namespace = Namespace {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        display_name: "ns".to_string(),
    };
    let namespace_key = NamespaceKey {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
    };
    case!(
        namespaces,
        namespace_changes,
        namespace_snapshot,
        namespace_key.clone(),
        namespace.clone(),
        |seq| NamespaceChange {
            seq,
            op: NamespaceChangeOp::Created,
            key: namespace_key.clone(),
            namespace: Some(namespace.clone()),
        }
    );

    let stream = Stream {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        stream: "s".to_string(),
        kind: StreamKind::Stream,
        shards: 1,
        replication_factor: 1,
        retention: RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: ConsistencyLevel::Leader,
        delivery: DeliveryGuarantee::AtMostOnce,
        durable: false,
        region: None,
        routing: Default::default(),
        incarnation: 0,
        mount: None,
    };
    let stream_key = StreamKey {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        stream: "s".to_string(),
    };
    case!(
        streams,
        stream_changes,
        stream_snapshot,
        stream_key.clone(),
        stream.clone(),
        |seq| StreamChange {
            seq,
            op: StreamChangeOp::Created,
            key: stream_key.clone(),
            stream: Some(stream.clone()),
            deleted_through: None,
        }
    );

    let cache = Cache {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        cache: "c".to_string(),
        display_name: "c".to_string(),
        shards: 1,
        replication_factor: 1,
        consistency: ConsistencyLevel::Leader,
        incarnation: 0,
    };
    let cache_key = CacheKey {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        cache: "c".to_string(),
    };
    case!(
        caches,
        cache_changes,
        cache_snapshot,
        cache_key.clone(),
        cache.clone(),
        |seq| CacheChange {
            seq,
            op: CacheChangeOp::Created,
            key: cache_key.clone(),
            cache: Some(cache.clone()),
            deleted_through: None,
        }
    );
}

/// A shard write holds the cache it read until it lands: a delete and
/// recreate of the cache that starts once the write has read it waits for
/// the write, so the new cache never gets an assignment naming the old one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_write_holds_its_cache_until_it_lands() {
    use crate::model::{
        Cache, CacheKey, ConsistencyLevel, ShardAssignment, ShardKey, ShardKind, ShardState,
    };
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::shards::seed(store.as_ref()).await;
    let feature = felix_common::fleet::CACHE_INCARNATIONS.name();
    for (i, id) in ["broker-x", "broker-y"].iter().enumerate() {
        store
            .register_node(crate::store::contract::nodes::with_features(
                crate::store::contract::nodes::node(id, 7500 + i as u16),
                &[feature],
            ))
            .await
            .expect("node");
    }
    store
        .finalize_fleet_feature(feature)
        .await
        .expect("finalize");
    let cache = |incarnation| Cache {
        tenant_id: "shard-t".to_string(),
        namespace: "shard-ns".to_string(),
        cache: "held".to_string(),
        display_name: "held".to_string(),
        shards: 1,
        replication_factor: 1,
        consistency: ConsistencyLevel::Leader,
        incarnation,
    };
    let key = CacheKey {
        tenant_id: "shard-t".to_string(),
        namespace: "shard-ns".to_string(),
        cache: "held".to_string(),
    };
    store.create_cache(cache(1)).await.expect("create");

    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (resume, resume_rx) = tokio::sync::oneshot::channel();
    *store
        .applied_state()
        .faults
        .shard_write_pause
        .lock()
        .expect("pause") = Some(super::ShardWritePause {
        reached,
        resume: resume_rx,
    });
    let shard = ShardKey {
        tenant_id: "shard-t".to_string(),
        namespace: "shard-ns".to_string(),
        stream: "held".to_string(),
        shard: 0,
        kind: ShardKind::Cache,
    };
    let assign = {
        let store = std::sync::Arc::clone(&store);
        let shard = shard.clone();
        tokio::spawn(async move {
            store
                .put_shard_assignment(ShardAssignment {
                    key: shard,
                    leader: "broker-x".to_string(),
                    replicas: Vec::new(),
                    generation: 0,
                    state: ShardState::Active,
                    successor: None,
                    joining: None,
                    move_started_at_millis: None,
                    move_reason: None,
                    incarnation: 0,
                    fence_storage_ids: Default::default(),
                    member_storage_ids: Default::default(),
                    learners: Default::default(),
                    pending_set: None,
                    previous_generation: None,
                    readmitted: Default::default(),
                    placed: None,
                    switch: None,
                    raft: Default::default(),
                })
                .await
                .expect("assign")
        })
    };
    reached_rx.await.expect("the write read the cache");
    let recreate = {
        let store = std::sync::Arc::clone(&store);
        tokio::spawn(async move {
            store.delete_cache(&key).await.expect("delete");
            crate::store::contract::shards::stop_deleted_groups(&store).await;
            store.create_cache(cache(2)).await.expect("create again");
            let _ = resume.send(());
        })
    };
    assign.await.expect("assign");
    recreate.await.expect("recreate");

    let current = store
        .get_cache(&CacheKey {
            tenant_id: "shard-t".to_string(),
            namespace: "shard-ns".to_string(),
            cache: "held".to_string(),
        })
        .await
        .expect("cache")
        .incarnation;
    if let Ok(held) = store.get_shard_assignment(&shard).await {
        assert_eq!(
            held.incarnation, current,
            "an assignment of the new cache names the old one"
        );
    }
}

/// A store whose generation is the last it can issue refuses a write instead
/// of repeating that generation.
#[tokio::test]
async fn a_store_at_the_top_generation_refuses_to_issue() {
    use crate::store::contract::shards::{assignment, key, seed};
    let store = store_with_limits(100, 1000);
    seed(&store).await;
    store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("put");
    for top in [i64::MAX as u64, u64::MAX] {
        store
            .applied_state()
            .shards
            .write()
            .await
            .records
            .get_mut(&key(0))
            .expect("record")
            .generation = top;
        let refused = store.put_shard_assignment(assignment(0, "broker-x")).await;
        assert!(
            matches!(refused, Err(StoreError::Conflict(_))),
            "{refused:?}"
        );
        assert_eq!(
            store
                .get_shard_assignment(&key(0))
                .await
                .expect("get")
                .generation,
            top
        );
    }
}

/// A leader move keeps a shard's Raft target and copy ids, so it does not
/// cancel a membership change in flight. A write that changes the set drops
/// them, since the target named the old set.
#[tokio::test]
async fn a_leader_only_write_keeps_the_raft_target() {
    use crate::model::RaftTarget;
    use crate::store::contract::shards::{assignment, key, seed};
    let store = store_with_limits(100, 1000);
    seed(&store).await;
    let mut set = assignment(0, "broker-x");
    set.replicas = vec!["broker-y".to_string()];
    store.put_shard_assignment(set.clone()).await.expect("put");
    let ids: std::collections::BTreeMap<String, u64> =
        [("broker-x".to_string(), 3), ("broker-y".to_string(), 4)].into();
    let target = RaftTarget {
        counter: 5,
        members: ids.clone(),
    };
    {
        let mut shards = store.applied_state().shards.write().await;
        let record = shards.records.get_mut(&key(0)).expect("record");
        record.raft.set_copy_ids(ids.clone());
        record.raft.set_target(Some(target.clone()));
    }

    let mut moved = set.clone();
    moved.leader = "broker-y".to_string();
    moved.replicas = vec!["broker-x".to_string()];
    store.put_shard_assignment(moved).await.expect("move");
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.leader, "broker-y");
    assert_eq!(
        read.raft.target(),
        Some(&target),
        "the target and its counter stay"
    );
    assert_eq!(read.raft.copy_ids(), &ids);

    // A leader of the group reports, so its set may change (#2794).
    let mut report = crate::store::contract::raft_floors::entry(&read, 1, 1);
    report.voters = read.raft.target().map(|target| target.members.clone());
    store
        .record_raft_floors("broker-y", vec![report])
        .await
        .expect("floors");
    let mut shrunk = assignment(0, "broker-y");
    shrunk.replicas.clear();
    store.put_shard_assignment(shrunk).await.expect("shrink");
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.raft.target(), None, "a set change drops the target");
    assert!(read.raft.copy_ids().is_empty());
}

/// A reader that sees an import's restored shard records sees its
/// placement incarnation too: the feed stamps targets with the incarnation
/// read around the records, and restored records under the old one would
/// go out as newer than they are.
#[tokio::test]
async fn an_import_shows_its_records_only_with_its_incarnation() {
    let store = Arc::new(store_with_limits(100, 1000));
    let shared: &MetadataStore = store.as_ref();
    crate::store::contract::shards::on_streams_of_its_own(shared, async {
        let assignment = crate::store::contract::shards::assignment(0, "broker-x");
        let first = shared
            .put_shard_assignment(assignment.clone())
            .await
            .expect("assign");
        let mut backup = crate::store::export::export_state_from(store.as_ref())
            .await
            .expect("export");
        backup.placement_incarnation = 5;
        shared
            .put_shard_assignment(assignment)
            .await
            .expect("assign again");

        let (reached, reached_rx) = tokio::sync::oneshot::channel();
        let (resume, resume_rx) = tokio::sync::oneshot::channel();
        *store
            .applied_state()
            .faults
            .import_pause
            .lock()
            .expect("pause") = Some(ShardWritePause {
            reached,
            resume: resume_rx,
        });
        let importer = {
            let store = Arc::clone(&store);
            tokio::spawn(async move { store.applied_state().import_state(backup).await })
        };
        reached_rx.await.expect("import paused");
        let reader = {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                let snapshot = store.shard_assignment_snapshot().await.expect("snapshot");
                let incarnation = store.placement_incarnation().await.expect("read");
                (snapshot.items, incarnation)
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let _ = resume.send(());
        importer.await.expect("join").expect("import");
        let (items, incarnation) = reader.await.expect("join");
        let restored = items
            .iter()
            .any(|item| item.key == first.key && item.generation == first.generation);
        assert!(
            !restored || incarnation == 5,
            "restored records read under incarnation {incarnation}"
        );
    })
    .await;
}

/// A placement write at the floor's incarnation keeps it, and a floor a
/// caller passes is never stored. A switched shard takes no placement
/// write today, so the held floor is put on the record directly.
#[tokio::test]
async fn a_placement_write_keeps_the_floor_at_its_incarnation() {
    use crate::store::contract::shards::{assignment, seed};
    let store = store_with_limits(100, 1000);
    seed(&store).await;
    let first = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("assign");
    let held = crate::model::RaftFloor {
        incarnation: first.incarnation,
        offset_floor: 12,
        epoch: 0,
        index: 12,
        term: 2,
        next_offset: None,
    };
    store
        .applied_state()
        .shards
        .write()
        .await
        .records
        .get_mut(&first.key)
        .expect("record")
        .raft
        .set_floor(Some(held.clone()));

    let passed = crate::model::RaftFloor {
        index: 99,
        ..held.clone()
    };
    let next = store
        .put_shard_assignment(ShardAssignment {
            raft: RaftGroupRecord::default().with_floor(Some(passed)),
            ..assignment(0, "broker-y")
        })
        .await
        .expect("move");
    assert_eq!(next.raft.floor(), Some(&held));
    assert_eq!(
        store
            .get_shard_assignment(&first.key)
            .await
            .expect("read")
            .raft
            .floor(),
        Some(&held)
    );
}

/// A placement write at the list's incarnation keeps the epoch's ordered
/// targets, set change included, and a list a caller passes is never
/// stored. A switched shard takes no placement write today, so the held
/// list is put on the record directly.
#[tokio::test]
async fn a_placement_write_keeps_the_ordered_targets() {
    use crate::store::contract::shards::{assignment, seed};
    let store = store_with_limits(100, 1000);
    seed(&store).await;
    let first = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("assign");
    let mut held = first.clone();
    held.start_raft_ordered();
    held.raft.set_copy_ids([("broker-x".to_string(), 1)].into());
    assert_eq!(held.settle_raft_target(true), Ok(true));
    held.order_raft_target(true);
    let held = held.raft.ordered().expect("list");
    store
        .applied_state()
        .shards
        .write()
        .await
        .records
        .get_mut(&first.key)
        .expect("record")
        .raft
        .set_ordered(Some(held.clone()));

    let passed = crate::model::RaftOrdered {
        targets: Vec::new(),
        ..held.clone()
    };
    let next = store
        .put_shard_assignment(ShardAssignment {
            raft: RaftGroupRecord::default().with_ordered(Some(passed)),
            ..assignment(0, "broker-y")
        })
        .await
        .expect("move");
    assert_eq!(next.raft.target(), None, "a set change drops the target");
    assert_eq!(next.raft.ordered(), Some(held));
    assert_eq!(
        store
            .get_shard_assignment(&first.key)
            .await
            .expect("read")
            .raft
            .ordered(),
        Some(held)
    );
}

/// On a store of its own: other node contracts enable fleet features.
#[tokio::test]
async fn satisfies_the_declared_dead_contract() {
    let store = std::sync::Arc::new(store_with_limits(100, 1000));
    crate::store::contract::declared_dead::run_declared_dead_contract(store).await;
}

/// From level 47 a copy id is taken only from a copy at the shard's group
/// epoch (#2882); a report without one counts as epoch 0. Below the level
/// nothing is checked, as before it.
#[tokio::test]
async fn a_copy_id_from_another_group_epoch_is_refused() {
    let store = store_with_limits(100, 1000);
    let dyn_store: &MetadataStore = &store;
    crate::store::contract::shards::on_streams_of_its_own(dyn_store, async {
        let shard = crate::store::contract::raft_targets::switched(dyn_store).await;
        store
            .applied_state()
            .shards
            .write()
            .await
            .records
            .get_mut(&shard.key)
            .and_then(|record| record.placed.as_mut())
            .expect("placed")
            .epoch = 1;
        let process = store.get_node("broker-x").await.expect("node").status;
        let report = |epoch: Option<u64>, epochs: bool| {
            store.applied_state().apply_record_raft_copy_id(
                &shard.key,
                "broker-x",
                process.registered_at_millis,
                process.incarnation,
                7,
                true,
                None,
                false,
                true,
                epoch,
                epochs,
                false,
                true,
            )
        };
        for stale in [None, Some(0), Some(2)] {
            assert!(
                matches!(report(stale, true).await, Err(StoreError::Conflict(_))),
                "{stale:?}"
            );
        }
        assert!(report(Some(1), true).await.expect("current epoch"));
        assert!(
            !report(None, false).await.expect("below the level"),
            "already held"
        );
    })
    .await;
}

/// The apply reads the replication factor and the dead declarations from
/// the store, not from the request: a stream whose factor is no longer 1,
/// or a broker declared dead, takes no self re-form.
#[tokio::test]
async fn a_self_reform_reads_the_replication_factor_and_the_dead_from_the_store() {
    use crate::model::{DeclaredDead, ReformEpochStart};

    use crate::store::contract::{reform_epochs::alone_shard, shards};

    let store = std::sync::Arc::new(store_with_engine(100, 1000, "raft"));
    shards::seed(store.as_ref()).await;
    let shard = alone_shard(store.as_ref()).await;
    let plan = ReformEpochStart {
        incarnation: shard.incarnation,
        expected_epoch: 0,
        planned_floor: None,
        base: crate::model::RaftEpochBase {
            base_last: None,
            first_index: 10,
            first_offset: None,
            lost_end: None,
        },
        voters: [("broker-x".to_string(), 41)].into(),
        dead: Default::default(),
        starts: Default::default(),
    };
    let refused = |why: &'static str| {
        let (store, shard, plan) = (store.clone(), shard.clone(), plan.clone());
        async move {
            let err = store
                .start_alone_epoch(&shard.key, "broker-x", plan)
                .await
                .expect_err("refused");
            assert!(
                matches!(&err, StoreError::Conflict(message) if message.contains(why)),
                "{err:?}"
            );
            assert_eq!(
                store.get_shard_assignment(&shard.key).await.expect("shard"),
                shard
            );
        }
    };

    let key = crate::model::StreamKey {
        tenant_id: shard.key.tenant_id.clone(),
        namespace: shard.key.namespace.clone(),
        stream: shard.key.stream.clone(),
    };
    store
        .applied_state()
        .streams
        .write()
        .await
        .get_mut(&key)
        .expect("stream")
        .replication_factor = 3;
    refused("replication factor").await;
    store
        .applied_state()
        .streams
        .write()
        .await
        .get_mut(&key)
        .expect("stream")
        .replication_factor = 1;

    store
        .applied_state()
        .nodes
        .write()
        .await
        .dead
        .insert(DeclaredDead {
            node_id: "broker-x".to_string(),
            storage_id: "00".repeat(16),
        });
    refused("declared dead").await;
    store.applied_state().nodes.write().await.dead.clear();

    store
        .start_alone_epoch(&shard.key, "broker-x", plan)
        .await
        .expect("alone and live");
}

/// Serving alone, the record of used `jti` values dies with the process, so
/// a token issued before this store existed is refused: it may have been
/// used against the store that came before. A Raft apply never reads the
/// start time; its record survives restarts in the log and snapshot.
#[tokio::test]
async fn a_lone_store_refuses_a_single_use_token_older_than_itself() {
    use crate::auth::jti::JtiClaim;
    let store = store_with_limits(100, 1_000);
    let now = chrono::Utc::now().timestamp();
    let claim = |jti: &'static str, issued_at: i64| {
        let store = &store;
        async move {
            store
                .claim_jti("i", jti, issued_at, now + 60, now)
                .await
                .expect("claim")
        }
    };
    assert_eq!(
        claim("old", store.applied_state().started_at - 1).await,
        JtiClaim::Replayed
    );
    assert_eq!(
        claim("new", store.applied_state().started_at).await,
        JtiClaim::Claimed
    );
    assert_eq!(
        claim("new", store.applied_state().started_at).await,
        JtiClaim::Replayed
    );
    // The apply path ignores the start time.
    assert_eq!(
        store
            .applied_state()
            .apply_claim_jti("i", "old", now + 60, now)
            .await,
        JtiClaim::Claimed
    );
}

/// A broker rolled back after `raft_reform_offsets` was finalized is refused
/// at registration, which leaves its old record, with the feature, in place.
/// It still answers surveys, and its build starts an epoch from the first
/// index. The plan reads the feature from each answer, so one answer
/// without it plans no offset bounds (#3817).
#[tokio::test]
async fn a_re_form_plans_offsets_from_the_answers_not_the_node_records() {
    use crate::model::RaftFloor;

    use crate::store::contract::nodes::{node, with_features};
    use crate::store::reform::tests::{LOG, answer, copy, shard};
    use crate::store::reform::{ReformReply, ReformRequest, ReformScope};

    let offsets = felix_common::fleet::RAFT_REFORM_OFFSETS.name();
    let baseline: Vec<&str> = felix_common::fleet::BASELINE
        .iter()
        .map(|feature| feature.name())
        .collect();
    let plan_with = |without: &'static [&'static str]| {
        let baseline = baseline.clone();
        async move {
            let store = store_with_engine(100, 1000, "raft");
            for (i, id) in ["a", "b", "c"].into_iter().enumerate() {
                store
                    .register_node(with_features(node(id, 7600 + i as u16), &baseline))
                    .await
                    .expect("node");
            }
            store
                .finalize_fleet_feature(offsets)
                .await
                .expect("finalize");
            // The leader reported offsets up to 900 committed, far past the
            // index, so offset bounds move the first offset.
            let mut shard = shard();
            shard.raft.set_floor(Some(RaftFloor {
                incarnation: 3,
                offset_floor: 4,
                epoch: 0,
                index: 4,
                term: 2,
                next_offset: Some(900),
            }));
            store
                .applied_state()
                .shards
                .write()
                .await
                .records
                .insert(shard.key.clone(), shard);
            let created = store
                .reform(ReformRequest::Create {
                    scope: ReformScope::Cluster,
                    restore: None,
                })
                .await
                .expect("create");
            let ReformReply::Created { plan_id } = created else {
                panic!("{created:?}");
            };
            for _ in 0..8 {
                for id in ["a", "b", "c"] {
                    let ReformReply::Surveys { surveys } = store
                        .reform(ReformRequest::Surveys {
                            node_id: id.to_string(),
                        })
                        .await
                        .expect("surveys")
                    else {
                        panic!("surveys");
                    };
                    let answers = surveys
                        .iter()
                        .map(|survey| {
                            let mut answer = serde_json::to_value(answer(
                                survey,
                                copy(&LOG, Some(4), Some(2), &survey.probes),
                            ))
                            .expect("json");
                            if !without.contains(&id) {
                                answer["features"] = serde_json::json!([offsets]);
                            }
                            serde_json::from_value(answer).expect("answer")
                        })
                        .collect();
                    store
                        .reform(ReformRequest::Reports {
                            node_id: id.to_string(),
                            answers,
                        })
                        .await
                        .expect("reports");
                }
            }
            let ReformReply::Plan { plan: Some(plan) } = store
                .reform(ReformRequest::View { plan_id })
                .await
                .expect("view")
            else {
                panic!("no plan");
            };
            let shard = &plan.shards[0];
            assert_eq!(shard.state, "reform", "{shard:?}");
            let plan = shard.plan.clone().expect("plan");
            (plan.first_index, plan.first_offset)
        }
    };
    assert_eq!(plan_with(&[]).await, (5, Some(900)), "every answer has it");
    assert_eq!(
        plan_with(&["c"]).await,
        (5, Some(5)),
        "c's answer lacks it, though its record has it"
    );
}

/// **The request path reads the batch gate again.** A plan made before the
/// fleet finalized `raft_batch_entries` (a control plane leader that had not
/// applied it) must block, not settle by index, once any request sees it.
#[tokio::test]
async fn a_request_after_the_batch_finalize_blocks_an_index_plan() {
    use crate::store::contract::nodes::{node, with_features};
    use crate::store::reform::tests::{LOG, answer, copy, shard};
    use crate::store::reform::{ReformReply, ReformRequest, ReformScope};

    let batches = felix_common::fleet::RAFT_BATCH_ENTRIES.name();
    let mut features: Vec<&str> = felix_common::fleet::BASELINE
        .iter()
        .map(|feature| feature.name())
        .collect();
    features.push(batches);
    let store = store_with_limits(100, 1000).with_shard_engine("raft");
    for (i, id) in ["a", "b", "c"].into_iter().enumerate() {
        store
            .register_node(with_features(node(id, 7600 + i as u16), &features))
            .await
            .expect("node");
    }
    let offsets = felix_common::fleet::RAFT_REFORM_OFFSETS.name();
    store
        .finalize_fleet_feature(offsets)
        .await
        .expect("finalize offsets");
    let shard = shard();
    store
        .applied_state()
        .shards
        .write()
        .await
        .records
        .insert(shard.key.clone(), shard);
    let ReformReply::Created { plan_id } = store
        .reform(ReformRequest::Create {
            scope: ReformScope::Cluster,
            restore: None,
        })
        .await
        .expect("create")
    else {
        panic!("not created");
    };
    store
        .finalize_fleet_feature(batches)
        .await
        .expect("finalize batches");
    for _ in 0..8 {
        for id in ["a", "b", "c"] {
            let ReformReply::Surveys { surveys } = store
                .reform(ReformRequest::Surveys {
                    node_id: id.to_string(),
                })
                .await
                .expect("surveys")
            else {
                panic!("surveys");
            };
            let answers = surveys
                .iter()
                .map(|survey| {
                    let mut answer = serde_json::to_value(answer(
                        survey,
                        copy(&LOG, Some(4), Some(2), &survey.probes),
                    ))
                    .expect("json");
                    // c has not got raft_reform_offsets.
                    if id != "c" {
                        answer["features"] = serde_json::json!([offsets]);
                    }
                    serde_json::from_value(answer).expect("answer")
                })
                .collect();
            store
                .reform(ReformRequest::Reports {
                    node_id: id.to_string(),
                    answers,
                })
                .await
                .expect("reports");
        }
    }
    let ReformReply::Plan { plan: Some(plan) } = store
        .reform(ReformRequest::View { plan_id })
        .await
        .expect("view")
    else {
        panic!("no plan");
    };
    let shard = &plan.shards[0];
    assert_eq!(shard.state, "blocked", "{shard:?}");
}

/// An import raises the key counter only once the keys it brings are in
/// place: a key answer reads the counter, then the keys, so a counter raised
/// first would date old keys at the new seq, and a broker's census taken
/// from them would pass the census fences.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_import_raises_the_key_counter_after_its_keys() {
    let store = Arc::new(InMemoryStore::new(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    }));
    let mut state = store.export_state().await;
    state.tenant_keys_seq = 9;
    let held = store.tenant_encryption_keys.read().await;
    let import = tokio::spawn({
        let store = Arc::clone(&store);
        async move { store.import_state(state).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(
        store.tenant_key_counter.read().await.seq,
        0,
        "the counter moved while the keys were not yet imported"
    );
    drop(held);
    import.await.expect("join").expect("import");
    assert_eq!(store.tenant_key_counter.read().await.seq, 9);
}

/// A Raft member catching up from a snapshot serves feeds while it imports.
/// A stream shown before its tenant's key would be answered as a plaintext
/// tenant's, so the keys go in first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_import_shows_no_stream_before_the_tenant_keys() {
    let (source, _) = crate::test_support::one_shard_cluster().await;
    let state = source.applied_state().export_state().await;
    let store = Arc::new(InMemoryStore::new(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    }));
    let held = store.tenant_encryption_keys.read().await;
    let import = tokio::spawn({
        let store = Arc::clone(&store);
        async move { store.import_state(state).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        store.streams.read().await.is_empty(),
        "a stream was shown before the tenant keys were imported"
    );
    drop(held);
    import.await.expect("join").expect("import");
    assert_eq!(store.streams.read().await.len(), 1);
}

/// A store with a `Leader` stream `orders` and cache `primary`.
async fn with_leader_resources() -> MetadataStore {
    let store = store_with_limits(100, 1000);
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "t1".to_string(),
        })
        .await
        .expect("tenant");
    store
        .create_namespace(Namespace {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            display_name: "default".to_string(),
        })
        .await
        .expect("namespace");
    store
        .create_stream(Stream {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            stream: "orders".to_string(),
            kind: StreamKind::Stream,
            shards: 1,
            replication_factor: 1,
            retention: RetentionPolicy {
                max_age_seconds: None,
                max_size_bytes: None,
            },
            consistency: ConsistencyLevel::Leader,
            delivery: DeliveryGuarantee::AtLeastOnce,
            durable: true,
            region: None,
            routing: Default::default(),
            incarnation: 0,
            mount: None,
        })
        .await
        .expect("stream");
    store
        .create_cache(Cache {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            cache: "primary".to_string(),
            display_name: "Primary".to_string(),
            shards: 1,
            replication_factor: 1,
            consistency: ConsistencyLevel::Leader,
            incarnation: 0,
        })
        .await
        .expect("cache");
    store
}

#[tokio::test]
async fn a_patch_without_consistency_leaves_it_alone() {
    let store = with_leader_resources().await;
    let stream_key = StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "default".to_string(),
        stream: "orders".to_string(),
    };
    let patch = serde_json::from_value(serde_json::json!({
        "retention": {"max_age_seconds": 60}
    }))
    .expect("patch");
    let stream = store
        .patch_stream(&stream_key, patch)
        .await
        .expect("patch stream");
    assert_eq!(stream.consistency, ConsistencyLevel::Leader);

    let cache_key = CacheKey {
        tenant_id: "t1".to_string(),
        namespace: "default".to_string(),
        cache: "primary".to_string(),
    };
    let patch =
        serde_json::from_value(serde_json::json!({"display_name": "Other"})).expect("patch");
    let cache = store
        .patch_cache(&cache_key, patch)
        .await
        .expect("patch cache");
    assert_eq!(cache.consistency, ConsistencyLevel::Leader);
}

#[tokio::test]
async fn a_snapshot_without_cache_consistency_restores_it_as_leader() {
    let store = with_leader_resources().await;
    let exported = crate::store::export::export_state_from(&store)
        .await
        .expect("export");
    let mut snapshot = serde_json::to_value(exported).expect("serialize");
    for entry in snapshot["caches"].as_array_mut().expect("caches") {
        entry[1]
            .as_object_mut()
            .expect("cache")
            .remove("consistency")
            .expect("the field was there");
    }
    let restored = store_with_limits(100, 1000);
    restored
        .import_state(
            serde_json::from_value(snapshot).expect("decode snapshot"),
            false,
        )
        .await
        .expect("import");
    let cache = restored
        .get_cache(&CacheKey {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            cache: "primary".to_string(),
        })
        .await
        .expect("cache");
    assert_eq!(cache.consistency, ConsistencyLevel::Leader);
}
