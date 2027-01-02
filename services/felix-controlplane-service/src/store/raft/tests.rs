//! The Raft backend against the same contracts every other backend passes.
//!
//! A single-member group needs no network, so these run as plain unit tests:
//! the node elects itself, and every write still travels the full path —
//! encode, propose, commit, apply, decode — that a three-member group uses.
use crate::store::MetadataStore;
use std::collections::BTreeMap;
use std::time::Duration;

use super::*;
use crate::auth::refresh_token::RefreshToken;
use crate::model::{Cache, CacheKey, ShardAssignment, ShardKey, Stream, StreamKey, Tenant};
use crate::raft::{AppStateMachine, RaftHandle, RaftSettings};
use crate::store::{AssignmentWrite, StoreConfig, StoreError};

/// A formed single-member group with its identity in place, so stream and
/// cache creates go through. Set on the applied state rather than through the
/// log: a level-32 entry would hold back the older members many tests add.
pub(super) async fn single_node_store(dir: &std::path::Path) -> Arc<MetadataStore> {
    let store = unrecorded_store(dir).await;
    store
        .member()
        .local()
        .expect("caught up")
        .apply_record_identity(crate::store::identity::ClusterIdentity::generate("hybrid"))
        .await;
    store
}

/// A formed single-member group with no identity recorded yet.
async fn unrecorded_store(dir: &std::path::Path) -> Arc<MetadataStore> {
    let inner = Arc::new(InMemoryStore::new(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    }));
    let machine = Arc::new(MetadataStateMachine::new(inner));
    let mut settings = RaftSettings::new(
        1,
        dir.into(),
        crate::raft::PeerSecurity {
            cluster_id: "test-cluster".to_string(),
            token: Some("0123456789abcdef0123456789abcdef".to_string()),
            previous_token: None,
            next_token: None,
            tls: None,
        },
    );
    settings.heartbeat_interval = Duration::from_millis(50);
    settings.election_timeout = (Duration::from_millis(150), Duration::from_millis(300));
    let handle = RaftHandle::start(settings, Arc::clone(&machine) as Arc<dyn AppStateMachine>)
        .await
        .expect("start raft");
    handle
        .initialize(BTreeMap::from([(1, "127.0.0.1:0".to_string())]))
        .await
        .expect("initialize single-member group");
    // A single member elects itself; writes block until then, so wait here
    // rather than in every contract step. The leader's blank entry must also
    // be applied: membership changes are refused until it commits.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while handle.status().leader.is_none() || handle.status().last_applied_index.is_none() {
        assert!(std::time::Instant::now() < deadline, "no committed leader");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Arc::new(MetadataStore::raft(handle, machine))
}

/// The same suite memory runs: the Raft backend is a second implementation
/// of the same contract, not a new contract.
#[tokio::test]
async fn satisfies_the_node_store_contract() {
    // A store per case: see `run_node_contract`. The directories live as
    // long as the test.
    let dirs = std::sync::Mutex::new(Vec::new());
    let fresh = || async {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = single_node_store(dir.path()).await;
        // Begin judging heartbeats, as a leader that has run a while has.
        store.expire_stale_nodes(0).await.expect("judge");
        dirs.lock().expect("dirs").push(dir);
        store
    };
    crate::store::contract::nodes::run_node_contract(fresh).await;
    crate::store::contract::nodes::run_node_concurrency_contract(fresh).await;
    crate::store::contract::nodes::run_fleet_contract(fresh).await;
    crate::store::contract::root_sequences::run_root_sequence_contract(fresh().await).await;
}

/// On a store of its own: the fleet contract leaves a feature enabled that
/// its brokers would have to carry.
#[tokio::test]
async fn satisfies_the_placement_ack_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::placement_acks::run_placement_ack_contract(store).await;
}

/// On a store of its own: the last case leaves the incarnation raised.
#[tokio::test]
async fn satisfies_the_raft_target_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::raft_targets::run_raft_target_contract(store).await;
}

/// The engine is read from the recorded identity, never the config.
#[tokio::test]
async fn satisfies_the_raft_native_target_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    store
        .member()
        .local()
        .expect("caught up")
        .apply_record_identity(crate::store::identity::ClusterIdentity::generate("raft"))
        .await;
    crate::store::contract::raft_targets::run_raft_native_target_contract(store).await;
}

/// The engine is read from the recorded identity, never the config.
#[tokio::test]
async fn satisfies_the_reform_epoch_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    store
        .member()
        .local()
        .expect("caught up")
        .apply_record_identity(crate::store::identity::ClusterIdentity::generate("raft"))
        .await;
    crate::store::contract::reform_epochs::run_reform_epoch_contract(store).await;
}

#[tokio::test]
async fn satisfies_the_abandon_epoch_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    store
        .member()
        .local()
        .expect("caught up")
        .apply_record_identity(crate::store::identity::ClusterIdentity::generate("raft"))
        .await;
    crate::store::contract::abandon_epochs::run_abandon_epoch_contract(store).await;
}

#[tokio::test]
async fn satisfies_the_raft_floor_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::raft_floors::run_raft_floor_contract(store).await;
}

#[tokio::test]
async fn satisfies_the_shard_store_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::shards::run_shard_contract(store.clone()).await;
    crate::store::contract::shards::run_shard_concurrency_contract(store.clone()).await;
    crate::store::contract::shards::run_node_delete_race_contract(store, 20).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_signing_key_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::signing_keys::run_signing_key_contract(store).await;
}

#[tokio::test]
async fn satisfies_the_encryption_key_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::encryption_keys::run_encryption_key_contract(&store).await;
}

#[tokio::test]
async fn satisfies_the_key_census_contract() {
    use crate::store::contract::key_census;
    for run in 0..5 {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = single_node_store(dir.path()).await;
        match run {
            0 => key_census::run_key_census_contract(&store).await,
            1 => key_census::run_key_retirement_contract(&store).await,
            2 => key_census::run_key_retire_contract(&store).await,
            3 => key_census::run_key_retire_cap_contract(&store).await,
            _ => key_census::run_key_import_contract(&store).await,
        }
    }
}

/// A member below level 65 would drop the command, and its copy of the
/// store would have no keys for a tenant every other member encrypts.
#[tokio::test]
async fn an_encryption_key_waits_for_every_member() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, _version) = store_with_member_at(dir.path(), 63).await;
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "enc".to_string(),
            display_name: "Enc".to_string(),
        })
        .await
        .expect("tenant");
    let applied = || store.member().handle.status().last_applied_index;
    let before = applied();
    let refused = store
        .add_tenant_encryption_key(
            "enc",
            crate::model::TenantEncryptionKey {
                superseded_seq: 0,
                kid: "k".to_string(),
                sealed: "s".to_string(),
                created_at_secs: 1,
            },
        )
        .await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 65")),
        "{refused:?}"
    );
    assert_eq!(applied(), before, "the refused key reached the log");
}

/// A member below level 66 would drop the reseal and keep a sealed form
/// that brokers holding only the new root cannot open.
#[tokio::test]
async fn a_reseal_waits_for_every_member() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, _version) = store_with_member_at(dir.path(), 65).await;
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "enc".to_string(),
            display_name: "Enc".to_string(),
        })
        .await
        .expect("tenant");
    store
        .add_tenant_encryption_key(
            "enc",
            crate::model::TenantEncryptionKey {
                superseded_seq: 0,
                kid: "k".to_string(),
                sealed: "s".to_string(),
                created_at_secs: 1,
            },
        )
        .await
        .expect("level 65 adds");
    let applied = || store.member().handle.status().last_applied_index;
    let before = applied();
    let refused = store
        .reseal_tenant_encryption_key("enc", "k", "t".to_string())
        .await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 66")),
        "{refused:?}"
    );
    assert_eq!(applied(), before, "the refused reseal reached the log");
}

/// Below level 67 a group keeps the older rules for every write the key
/// census changes, since a member at 66 would apply them the old way: no
/// counter, no census, a node with no storage id is not declared, a delete
/// needs no declaration, and only the registering node id is checked.
#[tokio::test]
async fn the_key_census_waits_for_every_member() {
    use crate::store::contract::nodes::node;
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, _version) = store_with_member_at(dir.path(), 66).await;
    let applied = || store.member().handle.status().last_applied_index;
    let before = applied();
    let refused = store.start_tenant_key_counter().await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 67")),
        "{refused:?}"
    );
    assert_eq!(applied(), before, "the refused start reached the log");

    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "enc".to_string(),
            display_name: "Enc".to_string(),
        })
        .await
        .expect("tenant");
    for kid in ["k1", "k2"] {
        store
            .add_tenant_encryption_key(
                "enc",
                crate::model::TenantEncryptionKey {
                    superseded_seq: 0,
                    kid: kid.to_string(),
                    sealed: "s".to_string(),
                    created_at_secs: 1,
                },
            )
            .await
            .expect("add");
    }
    let keys = store.get_tenant_encryption_keys("enc").await.expect("keys");
    assert!(keys.keys.iter().all(|key| key.superseded_seq == 0));
    assert_eq!(store.tenant_keys_seq().await.expect("seq"), 0);

    let mut on_disk = node("old-a", 7801);
    on_disk.status.storage_id = Some("a".repeat(32));
    let registered = store.register_node(on_disk).await.expect("register");
    let census = crate::model::TenantKeyCensus {
        incarnation: registered.status.incarnation,
        registered_at_millis: registered.status.registered_at_millis,
        storage_id: registered.status.storage_id.clone(),
        keys_seq: 0,
        complete: true,
        older: Vec::new(),
        unsure_tenants: Vec::new(),
        behind: Vec::new(),
    };
    let before = applied();
    let refused = store.record_tenant_key_census("old-a", census).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 67")),
        "{refused:?}"
    );
    assert_eq!(applied(), before, "the refused census reached the log");

    store
        .set_node_lifecycle("old-a", crate::model::NodeLifecycle::Down)
        .await
        .expect("down");
    store.declare_node_dead("old-a").await.expect("declare");
    let mut moved = node("old-b", 7802);
    moved.status.storage_id = Some("a".repeat(32));
    store
        .register_node(moved)
        .await
        .expect("a dead disk under another node id, as level 66 allows");

    store
        .register_node(node("old-c", 7803))
        .await
        .expect("register");
    store
        .set_node_lifecycle("old-c", crate::model::NodeLifecycle::Down)
        .await
        .expect("down");
    assert!(matches!(
        store.declare_node_dead("old-c").await,
        Err(StoreError::Conflict(_))
    ));
    store
        .delete_node("old-c")
        .await
        .expect("a delete with no declaration, as level 66 allows");
}

/// A member at level 67 cannot decode a retire and would keep the sealed
/// version the others removed, so the retire is refused before the log
/// and the read check names the level.
#[tokio::test]
async fn a_key_retire_waits_for_every_member() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, _version) = store_with_member_at(dir.path(), 67).await;
    store.start_tenant_key_counter().await.expect("start");
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "enc".to_string(),
            display_name: "Enc".to_string(),
        })
        .await
        .expect("tenant");
    for kid in ["k1", "k2"] {
        store
            .add_tenant_encryption_key(
                "enc",
                crate::model::TenantEncryptionKey {
                    superseded_seq: 0,
                    kid: kid.to_string(),
                    sealed: "s".to_string(),
                    created_at_secs: 1,
                },
            )
            .await
            .expect("add");
    }
    let check = store
        .tenant_key_retirement("enc", "k1")
        .await
        .expect("check");
    assert!(
        check
            .blocking
            .iter()
            .any(|block| block.reason == crate::model::RetireBlockReason::MetadataLevel),
        "{check:?}"
    );
    let applied = || store.member().handle.status().last_applied_index;
    let before = applied();
    let refused = store.retire_tenant_encryption_key("enc", "k1", 1).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 68")),
        "{refused:?}"
    );
    assert_eq!(applied(), before, "the refused retire reached the log");
    let keys = store.get_tenant_encryption_keys("enc").await.expect("keys");
    assert_eq!(keys.keys.len(), 2);
    assert!(keys.retired.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_incarnation_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::incarnations::run_incarnation_contract(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_cache_incarnation_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::cache_incarnations::run_cache_incarnation_contract(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_resources_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::resources::run_resources_contract(store.clone()).await;
    crate::store::contract::resources::run_resources_race_contract(store, 20).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_mount_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::mounts::run_mount_contract(store.clone()).await;
    crate::store::contract::mounts::run_mount_race_contract(store, 20).await;
}

#[tokio::test]
async fn satisfies_the_rbac_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::rbac::run_rbac_contract(store).await;
}

/// Pages are read from the local replica, with the leader's heartbeats
/// overlaid on nodes.
#[tokio::test]
async fn satisfies_the_pagination_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::pagination::run_pagination_contract(store).await;
}

#[tokio::test]
async fn satisfies_the_placement_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::placement::run_placement_contract(store.clone(), store).await;
}

/// The lease expires as it does on the other backends, even though its
/// renewals are the leader's soft state.
#[tokio::test]
async fn satisfies_the_expiring_lease_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::placement::run_expiring_lease_contract(store.clone(), store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_refresh_token_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::refresh_tokens::run_refresh_contract(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfies_the_revocation_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::revocations::run_revocation_contract(store).await;
}

/// A snapshot carries the token and holder, so a replica restored from one
/// decides a fenced write exactly as the replicas that applied the log did.
#[tokio::test]
async fn a_snapshot_carries_the_placement_token() {
    let source = MetadataStore::in_memory(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    });
    let lease = source.applied_state().take_placement_lease("leader").await;
    let restored = MetadataStore::in_memory(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    });
    restored
        .import_state(source.applied_state().export_state().await, false)
        .await
        .expect("import");
    assert_eq!(
        restored.placement_token().await.expect("token"),
        lease.token
    );
    assert_eq!(
        restored.applied_state().placement_holder().await.as_deref(),
        Some("leader")
    );
}

/// Writes travel the log; reads come from applied state — so a write
/// through the trait must be immediately visible to a read through the
/// trait on the same instance (the proposal only returns after apply).
#[tokio::test]
async fn a_write_is_readable_once_acknowledged() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;

    let created = store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("create");
    assert_eq!(created.tenant_id, "t1");

    let listed = store.list_tenants().await.expect("list");
    assert_eq!(listed.len(), 1);

    let conflict = store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Again".to_string(),
        })
        .await;
    assert!(
        matches!(conflict, Err(StoreError::Conflict(_))),
        "store errors survive the encode/decode round trip"
    );
}

/// `ensure` proposes install-if-absent, so racing it against itself — or
/// against an already-committed rotation — never clobbers keys.
#[tokio::test]
async fn ensure_signing_keys_never_overwrites() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("create");

    let first = store
        .ensure_signing_key_current("t1")
        .await
        .expect("ensure");
    let second = store
        .ensure_signing_key_current("t1")
        .await
        .expect("ensure");
    assert_eq!(
        first.current.kid, second.current.kid,
        "a second ensure returns the keys the first installed"
    );
}

/// A peer that answers `standing`, reporting `version` — or, at 0,
/// nothing, as a build from before metadata versions does. It accepts every
/// append so the leader has nothing to retry.
/// A [`stub_member`] level that makes it answer no probe.
pub(super) const SILENT: u16 = u16::MAX;

pub(super) async fn stub_member(version: Arc<std::sync::atomic::AtomicU16>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let app = axum::Router::new()
        .route(
            &crate::raft::peer_route("append-entries"),
            axum::routing::post(|| async { axum::Json(serde_json::json!({ "Ok": "Success" })) }),
        )
        .route(
            &crate::raft::peer_route("standing"),
            axum::routing::get(move || {
                let version = version.load(std::sync::atomic::Ordering::SeqCst);
                async move {
                    // `SILENT` stands for a member that does not answer.
                    if version == SILENT {
                        return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE);
                    }
                    Ok(axum::Json(if version == 0 {
                        serde_json::json!({ "last_log_index": null })
                    } else {
                        serde_json::json!({ "last_log_index": null, "version": version })
                    }))
                }
            }),
        );
    tokio::spawn(async move { axum::serve(listener, app).await });
    addr
}

/// With a member that has never answered, the leader declines its other
/// soft state, but still judges the lease: a second holder is refused while
/// the first one's lease runs, and a release still hands it over at once.
#[tokio::test]
async fn the_lease_is_judged_by_the_leader_below_the_soft_state_level() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    let addr = stub_member(Arc::new(std::sync::atomic::AtomicU16::new(SILENT))).await;
    store
        .member()
        .handle
        .add_learner_without_waiting(2, addr)
        .await
        .expect("add silent member");

    let first = store
        .acquire_placement_lease("instance-a", 60_000)
        .await
        .expect("acquire")
        .expect("granted");
    assert!(first.taken);
    let second = store
        .acquire_placement_lease("instance-b", 60_000)
        .await
        .expect("acquire");
    assert!(
        second.is_none(),
        "a second holder took the lease while the first one's ran: {second:?}"
    );

    store
        .release_placement_lease("instance-a")
        .await
        .expect("release");
    // Declined soft state, which must not lose the release.
    let now = store.now_millis().await.expect("now");
    store.expire_stale_nodes(now).await.expect("sweep");
    let after = store
        .acquire_placement_lease("instance-b", 60_000)
        .await
        .expect("acquire")
        .expect("granted after the release");
    assert!(after.taken);
    assert!(after.token > first.token);
}

/// A learner that answers every append with an error is retried with a
/// backoff, not in a loop: a dead member must not cost the leader a busy
/// stream of failed RPCs.
#[tokio::test]
async fn a_failing_learner_is_not_retried_in_a_loop() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    let appends = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let counted = Arc::clone(&appends);
    let app = axum::Router::new().route(
        &crate::raft::peer_route("append-entries"),
        axum::routing::post(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            async { axum::http::StatusCode::NOT_FOUND }
        }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await });
    store
        .member()
        .handle
        .add_learner_without_waiting(2, addr)
        .await
        .expect("add learner");

    tokio::time::sleep(Duration::from_secs(1)).await;
    let sent = appends.load(Ordering::SeqCst);
    assert!(sent > 0, "the leader never tried the learner");
    // About six with a 50 ms heartbeat; a loop without backoff sends
    // hundreds.
    assert!(
        sent < 50,
        "{sent} appends to a failing learner in one second"
    );
}

/// With a member that predates the newer commands, the leader proposes
/// none of them: rule removal is refused before it reaches the log, and
/// liveness stays on the log commands that member can apply. Once it
/// reports the level, rule removal goes through.
#[tokio::test]
async fn nothing_newer_than_the_oldest_member_is_proposed() {
    use crate::auth::rbac::policy_store::PolicyRule;
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    let applied = || store.member().handle.status().last_applied_index;
    let version = Arc::new(std::sync::atomic::AtomicU16::new(0));
    let addr = stub_member(Arc::clone(&version)).await;
    store
        .member()
        .handle
        .add_learner_without_waiting(2, addr)
        .await
        .expect("add old member");

    let mut quiet = crate::store::contract::nodes::node("broker-quiet", 7001);
    // Stale by any cutoff under the log's rules; soft state would instead
    // give it a full window from when the leader began judging.
    quiet.status.last_heartbeat_at_millis = 1;
    // Registered the way the old member can apply: without its features.
    quiet.status.features = ["x".to_string()].into();
    let (registered, fleet) = store.register_node_in_fleet(quiet).await.expect("register");
    assert!(registered.status.features.is_empty(), "{registered:?}");
    assert!(fleet.is_empty());
    assert!(
        store.finalize_fleet_feature("x").await.is_err(),
        "an old member cannot apply a finalize"
    );

    let policy = PolicyRule {
        subject: "role:reader".to_string(),
        object: "tenant:t1".to_string(),
        action: "stream.read".to_string(),
    };
    let before = applied();
    let refused = store.remove_rbac_policy("t1", policy.clone()).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version")),
        "a command the old member cannot apply was proposed: {refused:?}"
    );
    assert_eq!(applied(), before, "the refused command reached the log");

    let now = store.now_millis().await.expect("now");
    let expired = store
        .expire_stale_nodes(now.saturating_sub(60_000))
        .await
        .expect("sweep");
    assert_eq!(
        expired
            .iter()
            .map(|node| node.node_id.as_str())
            .collect::<Vec<_>>(),
        ["broker-quiet"],
        "expiry went through the leader's soft state (`ExpireNodes`)"
    );

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match store.remove_rbac_policy("t1", policy.clone()).await {
            Err(StoreError::NotFound(_)) => break,
            other => assert!(
                std::time::Instant::now() < deadline,
                "still refused after every member reported the level: {other:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // And now registration keeps them.
    let mut again = crate::store::contract::nodes::node("broker-quiet", 7001);
    again.status.features = ["x".to_string()].into();
    let (registered, fleet) = store
        .register_node_in_fleet(again)
        .await
        .expect("register again");
    assert!(registered.status.features.contains("x"), "{registered:?}");
    assert!(fleet.is_empty(), "supported, not yet enabled: {fleet:?}");
    let enabled = store.finalize_fleet_feature("x").await.expect("finalize");
    assert!(enabled.contains("x"), "{enabled:?}");
}

/// A group with one member behind, and a stream store to create into.
async fn store_with_member_at(
    dir: &std::path::Path,
    level: u16,
) -> (Arc<MetadataStore>, Arc<std::sync::atomic::AtomicU16>) {
    with_member_at(single_node_store(dir).await, level).await
}

/// [`store_with_member_at`] on a cluster that runs Raft shards.
async fn raft_store_with_member_at(
    dir: &std::path::Path,
    level: u16,
) -> (Arc<MetadataStore>, Arc<std::sync::atomic::AtomicU16>) {
    let store = unrecorded_store(dir).await;
    store
        .member()
        .local()
        .expect("caught up")
        .apply_record_identity(crate::store::identity::ClusterIdentity::generate("raft"))
        .await;
    with_member_at(store, level).await
}

async fn with_member_at(
    store: Arc<MetadataStore>,
    level: u16,
) -> (Arc<MetadataStore>, Arc<std::sync::atomic::AtomicU16>) {
    let version = Arc::new(std::sync::atomic::AtomicU16::new(level));
    let addr = stub_member(Arc::clone(&version)).await;
    store
        .member()
        .handle
        .add_learner_without_waiting(2, addr)
        .await
        .expect("add old member");
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "One".to_string(),
        })
        .await
        .expect("tenant");
    store
        .create_namespace(crate::model::Namespace {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            display_name: "Ns".to_string(),
        })
        .await
        .expect("namespace");
    (store, version)
}

fn routed_stream(name: &str, routing: crate::model::StreamRouting) -> Stream {
    Stream {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: name.to_string(),
        kind: crate::model::StreamKind::Stream,
        shards: 4,
        replication_factor: 1,
        retention: crate::model::RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: crate::model::ConsistencyLevel::Leader,
        delivery: crate::model::DeliveryGuarantee::AtLeastOnce,
        durable: false,
        region: None,
        routing,
        incarnation: 0,
        mount: None,
    }
}

/// A member before jump-hash routing would store a jump-hash stream as
/// modulo. So while one is in the group, the stream is refused before it
/// reaches the log, and so is finalizing the feature that makes it the
/// default; once every member has it, the routing is kept.
#[tokio::test]
async fn a_jump_hash_stream_waits_for_every_member() {
    use crate::model::StreamRouting;
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 2).await;
    let applied = || store.member().handle.status().last_applied_index;

    let before = applied();
    let refused = store
        .create_stream(routed_stream("jumpy", StreamRouting::JumpHash))
        .await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 3")),
        "a jump-hash stream was proposed past a member that would drop its routing: {refused:?}"
    );
    assert_eq!(applied(), before, "the refused stream reached the log");
    let refused = store
        .finalize_fleet_feature(felix_common::fleet::JUMP_HASH_ROUTING.name())
        .await;
    assert!(refused.is_err(), "{refused:?}");

    // Modulo is what the old member stores anyway.
    store
        .create_stream(routed_stream("plain", StreamRouting::Modulo))
        .await
        .expect("a modulo stream needs nothing new");

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let created = loop {
        match store
            .create_stream(routed_stream("jumpy", StreamRouting::JumpHash))
            .await
        {
            Ok(stream) => break stream,
            other => assert!(
                std::time::Instant::now() < deadline,
                "still refused after every member reported the level: {other:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(created.routing, StreamRouting::JumpHash);
    let key = crate::model::StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "jumpy".to_string(),
    };
    assert_eq!(
        store.get_stream(&key).await.expect("read back").routing,
        StreamRouting::JumpHash
    );
}

/// A member before level 10 would drop a stream's incarnation, so finalizing
/// the feature that gives one is refused until every member has it, and an
/// incarnated stream is refused before it reaches the log.
#[tokio::test]
async fn an_incarnated_stream_waits_for_every_member() {
    use crate::model::StreamRouting;
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 9).await;
    let refused = store
        .finalize_fleet_feature(felix_common::fleet::STREAM_INCARNATIONS.name())
        .await;
    assert!(refused.is_err(), "{refused:?}");
    let incarnated = Stream {
        incarnation: 7,
        ..routed_stream("again", StreamRouting::Modulo)
    };
    let refused = store.create_stream(incarnated.clone()).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 10")),
        "{refused:?}"
    );

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let created = loop {
        match store.create_stream(incarnated.clone()).await {
            Ok(stream) => break stream,
            other => assert!(
                std::time::Instant::now() < deadline,
                "still refused after every member reported the level: {other:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    // Not finalized yet, so the stream is at 0 whatever the command carried.
    assert_eq!(created.incarnation, 0);
    let key = crate::model::StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "again".to_string(),
    };
    store.delete_stream(&key).await.expect("delete");
    let feature = felix_common::fleet::STREAM_INCARNATIONS.name();
    store
        .register_node(crate::store::contract::nodes::with_features(
            crate::store::contract::nodes::node("broker-i", 7301),
            &[feature],
        ))
        .await
        .expect("report the feature");
    store
        .finalize_fleet_feature(feature)
        .await
        .expect("finalize");
    let created = store
        .create_stream(incarnated.clone())
        .await
        .expect("create");
    assert_eq!(created.incarnation, 7);
    assert_eq!(
        store.get_stream(&key).await.expect("read back").incarnation,
        7
    );
}

/// A new cluster finalizes nothing while a member runs an older release,
/// even one at every feature's own level: the follower features are safe only
/// once every control-plane member is upgraded. The finalize is retried in
/// the background, so it lands once the member reports this build's level,
/// even after every broker registered while it was held and one registered
/// again, which on its own makes the cluster no longer new.
#[tokio::test]
async fn a_held_new_cluster_finalize_is_retried_once_every_member_can() {
    let dir = tempfile::tempdir().expect("tempdir");
    let level = crate::store::raft::command::METADATA_VERSION - 1;
    let (store, version) = store_with_member_at(dir.path(), level).await;
    let all: Vec<&str> = felix_common::fleet::IMPLEMENTED
        .iter()
        .map(|feature| feature.name())
        .collect();
    let shared = Arc::clone(&store);
    let pending = Arc::new(crate::cluster::fleet::NewClusterFinalize::default());
    // What the registration handler does.
    let register = |id: &'static str, port: u16| {
        let (store, shared, pending, all) = (
            Arc::clone(&store),
            Arc::clone(&shared),
            Arc::clone(&pending),
            all.clone(),
        );
        async move {
            let never_placed = crate::cluster::fleet::never_placed(shared.as_ref()).await;
            let (_, enabled) = store
                .register_node_in_fleet(crate::store::contract::nodes::with_features(
                    crate::store::contract::nodes::node(id, port),
                    &all,
                ))
                .await
                .expect("register");
            crate::cluster::fleet::finalize_new_cluster(&shared, &pending, never_placed, enabled)
                .await
        }
    };
    for (id, port) in [("broker-a", 7401), ("broker-b", 7402), ("broker-c", 7403)] {
        let enabled = register(id, port).await;
        assert!(enabled.is_empty(), "{id}: {enabled:?}");
    }
    let enabled = register("broker-a", 7401).await;
    assert!(enabled.is_empty(), "registered again: {enabled:?}");

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let enabled = store.enabled_fleet_features().await.expect("enabled");
        // The election features finalize only once brokers offer `ELECTION`,
        // which these do not.
        if crate::cluster::fleet::NEW_CLUSTER
            .iter()
            .filter(|feature| felix_common::fleet::IMPLEMENTED.contains(feature))
            .all(|feature| enabled.contains(feature.name()))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "not finalized after every member reported the level: {enabled:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The retry gives up a while after the first held attempt, so a cluster
/// that has long held data is not finalized behind its operator's back.
#[tokio::test]
async fn a_held_new_cluster_finalize_gives_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    let level = crate::store::raft::command::METADATA_VERSION - 1;
    let (store, version) = store_with_member_at(dir.path(), level).await;
    let all: Vec<&str> = felix_common::fleet::IMPLEMENTED
        .iter()
        .map(|feature| feature.name())
        .collect();
    let shared = Arc::clone(&store);
    let pending = Arc::new(crate::cluster::fleet::NewClusterFinalize::giving_up_after(
        Duration::from_millis(1500),
    ));
    let (_, enabled) = store
        .register_node_in_fleet(crate::store::contract::nodes::with_features(
            crate::store::contract::nodes::node("broker-a", 7501),
            &all,
        ))
        .await
        .expect("register");
    let enabled =
        crate::cluster::fleet::finalize_new_cluster(&shared, &pending, Ok(true), enabled).await;
    assert!(enabled.is_empty(), "{enabled:?}");
    assert!(pending.retrying());

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while pending.retrying() {
        assert!(
            std::time::Instant::now() < deadline,
            "the retry never gave up"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    tokio::time::sleep(Duration::from_secs(5)).await;
    let enabled = store.enabled_fleet_features().await.expect("enabled");
    assert!(enabled.is_empty(), "finalized after giving up: {enabled:?}");
}

/// A member before level 18 records no deleted names and creates a deleted
/// name again, so while one is in the group every member does; once every
/// member has the level, a deleted name is refused until the finalize (#1447).
#[tokio::test]
async fn deleted_names_wait_for_every_member() {
    use crate::model::StreamKey;
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 17).await;
    let recreate = |name: &'static str| {
        let store = Arc::clone(&store);
        async move {
            store
                .create_stream(routed_stream(name, Default::default()))
                .await
                .expect("stream");
            store
                .delete_stream(&StreamKey {
                    tenant_id: "t1".to_string(),
                    namespace: "ns".to_string(),
                    stream: name.to_string(),
                })
                .await
                .expect("delete");
            store
                .create_stream(routed_stream(name, Default::default()))
                .await
        }
    };

    assert!(recreate("old").await.is_ok());
    assert!(store.member().machine.levels_used() < 18);

    version.store(18, std::sync::atomic::Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) < 18 {
        assert!(std::time::Instant::now() < deadline, "level never read");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let refused = recreate("new").await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("stream_incarnations")),
        "{refused:?}"
    );
    assert_eq!(store.member().machine.levels_used(), 18);
}

/// A member before level 17 starts an unincarnated shard at generation 0 and
/// writes no unassignment on a delete. While one is in the group, entries are
/// proposed that way on every member; once every member has the level, they
/// carry both (#1435).
#[tokio::test]
async fn shard_renewal_waits_for_every_member() {
    use crate::model::{ShardAssignment, ShardKey, ShardKind, StreamKey};
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 16).await;
    store
        .register_node(crate::store::contract::nodes::node("broker-x", 7101))
        .await
        .expect("register");
    let place = |name: &'static str| {
        let store = Arc::clone(&store);
        async move {
            store
                .create_stream(routed_stream(name, Default::default()))
                .await
                .expect("stream");
            let placed = store
                .put_shard_assignment(ShardAssignment {
                    key: ShardKey {
                        tenant_id: "t1".to_string(),
                        namespace: "ns".to_string(),
                        stream: name.to_string(),
                        shard: 0,
                        kind: ShardKind::Stream,
                    },
                    leader: "broker-x".to_string(),
                    replicas: Vec::new(),
                    generation: 0,
                    state: crate::model::ShardState::Active,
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
                .expect("assign");
            let since = store
                .shard_assignment_snapshot()
                .await
                .expect("snapshot")
                .next_seq;
            store
                .delete_stream(&StreamKey {
                    tenant_id: "t1".to_string(),
                    namespace: "ns".to_string(),
                    stream: name.to_string(),
                })
                .await
                .expect("delete");
            let unassigned = store
                .shard_assignment_changes(since)
                .await
                .expect("changes")
                .items
                .iter()
                .any(|change| change.assignment.is_none());
            (placed.generation, unassigned)
        }
    };

    assert_eq!(place("old").await, (0, false));
    assert!(store.member().machine.levels_used() < 17);

    // 17 itself: a member at a later level adds that level's flags.
    version.store(17, std::sync::atomic::Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) < 17 {
        assert!(std::time::Instant::now() < deadline, "level never read");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (generation, unassigned) = place("new").await;
    assert!(generation > 0, "the first generation is the change seq");
    assert!(unassigned, "the delete unassigns the shard");
    assert_eq!(store.member().machine.levels_used(), 17);
}

/// A member before level 10 leaves every shard of a deleted namespace or
/// tenant. While one is in the group, deletes are proposed that way on every
/// member; once every member has the level, they take them.
#[tokio::test]
async fn deletes_take_shard_state_only_once_every_member_does() {
    use crate::model::{NamespaceKey, ShardAssignment, ShardKey, ShardKind};
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 8).await;
    store
        .register_node(crate::store::contract::nodes::node("broker-x", 7101))
        .await
        .expect("register");
    let key = |namespace: &str, stream: &str| ShardKey {
        tenant_id: "t1".to_string(),
        namespace: namespace.to_string(),
        stream: stream.to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    };
    // A stream with its shard 0 assigned.
    let assigned = |namespace: &'static str, name: &'static str| {
        let store = Arc::clone(&store);
        async move {
            let mut stream = routed_stream(name, Default::default());
            stream.namespace = namespace.to_string();
            store.create_stream(stream).await.expect("stream");
            store
                .put_shard_assignment(ShardAssignment {
                    key: key(namespace, name),
                    leader: "broker-x".to_string(),
                    replicas: Vec::new(),
                    generation: 0,
                    state: crate::model::ShardState::Active,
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
                .expect("assign");
        }
    };
    let left = |namespace: &'static str, name: &'static str| {
        let store = Arc::clone(&store);
        async move {
            let target = key(namespace, name);
            let assignments = store.list_shard_assignments().await.expect("list");
            assignments.iter().any(|a| a.key == target)
        }
    };
    let delete_stream = |namespace: &str, name: &str| crate::model::StreamKey {
        tenant_id: "t1".to_string(),
        namespace: namespace.to_string(),
        stream: name.to_string(),
    };
    let doomed = |namespace: &str| {
        let store = Arc::clone(&store);
        let namespace = namespace.to_string();
        async move {
            store
                .create_namespace(crate::model::Namespace {
                    tenant_id: "t1".to_string(),
                    namespace: namespace.clone(),
                    display_name: "Doomed".to_string(),
                })
                .await
                .expect("namespace");
        }
    };

    assert!(!store.member().deletes_take_shards().await);
    assigned("ns", "old-single").await;
    store
        .delete_stream(&delete_stream("ns", "old-single"))
        .await
        .expect("delete");
    assert!(!left("ns", "old-single").await);
    doomed("old-ns").await;
    assigned("old-ns", "cascaded").await;
    store
        .delete_namespace(&NamespaceKey {
            tenant_id: "t1".to_string(),
            namespace: "old-ns".to_string(),
        })
        .await
        .expect("delete");
    assert!(left("old-ns", "cascaded").await);

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !store.member().deletes_take_shards().await {
        assert!(
            std::time::Instant::now() < deadline,
            "deletes still leave shard state after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assigned("ns", "new-single").await;
    store
        .delete_stream(&delete_stream("ns", "new-single"))
        .await
        .expect("delete");
    assert!(!left("ns", "new-single").await);
    doomed("new-ns").await;
    assigned("new-ns", "cascaded").await;
    store
        .delete_namespace(&NamespaceKey {
            tenant_id: "t1".to_string(),
            namespace: "new-ns".to_string(),
        })
        .await
        .expect("delete");
    assert!(!left("new-ns", "cascaded").await);
}

/// A member before zones would store a node without its zone. Below that
/// level the node is registered without one on every member, rather than
/// with one on some.
#[tokio::test]
async fn a_zone_is_kept_only_once_every_member_has_zones() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 1).await;

    let mut zoned = crate::store::contract::nodes::node("broker-z", 7101);
    zoned.spec.zone = Some("zone-a".to_string());
    let (registered, _) = store
        .register_node_in_fleet(zoned.clone())
        .await
        .expect("register");
    assert_eq!(registered.spec.zone, None, "{registered:?}");
    assert_eq!(
        store.get_node("broker-z").await.expect("node").spec.zone,
        None
    );

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (registered, _) = store
            .register_node_in_fleet(zoned.clone())
            .await
            .expect("register again");
        if registered.spec.zone.as_deref() == Some("zone-a") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "zone still dropped after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A member before level 29 would not record the generation a rename past a
/// ballot replaced, and its copy of the assignment would differ from the
/// others' (#2024). So while one is in the group nothing is recorded; once
/// every member has the level, the rename names it.
#[tokio::test]
async fn a_previous_generation_waits_for_every_member() {
    use crate::model::{ShardAssignment, ShardKey, ShardKind, ShardState};
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), PREVIOUS_GENERATION_LEVEL - 1).await;
    store
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("stream");
    for (id, port) in [("broker-x", 7101), ("broker-y", 7102)] {
        store
            .register_node(crate::store::contract::nodes::node(id, port))
            .await
            .expect("register");
    }
    let assignment = ShardAssignment {
        key: ShardKey {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: "orders".to_string(),
            shard: 0,
            kind: ShardKind::Stream,
        },
        leader: "broker-x".to_string(),
        replicas: vec!["broker-y".to_string()],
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
    };
    let assigned = store
        .put_shard_assignment(assignment.clone())
        .await
        .expect("assign");
    let rename = |expected: u64| {
        let store = Arc::clone(&store);
        let assignment = assignment.clone();
        async move {
            let fence = store.placement_token().await.expect("token");
            match store
                .put_shard_assignment_at_least(assignment, Some(expected), fence, expected + 4)
                .await
                .expect("rename")
            {
                AssignmentWrite::Written(written) => written,
                other => panic!("{other:?}"),
            }
        }
    };

    let below = rename(assigned.generation).await;
    assert_eq!(below.generation, assigned.generation + 4);
    assert_eq!(
        below.previous_generation, None,
        "not recorded below its level"
    );

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut at = below.generation;
    loop {
        let renamed = rename(at).await;
        if renamed.previous_generation == Some(at) {
            break;
        }
        assert_eq!(renamed.previous_generation, None);
        at = renamed.generation;
        assert!(
            std::time::Instant::now() < deadline,
            "still not recorded after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A member before level 31 would keep no record of the brokers placed in a
/// shard's epoch, and its assignment would differ from the others'. So while
/// one is in the group a first assignment starts none, and a shard assigned
/// then never gets one. Once every member has the level a new shard starts
/// one, every later write grows it, and it survives a snapshot.
#[tokio::test]
async fn the_placed_record_waits_for_every_member_and_survives_a_snapshot() {
    use crate::model::{ShardAssignment, ShardKey, ShardKind, ShardState};
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), PLACED_LEVEL - 1).await;
    store
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("stream");
    for (id, port) in [("broker-x", 7101), ("broker-y", 7102), ("broker-z", 7103)] {
        store
            .register_node(crate::store::contract::nodes::node(id, port))
            .await
            .expect("register");
    }
    let key = |shard: u32| ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard,
        kind: ShardKind::Stream,
    };
    let set = |shard: u32, replicas: &[&str]| ShardAssignment {
        key: key(shard),
        leader: "broker-x".to_string(),
        replicas: replicas.iter().map(|r| r.to_string()).collect(),
        generation: 0,
        state: ShardState::Assigning,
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
    };
    let first = |shard: u32| {
        let store = Arc::clone(&store);
        async move {
            let token = store.placement_token().await.expect("token");
            match store
                .put_shard_assignment_if(set(shard, &["broker-y"]), None, token)
                .await
                .expect("first assignment")
            {
                AssignmentWrite::Written(written) => written,
                other => panic!("not written: {other:?}"),
            }
        }
    };

    let old = first(0).await;
    assert_eq!(old.placed, None, "not started below its level");
    assert!(store.member().machine.join_floor() < PLACED_LEVEL);

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let shard = 1;
    while first(shard).await.placed.is_none() {
        store
            .delete_shard_assignment(&key(shard))
            .await
            .expect("unassign");
        assert!(
            std::time::Instant::now() < deadline,
            "still not started after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Every assignment write at the current level carries the hold,
    // the counter flag, and the joint top-up flag.
    assert_eq!(store.member().machine.join_floor(), JOINT_TOP_UP_LEVEL);

    let moved = store
        .put_shard_assignment(set(shard, &["broker-z"]))
        .await
        .expect("move");
    let brokers: std::collections::BTreeSet<String> = ["broker-x", "broker-y", "broker-z"]
        .map(String::from)
        .into();
    assert_eq!(moved.placed.expect("record").brokers, brokers);
    let old = store
        .put_shard_assignment(set(0, &["broker-z"]))
        .await
        .expect("write the old shard");
    assert_eq!(
        old.placed, None,
        "a shard assigned below the level gets none"
    );

    let restored = MetadataStateMachine::new(Arc::new(InMemoryStore::new(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    })));
    restored
        .restore(&store.member().machine.snapshot().await)
        .await;
    assert_eq!(
        restored
            .store()
            .get_shard_assignment(&key(shard))
            .await
            .expect("restored assignment")
            .placed
            .expect("restored record")
            .brokers,
        brokers
    );
    assert_eq!(restored.join_floor(), JOINT_TOP_UP_LEVEL);
}

/// An import marks the streams and caches it restores, so every member
/// applies the same mark. The leader refuses one below level 31, whatever the
/// proposer sent: an old member cannot read the mark, and an unmarked import
/// would let a later first assignment start a record that looks complete. At
/// the level it marks even an import that left the field out.
#[tokio::test]
async fn an_import_is_refused_below_the_placed_level_and_marked_at_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), PLACED_LEVEL - 1).await;
    store
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("stream");
    let mut exported = store.member().machine.store().export_state().await;
    // An identity in the export needs level 32 on its own; this is about the mark.
    exported.cluster_identity = None;
    store
        .create_stream(routed_stream("payments", Default::default()))
        .await
        .expect("stream after the export");
    let import = |mark_unplaced| MetaCommand::ImportState {
        fence_keys: false,
        state: Box::new(exported.clone()),
        overwrite: true,
        mark_unplaced,
        raise_incarnation: false,
        lose_ordered: false,
    };
    assert_eq!(import(true).version(), PLACED_LEVEL);
    let refused = store.member().propose(import(true)).await;
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );
    let marked = || async {
        store
            .member()
            .machine
            .store()
            .export_state()
            .await
            .unplaced
            .len()
    };
    let streams = || async {
        store
            .member()
            .machine
            .store()
            .export_state()
            .await
            .streams
            .len()
    };
    // Raw bytes through the peer route skip the store's check; the leader
    // refuses them too, with or without the field, and appends nothing.
    let raw = |mark| crate::store::raft::command::encode_command(&import(mark));
    for mark in [true, false] {
        let answer = store
            .member()
            .handle
            .write(raw(mark))
            .await
            .expect("answered");
        let result = crate::store::raft::command::decode_result(&answer).expect("decodes");
        assert!(
            matches!(&result, Err(MetaError::Conflict(message)) if message.ends_with(crate::store::UPGRADE_HINT)),
            "{result:?}"
        );
    }
    assert_eq!(marked().await, 0);
    assert_eq!(streams().await, 2, "a refused import replaced the state");

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while marked().await == 0 {
        // Without the field, as an operator's import arrives: the leader
        // sets it once every member has the level.
        let _ = store
            .member()
            .handle
            .write(raw(false))
            .await
            .expect("raw import");
        assert!(
            std::time::Instant::now() < deadline,
            "not marked after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(marked().await, 1);
    assert_eq!(streams().await, 1);
}

/// An export that carries an identity needs level 32 on every member, so at
/// level 31 the leader refuses its import, raw bytes included, rather than
/// letting newer members adopt the identity while an older one refuses.
#[tokio::test]
async fn an_import_carrying_an_identity_waits_for_the_identity_level() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), PLACED_LEVEL).await;
    let exported = store.member().machine.store().export_state().await;
    let identity = exported.cluster_identity.clone().expect("identity");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) != PLACED_LEVEL {
        assert!(
            std::time::Instant::now() < deadline,
            "the member never counted"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let other = crate::store::identity::ClusterIdentity::generate("raft");
    let mut state = exported.clone();
    state.cluster_identity = Some(other.clone());
    let import = MetaCommand::ImportState {
        fence_keys: false,
        state: Box::new(state),
        overwrite: true,
        mark_unplaced: true,
        raise_incarnation: false,
        lose_ordered: false,
    };
    let refused = store.member().propose(import.clone()).await;
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );
    let raw = crate::store::raft::command::encode_command(&import);
    let answer = store
        .member()
        .handle
        .write(raw.clone())
        .await
        .expect("answered");
    let result = crate::store::raft::command::decode_result(&answer).expect("decodes");
    assert!(
        matches!(&result, Err(MetaError::Conflict(message)) if message.contains("version 32")),
        "{result:?}"
    );
    assert_eq!(recorded(&store).await, identity);

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while recorded(&store).await != other {
        let _ = store
            .member()
            .handle
            .write(raw.clone())
            .await
            .expect("raw import");
        assert!(
            std::time::Instant::now() < deadline,
            "not imported after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Under `joint_fence` a rename past a refusal's ballot skips generations, and
/// a broker that missed the one before has no set to fence against. So while
/// a member below level 29 is in the group, such a write takes the next
/// generation; once every member has the level, the floor is carried and the
/// generation it replaced recorded (#2046).
#[tokio::test]
async fn under_joint_fence_a_ballot_floor_waits_for_every_member() {
    use crate::model::{ShardAssignment, ShardKey, ShardKind, ShardState};
    let joint = felix_common::fleet::JOINT_FENCE.name();
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), PREVIOUS_GENERATION_LEVEL - 1).await;
    store
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("stream");
    for (id, port) in [("broker-x", 7101), ("broker-y", 7102)] {
        store
            .register_node(crate::store::contract::nodes::with_features(
                crate::store::contract::nodes::node(id, port),
                &[joint],
            ))
            .await
            .expect("register");
    }
    let assignment = ShardAssignment {
        key: ShardKey {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: "orders".to_string(),
            shard: 0,
            kind: ShardKind::Stream,
        },
        leader: "broker-x".to_string(),
        replicas: vec!["broker-y".to_string()],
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
    };
    let assigned = store
        .put_shard_assignment(assignment.clone())
        .await
        .expect("assign");
    let rename = |expected: u64| {
        let store = Arc::clone(&store);
        let assignment = assignment.clone();
        async move {
            let fence = store.placement_token().await.expect("token");
            match store
                .put_shard_assignment_at_least(assignment, Some(expected), fence, expected + 4)
                .await
                .expect("rename")
            {
                AssignmentWrite::Written(written) => written,
                other => panic!("{other:?}"),
            }
        }
    };

    assert!(
        store
            .finalize_fleet_feature(joint)
            .await
            .expect("finalize")
            .contains(joint)
    );
    let below = rename(assigned.generation).await;
    assert_eq!(
        below.generation,
        assigned.generation + 1,
        "named one up below level {PREVIOUS_GENERATION_LEVEL}"
    );
    assert_eq!(below.previous_generation, None);

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut at = below.generation;
    loop {
        let renamed = rename(at).await;
        if renamed.generation == at + 4 {
            assert_eq!(renamed.previous_generation, Some(at));
            break;
        }
        assert_eq!(renamed.generation, at + 1);
        at = renamed.generation;
        assert!(
            std::time::Instant::now() < deadline,
            "the floor still not carried after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// At the level that records a skipped generation the floor is carried,
/// with or without `joint_fence`; below it only without.
#[test]
fn a_ballot_floor_is_carried_from_the_level_its_fence_needs() {
    use crate::store::propose::honoured_at_least;
    assert_eq!(honoured_at_least(8, PREVIOUS_GENERATION_LEVEL, true), 8);
    assert_eq!(honoured_at_least(8, PREVIOUS_GENERATION_LEVEL - 1, true), 0);
    assert_eq!(honoured_at_least(8, REFUSED_BALLOT_LEVEL, false), 8);
    assert_eq!(honoured_at_least(8, REFUSED_BALLOT_LEVEL - 1, false), 0);
}

/// A member before the fence identities would drop them from an assignment it
/// applies and diverge from the others. So until every member has the level
/// the assignment is written without them; once it does, they are kept.
#[tokio::test]
async fn fence_storage_ids_wait_for_every_member() {
    use crate::model::{ShardAssignment, ShardKey, ShardKind, ShardState};
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 15).await;
    store
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("stream");
    for (id, port) in [("broker-x", 7101), ("broker-y", 7102)] {
        store
            .register_node(crate::store::contract::nodes::node(id, port))
            .await
            .expect("register");
    }
    let assignment = ShardAssignment {
        key: ShardKey {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: "orders".to_string(),
            shard: 0,
            kind: ShardKind::Stream,
        },
        leader: "broker-x".to_string(),
        replicas: vec!["broker-y".to_string()],
        generation: 0,
        state: ShardState::Assigning,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: [("broker-y".to_string(), "b".repeat(32))].into(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft: Default::default(),
    };

    let written = store
        .put_shard_assignment(assignment.clone())
        .await
        .expect("assign");
    assert!(
        written.fence_storage_ids.is_empty(),
        "an older member in the group would have dropped them"
    );

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let written = store
            .put_shard_assignment(assignment.clone())
            .await
            .expect("assign");
        if !written.fence_storage_ids.is_empty() {
            assert_eq!(written.fence_storage_ids, assignment.fence_storage_ids);
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "identities still dropped after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A member before level 21 would refuse an entry carrying a cut-over's
/// pending set, and the shard's set would differ between members. So while
/// one is in the group the write is refused before it reaches the log, and is
/// not sent as a cut-over that takes the new set at once; and
/// `replica_election` cannot be finalized. Once every member has the level
/// both go through, and a member below it can no longer join.
#[tokio::test]
async fn pending_sets_wait_for_every_member() {
    use crate::model::{PendingSet, ShardAssignment, ShardKey, ShardKind, ShardState};
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 20).await;
    let applied = || store.member().handle.status().last_applied_index;
    store
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("stream");
    let election = felix_common::fleet::REPLICA_ELECTION.name();
    for (node_id, port) in [("broker-x", 7101), ("broker-y", 7102), ("broker-z", 7103)] {
        store
            .register_node(crate::store::contract::nodes::with_features(
                crate::store::contract::nodes::node(node_id, port),
                &[election],
            ))
            .await
            .expect("register");
    }
    let key = ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    };
    let assigned = store
        .put_shard_assignment(ShardAssignment {
            key: key.clone(),
            leader: "broker-x".to_string(),
            replicas: vec!["broker-y".to_string()],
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
        .expect("assign");
    let cut_over = ShardAssignment {
        pending_set: Some(PendingSet {
            replicas: vec!["broker-z".to_string()],
            generation: assigned.generation + 1,
        }),
        ..assigned.clone()
    };
    let write = || async {
        store
            .put_shard_assignment_if(
                cut_over.clone(),
                Some(assigned.generation),
                store.placement_token().await.expect("token"),
            )
            .await
    };
    let before = applied();
    let refused = write().await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 21")),
        "a pending set was proposed past a member that would refuse it: {refused:?}"
    );
    let refused = store.finalize_fleet_feature(election).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(_))),
        "replica_election was finalized past a member below its level: {refused:?}"
    );
    assert_eq!(applied(), before, "a refused entry reached the log");
    assert_eq!(
        store.get_shard_assignment(&key).await.expect("get"),
        assigned,
        "the shard's set changed"
    );

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let written = loop {
        match write().await {
            Ok(crate::store::AssignmentWrite::Written(written)) => break written,
            other => assert!(
                std::time::Instant::now() < deadline,
                "still refused after every member reported the level: {other:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(written.pending_set, cut_over.pending_set);
    assert!(
        store
            .finalize_fleet_feature(election)
            .await
            .expect("finalize")
            .contains(election)
    );

    // The log now holds the finalize, a level 26 entry, and assignment
    // writes that carry the level 72 joint top-up flag, lifting the
    // floor to JOINT_TOP_UP_LEVEL, which a member below refuses.
    let old = stub_member(Arc::new(std::sync::atomic::AtomicU16::new(20))).await;
    let refused = store
        .member()
        .handle
        .add_learner_without_waiting(3, old)
        .await;
    let expected = format!("the group is at {JOINT_TOP_UP_LEVEL}");
    assert!(
        matches!(&refused, Err(err) if err.to_string().contains(&expected)),
        "a member below level 21 joined: {refused:?}"
    );
}

/// A member before level 23 would drop an assignment's learners, and its
/// placement would read the shard differently from the rest. So until every
/// member has the level they are dropped on every member and the rest of the
/// write is kept, and `joint_fence` cannot be finalized.
#[tokio::test]
async fn learners_wait_for_every_member() {
    use crate::model::{ShardAssignment, ShardKey, ShardKind, ShardState};
    let id = "0123456789abcdef0123456789abcdef".to_string();
    let joint = felix_common::fleet::JOINT_FENCE.name();
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 22).await;
    store
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("stream");
    for (node_id, port) in [("broker-x", 7101), ("broker-y", 7102)] {
        store
            .register_node(crate::store::contract::nodes::with_features(
                crate::store::contract::nodes::node(node_id, port),
                &[joint],
            ))
            .await
            .expect("register");
    }
    let key = ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    };
    let learning = ShardAssignment {
        key: key.clone(),
        leader: "broker-x".to_string(),
        replicas: vec!["broker-y".to_string()],
        generation: 0,
        state: ShardState::Active,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: [("broker-y".to_string(), id.clone())].into(),
        learners: ["broker-y".to_string()].into(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft: Default::default(),
    };
    let assigned = store
        .put_shard_assignment(learning.clone())
        .await
        .expect("assign");
    assert!(
        assigned.learners.is_empty(),
        "a learner was proposed past a member that would drop it"
    );
    assert_eq!(assigned.member_storage_ids, learning.member_storage_ids);

    let refused = store.finalize_fleet_feature(joint).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(_))),
        "joint_fence was finalized past a member below level 25: {refused:?}"
    );

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let written = store
            .put_shard_assignment(ShardAssignment {
                generation: 0,
                ..learning.clone()
            })
            .await
            .expect("assign");
        if !written.learners.is_empty() {
            assert_eq!(written.learners, learning.learners);
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "learners still dropped after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        store
            .finalize_fleet_feature(joint)
            .await
            .expect("finalize")
            .contains(joint)
    );
}

/// A member before level 12 would drop a node's storage identity, and its
/// placement would then judge the node differently from the rest. So until
/// every member has the level it is dropped, which placement reads as
/// unverified, and the rest of the registration is kept.
#[tokio::test]
async fn storage_ids_wait_for_every_member() {
    let id = "0123456789abcdef0123456789abcdef".to_string();
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 11).await;
    store
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("stream");
    let with_id = |node_id: &str, port: u16| {
        let mut node = crate::store::contract::nodes::node(node_id, port);
        node.status.storage_id = Some(id.clone());
        node
    };
    for (node_id, port) in [("broker-x", 7101), ("broker-y", 7102)] {
        let registered = store
            .register_node(crate::store::contract::nodes::with_features(
                with_id(node_id, port),
                &[],
            ))
            .await
            .expect("register");
        assert_eq!(registered.status.storage_id, None);
    }
    let mut zoned = with_id("broker-y", 7102);
    zoned.spec.zone = Some("z1".to_string());
    let registered = store.register_node(zoned).await.expect("register");
    assert_eq!(registered.status.storage_id, None);
    assert_eq!(
        registered.spec.zone.as_deref(),
        Some("z1"),
        "dropping the identity dropped the rest of the registration"
    );
    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let registered = store
            .register_node(with_id("broker-y", 7102))
            .await
            .expect("register");
        if registered.status.storage_id.is_some() {
            assert_eq!(registered.status.storage_id, Some(id.clone()));
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "storage identities still dropped after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Once the log holds a storage identity, a restart with a peer down keeps
/// storing them. Counted at 0, the silent peer dropped every identity a
/// registration or report carried, and a wiped follower's registration then
/// cleared the identity its old one was checked against. A peer that
/// answers with a lower level still holds them back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn identities_are_kept_past_a_peer_that_never_answered() {
    let id = "0123456789abcdef0123456789abcdef".to_string();
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) =
        store_with_member_at(dir.path(), crate::store::raft::command::METADATA_VERSION).await;
    let with_id = || {
        let mut node = crate::store::contract::nodes::node("broker-y", 7102);
        node.status.storage_id = Some(id.clone());
        node
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store
        .register_node(with_id())
        .await
        .expect("register")
        .status
        .storage_id
        .is_none()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the member's level was never read"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // As after a restart with the peer down: it has never answered.
    version.store(SILENT, std::sync::atomic::Ordering::SeqCst);
    store.member().handle.forget_reported_versions();
    let registered = store.register_node(with_id()).await.expect("register");
    assert_eq!(
        registered.status.storage_id,
        Some(id.clone()),
        "a peer that never answered dropped the identity"
    );

    // A peer that says it is below the level holds it back.
    version.store(11, std::sync::atomic::Ordering::SeqCst);
    store.member().handle.forget_reported_versions();
    let registered = store.register_node(with_id()).await.expect("register");
    assert_eq!(registered.status.storage_id, None);
}

/// A member before pair narrowing would drop `permissions` from a refresh
/// record and refresh the chain by `requested: []` alone. The record is
/// refused until every member has the level; one without pairs is not held up.
#[tokio::test]
async fn pair_narrowing_waits_for_every_member() {
    use crate::auth::refresh_token::Narrowing;

    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 4).await;
    let record = |permissions: Option<Vec<String>>| {
        let (mut record, _) = crate::auth::refresh::issue(
            "t1",
            "p:dev",
            Vec::new(),
            None,
            1,
            Duration::from_secs(60),
        );
        record.narrowing = Some(Narrowing {
            requested: Some(Vec::new()),
            resources: None,
            permissions,
            audience: "felix-broker".to_string(),
            may_act: None,
        });
        record
    };
    let pairs = Some(vec!["stream.publish:stream:t1/rooms/a".to_string()]);

    let refused = store.insert_refresh_token(record(pairs.clone())).await;
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );
    store
        .insert_refresh_token(record(None))
        .await
        .expect("a record without pairs");

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store
        .insert_refresh_token(record(pairs.clone()))
        .await
        .is_err()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "pairs still refused after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A member before `may_act` would drop it from a refresh record, and the
/// chain's refreshed tokens could no longer be delegated by the gateway the
/// exchange named. Refused until every member has the level.
#[tokio::test]
async fn a_may_act_record_waits_for_every_member() {
    use crate::auth::refresh_token::Narrowing;

    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 5).await;
    let record = |may_act: Option<&str>| {
        let (mut record, _) = crate::auth::refresh::issue(
            "t1",
            "p:dev",
            Vec::new(),
            None,
            1,
            Duration::from_secs(60),
        );
        record.narrowing = Some(Narrowing {
            requested: None,
            resources: None,
            permissions: None,
            audience: "felix-broker".to_string(),
            may_act: may_act.map(str::to_string),
        });
        record
    };

    let refused = store.insert_refresh_token(record(Some("p:gateway"))).await;
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );
    store
        .insert_refresh_token(record(None))
        .await
        .expect("a record without may_act");

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store
        .insert_refresh_token(record(Some("p:gateway")))
        .await
        .is_err()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "may_act still refused after every member reported the level"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Revocation cutoffs are read on the leader, so a member that has not
/// applied a revocation yet still sees it. Modelled with a second store over
/// the same group whose own state is empty, as a lagging follower's would be.
#[tokio::test]
async fn revocation_cutoffs_are_read_on_the_leader() {
    let dir = tempfile::tempdir().expect("tempdir");
    let leader = single_node_store(dir.path()).await;
    leader
        .revoke_principals("t1", vec!["p:gateway".to_string()], 1_000)
        .await
        .expect("revoke");
    let empty = Arc::new(MetadataStateMachine::new(Arc::new(InMemoryStore::new(
        StoreConfig {
            changes_limit: 100,
            change_retention_max_rows: Some(1_000),
        },
    ))));
    let behind = MetadataStore::raft(leader.member().handle.clone(), empty);
    assert_eq!(
        behind
            .principal_revoked_at("t1", "p:gateway")
            .await
            .expect("read"),
        Some(1_000)
    );
}

/// The shard-assignment feed's head is read on the leader, so a member that
/// has not applied the latest assignment still answers with its seq. The
/// lagging member is a second store over the same group whose own state is
/// empty.
#[tokio::test]
async fn confirmed_assignment_head_is_read_on_the_leader() {
    use crate::model::{ShardKind, ShardState};
    let dir = tempfile::tempdir().expect("tempdir");
    let leader = single_node_store(dir.path()).await;
    leader
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "One".to_string(),
        })
        .await
        .expect("tenant");
    leader
        .create_namespace(crate::model::Namespace {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            display_name: "Ns".to_string(),
        })
        .await
        .expect("namespace");
    leader
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("stream");
    for (id, port) in [("broker-b", 7101), ("broker-c", 7102)] {
        leader
            .register_node(crate::store::contract::nodes::node(id, port))
            .await
            .expect("register");
    }
    let key = ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    };
    leader
        .put_shard_assignment(ShardAssignment {
            key: key.clone(),
            leader: "broker-b".to_string(),
            replicas: vec!["broker-c".to_string()],
            generation: 2,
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
        .expect("assign");
    let empty = Arc::new(MetadataStateMachine::new(Arc::new(InMemoryStore::new(
        StoreConfig {
            changes_limit: 100,
            change_retention_max_rows: Some(1_000),
        },
    ))));
    let behind = MetadataStore::raft(leader.member().handle.clone(), empty);
    assert!(matches!(
        behind.get_shard_assignment(&key).await,
        Err(StoreError::NotFound(_))
    ));
    // A broker marked down serves again only on routes that reach it, so a
    // lagging member's head would bring back #1955.
    let head = leader
        .member()
        .local()
        .expect("caught up")
        .shard_assignment_changes(0)
        .await
        .expect("feed");
    assert!(head.next_seq > 0);
    assert_eq!(
        behind
            .member()
            .local()
            .expect("caught up")
            .shard_assignment_changes(0)
            .await
            .expect("feed")
            .next_seq,
        0
    );
    assert_eq!(
        behind
            .confirmed_shard_assignment_head()
            .await
            .expect("read"),
        Some(head.next_seq)
    );
}

/// With a member that predates the combined entries, an auth change and its
/// revocation, and a refresh rotation, still go through as the separate
/// entries that member can apply.
#[tokio::test]
async fn combined_writes_fall_back_below_their_level() {
    use crate::auth::rbac::policy_store::PolicyRule;
    use crate::auth::refresh_token::RefreshTokenTake;
    use crate::store::{AuthChange, Revocation};
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, _version) = store_with_member_at(dir.path(), 8).await;
    let policy = PolicyRule {
        subject: "p:alice".to_string(),
        object: "tenant:t1".to_string(),
        action: "stream.publish".to_string(),
    };
    store
        .add_rbac_policy("t1", policy.clone())
        .await
        .expect("policy");
    store
        .change_auth(
            "t1",
            AuthChange::RemovePolicy(policy),
            Some(Revocation {
                principal_ids: vec!["p:alice".to_string()],
                revoked_at: 100,
            }),
        )
        .await
        .expect("change");
    assert_eq!(
        store
            .principal_revoked_at("t1", "p:alice")
            .await
            .expect("read"),
        Some(100)
    );

    let (token, _) =
        crate::auth::refresh::issue("t1", "p:alice", vec![], None, 1, Duration::from_secs(60));
    let (next, _) = crate::auth::refresh::issue(
        "t1",
        "p:alice",
        vec![],
        Some(token.family_id.clone()),
        1,
        Duration::from_secs(60),
    );
    let next_id = next.token_id.clone();
    store
        .insert_refresh_token(token.clone())
        .await
        .expect("insert");
    let take = store
        .rotate_refresh_token("t1", &token.token_id, 1, next)
        .await
        .expect("rotate");
    assert!(matches!(take, RefreshTokenTake::Taken(_)), "{take:?}");
    assert!(
        store
            .peek_refresh_token("t1", &next_id)
            .await
            .expect("peek")
            .is_some()
    );
}

/// Once incarnations are finalized, a create proposes the clock even while
/// a peer has not answered since this member restarted. Proposing 0 then
/// gives the name tombstone + 1, which can repeat an incarnation after a
/// restore. A peer that answers with a lower level still holds level-10
/// commands back, as after a rollback. Goes through the API's create path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finalized_group_proposes_incarnations_past_a_peer_that_never_answered() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) =
        store_with_member_at(dir.path(), crate::store::raft::command::METADATA_VERSION).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !store.takes_incarnation_proposals().await {
        assert!(
            std::time::Instant::now() < deadline,
            "the member's level was never read"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let feature = felix_common::fleet::STREAM_INCARNATIONS.name();
    store
        .register_node(crate::store::contract::nodes::with_features(
            crate::store::contract::nodes::node("broker-i", 7301),
            &[feature],
        ))
        .await
        .expect("report the feature");
    store
        .finalize_fleet_feature(feature)
        .await
        .expect("finalize");

    let state = crate::test_support::app_state_ready(store.clone());
    let key = crate::model::StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
    };
    let create = || async {
        let body = serde_json::from_value(serde_json::json!({
            "stream": "orders", "kind": "Stream", "shards": 1, "retention": {},
            "consistency": "Leader", "delivery": "AtLeastOnce", "durable": true
        }))
        .expect("request");
        let stream = crate::api::streams::stream_to_create(&state, "t1".into(), "ns".into(), body)
            .await
            .expect("stream");
        store.create_stream(stream).await
    };
    let first = create().await.expect("create");
    assert_ne!(first.incarnation, 0);
    store.delete_stream(&key).await.expect("delete");

    // As after a restart with the peer down: it has never answered.
    version.store(SILENT, std::sync::atomic::Ordering::SeqCst);
    store.member().handle.forget_reported_versions();
    assert!(!store.takes_incarnation_proposals().await);
    let again = create()
        .await
        .expect("create with a peer that never answered");
    assert!(
        again.incarnation > first.incarnation + 1,
        "proposed nothing: incarnation {} after {}",
        again.incarnation,
        first.incarnation
    );
    store.delete_stream(&key).await.expect("delete again");

    // A peer that says it is at level 0 holds the incarnated create back.
    version.store(0, std::sync::atomic::Ordering::SeqCst);
    store.member().handle.forget_reported_versions();
    let refused = create().await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 10")),
        "a peer that reported level 0 was overridden: {refused:?}"
    );
}

/// Before anything level-gated is finalized, a member on an older build may
/// join: that is a rolling upgrade in progress, and the group's level drops
/// to the newcomer's.
#[tokio::test]
async fn an_older_member_joins_a_group_with_nothing_finalized() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    for (id, level) in [(2, 8), (3, 0)] {
        let addr = stub_member(Arc::new(std::sync::atomic::AtomicU16::new(level))).await;
        store
            .member()
            .handle
            .add_learner_without_waiting(id, addr)
            .await
            .unwrap_or_else(|err| panic!("member at level {level} refused: {err:#}"));
    }
}

/// Once `stream_incarnations` is finalized, a member below level 10 would
/// refuse the incarnated entries the others apply, so it is refused before
/// the membership changes: at a lower level, without a reported level, and
/// without an answer. One at the group's level joins. The finalize, proposed
/// in a group at 66, also carries the level 50 counter flag, so the group is
/// at 50.
#[tokio::test]
async fn a_member_below_a_finalized_level_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    // A member at 66 keeps the registration below level 67, so the floor
    // below is the finalize's.
    let (store, _held) = store_with_member_at(dir.path(), 66).await;
    let feature = felix_common::fleet::STREAM_INCARNATIONS.name();
    store
        .register_node(crate::store::contract::nodes::with_features(
            crate::store::contract::nodes::node("broker-i", 7301),
            &[feature],
        ))
        .await
        .expect("report the feature");
    store
        .finalize_fleet_feature(feature)
        .await
        .expect("finalize");

    let version = Arc::new(std::sync::atomic::AtomicU16::new(8));
    let addr = stub_member(Arc::clone(&version)).await;
    for (level, expected) in [
        (8, "supports metadata version 8, but the group is at 50"),
        (0, "supports metadata version 0, but the group is at 50"),
        (
            SILENT,
            "did not report its metadata version, and the group is at 50",
        ),
    ] {
        version.store(level, std::sync::atomic::Ordering::SeqCst);
        let before = store.member().handle.status().last_applied_index;
        let refused = store
            .member()
            .handle
            .add_learner_without_waiting(3, addr.clone())
            .await;
        assert!(
            matches!(&refused, Err(err) if err.to_string().contains(expected)),
            "member at level {level}: {refused:?}"
        );
        assert_eq!(
            store.member().handle.status().last_applied_index,
            before,
            "the refused join reached the log"
        );
    }

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    store
        .member()
        .handle
        .add_learner_without_waiting(3, addr)
        .await
        .expect("a member at the group's level joins");
}

/// With nothing finalized, a delete that takes shard state still carries a
/// level-10 field, and on a group at 14 the level-14 `incarnations` flag. A
/// member below would refuse it on replay, so once one is in the log an older
/// member is refused too.
#[tokio::test]
async fn an_older_member_is_refused_after_a_flagged_delete() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "T1".to_string(),
        })
        .await
        .expect("tenant");
    assert!(store.member().deletes_take_shards().await);
    store.delete_tenant("t1").await.expect("delete");
    assert!(
        store
            .enabled_fleet_features()
            .await
            .expect("features")
            .is_empty(),
        "nothing is finalized"
    );

    let version = Arc::new(std::sync::atomic::AtomicU16::new(8));
    let addr = stub_member(Arc::clone(&version)).await;
    let refused = store
        .member()
        .handle
        .add_learner_without_waiting(2, addr.clone())
        .await;
    assert!(
        matches!(&refused, Err(err) if err.to_string().contains(&format!(
            "the group is at {}",
            super::DELETED_TENANT_KEYS_LEVEL
        ))),
        "{refused:?}"
    );
    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    store
        .member()
        .handle
        .add_learner_without_waiting(2, addr)
        .await
        .expect("a member at the group's level joins");
}

/// A member already in the group that comes back on an older build (a wiped
/// volume, the same id) answers the next append with a conflict below what
/// it acknowledged. The leader asks its level again and sends it no entry
/// and no commit index while it is below the floor, then feeds it again
/// once it reports the floor.
#[tokio::test]
async fn the_leader_holds_a_member_below_the_floor_until_it_reports_it() {
    use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering};
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "T1".to_string(),
        })
        .await
        .expect("tenant");
    store.delete_tenant("t1").await.expect("delete");

    let version = Arc::new(AtomicU16::new(
        crate::store::raft::command::METADATA_VERSION,
    ));
    let conflict = Arc::new(AtomicBool::new(false));
    let appends = Arc::new(AtomicUsize::new(0));
    let app = {
        let (version, conflict, appends) = (
            Arc::clone(&version),
            Arc::clone(&conflict),
            Arc::clone(&appends),
        );
        axum::Router::new()
            .route(
                &crate::raft::peer_route("append-entries"),
                axum::routing::post(move |body: axum::Json<serde_json::Value>| {
                    // A heartbeat without the commit index feeds nothing, and
                    // openraft goes on sending those to a held member.
                    let entries = body["entries"].as_array().is_some_and(|e| !e.is_empty());
                    if entries || !body["leader_commit"].is_null() {
                        appends.fetch_add(1, Ordering::SeqCst);
                    }
                    let reply = if conflict.load(Ordering::SeqCst) {
                        "Conflict"
                    } else {
                        "Success"
                    };
                    async move { axum::Json(serde_json::json!({ "Ok": reply })) }
                }),
            )
            .route(
                &crate::raft::peer_route("standing"),
                axum::routing::get(move || {
                    let version = version.load(Ordering::SeqCst);
                    async move {
                        axum::Json(
                            serde_json::json!({ "last_log_index": null, "version": version }),
                        )
                    }
                }),
            )
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    tokio::spawn(async move { axum::serve(listener, app).await });
    store
        .member()
        .handle
        .add_learner_without_waiting(2, addr)
        .await
        .expect("a member at the floor joins");

    let fed_within = |within: Duration| {
        let appends = Arc::clone(&appends);
        async move {
            let before = appends.load(Ordering::SeqCst);
            tokio::time::sleep(within).await;
            appends.load(Ordering::SeqCst) > before
        }
    };
    assert!(fed_within(Duration::from_secs(2)).await, "never fed");

    version.store(8, Ordering::SeqCst);
    conflict.store(true, Ordering::SeqCst);
    // The conflict lands, the member is asked again and held.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !fed_within(Duration::from_secs(2)).await,
        "the leader kept replicating to a member below the floor"
    );

    conflict.store(false, Ordering::SeqCst);
    version.store(
        crate::store::raft::command::METADATA_VERSION,
        Ordering::SeqCst,
    );
    assert!(
        fed_within(Duration::from_secs(3)).await,
        "the member was not fed again after reporting the floor"
    );
}

fn incarnated_cache(name: &str, incarnation: u64) -> Cache {
    Cache {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        cache: name.to_string(),
        display_name: name.to_string(),
        shards: 1,
        replication_factor: 1,
        consistency: crate::model::ConsistencyLevel::Leader,
        incarnation,
    }
}

/// A member before level 14 would drop a cache's incarnation. While one is
/// in the group a cache create proposes none, finalizing `cache_incarnations`
/// is refused, and an incarnated cache is refused before it reaches the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_incarnated_cache_waits_for_every_member() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 13).await;
    // The member's level has been read once streams take proposals.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !store.takes_incarnation_proposals().await {
        assert!(
            std::time::Instant::now() < deadline,
            "the member's level was never read"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!store.takes_cache_incarnation_proposals().await);
    let state = crate::test_support::app_state_ready(store.clone());
    let body = || crate::api::types::CacheCreateRequest {
        cache: "sessions".to_string(),
        display_name: "Sessions".to_string(),
        ..Default::default()
    };
    let asked = crate::api::caches::cache_to_create(&state, "t1".into(), "ns".into(), body())
        .await
        .expect("cache");
    assert_eq!(asked.incarnation, 0, "proposed past a level-13 member");
    store.create_cache(asked).await.expect("create");

    let feature = felix_common::fleet::CACHE_INCARNATIONS.name();
    store
        .register_node(crate::store::contract::nodes::with_features(
            crate::store::contract::nodes::node("broker-i", 7301),
            &[feature],
        ))
        .await
        .expect("report the feature");
    let refused = store.finalize_fleet_feature(feature).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("cannot finalize")),
        "{refused:?}"
    );
    let refused = store.create_cache(incarnated_cache("again", 7)).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 14")),
        "{refused:?}"
    );
    let refused = store
        .create_resources(Vec::new(), vec![incarnated_cache("batched", 7)])
        .await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 14")),
        "{refused:?}"
    );

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let created = loop {
        match store.create_cache(incarnated_cache("again", 7)).await {
            Ok(cache) => break cache,
            other => assert!(
                std::time::Instant::now() < deadline,
                "still refused after every member reported the level: {other:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    // Not finalized yet, so the cache is at 0 whatever the command carried.
    assert_eq!(created.incarnation, 0);
    store
        .finalize_fleet_feature(feature)
        .await
        .expect("finalize");
    let (_, batched) = store
        .create_resources(Vec::new(), vec![incarnated_cache("batched", 7)])
        .await
        .expect("create in a batch");
    assert_eq!(batched[0].incarnation, 7);
    assert_eq!(
        store
            .get_cache(&CacheKey {
                tenant_id: "t1".to_string(),
                namespace: "ns".to_string(),
                cache: "batched".to_string(),
            })
            .await
            .expect("read back")
            .incarnation,
        7
    );
}

/// Once cache incarnations are finalized, a cache create proposes the clock
/// even while a peer has not answered since this member restarted, as a
/// stream create does. A peer that answers with a lower level still holds
/// the incarnated create back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finalized_group_proposes_cache_incarnations_past_a_peer_that_never_answered() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) =
        store_with_member_at(dir.path(), crate::store::raft::command::METADATA_VERSION).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !store.takes_cache_incarnation_proposals().await {
        assert!(
            std::time::Instant::now() < deadline,
            "the member's level was never read"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let feature = felix_common::fleet::CACHE_INCARNATIONS.name();
    store
        .register_node(crate::store::contract::nodes::with_features(
            crate::store::contract::nodes::node("broker-i", 7301),
            &[feature],
        ))
        .await
        .expect("report the feature");
    store
        .finalize_fleet_feature(feature)
        .await
        .expect("finalize");

    let state = crate::test_support::app_state_ready(store.clone());
    let key = CacheKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        cache: "sessions".to_string(),
    };
    let create = || async {
        let body = crate::api::types::CacheCreateRequest {
            cache: "sessions".to_string(),
            display_name: "Sessions".to_string(),
            ..Default::default()
        };
        let cache = crate::api::caches::cache_to_create(&state, "t1".into(), "ns".into(), body)
            .await
            .expect("cache");
        store.create_cache(cache).await
    };
    let first = create().await.expect("create");
    assert_ne!(first.incarnation, 0);
    store.delete_cache(&key).await.expect("delete");

    // As after a restart with the peer down: it has never answered.
    version.store(SILENT, std::sync::atomic::Ordering::SeqCst);
    store.member().handle.forget_reported_versions();
    assert!(!store.takes_cache_incarnation_proposals().await);
    let again = create()
        .await
        .expect("create with a peer that never answered");
    assert!(
        again.incarnation > first.incarnation + 1,
        "proposed nothing: incarnation {} after {}",
        again.incarnation,
        first.incarnation
    );
    store.delete_cache(&key).await.expect("delete again");

    // A peer that says it is at level 0 holds the incarnated create back.
    version.store(0, std::sync::atomic::Ordering::SeqCst);
    store.member().handle.forget_reported_versions();
    let refused = create().await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("metadata version 14")),
        "a peer that reported level 0 was overridden: {refused:?}"
    );
}

/// Creates and deletes carry the level-14 `incarnations` flag only once every
/// member is at 14: an entry with it raises the applied level mark to 14,
/// one without it leaves the mark below.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cache_entries_are_flagged_only_once_every_member_is_at_14() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 13).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !store.takes_incarnation_proposals().await {
        assert!(
            std::time::Instant::now() < deadline,
            "the member's level was never read"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let key = CacheKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        cache: "sessions".to_string(),
    };
    store
        .create_cache(incarnated_cache("sessions", 0))
        .await
        .expect("create");
    store.delete_cache(&key).await.expect("delete");
    assert!(
        store.member().machine.levels_used() < 14,
        "{}",
        store.member().machine.levels_used()
    );

    // 14 itself: a member at a later level adds that level's flags.
    version.store(14, std::sync::atomic::Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !store.takes_cache_incarnation_proposals().await {
        assert!(
            std::time::Instant::now() < deadline,
            "the member's new level was never read"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    store
        .create_cache(incarnated_cache("sessions", 0))
        .await
        .expect("create");
    assert_eq!(
        store.member().machine.levels_used(),
        14,
        "the create was not flagged"
    );
    let restarted = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(restarted.path(), 13).await;
    store
        .create_cache(incarnated_cache("sessions", 0))
        .await
        .expect("create");
    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !store.takes_cache_incarnation_proposals().await {
        assert!(std::time::Instant::now() < deadline, "level never read");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    store.delete_cache(&key).await.expect("delete");
    assert_eq!(
        store.member().machine.levels_used(),
        super::STREAM_FENCE_LEVEL,
        "the delete was not flagged"
    );
}

/// An entry carrying a cache proposal is always flagged, at whatever level
/// was read, so it is refused below 14 by the same read rather than sent as
/// an older entry that stores the cache at 0 after the finalize.
#[test]
fn a_cache_proposal_always_flags_its_entry() {
    let proposed = Cache {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        cache: "c".to_string(),
        display_name: "c".to_string(),
        shards: 1,
        replication_factor: 1,
        consistency: crate::model::ConsistencyLevel::Leader,
        incarnation: 42,
    };
    let unproposed = Cache {
        incarnation: 0,
        ..proposed.clone()
    };
    assert!(crate::store::propose::caches_decide_at(
        13,
        std::slice::from_ref(&proposed)
    ));
    assert!(!crate::store::propose::caches_decide_at(
        13,
        std::slice::from_ref(&unproposed)
    ));
    assert!(crate::store::propose::caches_decide_at(
        14,
        std::slice::from_ref(&unproposed)
    ));
}

/// A member before level 19 would apply a consistency change without
/// advancing the placement token, so the patch is flagged only once every
/// member is there, and only when it changes consistency or durability.
#[tokio::test]
async fn a_consistency_change_fences_placement_once_every_member_is_at_19() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), super::PATCH_FENCE_LEVEL - 1).await;
    store
        .create_stream(routed_stream("orders", Default::default()))
        .await
        .expect("create");
    let key = StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
    };
    let patch = |consistency| crate::model::StreamPatchRequest {
        retention: None,
        consistency: Some(consistency),
        delivery: None,
        durable: None,
        mount: None,
    };
    let before = store.placement_token().await.expect("token");
    store
        .patch_stream(&key, patch(crate::model::ConsistencyLevel::Quorum))
        .await
        .expect("patch");
    assert_eq!(store.placement_token().await.expect("token"), before);
    assert!(store.member().machine.levels_used() < super::PATCH_FENCE_LEVEL);

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) < super::PATCH_FENCE_LEVEL {
        assert!(std::time::Instant::now() < deadline, "level never read");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    store
        .patch_stream(
            &key,
            crate::model::StreamPatchRequest {
                retention: Some(crate::model::RetentionPolicy {
                    max_age_seconds: Some(60),
                    max_size_bytes: None,
                }),
                consistency: None,
                delivery: None,
                durable: None,
                mount: None,
            },
        )
        .await
        .expect("patch");
    assert!(store.member().machine.levels_used() < super::PATCH_FENCE_LEVEL);
    store
        .patch_stream(&key, patch(crate::model::ConsistencyLevel::Leader))
        .await
        .expect("patch");
    assert_eq!(store.placement_token().await.expect("token"), before + 1);
    assert_eq!(
        store.member().machine.levels_used(),
        super::PATCH_FENCE_LEVEL
    );
}

/// A member before level 24 would store a mounted stream unmounted, and
/// would let two overlapping mounts through, so a mount is refused before it
/// reaches the log and nothing is written. Once every member is there it is
/// applied, and an overlap is refused by the apply.
#[tokio::test]
async fn a_mount_waits_for_every_member() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), super::MOUNT_LEVEL - 1).await;
    let mounted = |name: &str, prefix: &str| {
        let mut stream = routed_stream(name, Default::default());
        stream.durable = true;
        stream.mount = Some(prefix.to_string());
        stream
    };
    let key = |name: &str| StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: name.to_string(),
    };
    let patch = |mount| crate::model::StreamPatchRequest {
        retention: None,
        consistency: None,
        delivery: None,
        durable: None,
        mount: Some(mount),
    };
    store
        .create_stream(routed_stream("plain", Default::default()))
        .await
        .expect("an unmounted stream needs no level");
    let applied = || store.member().handle.status().last_applied_index;
    let before = applied();

    let err = store
        .create_stream(mounted("orders", "orders/"))
        .await
        .expect_err("refused");
    assert!(crate::store::upgrade_refusal(&err).is_some(), "{err:?}");
    for patch in [patch(Some("orders/".to_string())), patch(None)] {
        let err = store
            .patch_stream(&key("plain"), patch)
            .await
            .expect_err("refused");
        assert!(crate::store::upgrade_refusal(&err).is_some(), "{err:?}");
    }
    let err = store
        .create_resources(vec![mounted("batch", "batch/")], vec![])
        .await
        .expect_err("refused");
    assert!(crate::store::upgrade_refusal(&err).is_some(), "{err:?}");
    assert_eq!(applied(), before, "nothing reached the log");
    assert!(store.get_stream(&key("orders")).await.is_err());
    assert!(store.member().machine.levels_used() < super::MOUNT_LEVEL);

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) < super::MOUNT_LEVEL {
        assert!(std::time::Instant::now() < deadline, "level never read");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    store
        .create_stream(mounted("orders", "orders/"))
        .await
        .expect("mounted");
    // A create at 32 also carries the identity flag.
    assert_eq!(store.member().machine.levels_used(), super::IDENTITY_LEVEL);
    let err = store
        .create_stream(mounted("returns", "orders/returns/"))
        .await
        .expect_err("overlap");
    assert!(crate::model::mount::refusal(&err).is_some(), "{err:?}");
    assert!(store.get_stream(&key("returns")).await.is_err());
}

async fn recorded(store: &MetadataStore) -> crate::store::identity::ClusterIdentity {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let crate::store::identity::GroupIdentity::Recorded(identity) =
            store.group_identity().await.expect("identity")
        {
            return identity;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the identity was never recorded"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Until it is recorded the group answers pending; once it is, a second
/// recorder, or a proposal carrying another id, finds the first one standing.
#[tokio::test]
async fn a_formed_group_records_one_identity_and_keeps_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    assert_eq!(
        store.group_identity().await.expect("identity"),
        crate::store::identity::GroupIdentity::Pending
    );

    let shutdown = tokio_util::sync::CancellationToken::new();
    let first = store
        .member()
        .spawn_identity_recorder("raft".to_string(), shutdown.clone());
    let identity = recorded(&store).await;
    assert_eq!(identity.shard_engine, "raft");
    first.await.expect("the recorder stops once it is recorded");

    // A second proposer, as a member that has not applied it yet would be.
    store
        .member()
        .spawn_identity_recorder("hybrid".to_string(), shutdown.clone())
        .await
        .expect("recorder");
    let answer = store
        .member()
        .propose(MetaCommand::RecordClusterIdentity {
            group_id: "someone-else".to_string(),
            shard_engine: "hybrid".to_string(),
        })
        .await
        .expect("propose");
    let MetaResponse::ClusterIdentity { identity: answered } = answer else {
        panic!("unexpected answer");
    };
    assert_eq!(answered, identity);
    assert_eq!(recorded(&store).await, identity);
}

/// A recorder that is told to stop before the group can record does so.
#[tokio::test]
async fn the_identity_recorder_stops_on_shutdown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    // Below the level the command needs, so it can only retry.
    let version = Arc::new(std::sync::atomic::AtomicU16::new(31));
    let addr = stub_member(Arc::clone(&version)).await;
    store
        .member()
        .handle
        .add_learner_without_waiting(2, addr)
        .await
        .expect("add old member");
    let shutdown = tokio_util::sync::CancellationToken::new();
    let task = store
        .member()
        .spawn_identity_recorder("hybrid".to_string(), shutdown.clone());
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(!task.is_finished(), "recorded past a member below level 32");
    assert_eq!(
        store.group_identity().await.expect("identity"),
        crate::store::identity::GroupIdentity::Pending
    );
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stopped")
        .expect("join");
}

/// Until the group records its identity, stream and cache creates are
/// refused before they reach the log, as 503 `not_ready`: one created first
/// would make a new group's record adopt brokers' data.
#[tokio::test]
async fn creates_wait_for_the_identity() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) < super::IDENTITY_LEVEL {
        assert!(std::time::Instant::now() < deadline, "level never read");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "One".to_string(),
        })
        .await
        .expect("tenant");
    store
        .create_namespace(crate::model::Namespace {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            display_name: "Ns".to_string(),
        })
        .await
        .expect("namespace");
    let applied = store.member().handle.status().last_applied_index;
    let stream = || routed_stream("orders", crate::model::StreamRouting::Modulo);
    let refusals = [
        store.create_stream(stream()).await.map(drop),
        store.create_cache(incarnated_cache("c", 0)).await.map(drop),
        store
            .create_resources(vec![stream()], vec![])
            .await
            .map(drop),
    ];
    for refused in refusals {
        let err = refused.expect_err("refused");
        let api = crate::api::error::api_internal("failed to create", &err);
        assert_eq!(api.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(api.body.code, "not_ready");
    }
    assert_eq!(store.member().handle.status().last_applied_index, applied);

    store
        .member()
        .propose(MetaCommand::RecordClusterIdentity {
            group_id: "g-1".to_string(),
            shard_engine: "hybrid".to_string(),
        })
        .await
        .expect("record");
    assert!(!recorded(&store).await.adopts_existing);
    store.create_stream(stream()).await.expect("created");
}

/// A member that has not answered the version probe may be new, so a create
/// waits for the identity even though the level it reads is below 32. Only
/// once every member has answered and one is older does it go through
/// unmarked.
#[tokio::test]
async fn creates_wait_while_a_member_level_is_unknown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "One".to_string(),
        })
        .await
        .expect("tenant");
    store
        .create_namespace(crate::model::Namespace {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            display_name: "Ns".to_string(),
        })
        .await
        .expect("namespace");
    let version = Arc::new(std::sync::atomic::AtomicU16::new(SILENT));
    let addr = stub_member(Arc::clone(&version)).await;
    store
        .member()
        .handle
        .add_learner_without_waiting(2, addr)
        .await
        .expect("add member");
    // The level read before the member joined is served for a while.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) >= super::IDENTITY_LEVEL {
        assert!(
            std::time::Instant::now() < deadline,
            "the member never counted"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(store.member().handle.cluster_version_if_known().await, None);
    let stream = |name: &str| routed_stream(name, crate::model::StreamRouting::Modulo);

    let applied = store.member().handle.status().last_applied_index;
    let err = store
        .create_stream(stream("orders"))
        .await
        .expect_err("refused while the member is unknown");
    let api = crate::api::error::api_internal("failed to create", &err);
    assert_eq!(api.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(api.body.code, "not_ready");
    assert_eq!(store.member().handle.status().last_applied_index, applied);

    version.store(31, std::sync::atomic::Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().handle.cluster_version_if_known().await != Some(31) {
        assert!(std::time::Instant::now() < deadline, "never answered");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    store
        .create_stream(stream("orders"))
        .await
        .expect("created");
    assert_eq!(
        store.group_identity().await.expect("identity"),
        crate::store::identity::GroupIdentity::Pending
    );

    version.store(SILENT, std::sync::atomic::Ordering::SeqCst);
    store
        .member()
        .local()
        .expect("caught up")
        .apply_record_identity(crate::store::identity::ClusterIdentity::generate("hybrid"))
        .await;
    store.create_stream(stream("audit")).await.expect("created");
}

/// A member below level 33 could not apply the entry, so nothing is kept
/// and the read stays empty: a broker's gate then has no control-plane copy,
/// which holds a root rather than passes it. Kept once the member is there.
#[tokio::test]
async fn a_root_sequence_is_kept_only_at_level_33() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), ROOT_SEQUENCE_LEVEL - 1).await;
    let heard = crate::model::RootSequence {
        storage_id: "a".repeat(32),
        sequence: 4,
        incarnation: 1,
    };
    assert!(
        !store
            .record_root_sequence("broker-a", heard.clone())
            .await
            .expect("record")
    );
    assert_eq!(store.root_sequence("broker-a").await.expect("read"), None);

    version.store(ROOT_SEQUENCE_LEVEL, std::sync::atomic::Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !store
        .record_root_sequence("broker-a", heard.clone())
        .await
        .expect("record")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "never kept at level 33"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        store.root_sequence("broker-a").await.expect("read"),
        Some(heard)
    );
}

/// Below level 35 no acknowledgement is kept and the gate stays shut, even
/// at incarnation 0: a restore there does not raise the incarnation, so an
/// acknowledgement would vouch for nothing.
#[tokio::test]
async fn placement_acks_and_their_gate_wait_for_level_35() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), PLACEMENT_INCARNATION_LEVEL - 1).await;
    let registered = store
        .register_node(crate::store::contract::nodes::node("broker-a", 7001))
        .await
        .expect("register");
    let heard = crate::model::PlacementAck {
        incarnation: 0,
        node_incarnation: registered.status.incarnation,
    };
    let brokers = ["broker-a".to_string()];
    assert!(
        !store
            .record_placement_ack("broker-a", heard)
            .await
            .expect("record")
    );
    assert!(store.placement_acks().await.expect("read").is_empty());
    assert!(!store.placement_acked_by(&brokers).await.expect("gate"));

    version.store(
        PLACEMENT_INCARNATION_LEVEL,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !store.placement_acked_by(&brokers).await.expect("gate") {
        assert!(
            std::time::Instant::now() < deadline,
            "the gate never opened at level 35"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        store
            .record_placement_ack("broker-a", heard)
            .await
            .expect("record")
    );
}

/// A leader below the level would place tenant shards on an internal node,
/// so the registration waits for every member.
#[tokio::test]
async fn an_internal_registration_waits_for_level_44() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) =
        store_with_member_at(dir.path(), super::command::INTERNAL_ROLE_LEVEL - 1).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) != super::command::INTERNAL_ROLE_LEVEL - 1
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the member never counted"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut internal = crate::store::contract::nodes::node("core-a", 7001);
    internal.spec.labels.insert(
        felix_common::membership::NODE_ROLE_LABEL.to_string(),
        felix_common::membership::NODE_ROLE_INTERNAL.to_string(),
    );
    let refused = store.register_node(internal.clone()).await;
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );
    store
        .register_node(crate::store::contract::nodes::node("broker-a", 7002))
        .await
        .expect("an ordinary node still registers");

    // A restore carrying the role is held to the same level.
    let mut state = store.member().machine.store().export_state().await;
    state.nodes.push(("core-a".to_string(), internal.clone()));
    let import = MetaCommand::ImportState {
        fence_keys: false,
        state: Box::new(state),
        overwrite: true,
        mark_unplaced: true,
        raise_incarnation: false,
        lose_ordered: false,
    };
    assert_eq!(import.version(), super::command::INTERNAL_ROLE_LEVEL);
    let refused = store.member().propose(import).await;
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );

    version.store(
        super::command::INTERNAL_ROLE_LEVEL,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.register_node(internal.clone()).await.is_err() {
        assert!(
            std::time::Instant::now() < deadline,
            "never admitted at level 44"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A leader below the level would place durable shards on a node without
/// storage, so its registration waits for every member.
#[tokio::test]
async fn a_diskless_registration_waits_for_level_54() {
    let dir = tempfile::tempdir().expect("tempdir");
    let level = super::command::NO_STORAGE_LEVEL;
    let (store, version) = store_with_member_at(dir.path(), level - 1).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) != level - 1 {
        assert!(
            std::time::Instant::now() < deadline,
            "the member never counted"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut diskless = crate::store::contract::nodes::node("bare-a", 7001);
    diskless.spec.labels.insert(
        felix_common::membership::NODE_STORAGE_LABEL.to_string(),
        felix_common::membership::NODE_STORAGE_NONE.to_string(),
    );
    let refused = store.register_node(diskless.clone()).await;
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );
    store
        .register_node(crate::store::contract::nodes::node("broker-a", 7002))
        .await
        .expect("a node with storage still registers");

    let mut state = store.member().machine.store().export_state().await;
    state.nodes.push(("bare-a".to_string(), diskless.clone()));
    let import = MetaCommand::ImportState {
        fence_keys: false,
        state: Box::new(state),
        overwrite: true,
        mark_unplaced: true,
        raise_incarnation: false,
        lose_ordered: false,
    };
    assert_eq!(import.version(), level);

    version.store(level, std::sync::atomic::Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.register_node(diskless.clone()).await.is_err() {
        assert!(
            std::time::Instant::now() < deadline,
            "never admitted at level 54"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A member below level 34 would refuse a seal order and keep a hybrid
/// shard where the others hold a sealed one. So the order, the report and
/// the give-up are refused before the log while such a member is in the
/// group, and an entry that reaches the log anyway is refused as it applies.
#[tokio::test]
async fn a_switch_waits_for_every_member_at_its_level() {
    use crate::model::ShardState;
    use crate::store::contract::shards::{assignment, seed};
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), SWITCH_LEVEL - 1).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) != SWITCH_LEVEL - 1 {
        assert!(
            std::time::Instant::now() < deadline,
            "the member never counted"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    seed(store.as_ref()).await;
    let mut wanted = assignment(0, "broker-x");
    wanted.member_storage_ids = BTreeMap::from([(
        "broker-x".to_string(),
        "000102030405060708090a0b0c0d0e0f".to_string(),
    )]);
    store
        .put_shard_assignment(wanted.clone())
        .await
        .expect("assign");
    wanted.state = ShardState::Active;
    // A switch record a caller copied in is dropped before the log, so the
    // put is not raised to a level the group lacks.
    wanted.switch = Some(crate::model::ShardSwitch {
        generation: 1,
        sealer: "broker-x".to_string(),
        sealer_copy: None,
        report: None,
    });
    let active = store.put_shard_assignment(wanted).await.expect("activate");
    assert!(active.switch.is_none());
    let key = active.key.clone();

    let refused = store.seal_shard(&key, active.generation).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("version 34")),
        "{refused:?}"
    );
    let report = crate::model::SealReport {
        generation: active.generation,
        offset: 1,
        start: 0,
        digest: "ab".repeat(32),
        dead_letters: crate::model::SealedSideLog {
            start: 0,
            end: 0,
            digest: "ab".repeat(32),
        },
        cursors: crate::model::SealedSideLog {
            start: 0,
            end: 0,
            digest: "ab".repeat(32),
        },
        voters: BTreeMap::from([(
            "broker-x".to_string(),
            "000102030405060708090a0b0c0d0e0f".to_string(),
        )]),
    };
    let refused = store
        .accept_seal_report(&key, report.clone(), "broker-x")
        .await;
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );
    let refused = store
        .give_up_seal(&key, active.generation, "broker-x")
        .await;
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );
    // Past the proposer's check, the entry is still refused.
    for command in [
        MetaCommand::SealShard {
            key: key.clone(),
            expected_generation: active.generation,
        },
        MetaCommand::AcceptSealReport {
            key: key.clone(),
            report,
            sealer: "broker-x".to_string(),
            keep_ordered: false,
        },
        MetaCommand::GiveUpSeal {
            key: key.clone(),
            generation: active.generation,
            sealer: "broker-x".to_string(),
        },
    ] {
        let raw = crate::store::raft::command::encode_command(&command);
        let answer = store.member().handle.write(raw).await.expect("answered");
        let result = crate::store::raft::command::decode_result(&answer).expect("decodes");
        assert!(
            matches!(&result, Err(MetaError::Conflict(message)) if message.contains("version 34")),
            "{command:?}: {result:?}"
        );
    }
    assert_eq!(
        store.get_shard_assignment(&key).await.expect("assignment"),
        active
    );

    version.store(SWITCH_LEVEL, std::sync::atomic::Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let sealed = loop {
        match store.seal_shard(&key, active.generation).await {
            Ok(AssignmentWrite::Written(sealed)) => break sealed,
            other => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "not sealed after every member reported the level: {other:?}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };
    assert!(sealed.sealing().is_some());
}

/// Refused while any member's level is unknown or below 36: a member that
/// cannot apply it keeps no target where the others hold one.
#[tokio::test]
async fn a_raft_copy_id_waits_for_every_member_known_at_level_36() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), RAFT_TARGET_LEVEL - 1).await;
    let shared: &MetadataStore = store.as_ref();
    crate::store::contract::shards::on_streams_of_its_own(shared, async {
        let shard = crate::store::contract::raft_targets::switched(shared).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let process = shared.get_node("broker-x").await.expect("node").status;
        let refused = shared
            .record_raft_copy_id(
                &shard.key,
                "broker-x",
                process.registered_at_millis,
                process.incarnation,
                2,
                None,
                None,
            )
            .await;
        assert!(
            matches!(&refused, Err(StoreError::Conflict(_))),
            "proposed below level 36: {refused:?}"
        );
        // Raw bytes through the peer route skip the store's check; the
        // leader refuses them too.
        let raw = crate::store::raft::command::encode_command(&MetaCommand::RecordRaftCopyId {
            key: shard.key.clone(),
            node_id: "broker-x".to_string(),
            node_registered_at_millis: process.registered_at_millis,
            node_incarnation: process.incarnation,
            copy_id: 2,
            keep_ordered: false,
            shard_incarnation: None,
            hold_target: false,
            group_epoch: None,
            keep_seed: false,
            if_unreported: false,
            joint_top_up: false,
        });
        let answer = store.member().handle.write(raw).await.expect("answered");
        let result = crate::store::raft::command::decode_result(&answer).expect("decodes");
        assert!(
            matches!(&result, Err(MetaError::Conflict(message)) if message.contains("version 36")),
            "{result:?}"
        );
        assert_eq!(
            shared
                .get_shard_assignment(&shard.key)
                .await
                .expect("read")
                .raft
                .copy_ids()
                .get("broker-x"),
            None
        );

        version.store(RAFT_TARGET_LEVEL, std::sync::atomic::Ordering::SeqCst);
        loop {
            match shared
                .record_raft_copy_id(
                    &shard.key,
                    "broker-x",
                    process.registered_at_millis,
                    process.incarnation,
                    2,
                    None,
                    None,
                )
                .await
            {
                Ok(true) => break,
                other => assert!(
                    std::time::Instant::now() < deadline,
                    "still refused at level 36: {other:?}"
                ),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
}

/// A broker that reports epoch 0 records its copy id on a group at level
/// 46, as one that reports no epoch does; only a later epoch needs 47. A
/// rolling upgrade otherwise refuses every new broker's report and no new
/// group forms.
#[tokio::test]
async fn a_copy_id_at_epoch_zero_records_below_level_47() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, _version) = store_with_member_at(dir.path(), REFORM_RECORD_LEVEL - 1).await;
    let shared: &MetadataStore = store.as_ref();
    crate::store::contract::shards::on_streams_of_its_own(shared, async {
        let shard = crate::store::contract::raft_targets::switched(shared).await;
        let process = shared.get_node("broker-x").await.expect("node").status;
        let report = |group_epoch| {
            shared.record_raft_copy_id(
                &shard.key,
                "broker-x",
                process.registered_at_millis,
                process.incarnation,
                2,
                None,
                group_epoch,
            )
        };
        let refused = report(Some(1)).await;
        assert!(
            matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("version 47")),
            "epoch 1 below level 47: {refused:?}"
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            match report(Some(0)).await {
                Ok(true) => break,
                other => assert!(
                    std::time::Instant::now() < deadline,
                    "epoch 0 refused at level 46: {other:?}"
                ),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
}

/// Refused while any member's level is unknown or below 38, through the
/// store, the HTTP route (409 for the whole batch) and raw peer bytes alike.
#[tokio::test]
async fn raft_floors_wait_for_every_member_known_at_level_38() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), RAFT_FLOOR_LEVEL - 1).await;
    let keys = crate::auth::keys::generate_signing_keys().expect("keys");
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    let shared: &MetadataStore = store.as_ref();
    crate::store::contract::shards::on_streams_of_its_own(shared, async {
        let shard = crate::store::contract::raft_targets::switched(shared).await;
        let floors = vec![crate::store::contract::raft_floors::entry(&shard, 4, 1)];
        let refused = shared.record_raft_floors("broker-x", floors.clone()).await;
        assert!(
            matches!(&refused, Err(StoreError::Conflict(_))),
            "proposed below level 38: {refused:?}"
        );

        let post = || async {
            let request = Request::builder()
                .method("POST")
                .uri("/v1/nodes/broker-x/raft-floors")
                .header(
                    "authorization",
                    format!(
                        "Bearer {}",
                        crate::test_support::token(&keys, &["node.manage:node:broker-x"])
                    ),
                )
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({ "floors": floors }).to_string(),
                ))
                .expect("request");
            let state = crate::test_support::app_state_ready(Arc::clone(&store) as _);
            let response = crate::api::build_router(state)
                .oneshot(request)
                .await
                .expect("response");
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 1 << 20)
                .await
                .expect("body");
            (
                status,
                serde_json::from_slice::<serde_json::Value>(&body).expect("json"),
            )
        };
        assert_eq!(post().await.0, StatusCode::CONFLICT);

        // Raw bytes through the peer route skip the store's check; the
        // leader refuses them too.
        let raw = crate::store::raft::command::encode_command(&MetaCommand::RecordRaftFloors {
            node_id: "broker-x".to_string(),
            floors: floors.clone(),
            mark_formed: false,
            vouched_voters: false,
            note_leader: false,
            native_floor: false,
        });
        let answer = store.member().handle.write(raw).await.expect("answered");
        let result = crate::store::raft::command::decode_result(&answer).expect("decodes");
        assert!(
            matches!(&result, Err(MetaError::Conflict(message)) if message.contains("version 38")),
            "{result:?}"
        );
        assert_eq!(
            shared
                .get_shard_assignment(&shard.key)
                .await
                .expect("read")
                .raft
                .floor(),
            None
        );

        version.store(RAFT_FLOOR_LEVEL, std::sync::atomic::Ordering::SeqCst);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            match post().await {
                (StatusCode::OK, body) => {
                    assert_eq!(body["raised"], 1, "{body}");
                    break;
                }
                other => assert!(
                    std::time::Instant::now() < deadline,
                    "still refused at level 38: {other:?}"
                ),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            shared
                .get_shard_assignment(&shard.key)
                .await
                .expect("read")
                .raft
                .floor()
                .map(|floor| floor.index),
            Some(4)
        );
    })
    .await;
}

/// A report's next offset is left out below level 60, where a member would
/// refuse the entry, and kept from 60 on.
#[tokio::test]
async fn a_floor_keeps_the_next_offset_only_at_level_60() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), RAFT_OFFSET_FLOOR_LEVEL - 1).await;
    let shared: &MetadataStore = store.as_ref();
    crate::store::contract::shards::on_streams_of_its_own(shared, async {
        let shard = crate::store::contract::raft_targets::switched(shared).await;
        let report = |index| crate::model::RaftFloorReport {
            next_offset: Some(index - 3),
            ..crate::store::contract::raft_floors::entry(&shard, index, 1)
        };
        let held = || async {
            shared
                .get_shard_assignment(&shard.key)
                .await
                .expect("read")
                .raft
                .floor()
                .map(|floor| (floor.index, floor.next_offset))
        };
        shared
            .record_raft_floors("broker-x", vec![report(10)])
            .await
            .expect("below 60");
        assert_eq!(held().await, Some((10, None)));

        version.store(RAFT_OFFSET_FLOOR_LEVEL, std::sync::atomic::Ordering::SeqCst);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut index = 11;
        while held().await.and_then(|(_, next)| next).is_none() {
            assert!(
                std::time::Instant::now() < deadline,
                "no next offset at level 60"
            );
            shared
                .record_raft_floors("broker-x", vec![report(index)])
                .await
                .expect("at 60");
            index += 1;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // The first report that carries one keeps the higher of it and one
        // past the offset floor.
        assert_eq!(held().await, Some((index - 1, Some(index - 1))));
        shared
            .record_raft_floors("broker-x", vec![report(index + 10)])
            .await
            .expect("at 60");
        assert_eq!(held().await, Some((index + 10, Some(index + 7))));
    })
    .await;
}

/// A shard that started on Raft keeps no floor below level 62, where a
/// member would keep none, and keeps one from 62 on.
#[tokio::test]
async fn a_shard_started_on_raft_keeps_its_floor_only_at_level_62() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    store
        .member()
        .local()
        .expect("caught up")
        .apply_record_identity(crate::store::identity::ClusterIdentity::generate("raft"))
        .await;
    let (store, version) = with_member_at(store, RAFT_NATIVE_FLOOR_LEVEL - 1).await;
    let shared: &MetadataStore = store.as_ref();
    crate::store::contract::shards::on_streams_of_its_own(shared, async {
        let shard = crate::store::contract::raft_targets::held_set(shared).await;
        let report = |index| crate::store::contract::raft_floors::entry(&shard, index, 1);
        let held = || async {
            shared
                .get_shard_assignment(&shard.key)
                .await
                .expect("read")
                .raft
                .floor()
                .map(|floor| floor.index)
        };
        shared
            .record_raft_floors("broker-x", vec![report(10)])
            .await
            .expect("below 62");
        assert_eq!(held().await, None);

        version.store(RAFT_NATIVE_FLOOR_LEVEL, std::sync::atomic::Ordering::SeqCst);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut index = 11;
        while held().await.is_none() {
            assert!(std::time::Instant::now() < deadline, "no floor at level 62");
            shared
                .record_raft_floors("broker-x", vec![report(index)])
                .await
                .expect("at 62");
            index += 1;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(held().await, Some(index - 1));
    })
    .await;
}

/// A re-form base's offsets are left out below level 61, where a member
/// would refuse the entry, and kept from 61 on.
#[tokio::test]
async fn a_reform_base_keeps_its_offsets_only_at_level_61() {
    for (level, kept) in [
        (RAFT_EPOCH_OFFSETS_LEVEL - 1, false),
        (RAFT_EPOCH_OFFSETS_LEVEL, true),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _version) = raft_store_with_member_at(dir.path(), level).await;
        let shared: &MetadataStore = store.as_ref();
        crate::store::contract::shards::on_streams_of_its_own(shared, async {
            let shard = crate::store::contract::raft_targets::held_set(shared).await;
            shared.delete_node("broker-z").await.expect("deregister");
            let mut start = crate::store::contract::reform_epochs::start(&shard, 0, 10);
            start.base.first_offset = Some(10);
            start.base.lost_end = Some(9);
            let written = shared
                .start_reformed_epoch(&shard.key, start)
                .await
                .expect("epoch 1");
            let base = written.raft.bases().expect("bases").bases[0];
            let offsets = (base.first_offset, base.lost_end);
            if kept {
                assert_eq!(offsets, (Some(10), Some(9)), "at {level}");
            } else {
                assert_eq!(offsets, (None, None), "at {level}");
            }
        })
        .await;
    }
}

/// A re-form base whose `first_offset` differs from `first_index` is refused
/// below level 61, because dropping it would start the epoch at `first_index`.
#[tokio::test]
async fn a_reform_base_with_divergent_first_offset_is_refused_below_level_61() {
    for (level, ok) in [
        (RAFT_EPOCH_OFFSETS_LEVEL - 1, false),
        (RAFT_EPOCH_OFFSETS_LEVEL, true),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _version) = raft_store_with_member_at(dir.path(), level).await;
        let shared: &MetadataStore = store.as_ref();
        crate::store::contract::shards::on_streams_of_its_own(shared, async {
            let shard = crate::store::contract::raft_targets::held_set(shared).await;
            shared.delete_node("broker-z").await.expect("deregister");
            if ok {
                let offsets = felix_common::fleet::RAFT_REFORM_OFFSETS.name();
                for (id, port) in [("broker-x", 7596), ("broker-y", 7597)] {
                    let mut n = shared.get_node(id).await.expect("node");
                    n.status.features.insert(offsets.to_string());
                    let _ = port;
                    shared.register_node(n).await.expect("re-register");
                }
                shared
                    .finalize_fleet_feature(offsets)
                    .await
                    .expect("finalize offsets");
            }
            let mut start = crate::store::contract::reform_epochs::start(&shard, 0, 10);
            start.base.first_offset = Some(25);
            start.base.lost_end = Some(20);
            let result = shared.start_reformed_epoch(&shard.key, start).await;
            if ok {
                let written = result.expect("epoch 1");
                let base = written.raft.bases().expect("bases").bases[0];
                assert_eq!((base.first_offset, base.lost_end), (Some(25), Some(20)));
            } else {
                assert!(
                    matches!(result, Err(StoreError::Conflict(ref why)) if why.contains("metadata version 61")),
                    "at {level}: {result:?}"
                );
                let after = shared.get_shard_assignment(&shard.key).await.expect("shard");
                assert_eq!(after.group_epoch(), 0, "epoch was not written at {level}");
            }
        })
        .await;
    }
}

/// A re-form's start that needs a new epoch target is refused below level 64
/// (leaving the epoch unwritten), while one whose target already names the
/// copies held succeeds. At level 64 the new target is written.
#[tokio::test]
async fn a_reform_writes_its_epochs_target_only_at_level_64() {
    for (level, settled) in [
        (REFORM_TARGET_LEVEL - 1, false),
        (REFORM_TARGET_LEVEL, true),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _version) = raft_store_with_member_at(dir.path(), level).await;
        let shared: &MetadataStore = store.as_ref();
        crate::store::contract::shards::on_streams_of_its_own(shared, async {
            let (held, plan) =
                crate::store::contract::reform_epochs::reopened_under_new_copy_ids(shared).await;
            let result = shared.start_reformed_epoch(&held.key, plan).await;
            if settled {
                let written = result.expect("epoch 1");
                let named = written
                    .raft
                    .target()
                    .and_then(|target| target.members.get("broker-x").copied());
                assert_eq!(named, Some(51), "at {level}");
            } else {
                assert!(
                    matches!(result, Err(StoreError::Conflict(ref why)) if why.contains("metadata version 64")),
                    "at {level}: {result:?}"
                );
                let after = shared.get_shard_assignment(&held.key).await.expect("shard");
                assert_eq!(after.group_epoch(), 0, "epoch was not written at {level}");
                let named = after
                    .raft
                    .target()
                    .and_then(|target| target.members.get("broker-x").copied());
                assert_eq!(named, Some(41), "old target stayed at {level}");
            }
        })
        .await;
    }
}

/// A placement vouch sets `if_unreported`, which is refused below level 71
/// and at level 71 records only when the broker has no copy id recorded yet.
#[tokio::test]
async fn a_vouched_copy_id_waits_for_level_71_and_refuses_an_already_reported_seat() {
    for (level, allowed) in [
        (super::VOUCH_COPY_ID_LEVEL - 1, false),
        (super::VOUCH_COPY_ID_LEVEL, true),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _version) = raft_store_with_member_at(dir.path(), level).await;
        let shared: &MetadataStore = store.as_ref();
        crate::store::contract::shards::on_streams_of_its_own(shared, async {
            let held = crate::store::contract::raft_targets::held_set(shared).await;
            let mut formed = crate::store::contract::raft_floors::entry(&held, 1, 1);
            let mut voters = held.raft.target().cloned().expect("target").members;
            voters.insert("broker-z".to_string(), 43);
            formed.voters = Some(voters);
            shared
                .record_raft_floors("broker-x", vec![formed])
                .await
                .expect("floors");
            let mut moved = held.clone();
            moved.replicas = vec!["broker-z".to_string()];
            shared.put_shard_assignment(moved).await.expect("move");
            let process = shared.get_node("broker-z").await.expect("node").status;
            let result = shared
                .vouch_raft_copy_id(
                    &held.key,
                    "broker-z",
                    process.registered_at_millis,
                    process.incarnation,
                    43,
                    Some(held.incarnation),
                    Some(held.group_epoch()),
                )
                .await;
            if allowed {
                assert_eq!(result.ok(), Some(true), "at {level}");
                let repeat = shared
                    .vouch_raft_copy_id(
                        &held.key,
                        "broker-z",
                        process.registered_at_millis,
                        process.incarnation,
                        44,
                        Some(held.incarnation),
                        Some(held.group_epoch()),
                    )
                    .await;
                assert!(
                    matches!(repeat, Err(StoreError::Conflict(ref why)) if why.contains("already reported")),
                    "at {level}: {repeat:?}"
                );
                let after = shared.get_shard_assignment(&held.key).await.expect("shard");
                assert_eq!(after.raft.copy_ids().get("broker-z"), Some(&43));
            } else {
                assert!(
                    matches!(result, Err(StoreError::Conflict(ref why)) if why.contains("metadata version 71")),
                    "at {level}: {result:?}"
                );
                let after = shared.get_shard_assignment(&held.key).await.expect("shard");
                assert!(!after.raft.copy_ids().contains_key("broker-z"));
            }
        })
        .await;
    }
}

/// A 1-voter to 3-member joint top-up is refused below level 72 (half of
/// next set) and accepted at level 72 (half of reported voters), settling the
/// three-member target (#3296).
#[tokio::test]
async fn a_joint_top_up_from_one_voter_to_three_waits_for_level_72() {
    for (level, allowed) in [
        (super::JOINT_TOP_UP_LEVEL - 1, false),
        (super::JOINT_TOP_UP_LEVEL, true),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _version) = raft_store_with_member_at(dir.path(), level).await;
        let shared: &MetadataStore = store.as_ref();
        crate::store::contract::shards::on_streams_of_its_own(shared, async {
            let held = crate::store::contract::raft_targets::held_set(shared).await;
            let mut formed = crate::store::contract::raft_floors::entry(&held, 1, 1);
            // Report only broker-x voting (matching a 1-voter RF 3 shard).
            formed.voters = Some(std::collections::BTreeMap::from([(
                "broker-x".to_string(),
                41,
            )]));
            shared
                .record_raft_floors("broker-x", vec![formed])
                .await
                .expect("floors");
            let mut grown = held.clone();
            grown.replicas = vec!["broker-y".to_string(), "broker-z".to_string()];
            let move_result = shared.put_shard_assignment(grown).await;
            if allowed {
                let written = move_result.expect("1 -> 3 allowed at level 72");
                assert_eq!(written.replicas.len(), 2);
                for (node, copy_id) in [("broker-x", 41), ("broker-y", 42), ("broker-z", 43)] {
                    let process = shared.get_node(node).await.expect("node").status;
                    shared
                        .record_raft_copy_id(
                            &held.key,
                            node,
                            process.registered_at_millis,
                            process.incarnation,
                            copy_id,
                            Some(held.incarnation),
                            Some(held.group_epoch()),
                        )
                        .await
                        .expect("copy id");
                }
                let after = shared.get_shard_assignment(&held.key).await.expect("shard");
                let target = after.raft.target().expect("three-member target settled");
                assert_eq!(target.members.len(), 3, "{target:?}");
            } else {
                assert!(
                    matches!(move_result, Err(StoreError::Conflict(_))),
                    "at {level}: {move_result:?}"
                );
            }
        })
        .await;
    }
}

/// An unformed epoch-0 RF 3 shard with one broker stays refused at both level
/// 71 and 72, while an abandoned epoch-1 shard placed on one leader accepts
/// its copy id report at level 72 and refuses it below level 72 (#3296).
#[tokio::test]
async fn a_short_set_reports_copy_id_past_epoch_zero_at_level_72() {
    use crate::model::{AbandonEpochStart, NodeLifecycle, PlacementAck};
    for (level, allowed) in [
        (super::JOINT_TOP_UP_LEVEL - 1, false),
        (super::JOINT_TOP_UP_LEVEL, true),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _version) = raft_store_with_member_at(dir.path(), level).await;
        let shared: &MetadataStore = store.as_ref();
        crate::store::contract::shards::on_streams_of_its_own(shared, async {
            crate::store::contract::shards::next_stream();
            crate::store::contract::shards::seed_with_replicas(shared, 3).await;
            let inc = shared.placement_incarnation().await.expect("incarnation");
            for node in ["broker-x", "broker-y"] {
                let heard = PlacementAck {
                    incarnation: inc,
                    node_incarnation: shared
                        .get_node(node)
                        .await
                        .expect("node")
                        .status
                        .incarnation,
                };
                shared.record_placement_ack(node, heard).await.expect("ack");
            }
            let shard = shared
                .put_shard_assignment(crate::store::contract::shards::assignment(0, "broker-x"))
                .await
                .expect("assign");

            // Unformed epoch-0 short set: always refused.
            let bx = shared.get_node("broker-x").await.expect("node").status;
            let unformed = shared
                .record_raft_copy_id(
                    &shard.key,
                    "broker-x",
                    bx.registered_at_millis,
                    bx.incarnation,
                    11,
                    Some(shard.incarnation),
                    None,
                )
                .await;
            assert!(
                matches!(unformed, Err(StoreError::Conflict(_))),
                "at {level}: {unformed:?}"
            );

            // Abandon onto broker-y at epoch 1 (placed = 1 < RF 3, formed = None).
            shared
                .set_node_lifecycle("broker-x", NodeLifecycle::Down)
                .await
                .expect("down");
            shared.declare_node_dead("broker-x").await.expect("dead");
            let abandoned = shared
                .abandon_raft_epoch(
                    &shard.key,
                    AbandonEpochStart {
                        incarnation: shard.incarnation,
                        expected_epoch: shard.group_epoch(),
                        expected_generation: shard.generation,
                        leader: "broker-y".to_string(),
                        planned_at_millis: 1_800_000_000_000,
                        offset_gap: felix_storage::raft_copy::DEFAULT_OFFSET_GAP,
                        offsets: false,
                    },
                )
                .await
                .expect("abandon");
            let by = shared.get_node("broker-y").await.expect("node").status;
            let report = shared
                .record_raft_copy_id(
                    &abandoned.key,
                    "broker-y",
                    by.registered_at_millis,
                    by.incarnation,
                    99,
                    Some(abandoned.incarnation),
                    Some(1),
                )
                .await;
            if allowed {
                assert!(report.expect("epoch 1 accepted at 72"));
                let after = shared
                    .get_shard_assignment(&abandoned.key)
                    .await
                    .expect("shard");
                let target = after.raft.target().expect("seed target settled");
                assert_eq!(target.members.get("broker-y"), Some(&99));
            } else {
                assert!(
                    matches!(report, Err(StoreError::Conflict(_))),
                    "at {level}: {report:?}"
                );
            }
        })
        .await;
    }
}

/// On a store of its own: other node contracts enable fleet features.
#[tokio::test]
async fn satisfies_the_declared_dead_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = single_node_store(dir.path()).await;
    crate::store::contract::declared_dead::run_declared_dead_contract(store).await;
}

/// Refused while any member is below level 42, through the store and raw
/// peer bytes alike; at 42 the operator route records it, the record travels
/// in a snapshot, and every member refuses the dead directory's registration.
#[tokio::test]
async fn a_dead_declaration_waits_for_level_42_and_travels_in_snapshots() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), DECLARE_DEAD_LEVEL - 1).await;
    let keys = crate::auth::keys::generate_signing_keys().expect("keys");
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    let mut gone = crate::store::contract::nodes::node("gone", 7201);
    gone.status.storage_id = Some("a".repeat(32));
    store.register_node(gone.clone()).await.expect("register");
    store
        .set_node_lifecycle("gone", crate::model::NodeLifecycle::Down)
        .await
        .expect("down");

    let refused = store.declare_node_dead("gone").await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(_))),
        "proposed below level 42: {refused:?}"
    );
    let raw = crate::store::raft::command::encode_command(&MetaCommand::DeclareNodeDead {
        unstored: false,
        node_id: "gone".to_string(),
    });
    let answer = store.member().handle.write(raw).await.expect("answered");
    let result = crate::store::raft::command::decode_result(&answer).expect("decodes");
    assert!(
        matches!(&result, Err(MetaError::Conflict(message)) if message.contains("version 42")),
        "{result:?}"
    );
    assert!(store.declared_dead().await.expect("list").is_empty());

    version.store(DECLARE_DEAD_LEVEL, std::sync::atomic::Ordering::SeqCst);
    let post = || async {
        let request = Request::builder()
            .method("POST")
            .uri("/v1/nodes/gone/declare-dead")
            .header(
                "authorization",
                format!(
                    "Bearer {}",
                    crate::test_support::token(&keys, &["node.manage:cluster:*"])
                ),
            )
            .body(Body::empty())
            .expect("request");
        let state = crate::test_support::app_state_ready(Arc::clone(&store) as _);
        crate::api::build_router(state)
            .oneshot(request)
            .await
            .expect("response")
            .status()
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while post().await != StatusCode::OK {
        assert!(
            std::time::Instant::now() < deadline,
            "still refused at level 42"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let declared = crate::model::DeclaredDead {
        node_id: "gone".to_string(),
        storage_id: "a".repeat(32),
    };
    assert!(matches!(
        store.register_node(gone.clone()).await,
        Err(StoreError::Conflict(_))
    ));

    let restored = MetadataStore::in_memory(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    });
    restored
        .import_state(store.member().machine.store().export_state().await, false)
        .await
        .expect("import");
    assert_eq!(
        restored.declared_dead().await.expect("list"),
        vec![declared]
    );
    assert!(matches!(
        restored.register_node(gone).await,
        Err(StoreError::Conflict(_))
    ));
}

/// An export holding one tenant, as an operator would restore it.
async fn one_tenant_export() -> crate::store::export::ExportedState {
    let seed = MetadataStore::in_memory(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    });
    seed.create_tenant(Tenant {
        tenant_id: "restored".to_string(),
        display_name: "Restored".to_string(),
    })
    .await
    .expect("tenant");
    seed.applied_state().export_state().await
}

/// The operator's import is written by the leader and refused over a store
/// that holds state unless it says `overwrite`.
#[tokio::test]
async fn the_leader_takes_an_operator_import() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    let state = one_tenant_export().await;
    assert_eq!(
        store
            .import_state(state.clone(), false)
            .await
            .expect("import"),
        crate::store::ImportOutcome::Imported
    );
    assert!(store.tenant_exists("restored").await.expect("read"));
    assert!(matches!(
        store.import_state(state.clone(), false).await,
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store.import_state(state, true).await.expect("overwrite"),
        crate::store::ImportOutcome::Imported
    );
}

/// **An operator's restore leaves a cluster that is not new** (#1774): the
/// import raises the placement incarnation, so the first broker to register
/// after it finalizes nothing, whatever the backup held.
#[tokio::test]
async fn an_operator_import_makes_the_store_not_new() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = unrecorded_store(dir.path()).await;
    assert!(
        crate::cluster::fleet::never_placed(&store)
            .await
            .expect("read")
    );
    store
        .import_state(one_tenant_export().await, false)
        .await
        .expect("import");
    assert!(
        !crate::cluster::fleet::never_placed(&store)
            .await
            .expect("read"),
        "a restored store reads as new"
    );
}

/// A member that does not lead writes nothing and says so. It must not
/// forward: the peer route that would carry it refuses imports, so a member
/// never relays a whole-store replacement for the operator.
#[tokio::test]
async fn a_member_that_does_not_lead_refuses_an_import() {
    let dir = tempfile::tempdir().expect("tempdir");
    let inner = Arc::new(InMemoryStore::new(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    }));
    let machine = Arc::new(MetadataStateMachine::new(Arc::clone(&inner)));
    let settings = RaftSettings::new(
        1,
        dir.path().into(),
        crate::raft::PeerSecurity {
            cluster_id: "test-cluster".to_string(),
            token: Some("0123456789abcdef0123456789abcdef".to_string()),
            previous_token: None,
            next_token: None,
            tls: None,
        },
    );
    // Never initialized, so it leads nothing.
    let handle = RaftHandle::start(settings, Arc::clone(&machine) as Arc<dyn AppStateMachine>)
        .await
        .expect("start raft");
    let store = Arc::new(MetadataStore::raft(handle, machine));
    let started = std::time::Instant::now();
    assert_eq!(
        store
            .import_state(one_tenant_export().await, false)
            .await
            .expect("answered"),
        crate::store::ImportOutcome::NotLeader { leader: None }
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "waited on a write it must not make"
    );
    assert!(inner.is_unused().await, "a follower wrote the import");

    // Through the bootstrap listener: 421, naming no leader.
    let mut state = crate::test_support::app_state_ready(store);
    state.bootstrap_enabled = true;
    state.operator_token_digests = vec![{
        use sha2::Digest;
        sha2::Sha256::digest(b"operator-token").into()
    }];
    let body = serde_json::to_vec(&serde_json::json!({
        "state": one_tenant_export().await,
        "overwrite": false,
    }))
    .expect("body");
    let request = |token: Option<&str>| {
        let mut request = axum::http::Request::builder()
            .method("POST")
            .uri("/internal/bootstrap/import-state")
            .header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header(crate::api::bootstrap::OPERATOR_TOKEN_HEADER, token);
        }
        request
            .body(axum::body::Body::from(body.clone()))
            .expect("request")
    };
    let router = crate::api::build_bootstrap_router(state);
    let anonymous = tower::ServiceExt::oneshot(router.clone(), request(None))
        .await
        .expect("serve");
    assert_eq!(anonymous.status(), axum::http::StatusCode::UNAUTHORIZED);
    let answered = tower::ServiceExt::oneshot(router, request(Some("operator-token")))
        .await
        .expect("serve");
    assert_eq!(
        answered.status(),
        axum::http::StatusCode::MISDIRECTED_REQUEST
    );
    assert!(inner.is_unused().await, "a follower wrote the import");
}

/// **Below level 53 an explicit revocation is the one older builds write.**
/// It still refuses the principal's broker tokens, and records no assertion
/// cutoff a member below the level would drop. At the level it records one.
#[tokio::test]
async fn an_explicit_revocation_keeps_its_assertion_cutoff_for_its_level() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), ASSERTION_CUTOFF_LEVEL - 1).await;
    store
        .revoke_principals_explicitly("t1", vec!["alice".into()], 100)
        .await
        .expect("revoke below the level");
    assert_eq!(
        store.principal_cutoffs("t1", "alice").await.expect("read"),
        crate::store::PrincipalCutoffs {
            tokens: Some(100),
            assertions: None,
        }
    );

    version.store(
        crate::store::raft::command::METADATA_VERSION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        store
            .revoke_principals_explicitly("t1", vec!["alice".into()], 200)
            .await
            .expect("revoke");
        let cutoffs = store.principal_cutoffs("t1", "alice").await.expect("read");
        if cutoffs.assertions == Some(200) {
            assert_eq!(cutoffs.tokens, Some(200));
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no assertion cutoff once every member reported the level: {cutoffs:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A member below metadata level 55 would refuse the entry and keep the old
/// epoch where the others start the next one, so the store does not propose
/// a group of one's self re-form until every member can apply it.
#[tokio::test]
async fn a_self_reform_is_refused_below_level_55() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, _version) = store_with_member_at(dir.path(), 54).await;
    let key = crate::model::ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        kind: crate::model::ShardKind::Stream,
    };
    let start = crate::model::ReformEpochStart {
        incarnation: 1,
        expected_epoch: 0,
        planned_floor: None,
        base: crate::model::RaftEpochBase {
            base_last: None,
            first_index: 1,
            first_offset: None,
            lost_end: None,
        },
        voters: [("broker-a".to_string(), 7)].into(),
        dead: Default::default(),
        starts: Default::default(),
    };
    let refused = store.start_alone_epoch(&key, "broker-a", start).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(why)) if why.contains("below metadata version 55")),
        "{refused:?}"
    );
}

/// An app state on `store` where `p:user` of `t1` may read.
async fn refresh_fixture(store: &Arc<MetadataStore>) -> crate::api::AppState {
    store.ensure_signing_key_current("t1").await.expect("keys");
    store
        .add_rbac_policy(
            "t1",
            crate::auth::rbac::policy_store::PolicyRule {
                subject: "p:user".to_string(),
                object: "stream:t1/ns/feed".to_string(),
                action: "stream.subscribe".to_string(),
            },
        )
        .await
        .expect("policy");
    crate::test_support::app_state_ready(store.clone())
}

/// Exchanges a stand-in IdP token for `p:user`, with a 100-second refresh
/// limit, and returns the refresh token.
async fn exchange_for_chain(state: &crate::api::AppState) -> String {
    let now = crate::auth::refresh::now_secs();
    let assertion = crate::auth::exchange::Assertion {
        issued_at: now - 1,
        expires_at: now + 3600,
        refresh_ttl_cap: Some(100),
    };
    let minted = crate::auth::exchange::mint_for_assertion(
        state,
        "t1",
        "p:user",
        &[],
        &crate::auth::exchange::TokenExchangeRequest::default(),
        crate::auth::felix_token::BROKER_AUDIENCE,
        None,
        Some(&assertion),
    )
    .await
    .expect("exchange");
    minted.refresh_token.expect("refresh token")
}

/// Refreshes `presented` and returns the replacement.
async fn refresh_chain(state: &crate::api::AppState, presented: String) -> String {
    let axum::Json(refreshed) = crate::auth::refresh::refresh_token_handler(
        axum::extract::Path("t1".to_string()),
        axum::extract::State(state.clone()),
        None,
        axum::Json(crate::auth::refresh::TokenRefreshRequest {
            refresh_token: presented,
            audience: None,
        }),
    )
    .await
    .expect("refresh");
    refreshed.refresh_token
}

async fn chain_record(store: &MetadataStore, presented: &str) -> RefreshToken {
    let (token_id, _) = crate::auth::refresh_token::split(presented).expect("token");
    store
        .peek_refresh_token("t1", token_id)
        .await
        .expect("peek")
        .expect("stored")
}

/// **Below level 59 an exchanged refresh chain is stored without its fixed
/// end and slides** (#3600). The drop is settled at the level the write is
/// gated on, so the entry carries no `chain_expires_at_secs` and every
/// member applies the same record. Once every member reports 59, a new
/// exchange keeps the end.
#[tokio::test]
async fn an_exchanged_chain_slides_until_every_member_keeps_its_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 58).await;
    let state = refresh_fixture(&store).await;

    let presented = exchange_for_chain(&state).await;
    let first = chain_record(&store, &presented).await;
    assert_eq!(first.chain_expires_at_secs, None);
    let next = chain_record(&store, &refresh_chain(&state, presented).await).await;
    assert!(
        next.expires_at_secs > first.expires_at_secs,
        "the chain slid"
    );
    assert_eq!(next.chain_expires_at_secs, None);
    assert!(store.member().machine.levels_used() < 59);

    version.store(59, std::sync::atomic::Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) < 59 {
        assert!(std::time::Instant::now() < deadline, "level never read");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let fixed = chain_record(&store, &exchange_for_chain(&state).await).await;
    assert_eq!(fixed.chain_expires_at_secs, Some(fixed.expires_at_secs));
    assert_eq!(store.member().machine.levels_used(), 59);
}

/// **A member that has not answered since this process started does not
/// cost a chain its fixed end** (#3600). This process's probe cache counts
/// such a member at 0, but the gate counts it at the join floor, which a
/// level-59 entry already raised: an exchange still stores the end, and a
/// rotation of a fixed chain keeps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_member_does_not_drop_a_fixed_chain_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 59).await;
    let state = refresh_fixture(&store).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) < 59 {
        assert!(std::time::Instant::now() < deadline, "level never read");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let presented = exchange_for_chain(&state).await;
    let first = chain_record(&store, &presented).await;
    assert_eq!(first.chain_expires_at_secs, Some(first.expires_at_secs));

    // As after a restart with the peer down: it has never answered.
    version.store(SILENT, std::sync::atomic::Ordering::SeqCst);
    store.member().handle.forget_reported_versions();
    assert_eq!(store.member().handle.cluster_version().await, 0);
    assert_eq!(store.member().group_level().await.expect("level"), 59);

    let fixed = chain_record(&store, &exchange_for_chain(&state).await).await;
    assert_eq!(fixed.chain_expires_at_secs, Some(fixed.expires_at_secs));
    let next = chain_record(&store, &refresh_chain(&state, presented).await).await;
    assert_eq!(next.chain_expires_at_secs, first.chain_expires_at_secs);
    assert!(next.expires_at_secs <= first.expires_at_secs);
}

/// **A refresh the level refuses answers 409 and spends nothing** (#3600),
/// like the exchange. A fixed chain is never rotated into a record an older
/// member would drop the end from, so while a member reports below 59 the
/// refresh is refused before anything is written, and the same token works
/// once the member is back at 59.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refresh_refused_for_the_level_is_a_conflict_and_keeps_the_token() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, version) = store_with_member_at(dir.path(), 59).await;
    let state = refresh_fixture(&store).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) < 59 {
        assert!(std::time::Instant::now() < deadline, "level never read");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let presented = exchange_for_chain(&state).await;

    version.store(58, std::sync::atomic::Ordering::SeqCst);
    store.member().handle.forget_reported_versions();
    assert_eq!(store.member().group_level().await.expect("level"), 58);
    let Err(refused) = crate::auth::refresh::refresh_token_handler(
        axum::extract::Path("t1".to_string()),
        axum::extract::State(state.clone()),
        None,
        axum::Json(crate::auth::refresh::TokenRefreshRequest {
            refresh_token: presented.clone(),
            audience: None,
        }),
    )
    .await
    else {
        panic!("a refresh below the level was answered");
    };
    assert_eq!(refused.status, axum::http::StatusCode::CONFLICT);
    assert!(
        chain_record(&store, &presented)
            .await
            .is_live(crate::auth::refresh::now_secs())
    );

    version.store(59, std::sync::atomic::Ordering::SeqCst);
    store.member().handle.forget_reported_versions();
    refresh_chain(&state, presented).await;
}

/// A standalone store and a one-member group end in the same state after the
/// same writes: both run the one apply function.
#[tokio::test]
async fn a_group_and_a_standalone_store_apply_the_same_writes_alike() {
    use crate::store::contract::parity::{comparable_state, run_write_sequence};

    let dir = tempfile::tempdir().expect("tempdir");
    let group = single_node_store(dir.path()).await;
    let alone = MetadataStore::in_memory(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    });
    // What the leader's start loop does; a standalone store starts its
    // counter when made.
    group.start_tenant_key_counter().await.expect("start");
    let from_group = run_write_sequence(group.as_ref()).await;
    let from_alone = run_write_sequence(&alone).await;
    assert_eq!(from_group, from_alone);
    assert_eq!(
        comparable_state(group.as_ref()).await,
        comparable_state(&alone).await
    );
}

/// **Storage usage checkpoints survive control-plane snapshots and leader
/// changes even with every broker down, do not appear in backup exports, wait
/// for metadata level 73, and are pruned when a stream is deleted** (#2804).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn storage_usage_checkpoint_survives_leader_change_and_snapshot_not_backup() {
    use crate::model::{ShardAssignment, ShardKey, ShardKind, ShardState, StreamKey};
    use crate::store::storage_usage::{
        MIN_SHARD_STORAGE_BYTES, ShardStorageReport, StorageUsageReportRequest,
    };

    const MIB: u64 = MIN_SHARD_STORAGE_BYTES;
    const SID: &str = "0123456789abcdef0123456789abcdef";

    // 1. Below level 73, reports work in memory without writing a checkpoint.
    let old_dir = tempfile::tempdir().expect("tempdir");
    let (old_store, old_ver) =
        store_with_member_at(old_dir.path(), super::STORAGE_USAGE_CHECKPOINT_LEVEL - 1).await;
    let mut orders = routed_stream("orders", Default::default());
    orders.durable = true;
    orders.shards = 1;
    orders.replication_factor = 3;
    old_store.create_stream(orders).await.expect("stream");
    let mut node_x = crate::store::contract::nodes::node("broker-x", 7401);
    node_x.status.storage_id = Some(SID.to_string());
    let reg = old_store.register_node(node_x).await.expect("register x");
    old_store
        .register_node(crate::store::contract::nodes::node("broker-y", 7402))
        .await
        .expect("register y");
    old_store
        .register_node(crate::store::contract::nodes::node("broker-z", 7403))
        .await
        .expect("register z");
    let stream = old_store
        .get_stream(&StreamKey {
            tenant_id: "t1".into(),
            namespace: "ns".into(),
            stream: "orders".into(),
        })
        .await
        .expect("stream");
    old_store
        .put_shard_assignment(ShardAssignment {
            key: ShardKey {
                tenant_id: "t1".into(),
                namespace: "ns".into(),
                stream: "orders".into(),
                kind: ShardKind::Stream,
                shard: 0,
            },
            leader: "broker-x".into(),
            replicas: vec!["broker-y".into(), "broker-z".into()],
            generation: 1,
            state: ShardState::Active,
            successor: None,
            joining: None,
            move_started_at_millis: None,
            move_reason: None,
            incarnation: stream.incarnation,
            fence_storage_ids: Default::default(),
            member_storage_ids: Default::default(),
            learners: Default::default(),
            pending_set: None,
            previous_generation: None,
            placed: None,
            switch: None,
            raft: Default::default(),
            readmitted: Default::default(),
        })
        .await
        .expect("assign");
    old_store
        .report_storage_usage(
            "broker-x",
            StorageUsageReportRequest {
                incarnation: reg.status.incarnation,
                storage_id: SID.to_string(),
                sequence: 1,
                control_plane_term: 0,
                full: true,
                disk_low: false,
                answer_version: None,
                answers_after: None,
                shards: vec![ShardStorageReport {
                    tenant_id: "t1".into(),
                    namespace: "ns".into(),
                    stream: "orders".into(),
                    kind: ShardKind::Stream,
                    shard: 0,
                    incarnation: stream.incarnation,
                    term: 1,
                    bytes: 4 * MIB,
                }],
                kept_bytes: Default::default(),
            },
        )
        .await
        .expect("report below 73");
    assert_eq!(
        old_store
            .tenant_storage_usage("t1")
            .await
            .expect("usage")
            .used_bytes,
        12 * MIB
    );
    assert_eq!(
        old_store
            .checkpoint_storage_usage_now()
            .await
            .expect("checkpoint below 73"),
        0,
        "below level 73, no checkpoint entry is written"
    );

    // 2. Raise peer to level 73 -> checkpoint commits, appears in Raft snapshot,
    //    and is excluded from backup export_state().
    old_ver.store(
        super::STORAGE_USAGE_CHECKPOINT_LEVEL,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while old_store.member().group_level().await.unwrap_or(0)
        < super::STORAGE_USAGE_CHECKPOINT_LEVEL
    {
        assert!(std::time::Instant::now() < deadline, "level 73 never read");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        old_store
            .checkpoint_storage_usage_now()
            .await
            .expect("checkpoint at 73"),
        1
    );
    let raft_snap = old_store.member().machine.snapshot().await;
    let snap_json: serde_json::Value = serde_json::from_slice(&raft_snap).expect("snap json");
    assert!(
        snap_json["storage_usage"]
            .as_array()
            .is_some_and(|rows| rows.len() == 1),
        "Raft snapshot carries checkpointed storage_usage"
    );
    let backup = crate::store::export::export_state_from(&old_store)
        .await
        .expect("export");
    let backup_json = serde_json::to_value(&backup).expect("backup json");
    assert!(
        backup_json.get("storage_usage").is_none(),
        "backup export must not carry storage_usage checkpoint"
    );

    // Restoring the Raft snapshot into a fresh state machine preserves the
    // checkpointed row, so a new control-plane leader still counts the shard
    // even while every broker is down (and marks settled = false).
    let restored = MetadataStateMachine::new(Arc::new(InMemoryStore::new(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    })));
    restored.restore(&raft_snap).await;
    let carried = restored.storage_usage_checkpoints().await;
    assert_eq!(carried.len(), 1);
    assert_eq!(carried[0].bytes, 4 * MIB);
    let new_leader_table = crate::store::storage_usage::StorageUsageTable::new(99, carried);
    let catalog = restored.store().storage_catalog_view().await;
    let after_failover = new_leader_table.tenant_usage("t1", &catalog);
    assert_eq!(after_failover.used_bytes, 12 * MIB);
    assert!(
        !after_failover.settled,
        "after a control-plane leader change with brokers silent, usage is not settled yet"
    );

    // 3. Deleting the stream removes the row from both live table and checkpoints.
    old_store
        .delete_stream(&StreamKey {
            tenant_id: "t1".into(),
            namespace: "ns".into(),
            stream: "orders".into(),
        })
        .await
        .expect("delete stream");
    assert!(
        old_store
            .member()
            .machine
            .storage_usage_checkpoints()
            .await
            .is_empty()
    );
    assert_eq!(
        old_store
            .tenant_storage_usage("t1")
            .await
            .expect("usage after delete")
            .used_bytes,
        0
    );
}

/// **Storage limits require metadata level 74 and the `storage_quotas` fleet
/// feature finalized, and export/import preserves them**: setting a default,
/// tenant, or namespace limit fails with `Conflict` below level 74 and before
/// `storage_quotas` is finalized; once both gates are satisfied, limits commit,
/// appear in `ExportedState`, and survive restore into a fresh Raft store.
#[tokio::test]
async fn storage_limits_require_level_74_and_storage_quotas_and_survive_export_import() {
    use crate::model::{Tenant, TenantStorageLimit};

    let dir = tempfile::tempdir().expect("tempdir");
    let (store, ver) = store_with_member_at(dir.path(), super::STORAGE_LIMITS_LEVEL - 1).await;
    store
        .create_tenant(Tenant {
            tenant_id: "t2".into(),
            display_name: "T2".into(),
        })
        .await
        .expect("t2");
    let mut node_a = crate::store::contract::nodes::node("broker-a", 7601);
    node_a.status.features = felix_common::fleet::IMPLEMENTED
        .iter()
        .map(|f| f.name().to_string())
        .collect();
    store.register_node(node_a).await.expect("register");

    // 1. Below level 74: setting limits and finalizing storage_quotas are refused.
    assert!(matches!(
        store.set_default_storage_limit(Some(10_000_000)).await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .set_tenant_storage_limit("t1", Some(TenantStorageLimit::Bytes { bytes: 5_000_000 }))
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .set_namespace_storage_limit("t1", "ns", Some(2_000_000))
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .finalize_fleet_feature(felix_common::fleet::STORAGE_QUOTAS.name())
            .await,
        Err(StoreError::Conflict(_))
    ));

    // 2. Raise peer to level 74, BEFORE finalizing storage_quotas -> still 409 Conflict!
    ver.store(
        super::STORAGE_LIMITS_LEVEL,
        std::sync::atomic::Ordering::SeqCst,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.member().group_level().await.unwrap_or(0) < super::STORAGE_LIMITS_LEVEL {
        assert!(std::time::Instant::now() < deadline, "level 74 never read");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(matches!(
        store.set_default_storage_limit(Some(10_000_000)).await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .set_tenant_storage_limit("t1", Some(TenantStorageLimit::Bytes { bytes: 5_000_000 }))
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .set_namespace_storage_limit("t1", "ns", Some(2_000_000))
            .await,
        Err(StoreError::Conflict(_))
    ));

    // 3. Finalize prerequisites and storage_quotas -> limits now commit.
    for feature in [
        felix_common::fleet::STORAGE_REFUSALS.name(),
        felix_common::fleet::RAFT_SNAPSHOT_OFFSETS.name(),
        felix_common::fleet::STORAGE_QUOTAS.name(),
    ] {
        store.finalize_fleet_feature(feature).await.expect(feature);
    }
    store
        .set_default_storage_limit(Some(10_000_000))
        .await
        .expect("default limit");
    store
        .set_tenant_storage_limit("t1", Some(TenantStorageLimit::Bytes { bytes: 5_000_000 }))
        .await
        .expect("t1 limit");
    store
        .set_tenant_storage_limit("t2", Some(TenantStorageLimit::Unlimited))
        .await
        .expect("t2 unlimited");
    store
        .set_namespace_storage_limit("t1", "ns", Some(2_000_000))
        .await
        .expect("ns limit");

    let limits = store.storage_limits().await.expect("limits");
    assert_eq!(limits.default_bytes, Some(10_000_000));
    assert_eq!(limits.effective_tenant_limit("t1"), Some(5_000_000));
    assert_eq!(limits.effective_tenant_limit("t2"), None);
    assert_eq!(limits.namespace_limit("t1", "ns"), Some(2_000_000));

    // 4. Export and import into a fresh store preserves every limit.
    let exported = crate::store::export::export_state_from(&store)
        .await
        .expect("export");
    let fresh_dir = tempfile::tempdir().expect("fresh dir");
    let (fresh_store, _fresh_ver) =
        store_with_member_at(fresh_dir.path(), super::STORAGE_LIMITS_LEVEL).await;
    fresh_store
        .import_state(exported, true)
        .await
        .expect("import");
    let restored = fresh_store.storage_limits().await.expect("restored limits");
    assert_eq!(restored, limits);
}
