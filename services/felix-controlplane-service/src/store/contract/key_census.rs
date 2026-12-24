//! Tenant key censuses and the fences a tenant key retire relies on, which
//! every backend must keep alike. See `docs/tenant-key-retirement-design.md`.
use crate::store::MetadataStore;

use super::nodes::node;
use crate::model::{
    BehindTenant, CensusVersion, Node, NodeLifecycle, RetireBlockReason, RetireOutcome, Tenant,
    TenantEncryptionKey, TenantKeyCensus,
};
use crate::store::StoreError;

/// Each counter, census and registration fence, on one store.
pub(crate) async fn run_key_census_contract(store: &MetadataStore) {
    each_add_raises_the_counter_and_marks_the_version_it_replaces(store).await;
    a_census_is_kept_only_for_the_current_registration(store).await;
    a_census_seq_must_be_one_the_store_answered(store).await;
    a_registration_clears_the_census(store).await;
    a_dead_storage_id_is_refused_under_any_node_id(store).await;
    a_registration_that_rotated_from_a_dead_storage_id_is_refused(store).await;
    a_node_without_a_storage_id_is_declared_dead_by_its_node_id(store).await;
    a_delete_needs_a_dead_declaration(store).await;
}

/// The read-only retirement check, on a store with no nodes yet.
pub(crate) async fn run_key_retirement_contract(store: &MetadataStore) {
    the_retirement_check_names_each_reason(store).await;
}

/// Retires, on a store with no nodes yet.
pub(crate) async fn run_key_retire_contract(store: &MetadataStore) {
    a_retire_is_decided_by_the_state_it_applies_to(store).await;
}

/// The key cap after a retire, on a store with no nodes yet.
pub(crate) async fn run_key_retire_cap_contract(store: &MetadataStore) {
    a_retire_frees_a_slot_and_its_id_is_never_reused(store).await;
}

/// An import, on a store it may replace.
pub(crate) async fn run_key_import_contract(store: &MetadataStore) {
    an_import_keeps_records_and_declarations_the_backup_lacks(store).await;
}

fn key(kid: &str) -> TenantEncryptionKey {
    TenantEncryptionKey {
        kid: kid.to_string(),
        sealed: format!("sealed-{kid}"),
        created_at_secs: 1,
        superseded_seq: 0,
    }
}

async fn tenant(store: &MetadataStore, tenant_id: &str) {
    store
        .create_tenant(Tenant {
            tenant_id: tenant_id.to_string(),
            display_name: "Census".to_string(),
        })
        .await
        .expect("create tenant");
}

fn storage(id: char) -> String {
    id.to_string().repeat(32)
}

fn on_disk(node_id: &str, port: u16, id: char) -> Node {
    let mut node = node(node_id, port);
    node.status.storage_id = Some(storage(id));
    node
}

/// A complete census of `registered` holding nothing, at `keys_seq`.
fn census_of(registered: &Node, keys_seq: u64) -> TenantKeyCensus {
    TenantKeyCensus {
        incarnation: registered.status.incarnation,
        registered_at_millis: registered.status.registered_at_millis,
        storage_id: registered.status.storage_id.clone(),
        keys_seq,
        complete: true,
        older: Vec::new(),
        unsure_tenants: Vec::new(),
        behind: Vec::new(),
    }
}

async fn down(store: &MetadataStore, node_id: &str) {
    store
        .set_node_lifecycle(node_id, NodeLifecycle::Down)
        .await
        .expect("down");
}

fn refused(result: &Result<impl std::fmt::Debug, StoreError>) -> bool {
    matches!(result, Err(StoreError::Conflict(_)))
}

/// Whether `node_id`'s census is held, as the retirement check reads it.
async fn holds_census(store: &MetadataStore, tenant_id: &str, kid: &str, node_id: &str) -> bool {
    !store
        .tenant_key_retirement(tenant_id, kid)
        .await
        .expect("check")
        .blocking
        .iter()
        .any(|block| {
            block.node_id.as_deref() == Some(node_id)
                && block.reason == RetireBlockReason::NeverReported
        })
}

async fn each_add_raises_the_counter_and_marks_the_version_it_replaces(store: &MetadataStore) {
    store.start_tenant_key_counter().await.expect("start");
    let start = store.tenant_keys_seq().await.expect("seq");
    assert!(start >= 1, "the counter starts at 1");
    assert_eq!(
        store.start_tenant_key_counter().await.expect("again"),
        start,
        "a second start changes nothing"
    );
    tenant(store, "census-seq").await;
    let first = store
        .add_tenant_encryption_key("census-seq", key("seq-1"))
        .await
        .expect("add 1");
    assert_eq!(store.tenant_keys_seq().await.expect("seq"), start + 1);
    assert_eq!(first.keys[0].superseded_seq, 0, "the current version");
    let second = store
        .add_tenant_encryption_key("census-seq", key("seq-2"))
        .await
        .expect("add 2");
    assert_eq!(store.tenant_keys_seq().await.expect("seq"), start + 2);
    assert_eq!(
        second.keys[0].superseded_seq,
        start + 2,
        "the replaced version records the counter its replacement raised it to"
    );
    assert_eq!(second.keys[1].superseded_seq, 0);
}

async fn a_census_is_kept_only_for_the_current_registration(store: &MetadataStore) {
    tenant(store, "census-reg").await;
    store
        .add_tenant_encryption_key("census-reg", key("reg-1"))
        .await
        .expect("add");
    let seq = store.tenant_keys_seq().await.expect("seq");
    let registered = store
        .register_node(on_disk("census-a", 7201, 'a'))
        .await
        .expect("register");
    let census = census_of(&registered, seq);

    let earlier = TenantKeyCensus {
        incarnation: registered.status.incarnation + 1,
        ..census.clone()
    };
    assert!(refused(
        &store.record_tenant_key_census("census-a", earlier).await
    ));
    let re_added = TenantKeyCensus {
        registered_at_millis: registered.status.registered_at_millis + 1,
        ..census.clone()
    };
    assert!(refused(
        &store.record_tenant_key_census("census-a", re_added).await
    ));
    let other_disk = TenantKeyCensus {
        storage_id: Some(storage('b')),
        ..census.clone()
    };
    assert!(refused(
        &store.record_tenant_key_census("census-a", other_disk).await
    ));
    assert!(!holds_census(store, "census-reg", "reg-1", "census-a").await);

    assert!(matches!(
        store
            .record_tenant_key_census("census-nobody", census.clone())
            .await,
        Err(StoreError::NotFound(_))
    ));
    store
        .record_tenant_key_census("census-a", census.clone())
        .await
        .expect("current registration");
    assert!(holds_census(store, "census-reg", "reg-1", "census-a").await);
    store
        .record_tenant_key_census("census-a", census)
        .await
        .expect("the same census again");
}

async fn a_census_seq_must_be_one_the_store_answered(store: &MetadataStore) {
    let registered = store
        .register_node(on_disk("census-f", 7202, 'f'))
        .await
        .expect("register");
    let seq = store.tenant_keys_seq().await.expect("seq");
    let future = census_of(&registered, seq + 1);
    assert!(refused(
        &store.record_tenant_key_census("census-f", future).await
    ));
    let behind_future = TenantKeyCensus {
        behind: vec![BehindTenant {
            tenant: "census-reg".to_string(),
            seq: seq + 1,
        }],
        ..census_of(&registered, seq)
    };
    assert!(refused(
        &store
            .record_tenant_key_census("census-f", behind_future)
            .await
    ));
    store
        .record_tenant_key_census("census-f", census_of(&registered, seq))
        .await
        .expect("at the counter");
}

async fn a_registration_clears_the_census(store: &MetadataStore) {
    let registered = store
        .register_node(on_disk("census-r", 7203, '3'))
        .await
        .expect("register");
    let seq = store.tenant_keys_seq().await.expect("seq");
    store
        .record_tenant_key_census("census-r", census_of(&registered, seq))
        .await
        .expect("census");
    assert!(holds_census(store, "census-reg", "reg-1", "census-r").await);
    // The same disk, a new process: what the last one counted says nothing
    // about a directory that may have been restored meanwhile.
    store
        .register_node(on_disk("census-r", 7203, '3'))
        .await
        .expect("register again");
    assert!(!holds_census(store, "census-reg", "reg-1", "census-r").await);
}

async fn a_dead_storage_id_is_refused_under_any_node_id(store: &MetadataStore) {
    store
        .register_node(on_disk("census-d1", 7204, 'd'))
        .await
        .expect("register");
    down(store, "census-d1").await;
    store.declare_node_dead("census-d1").await.expect("declare");
    assert!(refused(
        &store.register_node(on_disk("census-d2", 7205, 'd')).await
    ));
    store
        .register_node(on_disk("census-d2", 7205, 'e'))
        .await
        .expect("another disk under the other id");
}

async fn a_registration_that_rotated_from_a_dead_storage_id_is_refused(store: &MetadataStore) {
    // `d` was declared dead above.
    assert!(refused(
        &store
            .register_node_replacing(on_disk("census-d3", 7206, '1'), Some(storage('d')))
            .await
    ));
    store
        .register_node_replacing(on_disk("census-d3", 7206, '1'), Some(storage('2')))
        .await
        .expect("rotated from a live id");
}

async fn a_node_without_a_storage_id_is_declared_dead_by_its_node_id(store: &MetadataStore) {
    store
        .register_node(node("census-u", 7207))
        .await
        .expect("register");
    down(store, "census-u").await;
    let declared = store.declare_node_dead("census-u").await.expect("declare");
    assert_eq!(declared.node_id, "census-u");
    assert_eq!(declared.storage_id, "", "it names no directory");
    assert!(store.dead_nodes().await.expect("dead").contains("census-u"));
    assert!(refused(&store.register_node(node("census-u", 7207)).await));
    // Declared, it no longer holds a retire back, and its record may go.
    assert!(
        !store
            .tenant_key_retirement("census-reg", "reg-1")
            .await
            .expect("check")
            .blocking
            .iter()
            .any(|block| block.node_id.as_deref() == Some("census-u"))
    );
    store.delete_node("census-u").await.expect("delete");
}

async fn a_delete_needs_a_dead_declaration(store: &MetadataStore) {
    let registered = store
        .register_node(on_disk("census-x", 7208, '4'))
        .await
        .expect("register");
    down(store, "census-x").await;
    // An empty census is a snapshot: the node can make a keyring after it.
    let seq = store.tenant_keys_seq().await.expect("seq");
    store
        .record_tenant_key_census("census-x", census_of(&registered, seq))
        .await
        .expect("census");
    assert!(refused(&store.delete_node("census-x").await));
    store.declare_node_dead("census-x").await.expect("declare");
    store.delete_node("census-x").await.expect("delete");
    assert!(matches!(
        store.get_node("census-x").await,
        Err(StoreError::NotFound(_))
    ));
}

async fn an_import_keeps_records_and_declarations_the_backup_lacks(store: &MetadataStore) {
    store.start_tenant_key_counter().await.expect("start");
    tenant(store, "import-t").await;
    store
        .add_tenant_encryption_key("import-t", key("imp-1"))
        .await
        .expect("add");
    let before_backup = store
        .register_node(on_disk("import-old", 7300, '7'))
        .await
        .expect("register");
    let at_backup = store.tenant_keys_seq().await.expect("seq");
    store
        .record_tenant_key_census("import-old", census_of(&before_backup, at_backup))
        .await
        .expect("census");
    let mut backup = crate::store::export::export_state_from(store)
        .await
        .expect("export");
    let backup_seq = store.tenant_keys_seq().await.expect("seq");
    // An export carries no census; one restored from an older store's
    // export, or edited in, must not count either.
    backup.carry_census("import-old", census_of(&before_backup, at_backup));

    // After the backup: a node that registered and reported, and a disk
    // declared dead.
    let later = store
        .register_node(on_disk("import-new", 7301, '5'))
        .await
        .expect("register");
    store
        .record_tenant_key_census("import-new", census_of(&later, backup_seq))
        .await
        .expect("census");
    store
        .register_node(on_disk("import-gone", 7302, '6'))
        .await
        .expect("register");
    down(store, "import-gone").await;
    store
        .declare_node_dead("import-gone")
        .await
        .expect("declare");
    store
        .add_tenant_encryption_key("import-t", key("imp-2"))
        .await
        .expect("add");
    let before = store.tenant_keys_seq().await.expect("seq");

    store.import_state(backup, true).await.expect("import");

    let kept = store
        .get_node("import-new")
        .await
        .expect("a record the backup lacks stays");
    assert!(
        !holds_census(store, "import-t", "imp-1", "import-new").await,
        "an import clears every census"
    );
    assert!(
        !holds_census(store, "import-t", "imp-1", "import-old").await,
        "including one the backup carries"
    );
    assert!(
        store
            .declared_dead()
            .await
            .expect("dead")
            .iter()
            .any(|dead| dead.node_id == "import-gone"),
        "a declaration the backup lacks stays"
    );
    assert!(refused(
        &store.register_node(on_disk("import-back", 7303, '6')).await
    ));

    let floor = store.tenant_keys_seq().await.expect("seq");
    assert!(
        floor > before.max(backup_seq),
        "above the store's and the backup's"
    );
    // Taken against keys from before the import.
    assert!(refused(
        &store
            .record_tenant_key_census("import-new", census_of(&kept, floor - 1))
            .await
    ));
    store
        .record_tenant_key_census("import-new", census_of(&kept, floor))
        .await
        .expect("taken against the restored keys");
}

async fn the_retirement_check_names_each_reason(store: &MetadataStore) {
    store.start_tenant_key_counter().await.expect("start");
    tenant(store, "retire-t").await;
    assert!(matches!(
        store.tenant_key_retirement("retire-t", "old").await,
        Err(StoreError::NotFound(_))
    ));
    store
        .add_tenant_encryption_key("retire-t", key("old"))
        .await
        .expect("add old");
    let reasons = |check: &crate::model::KeyRetirement, node_id: Option<&str>| {
        check
            .blocking
            .iter()
            .filter(|block| block.node_id.as_deref() == node_id)
            .map(|block| block.reason)
            .collect::<Vec<_>>()
    };
    let check = store
        .tenant_key_retirement("retire-t", "old")
        .await
        .expect("check");
    assert!(!check.retirable);
    assert_eq!(
        reasons(&check, None),
        vec![RetireBlockReason::Current, RetireBlockReason::NoNodes]
    );
    // The apply refuses for the same reasons and changes nothing.
    assert_eq!(
        store
            .retire_tenant_encryption_key("retire-t", "old", 5)
            .await
            .expect("retire"),
        RetireOutcome::Refused {
            check: check.clone()
        }
    );
    let before_rotation = store.tenant_keys_seq().await.expect("seq");
    store
        .add_tenant_encryption_key("retire-t", key("new"))
        .await
        .expect("add new");
    assert!(matches!(
        store.tenant_key_retirement("retire-t", "gone").await,
        Err(StoreError::NotFound(_))
    ));
    let seq = store.tenant_keys_seq().await.expect("seq");

    let census = |registered: &Node| census_of(registered, seq);
    let fleet = [
        ("ret-never", 'a'),
        ("ret-stale", 'b'),
        ("ret-partial", 'c'),
        ("ret-keyrings", 'd'),
        ("ret-offloaded", 'e'),
        ("ret-unsure", 'f'),
        ("ret-clean", '0'),
        ("ret-dead", '1'),
        ("ret-old", '8'),
    ];
    for (port, (node_id, disk)) in (7401..).zip(fleet) {
        let mut node = on_disk(node_id, port, disk);
        if node_id != "ret-old" {
            node.status.features.insert("tenant_key_retire".to_string());
        }
        let registered = store.register_node(node).await.expect("register");
        let mut report = census(&registered);
        match node_id {
            "ret-never" => continue,
            "ret-stale" => report.keys_seq = before_rotation,
            "ret-partial" => report.complete = false,
            "ret-keyrings" => report.older.push(CensusVersion {
                kid: "old".to_string(),
                keyrings: 3,
                offloaded: 0,
            }),
            "ret-offloaded" => report.older.push(CensusVersion {
                kid: "old".to_string(),
                keyrings: 0,
                offloaded: 2,
            }),
            "ret-unsure" => report.unsure_tenants.push("retire-t".to_string()),
            _ => {}
        }
        store
            .record_tenant_key_census(node_id, report)
            .await
            .expect("census");
    }
    // A census behind for this tenant counts at that tenant's own seq.
    let behind = store
        .register_node({
            let mut node = on_disk("ret-behind", 7420, '2');
            node.status.features.insert("tenant_key_retire".to_string());
            node
        })
        .await
        .expect("register");
    store
        .record_tenant_key_census(
            "ret-behind",
            TenantKeyCensus {
                behind: vec![BehindTenant {
                    tenant: "retire-t".to_string(),
                    seq: before_rotation,
                }],
                ..census(&behind)
            },
        )
        .await
        .expect("census");
    down(store, "ret-dead").await;
    store.declare_node_dead("ret-dead").await.expect("declare");

    let check = store
        .tenant_key_retirement("retire-t", "old")
        .await
        .expect("check");
    assert!(!check.retirable);
    assert_eq!(
        reasons(&check, None),
        Vec::<RetireBlockReason>::new(),
        "a version no longer current, with nodes registered"
    );
    // Every node's reason refuses the retire at apply too, as the read
    // check names it, and nothing is retired.
    let seq_before = store.tenant_keys_seq().await.expect("seq");
    assert_eq!(
        store
            .retire_tenant_encryption_key("retire-t", "old", 5)
            .await
            .expect("retire"),
        RetireOutcome::Refused {
            check: check.clone()
        }
    );
    let keys = store
        .get_tenant_encryption_keys("retire-t")
        .await
        .expect("keys");
    assert!(keys.keys.iter().any(|version| version.kid == "old"));
    assert!(keys.retired.is_empty());
    assert_eq!(store.tenant_keys_seq().await.expect("seq"), seq_before);
    for (node_id, expected) in [
        ("ret-never", vec![RetireBlockReason::NeverReported]),
        ("ret-stale", vec![RetireBlockReason::ReportPredatesRotation]),
        (
            "ret-behind",
            vec![RetireBlockReason::ReportPredatesRotation],
        ),
        ("ret-partial", vec![RetireBlockReason::Incomplete]),
        ("ret-keyrings", vec![RetireBlockReason::HoldsKeyrings]),
        ("ret-offloaded", vec![RetireBlockReason::HoldsOffloaded]),
        ("ret-unsure", vec![RetireBlockReason::Unsure]),
        ("ret-clean", vec![]),
        ("ret-dead", vec![]),
        ("ret-old", vec![RetireBlockReason::OldBuild]),
    ] {
        assert_eq!(reasons(&check, Some(node_id)), expected, "{node_id}");
    }
    let holding = check
        .blocking
        .iter()
        .find(|block| block.reason == RetireBlockReason::HoldsKeyrings)
        .expect("holds keyrings");
    assert_eq!(holding.keyrings, Some(3));
    let offloaded = check
        .blocking
        .iter()
        .find(|block| block.reason == RetireBlockReason::HoldsOffloaded)
        .expect("holds offloaded");
    assert_eq!(offloaded.offloaded, Some(2));

    // The current version is blocked as current whatever the fleet says.
    let current = store
        .tenant_key_retirement("retire-t", "new")
        .await
        .expect("check");
    assert!(reasons(&current, None).contains(&RetireBlockReason::Current));
}

/// A node record that blocks nothing: a census at `seq` holding nothing,
/// from a build that keeps a retired version it still needs.
async fn clean_node(store: &MetadataStore, node_id: &str, port: u16, disk: char, seq: u64) -> Node {
    let mut node = on_disk(node_id, port, disk);
    node.status.features.insert("tenant_key_retire".to_string());
    let registered = store.register_node(node).await.expect("register");
    store
        .record_tenant_key_census(node_id, census_of(&registered, seq))
        .await
        .expect("census");
    registered
}

fn retired(outcome: &RetireOutcome) -> &crate::model::TenantEncryptionKeys {
    match outcome {
        RetireOutcome::Retired { keys } => keys,
        other => panic!("not retired by this call: {other:?}"),
    }
}

fn refused_for(outcome: &RetireOutcome) -> Vec<(Option<String>, RetireBlockReason)> {
    match outcome {
        RetireOutcome::Refused { check } => check
            .blocking
            .iter()
            .map(|block| (block.node_id.clone(), block.reason))
            .collect(),
        other => panic!("not refused: {other:?}"),
    }
}

/// The proposer's check is advice: a registration or a census committed
/// after it, and before the retire applies, refuses the retire.
async fn a_retire_is_decided_by_the_state_it_applies_to(store: &MetadataStore) {
    store.start_tenant_key_counter().await.expect("start");
    tenant(store, "rt").await;
    for kid in ["rt-old", "rt-new"] {
        store
            .add_tenant_encryption_key("rt", key(kid))
            .await
            .expect("add");
    }
    assert!(matches!(
        store.retire_tenant_encryption_key("rt", "rt-gone", 1).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store
            .retire_tenant_encryption_key("nobody", "rt-old", 1)
            .await,
        Err(StoreError::NotFound(_))
    ));
    let seq = store.tenant_keys_seq().await.expect("seq");
    clean_node(store, "rt-a", 7501, 'a', seq).await;
    let check = store
        .tenant_key_retirement("rt", "rt-old")
        .await
        .expect("check");
    assert!(check.retirable, "{check:?}");

    // A node registered after the check, with no census yet.
    let mut late = on_disk("rt-b", 7502, 'b');
    late.status.features.insert("tenant_key_retire".to_string());
    let late = store.register_node(late).await.expect("register");
    let outcome = store
        .retire_tenant_encryption_key("rt", "rt-old", 1)
        .await
        .expect("retire");
    assert_eq!(
        refused_for(&outcome),
        vec![(Some("rt-b".to_string()), RetireBlockReason::NeverReported)]
    );
    // Its census lands and names keyrings under the version.
    let mut holding = census_of(&late, seq);
    holding.older.push(CensusVersion {
        kid: "rt-old".to_string(),
        keyrings: 1,
        offloaded: 0,
    });
    store
        .record_tenant_key_census("rt-b", holding)
        .await
        .expect("census");
    let outcome = store
        .retire_tenant_encryption_key("rt", "rt-old", 1)
        .await
        .expect("retire");
    assert_eq!(
        refused_for(&outcome),
        vec![(Some("rt-b".to_string()), RetireBlockReason::HoldsKeyrings)]
    );
    // The current version is never retired, whatever the fleet says.
    let outcome = store
        .retire_tenant_encryption_key("rt", "rt-new", 1)
        .await
        .expect("retire");
    assert!(refused_for(&outcome).contains(&(None, RetireBlockReason::Current)));

    store
        .record_tenant_key_census("rt-b", census_of(&late, seq))
        .await
        .expect("census");
    let outcome = store
        .retire_tenant_encryption_key("rt", "rt-old", 42)
        .await
        .expect("retire");
    let keys = retired(&outcome).clone();
    assert_eq!(keys.current, "rt-new");
    assert_eq!(
        keys.keys
            .iter()
            .map(|version| version.kid.as_str())
            .collect::<Vec<_>>(),
        vec!["rt-new"]
    );
    assert_eq!(
        keys.retired,
        vec![crate::model::RetiredEncryptionKey {
            kid: "rt-old".to_string(),
            created_at_secs: 1,
            retired_at_secs: 42,
        }]
    );
    assert_eq!(
        store.tenant_keys_seq().await.expect("seq"),
        seq + 1,
        "a retire raises the counter"
    );
    assert_eq!(
        store.all_tenant_encryption_keys().await.expect("all").0["rt"],
        keys,
        "the snapshot brokers read names the tombstone"
    );

    // Retried: the same answer, nothing changes.
    let again = store
        .retire_tenant_encryption_key("rt", "rt-old", 99)
        .await
        .expect("retire again");
    assert_eq!(again, RetireOutcome::AlreadyRetired { keys: keys.clone() });
    assert_eq!(store.tenant_keys_seq().await.expect("seq"), seq + 1);
    let check = store
        .tenant_key_retirement("rt", "rt-old")
        .await
        .expect("check");
    assert!(check.retired && !check.retirable && check.blocking.is_empty());
}

/// The 16-version cap counts versions that are not retired, and a retired
/// id is never taken again.
async fn a_retire_frees_a_slot_and_its_id_is_never_reused(store: &MetadataStore) {
    store.start_tenant_key_counter().await.expect("start");
    let max = crate::store::memory::MAX_KEYS_PER_TENANT;
    tenant(store, "rt-cap").await;
    for n in 0..max {
        store
            .add_tenant_encryption_key("rt-cap", key(&format!("cap-{n}")))
            .await
            .expect("add");
    }
    assert!(refused(
        &store
            .add_tenant_encryption_key("rt-cap", key("cap-over"))
            .await
    ));
    let seq = store.tenant_keys_seq().await.expect("seq");
    clean_node(store, "rt-cap-node", 7510, 'c', seq).await;
    let outcome = store
        .retire_tenant_encryption_key("rt-cap", "cap-0", 1)
        .await
        .expect("retire");
    assert_eq!(retired(&outcome).keys.len(), max - 1);
    assert!(refused(
        &store
            .add_tenant_encryption_key("rt-cap", key("cap-0"))
            .await
    ));
    let keys = store
        .add_tenant_encryption_key("rt-cap", key("cap-over"))
        .await
        .expect("a retire frees a slot");
    assert_eq!(keys.keys.len(), max);
    assert_eq!(keys.retired.len(), 1);
}
