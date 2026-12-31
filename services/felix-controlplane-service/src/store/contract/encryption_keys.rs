//! Tenant encryption-key behaviour every backend must satisfy.
use crate::store::MetadataStore;

use crate::model::{Tenant, TenantEncryptionKey};
use crate::store::StoreError;

const TENANT: &str = "encryption-t";

pub(crate) async fn run_encryption_key_contract(store: &MetadataStore) {
    a_tenant_has_none_until_one_is_added(store).await;
    each_added_key_becomes_current_and_the_old_ones_stay(store).await;
    a_kid_is_added_once(store).await;
    a_tenant_holds_a_bounded_number_of_keys(store).await;
    a_missing_tenant_gets_no_key(store).await;
    deleting_the_tenant_drops_its_keys(store).await;
    a_reseal_replaces_only_the_sealed_form(store).await;
}

fn key(kid: &str, at: i64) -> TenantEncryptionKey {
    TenantEncryptionKey {
        superseded_seq: 0,
        kid: kid.to_string(),
        sealed: format!("sealed-{kid}"),
        created_at_secs: at,
    }
}

async fn tenant(store: &MetadataStore, tenant_id: &str) {
    store
        .create_tenant(Tenant {
            tenant_id: tenant_id.to_string(),
            display_name: "Encryption".to_string(),
        })
        .await
        .expect("create tenant");
}

async fn a_tenant_has_none_until_one_is_added(store: &MetadataStore) {
    let tenant_id = format!("{TENANT}-none");
    tenant(store, &tenant_id).await;
    let none = store.get_tenant_encryption_keys(&tenant_id).await;
    assert!(matches!(none, Err(StoreError::NotFound(_))), "{none:?}");
    let (all, _, _) = store.all_tenant_encryption_keys().await.expect("all keys");
    assert!(!all.contains_key(&tenant_id), "{all:?}");
}

async fn each_added_key_becomes_current_and_the_old_ones_stay(store: &MetadataStore) {
    let tenant_id = format!("{TENANT}-rotate");
    tenant(store, &tenant_id).await;
    let first = store
        .add_tenant_encryption_key(&tenant_id, key("k1", 1))
        .await
        .expect("first key");
    assert_eq!(first.current, "k1");
    assert_eq!(first.keys, vec![key("k1", 1)]);

    let second = store
        .add_tenant_encryption_key(&tenant_id, key("k2", 2))
        .await
        .expect("second key");
    assert_eq!(second.current, "k2");
    // The replaced version records when it stopped being current; the
    // key census contract checks the value.
    let replaced = TenantEncryptionKey {
        superseded_seq: second.keys[0].superseded_seq,
        ..key("k1", 1)
    };
    assert!(replaced.superseded_seq > 0);
    assert_eq!(second.keys, vec![replaced, key("k2", 2)]);
    assert_eq!(
        store
            .get_tenant_encryption_keys(&tenant_id)
            .await
            .expect("read back"),
        second
    );
    let (all, _, _) = store.all_tenant_encryption_keys().await.expect("all keys");
    assert_eq!(all.get(&tenant_id), Some(&second));
}

async fn a_kid_is_added_once(store: &MetadataStore) {
    let tenant_id = format!("{TENANT}-dup");
    tenant(store, &tenant_id).await;
    store
        .add_tenant_encryption_key(&tenant_id, key("same", 1))
        .await
        .expect("first");
    let again = store
        .add_tenant_encryption_key(&tenant_id, key("same", 2))
        .await;
    assert!(matches!(again, Err(StoreError::Conflict(_))), "{again:?}");
    let stored = store
        .get_tenant_encryption_keys(&tenant_id)
        .await
        .expect("read");
    assert_eq!(
        stored.keys,
        vec![key("same", 1)],
        "the refused key was kept"
    );
}

async fn a_tenant_holds_a_bounded_number_of_keys(store: &MetadataStore) {
    let tenant_id = format!("{TENANT}-bound");
    tenant(store, &tenant_id).await;
    let max = crate::store::memory::MAX_KEYS_PER_TENANT;
    for n in 0..max {
        store
            .add_tenant_encryption_key(&tenant_id, key(&format!("k{n}"), n as i64))
            .await
            .expect("within the limit");
    }
    let over = store
        .add_tenant_encryption_key(&tenant_id, key("one-too-many", 99))
        .await;
    assert!(matches!(over, Err(StoreError::Conflict(_))), "{over:?}");
    let stored = store
        .get_tenant_encryption_keys(&tenant_id)
        .await
        .expect("read");
    assert_eq!(stored.keys.len(), max);
    assert_eq!(stored.current, format!("k{}", max - 1), "current unchanged");
}

async fn a_missing_tenant_gets_no_key(store: &MetadataStore) {
    let refused = store
        .add_tenant_encryption_key(&format!("{TENANT}-missing"), key("k", 1))
        .await;
    assert!(
        matches!(refused, Err(StoreError::NotFound(_))),
        "{refused:?}"
    );
}

async fn deleting_the_tenant_drops_its_keys(store: &MetadataStore) {
    let tenant_id = format!("{TENANT}-delete");
    tenant(store, &tenant_id).await;
    store
        .add_tenant_encryption_key(&tenant_id, key("gone", 1))
        .await
        .expect("add");
    let seq_before = store.tenant_keys_seq().await.expect("seq before");
    store.delete_tenant(&tenant_id).await.expect("delete");
    let seq_after = store.tenant_keys_seq().await.expect("seq after");
    assert!(
        seq_after > seq_before,
        "deleting an encrypting tenant raises the key counter"
    );
    let (all, deleted, all_seq) = store.all_tenant_encryption_keys().await.expect("all keys");
    assert!(!all.contains_key(&tenant_id), "{all:?}");
    assert_eq!(deleted.get(&tenant_id), Some(&vec!["gone".to_string()]));
    assert_eq!(all_seq, seq_after);

    let exported = crate::store::export::export_state_from(store)
        .await
        .expect("export");
    assert_eq!(
        exported.deleted_tenant_encryption_keys,
        vec![(tenant_id.clone(), vec!["gone".to_string()])]
    );
    let restored = crate::store::MetadataStore::in_memory(crate::store::StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    });
    restored
        .import_state(exported, false)
        .await
        .expect("import");
    assert_eq!(
        restored
            .all_tenant_encryption_keys()
            .await
            .expect("restored")
            .1
            .get(&tenant_id),
        Some(&vec!["gone".to_string()])
    );

    tenant(store, &tenant_id).await;
    let none = store.get_tenant_encryption_keys(&tenant_id).await;
    assert!(
        matches!(none, Err(StoreError::NotFound(_))),
        "a recreated tenant inherited the old keys: {none:?}"
    );
    let reuse = store
        .add_tenant_encryption_key(&tenant_id, key("gone", 2))
        .await;
    assert!(
        matches!(reuse, Err(StoreError::Conflict(_))),
        "a recreated tenant reused a deleted key id: {reuse:?}"
    );
    let fresh = store
        .add_tenant_encryption_key(&tenant_id, key("k2", 3))
        .await
        .expect("fresh key");
    assert_eq!(fresh.current, "k2");
    let (all, deleted, _) = store.all_tenant_encryption_keys().await.expect("all keys");
    assert_eq!(all.get(&tenant_id), Some(&fresh));
    assert_eq!(deleted.get(&tenant_id), Some(&vec!["gone".to_string()]));
}

async fn a_reseal_replaces_only_the_sealed_form(store: &MetadataStore) {
    let tenant_id = format!("{TENANT}-reseal");
    tenant(store, &tenant_id).await;
    for (kid, at) in [("k1", 1), ("k2", 2)] {
        store
            .add_tenant_encryption_key(&tenant_id, key(kid, at))
            .await
            .expect("add");
    }
    let keys = store
        .reseal_tenant_encryption_key(&tenant_id, "k1", "under-new-root".to_string())
        .await
        .expect("reseal");
    assert_eq!(
        keys.current, "k2",
        "a reseal does not change the current version"
    );
    assert_eq!(
        keys.keys,
        vec![
            TenantEncryptionKey {
                sealed: "under-new-root".to_string(),
                superseded_seq: keys.keys[0].superseded_seq,
                ..key("k1", 1)
            },
            key("k2", 2),
        ]
    );
    assert_eq!(
        store
            .get_tenant_encryption_keys(&tenant_id)
            .await
            .expect("read"),
        keys
    );

    let missing = store
        .reseal_tenant_encryption_key(&tenant_id, "k9", "x".to_string())
        .await;
    assert!(
        matches!(missing, Err(StoreError::NotFound(_))),
        "{missing:?}"
    );
    let no_tenant = store
        .reseal_tenant_encryption_key(&format!("{TENANT}-nobody"), "k1", "x".to_string())
        .await;
    assert!(
        matches!(no_tenant, Err(StoreError::NotFound(_))),
        "{no_tenant:?}"
    );
}
