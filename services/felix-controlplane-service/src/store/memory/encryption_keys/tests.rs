use std::collections::BTreeSet;
use std::sync::Arc;

use super::*;

/// Run `work` until it waits for the key counter, which the caller holds, and
/// say whether it holds the keys' lock there.
async fn holds_keys_at_the_counter<F>(store: &Arc<InMemoryStore>, work: F) -> bool
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let counter = store.tenant_key_counter.write().await;
    let task = tokio::spawn(work);
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(!task.is_finished(), "it never read the counter");
    let held = store.tenant_encryption_keys.try_write().is_err();
    drop(counter);
    task.await.expect("work");
    held
}

/// **The tenants with a key and the counter come from one read**: the
/// counter is read with the keys still locked, and an add raises it under
/// the same lock. Read apart, an answer could lack a tenant whose key it
/// counts, and a broker would take that as proof that the tenant is gone.
#[tokio::test]
async fn the_keys_and_their_counter_are_read_together() {
    let store = Arc::new(InMemoryStore::new(crate::store::StoreConfig {
        changes_limit: 1000,
        change_retention_max_rows: None,
    }));
    let tenant = crate::model::Tenant {
        tenant_id: "t1".into(),
        display_name: "T".into(),
    };
    store.tenants.write().await.insert("t1".into(), tenant);

    let read = Arc::clone(&store);
    let named = async move { encrypting(&read, &BTreeSet::from(["t1"])).await };
    assert!(holds_keys_at_the_counter(&store, named).await, "encrypting");
    let read = Arc::clone(&store);
    let whole = async move { all(&read).await };
    assert!(holds_keys_at_the_counter(&store, whole).await, "all");
    let write = Arc::clone(&store);
    let added = async move {
        let key = TenantEncryptionKey {
            superseded_seq: 0,
            kid: "k1".into(),
            sealed: "sealed".into(),
            created_at_secs: 1,
        };
        add(&write, "t1", key, true).await
    };
    assert!(holds_keys_at_the_counter(&store, added).await, "add");

    let (names, seq) = encrypting(&store, &BTreeSet::from(["t1"])).await;
    assert_eq!((names, seq), (vec!["t1".to_string()], 2));
}
