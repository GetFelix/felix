//! One write sequence for every backend to run, so the state each ends in
//! can be compared. A standalone store applies the commands in place and a
//! group applies them from the log; both run `store::apply`, and this is
//! what shows it.
use super::nodes::node;
use crate::auth::rbac::policy_store::PolicyRule;
use crate::model::{
    Cache, ConsistencyLevel, DeliveryGuarantee, Namespace, NamespaceKey, RetentionPolicy, Stream,
    StreamKey, StreamKind, Tenant,
};
use crate::store::export::{ExportedState, export_state_from};
use crate::store::{ControlPlaneAuthStore, StoreError};

const TENANT: &str = "parity-tenant";
const NAMESPACE: &str = "parity-ns";

fn stream(name: &str) -> Stream {
    Stream {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: name.to_string(),
        kind: StreamKind::Stream,
        shards: 2,
        replication_factor: 1,
        retention: RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: ConsistencyLevel::Leader,
        delivery: DeliveryGuarantee::AtMostOnce,
        durable: true,
        region: None,
        routing: Default::default(),
        incarnation: 0,
        mount: None,
    }
}

fn cache(name: &str) -> Cache {
    Cache {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        cache: name.to_string(),
        display_name: name.to_string(),
        shards: 1,
        replication_factor: 1,
        consistency: ConsistencyLevel::Leader,
        incarnation: 0,
    }
}

/// Writes through the tenant, namespace, stream, cache, node and auth
/// families, including a refused write, and returns each answer's outcome.
pub(crate) async fn run_write_sequence(store: &dyn ControlPlaneAuthStore) -> Vec<String> {
    let mut outcomes = Vec::new();
    let mut note = |what: &str, result: Result<String, StoreError>| {
        outcomes.push(match result {
            Ok(shown) => format!("{what}: ok {shown}"),
            Err(StoreError::Conflict(_)) => format!("{what}: conflict"),
            Err(StoreError::NotFound(_)) => format!("{what}: not found"),
            Err(other) => panic!("{what}: unexpected {other}"),
        });
    };
    note(
        "tenant",
        store
            .create_tenant(Tenant {
                tenant_id: TENANT.to_string(),
                display_name: "Parity".to_string(),
            })
            .await
            .map(|t| t.tenant_id),
    );
    note(
        "tenant again",
        store
            .create_tenant(Tenant {
                tenant_id: TENANT.to_string(),
                display_name: "Parity".to_string(),
            })
            .await
            .map(|t| t.tenant_id),
    );
    note(
        "namespace",
        store
            .create_namespace(Namespace {
                tenant_id: TENANT.to_string(),
                namespace: NAMESPACE.to_string(),
                display_name: "Parity".to_string(),
            })
            .await
            .map(|n| n.namespace),
    );
    note(
        "stream",
        store.create_stream(stream("a")).await.map(|s| s.stream),
    );
    note(
        "stream again",
        store.create_stream(stream("a")).await.map(|s| s.stream),
    );
    note(
        "second stream",
        store.create_stream(stream("b")).await.map(|s| s.stream),
    );
    note(
        "cache",
        store.create_cache(cache("c")).await.map(|c| c.cache),
    );
    note(
        "delete stream",
        store
            .delete_stream(&StreamKey {
                tenant_id: TENANT.to_string(),
                namespace: NAMESPACE.to_string(),
                stream: "b".to_string(),
            })
            .await
            .map(|()| String::new()),
    );
    note(
        "delete a missing stream",
        store
            .delete_stream(&StreamKey {
                tenant_id: TENANT.to_string(),
                namespace: NAMESPACE.to_string(),
                stream: "never".to_string(),
            })
            .await
            .map(|()| String::new()),
    );
    note(
        "node",
        store
            .register_node(node("parity-node", 7101))
            .await
            .map(|n| n.node_id),
    );
    note(
        "policy",
        store
            .add_rbac_policy(
                TENANT,
                PolicyRule {
                    subject: "reader".to_string(),
                    object: "streams".to_string(),
                    action: "read".to_string(),
                },
            )
            .await
            .map(|()| String::new()),
    );
    note(
        "delete namespace",
        store
            .delete_namespace(&NamespaceKey {
                tenant_id: TENANT.to_string(),
                namespace: NAMESPACE.to_string(),
            })
            .await
            .map(|()| String::new()),
    );
    outcomes
}

/// The exported state with what differs by design between runs left out: the
/// clock readings and the incarnations a create is stamped with.
pub(crate) async fn comparable_state(store: &dyn ControlPlaneAuthStore) -> serde_json::Value {
    let state: ExportedState = export_state_from(store).await.expect("export");
    let mut value = serde_json::to_value(state).expect("serialize");
    scrub(&mut value);
    value
}

fn scrub(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            for key in [
                "incarnation",
                "registered_at_millis",
                "last_heartbeat_at_millis",
                "audit",
                "cluster_identity",
                "placement_incarnation",
            ] {
                map.remove(key);
            }
            map.values_mut().for_each(scrub);
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(scrub),
        _ => {}
    }
}
