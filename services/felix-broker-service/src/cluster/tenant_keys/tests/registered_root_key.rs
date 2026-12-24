//! What a broker's own settings make it register, and where the control
//! plane's placement loop then puts an encrypting tenant's shards.
use std::collections::BTreeSet;
use std::time::Duration;

use felix_controlplane_service::cluster::placement::{MovePolicy, PlacementRead, spawn_reconciler};
use felix_controlplane_service::model::{
    ConsistencyLevel, DeliveryGuarantee, Namespace, RetentionPolicy, Stream, StreamKind,
};
use felix_controlplane_service::raft::LeadershipGate;
use felix_replication::controlplane_link::HttpControlPlaneLink;
use serial_test::serial;
use tokio_util::sync::CancellationToken;

use super::retire::{ControlPlane, TENANT};
use super::*;
use crate::cluster::credential::NodeCredential;
use crate::cluster::membership::register;
use crate::config::{BrokerConfig, MembershipConfig};

/// The membership a broker started with these settings registers.
fn started_as(index: usize, root_key: bool) -> MembershipConfig {
    crate::config::tests::clear_felix_env();
    let mut settings = vec![
        ("FELIX_NODE_ID", format!("broker-{index}")),
        (
            "FELIX_NODE_ADVERTISE_ADDR",
            format!("10.0.0.9:79{index:02}"),
        ),
        ("FELIX_CONTROLPLANE_URL", "http://127.0.0.1:1".to_string()),
        ("FELIX_NODE_TOKEN", "unused".to_string()),
        ("FELIX_DURABLE_STORAGE_DIR", "/data".to_string()),
    ];
    if root_key {
        settings.push((
            "FELIX_ENCRYPTION_ROOT_KEY_FILE",
            "/keys/root.key".to_string(),
        ));
    }
    for (name, value) in settings {
        unsafe { std::env::set_var(name, value) };
    }
    let config = BrokerConfig::from_env().expect("config");
    crate::config::tests::clear_felix_env();
    config.membership.expect("a cluster member")
}

async fn create_stream(cp: &ControlPlane, name: &str) {
    let stream = Stream {
        tenant_id: TENANT.to_string(),
        namespace: "ns".to_string(),
        stream: name.to_string(),
        kind: StreamKind::Stream,
        shards: 1,
        replication_factor: 3,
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
    };
    cp.store.create_stream(stream).await.expect("stream");
}

/// Wait until `stream` is placed on every one of `brokers`, and say what
/// placement waits for if it never is.
async fn placed_on(cp: &ControlPlane, stream: &str, brokers: &BTreeSet<String>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let placed = cp.store.list_shard_assignments().await.expect("list");
        let set: BTreeSet<String> = placed
            .iter()
            .filter(|shard| shard.key.stream == stream)
            .flat_map(|shard| shard.nodes().cloned())
            .collect();
        if set == *brokers {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            let read = PlacementRead::load(&cp.store, &cp.liveness).await;
            let plan = read.expect("read").plan(MovePolicy::default());
            panic!("{stream} is on {set:?}, not {brokers:?}: {plan:#?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// **Streams of a tenant with a key are placed on the brokers that hold the
/// root key, as those brokers register themselves**, whether the stream is
/// made before any broker is there or after. Until one registers, the shard
/// says that it waits for the root key.
#[tokio::test]
#[serial]
async fn an_encrypting_tenants_streams_are_placed_on_the_brokers_that_register_a_root_key() {
    let brokers: Vec<_> = (0..4).map(|index| started_as(index, index > 0)).collect();
    let cp = ControlPlane::start(&LocalCustody::generate().unwrap()).await;
    cp.store
        .create_namespace(Namespace {
            tenant_id: TENANT.to_string(),
            namespace: "ns".to_string(),
            display_name: "NS".to_string(),
        })
        .await
        .expect("namespace");
    cp.rotate().await;
    create_stream(&cp, "before").await;

    let stop = CancellationToken::new();
    let placement = spawn_reconciler(
        Arc::clone(&cp.store),
        cp.liveness.clone(),
        MovePolicy::default(),
        Duration::from_millis(50),
        "test".to_string(),
        LeadershipGate::Always,
        Arc::clone(&cp.wakes),
        stop.clone(),
    );
    let link = HttpControlPlaneLink::new(cp.client.clone(), &cp.base_url);
    let mut keyed = BTreeSet::new();
    for (index, broker) in brokers.iter().enumerate() {
        let scope = format!("node.manage:node:{}", broker.node_id);
        let credential = NodeCredential::new(cp.token(&[&scope]));
        register(&link, broker, &credential, None)
            .await
            .expect("register");
        if index > 0 {
            keyed.insert(broker.node_id.clone());
            continue;
        }
        // Only the broker without the key is there.
        let policy = MovePolicy {
            settle_millis: None,
            ..MovePolicy::default()
        };
        let read = PlacementRead::load(&cp.store, &cp.liveness).await;
        let plan = read.expect("read").plan(policy);
        let (_, why) = plan.unplaceable().next().expect("unplaceable");
        assert!(why.to_string().contains("encryption root key"), "{why}");
    }
    placed_on(&cp, "before", &keyed).await;
    create_stream(&cp, "after").await;
    placed_on(&cp, "after", &keyed).await;

    stop.cancel();
    placement.await.expect("placement");
}
