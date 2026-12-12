//! Publishing without a pause through a planned move of an in-memory shard.
//!
//! The old owner releases the shard before the successor serves it, and a
//! write that lands in between is refused as `moving` with nothing written.
//! A `Client` publisher sees the refusal and sends again; an MQTT client has
//! no redirect, so the broker sends the write again itself until the routes
//! name the successor. A refused message is not in the log, so the retry
//! stores it once on the successor.
//!
//! Run with `cargo test -p felix-cluster --test routing in_memory_move::`.
//! The harness runs a prebuilt `target/<profile>/felix-broker`; build it first
//! with `cargo build -p felix-broker-service --bin felix-broker`.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use felix_client::{BrokerError, RetryClass};
use felix_cluster::{Cluster, ClusterConfig, StreamSpec};
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::mqttbytes::v5::{Packet, PubAckReason};
use rumqttc::v5::{AsyncClient, Event, MqttOptions};
use serial_test::serial;
use tokio::sync::Mutex;

const STREAM: &str = "plant";

/// The messages acknowledged, with when, and how many sends were refused.
#[derive(Default)]
struct Log {
    acked: Mutex<Vec<(String, Instant)>>,
    refused: Mutex<u32>,
}

/// **A planned move of an in-memory shard loses no acknowledged message and
/// stores none twice, over QUIC and over MQTT v5 QoS 1.** One publisher of
/// each kind writes without a pause while the shard moves. A message is
/// sent again only after a refusal, and the QUIC refusals must be ones the
/// client may retry. Every node is subscribed from offset 0 before the move.
/// Once the successor leads, a read of it from offset 0 must hold every
/// acknowledged message exactly once and no message twice.
#[serial]
#[tokio::test]
async fn publishes_through_a_planned_move_land_once_on_the_successor() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::new(STREAM, 1).in_memory().mounted_at("plant/")],
        tcp_listeners: vec![(
            "FELIX_MQTT_LISTEN".to_string(),
            "127.0.0.1:{port}".to_string(),
        )],
        broker_env: vec![("FELIX_MQTT_TLS".to_string(), "false".to_string())],
        ..Default::default()
    })
    .await
    .expect("start cluster");
    cluster
        .finalize_fleet_features(
            &["record_headers", "raft_record_headers"],
            Duration::from_secs(30),
        )
        .await
        .expect("finalize the headers features");
    let port_of: HashMap<String, u16> = cluster
        .node_ids()
        .into_iter()
        .map(|id| {
            let port = cluster
                .node(&id)
                .and_then(|node| node.tcp_port("FELIX_MQTT_LISTEN"))
                .expect("an MQTT port");
            (id, port)
        })
        .collect();
    let (owner, other) = cluster.owner_and_non_owner(STREAM).await.expect("owner");

    let quic = Log::default();
    let mqtt = Log::default();
    let stop = AtomicBool::new(false);
    // Held from offset 0 on every node, so the move happens under live readers.
    let mut readers = Vec::new();
    for id in cluster.node_ids() {
        readers.push(
            cluster
                .replay_on(&id, STREAM)
                .await
                .expect("subscribe from 0"),
        );
    }
    let mover = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let successor = cluster.move_shard(STREAM).await.expect("the move");
        assert_ne!(successor, owner, "the shard did not leave {owner}");
        tokio::time::sleep(Duration::from_secs(2)).await;
        stop.store(true, Ordering::Release);
        successor
    };
    let (successor, (), ()) = tokio::join!(
        mover,
        through_quic(&cluster, &other, &stop, &quic),
        through_mqtt(&cluster, port_of[&other], &stop, &mqtt),
    );

    let held = cluster
        .whole_replay_on(
            &successor,
            STREAM,
            Duration::from_secs(2),
            Duration::from_secs(60),
        )
        .await
        .expect("read the successor from offset 0");
    let mut seen = HashMap::<String, u32>::new();
    for event in &held {
        *seen
            .entry(String::from_utf8_lossy(&event.payload).to_string())
            .or_default() += 1;
    }
    // A refused message was not written, so a retry stores it once.
    for (payload, count) in &seen {
        assert_eq!(
            *count, 1,
            "{payload} is in the successor's log {count} times"
        );
    }
    for log in [&quic, &mqtt] {
        let acked = log.acked.lock().await;
        assert!(!acked.is_empty(), "nothing was acknowledged");
        for (payload, _) in acked.iter() {
            assert!(
                seen.contains_key(payload),
                "{payload} was acknowledged and is missing from the successor's log",
            );
        }
    }
    drop(readers);
    println!(
        "in-memory move: {} QUIC and {} MQTT acknowledged, {} and {} refused first",
        quic.acked.lock().await.len(),
        mqtt.acked.lock().await.len(),
        quic.refused.lock().await,
        mqtt.refused.lock().await,
    );
    cluster.shutdown().await;
}

/// Publish `q{n}` through `node` until `stop`. A refused publish is sent
/// again under its own name, and must be one the client may retry.
async fn through_quic(cluster: &Cluster, node: &str, stop: &AtomicBool, log: &Log) {
    let mut n = 0u32;
    while !stop.load(Ordering::Acquire) {
        let payload = format!("q{n}");
        let started = Instant::now();
        loop {
            match cluster
                .publish_via(node, STREAM, payload.clone().into_bytes())
                .await
            {
                Ok(()) => {
                    log.acked.lock().await.push((payload, Instant::now()));
                    break;
                }
                Err(err) => {
                    let refusal = err
                        .downcast_ref::<BrokerError>()
                        .unwrap_or_else(|| panic!("{payload}: not a broker refusal: {err:#}"));
                    assert!(
                        matches!(
                            refusal.retry,
                            RetryClass::Retry | RetryClass::RetryAfter | RetryClass::Redirect
                        ),
                        "{payload} was refused with a class it may not retry: {refusal}",
                    );
                    *log.refused.lock().await += 1;
                    assert!(
                        started.elapsed() < Duration::from_secs(60),
                        "{payload} was never acknowledged"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        n += 1;
    }
}

/// Publish `m{n}` at QoS 1 to the broker at `port` until `stop`, each on a
/// fresh connection. A `PUBACK` that is not success is a refusal, and the
/// message is sent again.
async fn through_mqtt(cluster: &Cluster, port: u16, stop: &AtomicBool, log: &Log) {
    let token = cluster.client_token();
    let mut n = 0u32;
    while !stop.load(Ordering::Acquire) {
        let payload = format!("m{n}");
        let started = Instant::now();
        while !try_publish(&cluster.tenant_id, &token, port, n, &payload).await {
            *log.refused.lock().await += 1;
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "{payload} was never acknowledged"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        log.acked.lock().await.push((payload, Instant::now()));
        n += 1;
    }
}

async fn try_publish(tenant: &str, token: &str, port: u16, n: u32, payload: &str) -> bool {
    let mut options = MqttOptions::new(format!("device-{n}-{port}"), "127.0.0.1", port);
    options.set_credentials(tenant, token);
    let (client, mut events) = AsyncClient::new(options, 10);
    if client
        .publish(
            format!("plant/line/{n}"),
            QoS::AtLeastOnce,
            false,
            payload.to_string(),
        )
        .await
        .is_err()
    {
        return false;
    }
    let acked = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match events.poll().await {
                Ok(Event::Incoming(Packet::PubAck(ack))) => {
                    return ack.reason == PubAckReason::Success;
                }
                Ok(_) => {}
                Err(_) => return false,
            }
        }
    })
    .await
    .unwrap_or(false);
    let _ = client.disconnect().await;
    acked
}
