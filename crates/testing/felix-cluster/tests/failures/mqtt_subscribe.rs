//! An MQTT subscription on a multi-broker `Quorum` stream is sent only what
//! the shard has committed.
//!
//! Run with `cargo test -p felix-cluster --test failures mqtt_subscribe::`. The
//! harness runs a prebuilt `target/<profile>/felix-broker`; build it first with
//! `cargo build -p felix-broker-service --bin felix-broker`.
use std::time::Duration;

use felix_cluster::wait::budget;
use felix_cluster::{Cluster, ClusterConfig, Fault, StreamSpec};
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::mqttbytes::v5::{Packet, PubAckReason, SubscribeReasonCode};
use rumqttc::v5::{AsyncClient, Event, EventLoop, MqttOptions};
use serial_test::serial;

const STREAM: &str = "plant";
/// How many times a subscribe or publish is tried, a second apart, while the
/// new leader settles.
const RETRIES: usize = 30;

/// **A subscriber is never sent a record above the commit mark.** The leader's
/// followers are cut off, so a publish is written on the leader and not
/// committed, and the publisher is refused. The subscriber on the leader gets
/// nothing for it while the cut lasts, since a failover could take it back.
/// The cut leader is deposed once the followers elect among themselves, and an
/// entry only it held can then be truncated, so the record may never arrive.
/// What holds is that it is not sent while the cut lasts and that a new
/// subscriber is served after the heal.
#[serial]
#[tokio::test]
async fn a_subscriber_is_not_sent_a_record_the_shard_has_not_committed() {
    let broker_env = vec![
        ("FELIX_MQTT_TLS".to_string(), "false".to_string()),
        // A refused publish comes back quickly; the record stays on the
        // leader.
        (
            "FELIX_PUBLISH_QUORUM_TIMEOUT_MS".to_string(),
            "3000".to_string(),
        ),
    ];
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::quorum(STREAM, 1, 3).mounted_at("plant/")],
        tcp_listeners: vec![(
            "FELIX_MQTT_LISTEN".to_string(),
            "127.0.0.1:{port}".to_string(),
        )],
        broker_env,
        proxy_links: true,
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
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
    let leader = super::raft::leader_among(&cluster, &cluster.node_ids()).await;
    let port = cluster
        .node(&leader)
        .and_then(|node| node.tcp_port("FELIX_MQTT_LISTEN"))
        .expect("an MQTT port");

    let mut options = MqttOptions::new("watcher", "127.0.0.1", port);
    options.set_credentials(cluster.tenant_id.clone(), cluster.client_token());
    let (client, mut events) = AsyncClient::new(options, 10);
    client
        .subscribe("plant/#", QoS::AtLeastOnce)
        .await
        .expect("subscribe");
    wait_for_suback(&mut events).await;

    let (tenant, token) = (cluster.tenant_id.clone(), cluster.client_token());
    publish_qos1(&tenant, &token, port, "plant/line/1", "committed")
        .await
        .expect("publish while whole");
    assert_eq!(
        next_payload(&mut events, Duration::from_secs(20)).await,
        Next::Payload("committed".to_string()),
        "a committed record reaches the subscriber"
    );

    let followers: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != leader)
        .collect();
    let refuse = Fault::Refuse {
        node: leader.clone(),
        peers: followers,
    };
    cluster
        .inject(&refuse)
        .await
        .expect("cut the followers off");
    publish_qos1(&tenant, &token, port, "plant/line/2", "uncommitted")
        .await
        .expect_err("a write only the leader holds was acknowledged");

    // Well past the read's wait, so a read that ignored the mark would have
    // delivered it by now.
    assert_eq!(
        next_payload(&mut events, Duration::from_secs(6)).await,
        Next::Quiet,
        "the subscriber was sent a record above the commit mark"
    );

    cluster.heal(&refuse).await.expect("heal the peers");
    let _ = client.disconnect().await;
    let nodes = cluster.node_ids();
    let leader = super::raft::leader_among(&cluster, &nodes).await;
    let port = cluster
        .node(&leader)
        .and_then(|node| node.tcp_port("FELIX_MQTT_LISTEN"))
        .expect("an MQTT port");
    let mut options = MqttOptions::new("watcher-after", "127.0.0.1", port);
    options.set_credentials(cluster.tenant_id.clone(), cluster.client_token());
    let (client, mut events) = AsyncClient::new(options, 10);
    client
        .subscribe("plant/#", QoS::AtLeastOnce)
        .await
        .expect("subscribe");
    wait_for_suback(&mut events).await;
    let mut sent = Err("never tried".to_string());
    for _ in 0..30 {
        sent = publish_qos1(&tenant, &token, port, "plant/line/3", "after").await;
        if sent.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    sent.expect("a publish after the heal");
    // The cut record may arrive first, if the leader kept it.
    let mut seen = Vec::new();
    while let Next::Payload(payload) = next_payload(&mut events, Duration::from_secs(30)).await {
        let done = payload == "after";
        seen.push(payload);
        if done {
            break;
        }
    }
    assert!(
        seen.iter().any(|payload| payload == "after"),
        "the new subscriber never got the record published after the heal: {seen:?}"
    );
    let _ = client.disconnect().await;
    cluster.shutdown().await;
}

/// **A QoS 1 subscriber on a new Raft leader gets every publish that leader
/// acknowledges, and none twice.** A subscription is served by the broker
/// the device connected to, and its session ends with the shard's leader, so
/// the subscriber reconnects to whoever leads next. The old leader is killed
/// after a subscriber has seen a committed record. The new subscription then
/// starts at the new leader's tail: it is not replayed what came before, and
/// each acknowledged publish after its SUBACK arrives. A publish that was
/// answered only after a retry may be delivered once per try, which is what
/// QoS 1 promises.
#[serial]
#[tokio::test]
async fn a_qos1_subscriber_on_a_raft_shard_keeps_receiving_after_its_leader_changes() {
    let mut cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::quorum(STREAM, 1, 3).mounted_at("plant/")],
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
    let nodes = cluster.node_ids();
    let first = super::raft::leader_among(&cluster, &nodes).await;
    let port_of = |cluster: &Cluster, node: &str| {
        cluster
            .node(node)
            .and_then(|node| node.tcp_port("FELIX_MQTT_LISTEN"))
            .expect("an MQTT port")
    };
    let (tenant, token) = (cluster.tenant_id.clone(), cluster.client_token());

    let mut options = MqttOptions::new("watcher-before", "127.0.0.1", port_of(&cluster, &first));
    options.set_credentials(tenant.clone(), token.clone());
    let (client, mut events) = AsyncClient::new(options, 10);
    client
        .subscribe("plant/#", QoS::AtLeastOnce)
        .await
        .expect("subscribe");
    wait_for_suback(&mut events).await;
    publish_qos1(
        &tenant,
        &token,
        port_of(&cluster, &first),
        "plant/line/1",
        "before",
    )
    .await
    .expect("publish before the change");
    assert_eq!(
        next_payload(&mut events, Duration::from_secs(20)).await,
        Next::Payload("before".to_string()),
        "a committed record reaches the subscriber on the first leader"
    );

    cluster.stop_node(&first).await.expect("kill the leader");
    let live: Vec<String> = nodes.into_iter().filter(|node| *node != first).collect();
    let second = super::raft::leader_among(&cluster, &live).await;
    let port = port_of(&cluster, &second);

    // The new leader may refuse a SUBSCRIBE until it serves its term.
    let mut watcher = None;
    for attempt in 0..RETRIES {
        let mut options = MqttOptions::new(format!("watcher-after-{attempt}"), "127.0.0.1", port);
        options.set_credentials(tenant.clone(), token.clone());
        let (client, mut events) = AsyncClient::new(options, 10);
        if client.subscribe("plant/#", QoS::AtLeastOnce).await.is_ok()
            && subscription_granted(&mut events).await
        {
            watcher = Some((client, events));
            break;
        }
        let _ = client.disconnect().await;
        tokio::time::sleep(budget(Duration::from_secs(1))).await;
    }
    let (client, events) = watcher.expect("the new leader never granted a subscription");

    // The subscriber is polled the whole time, so it keeps its keepalive and
    // acknowledges deliveries while the publishes below are made.
    let mut delivered = collect(events);

    // A publish is tried again until it is acknowledged, so a payload may be
    // sent more than once; `tries` bounds how often it may arrive.
    let mut tries: Vec<(String, usize)> = Vec::new();
    for i in 0..5 {
        let payload = format!("after-{i}");
        let mut attempts = 0;
        loop {
            attempts += 1;
            let sent = publish_qos1(&tenant, &token, port, "plant/line/2", &payload).await;
            if sent.is_ok() {
                break;
            }
            assert!(
                attempts < RETRIES,
                "{payload} was never acknowledged: {sent:?}"
            );
            tokio::time::sleep(budget(Duration::from_secs(1))).await;
        }
        tries.push((payload, attempts));
    }
    let mut seen = Vec::new();
    while seen.len() < tries.len() {
        match next_delivered(&mut delivered, Duration::from_secs(30)).await {
            Next::Payload(payload) => seen.push(payload),
            Next::Quiet => break,
            Next::Disconnected => {
                panic!("the new subscriber's connection dropped; saw {seen:?}")
            }
        }
    }
    // Anything still in flight settles before the count is taken.
    loop {
        match next_delivered(&mut delivered, Duration::from_secs(2)).await {
            Next::Payload(payload) => seen.push(payload),
            Next::Quiet => break,
            Next::Disconnected => {
                panic!("the new subscriber's connection dropped; saw {seen:?}")
            }
        }
    }
    assert!(
        !seen.iter().any(|payload| payload == "before"),
        "the new subscription was replayed a record from before it: {seen:?}"
    );
    for (payload, attempts) in &tries {
        let copies = seen.iter().filter(|seen| *seen == payload).count();
        assert!(
            copies >= 1,
            "acknowledged {payload} never arrived: {seen:?}"
        );
        assert!(
            copies <= *attempts,
            "{payload} arrived {copies} times for {attempts} tries: {seen:?}"
        );
    }
    let _ = client.disconnect().await;
    cluster.shutdown().await;
}

/// Whether the broker's SUBACK to a subscription grants it at QoS 1.
async fn subscription_granted(events: &mut EventLoop) -> bool {
    tokio::time::timeout(budget(Duration::from_secs(20)), async {
        loop {
            match events.poll().await {
                Ok(Event::Incoming(Packet::SubAck(ack))) => {
                    return ack.return_codes.iter().all(|code| {
                        matches!(code, SubscribeReasonCode::Success(QoS::AtLeastOnce))
                    });
                }
                Ok(_) => {}
                Err(_) => return false,
            }
        }
    })
    .await
    .unwrap_or(false)
}

/// Publish one QoS 1 message on a fresh connection. `Err` when the broker
/// refuses it or never answers.
async fn publish_qos1(
    tenant: &str,
    token: &str,
    port: u16,
    topic: &str,
    payload: &str,
) -> Result<(), String> {
    let mut options = MqttOptions::new(format!("publisher-{payload}"), "127.0.0.1", port);
    options.set_credentials(tenant, token);
    let (client, mut events) = AsyncClient::new(options, 10);
    client
        .publish(topic, QoS::AtLeastOnce, false, payload.to_string())
        .await
        .map_err(|err| err.to_string())?;
    let answer = tokio::time::timeout(budget(Duration::from_secs(20)), async {
        loop {
            match events.poll().await {
                Ok(Event::Incoming(Packet::PubAck(ack))) => {
                    return match ack.reason {
                        PubAckReason::Success => Ok(()),
                        other => Err(format!("{other:?}")),
                    };
                }
                Ok(_) => {}
                Err(err) => return Err(err.to_string()),
            }
        }
    })
    .await
    .unwrap_or_else(|_| Err("no answer".to_string()));
    let _ = client.disconnect().await;
    answer
}

async fn wait_for_suback(events: &mut EventLoop) {
    tokio::time::timeout(budget(Duration::from_secs(20)), async {
        loop {
            match events.poll().await {
                Ok(Event::Incoming(Packet::SubAck(_))) => return,
                Ok(_) => {}
                Err(err) => panic!("connection failed before the SUBACK: {err}"),
            }
        }
    })
    .await
    .expect("a SUBACK");
}

/// What a subscriber's connection gave within a wait.
#[derive(Debug, PartialEq, Eq)]
enum Next {
    Payload(String),
    /// Nothing came before the wait ended.
    Quiet,
    /// The connection failed, so silence says nothing about the broker.
    Disconnected,
}

/// The next message delivered within `wait`.
async fn next_payload(events: &mut EventLoop, wait: Duration) -> Next {
    tokio::time::timeout(budget(wait), async {
        loop {
            match events.poll().await {
                Ok(Event::Incoming(Packet::Publish(publish))) => {
                    return Next::Payload(String::from_utf8_lossy(&publish.payload).into_owned());
                }
                Ok(_) => {}
                Err(_) => return Next::Disconnected,
            }
        }
    })
    .await
    .unwrap_or(Next::Quiet)
}

/// Poll `events` on a task until the connection fails, handing every message
/// to the returned channel. A failed connection is the last thing sent.
fn collect(mut events: EventLoop) -> tokio::sync::mpsc::UnboundedReceiver<Next> {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            match events.poll().await {
                Ok(Event::Incoming(Packet::Publish(publish))) => {
                    let payload = String::from_utf8_lossy(&publish.payload).into_owned();
                    if sender.send(Next::Payload(payload)).is_err() {
                        return;
                    }
                }
                Ok(_) => {}
                Err(_) => {
                    let _ = sender.send(Next::Disconnected);
                    return;
                }
            }
        }
    });
    receiver
}

/// The next message from [`collect`] within `wait`.
async fn next_delivered(
    delivered: &mut tokio::sync::mpsc::UnboundedReceiver<Next>,
    wait: Duration,
) -> Next {
    match tokio::time::timeout(budget(wait), delivered.recv()).await {
        Ok(Some(next)) => next,
        Ok(None) => Next::Disconnected,
        Err(_) => Next::Quiet,
    }
}
