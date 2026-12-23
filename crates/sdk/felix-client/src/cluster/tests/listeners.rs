//! Which of a broker's listeners a [`Client`]'s traffic lands on, and what
//! that costs in connections.

use std::collections::HashSet;
use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use felix_transport::TransportConfig;
use felix_wire::{AckMode, Message};

use super::connections::{default_config, policy};
use super::stub_broker::StubBroker;
use crate::cluster::Client;
use crate::test_support::build_server_config;
use crate::{ClientConfig, IdempotentProducer, PublishRefusalReason};

fn accept(id: u64) -> Message {
    if id == 0 {
        return Message::Subscribed {
            subscription_id: 0,
            start_offset: None,
            live_offset: None,
            queue_capacity: None,
        };
    }
    Message::PublishOk {
        request_id: id,
        offset: None,
    }
}

/// One broker with `count` listeners, each named in every `AuthOk`. The
/// first is the one a client is given.
pub(super) fn listeners(count: usize) -> Result<(Vec<StubBroker>, ClientConfig)> {
    let (server_config, cert) = build_server_config()?;
    Ok((broker(&server_config, count)?, default_config(cert)?))
}

fn broker(server_config: &quinn::ServerConfig, count: usize) -> Result<Vec<StubBroker>> {
    let stubs = (0..count)
        .map(|_| StubBroker::start_with(server_config.clone(), accept))
        .collect::<Result<Vec<_>>>()?;
    let ports: Vec<u16> = stubs.iter().map(|stub| stub.addr.port()).collect();
    for stub in &stubs {
        stub.name_listeners(ports.clone());
    }
    Ok(stubs)
}

pub(super) async fn connect(stubs: &[StubBroker], config: ClientConfig) -> Result<Arc<Client>> {
    Client::connect_with_policy(&[stubs[0].addr], "localhost", config, policy())
        .await
        .map(Arc::new)
}

async fn publish(client: &Client, stream: &str) -> Result<()> {
    client
        .publish("t1", "default", stream, b"x".to_vec(), AckMode::PerMessage)
        .await
        .map(drop)
}

fn live(stubs: &[StubBroker]) -> Vec<usize> {
    stubs.iter().map(StubBroker::live_connections).collect()
}

fn publishes(stubs: &[StubBroker]) -> Vec<usize> {
    stubs.iter().map(StubBroker::publishes).collect()
}

/// **One client's publishes use every listener the broker names.** As many
/// shards as there are listeners land one on each, over one connection each.
#[tokio::test]
async fn a_client_publishes_through_every_listener() -> Result<()> {
    let (stubs, config) = listeners(4)?;
    let client = connect(&stubs, config).await?;
    assert_eq!(live(&stubs), [1, 0, 0, 0], "nothing is dialled at connect");

    for stream in ["a", "b", "c", "d"] {
        publish(&client, stream).await?;
    }
    assert_eq!(publishes(&stubs), [1, 1, 1, 1]);
    assert_eq!(live(&stubs), [1, 1, 1, 1]);
    assert_eq!(
        client.connections_per_node().await,
        vec![(stubs[0].addr, 4)],
        "all four are the same broker's"
    );
    Ok(())
}

/// Past the shards with streams of their own, the shared pool is spread too.
#[tokio::test]
async fn pooled_publishes_use_every_listener() -> Result<()> {
    let (stubs, mut config) = listeners(4)?;
    config.publish_shard_streams = 0;
    let client = connect(&stubs, config).await?;
    for stream in 0..200 {
        publish(&client, &format!("s{stream}")).await?;
    }
    let sent = publishes(&stubs);
    assert!(sent.iter().all(|count| *count > 0), "unused: {sent:?}");
    assert_eq!(live(&stubs), [1, 1, 1, 1]);
    Ok(())
}

/// Publishes to one shard stay on one connection, whoever makes them at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_shard_stays_on_one_listener() -> Result<()> {
    let (stubs, config) = listeners(4)?;
    let client = connect(&stubs, config).await?;
    let mut publishing = tokio::task::JoinSet::new();
    for _ in 0..40 {
        let client = Arc::clone(&client);
        publishing.spawn(async move { publish(&client, "orders").await });
    }
    while let Some(done) = publishing.join_next().await {
        done??;
    }
    let mut sent = publishes(&stubs);
    sent.sort_unstable();
    assert_eq!(sent, [0, 0, 0, 40]);
    Ok(())
}

/// Clients with one stream each do not all pick the same listener.
#[tokio::test]
async fn separate_clients_choose_different_listeners() -> Result<()> {
    let (stubs, config) = listeners(4)?;
    for _ in 0..30 {
        let client = connect(&stubs, config.clone()).await?;
        publish(&client, "orders").await?;
    }
    let used = publishes(&stubs).iter().filter(|count| **count > 0).count();
    assert!(used > 1, "30 clients all used one listener");
    Ok(())
}

/// Only publishes open connections to the other listeners.
#[tokio::test]
async fn a_client_that_does_not_publish_keeps_one_connection() -> Result<()> {
    let (stubs, config) = listeners(4)?;
    let client = connect(&stubs, config).await?;
    let mut subscriptions = Vec::new();
    for _ in 0..10 {
        subscriptions.push(client.subscribe("t1", "default", "orders").await?);
    }
    client
        .cache_put(
            "t1",
            "default",
            "c",
            "k",
            bytes::Bytes::from_static(b"v"),
            None,
        )
        .await?;
    assert_eq!(live(&stubs), [1, 0, 0, 0]);
    Ok(())
}

/// A broker that names one port, or none, gets one connection.
#[tokio::test]
async fn a_single_listener_gets_one_connection() -> Result<()> {
    for named in [true, false] {
        let (server_config, cert) = build_server_config()?;
        let stub = StubBroker::start_with(server_config, accept)?;
        if named {
            stub.name_listeners(vec![stub.addr.port()]);
        }
        let stubs = [stub];
        let client = connect(&stubs, default_config(cert)?).await?;
        for stream in 0..50 {
            publish(&client, &format!("s{stream}")).await?;
        }
        assert_eq!(stubs[0].publishes(), 50);
        assert_eq!(stubs[0].accepted_connections(), 1, "named: {named}");
    }
    Ok(())
}

/// `cluster_conn_pool` bounds the spread as it does any other growth.
#[tokio::test]
async fn the_ceiling_bounds_the_spread() -> Result<()> {
    for ceiling in [1, 2] {
        let (stubs, mut config) = listeners(4)?;
        config.cluster_conn_pool = ceiling;
        let client = connect(&stubs, config).await?;
        let mut publishing = tokio::task::JoinSet::new();
        for stream in 0..40 {
            let client = Arc::clone(&client);
            publishing.spawn(async move { publish(&client, &format!("s{stream}")).await });
        }
        while let Some(done) = publishing.join_next().await {
            done??;
        }
        let accepted: usize = stubs.iter().map(StubBroker::accepted_connections).sum();
        assert_eq!(accepted, ceiling);
    }
    Ok(())
}

/// **A named port that never answers costs one short wait and no publish.**
/// The dials to it go on in the background; the publishes use the connection
/// the client has.
#[tokio::test]
async fn unreachable_listeners_do_not_stall_publishes() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let stubs = [StubBroker::start_with(server_config, accept)?];
    // Bound and never read, as a firewall that drops packets looks.
    let silent = (0..3)
        .map(|_| UdpSocket::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut ports = vec![stubs[0].addr.port()];
    for socket in &silent {
        ports.push(socket.local_addr()?.port());
    }
    stubs[0].name_listeners(ports);
    let client = connect(&stubs, default_config(cert)?).await?;

    let started = Instant::now();
    for stream in 0..50 {
        publish(&client, &format!("s{stream}")).await?;
    }
    let took = started.elapsed();
    // One wait (a second in tests) for the three of them, not one each.
    assert!(took < Duration::from_secs(2), "50 publishes took {took:?}");
    assert_eq!(stubs[0].publishes(), 50);
    assert_eq!(stubs[0].accepted_connections(), 1);
    // The subscriptions and cache requests of such a client are untouched.
    client.subscribe("t1", "default", "orders").await?;
    Ok(())
}

/// **A caller that gives up sooner than the wait does not start it over.** The
/// wait runs from the dial, so publishes with a short timeout stop failing as
/// soon as it is up, not when the dial is.
#[tokio::test]
async fn publishes_given_up_early_do_not_repeat_the_wait() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let stubs = [StubBroker::start_with(server_config, accept)?];
    let silent = UdpSocket::bind("127.0.0.1:0")?;
    stubs[0].name_listeners(vec![stubs[0].addr.port(), silent.local_addr()?.port()]);
    let client = connect(&stubs, default_config(cert)?).await?;

    let started = Instant::now();
    for stream in ["a", "b", "c"] {
        let limit = Duration::from_millis(200);
        while tokio::time::timeout(limit, publish(&client, stream))
            .await
            .is_err()
        {
            // The dial itself runs for 10 s, and the wait for one.
            let took = started.elapsed();
            assert!(took < Duration::from_secs(5), "failing after {took:?}");
        }
    }
    Ok(())
}

/// A listener that cannot be reached does not cost the ones that can.
#[tokio::test]
async fn an_unreachable_listener_leaves_the_others_in_use() -> Result<()> {
    let (stubs, mut config) = listeners(3)?;
    config.publish_shard_streams = 16;
    let silent = UdpSocket::bind("127.0.0.1:0")?;
    let mut ports: Vec<u16> = stubs.iter().map(|stub| stub.addr.port()).collect();
    ports.insert(1, silent.local_addr()?.port());
    for stub in &stubs {
        stub.name_listeners(ports.clone());
    }
    let client = connect(&stubs, config).await?;
    for stream in 0..12 {
        publish(&client, &format!("s{stream}")).await?;
        // Lets a dial nobody waited for finish.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let sent = publishes(&stubs);
    assert!(sent.iter().all(|count| *count > 0), "unused: {sent:?}");
    Ok(())
}

/// A remapped port can lead to another broker. Its certificate gives it away,
/// and nothing is published to it.
#[tokio::test]
async fn a_port_that_leads_to_another_broker_is_not_used() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let (other_config, other_cert) = build_server_config()?;
    let stubs = [
        StubBroker::start_with(server_config, accept)?,
        StubBroker::start_with(other_config, accept)?,
    ];
    stubs[0].name_listeners(stubs.iter().map(|stub| stub.addr.port()).collect());
    // Trusts both, as a client that skips verification would.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.clone())?;
    roots.add(other_cert)?;
    let mut config = default_config(cert)?;
    config.quinn = quinn::ClientConfig::with_root_certificates(Arc::new(roots))?;
    let client = connect(&stubs, config).await?;
    for stream in 0..20 {
        publish(&client, &format!("s{stream}")).await?;
    }
    assert_eq!(publishes(&stubs), [20, 0]);
    Ok(())
}

/// **Losing one listener's connection fails only what was on it.** The
/// client is kept, its subscriptions too, and the next publish goes out.
#[tokio::test]
async fn a_lost_listener_connection_is_replaced_in_place() -> Result<()> {
    let (stubs, config) = listeners(4)?;
    let client = connect(&stubs, config).await?;
    let broker = client.client().await;
    let _subscription = client.subscribe("t1", "default", "orders").await?;
    for stream in ["a", "b", "c", "d"] {
        publish(&client, stream).await?;
    }

    stubs[2].drop_connections();
    until(|| live(&stubs)[2] == 0).await;
    until_async(|| async { broker.connection_count() == 3 }).await;
    assert!(broker.is_usable(), "one listener is not the broker");

    for stream in ["a", "b", "c", "d"] {
        // The stream's writer may not have noticed yet.
        if publish(&client, stream).await.is_err() {
            publish(&client, stream).await?;
        }
    }
    assert!(Arc::ptr_eq(
        &broker,
        &client.connect_to(stubs[0].addr).await?
    ));
    assert_eq!(live(&stubs), [1, 1, 1, 1], "dialled again");
    assert_eq!(stubs[0].accepted_connections(), 1);
    Ok(())
}

/// **Losing the first connection ends the others before the client is
/// replaced**, so nothing in flight on them can land after a publish the new
/// client makes to the same shard.
#[tokio::test]
async fn the_first_connection_takes_the_others_with_it() -> Result<()> {
    let (stubs, config) = listeners(4)?;
    let client = connect(&stubs, config).await?;
    let before = client.client().await;
    for stream in ["a", "b", "c", "d"] {
        publish(&client, stream).await?;
    }

    stubs[0].drop_connections();
    until_async(|| async { !before.is_usable() }).await;
    let after = client.connect_to(stubs[0].addr).await?;
    assert!(!Arc::ptr_eq(&before, &after));
    until(|| live(&stubs) == [1, 0, 0, 0]).await;
    Ok(())
}

/// An idempotent producer re-sends what a lost listener held without
/// replacing the client, whose other publishes are still on their way.
#[tokio::test]
async fn an_idempotent_producer_keeps_the_client_when_a_listener_is_lost() -> Result<()> {
    let (stubs, config) = listeners(2)?;
    let client = connect(&stubs, config).await?;
    lose_a_listener_mid_batch(&client, &stubs).await
}

/// The same when the shards' leader is not the broker the client entered at.
#[tokio::test]
async fn a_leader_losing_a_listener_does_not_cost_the_entry_broker() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let stubs = broker(&server_config, 2)?;
    let leader = stubs[0].addr.to_string();
    let entry = [StubBroker::start_with(server_config, move |request_id| {
        Message::PublishRefused {
            request_id,
            reason: PublishRefusalReason::NotLeader {
                node_id: "leader".to_string(),
                addr: Some(leader.clone()),
            },
            message: "not the leader".to_string(),
        }
    })?];
    let client = connect(&entry, default_config(cert)?).await?;
    lose_a_listener_mid_batch(&client, &stubs).await
}

async fn lose_a_listener_mid_batch(client: &Arc<Client>, stubs: &[StubBroker]) -> Result<()> {
    let entry = client.client().await;
    let producer = Arc::new(client.idempotent_producer().await?);
    // Two shards, so one is on the second listener.
    for stream in ["a", "b"] {
        producer
            .publish("t1", "default", stream, b"x".to_vec())
            .await?;
    }
    assert_eq!(live(stubs), [1, 1]);

    let before = stubs[1].sequences().len();
    stubs[1].hold_acks();
    let mut publishing = tokio::task::JoinSet::new();
    for stream in ["a", "b"] {
        let producer = Arc::clone(&producer);
        publishing.spawn(async move {
            producer
                .publish("t1", "default", stream, b"y".to_vec())
                .await
        });
    }
    until(|| stubs[1].sequences().len() > before).await;
    stubs[1].drop_connections();
    stubs[1].release_acks();
    while let Some(done) = publishing.join_next().await {
        done??;
    }
    assert!(
        stubs[1].sequences().len() > before + 1,
        "the batch was re-sent through the same listener"
    );
    assert!(Arc::ptr_eq(&entry, &client.client().await));
    Ok(())
}

/// **A broker that dies silently costs one failed publish.** Its connections
/// time out one after another, so the one lost first is no proof that the
/// others work.
#[tokio::test]
async fn a_silent_broker_is_left_when_its_first_connection_times_out() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let transport = TransportConfig {
        max_idle_timeout: Some(Duration::from_secs(2)),
        keep_alive_interval: Some(Duration::from_millis(250)),
        ..TransportConfig::default()
    };
    let dying = (0..2)
        .map(|_| StubBroker::start_transport(server_config.clone(), transport.clone(), accept))
        .collect::<Result<Vec<_>>>()?;
    let paths = [
        Path::to(dying[0].addr).await?,
        Path::to(dying[1].addr).await?,
    ];
    for stub in &dying {
        stub.name_listeners(paths.iter().map(|path| path.addr.port()).collect());
    }
    let healthy = StubBroker::start_with(server_config, accept)?;
    let seeds = [paths[0].addr, healthy.addr];
    let config = default_config(cert)?;
    // Which seed it starts on is up to the client.
    let on_the_dying_one = async {
        loop {
            let client =
                Client::connect_with_policy(&seeds, "localhost", config.clone(), policy()).await?;
            let broker = client.client().await;
            if broker.dialled() == paths[0].addr {
                return anyhow::Ok((client, broker));
            }
        }
    };
    let (client, before) =
        tokio::time::timeout(Duration::from_secs(20), on_the_dying_one).await??;
    publish(&client, "a").await?;
    let on_second = if dying[1].publishes() == 1 { "a" } else { "b" };
    publish(&client, "b").await?;
    assert_eq!(publishes(&dying), [1, 1]);

    // The second listener's connection times out well before the first one.
    paths[1].cut();
    let (failed, ()) = tokio::join!(publish(&client, on_second), async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        paths[0].cut();
    });
    failed.expect_err("the broker is gone");
    publish(&client, on_second).await?;
    assert_eq!(healthy.publishes(), 1);
    assert_eq!(before.connection_count(), 0, "nothing can still land there");
    Ok(())
}

/// An idempotent producer's shards are spread the same way.
#[tokio::test]
async fn an_idempotent_producer_uses_every_listener() -> Result<()> {
    let (stubs, config) = listeners(4)?;
    let client = connect(&stubs, config).await?;
    let producer: IdempotentProducer = client.idempotent_producer().await?;
    for stream in ["a", "b", "c", "d"] {
        producer
            .publish("t1", "default", stream, b"x".to_vec())
            .await?;
    }
    let used: HashSet<usize> = (0..4)
        .filter(|index| !stubs[*index].sequences().is_empty())
        .collect();
    assert_eq!(used.len(), 4);
    Ok(())
}

/// A network path to a listener, which can be cut without either end hearing
/// of it.
struct Path {
    addr: SocketAddr,
    cut: Arc<AtomicBool>,
}

impl Path {
    /// For one client connection at a time.
    async fn to(listener: SocketAddr) -> Result<Self> {
        let near = tokio::net::UdpSocket::bind("127.0.0.1:0").await?;
        let far = tokio::net::UdpSocket::bind("127.0.0.1:0").await?;
        far.connect(listener).await?;
        for socket in [&near, &far] {
            // Loopback datagrams are larger than macOS sends by default.
            socket2::SockRef::from(socket).set_send_buffer_size(1 << 20)?;
        }
        let path = Self {
            addr: near.local_addr()?,
            cut: Arc::default(),
        };
        let cut = Arc::clone(&path.cut);
        tokio::spawn(async move {
            let (mut out, mut back) = (vec![0; 65536], vec![0; 65536]);
            let mut client = None;
            loop {
                tokio::select! {
                    Ok((len, from)) = near.recv_from(&mut out) => {
                        client = Some(from);
                        if !cut.load(Ordering::SeqCst) {
                            let _ = far.send(&out[..len]).await;
                        }
                    }
                    Ok(len) = far.recv(&mut back) => {
                        if let Some(client) = client && !cut.load(Ordering::SeqCst) {
                            let _ = near.send_to(&back[..len], client).await;
                        }
                    }
                }
            }
        });
        Ok(path)
    }

    fn cut(&self) {
        self.cut.store(true, Ordering::SeqCst);
    }
}

async fn until(condition: impl Fn() -> bool) {
    until_async(|| async { condition() }).await;
}

async fn until_async<F: Future<Output = bool>>(condition: impl Fn() -> F) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the condition should hold within 5 s");
}
