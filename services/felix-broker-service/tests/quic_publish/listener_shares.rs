//! What reaches each of a broker's listeners when default clients publish to
//! a wide stream (#4078). The broker counts nothing per listener, so each port
//! it names is a relay that counts the bytes on their way to it.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};

use felix_broker_service::serving::limits::ListenerLimits;
use felix_broker_service::serving::quic::{ConnectionLimit, serve_with_shutdown};
use felix_client::Client;
use tokio::net::UdpSocket;

use super::shard_streams::leading;
use super::*;

const LISTENERS: usize = 4;
const SHARDS: u32 = 48;
const CLIENTS: usize = 4;
/// Enough that the payloads outweigh everything else a client sends.
const PUBLISHES: usize = 10;
const PAYLOAD: usize = 4096;

/// **Four clients publishing evenly to 48 shards give each of four listeners
/// about a quarter.** Each client puts 12 shards on every listener, so what is
/// left to vary is handshakes, acknowledgements and retransmits. A fifth of the
/// share either way allows for those. Before, each client put 45 of the shards
/// on one listener.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_wide_streams_publishes_reach_every_listener_evenly() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let log = felix_storage::log::LogConfig {
        fsync_mode: felix_storage::log::FsyncMode::None,
        preallocate_segments: false,
        ..Default::default()
    };
    let storage = felix_broker::DurableStorage::open(dir.path(), log)?;
    let broker =
        Arc::new(Broker::new(standalone::log_cache(dir.path())?).with_durable_storage(storage));
    let groups = standalone::Standalone::start_with(&broker, Some(leading(SHARDS)), None)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    let wide = StreamMetadata {
        durable: true,
        shards: SHARDS,
        replication_factor: Some(1),
        ..Default::default()
    };
    broker
        .register_stream("t1", "default", "orders", wide)
        .await?;
    let (server_config, cert) = build_server_config()?;
    let auth = auth_fixture("t1", vec!["stream.publish:stream:t1/*/*".to_string()]);

    let relays = consecutive_relays().await?;
    let mut broker_config = felix_broker_service::config::BrokerConfig::from_env()?;
    // The ports a broker names count up from this one.
    broker_config.quic_bind = relays[0].local_addr()?;
    broker_config.quic_listeners = LISTENERS;
    let mut tasks = tokio::task::JoinSet::new();
    let mut received = Vec::new();
    for relay in relays {
        let server = Arc::new(QuicServer::bind(
            "127.0.0.1:0".parse()?,
            server_config.clone(),
            TransportConfig::default(),
        )?);
        let count = Arc::new(AtomicUsize::new(0));
        received.push(Arc::clone(&count));
        tasks.spawn(relay_to(relay, server.local_addr()?, count));
        let serving = serve_with_shutdown(
            server,
            Arc::clone(&broker),
            broker_config.clone(),
            Arc::clone(&auth.auth),
            tokio_util::sync::CancellationToken::new(),
            tokio_util::task::TaskTracker::new(),
            groups.cluster(),
            ConnectionLimit::new(broker_config.max_client_connections),
            ListenerLimits::from_config(&broker_config),
        );
        tasks.spawn(async move {
            let _ = serving.await;
        });
    }

    let config = build_client_config(cert, &auth)?;
    let seeds = [broker_config.quic_bind];

    // Until every shard is open, with a client of its own.
    let opening = Client::connect(&seeds, "localhost", config.clone()).await?;
    for shard in 0..SHARDS {
        standalone::until("the shard", Duration::from_secs(30), || {
            publish_once(&opening, shard, 1)
        })
        .await?;
    }
    drop(opening);

    // Each client publishes to every shard once, which settles where they go,
    // before anything is counted.
    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        clients.push(settled_client(&seeds, &config).await?);
    }
    for count in &received {
        count.store(0, Ordering::Relaxed);
    }

    let mut publishing = tokio::task::JoinSet::new();
    for client in &clients {
        for shard in 0..SHARDS {
            let client = Arc::clone(client);
            publishing.spawn(async move {
                for _ in 0..PUBLISHES {
                    publish_once(&client, shard, PAYLOAD).await?;
                }
                anyhow::Ok(())
            });
        }
    }
    while let Some(done) = publishing.join_next().await {
        done??;
    }

    let received: Vec<usize> = received.iter().map(|r| r.load(Ordering::Relaxed)).collect();
    let total: usize = received.iter().sum();
    assert!(total > CLIENTS * SHARDS as usize * PUBLISHES * PAYLOAD);
    let shares: Vec<f64> = received
        .iter()
        .map(|bytes| 100.0 * *bytes as f64 / total as f64)
        .collect();
    for (index, share) in shares.iter().enumerate() {
        println!("listener {index}: {share:.1}% of {total} bytes");
    }
    assert!(
        shares.iter().all(|share| (20.0..=30.0).contains(share)),
        "uneven: {shares:.1?}"
    );
    Ok(())
}

/// A client that has published to every shard, and reached every listener in
/// time.
///
/// A client gives a listener 250 ms to answer its first connection and then
/// places the stream elsewhere for good, which a busy machine can cause. A
/// publish waits that long when it happens, so a client none of whose
/// publishes took as long has not given up on any listener. Any other is
/// replaced, however its shards fell.
async fn settled_client(seeds: &[SocketAddr], config: &ClientConfig) -> Result<Arc<Client>> {
    const LISTENER_WAIT: Duration = Duration::from_millis(250);
    for _ in 0..20 {
        let client = Client::connect(seeds, "localhost", config.clone()).await?;
        let mut slowest = Duration::ZERO;
        for shard in 0..SHARDS {
            let started = std::time::Instant::now();
            publish_once(&client, shard, 1).await?;
            slowest = slowest.max(started.elapsed());
        }
        if slowest < LISTENER_WAIT {
            return Ok(Arc::new(client));
        }
        println!("a publish took {slowest:?}; trying another client");
    }
    anyhow::bail!("this machine is too slow to connect to a listener in {LISTENER_WAIT:?}")
}

async fn publish_once(client: &Client, shard: u32, bytes: usize) -> Result<()> {
    let (payload, ack) = (vec![0; bytes], AckMode::PerMessage);
    client
        .publish_on_shard("t1", "default", "orders", shard, payload, ack)
        .await
        .map(drop)
}

/// Sockets on [`LISTENERS`] ports in a row, as a broker binds its listeners.
async fn consecutive_relays() -> Result<Vec<UdpSocket>> {
    'attempt: for _ in 0..100 {
        let first = relay_socket(0).await?;
        let base = first.local_addr()?.port();
        let mut relays = vec![first];
        for offset in 1..LISTENERS as u16 {
            let Some(port) = base.checked_add(offset) else {
                continue 'attempt;
            };
            match relay_socket(port).await {
                Ok(socket) => relays.push(socket),
                Err(_) => continue 'attempt,
            }
        }
        return Ok(relays);
    }
    anyhow::bail!("no {LISTENERS} free ports in a row")
}

async fn relay_socket(port: u16) -> Result<UdpSocket> {
    let socket = UdpSocket::bind(("127.0.0.1", port)).await?;
    let options = socket2::SockRef::from(&socket);
    // Loopback datagrams are larger than macOS sends by default, and a burst
    // from every client should not overflow the relay.
    options.set_send_buffer_size(1 << 20)?;
    options.set_recv_buffer_size(1 << 20)?;
    Ok(socket)
}

/// Pass datagrams between clients on `near` and `listener`, counting the bytes
/// that go to it.
async fn relay_to(near: UdpSocket, listener: SocketAddr, received: Arc<AtomicUsize>) {
    let near = Arc::new(near);
    let mut routes: HashMap<SocketAddr, Arc<UdpSocket>> = HashMap::new();
    let mut backs = tokio::task::JoinSet::new();
    let mut buffer = vec![0; 65536];
    loop {
        let Ok((len, client)) = near.recv_from(&mut buffer).await else {
            continue;
        };
        received.fetch_add(len, Ordering::Relaxed);
        if let Entry::Vacant(route) = routes.entry(client) {
            let far = Arc::new(relay_socket(0).await.expect("a relay socket"));
            route.insert(Arc::clone(&far));
            let near = Arc::clone(&near);
            backs.spawn(async move {
                let mut buffer = vec![0; 65536];
                loop {
                    if let Ok((len, _)) = far.recv_from(&mut buffer).await {
                        let _ = near.send_to(&buffer[..len], client).await;
                    }
                }
            });
        }
        let _ = routes[&client].send_to(&buffer[..len], listener).await;
    }
}
