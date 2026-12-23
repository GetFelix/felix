//! How a wide stream's shards are shared out over a broker's listeners, and
//! that each shard keeps one writer while they are.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use anyhow::Result;
use bytes::Bytes;
use felix_wire::AckMode;
use felix_wire::routing::shard_for;

use super::listeners::{connect, listeners};
use super::stub_broker::{Arrival, Arrivals, StubBroker};
use crate::cluster::Client;
use crate::{ClientConfig, Connection};

const SHARDS: u32 = 48;

/// One broker with `count` listeners and a `SHARDS` wide stream, and what
/// arrives at any of them.
fn wide(count: usize) -> Result<(Vec<StubBroker>, ClientConfig, Arrivals)> {
    let (stubs, config) = listeners(count)?;
    let arrivals = Arrivals::default();
    for stub in &stubs {
        stub.set_width(SHARDS);
        stub.log_to(&arrivals);
    }
    Ok((stubs, config, arrivals))
}

/// `rounds` publishes to each of `shards`, a round of them at once.
async fn publish_to(client: &Arc<Client>, shards: &[u32], rounds: usize) -> Result<()> {
    for _ in 0..rounds {
        let mut publishing = tokio::task::JoinSet::new();
        for shard in shards.iter().copied() {
            let client = Arc::clone(client);
            publishing.spawn(async move {
                client
                    .publish_on_shard(
                        "t1",
                        "default",
                        "orders",
                        shard,
                        b"x".to_vec(),
                        AckMode::PerMessage,
                    )
                    .await
            });
        }
        while let Some(done) = publishing.join_next().await {
            done??;
        }
    }
    Ok(())
}

fn shard_of(arrival: &Arrival) -> u32 {
    let key = arrival.key.as_deref();
    arrival.shard.unwrap_or_else(|| shard_for(SHARDS, key))
}

/// How many shards each listener carries, most first, having checked that
/// each shard has one writer.
fn shares(arrivals: &Arrivals) -> Vec<usize> {
    let mut writers = HashMap::new();
    let mut shares: HashMap<SocketAddr, HashSet<u32>> = HashMap::new();
    for arrival in arrivals.lock().unwrap().iter() {
        let shard = shard_of(arrival);
        let writer = *writers.entry(shard).or_insert(arrival.writer);
        assert_eq!(writer, arrival.writer, "shard {shard} has two writers");
        shares.entry(arrival.listener).or_default().insert(shard);
    }
    let mut shares: Vec<usize> = shares.values().map(HashSet::len).collect();
    shares.sort_unstable_by(|a, b| b.cmp(a));
    shares
}

fn writers(arrivals: &Arrivals) -> usize {
    let arrivals = arrivals.lock().unwrap();
    let writers: HashSet<_> = arrivals.iter().map(|arrival| arrival.writer).collect();
    writers.len()
}

/// **A wide stream's shards are spread evenly over the listeners.** The four
/// with streams of their own go one to each listener, and the other 44 take
/// turns over one pooled writer on each. So it is exact, with nothing left to
/// how a hash falls.
#[tokio::test]
async fn a_wide_stream_gives_each_listener_its_share() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    let client = connect(&stubs, config).await?;
    let shards: Vec<u32> = (0..SHARDS).collect();
    publish_to(&client, &shards, 5).await?;
    assert_eq!(shares(&arrivals), [12, 12, 12, 12]);
    // More streams would cost throughput and spread it no better.
    assert_eq!(writers(&arrivals), 8);
    Ok(())
}

/// A client sends a broker only the shards it owns, which can be every fourth
/// one. They are spread all the same.
#[tokio::test]
async fn the_shards_one_broker_of_four_owns_are_spread_too() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    let client = connect(&stubs, config).await?;
    let owned: Vec<u32> = (2..SHARDS).step_by(4).collect();
    publish_to(&client, &owned, 2).await?;
    assert_eq!(shares(&arrivals), [3, 3, 3, 3]);
    Ok(())
}

/// An identity shares its parent's connections and spreads its shards over
/// them the same way.
#[tokio::test]
async fn an_identitys_shards_are_spread_too() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    let client = connect(&stubs, config).await?;
    let identity = client.with_identity_token("t1", "other").await?;
    let shards: Vec<u32> = (0..SHARDS).collect();
    publish_to(&Arc::new(identity), &shards, 2).await?;
    assert_eq!(shares(&arrivals), [12, 12, 12, 12]);
    Ok(())
}

/// A plain connection opens its pool at once, one connection per listener,
/// and shares a wide stream out over them.
#[tokio::test]
async fn a_plain_connections_shards_are_spread_too() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    let connection = Connection::connect(stubs[0].addr, "localhost", config).await?;
    let publisher = connection.publisher().await?;
    for shard in (0..SHARDS).chain(0..SHARDS) {
        publisher
            .publish_on_shard(
                "t1",
                "default",
                "orders",
                shard,
                b"x".to_vec(),
                AckMode::PerMessage,
            )
            .await?;
    }
    assert_eq!(shares(&arrivals), [12, 12, 12, 12]);
    Ok(())
}

/// A broker with one listener gets what it always did: four shards with
/// streams of their own, and one pooled writer for the rest.
#[tokio::test]
async fn one_listener_keeps_one_pooled_writer() -> Result<()> {
    let (stubs, config, arrivals) = wide(1)?;
    let client = connect(&stubs, config).await?;
    let shards: Vec<u32> = (0..SHARDS).collect();
    publish_to(&client, &shards, 3).await?;
    assert_eq!(shares(&arrivals), [48]);
    assert_eq!(writers(&arrivals), 5);
    assert_eq!(stubs[0].accepted_connections(), 1);
    Ok(())
}

/// `cluster_conn_pool` limits the writers with the connections.
#[tokio::test]
async fn the_ceiling_limits_the_pooled_writers() -> Result<()> {
    let (stubs, mut config, arrivals) = wide(4)?;
    config.cluster_conn_pool = 2;
    let client = connect(&stubs, config).await?;
    let shards: Vec<u32> = (0..SHARDS).collect();
    publish_to(&client, &shards, 3).await?;
    assert_eq!(shares(&arrivals), [24, 24]);
    assert_eq!(writers(&arrivals), 6);
    Ok(())
}

/// With a listener out of reach its writer is on another one, and there it
/// stays: every shard keeps the writer it had.
#[tokio::test]
async fn an_unreachable_listener_moves_no_shard() -> Result<()> {
    let (stubs, config, arrivals) = wide(3)?;
    let silent = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let mut ports: Vec<u16> = stubs.iter().map(|stub| stub.addr.port()).collect();
    ports.push(silent.local_addr()?.port());
    for stub in &stubs {
        stub.name_listeners(ports.clone());
    }
    let client = connect(&stubs, config).await?;
    let shards: Vec<u32> = (0..SHARDS).collect();
    publish_to(&client, &shards, 5).await?;
    let shares = shares(&arrivals);
    assert_eq!(shares.iter().sum::<usize>(), 48);
    assert_eq!(shares.len(), 3, "{shares:?}");
    Ok(())
}

/// **Every way of naming a shard reaches the same writer.** By number, by a
/// key, and through an idempotent producer.
#[tokio::test]
async fn a_shard_has_one_writer_however_it_is_named() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    let client = connect(&stubs, config).await?;
    let producer = client.idempotent_producer().await?;
    for n in 0..200 {
        let key = Bytes::from(format!("k{n}"));
        client
            .publish_keyed(
                "t1",
                "default",
                "orders",
                b"keyed".to_vec(),
                key.clone(),
                AckMode::PerMessage,
            )
            .await?;
        producer
            .publish_keyed("t1", "default", "orders", key, b"numbered".to_vec())
            .await?;
    }
    client
        .publish("t1", "default", "orders", b"x".to_vec(), AckMode::PerBatch)
        .await?;
    let shards: Vec<u32> = (0..SHARDS).collect();
    publish_to(&client, &shards, 1).await?;
    assert_eq!(shares(&arrivals), [12, 12, 12, 12]);
    Ok(())
}

/// **A shard's publishes stay in order while a writer dies under them.** Those
/// on the lost connection fail, and what arrives is never out of order.
#[tokio::test]
async fn a_shard_stays_in_order_when_its_writer_dies() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    let client = connect(&stubs, config).await?;
    let over = Arc::new(AtomicBool::new(false));
    let mut publishing = tokio::task::JoinSet::new();
    for shard in 0..SHARDS {
        let (client, over) = (Arc::clone(&client), Arc::clone(&over));
        publishing.spawn(async move {
            let publish = |n: u32| {
                let client = Arc::clone(&client);
                async move {
                    let payload = n.to_be_bytes().to_vec();
                    client
                        .publish_on_shard(
                            "t1",
                            "default",
                            "orders",
                            shard,
                            payload,
                            AckMode::PerMessage,
                        )
                        .await
                        .is_err()
                }
            };
            let (mut failed, mut next, mut clean) = (0, 0, 0);
            // On through every loss, and until this shard has recovered.
            while clean < 3 {
                let sent = (next..next + 4).map(|n| Box::pin(publish(n)));
                let lost = in_order(sent.collect()).await;
                next += 4;
                failed += lost;
                clean = match lost {
                    0 if over.load(Ordering::SeqCst) => clean + 1,
                    _ => 0,
                };
            }
            failed
        });
    }
    let seen = || arrivals.lock().unwrap().len();
    for (stub, after) in [(2, 1500), (3, 4000), (2, 6500)] {
        while seen() < after {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        stubs[stub].drop_connections();
    }
    over.store(true, Ordering::SeqCst);
    let mut failed = 0;
    let recover = async {
        while let Some(done) = publishing.join_next().await {
            failed += done?;
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), recover).await??;
    assert!(failed > 0, "nothing was in flight on the lost connections");

    let mut last: HashMap<u32, u32> = HashMap::new();
    for arrival in arrivals.lock().unwrap().iter() {
        let shard = shard_of(arrival);
        let n = u32::from_be_bytes(arrival.payload[..4].try_into()?);
        if let Some(last) = last.insert(shard, n) {
            assert!(last < n, "shard {shard}: {n} arrived after {last}");
        }
    }
    Ok(())
}

/// Poll `publishes` first to last every time, so they are queued in that
/// order, and count those that failed.
async fn in_order<F: Future<Output = bool> + Unpin>(mut publishes: Vec<F>) -> usize {
    let mut failed = 0;
    std::future::poll_fn(|cx| {
        publishes.retain_mut(|publish| match Pin::new(publish).poll(cx) {
            Poll::Ready(true) => {
                failed += 1;
                false
            }
            Poll::Ready(false) => false,
            Poll::Pending => true,
        });
        if publishes.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    failed
}

/// Finishing covers the pooled writers, and none opens afterwards.
#[tokio::test]
async fn finish_ends_every_pooled_writer() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    let client = connect(&stubs, config).await?;
    let shards: Vec<u32> = (0..SHARDS).collect();
    publish_to(&client, &shards, 1).await?;
    // The `Client` would replace a finished connection on its next publish.
    let publisher = client.client().await.publisher().await?;
    publisher.finish().await?;
    for shard in 0..SHARDS {
        let late = b"late".to_vec();
        let late =
            publisher.publish_on_shard("t1", "default", "orders", shard, late, AckMode::PerMessage);
        late.await.expect_err("published after finish");
    }
    assert_eq!(arrivals.lock().unwrap().len(), SHARDS as usize);
    Ok(())
}
