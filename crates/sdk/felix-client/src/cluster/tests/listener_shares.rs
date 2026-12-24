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
use crate::{ClientConfig, Connection, ReconnectPolicy};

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
    arrival
        .shard
        .unwrap_or_else(|| shard_for(arrival.width, key))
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

/// A client that retries for as long as a width takes to be asked again.
async fn patient(stubs: &[StubBroker], config: ClientConfig) -> Result<Arc<Client>> {
    let policy = ReconnectPolicy {
        attempts: Some(20),
        backoff: std::time::Duration::from_millis(50),
        max_backoff: std::time::Duration::from_millis(50),
        deadline: None,
    };
    Client::connect_with_policy(&[stubs[0].addr], "localhost", config, policy)
        .await
        .map(Arc::new)
}

async fn publish_keyed(client: &Client, key: &Bytes) -> Result<()> {
    let payload = key.to_vec();
    let ack = AckMode::PerMessage;
    client
        .publish_keyed("t1", "default", "orders", payload, key.clone(), ack)
        .await
        .map(drop)
}

/// **A stream first published to before the broker knows it is spread once it
/// does.** The broker answers 0 shards, which must not stand for the width for
/// good.
#[tokio::test]
async fn a_stream_created_after_the_first_publish_is_spread() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    for stub in &stubs {
        stub.check_widths();
        stub.hide_width(true);
        stub.set_width(0);
    }
    let client = patient(&stubs, config).await?;
    let shards: Vec<u32> = (0..SHARDS).collect();
    publish_to(&client, &shards[..8], 1)
        .await
        .expect_err("the broker does not know the stream");
    let key = Bytes::from("k");
    publish_keyed(&client, &key)
        .await
        .expect_err("nor for a key");
    for stub in &stubs {
        stub.hide_width(false);
        stub.set_width(SHARDS);
    }
    publish_to(&client, &shards, 2).await?;
    for n in 0..200 {
        publish_keyed(&client, &Bytes::from(format!("k{n}"))).await?;
    }
    assert_eq!(shares(&arrivals), [12, 12, 12, 12]);
    Ok(())
}

/// **A client that cannot learn the width does not put a key on the wrong
/// writer, nor in the wrong shard.** Its keyed publishes wait for the width,
/// and records with several keys are not sent as one batch.
#[tokio::test]
async fn keyed_publishes_go_through_once_the_width_is_learned() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    for stub in &stubs {
        stub.check_widths();
        stub.hide_width(true);
    }
    let client = patient(&stubs, config).await?;
    let shards: Vec<u32> = (0..SHARDS).collect();
    // The caller named the shard, so nothing has to be learned.
    publish_to(&client, &shards, 1).await?;
    assert_eq!(shares(&arrivals), [12, 12, 12, 12]);

    let before = arrivals.lock().unwrap().len();
    let keys: Vec<Bytes> = (0..32).map(|n| Bytes::from(format!("k{n}"))).collect();
    let records = keys.iter().map(|key| (key.clone(), key.to_vec())).collect();
    let several = client.publish_records("t1", "default", "orders", records, AckMode::PerBatch);
    let reveal = async {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(arrivals.lock().unwrap().len(), before, "sent by a guess");
        stubs.iter().for_each(|stub| stub.hide_width(false));
    };
    let (one, several, ()) = tokio::join!(publish_keyed(&client, &keys[7]), several, reveal);
    one?;
    for piece in several.shards {
        piece.outcome?;
    }
    for (key, payloads) in stubs.iter().flat_map(StubBroker::batches) {
        let shard = shard_for(SHARDS, key.as_deref());
        for payload in payloads {
            assert_eq!(shard_for(SHARDS, Some(&payload)), shard, "in another shard");
        }
    }
    assert_eq!(shares(&arrivals), [12, 12, 12, 12]);
    Ok(())
}

/// **A shard keeps one writer while its stream's width comes and goes.** On
/// several threads, some tasks name a shard and some only a key, and the
/// stream is deleted, created again at another width, and hidden from those
/// who ask, all while they publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_has_one_writer_while_its_width_changes() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    stubs.iter().for_each(StubBroker::check_widths);
    let client = connect(&stubs, config).await?;
    let over = Arc::new(AtomicBool::new(false));
    let mut publishing = tokio::task::JoinSet::new();
    for task in 0..64u32 {
        let (client, over) = (Arc::clone(&client), Arc::clone(&over));
        publishing.spawn(async move {
            let (t, ns, stream, ack) = ("t1", "default", "orders", AckMode::PerMessage);
            for n in 0u32.. {
                if over.load(Ordering::SeqCst) {
                    break;
                }
                let payload = [task.to_be_bytes(), n.to_be_bytes()].concat();
                // Shards 0 to 23, which the stream has at either width.
                let _ = if task % 2 == 0 {
                    let shard = task / 2 % 24;
                    let publish = client.publish_on_shard(t, ns, stream, shard, payload, ack);
                    publish.await
                } else {
                    let key = Bytes::from(format!("k{task}"));
                    client.publish_keyed(t, ns, stream, payload, key, ack).await
                };
            }
        });
    }
    let progress = async {
        for (width, hidden) in [
            (SHARDS, false),
            (0, false),
            (SHARDS, true),
            (SHARDS, false),
            (24, false),
            (0, true),
            (24, true),
            (SHARDS, true),
            (SHARDS, false),
        ] {
            for stub in &stubs {
                stub.hide_width(hidden);
                stub.set_width(width);
            }
            if width == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue;
            }
            // Until both kinds get through, or only those that name a shard
            // while nobody can learn the width.
            let start = arrivals.lock().unwrap().len();
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                let arrivals = arrivals.lock().unwrap();
                let new = &arrivals[start..];
                let keyed = new.iter().filter(|new| new.key.is_some()).count();
                if new.len() - keyed >= 1000 && (hidden || keyed >= 1000) {
                    break;
                }
            }
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), progress).await?;
    over.store(true, Ordering::SeqCst);
    while let Some(done) = publishing.join_next().await {
        done?;
    }

    // Which also checks that no shard has two writers.
    assert_eq!(shares(&arrivals).len(), 4);
    let mut last: HashMap<Bytes, u32> = HashMap::new();
    for arrival in arrivals.lock().unwrap().iter() {
        let n = u32::from_be_bytes(arrival.payload[4..].try_into()?);
        if let Some(last) = last.insert(arrival.payload.slice(..4), n) {
            assert!(last < n, "{n} arrived after {last}");
        }
    }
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

/// **A client's first publishes to its shards arrive in the order they were
/// made.** Everything they wait for is made on first use: the shards' owners,
/// the stream's width, and the writers, which the shards share. A publish let
/// go late there would be passed by the next one.
#[tokio::test]
async fn a_shards_first_publishes_stay_in_order() -> Result<()> {
    let (stubs, config, arrivals) = wide(4)?;
    for _ in 0..10 {
        arrivals.lock().unwrap().clear();
        let client = connect(&stubs, config.clone()).await?;
        let mut publishing = tokio::task::JoinSet::new();
        for shard in 0..SHARDS {
            let client = Arc::clone(&client);
            publishing.spawn(async move {
                let publish = |n: u32| {
                    let client = Arc::clone(&client);
                    Box::pin(async move {
                        let (payload, ack) = (n.to_be_bytes().to_vec(), AckMode::PerMessage);
                        let sent =
                            client.publish_on_shard("t1", "default", "orders", shard, payload, ack);
                        sent.await.is_err()
                    })
                };
                in_order((0..4).map(publish).collect()).await
            });
        }
        while let Some(failed) = publishing.join_next().await {
            assert_eq!(failed?, 0);
        }
        let mut next: HashMap<u32, u32> = HashMap::new();
        for arrival in arrivals.lock().unwrap().iter() {
            let n = u32::from_be_bytes(arrival.payload[..4].try_into()?);
            let next = next.entry(shard_of(arrival)).or_default();
            assert_eq!(n, *next, "shard {}", shard_of(arrival));
            *next += 1;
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
