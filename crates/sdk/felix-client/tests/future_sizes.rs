//! Caps the size of the futures the public API hands out.
//!
//! An `async fn`'s future holds every future it awaits, and a debug build
//! copies it from frame to frame as it is made and polled. An application
//! that awaits a few of these on a 1 or 2 MiB stack overflows it when they
//! grow. Box the large inner future in the client rather than raise the cap.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use felix_client::{
    AckMode, CacheCondition, CacheWatchFilter, Client, ClientConfig, ClusterSubscription, CommitOp,
    Connection, IdempotentProducer, Publisher, ReconnectPolicy, RecordHeaders, Seed, StartPosition,
};

const CAP: usize = 4096;

const T: &str = "tenant";
const N: &str = "namespace";
const S: &str = "stream";
const ACK: AckMode = AckMode::PerMessage;
const LATEST: StartPosition = StartPosition::Latest;

/// The size of the future `call` returns. `call` is never run.
fn size<C: 'static, F: Future>(_: impl FnOnce(&'static C) -> F) -> usize {
    size_of::<F>()
}

fn owned_size<C, F: Future>(_: impl FnOnce(C) -> F) -> usize {
    size_of::<F>()
}

fn one() -> Vec<u8> {
    Vec::new()
}

fn ops() -> Vec<CommitOp> {
    Vec::new()
}

fn key() -> Bytes {
    Bytes::new()
}

type Shared = Arc<Client>;

#[rustfmt::skip]
fn sizes() -> Vec<(&'static str, usize)> {
    vec![
        ("Client::connect", owned_size(|config: ClientConfig| Client::connect(&[], N, config))),
        ("Client::connect_seeds", owned_size(|config: ClientConfig| {
            const NO_SEEDS: &[Seed] = &[];
            Client::connect_seeds(NO_SEEDS, N, config, ReconnectPolicy::default())
        })),
        ("Client::refresh_topology", size(|c: &Client| c.refresh_topology())),
        ("Client::publish", size(|c: &Client| c.publish(T, N, S, one(), ACK))),
        ("Client::publish_with_headers", size(|c: &Client| c.publish_with_headers(T, N, S, RecordHeaders::default(), one(), ACK))),
        ("Client::publish_batch_with_headers", size(|c: &Client| c.publish_batch_with_headers(T, N, S, vec![], ACK))),
        ("Client::publish_keyed", size(|c: &Client| c.publish_keyed(T, N, S, one(), key(), ACK))),
        ("Client::publish_on_shard", size(|c: &Client| c.publish_on_shard(T, N, S, 0, one(), ACK))),
        ("Client::publish_batch_on_shard", size(|c: &Client| c.publish_batch_on_shard(T, N, S, 0, vec![], ACK))),
        ("Client::publish_at_least_once", size(|c: &Client| c.publish_at_least_once(T, N, S, one(), ACK))),
        ("Client::publish_batch", size(|c: &Client| c.publish_batch(T, N, S, vec![], ACK))),
        ("Client::publish_batch_keyed", size(|c: &Client| c.publish_batch_keyed(T, N, S, key(), vec![], ACK))),
        ("Client::publish_records", size(|c: &Client| c.publish_records(T, N, S, vec![], ACK))),
        ("Client::publish_records_at_least_once", size(|c: &Client| c.publish_records_at_least_once(T, N, S, vec![], ACK))),
        ("Client::publish_keyed_at_least_once", size(|c: &Client| c.publish_keyed_at_least_once(T, N, S, key(), one(), ACK))),
        ("Client::idempotent_producer", size(|c: &Shared| c.idempotent_producer())),
        ("Client::finish", size(|c: &Client| c.finish())),
        ("Client::commit", size(|c: &Client| c.commit(T, N, b"e", ops()))),
        ("Client::commit_if", size(|c: &Client| c.commit_if(T, N, b"e", ops(), 0))),
        ("Client::commit_on_shard", size(|c: &Client| c.commit_on_shard(T, N, 0, b"e", ops()))),
        ("Client::commit_if_on_shard", size(|c: &Client| c.commit_if_on_shard(T, N, 0, b"e", ops(), 0))),
        ("Client::publish_if", size(|c: &Client| c.publish_if(T, N, S, None, vec![], 0))),
        ("Client::publish_if_on_shard", size(|c: &Client| c.publish_if_on_shard(T, N, S, 0, vec![], 0))),
        ("Client::state_get", size(|c: &Client| c.state_get(T, N, S, b"e", "k"))),
        ("Client::state_get_on_shard", size(|c: &Client| c.state_get_on_shard(T, N, S, 0, "k"))),
        ("Client::trim_before", size(|c: &Client| c.trim_before(T, N, S, 0, 0, 0, None))),
        ("Client::subscribe", size(|c: &Shared| c.subscribe(T, N, S))),
        ("Client::subscribe_from", size(|c: &Shared| c.subscribe_from(T, N, S, None))),
        ("Client::subscribe_shard", size(|c: &Shared| c.subscribe_shard(T, N, S, 0, None))),
        ("Client::subscribe_sharded", size(|c: &Shared| c.subscribe_sharded(T, N, S, None))),
        ("Client::subscribe_range", size(|c: &Client| c.subscribe_range(T, N, S, 0, LATEST, 0))),
        ("ClusterSubscription::next_event", owned_size(|s: &'static mut ClusterSubscription| s.next_event())),
        ("Client::read", size(|c: &Client| c.read(T, N, S, 0, 0, None, 1))),
        ("Client::offset_for_time", size(|c: &Client| c.offset_for_time(T, N, S, 0, 0))),
        ("Client::group_poll", size(|c: &Client| c.group_poll(T, N, S, 0, "g", 1))),
        ("Client::group_poll_wait", size(|c: &Client| c.group_poll_wait(T, N, S, 0, "g", 1, Duration::ZERO))),
        ("Client::group_poll_as", size(|c: &Client| c.group_poll_as(T, N, S, 0, "g", None, 1, Duration::ZERO))),
        ("Client::group_ack", size(|c: &Client| c.group_ack(T, N, S, 0, "g", 0))),
        ("Client::group_dead_letter", size(|c: &Client| c.group_dead_letter(T, N, S, 0, "g", 0))),
        ("Client::group_dead_letters", size(|c: &Client| c.group_dead_letters(T, N, S, 0, "g"))),
        ("Client::group_discard", size(|c: &Client| c.group_discard(T, N, S, 0, "g", 0))),
        ("Client::group_redrive", size(|c: &Client| c.group_redrive(T, N, S, 0, "g", 0))),
        ("Client::group_seek", size(|c: &Client| c.group_seek(T, N, S, 0, "g", LATEST))),
        ("Client::group_create", size(|c: &Client| c.group_create(T, N, S, 0, "g", LATEST))),
        ("Client::group_describe", size(|c: &Client| c.group_describe(T, N, S, 0, "g"))),
        ("Client::group_delete", size(|c: &Client| c.group_delete(T, N, S, 0, "g"))),
        ("Client::group_seek_stream", size(|c: &Shared| c.group_seek_stream(T, N, S, "g", LATEST))),
        ("Client::group_create_stream", size(|c: &Shared| c.group_create_stream(T, N, S, "g", LATEST))),
        ("Client::group_describe_stream", size(|c: &Shared| c.group_describe_stream(T, N, S, "g"))),
        ("Client::group_delete_stream", size(|c: &Shared| c.group_delete_stream(T, N, S, "g"))),
        ("Client::group_sharded", size(|c: &Shared| c.group_sharded(T, N, S, "g"))),
        ("Client::cache_put", size(|c: &Client| c.cache_put(T, N, "c", "k", key(), None))),
        ("Client::cache_get", size(|c: &Client| c.cache_get(T, N, "c", "k"))),
        ("Client::cache_get_versioned", size(|c: &Client| c.cache_get_versioned(T, N, "c", "k"))),
        ("Client::cache_delete", size(|c: &Client| c.cache_delete(T, N, "c", "k"))),
        ("Client::cache_put_if", size(|c: &Client| c.cache_put_if(T, N, "c", "k", key(), None, CacheCondition::Absent))),
        ("Client::cache_delete_if", size(|c: &Client| c.cache_delete_if(T, N, "c", "k", 0))),
        ("Client::counter_add", size(|c: &Client| c.counter_add(T, N, "c", "k", 1))),
        ("Client::counter_get", size(|c: &Client| c.counter_get(T, N, "c", "k"))),
        ("Client::stream_shards", size(|c: &Client| c.stream_shards(T, N, S))),
        ("Client::watch_cache", size(|c: &Shared| c.watch_cache(T, N, "c", CacheWatchFilter::Prefix(String::new()), None))),
        ("Client::watch_cache_sharded", size(|c: &Shared| c.watch_cache_sharded(T, N, "c", "", None))),
        ("Publisher::publish", size(|p: &Publisher| p.publish(T, N, S, one(), ACK))),
        ("Publisher::publish_keyed", size(|p: &Publisher| p.publish_keyed(T, N, S, key(), one(), ACK))),
        ("Publisher::publish_batch", size(|p: &Publisher| p.publish_batch(T, N, S, vec![], ACK))),
        ("Publisher::publish_batch_on_shard", size(|p: &Publisher| p.publish_batch_on_shard(T, N, S, 0, vec![], ACK))),
        ("Publisher::publish_batch_with_headers", size(|p: &Publisher| p.publish_batch_with_headers(T, N, S, vec![], ACK))),
        ("Publisher::finish", size(|p: &Publisher| p.finish())),
        ("IdempotentProducer::publish", size(|p: &IdempotentProducer| p.publish(T, N, S, one()))),
        ("IdempotentProducer::publish_batch_keyed", size(|p: &IdempotentProducer| p.publish_batch_keyed(T, N, S, key(), vec![]))),
        ("IdempotentProducer::publish_batches", size(|p: &IdempotentProducer| p.publish_batches(T, N, S, vec![]))),
        ("IdempotentProducer::close", owned_size(|p: IdempotentProducer| p.close())),
        ("Connection::connect", owned_size(|config: ClientConfig| Connection::connect(([127, 0, 0, 1], 1).into(), N, config))),
        ("Connection::commit", size(|c: &Connection| c.commit(T, N, b"e", ops()))),
        ("Connection::publish_if", size(|c: &Connection| c.publish_if(T, N, S, None, vec![], 0))),
        ("Connection::state_get", size(|c: &Connection| c.state_get(T, N, S, b"e", "k"))),
        ("Connection::subscribe", size(|c: &Connection| c.subscribe(T, N, S))),
        ("Connection::read", size(|c: &Connection| c.read(T, N, S, 0, 0, None, 1))),
        ("Connection::group_poll", size(|c: &Connection| c.group_poll(T, N, S, 0, "g", 1))),
        ("Connection::group_ack", size(|c: &Connection| c.group_ack(T, N, S, 0, "g", 0))),
        ("Connection::cache_put", size(|c: &Connection| c.cache_put(T, N, "c", "k", key(), None))),
        ("Connection::cache_get", size(|c: &Connection| c.cache_get(T, N, "c", "k"))),
        ("Connection::counter_add", size(|c: &Connection| c.counter_add(T, N, "c", "k", 1))),
        ("Connection::watch_cache", size(|c: &Connection| c.watch_cache(T, N, "c", CacheWatchFilter::Prefix(String::new()), None))),
    ]
}

/// **No public call hands out a future over [`CAP`] bytes.**
#[test]
fn the_public_futures_stay_small() {
    let sizes = sizes();
    for (call, bytes) in &sizes {
        println!("{bytes:>8} {call}");
    }
    let over: Vec<_> = sizes.iter().filter(|(_, bytes)| *bytes > CAP).collect();
    assert!(over.is_empty(), "over {CAP} bytes: {over:?}");
}
