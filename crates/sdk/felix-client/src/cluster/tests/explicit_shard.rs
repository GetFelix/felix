//! Where a [`Client`] sends a write that names its shard, against stub
//! brokers.

use anyhow::Result;
use felix_wire::{AckMode, Message};

use super::connections::{default_config, policy};
use super::stub_broker::{STREAM_SHARDS, StubBroker};
use crate::CommitOp;
use crate::cluster::Client;
use crate::test_support::build_server_config;

fn ok(request_id: u64) -> Message {
    Message::PublishOk {
        request_id,
        offset: None,
    }
}

/// Shards 0 and 2 on `a`, 1 and 3 on `b`.
fn owners_of(a: &StubBroker, b: &StubBroker) -> Vec<felix_wire::ShardOwner> {
    (0..STREAM_SHARDS)
        .map(|shard| {
            let (node, broker) = if shard % 2 == 0 { ("a", a) } else { ("b", b) };
            felix_wire::ShardOwner {
                shard,
                node_id: Some(node.to_string()),
                addr: Some(broker.addr.to_string()),
                generation: 1,
                unavailable: None,
            }
        })
        .collect()
}

fn shards_named(broker: &StubBroker) -> Vec<(&'static str, Option<u32>)> {
    broker
        .named()
        .into_iter()
        .map(|(request, shard, _)| (request, shard))
        .collect()
}

/// **A named shard picks its owner**, as a key's shard does: each batch goes
/// straight to the broker that owns the shard it names, with the shard on the
/// wire, and the entry broker forwards nothing.
#[tokio::test]
#[serial_test::serial]
async fn a_named_shard_goes_to_its_owner() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let a = StubBroker::start_with(server_config.clone(), ok)?;
    let b = StubBroker::start_with(server_config, ok)?;
    a.honour_named_shards();
    b.honour_named_shards();
    a.set_cache_owners(owners_of(&a, &b));
    let cluster =
        Client::connect_with_policy(&[a.addr], "localhost", default_config(cert)?, policy())
            .await?;

    for shard in [3, 1, 2] {
        cluster
            .publish_batch_on_shard(
                "t1",
                "default",
                "orders",
                shard,
                vec![format!("to-{shard}").into_bytes()],
                AckMode::PerBatch,
            )
            .await?;
    }

    assert_eq!(
        shards_named(&b),
        [("publish_batch", Some(3)), ("publish_batch", Some(1))]
    );
    assert_eq!(shards_named(&a), [("publish_batch", Some(2))]);
    // Each is a binary batch frame carrying its own record.
    let payloads = |broker: &StubBroker| {
        broker
            .named()
            .into_iter()
            .map(|(_, _, payloads)| payloads)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        payloads(&b),
        [vec![b"to-3".to_vec()], vec![b"to-1".to_vec()]]
    );
    assert_eq!(payloads(&a), [vec![b"to-2".to_vec()]]);
    assert!(a.batches().is_empty() && b.batches().is_empty());
    Ok(())
}

/// **A commit to a named shard follows the leader's redirect** and carries
/// the shard to it, rather than re-hashing the entity key.
#[tokio::test]
#[serial_test::serial]
async fn a_commit_to_a_named_shard_follows_the_leader() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let leader = StubBroker::start_with(server_config.clone(), ok)?;
    let leader_addr = leader.addr.to_string();
    let entry = StubBroker::start_with(server_config, move |_| Message::NotLeader {
        node_id: "leader".to_string(),
        addr: Some(leader_addr.clone()),
        generation: 1,
    })?;
    entry.honour_named_shards();
    leader.honour_named_shards();
    let cluster =
        Client::connect_with_policy(&[entry.addr], "localhost", default_config(cert)?, policy())
            .await?;

    let receipt = cluster
        .commit_on_shard(
            "t1",
            "default",
            3,
            b"d00",
            vec![CommitOp::enqueue("orders", "tick")],
        )
        .await?;

    assert_eq!(receipt.offset, 7);
    assert_eq!(shards_named(&entry), [("commit", Some(3))]);
    assert_eq!(shards_named(&leader), [("commit", Some(3))]);
    Ok(())
}

/// **The `Auth` offers the named-shard extension**, whatever else is on.
#[tokio::test]
#[serial_test::serial]
async fn auth_offers_the_named_shard_extension() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let broker = StubBroker::start_with(server_config, ok)?;
    let _cluster =
        Client::connect_with_policy(&[broker.addr], "localhost", default_config(cert)?, policy())
            .await?;

    let offered = broker.offers();
    assert!(!offered.is_empty(), "no stream authenticated");
    for (flags, ext) in offered {
        assert!(felix_wire::supports(
            flags.expect("flags"),
            felix_wire::FLAG_EXTENDED
        ));
        assert_ne!(
            ext.expect("extension word") & felix_wire::EXT_PUBLISH_SHARD,
            0
        );
    }
    Ok(())
}
