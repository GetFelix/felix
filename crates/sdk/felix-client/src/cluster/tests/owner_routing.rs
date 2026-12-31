//! Shard-owner cache retention and shared connection setup under contention (#3474).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use felix_wire::binary::PublishOwner;
use felix_wire::{AckMode, ErrorCode, Message};

use super::connections::{default_config, policy};
use super::stub_broker::StubBroker;
use crate::cluster::{Client, ShardKey};
use crate::test_support::build_server_config;
use crate::{TokenFuture, TokenProvider};

fn ok(request_id: u64) -> Message {
    Message::PublishOk {
        request_id,
        offset: None,
    }
}

fn refuse(request_id: u64, code: ErrorCode) -> Message {
    Message::PublishError {
        request_id,
        message: format!("refused with {code}"),
        code: Some(code),
        retry: None,
        detail: None,
    }
}

fn shard0() -> ShardKey {
    ("t1".into(), "default".into(), "orders".into(), 0)
}

/// **An overloaded owner stays cached and retries go straight back to it.**
/// Before #3474, `publish_to_shard_once` called `forget_owner` on every error,
/// dumping all in-flight batches onto the entry broker to be forwarded right
/// back to the same leader.
#[tokio::test]
#[serial_test::serial]
async fn overloaded_owner_stays_cached_and_retries_direct() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let b_calls = Arc::clone(&calls);
    let (server_config, cert) = build_server_config()?;
    let entry = StubBroker::start_with(server_config.clone(), ok)?;
    let owner = StubBroker::start_with(server_config, move |id| {
        if b_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            refuse(id, ErrorCode::Overloaded)
        } else {
            ok(id)
        }
    })?;
    let cluster =
        Client::connect_with_policy(&[entry.addr], "localhost", default_config(cert)?, policy())
            .await?;
    let key = shard0();
    cluster
        .remember_owner(
            key.clone(),
            PublishOwner {
                node_id: "b".to_string(),
                addr: Some(owner.addr.to_string()),
                generation: 1,
            },
            None,
        )
        .await;

    cluster
        .publish_batch(
            "t1",
            "default",
            "orders",
            vec![b"payload".to_vec()],
            AckMode::PerBatch,
        )
        .await?;

    assert_eq!(entry.batches().len(), 0, "retry must not forward via entry");
    assert_eq!(owner.batches().len(), 2, "both attempts went to owner");
    assert!(
        cluster.owners.read().await.contains_key(&key),
        "owner must stay cached after Overloaded"
    );
    Ok(())
}

/// **A late failure from an older owner does not evict a newer owner.**
/// `forget_owner` checks `Arc::ptr_eq` so an in-flight `NotLeader` from gen 1
/// cannot wipe out gen 2 learned meanwhile.
#[tokio::test]
#[serial_test::serial]
async fn stale_inflight_refusal_does_not_evict_a_fresher_owner() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let entry = StubBroker::start_with(server_config.clone(), ok)?;
    let old_owner = StubBroker::start_with(server_config.clone(), ok)?;
    let new_owner = StubBroker::start_with(server_config, ok)?;
    let cluster =
        Client::connect_with_policy(&[entry.addr], "localhost", default_config(cert)?, policy())
            .await?;
    let key = shard0();

    cluster
        .remember_owner(
            key.clone(),
            PublishOwner {
                node_id: "old".to_string(),
                addr: Some(old_owner.addr.to_string()),
                generation: 1,
            },
            None,
        )
        .await;
    let stale_entry = Arc::clone(cluster.owners.read().await.get(&key).expect("old owner"));

    cluster
        .remember_owner(
            key.clone(),
            PublishOwner {
                node_id: "new".to_string(),
                addr: Some(new_owner.addr.to_string()),
                generation: 2,
            },
            None,
        )
        .await;

    let _ = cluster
        .forget_owner(&key, &stale_entry, anyhow::anyhow!("stale not_leader"))
        .await;

    let current = cluster
        .owners
        .read()
        .await
        .get(&key)
        .expect("new owner kept")
        .node_id
        .clone();
    assert_eq!(current, "new");

    cluster
        .publish_batch(
            "t1",
            "default",
            "orders",
            vec![b"after-move".to_vec()],
            AckMode::PerBatch,
        )
        .await?;
    assert_eq!(entry.batches().len(), 0, "must go straight to new owner");
    assert_eq!(old_owner.batches().len(), 0);
    assert_eq!(new_owner.batches().len(), 1);
    Ok(())
}

/// Blocks token fetches once until `release` is notified, holding an owner
/// connect open so concurrent publishes race the dial.
struct GateOnce {
    armed: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl TokenProvider for GateOnce {
    fn token(&self) -> TokenFuture<'_> {
        Box::pin(async move {
            if self.armed.swap(false, Ordering::SeqCst) {
                self.entered.notify_waiters();
                self.release.notified().await;
            }
            Ok("test-token".to_string())
        })
    }
}

/// **Publishes racing an owner connect wait on its shared `Once` and send
/// directly instead of forwarding through the entry broker.**
#[tokio::test]
#[serial_test::serial]
async fn publishes_racing_owner_connect_wait_and_send_direct() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let entry = StubBroker::start_with(server_config.clone(), ok)?;
    let owner = StubBroker::start_with(server_config, ok)?;
    let gate = Arc::new(GateOnce {
        armed: AtomicBool::new(false),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let mut config = default_config(cert)?;
    config.token_provider = Some(Arc::clone(&gate) as Arc<dyn TokenProvider>);
    let cluster =
        Arc::new(Client::connect_with_policy(&[entry.addr], "localhost", config, policy()).await?);

    // Arm the gate after initial connect so `remember_owner` stalls inside
    // `connect_owner` after inserting the `Owner` into `self.owners`.
    gate.armed.store(true, Ordering::SeqCst);
    let key = shard0();
    let owner_addr = owner.addr;
    let remember = {
        let cluster = Arc::clone(&cluster);
        let key = key.clone();
        tokio::spawn(async move {
            cluster
                .remember_owner(
                    key,
                    PublishOwner {
                        node_id: "b".to_string(),
                        addr: Some(owner_addr.to_string()),
                        generation: 1,
                    },
                    None,
                )
                .await;
        })
    };
    tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()).await?;

    assert!(
        cluster.owners.read().await.contains_key(&key),
        "owner must be cached before connecting finishes"
    );

    let p1 = {
        let cluster = Arc::clone(&cluster);
        tokio::spawn(async move {
            cluster
                .publish_batch(
                    "t1",
                    "default",
                    "orders",
                    vec![b"one".to_vec()],
                    AckMode::PerBatch,
                )
                .await
        })
    };
    let p2 = {
        let cluster = Arc::clone(&cluster);
        tokio::spawn(async move {
            cluster
                .publish_batch(
                    "t1",
                    "default",
                    "orders",
                    vec![b"two".to_vec()],
                    AckMode::PerBatch,
                )
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.release.notify_waiters();

    remember.await?;
    p1.await??;
    p2.await??;

    assert_eq!(
        entry.batches().len(),
        0,
        "racing publishes must not forward"
    );
    assert_eq!(owner.batches().len(), 2, "racing publishes went direct");
    assert_eq!(owner.live_connections(), 1, "shared single Once connection");
    Ok(())
}
