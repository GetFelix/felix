//! A read whose broker in use has died.

use std::time::Duration;

use anyhow::Result;
use felix_wire::Message;

use super::connections::{default_config, policy};
use super::stub_broker::StubBroker;
use crate::cluster::Client;
use crate::test_support::build_server_config;

fn page(id: u64) -> Message {
    Message::StreamRecords {
        request_id: id,
        records: Vec::new(),
        next_offset: 7,
    }
}

/// **A read moves off a dead broker in use** to one that answers.
#[tokio::test]
async fn a_read_moves_off_a_dead_broker_in_use() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let a = StubBroker::start_with(server_config.clone(), page)?;
    let b = StubBroker::start_with(server_config, page)?;
    let mut config = default_config(cert)?;
    config.connect_timeout = Duration::from_secs(1);
    let cluster =
        Client::connect_with_policy(&[a.addr, b.addr], "localhost", config, policy()).await?;
    assert_eq!(cluster.client().await.dialled(), a.addr);
    a.shut_down();
    let read = tokio::time::timeout(
        Duration::from_secs(20),
        cluster.read("t1", "default", "orders", 0, 0, None, 1),
    )
    .await
    .expect("read hung");
    let page = read?;
    assert_eq!(page.next_offset, 7);
    Ok(())
}

/// The stub answers a read at all.
#[tokio::test]
async fn a_read_is_answered() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let a = StubBroker::start_with(server_config, page)?;
    let cluster =
        Client::connect_with_policy(&[a.addr], "localhost", default_config(cert)?, policy())
            .await?;
    let read = tokio::time::timeout(
        Duration::from_secs(5),
        cluster.read("t1", "default", "orders", 0, 0, None, 1),
    )
    .await
    .expect("read hung")?;
    assert_eq!(read.next_offset, 7);
    Ok(())
}

/// **A call that is not a read stays on its broker.** A commit that fails to
/// reach the broker in use may have been applied, so it is not moved or sent
/// again.
#[tokio::test]
async fn a_commit_does_not_move_off_a_dead_broker() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let a = StubBroker::start_with(server_config.clone(), page)?;
    let b = StubBroker::start_with(server_config, page)?;
    let mut config = default_config(cert)?;
    config.connect_timeout = Duration::from_secs(1);
    let cluster =
        Client::connect_with_policy(&[a.addr, b.addr], "localhost", config, policy()).await?;
    assert_eq!(cluster.client().await.dialled(), a.addr);
    a.shut_down();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        cluster.commit(
            "t1",
            "default",
            b"k",
            vec![crate::CommitOp::enqueue("orders", "tick")],
        ),
    )
    .await
    .expect("commit hung");
    assert!(result.is_err(), "commit must fail on the dead broker");
    assert_eq!(cluster.client().await.dialled(), a.addr);
    assert!(b.named().is_empty(), "the other broker saw a commit");
    Ok(())
}
