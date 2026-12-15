//! A [`Client`] keeps a batch it may have to send again, so sending it must
//! not copy the records (#3857).

use anyhow::Result;
use felix_wire::{AckMode, Message};

use super::connections::{default_config, policy};
use super::stub_broker::StubBroker;
use crate::cluster::Client;
use crate::test_support::{alloc_count, build_server_config};

/// An odd size nothing else in a publish allocates.
const RECORD: usize = 1013;

/// **Sending a batch makes no copy of its records.** Each record is allocated
/// once, by the caller; encoding reads it from there.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial]
async fn a_batch_is_sent_without_copying_its_records() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let broker = StubBroker::start_with(server_config, |_| Message::PublishOk {
        request_id: 0,
        offset: None,
    })?;
    let cluster =
        Client::connect_with_policy(&[broker.addr], "localhost", default_config(cert)?, policy())
            .await?;
    let records = vec![vec![7u8; RECORD]; 32];

    // Once through, so connecting and discovery are done before counting.
    cluster
        .publish_batch(
            "t1",
            "default",
            "orders",
            records.clone(),
            AckMode::PerBatch,
        )
        .await?;
    let batch = records.clone();
    alloc_count::watch(RECORD);
    cluster
        .publish_batch("t1", "default", "orders", batch, AckMode::PerBatch)
        .await?;
    let copies = alloc_count::stop();
    assert_eq!(copies, 0, "the client copied {copies} records");
    Ok(())
}
