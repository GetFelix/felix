//! An event stream reset before the client read its hello (#3502).
//!
//! A reset discards what the client has not read, the hello included, so
//! nothing ties the stream to its subscription. The subscribe gives up on it
//! after the connect timeout, as a lost subscription, and is retried.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use felix_wire::{Message, StartPosition};

use super::stub_broker::StubBroker;
use crate::Client;
use crate::cluster::ReconnectPolicy;
use crate::test_support::build_client_config_with_overrides;

/// Where every subscription began, as the stub answers it.
const STARTED: u64 = 7;

/// **A subscribe whose event stream lost its hello is retried, not hung.**
#[tokio::test]
#[serial_test::serial]
async fn a_subscribe_whose_event_stream_lost_its_hello_is_retried() -> Result<()> {
    let (stub, cert) = StubBroker::start(|_| Message::Subscribed {
        subscription_id: 0,
        start_offset: Some(STARTED),
        live_offset: Some(STARTED),
        queue_capacity: None,
    })?;
    stub.lose_hellos(1);
    let mut config = build_client_config_with_overrides(cert, 0)?;
    config.connect_timeout = Duration::from_millis(500);
    let cluster = Arc::new(
        Client::connect_with_policy(
            &[stub.addr],
            "localhost",
            config,
            ReconnectPolicy::default(),
        )
        .await?,
    );
    let feed = tokio::time::timeout(
        Duration::from_secs(10),
        cluster.subscribe_from(
            "t1",
            "default",
            "orders",
            Some(StartPosition::Offset(STARTED)),
        ),
    )
    .await
    .context("the subscribe hung on an event stream that lost its hello")??;
    assert_eq!(stub.subscribes(), 2, "the lost stream was not retried");
    assert_eq!(
        stub.subscribe_starts()[1].1,
        Some(StartPosition::Offset(STARTED))
    );
    assert_eq!(feed.start_offset(), Some(STARTED));
    Ok(())
}
