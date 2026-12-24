//! A cache worker whose stream ended: it opens another for as long as the
//! connection lives, and its requests go elsewhere or fail quickly meanwhile.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use felix_wire::Message;

use super::stub_broker::StubBroker;
use crate::AuthError;
use crate::auth::{TokenFuture, TokenProvider};
use crate::cache::StreamState;
use crate::client::Connection;
use crate::test_support::build_client_config_with_overrides;

/// Outer bound so a regression fails the test instead of hanging it.
const TEST_LIMIT: Duration = Duration::from_secs(10);

const FRAME_LIMIT: usize = 16 * 1024;

/// A token source that can be told to fail.
#[derive(Default)]
struct Flaky(AtomicBool);

impl TokenProvider for Flaky {
    fn token(&self) -> TokenFuture<'_> {
        Box::pin(async {
            anyhow::ensure!(!self.0.load(Ordering::SeqCst), "the token service is down");
            Ok("test-token".to_string())
        })
    }
}

struct Fixture {
    broker: StubBroker,
    client: Connection,
    tokens: Arc<Flaky>,
}

fn nothing_was_sent(err: &anyhow::Error) -> bool {
    format!("{err:#}").contains("nothing was sent")
}

/// A client with `workers` cache workers on one connection.
async fn fixture(workers: usize, connect_timeout: Duration) -> Result<Fixture> {
    let (broker, cert) = StubBroker::start(|_| Message::Ok)?;
    broker.limit_frames(FRAME_LIMIT);
    let tokens = Arc::new(Flaky::default());
    let mut config = build_client_config_with_overrides(cert, 1)?;
    config.auth_token = None;
    config.token_provider = Some(tokens.clone());
    config.cache_conn_pool = 1;
    config.cache_streams_per_conn = workers;
    config.connect_timeout = connect_timeout;
    let client = Connection::connect_shared(broker.addr, "localhost", config).await?;
    assert_eq!(client.cache_streams().len(), workers);
    Ok(Fixture {
        broker,
        client,
        tokens,
    })
}

impl Fixture {
    async fn put(&self, size: usize) -> Result<()> {
        let value = vec![0; size].into();
        let put = self
            .client
            .cache_put("t1", "default", "sessions", "alice", value, None);
        tokio::time::timeout(TEST_LIMIT, put)
            .await
            .expect("the put hung")
    }

    /// End one worker's stream with a frame the broker will not read.
    async fn end_a_stream(&self) {
        self.put(4 * FRAME_LIMIT).await.expect_err("refused");
    }

    /// Wait until some worker's stream is in the state `wanted` accepts.
    async fn until(&self, wanted: fn(&StreamState) -> bool) {
        let mut waits = tokio::task::JoinSet::new();
        for mut stream in self.client.cache_streams() {
            waits.spawn(async move { stream.wait_for(wanted).await.is_ok() });
        }
        tokio::time::timeout(TEST_LIMIT, waits.join_next())
            .await
            .expect("no worker got there");
    }
}

/// **One failed reopen does not stop a worker for good.** With the token
/// source down the only worker fails its requests at once, saying nothing was
/// sent and why. It serves again once the source is back, on the same
/// connection.
#[tokio::test]
#[serial_test::serial]
async fn a_worker_outlives_a_failed_reopen() -> Result<()> {
    let it = fixture(1, TEST_LIMIT).await?;
    it.tokens.0.store(true, Ordering::SeqCst);
    it.end_a_stream().await;
    it.until(|state| matches!(state, StreamState::Down(_)))
        .await;

    let sent = it.broker.cache_requests();
    let err = it.put(1).await.expect_err("no stream to send it on");
    assert!(nothing_was_sent(&err), "{err:#}");
    assert!(err.is::<AuthError>(), "{err:#}");
    assert_eq!(it.broker.cache_requests(), sent);

    it.tokens.0.store(false, Ordering::SeqCst);
    it.until(|state| matches!(state, StreamState::Open)).await;
    it.put(1).await?;
    assert_eq!(it.broker.accepted_connections(), 1);
    Ok(())
}

/// **A reopen the broker never answers is given up at the connect timeout**,
/// and tried again. Unbounded, the worker would wait for as long as the
/// connection lives.
#[tokio::test]
#[serial_test::serial]
async fn an_unanswered_reopen_is_given_up() -> Result<()> {
    let it = fixture(1, Duration::from_millis(500)).await?;
    it.broker.hold_auth(true);
    it.end_a_stream().await;
    it.until(|state| matches!(state, StreamState::Down(_)))
        .await;
    let err = it.put(1).await.expect_err("no stream to send it on");
    assert!(nothing_was_sent(&err), "{err:#}");

    it.broker.hold_auth(false);
    it.until(|state| matches!(state, StreamState::Open)).await;
    it.put(1).await
}

/// **Requests go to the workers that have a stream.** None is dealt to the
/// one that lost its own.
#[tokio::test]
#[serial_test::serial]
async fn other_workers_take_the_requests() -> Result<()> {
    let it = fixture(2, TEST_LIMIT).await?;
    it.tokens.0.store(true, Ordering::SeqCst);
    it.end_a_stream().await;
    it.until(|state| matches!(state, StreamState::Down(_)))
        .await;
    for _ in 0..8 {
        it.put(1).await?;
    }
    Ok(())
}

/// **A write that went out is not handed on.** Its stream ended before the
/// answer, so the broker may have applied it: the caller gets the error, though
/// another worker could take it.
#[tokio::test]
#[serial_test::serial]
async fn a_write_in_doubt_is_not_handed_to_another_worker() -> Result<()> {
    let it = fixture(2, TEST_LIMIT).await?;
    it.broker.leave_cache_unanswered();
    let err = it.put(1).await.expect_err("no answer");
    assert!(!nothing_was_sent(&err), "{err:#}");
    assert_eq!(it.broker.cache_requests(), 1);
    Ok(())
}

/// **Time spent in a worker's queue is not time spent waiting for a stream.**
/// A request handed back after a long queue still waits for the reopen.
#[tokio::test]
#[serial_test::serial]
async fn a_request_that_queued_for_long_waits_for_the_reopen() -> Result<()> {
    let it = fixture(1, TEST_LIMIT).await?;
    it.broker.hold_cache(true);
    it.broker.leave_cache_unanswered();
    let (first, second, ()) = tokio::join!(it.put(1), it.put(1), async {
        // Both are queued by now, one behind the other.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::resume();
        it.broker.hold_auth(true);
        it.broker.hold_cache(false);
        it.until(|state| matches!(state, StreamState::Reopening))
            .await;
        it.broker.answer_cache();
        it.broker.hold_auth(false);
    });
    assert!(!nothing_was_sent(&first.expect_err("no answer")));
    second
}
