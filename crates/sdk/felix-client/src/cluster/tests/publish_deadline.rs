//! A publish is over by the policy's deadline, whatever it is waiting for: the
//! stream's width, a broker's answer or another attempt. The stub holds each
//! answer until the test lets it go, so a call that returned did not wait.

use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use felix_wire::{AckMode, Message};
use tokio::time::Instant;

use super::stub_broker::StubBroker;
use crate::cluster::publish::Routing;
use crate::cluster::retry::finishing;
use crate::cluster::{Client, ReconnectPolicy};
use crate::outcome_unknown;
use crate::test_support::build_client_config_with_overrides;

/// Far past the deadline, and short of the 10 s and 30 s timeouts that end a
/// wait the deadline does not cover.
const TEST_LIMIT: Duration = Duration::from_secs(5);

fn policy() -> ReconnectPolicy {
    ReconnectPolicy {
        attempts: Some(5),
        backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(1),
        deadline: Some(Duration::from_millis(500)),
    }
}

async fn stub() -> Result<(StubBroker, Client)> {
    let (broker, cert) = StubBroker::start(|request_id| Message::PublishOk {
        request_id,
        offset: Some(7),
    })?;
    broker.check_widths();
    let client = Client::connect_with_policy(
        &[broker.addr],
        "localhost",
        build_client_config_with_overrides(cert, 1)?,
        policy(),
    )
    .await?;
    Ok((broker, client))
}

async fn in_time<T>(call: impl Future<Output = T>) -> T {
    tokio::time::timeout(TEST_LIMIT, call)
        .await
        .expect("the call ran past its deadline")
}

fn keyed(client: &Client) -> impl Future<Output = Result<Option<u64>>> + '_ {
    client.publish_keyed(
        "t1",
        "default",
        "orders",
        b"x".to_vec(),
        "k".into(),
        AckMode::PerBatch,
    )
}

fn unkeyed(client: &Client) -> impl Future<Output = Result<Option<u64>>> + '_ {
    client.publish("t1", "default", "orders", b"x".to_vec(), AckMode::PerBatch)
}

fn records() -> Vec<(Bytes, Vec<u8>)> {
    (0..8)
        .map(|n| (Bytes::from(format!("key-{n}")), vec![n]))
        .collect()
}

/// **Asking for the width counts against the deadline.** Nothing went out, and
/// the error does not claim otherwise. The question outlives the call, so the
/// next one does not start again from nothing.
#[tokio::test]
#[serial_test::serial]
async fn the_width_request_is_inside_the_deadline() -> Result<()> {
    let (broker, client) = stub().await?;
    broker.answer_widths(0);

    let err = in_time(keyed(&client)).await.expect_err("no width");
    assert!(!outcome_unknown(&err), "{err:#}");
    assert!(format!("{err:#}").contains("nothing was sent"), "{err:#}");
    let report =
        in_time(client.publish_records("t1", "default", "orders", records(), AckMode::PerBatch))
            .await;
    assert_eq!(report.failed_records(), (0..8).collect::<Vec<_>>());
    assert_eq!(broker.publishes(), 0);
    assert_eq!(broker.width_asks(), 1, "each call asked afresh");

    broker.answer_widths(usize::MAX);
    keyed(&client).await?;
    Ok(())
}

/// **A batch routed again keeps the deadline it started with.** Its first
/// width was a guess and was refused. The broker then never says the real one,
/// so the caller gets the refusal, which wrote nothing.
#[tokio::test]
#[serial_test::serial]
async fn a_batch_routed_again_is_inside_the_deadline() -> Result<()> {
    let (broker, client) = stub().await?;
    broker.hide_width(true);
    broker.answer_widths(1);

    let err = in_time(keyed(&client)).await.expect_err("never routed");
    assert!(crate::publish::is_stale_width(&err), "{err:#}");
    assert!(!outcome_unknown(&err), "{err:#}");

    let (broker, client) = stub().await?;
    broker.hide_width(true);
    broker.answer_widths(1);
    let report =
        in_time(client.publish_records("t1", "default", "orders", records(), AckMode::PerBatch))
            .await;
    assert_eq!(report.failed_records(), (0..8).collect::<Vec<_>>());
    for piece in &report.shards {
        let err = piece.outcome.as_ref().expect_err("never routed");
        assert!(crate::publish::is_stale_width(err), "{err:#}");
    }
    Ok(())
}

/// **An attempt is cut off at the deadline, and says the outcome is
/// unknown.** The broker has the batch, so it may still be written.
#[tokio::test]
#[serial_test::serial]
async fn an_unanswered_attempt_is_inside_the_deadline() -> Result<()> {
    let (broker, client) = stub().await?;
    keyed(&client).await?;
    broker.hold_acks();

    let before = broker.publishes();
    let err = in_time(keyed(&client)).await.expect_err("no answer");
    assert!(outcome_unknown(&err), "{err:#}");
    let err = in_time(unkeyed(&client)).await.expect_err("no answer");
    assert!(outcome_unknown(&err), "{err:#}");
    // One more on each stream, answered after whatever is ahead of it there.
    broker.release_acks();
    keyed(&client).await?;
    unkeyed(&client).await?;
    assert_eq!(broker.publishes() - before, 4, "a write was sent again");

    broker.hold_acks();
    let err = in_time(client.publish_at_least_once(
        "t1",
        "default",
        "orders",
        b"x".to_vec(),
        AckMode::PerBatch,
    ))
    .await
    .expect_err("no answer");
    assert!(outcome_unknown(&err), "{err:#}");
    let report = in_time(client.publish_records_at_least_once(
        "t1",
        "default",
        "orders",
        records(),
        AckMode::PerBatch,
    ))
    .await;
    assert_eq!(report.failed_records(), (0..8).collect::<Vec<_>>());
    for piece in &report.shards {
        let err = piece.outcome.as_ref().expect_err("no answer");
        assert!(outcome_unknown(err), "{err:#}");
    }

    broker.release_acks();
    keyed(&client).await?;
    Ok(())
}

/// A publish to shard 1, which has a stream of its own.
fn on_shard_one(client: &Client) -> impl Future<Output = Result<Option<u64>>> + '_ {
    let payload = b"x".to_vec();
    client.publish_on_shard("t1", "default", "orders", 1, payload, AckMode::PerBatch)
}

/// **A stream that takes longer to open than the deadline does open.** Each
/// publish cut off meanwhile sent nothing and says so, and leaves the one open
/// going for the next.
#[tokio::test]
#[serial_test::serial]
async fn a_slow_stream_open_outlives_the_publishes_it_cut_off() -> Result<()> {
    let (broker, client) = stub().await?;
    // The width is known from here on, and shard 0 has its stream.
    unkeyed(&client).await?;
    let before = broker.publishes();
    let streams = broker.streams_for("demo-token");

    broker.hold_auth(true);
    for _ in 0..3 {
        let err = in_time(on_shard_one(&client)).await.expect_err("no stream");
        assert!(!outcome_unknown(&err), "{err:#}");
        assert!(format!("{err:#}").contains("nothing was sent"), "{err:#}");
    }
    broker.hold_auth(false);
    on_shard_one(&client).await?;
    assert_eq!(broker.publishes() - before, 1);
    // One for the shard, and at most one more that asks for the width again.
    let opened = broker.streams_for("demo-token") - streams;
    assert!(opened < 3, "each publish opened its own: {opened}");
    assert_eq!(broker.accepted_connections(), 1);
    Ok(())
}

/// **A broker that never answers is replaced, though every publish to it was
/// cut off first.** It keeps the connection alive, so nothing else would tell.
#[tokio::test]
#[serial_test::serial]
async fn a_broker_that_answers_nothing_is_replaced() -> Result<()> {
    // It never answers for the stream the publish needs.
    let (broker, client) = stub().await?;
    unkeyed(&client).await?;
    broker.hold_auth(true);
    in_time(on_shard_one(&client)).await.expect_err("no stream");
    tokio::time::timeout(TEST_LIMIT * 2, broker.until_accepted(2))
        .await
        .expect("the client stayed with it");
    broker.hold_auth(false);

    // It takes the publish and ends the stream without an answer.
    let (broker, client) = stub().await?;
    unkeyed(&client).await?;
    broker.hold_acks();
    broker.end_publish_streams(true);
    let err = in_time(unkeyed(&client)).await.expect_err("no answer");
    assert!(outcome_unknown(&err), "{err:#}");
    assert_eq!(broker.accepted_connections(), 1);
    broker.release_acks();
    in_time(broker.until_accepted(2)).await;
    Ok(())
}

/// **One slow publish does not cost the client its connection.**
#[tokio::test]
#[serial_test::serial]
async fn a_slow_answer_keeps_the_connection() -> Result<()> {
    let (broker, client) = stub().await?;
    unkeyed(&client).await?;
    broker.hold_acks();
    in_time(unkeyed(&client)).await.expect_err("no answer");
    // Give a reconnect that should not happen the time to.
    tokio::time::timeout(Duration::from_secs(1), broker.until_accepted(2))
        .await
        .expect_err("replaced a broker that was only slow");
    broker.release_acks();
    // Answered on the same stream, so after the late answer.
    unkeyed(&client).await?;
    assert_eq!(broker.accepted_connections(), 1);
    Ok(())
}

/// **A batch that is one step of a longer call has what is left of its time,**
/// not a deadline of its own. Here nothing is left, so it is not sent.
#[tokio::test]
#[serial_test::serial]
async fn a_batch_counts_from_when_its_call_began() -> Result<()> {
    let (broker, client) = stub().await?;
    // Everything the batch needs is known by now, so only the time stops it.
    unkeyed(&client).await?;
    let before = broker.publishes();
    let shard = ("t1".into(), "default".into(), "orders".into(), 0);
    let payload = vec![b"x".to_vec()];
    let began = Instant::now() - Duration::from_secs(1);
    let err = client
        .publish_to_shard(
            shard,
            payload,
            Routing::Unkeyed,
            AckMode::PerBatch,
            None,
            began,
        )
        .await
        .expect_err("out of time");
    assert!(!outcome_unknown(&err), "{err:#}");
    // Answered on the same stream, so after anything sent before it.
    unkeyed(&client).await?;
    assert_eq!(broker.publishes() - before, 1, "it was sent");
    Ok(())
}

/// **Work a later call needs goes on past the deadline.** Were it dropped, a
/// reconnect slower than the deadline would start again on every call and
/// never finish.
#[tokio::test(start_paused = true)]
async fn shared_work_outlives_the_call_that_hit_its_deadline() {
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let (done, finished) = tokio::sync::oneshot::channel();
    let deadline = Instant::now() + Duration::from_secs(1);
    let outcome = finishing(deadline, async move {
        held.await.expect("released");
        done.send(()).expect("still wanted");
    })
    .await;
    assert_eq!(outcome, None);
    assert_eq!(Instant::now(), deadline);
    release.send(()).expect("the work was dropped");
    finished.await.expect("the work was dropped");
}
