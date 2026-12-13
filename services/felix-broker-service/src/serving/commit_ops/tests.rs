//! The write fence around a head trim.

use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::serving::quic::handlers::publish::build_publish_context;
use crate::test_support::leader::{self, Leader, QUORUM};

fn quorum_ctx(leader: &Leader) -> PublishContext {
    build_publish_context(
        Arc::clone(&leader.broker),
        &BrokerConfig {
            publish_quorum_timeout_ms: 300,
            ..BrokerConfig::default()
        },
        ClusterContext {
            engine: std::sync::Arc::new(crate::shards::routing::StreamEngine::new(Some(
                Arc::clone(&leader.ingress),
            ))),
            ..ClusterContext::default()
        },
    )
}

/// **A state read confirms leadership on the lease**, and a lapsed lease
/// refuses it.
#[tokio::test]
async fn a_state_read_confirms_leadership_through_the_engine() {
    let leader = Leader::start().await;
    let publish_ctx = quorum_ctx(&leader);
    confirm_read_leader(&publish_ctx, &leader::stream_key(QUORUM))
        .await
        .expect("the lease holds");
    leader.hold_lease().surrender();
    confirm_read_leader(&publish_ctx, &leader::stream_key(QUORUM))
        .await
        .expect_err("the lease lapsed");
}

/// **A stalled Raft trim is answered as the hybrid answers one**: the
/// hybrid's `unacknowledged` trim timeout at the offset it was proposed at,
/// not the quorum timeout its engine reports.
#[test]
fn a_raft_trim_that_does_not_commit_in_time_is_the_hybrids_trim_timeout() {
    let stalled = TrimFailed::Engine(CommitError::TimedOut {
        what: "publish",
        timeout: Duration::from_secs(30),
    });
    let NotWritten::Refused(raft) = raft_trim_failed(stalled, 7) else {
        panic!("a timeout is a refusal");
    };
    let timed_out = BrokerError::TrimTimedOut { offset: 7 };
    let hybrid = ClientError::from_broker(&timed_out, timed_out.to_string());
    assert_eq!(raft.code(), &felix_wire::ErrorCode::Unacknowledged);
    assert_eq!(raft, hybrid, "the hybrid's answer");
}

/// **A durable shard with no Raft group here takes no conditional write,
/// commit or trim**: routing names this broker, but nothing proposes it, so
/// each is refused as not ready and nothing reaches the log.
#[tokio::test]
async fn a_durable_shard_without_a_raft_group_here_takes_no_write() {
    let leader = Leader::start().await;
    let publish_ctx = quorum_ctx(&leader);
    let broker = &leader.broker;
    let tail = leader.tail(leader::DURABLE).await;

    let published = publish_at(
        broker,
        &publish_ctx,
        leader::TENANT,
        leader::NAMESPACE,
        leader::DURABLE,
        None,
        Some(0),
        vec![Bytes::from_static(b"tick")],
        tail,
        None,
    )
    .await;
    let trimmed = trim_at(
        broker,
        &publish_ctx,
        leader::TENANT,
        leader::NAMESPACE,
        leader::DURABLE,
        0,
        tail,
        tail,
        Bytes::new(),
    )
    .await;
    for (what, refused) in [
        ("conditional publish", published.map(|_| ())),
        ("trim", trimmed.map(|_| ())),
    ] {
        let Err(NotWritten::Refused(refused)) = refused else {
            panic!("the {what} was not refused: {refused:?}");
        };
        assert_eq!(
            refused.code(),
            &felix_wire::ErrorCode::ShardUnavailable,
            "the {what}: {refused:?}"
        );
    }
    assert_eq!(
        leader.tail(leader::DURABLE).await,
        tail,
        "a refused write reached the log"
    );
}
