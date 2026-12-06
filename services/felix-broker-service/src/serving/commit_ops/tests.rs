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
