//! A durable publish claimed through the worker under the lease, whose lease
//! lapses before the answer. A successor may own the shard without it, so
//! the publisher hears that the outcome is unknown.

use tokio::sync::oneshot;

use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::test_support::leader::{self, DURABLE, Leader, NAMESPACE, TENANT};

use super::*;

#[tokio::test]
async fn a_claimed_publish_whose_lease_lapses_before_the_answer_is_not_acknowledged() {
    let leader = Leader::start().await;
    let _lease = leader.hold_lease();
    let ctx = build_publish_context(
        Arc::clone(&leader.broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: Arc::new(crate::shards::routing::StreamEngine::new(Some(Arc::clone(
                &leader.ingress,
            )))),
            ..ClusterContext::default()
        },
    );
    let handle = leader
        .broker
        .resolve_stream_handle(TENANT, NAMESPACE, DURABLE, 0)
        .await
        .expect("handle");
    assert!(
        handle.is_durable(),
        "the claim path takes durable publishes"
    );
    leader.ingress.fence().lapse_lease_at_answer();

    let (response, answer) = oneshot::channel();
    ctx.scheduler
        .send(PublishJob {
            headers: None,
            target: PublishTarget::Resolved {
                handle,
                shard: Some(leader::stream_key(DURABLE)),
                generation: leader::GENERATION,
                fenced: None,
            },
            payloads: vec![Bytes::from_static(b"late")],
            response: Some(response.into()),
            acked_on_enqueue: false,
            admission_permit: None,
            fenced: None,
            publisher: None,
        })
        .await;
    let err = answer
        .await
        .expect("answered")
        .expect_err("acknowledged after the lease lapsed");
    assert_eq!(
        crate::serving::quic::client_error::ClientError::from_anyhow(&err).code(),
        &felix_wire::ErrorCode::LeadershipLost,
        "{err:#}"
    );
}
