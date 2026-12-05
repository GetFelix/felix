//! The fence on its own: who gets in, and when a closed shard is quiet.
use super::*;
use crate::cluster::lease::LeaseState;
use crate::shards::ShardKind;
use crate::shards::routing::IngressRouter;

fn key(kind: ShardKind) -> ShardKey {
    ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        kind,
    }
}

#[test]
fn an_open_fence_admits_writes_at_its_generation_only() {
    let fence = ShardFence::default();
    let stream = key(ShardKind::Stream);
    assert!(fence.enter(&stream, 1).is_none(), "never opened");

    fence.open(&stream, 2);
    assert!(fence.enter(&stream, 2).is_some());
    assert!(
        fence.enter(&stream, 1).is_none(),
        "admitted under an older generation"
    );
    assert!(
        fence.enter(&key(ShardKind::Cache), 2).is_none(),
        "a cache of the same name is another shard"
    );
}

/// The property the drained report rests on: a write that got in before the
/// close holds the fence open until it is done, and one that did not is
/// refused.
#[test]
fn a_closed_fence_refuses_and_is_quiet_once_writes_already_in_finish() {
    let fence = ShardFence::default();
    let stream = key(ShardKind::Stream);
    fence.open(&stream, 1);
    let inside = fence.enter(&stream, 1).expect("open");
    assert!(!fence.quiesced(&stream), "open");

    fence.close(&stream);
    assert!(fence.enter(&stream, 1).is_none(), "entered after the close");
    assert!(!fence.quiesced(&stream), "a write is still in flight");

    drop(inside);
    assert!(fence.quiesced(&stream));
}

#[test]
fn a_shard_never_opened_here_is_quiet() {
    assert!(ShardFence::default().quiesced(&key(ShardKind::Stream)));
}

#[test]
fn reopening_at_a_new_generation_admits_again() {
    let fence = ShardFence::default();
    let stream = key(ShardKind::Stream);
    fence.open(&stream, 1);
    fence.close(&stream);
    fence.open(&stream, 3);
    assert!(fence.enter(&stream, 3).is_some());
    assert!(fence.enter(&stream, 1).is_none());
}

#[tokio::test]
async fn quiesce_waits_for_the_last_write_in_flight() {
    let fence = Arc::new(ShardFence::default());
    let stream = key(ShardKind::Stream);
    fence.open(&stream, 1);
    let inside = fence.enter(&stream, 1).expect("open");
    fence.close(&stream);

    let waiting = tokio::spawn({
        let fence = Arc::clone(&fence);
        let stream = stream.clone();
        async move { fence.quiesce(&stream).await }
    });
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished(), "a write is still in flight");

    drop(inside);
    tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .expect("quiesced once the write left")
        .expect("task");
}

/// Every write path enters through the ingress router, so a lapsed lease must
/// refuse there, not only where a path asked.
#[tokio::test]
async fn a_lapsed_lease_refuses_every_write_until_it_is_renewed() {
    let fence = Arc::new(ShardFence::default());
    let stream = key(ShardKind::Stream);
    fence.open(&stream, 1);
    let lease = Arc::new(LeaseState::new(std::time::Duration::from_secs(60)));
    let fence_ingress = IngressRouter::new(
        Arc::new(felix_router::ShardRouter::new(
            "broker-a",
            "us-west-2",
            felix_router::RegionRouter::new("us-west-2".to_string()),
        )),
        Arc::clone(&fence),
    );
    fence_ingress.bind_lease(Arc::clone(&lease));

    assert_eq!(
        fence_ingress.admit(&stream, 1).err(),
        Some(Fenced::LeaseLapsed),
        "a lease never granted"
    );
    lease.renew();
    let _inside = fence_ingress.admit(&stream, 1).expect("leased and open");

    lease.surrender();
    assert_eq!(
        fence_ingress.admit(&stream, 1).err(),
        Some(Fenced::LeaseLapsed)
    );
    assert_eq!(
        fence_ingress.require_lease(),
        Err(Fenced::LeaseLapsed),
        "a write admitted before the lapse must not commit after it"
    );
    lease.renew();
    assert_eq!(
        fence_ingress.admit(&stream, 2).err(),
        Some(Fenced::NotServing),
        "the generation is checked too"
    );
    assert!(fence_ingress.admit(&stream, 1).is_ok(), "renewed");
}

/// A write that took its place in the fence at admission keeps it through the
/// queue, but the lease is read again when it claims its offsets.
#[tokio::test]
async fn a_held_place_is_rechecked_against_the_lease_at_the_claim() {
    let fence = Arc::new(ShardFence::default());
    let stream = key(ShardKind::Stream);
    fence.open(&stream, 1);
    let lease = Arc::new(LeaseState::new(std::time::Duration::from_secs(60)));
    lease.renew();
    let ingress = IngressRouter::new(
        Arc::new(felix_router::ShardRouter::new(
            "broker-a",
            "us-west-2",
            felix_router::RegionRouter::new("us-west-2".to_string()),
        )),
        Arc::clone(&fence),
    );
    ingress.bind_lease(Arc::clone(&lease));

    let mut held = Some(fence.admit(&stream, 1).expect("admitted"));
    lease.surrender();
    assert_eq!(
        enter_or_keep(&mut held, Some(&ingress), Some(&stream), 1).err(),
        Some(Fenced::LeaseLapsed)
    );
}

/// A write claimed under the lease and answered after it lapsed may be in the
/// log of a broker a successor has replaced, so it is not acknowledged: the
/// answer says its outcome is unknown.
#[tokio::test]
async fn a_lease_that_lapses_between_the_claim_and_the_answer_leaves_the_outcome_unknown() {
    let fence = Arc::new(ShardFence::default());
    let stream = key(ShardKind::Stream);
    fence.open(&stream, 1);
    let lease = Arc::new(LeaseState::new(std::time::Duration::from_secs(60)));
    lease.renew();
    let ingress = IngressRouter::new(
        Arc::new(felix_router::ShardRouter::new(
            "broker-a",
            "us-west-2",
            felix_router::RegionRouter::new("us-west-2".to_string()),
        )),
        Arc::clone(&fence),
    );
    ingress.bind_lease(Arc::clone(&lease));

    let mut held = None;
    let claimed = enter_or_keep(&mut held, Some(&ingress), Some(&stream), 1).expect("leased");
    let answered = answer(Some(&ingress), Some(&stream), Ok::<u64, anyhow::Error>(7));
    assert_eq!(answered.expect("lease held"), 7);

    lease.surrender();
    let answered = answer(Some(&ingress), Some(&stream), Ok::<u64, anyhow::Error>(8));
    drop(claimed);
    let err = answered.expect_err("acknowledged after the lease lapsed");
    assert!(
        matches!(
            err.downcast_ref::<CommitError>(),
            Some(CommitError::LeadershipLost { .. })
        ),
        "{err:#}"
    );
    assert_eq!(
        crate::serving::quic::client_error::ClientError::from_anyhow(&err).code(),
        &felix_wire::ErrorCode::LeadershipLost,
        "a client hears that the outcome is unknown"
    );
    assert_eq!(
        ingress.answer_lease().err(),
        Some(CommitError::LeadershipLost {
            what: "write",
            detail: "this broker's control-plane lease lapsed",
        })
    );
}
