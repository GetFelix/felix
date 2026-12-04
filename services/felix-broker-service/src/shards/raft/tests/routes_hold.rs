//! Member opens held, after a start from the control-plane view, until the
//! routing feed has applied an answer from the control plane (#3420).

use super::super::standalone::fleet_of_one;
use super::*;

async fn pass(member: &Member, as_of: Option<tokio::time::Instant>) {
    member.shards.take(&mut assignments([replicated()])).await;
    member.shards.answered(as_of, None);
}

/// **A start from the view opens no member on the routes it seeded.** They
/// may name a stream deleted while the broker was down, and a member opened
/// on them would rejoin the deleted group. The first answer the feed applies
/// from the control plane lets the next pass open it.
#[tokio::test]
async fn a_start_from_the_view_opens_members_only_on_routes_the_control_plane_answered() {
    let net = Arc::new(Loopback::default());
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker_at(
        root.path(),
        3,
        INCARNATION,
        ConsistencyLevel::Quorum,
        FsyncMode::OnCommit,
    )
    .await;
    let member = Member::assemble(&net, BROKERS[0], root, broker, Arc::new(fleet_of_one()));
    member.shards.hold_for_routes();
    let orders = key("orders", 0);

    for _ in 0..3 {
        pass(&member, None).await;
        assert!(
            member.shards.log_of(&orders).await.is_none(),
            "a member opened on the view's routes"
        );
    }
    pass(&member, Some(tokio::time::Instant::now())).await;
    pass(&member, Some(tokio::time::Instant::now())).await;
    assert!(
        member.shards.log_of(&orders).await.is_some(),
        "the member opens once the control plane answered"
    );
    assert!(EngineShards::shutdown(&*member.shards).await);
}
