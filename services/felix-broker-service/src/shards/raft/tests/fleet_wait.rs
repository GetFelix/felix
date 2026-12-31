//! Member opens held until the broker knows the fleet's features (#3316).

use tokio::time::Instant;

use super::super::fleet_wait::{FLEET_WAIT, FleetWait, Hold};
use super::super::standalone::fleet_of_one;
use super::*;

const PERIODIC: FsyncMode = FsyncMode::Periodic {
    interval: Duration::from_secs(3600),
};

/// A relaxed broker whose run rotates on a crash, so its members run its
/// own mode once the fleet finalized `raft_written_commit`.
async fn relaxed(net: &Arc<Loopback>, fleet: Arc<FleetGate>) -> Member {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker_at(
        root.path(),
        3,
        INCARNATION,
        ConsistencyLevel::Quorum,
        PERIODIC,
    )
    .await;
    felix_storage::run_state::begin(
        root.path(),
        true,
        None,
        None,
        || false,
        || felix_common::random::uuid_v4().into_bytes(),
    )
    .expect("begin the run");
    Member::assemble(net, BROKERS[0], root, broker, fleet)
}

async fn mode(member: &Member) -> Option<FsyncMode> {
    let log = member.shards.log_of(&key("orders", 0)).await?;
    Some(log.config().fsync_mode)
}

async fn pass(member: &Member) {
    member.shards.take(&mut assignments([replicated()])).await;
}

/// **A member the pass reaches before registration answers opens in the
/// broker's own mode once it has.** The written commit is not in the 0.8
/// baseline, so opened at once it would read it as off and fsync on commit
/// until it next opened.
#[tokio::test]
async fn a_member_reached_before_the_fleet_is_known_opens_in_the_configured_mode() {
    let net = Arc::new(Loopback::default());
    let gate = Arc::new(FleetGate::for_this_build());
    let member = relaxed(&net, Arc::clone(&gate)).await;
    pass(&member).await;
    assert_eq!(mode(&member).await, None, "opened on an unknown fleet");

    gate.restart([fleet::RAFT_WRITTEN_COMMIT.name()]);
    pass(&member).await;
    assert_eq!(mode(&member).await, Some(PERIODIC));
    assert!(EngineShards::shutdown(&*member.shards).await);
}

/// **A standalone broker is its whole fleet, so nothing waits.**
#[tokio::test]
async fn a_standalone_broker_opens_at_once() {
    let net = Arc::new(Loopback::default());
    let member = relaxed(&net, Arc::new(fleet_of_one())).await;
    pass(&member).await;
    assert_eq!(mode(&member).await, Some(PERIODIC));
    assert!(EngineShards::shutdown(&*member.shards).await);
}

/// **A start that votes before its restore check does not wait either**:
/// its members open while the control plane is down, on the strict mode.
#[tokio::test]
async fn a_start_that_votes_unchecked_opens_at_once_and_strict() {
    let net = Arc::new(Loopback::default());
    let member = relaxed(&net, Arc::new(FleetGate::for_this_build())).await;
    member
        .shards
        .vote_unchecked_until(tokio_util::sync::CancellationToken::new());
    pass(&member).await;
    assert_eq!(mode(&member).await, Some(FsyncMode::OnCommit));
    assert!(EngineShards::shutdown(&*member.shards).await);
}

/// **Holding candidacy with `stand_after` keeps the fleet wait intact**
/// (#3436): a start from the control-plane view waits for undecided fleet
/// features before opening members, and once opened does not stand for
/// election until its serving token is cancelled.
#[tokio::test]
async fn stand_after_keeps_the_fleet_wait() {
    let net = Arc::new(Loopback::default());
    let gate = Arc::new(FleetGate::for_this_build());
    let member = relaxed(&net, Arc::clone(&gate)).await;
    let ready = tokio_util::sync::CancellationToken::new();
    member.shards.stand_after(ready.clone());
    pass(&member).await;
    assert_eq!(mode(&member).await, None, "stand_after bypassed fleet wait");

    gate.restart([fleet::RAFT_WRITTEN_COMMIT.name()]);
    pass(&member).await;
    assert_eq!(mode(&member).await, Some(PERIODIC));
    let orders = key("orders", 0);
    assert!(member.shards.shard_for(&orders).is_some());
    assert!(
        member.shards.leading(&orders).is_none(),
        "must not lead before ready token cancels"
    );
    ready.cancel();
    assert!(EngineShards::shutdown(&*member.shards).await);
}

/// **A fleet seeded from the saved view with the written commit opens at
/// once**; one without it waits, since only the written commit is outside
/// the 0.8 baseline among what the open reads.
#[test]
fn a_seeded_fleet_waits_only_for_what_it_cannot_decide() {
    use super::super::fleet_wait::decided;
    let reported = FleetGate::for_this_build().reported();
    assert!(!decided(FleetGate::for_this_build().view()));
    let written = [fleet::RAFT_WRITTEN_COMMIT.name()];
    assert!(decided(FleetGate::seeded(reported.clone(), written).view()));
    let none: [&str; 0] = [];
    assert!(!decided(FleetGate::seeded(reported, none).view()));
    // A feature this broker does not report is never enabled here.
    assert!(decided(FleetGate::new(Vec::<String>::new()).view()));
}

/// **The hold is bounded**: past [`FLEET_WAIT`] members open on what is
/// known, and the give-up is reported once.
#[test]
fn the_hold_gives_up_after_its_bound() {
    let start = Instant::now();
    let mut wait = FleetWait::default();
    assert_eq!(wait.check(false, start), Hold::Began);
    assert_eq!(wait.check(false, start + FLEET_WAIT / 2), Hold::Held);
    assert_eq!(wait.check(false, start + FLEET_WAIT), Hold::GaveUp);
    assert_eq!(wait.check(false, start + FLEET_WAIT * 2), Hold::Open);

    let mut known = FleetWait::default();
    assert_eq!(known.check(true, start), Hold::Open);
}
