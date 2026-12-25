//! Routing and refusals of commits, conditional publishes, trims and state
//! reads.

use std::sync::Arc;

use super::*;
use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::serving::quic::handlers::publish::build_publish_context;
use crate::shards::routing::{IngressRouter, StreamEngine};
use crate::test_support::leader::{self, Leader};

/// A context over `ingress`, with a fleet that has finalized atomic commits
/// on Raft when `commits` is set.
fn ctx_over(leader: &Leader, ingress: Arc<IngressRouter>, commits: bool) -> PublishContext {
    use felix_common::fleet::{ATOMIC_COMMIT, FleetGate, RAFT_ATOMIC_COMMIT};

    let mut engine = StreamEngine::new(Some(ingress));
    if commits {
        let gate = FleetGate::new([ATOMIC_COMMIT.name(), RAFT_ATOMIC_COMMIT.name()]);
        gate.observe([ATOMIC_COMMIT.name(), RAFT_ATOMIC_COMMIT.name()]);
        engine = engine.with_fleet(Arc::new(gate));
    }
    build_publish_context(
        Arc::clone(&leader.broker),
        &BrokerConfig {
            publish_quorum_timeout_ms: 300,
            ..BrokerConfig::default()
        },
        ClusterContext {
            engine: Arc::new(engine),
            ..ClusterContext::default()
        },
    )
}

/// **A durable shard with no Raft group here takes no conditional write,
/// commit, trim or state read**: routing names this broker, but nothing
/// proposes or confirms them, so each is refused as not ready and nothing
/// reaches the log.
#[tokio::test]
async fn a_durable_shard_without_a_raft_group_here_takes_no_write() {
    let leader = Leader::start().await;
    let publish_ctx = ctx_over(&leader, Arc::clone(&leader.ingress), true);
    let tail = leader.tail(leader::DURABLE).await;

    let refused = offset_bearing(&leader, &publish_ctx, leader::DURABLE, tail).await;
    for (what, refused) in refused {
        let refused = refused.expect_err(what);
        assert_eq!(
            refused.code(),
            &felix_wire::ErrorCode::ShardUnavailable,
            "the {what}: {refused:?}"
        );
        assert_eq!(
            refused.retry(),
            felix_wire::RetryClass::Retry,
            "the {what}: {refused:?}"
        );
    }
    assert_eq!(
        leader.tail(leader::DURABLE).await,
        tail,
        "a refused write reached the log"
    );
}

/// **A cluster member that does not serve an in-memory stream's shard
/// answers an offset-bearing request to it with `not_leader`**, as for any
/// shard it does not lead, rather than refusing it outright: its
/// registration of the stream may be stale.
#[tokio::test]
async fn an_in_memory_stream_led_elsewhere_answers_not_leader() {
    let leader = Leader::start().await;
    let publish_ctx = ctx_over(&leader, leader::non_owner(&[leader::EPHEMERAL]), true);

    let refused = offset_bearing(&leader, &publish_ctx, leader::EPHEMERAL, 0).await;
    for (what, refused) in refused {
        let refused = refused.expect_err(what);
        assert_eq!(
            refused.code(),
            &felix_wire::ErrorCode::NotLeader,
            "the {what}: {refused:?}"
        );
    }
}

/// A conditional publish, commit, trim and state read to `stream`, each at
/// `tail`, with their refusals.
async fn offset_bearing(
    leader: &Leader,
    publish_ctx: &PublishContext,
    stream: &str,
    tail: u64,
) -> [(&'static str, Result<(), ClientError>); 4] {
    let broker = &leader.broker;
    let refusal = |written: Result<u64, NotWritten>| match written {
        Ok(_) => Ok(()),
        Err(NotWritten::Refused(refused)) => Err(refused),
        Err(other) => panic!("not a refusal: {other:?}"),
    };
    let published = publish_at(
        broker,
        publish_ctx,
        leader::TENANT,
        leader::NAMESPACE,
        stream,
        None,
        Some(0),
        vec![Bytes::from_static(b"tick")],
        tail,
        None,
    )
    .await;
    let committed = commit(
        broker,
        publish_ctx,
        leader::TENANT,
        leader::NAMESPACE,
        stream,
        b"entity",
        Some(0),
        Bytes::from_static(b"event"),
        vec![StateChange::Put {
            key: "entity".to_string(),
            value: Bytes::from_static(b"value"),
        }],
        Some(tail),
        None,
    )
    .await;
    let trimmed = trim_at(
        broker,
        publish_ctx,
        leader::TENANT,
        leader::NAMESPACE,
        stream,
        0,
        tail,
        tail,
        Bytes::new(),
    )
    .await;
    let read = state_get(
        broker,
        publish_ctx,
        leader::TENANT,
        leader::NAMESPACE,
        stream,
        b"entity",
        Some(0),
        "entity",
    )
    .await;
    [
        ("conditional publish", refusal(published)),
        ("commit", refusal(committed)),
        ("trim", refusal(trimmed.map(|outcome| outcome.oldest))),
        ("state read", read.map(|_| ())),
    ]
}

/// **A stream waiting for its tenant's key refuses as not ready**, like a
/// Raft shard that is not open here, instead of answering that the stream
/// does not exist.
#[tokio::test]
async fn a_parked_stream_refuses_commits_trims_and_state_reads_as_not_ready() {
    use felix_common::fleet::{ATOMIC_COMMIT, FleetGate, RAFT_ATOMIC_COMMIT};

    let leader = Leader::start().await;
    let names = [ATOMIC_COMMIT.name(), RAFT_ATOMIC_COMMIT.name()];
    let gate = FleetGate::new(names);
    gate.observe(names);
    let publish_ctx = build_publish_context(
        Arc::clone(&leader.broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: Arc::new(StreamEngine::new(None).with_fleet(Arc::new(gate))),
            ..ClusterContext::default()
        },
    );
    let metadata = felix_broker::StreamMetadata {
        durable: true,
        shards: 1,
        ..Default::default()
    };
    leader
        .broker
        .park_stream(leader::TENANT, leader::NAMESPACE, "waits", metadata)
        .await;
    for (what, refused) in offset_bearing(&leader, &publish_ctx, "waits", 0).await {
        let refused = refused.expect_err(what);
        assert_eq!(
            refused.code(),
            &felix_wire::ErrorCode::ShardUnavailable,
            "the {what}: {refused:?}"
        );
        assert_eq!(refused.retry(), felix_wire::RetryClass::Retry, "the {what}");
    }
    // Routing refuses a state read before the stream is looked up, so only
    // the writes tell a stream that does not exist.
    let missing = offset_bearing(&leader, &publish_ctx, "missing", 0).await;
    for (what, refused) in missing
        .into_iter()
        .filter(|(what, _)| *what != "state read")
    {
        let refused = refused.expect_err(what);
        assert_eq!(
            refused.code(),
            &felix_wire::ErrorCode::NotFound,
            "the {what}: {refused:?}"
        );
    }
}

/// **A commit holds its bytes in every ingress budget until it is answered or
/// its caller goes away**: a client could otherwise keep any amount in memory
/// behind followers that lag.
#[tokio::test]
async fn a_commit_holds_its_budget_until_it_is_answered_or_dropped() {
    use crate::shards::raft::tests as fixture;

    let (net, members, leader) = fixture::trio().await;
    let leading = &members[leader];
    let publish_ctx = build_publish_context(
        Arc::clone(&leading.broker),
        &BrokerConfig {
            publish_quorum_timeout_ms: 20_000,
            ..BrokerConfig::default()
        },
        ClusterContext {
            engine: Arc::clone(&leading.engine),
            ..ClusterContext::default()
        },
    );
    let free = || {
        [
            publish_ctx.identity.admission.available(),
            publish_ctx.conn_admission.available(),
            publish_ctx.admission.available(),
        ]
    };
    let budgets = free();
    let orders = fixture::key("orders", 0);
    let raft = leading.shards.shard_for(&orders).expect("a member");
    let send = || {
        let changes = vec![
            StateChange::Put {
                key: "k".into(),
                value: Bytes::from_static(b"value"),
            },
            StateChange::Delete { key: "old".into() },
        ];
        let event = Bytes::from_static(b"event");
        commit(
            &leading.broker,
            &publish_ctx,
            "t1",
            "ns",
            "orders",
            b"entity",
            Some(0),
            event,
            changes,
            None,
            None,
        )
    };
    // The event, then a key and value, then a key.
    let bytes = 5 + (1 + 5) + 3;

    // The followers take heartbeats but no entries, so nothing commits.
    for (at, member) in members.iter().enumerate() {
        if at != leader {
            net.starved.lock().insert(member.name.to_string());
        }
    }
    for dropped in [true, false] {
        let proposed = raft.proposals();
        let mut answer = Box::pin(send());
        tokio::select! {
            answered = &mut answer => panic!("answered without a majority: {answered:?}"),
            () = fixture::until("the commit to be proposed", || raft.proposals() > proposed) => {}
        }
        assert_eq!(free(), budgets.map(|free| free - bytes));
        if dropped {
            drop(answer);
        } else {
            net.starved.lock().clear();
            answer.await.expect("committed");
        }
        assert_eq!(free(), budgets, "dropped: {dropped}");
    }
    fixture::stop(&members).await;
}
