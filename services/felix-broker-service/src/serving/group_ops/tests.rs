//! The write fence on consumer-group operations.
//!
//! Admission here is the ownership check, which reads the servable set; the
//! lifecycle closes the fence before that set catches up. Each test takes a
//! record while the shard is served, lets a move close the fence, and shows
//! every group write is then refused -- group state moves with the shard, so
//! a write landing after the fence would be left behind on the old leader.
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use super::*;
use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::serving::quic::handlers::publish::build_publish_context;
use crate::test_support::leader::{self, DURABLE, Leader, NAMESPACE, TENANT};

const GROUP: &str = "workers";

fn context(leader: &Leader) -> PublishContext {
    build_publish_context(
        Arc::clone(&leader.broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: std::sync::Arc::new(crate::shards::routing::StreamEngine::new(Some(
                Arc::clone(&leader.ingress),
            ))),
            ..ClusterContext::default()
        },
    )
}

/// A leader with two records on the queue and the first one claimed.
async fn claimed_one() -> (Leader, PublishContext) {
    let leader = Leader::start().await;
    leader
        .broker
        .publish_batch(
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            &[Bytes::from_static(b"first"), Bytes::from_static(b"second")],
        )
        .await
        .expect("publish");
    let publish_ctx = context(&leader);
    let claimed = poll(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        1,
        Duration::ZERO,
        None,
        None,
        felix_broker::ClaimsSetting::Leader,
    )
    .await
    .expect("served before the move");
    assert_eq!(claimed.len(), 1);
    (leader, publish_ctx)
}

async fn committed(leader: &Leader) -> Option<u64> {
    leader
        .broker
        .group_reader()
        .expect("groups")
        .committed(&group_key(TENANT, NAMESPACE, DURABLE, 0, GROUP))
        .await
        .expect("committed")
}

#[tokio::test]
async fn an_ack_after_the_fence_is_refused() {
    let (mut leader, publish_ctx) = claimed_one().await;
    leader.fence_move(&leader::stream_key(DURABLE));

    for finish in [
        Settle::Ack,
        Settle::Nack {
            delay: Duration::ZERO,
            attempts: None,
        },
        Settle::Nack {
            delay: Duration::from_secs(5),
            attempts: None,
        },
        Settle::DeadLetter,
    ] {
        assert!(
            settle(
                &leader.broker,
                &publish_ctx,
                None,
                TENANT,
                NAMESPACE,
                DURABLE,
                0,
                GROUP,
                0,
                finish,
            )
            .await
            .is_err(),
            "a settle ({finish:?}) landed after the fence closed"
        );
    }
    assert_eq!(committed(&leader).await, None, "the cursor moved");
}

/// Group acks commit to the shard like a publish does, so a broker whose
/// lease lapsed refuses them rather than moving a cursor a new leader owns.
#[tokio::test]
async fn an_ack_after_the_lease_lapses_is_refused() {
    let (leader, publish_ctx) = claimed_one().await;
    let lease = leader.hold_lease();
    lease.surrender();

    for finish in [
        Settle::Ack,
        Settle::Nack {
            delay: Duration::ZERO,
            attempts: None,
        },
        Settle::Nack {
            delay: Duration::from_secs(5),
            attempts: None,
        },
        Settle::DeadLetter,
    ] {
        let refused = settle(
            &leader.broker,
            &publish_ctx,
            None,
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            GROUP,
            0,
            finish,
        )
        .await
        .expect_err("a settle landed without a lease");
        assert_eq!(
            refused.code(),
            &felix_wire::ErrorCode::ShardUnavailable,
            "{finish:?}"
        );
    }
    assert_eq!(committed(&leader).await, None, "the cursor moved");

    lease.renew();
    settle(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        0,
        Settle::Ack,
    )
    .await
    .expect("renewed");
    assert_eq!(committed(&leader).await, Some(1), "renewed, the ack lands");
}

/// An ack that moved the cursor under the lease, whose lease lapsed before
/// the answer, may be missing from a successor's copy of the group: its
/// outcome is unknown, and it is not acknowledged.
#[tokio::test]
async fn an_ack_whose_lease_lapses_before_the_answer_is_not_acknowledged() {
    let (leader, publish_ctx) = claimed_one().await;
    let _lease = leader.hold_lease();
    leader.ingress.fence().lapse_lease_at_answer();

    let unknown = settle(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        0,
        Settle::Ack,
    )
    .await
    .expect_err("acknowledged after the lease lapsed");
    assert_eq!(unknown.code(), &felix_wire::ErrorCode::LeadershipLost);
}

/// **A claim made before the shard moved here is still settled.** The
/// tracker is in memory and does not move with the shard, so the new leader
/// never saw the claim; every claim its predecessor made is below the tail it
/// first saw, and the ack lands instead of being refused mid-move.
#[tokio::test]
async fn a_claim_from_before_the_move_is_still_settled() {
    let (leader, publish_ctx) = claimed_one().await;
    // What a move back, a failover or an eviction does to the tracker.
    leader
        .broker
        .group_reader()
        .expect("groups")
        .reset_shard(TENANT, NAMESPACE, DURABLE, 0)
        .await;
    settle(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        0,
        Settle::Ack,
    )
    .await
    .expect("the pre-move claim is settled");
    assert_eq!(committed(&leader).await, Some(1));
}

/// **An ack for a record newer than the tracker is a retryable
/// `stale_claim`.** Offset 2 was written after the tracker was built and has
/// not been polled, so nobody holds a claim on it; the consumer is told so
/// and the record will come round. Past the tail nothing was ever handed
/// out, so that stays a bad request.
#[tokio::test]
async fn an_ack_for_a_record_newer_than_the_tracker_is_stale_not_invalid() {
    let (leader, publish_ctx) = claimed_one().await;
    leader
        .broker
        .publish_batch(
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            &[Bytes::from_static(b"third")],
        )
        .await
        .expect("publish");
    for finish in [
        Settle::Ack,
        Settle::Nack {
            delay: Duration::ZERO,
            attempts: None,
        },
        Settle::Nack {
            delay: Duration::from_secs(5),
            attempts: None,
        },
        Settle::DeadLetter,
    ] {
        for (offset, code, retry) in [
            (
                2,
                felix_wire::ErrorCode::StaleClaim,
                felix_wire::RetryClass::Fatal,
            ),
            (
                7,
                felix_wire::ErrorCode::InvalidRequest,
                felix_wire::RetryClass::Fatal,
            ),
        ] {
            let refused = settle(
                &leader.broker,
                &publish_ctx,
                None,
                TENANT,
                NAMESPACE,
                DURABLE,
                0,
                GROUP,
                offset,
                finish,
            )
            .await
            .expect_err("settled an offset never handed out here");
            assert_eq!(
                (refused.code(), refused.retry()),
                (&code, retry),
                "offset {offset}, {finish:?}"
            );
        }
    }
    assert_eq!(committed(&leader).await, None, "the cursor moved");
}

/// **A settle aimed at a log entry that is not a record is refused** (#2784).
/// The poll passes over a generation start without handing it out, so an ack,
/// nack, dead letter or extension naming its offset is answered as an offset
/// never handed out, not as done.
#[tokio::test]
async fn a_settle_for_a_generation_start_is_refused() {
    let leader = Leader::start().await;
    let publish_ctx = context(&leader);
    let (_, log, _) = reader_and_log(&leader.broker, &publish_ctx, TENANT, NAMESPACE, DURABLE, 0)
        .await
        .expect("served here");
    let log = log.expect("a durable log");
    leader
        .broker
        .publish_batch(
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            &[Bytes::from_static(b"first"), Bytes::from_static(b"second")],
        )
        .await
        .expect("publish");
    // Last in the log: a publish after an append outside the publish path
    // would wait on offsets the sequencer never handed out.
    let mark = log
        .append_generation_start(leader::GENERATION)
        .await
        .expect("generation start");
    let claimed = poll(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        10,
        Duration::ZERO,
        None,
        None,
        felix_broker::ClaimsSetting::Leader,
    )
    .await
    .expect("polled");
    let offsets: Vec<u64> = claimed.iter().map(|c| c.offset).collect();
    assert_eq!(offsets, vec![mark - 2, mark - 1], "the mark is skipped");

    let before = committed(&leader).await;
    assert_refused_as_never_handed_out(
        &leader.broker,
        &publish_ctx,
        TENANT,
        NAMESPACE,
        DURABLE,
        mark,
    )
    .await;
    assert_eq!(committed(&leader).await, before, "the cursor moved");
}

/// **Every record of a producer's batch can be settled** (#2784). The
/// later records of a batch carry `Continues` marks; they are records, so a
/// settle for one is never refused as a log entry, even when the group holds
/// no claim on it and the log is read to tell.
#[tokio::test]
async fn a_settle_for_any_record_of_a_batch_is_taken() {
    let leader = Leader::start().await;
    let publish_ctx = context(&leader);
    let (_, log, _) = reader_and_log(&leader.broker, &publish_ctx, TENANT, NAMESPACE, DURABLE, 0)
        .await
        .expect("served here");
    let log = log.expect("a durable log");
    let handle = leader
        .broker
        .resolve_stream_handle(TENANT, NAMESPACE, DURABLE, 0)
        .await
        .expect("handle");
    let payloads = [b"a", b"b", b"c"].map(|p| Bytes::from_static(p));
    leader
        .broker
        .publish_batch_idempotent(
            &handle,
            7,
            0,
            &payloads,
            felix_broker::SequenceReuse::Refuse,
        )
        .await
        .expect("publish");
    let claimed = poll(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        10,
        Duration::ZERO,
        None,
        None,
        felix_broker::ClaimsSetting::Leader,
    )
    .await
    .expect("polled");
    assert_eq!(claimed.len(), 3);
    let marks: Vec<_> = log
        .read_log_from(claimed[0].offset, usize::MAX)
        .await
        .expect("read")
        .records
        .iter()
        .map(|r| r.mark)
        .collect();
    assert!(
        matches!(
            marks[..],
            [
                felix_storage::log::RecordMark::Opens(_),
                felix_storage::log::RecordMark::Continues,
                felix_storage::log::RecordMark::Continues
            ]
        ),
        "{marks:?}"
    );
    settle_each_twice(
        &leader.broker,
        &publish_ctx,
        TENANT,
        NAMESPACE,
        DURABLE,
        &log,
        &claimed,
    )
    .await;
}

/// Extend, ack and ack again each of `claimed`, all answered `ok`. The second
/// ack names a record the group no longer holds a claim on, so it is the one
/// that asks the log what the offset holds.
async fn settle_each_twice(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant: &str,
    namespace: &str,
    stream: &str,
    log: &felix_broker::StreamLog,
    claimed: &[felix_wire::GroupRecord],
) {
    for record in claimed {
        let offset = record.offset;
        assert!(
            !log.holds_no_client_record(offset)
                .await
                .expect("classified"),
            "record {offset} taken for a log entry"
        );
        extend(
            broker,
            publish_ctx,
            None,
            tenant,
            namespace,
            stream,
            0,
            GROUP,
            offset,
            record.attempts,
            Duration::from_secs(5),
        )
        .await
        .unwrap_or_else(|err| panic!("extend {offset}: {err:?}"));
        for round in ["ack", "second ack"] {
            settle(
                broker,
                publish_ctx,
                None,
                tenant,
                namespace,
                stream,
                0,
                GROUP,
                offset,
                Settle::Ack,
            )
            .await
            .unwrap_or_else(|err| panic!("{round} of {offset}: {err:?}"));
        }
    }
}

/// Every settle and an extension at `offset` is refused as an offset never
/// handed out.
async fn assert_refused_as_never_handed_out(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant: &str,
    namespace: &str,
    stream: &str,
    offset: u64,
) {
    for finish in [
        Settle::Ack,
        Settle::Nack {
            delay: Duration::ZERO,
            attempts: None,
        },
        Settle::Nack {
            delay: Duration::from_secs(5),
            attempts: Some(1),
        },
        Settle::DeadLetter,
    ] {
        let refused = settle(
            broker,
            publish_ctx,
            None,
            tenant,
            namespace,
            stream,
            0,
            GROUP,
            offset,
            finish,
        )
        .await
        .expect_err("settled a log entry that is not a record");
        assert_eq!(
            (refused.code(), refused.retry()),
            (
                &felix_wire::ErrorCode::InvalidRequest,
                felix_wire::RetryClass::Fatal
            ),
            "offset {offset}, {finish:?}: {refused:?}"
        );
    }
    let refused = extend(
        broker,
        publish_ctx,
        None,
        tenant,
        namespace,
        stream,
        0,
        GROUP,
        offset,
        1,
        Duration::from_secs(5),
    )
    .await
    .expect_err("extended a log entry that is not a record");
    assert_eq!(
        refused.code(),
        &felix_wire::ErrorCode::InvalidRequest,
        "extend at {offset}: {refused:?}"
    );
}

#[tokio::test]
async fn a_poll_after_the_fence_is_refused() {
    let (mut leader, publish_ctx) = claimed_one().await;
    leader.fence_move(&leader::stream_key(DURABLE));

    assert!(
        poll(
            &leader.broker,
            &publish_ctx,
            None,
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            GROUP,
            1,
            Duration::ZERO,
            None,
            None,
            felix_broker::ClaimsSetting::Leader,
        )
        .await
        .is_err(),
        "a poll claimed a record after the fence closed"
    );
}

#[tokio::test]
async fn a_dead_letter_change_after_the_fence_is_refused() {
    let (mut leader, publish_ctx) = claimed_one().await;
    let broker = Arc::clone(&leader.broker);
    let reader = broker.group_reader().expect("groups");
    let key = group_key(TENANT, NAMESPACE, DURABLE, 0, GROUP);
    reader
        .dead_letters()
        .record(&key, 0)
        .await
        .expect("dead-letter");
    leader.fence_move(&leader::stream_key(DURABLE));

    for redrive in [true, false] {
        let refused = manage_dead_letter(
            &leader.broker,
            &publish_ctx,
            None,
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            GROUP,
            0,
            redrive,
        )
        .await;
        assert!(
            refused.is_err(),
            "a dead-letter change (redrive: {redrive}) landed after the fence closed"
        );
    }
    assert_eq!(
        reader.dead_lettered(&key).await.expect("list"),
        vec![0],
        "the dead letter was touched"
    );
}

/// A poll waiting for work when the shard stops serving here answers empty
/// rather than with an error: it claimed nothing, and the consumer's next poll
/// is held until the move cuts over.
#[tokio::test]
async fn a_waiting_poll_that_loses_its_shard_answers_empty() {
    let (mut leader, publish_ctx) = claimed_one().await;
    // Take the other record, so the next poll has to wait.
    let second = poll(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        1,
        Duration::ZERO,
        None,
        None,
        felix_broker::ClaimsSetting::Leader,
    )
    .await
    .expect("poll");
    assert_eq!(second.len(), 1);

    let waiting = tokio::spawn({
        let broker = Arc::clone(&leader.broker);
        let publish_ctx = publish_ctx.clone();
        async move {
            poll(
                &broker,
                &publish_ctx,
                None,
                TENANT,
                NAMESPACE,
                DURABLE,
                0,
                GROUP,
                1,
                Duration::from_secs(5),
                None,
                None,
                felix_broker::ClaimsSetting::Leader,
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    leader.fence_move(&leader::stream_key(DURABLE));
    let answered = tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("the poll kept waiting on a shard it lost")
        .expect("poll task");
    assert_eq!(answered.expect("an empty answer, not an error"), Vec::new());
}

/// Longer than any test waits, so a poll that answers was woken rather than
/// finding the work on a recheck.
const NEVER: Duration = Duration::from_secs(3600);

/// A poll waiting for records, with no recheck to fall back on.
fn waiting_poll(
    leader: &Leader,
    publish_ctx: &PublishContext,
) -> tokio::task::JoinHandle<Result<Vec<GroupRecord>, ClientError>> {
    let broker = Arc::clone(&leader.broker);
    let publish_ctx = publish_ctx.clone();
    tokio::spawn(async move {
        poll_rechecking(
            &broker,
            &publish_ctx,
            None,
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            GROUP,
            10,
            Duration::from_secs(60),
            NEVER,
            None,
            None,
            felix_broker::ClaimsSetting::Leader,
        )
        .await
    })
}

async fn answered(
    waiting: tokio::task::JoinHandle<Result<Vec<GroupRecord>, ClientError>>,
    why: &str,
) -> Vec<u64> {
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap_or_else(|_| panic!("the poll was not woken by {why}"))
        .expect("poll task")
        .expect("poll")
        .iter()
        .map(|record| record.offset)
        .collect()
}

/// A waiting poll is woken by the shard's append, not by looking again later.
#[tokio::test]
async fn a_waiting_poll_is_woken_by_a_publish() {
    let leader = Leader::start().await;
    let publish_ctx = context(&leader);
    let waiting = waiting_poll(&leader, &publish_ctx);
    tokio::time::sleep(Duration::from_millis(50)).await;

    leader
        .broker
        .publish_batch(
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            &[Bytes::from_static(b"late")],
        )
        .await
        .expect("publish");
    assert_eq!(answered(waiting, "a publish").await, vec![0]);
}

/// A record handed back is owed at once, and a poll already waiting gets it.
#[tokio::test]
async fn a_waiting_poll_is_woken_by_a_hand_back() {
    let (leader, publish_ctx) = claimed_one().await;
    let rest = poll(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        10,
        Duration::ZERO,
        None,
        None,
        felix_broker::ClaimsSetting::Leader,
    )
    .await
    .expect("poll");
    assert_eq!(rest.len(), 1);
    let waiting = waiting_poll(&leader, &publish_ctx);
    tokio::time::sleep(Duration::from_millis(50)).await;

    settle(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        0,
        Settle::Nack {
            delay: Duration::ZERO,
            attempts: None,
        },
    )
    .await
    .expect("nack");
    assert_eq!(answered(waiting, "a hand-back").await, vec![0]);
}

/// A poll held back by the in-flight cap is woken when an acknowledgement
/// makes room.
#[tokio::test]
async fn a_poll_at_the_cap_is_woken_by_an_ack() {
    let (leader, publish_ctx) = claimed_one().await;
    leader
        .broker
        .group_reader()
        .expect("groups")
        .set_max_in_flight(1);
    let waiting = waiting_poll(&leader, &publish_ctx);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "handed out past the cap");

    settle(
        &leader.broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        0,
        Settle::Ack,
    )
    .await
    .expect("ack");
    assert_eq!(answered(waiting, "an ack").await, vec![1]);
}

/// **A member that restarts under its name gets its records back at once.**
/// The first process claimed a record and died; the next, polling as the
/// same member with `reclaim`, is handed that record rather than the newer one
/// behind it, without waiting out the visibility timeout, and at the same
/// attempt: the first process may never have seen it.
#[tokio::test]
async fn a_restarted_member_reclaims_what_it_held() {
    let leader = Leader::start().await;
    leader
        .broker
        .publish_batch(
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            &[Bytes::from_static(b"first"), Bytes::from_static(b"second")],
        )
        .await
        .expect("publish");
    let publish_ctx = context(&leader);
    let as_member = |connection, reclaim| {
        felix_broker::GroupConsumer::new("", "snapshotter", connection, reclaim)
    };
    let poll_one = |member: felix_broker::GroupConsumer| {
        let broker = Arc::clone(&leader.broker);
        let publish_ctx = publish_ctx.clone();
        async move {
            poll(
                &broker,
                &publish_ctx,
                None,
                TENANT,
                NAMESPACE,
                DURABLE,
                0,
                GROUP,
                1,
                Duration::ZERO,
                Some(&member),
                None,
                felix_broker::ClaimsSetting::Leader,
            )
            .await
            .expect("poll")
        }
    };

    let held = poll_one(as_member(1, false)).await;
    assert_eq!(held[0].payload.as_ref(), b"first");

    let back = poll_one(as_member(2, true)).await;
    assert_eq!(back[0].offset, held[0].offset);
    assert_eq!(back[0].attempts, 1, "reclaiming spent an attempt");
}

async fn seek_to(
    leader: &Leader,
    publish_ctx: &PublishContext,
    start: StartPosition,
    if_new: bool,
) -> Result<felix_broker::Seek, ClientError> {
    seek(
        &leader.broker,
        publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
        start,
        if_new,
        felix_broker::ClaimsSetting::Leader,
    )
    .await
}

/// A seek or a delete writes group state, so the fence refuses it like an
/// ack.
#[tokio::test]
async fn a_seek_or_delete_after_the_fence_is_refused() {
    let (mut leader, publish_ctx) = claimed_one().await;
    leader.fence_move(&leader::stream_key(DURABLE));

    assert!(
        seek_to(&leader, &publish_ctx, StartPosition::Latest, false)
            .await
            .is_err(),
        "a seek landed after the fence closed"
    );
    assert!(
        delete(
            &leader.broker,
            &publish_ctx,
            None,
            TENANT,
            NAMESPACE,
            DURABLE,
            0,
            GROUP,
        )
        .await
        .is_err(),
        "a delete landed after the fence closed"
    );
    assert_eq!(committed(&leader).await, None, "the cursor moved");
}

/// `earliest` and `latest` are the ends of what the shard holds, and an
/// offset outside them is refused rather than clamped.
#[tokio::test]
async fn a_seek_lands_inside_the_log() {
    let (leader, publish_ctx) = claimed_one().await;

    let latest = seek_to(&leader, &publish_ctx, StartPosition::Latest, false)
        .await
        .expect("latest");
    assert_eq!(latest.offset, 2);
    let earliest = seek_to(&leader, &publish_ctx, StartPosition::Earliest, false)
        .await
        .expect("earliest");
    assert_eq!(earliest.offset, 0);
    let past = seek_to(&leader, &publish_ctx, StartPosition::Offset(3), false)
        .await
        .expect_err("past the tail");
    assert_eq!(past.code(), &felix_wire::ErrorCode::InvalidRequest);
    assert_eq!(committed(&leader).await, Some(0));
}

#[tokio::test]
async fn describe_reports_the_tail_and_the_claims() {
    let (leader, publish_ctx) = claimed_one().await;

    let (snapshot, tail) = describe(
        &leader.broker,
        &publish_ctx,
        TENANT,
        NAMESPACE,
        DURABLE,
        0,
        GROUP,
    )
    .await
    .expect("describe");
    assert_eq!(tail, 2);
    assert_eq!(snapshot.committed, None);
    assert_eq!(snapshot.in_flight, 1);
}

/// Group reads answer from this broker's state, so a broker whose lease
/// lapsed refuses them rather than answering for a shard a new leader owns.
#[tokio::test]
async fn group_reads_after_the_lease_lapses_are_refused() {
    let (leader, publish_ctx) = claimed_one().await;
    let lease = leader.hold_lease();
    lease.surrender();

    let refused = describe_here(&leader, &publish_ctx, DURABLE)
        .await
        .expect_err("described without a lease");
    assert_eq!(refused.code(), &felix_wire::ErrorCode::ShardUnavailable);
    let refused = dead_letters_here(&leader, &publish_ctx, DURABLE)
        .await
        .expect_err("listed dead letters without a lease");
    assert_eq!(refused.code(), &felix_wire::ErrorCode::ShardUnavailable);

    lease.renew();
    describe_here(&leader, &publish_ctx, DURABLE)
        .await
        .expect("described on a renewed lease");
    dead_letters_here(&leader, &publish_ctx, DURABLE)
        .await
        .expect("listed on a renewed lease");
}

/// **Group operations on an in-memory stream leave no stream log behind.**
/// Each used to open the shard's log, and a log on disk is how an in-memory
/// stream comes to be served as durable (#3136). They answer as over an
/// empty log instead.
#[tokio::test]
async fn group_operations_on_an_in_memory_stream_open_no_log() {
    let leader = Leader::start().await;
    let publish_ctx = context(&leader);
    let broker = &leader.broker;
    let on_disk = || {
        broker.durable_storage().expect("storage").stream_on_disk(
            TENANT,
            NAMESPACE,
            leader::EPHEMERAL,
            0,
        )
    };
    broker
        .publish(TENANT, NAMESPACE, leader::EPHEMERAL, "kept nowhere".into())
        .await
        .expect("publish");

    let claimed = poll(
        broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        leader::EPHEMERAL,
        0,
        GROUP,
        1,
        Duration::ZERO,
        None,
        None,
        felix_broker::ClaimsSetting::Leader,
    )
    .await
    .expect("poll");
    assert!(
        claimed.is_empty(),
        "an in-memory stream handed out a record"
    );
    assert!(!on_disk(), "a poll opened the log");

    let landed = seek(
        broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        leader::EPHEMERAL,
        0,
        GROUP,
        StartPosition::Latest,
        false,
        felix_broker::ClaimsSetting::Leader,
    )
    .await
    .expect("seek");
    assert_eq!(landed.offset, 0);
    assert!(!on_disk(), "a seek opened the log");

    let (_, tail) = describe_here(&leader, &publish_ctx, leader::EPHEMERAL)
        .await
        .expect("describe");
    assert_eq!(tail, 0);
    dead_letters_here(&leader, &publish_ctx, leader::EPHEMERAL)
        .await
        .expect("dead letters");
    settle(
        broker,
        &publish_ctx,
        None,
        TENANT,
        NAMESPACE,
        leader::EPHEMERAL,
        0,
        GROUP,
        0,
        Settle::Ack,
    )
    .await
    .expect_err("acked a record nobody was handed");
    assert!(
        delete(
            broker,
            &publish_ctx,
            None,
            TENANT,
            NAMESPACE,
            leader::EPHEMERAL,
            0,
            GROUP,
        )
        .await
        .expect("delete"),
        "the seek left no group to delete"
    );
    assert!(!on_disk(), "a group operation opened the log");
}

async fn describe_here(
    leader: &Leader,
    publish_ctx: &PublishContext,
    stream: &str,
) -> Result<(felix_broker::GroupSnapshot, u64), ClientError> {
    describe(
        &leader.broker,
        publish_ctx,
        TENANT,
        NAMESPACE,
        stream,
        0,
        GROUP,
    )
    .await
}

async fn dead_letters_here(
    leader: &Leader,
    publish_ctx: &PublishContext,
    stream: &str,
) -> Result<Vec<u64>, ClientError> {
    dead_letters(
        &leader.broker,
        publish_ctx,
        TENANT,
        NAMESPACE,
        stream,
        0,
        GROUP,
    )
    .await
}

/// **A poll waiting on a Raft shard is woken by a commit, not by its
/// recheck.** The recheck is an hour, so an answer in seconds was a wake-up
/// from the stream's `appended` signal.
#[cfg(feature = "raft")]
#[tokio::test]
async fn a_waiting_raft_poll_is_woken_by_a_commit() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let publish_ctx = build_publish_context(
        Arc::clone(&broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: Arc::new(fixture::engine(&shards)),
            ..ClusterContext::default()
        },
    );
    let waiting = {
        let (broker, publish_ctx) = (Arc::clone(&broker), publish_ctx.clone());
        tokio::spawn(async move {
            poll_rechecking(
                &broker,
                &publish_ctx,
                None,
                "t1",
                "ns",
                "orders",
                0,
                GROUP,
                10,
                Duration::from_secs(60),
                NEVER,
                None,
                None,
                felix_broker::ClaimsSetting::Leader,
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiting.is_finished(), "the poll answered before a publish");

    let at = fixture::write_batch(&shards, &orders, 1, 0, 0, 1, &[b"late"]).await;
    assert_eq!(answered(waiting, "a commit").await, vec![at]);
    EngineShards::shutdown(&*shards).await;
}

/// **On Raft, a settle aimed at one of the group's own entries is refused**
/// (#2784). Group entries take log indices; a poll passes over them, which
/// moves the tracker's high water past them, and they were never handed out.
#[cfg(feature = "raft")]
#[tokio::test]
async fn a_raft_settle_for_a_group_entry_is_refused() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let publish_ctx = build_publish_context(
        Arc::clone(&broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: Arc::new(fixture::engine(&shards)),
            ..ClusterContext::default()
        },
    );
    let poll_here = async |max| {
        poll(
            &broker,
            &publish_ctx,
            None,
            "t1",
            "ns",
            "orders",
            0,
            GROUP,
            max,
            Duration::ZERO,
            None,
            None,
            felix_broker::ClaimsSetting::Leader,
        )
        .await
        .expect("polled")
    };
    let first = fixture::write_batch(&shards, &orders, 1, 0, 0, 1, &[b"first"]).await;
    let claimed = poll_here(1).await;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].offset, first);
    // The poll's own creation and claim entries come right after the record.
    let entry = first + 1;
    // Not yet passed by any poll.
    assert_refused_as_never_handed_out(&broker, &publish_ctx, "t1", "ns", "orders", entry).await;

    let second = fixture::write_batch(&shards, &orders, 2, 0, 0, 1, &[b"second"]).await;
    let claimed = poll_here(10).await;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].offset, second, "the group entries are skipped");
    // Passed by the poll, so below the tracker's high water.
    assert_refused_as_never_handed_out(&broker, &publish_ctx, "t1", "ns", "orders", entry).await;

    // Both records are still the consumer's to finish.
    for offset in [first, second] {
        settle(
            &broker,
            &publish_ctx,
            None,
            "t1",
            "ns",
            "orders",
            0,
            GROUP,
            offset,
            Settle::Ack,
        )
        .await
        .expect("acked a record");
    }
    EngineShards::shutdown(&*shards).await;
}

/// **On Raft, every record of a whole batch can be settled, and the pieces
/// of a cut conditional batch cannot** (#2784). A settle in the middle of a
/// whole conditional batch reads the log from that piece, and the rule must
/// still find the batch whole; a producer batch's later records carry `Piece`
/// marks. The cut batch's pieces are skipped by the poll and never handed out.
#[cfg(feature = "raft")]
#[tokio::test]
async fn a_raft_settle_takes_every_record_of_a_whole_batch() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;
    use felix_storage::log::RecordMark;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let publish_ctx = build_publish_context(
        Arc::clone(&broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: Arc::new(fixture::engine(&shards)),
            ..ClusterContext::default()
        },
    );
    let log = broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle")
        .log()
        .cloned()
        .expect("a durable log");
    let whole = fixture::write_cond(&shards, &orders, 0, 3, &[b"c0", b"c1", b"c2"]).await;
    let produced = fixture::write_batch(&shards, &orders, 5, 0, 0, 3, &[b"p0", b"p1", b"p2"]).await;
    let cut = fixture::write_cond(&shards, &orders, 0, 3, &[b"x0", b"x1"]).await;
    // Anything but the next piece cuts the batch above.
    let after = fixture::write_batch(&shards, &orders, 6, 0, 0, 1, &[b"after"]).await;
    assert_eq!(
        (whole[0] + 3, produced + 3, cut[1] + 1),
        (produced, cut[0], after),
        "the writes are not one run"
    );

    // A poll may stop where its page ends inside a batch; the next one
    // reads on from there.
    let mut claimed = Vec::new();
    while claimed
        .last()
        .is_none_or(|c: &felix_wire::GroupRecord| c.offset < after)
    {
        let more = poll(
            &broker,
            &publish_ctx,
            None,
            "t1",
            "ns",
            "orders",
            0,
            GROUP,
            10,
            Duration::ZERO,
            None,
            None,
            felix_broker::ClaimsSetting::Leader,
        )
        .await
        .expect("polled");
        assert!(!more.is_empty(), "the poll stopped short: {claimed:?}");
        claimed.extend(more);
    }
    let offsets: Vec<u64> = claimed.iter().map(|c| c.offset).collect();
    let mut expected = whole.clone();
    expected.extend([produced, produced + 1, produced + 2, after]);
    assert_eq!(offsets, expected, "the cut pieces are skipped");
    let read = log.read_log_from(produced, usize::MAX).await.expect("read");
    assert!(
        matches!(
            read.records[..3].iter().map(|r| r.mark).collect::<Vec<_>>()[..],
            [
                RecordMark::Opens(_),
                RecordMark::Piece(_),
                RecordMark::Piece(_)
            ]
        ),
        "{:?}",
        read.records
    );

    settle_each_twice(&broker, &publish_ctx, "t1", "ns", "orders", &log, &claimed).await;
    for piece in cut {
        assert!(
            log.holds_no_client_record(piece).await.expect("classified"),
            "cut piece {piece} taken for a record"
        );
        assert_refused_as_never_handed_out(&broker, &publish_ctx, "t1", "ns", "orders", piece)
            .await;
    }
    EngineShards::shutdown(&*shards).await;
}

/// **A Raft group that settled everything reports no lag.** A poll claims
/// past the group's own entries trailing the last record, so its ack moves
/// the cursor above the records' end; the tail is never below the cursor.
#[cfg(feature = "raft")]
#[tokio::test]
async fn a_raft_group_past_its_own_entries_is_not_above_the_tail() {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::broker(root.path()).await;
    let shards = fixture::shards(&broker);
    let orders = fixture::key("orders", 0);
    let assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
    let publish_ctx = build_publish_context(
        Arc::clone(&broker),
        &BrokerConfig::default(),
        ClusterContext {
            engine: Arc::new(fixture::engine(&shards)),
            ..ClusterContext::default()
        },
    );
    fixture::write_batch(&shards, &orders, 1, 0, 0, 1, &[b"first"]).await;
    fixture::write_batch(&shards, &orders, 2, 0, 0, 1, &[b"second"]).await;
    let poll_ack = async |max| {
        let claimed = poll(
            &broker,
            &publish_ctx,
            None,
            "t1",
            "ns",
            "orders",
            0,
            GROUP,
            max,
            Duration::ZERO,
            None,
            None,
            felix_broker::ClaimsSetting::Leader,
        )
        .await
        .expect("polled");
        assert_eq!(claimed.len(), 1);
        settle(
            &broker,
            &publish_ctx,
            None,
            "t1",
            "ns",
            "orders",
            0,
            GROUP,
            claimed[0].offset,
            Settle::Ack,
        )
        .await
        .expect("acked");
    };
    poll_ack(1).await;
    // Claims the second record and the group entries written after it.
    poll_ack(10).await;

    let (snapshot, tail) = describe(&broker, &publish_ctx, "t1", "ns", "orders", 0, GROUP)
        .await
        .expect("described");
    let committed = snapshot.committed.expect("a cursor");
    assert!(committed <= tail, "committed {committed} above tail {tail}");

    // A group placed at latest now stands where describe says it does.
    let late = "late-group";
    let placed = seek(
        &broker,
        &publish_ctx,
        None,
        "t1",
        "ns",
        "orders",
        0,
        late,
        StartPosition::Latest,
        false,
        felix_broker::ClaimsSetting::Leader,
    )
    .await
    .expect("sought");
    let (snapshot, tail) = describe(&broker, &publish_ctx, "t1", "ns", "orders", 0, late)
        .await
        .expect("described");
    assert_eq!(
        snapshot.committed,
        Some(placed.offset),
        "latest vs describe"
    );
    assert_eq!(placed.offset, tail, "latest is the records' end");
    EngineShards::shutdown(&*shards).await;
}

/// **A waiting Raft poll swallows only a leadership move.** Any other failure
/// after the first read reaches the consumer instead of passing as an empty
/// answer.
#[cfg(feature = "raft")]
#[test]
fn a_later_poll_failure_is_swallowed_only_for_a_leadership_move() {
    use felix_broker::{BrokerError, NotReadable};

    use super::raft::{failed, moved};
    let outcome = |first: bool, err: BrokerError| {
        let moved = moved(&err);
        failed(
            first,
            ClientError::from_broker(&err, err.to_string()),
            moved,
        )
    };
    let refused = || BrokerError::StateNotReadable(NotReadable::Refused);
    assert_eq!(outcome(false, refused()).expect("swallowed"), Vec::new());
    assert!(outcome(true, refused()).is_err(), "the first poll is told");
    assert!(outcome(false, BrokerError::StateViewBusy).is_err());
    assert!(
        outcome(
            false,
            BrokerError::ProposalsStalled {
                waited: Duration::ZERO
            }
        )
        .is_err()
    );
}

/// **An ack the broker cannot say committed is retryable**, with the codes a
/// failed read index before it gives: acking again is harmless. Other group
/// writes stay outcome unknown.
#[cfg(feature = "raft")]
#[test]
fn an_unsettled_ack_is_retryable() {
    use felix_broker::BrokerError;
    use felix_wire::{ErrorCode, RetryClass};
    for (timed_out, stalled) in [
        (
            true,
            BrokerError::ProposalsStalled {
                waited: std::time::Duration::ZERO,
            },
        ),
        (
            false,
            BrokerError::StateNotReadable(felix_broker::NotReadable::Refused),
        ),
    ] {
        let unsettled = BrokerError::WriteUnsettled {
            timed_out,
            detail: "cut".into(),
        };
        let raw = ClientError::from_broker(&unsettled, "raw");
        assert_eq!(raw.retry(), RetryClass::OutcomeUnknown);
        let acked = ClientError::from_broker(&super::raft::retryable_unsettled(unsettled), "m");
        assert_eq!(acked.code(), &ErrorCode::ShardUnavailable);
        assert_eq!(acked.retry(), RetryClass::Retry, "timed out: {timed_out}");
        assert_eq!(acked, ClientError::from_broker(&stalled, "m"));
    }
}

/// A shard that does not run Raft has no group table to keep a claims
/// setting in, so a configure is refused as a fatal `invalid_request`
/// rather than answered with a setting nothing keeps.
#[tokio::test]
async fn a_configure_off_raft_is_refused() {
    let leader = Leader::start().await;
    let publish_ctx = context(&leader);
    for stream in [DURABLE, leader::EPHEMERAL] {
        let refused = configure(
            &leader.broker,
            &publish_ctx,
            None,
            TENANT,
            NAMESPACE,
            stream,
            0,
            GROUP,
            felix_broker::ClaimsSetting::Durable,
        )
        .await
        .expect_err("configured a group off Raft");
        assert_eq!(
            refused.code(),
            &felix_wire::ErrorCode::InvalidRequest,
            "{stream}"
        );
        assert_eq!(refused.retry(), felix_wire::RetryClass::Fatal, "{stream}");
    }
}
