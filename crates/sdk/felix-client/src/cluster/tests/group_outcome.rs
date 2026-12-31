//! What failed consumer-group operations and `trim_before` say about whether
//! they were applied.

use std::time::Duration;

use anyhow::Result;
use felix_wire::{ErrorCode, GroupClaims, GroupRecord, Message, RetryClass, StartPosition};

use super::connections::{default_config, policy};
use super::stub_broker::StubBroker;
use crate::cluster::Client;
use crate::{AckLost, outcome_unknown};

async fn answering(answer: Message) -> Result<(StubBroker, Client)> {
    let (broker, cert) = StubBroker::start(move |_| answer.clone())?;
    let client =
        Client::connect_with_policy(&[broker.addr], "localhost", default_config(cert)?, policy())
            .await?;
    Ok((broker, client))
}

fn coded(code: ErrorCode, retry: RetryClass) -> Message {
    Message::Error {
        message: "no".into(),
        retry: Some(retry),
        code: Some(code),
        detail: None,
    }
}

fn sample_record() -> GroupRecord {
    GroupRecord {
        offset: 5,
        attempts: 1,
        skipped_before: 0,
        skipped_reason: None,
        payload: b"job".to_vec().into(),
        publisher: None,
        timestamp_micros: None,
        term: None,
    }
}

/// Every single-shard group write and `trim_before` reports `AckLost`
/// (`outcome_unknown`) when the stream drops after sending, and is sent once
/// without retrying.
#[tokio::test]
#[serial_test::serial]
async fn a_lost_group_write_or_trim_is_unknown_and_sent_once() -> Result<()> {
    let (broker, client) = answering(Message::Ok).await?;
    broker.honour_head_trim();
    broker.leave_group_unanswered();
    let (t, n, s, g) = ("t1", "default", "orders", "workers");
    let rec = sample_record();
    let cases: Vec<(&str, anyhow::Error)> = vec![
        (
            "group_ack",
            client
                .group_ack(t, n, s, 0, g, rec.offset)
                .await
                .unwrap_err(),
        ),
        (
            "group_ack_record",
            client
                .group_ack_record(t, n, s, 0, g, &rec)
                .await
                .unwrap_err(),
        ),
        (
            "group_nack",
            client.group_nack(t, n, s, 0, g, &rec).await.unwrap_err(),
        ),
        (
            "group_nack_after",
            client
                .group_nack_after(t, n, s, 0, g, &rec, Duration::from_secs(5))
                .await
                .unwrap_err(),
        ),
        (
            "group_dead_letter",
            client
                .group_dead_letter(t, n, s, 0, g, rec.offset)
                .await
                .unwrap_err(),
        ),
        (
            "group_extend",
            client
                .group_extend(t, n, s, 0, g, &rec, Duration::from_secs(10))
                .await
                .unwrap_err(),
        ),
        (
            "group_discard",
            client
                .group_discard(t, n, s, 0, g, rec.offset)
                .await
                .unwrap_err(),
        ),
        (
            "group_redrive",
            client
                .group_redrive(t, n, s, 0, g, rec.offset)
                .await
                .unwrap_err(),
        ),
        (
            "group_seek",
            client
                .group_seek(t, n, s, 0, g, StartPosition::Earliest)
                .await
                .unwrap_err(),
        ),
        (
            "group_create",
            client
                .group_create(t, n, s, 0, g, StartPosition::Latest)
                .await
                .unwrap_err(),
        ),
        (
            "group_delete",
            client.group_delete(t, n, s, 0, g).await.unwrap_err(),
        ),
        (
            "group_configure",
            client
                .group_configure(t, n, s, 0, g, GroupClaims::Durable)
                .await
                .unwrap_err(),
        ),
        (
            "trim_before",
            client
                .trim_before(t, n, s, 0, 5, 10, None)
                .await
                .unwrap_err(),
        ),
    ];
    let expected = cases.len();
    for (name, err) in cases {
        assert!(
            err.chain().any(|e| e.is::<AckLost>()),
            "{name} missing AckLost: {err:#}"
        );
        assert!(outcome_unknown(&err), "{name} not outcome_unknown: {err:#}");
    }
    assert_eq!(broker.group_requests(), expected);
    Ok(())
}

/// `ShardedGroup` writes and stream-wide group admin calls preserve
/// `outcome_unknown` when a shard drops the stream.
#[tokio::test]
#[serial_test::serial]
async fn sharded_and_stream_group_writes_preserve_outcome_unknown() -> Result<()> {
    let (broker, client) = answering(Message::Ok).await?;
    let client = std::sync::Arc::new(client);
    let (t, n, s, g) = ("t1", "default", "orders", "workers");
    let sharded = client.group_sharded(t, n, s, g).await?;
    let srec = crate::ShardedGroupRecord {
        shard: 0,
        record: sample_record(),
    };
    broker.leave_group_unanswered();
    let cases: Vec<(&str, anyhow::Error)> = vec![
        ("sharded.ack", sharded.ack(&srec).await.unwrap_err()),
        ("sharded.nack", sharded.nack(&srec).await.unwrap_err()),
        (
            "sharded.extend",
            sharded
                .extend(&srec, Duration::from_secs(5))
                .await
                .unwrap_err(),
        ),
        (
            "sharded.dead_letter",
            sharded.dead_letter(&srec).await.unwrap_err(),
        ),
        (
            "group_create_stream",
            client
                .group_create_stream(t, n, s, g, StartPosition::Earliest)
                .await
                .unwrap_err(),
        ),
        (
            "group_seek_stream",
            client
                .group_seek_stream(t, n, s, g, StartPosition::Latest)
                .await
                .unwrap_err(),
        ),
        (
            "group_delete_stream",
            client.group_delete_stream(t, n, s, g).await.unwrap_err(),
        ),
        (
            "group_configure_stream",
            client
                .group_configure_stream(t, n, s, g, GroupClaims::Durable)
                .await
                .unwrap_err(),
        ),
    ];
    let expected = cases.len();
    for (name, err) in cases {
        assert!(outcome_unknown(&err), "{name}: {err:#}");
    }
    assert_eq!(broker.group_requests(), expected);
    Ok(())
}

/// `QuorumTimeout`, uncoded errors, uncoded `PublishError`, and unexpected
/// responses leave group writes and `trim_before` in doubt. Coded pre-apply
/// refusals do not.
#[tokio::test]
#[serial_test::serial]
async fn group_and_trim_errors_classify_by_code_and_answer() -> Result<()> {
    let (t, n, s, g) = ("t1", "default", "orders", "workers");
    let rec = sample_record();

    type StrayReply = Box<dyn Fn(u64) -> Message + Send + Sync>;
    let stray_fn: Vec<(&str, StrayReply)> = vec![
        (
            "quorum_timeout",
            Box::new(|_| coded(ErrorCode::QuorumTimeout, RetryClass::OutcomeUnknown)),
        ),
        (
            "uncoded_error",
            Box::new(|_| Message::Error {
                message: "boom".into(),
                retry: None,
                code: None,
                detail: None,
            }),
        ),
        (
            "stray_answer",
            Box::new(|request_id| Message::OffsetValue {
                offset: None,
                request_id,
            }),
        ),
    ];
    for (label, make_answer) in stray_fn {
        let (broker, cert) = StubBroker::start(make_answer)?;
        let client = Client::connect_with_policy(
            &[broker.addr],
            "localhost",
            default_config(cert)?,
            policy(),
        )
        .await?;
        broker.honour_head_trim();
        let err = client
            .group_ack_record(t, n, s, 0, g, &rec)
            .await
            .unwrap_err();
        assert!(outcome_unknown(&err), "group_ack_record {label}: {err:#}");
        let err = client
            .group_extend(t, n, s, 0, g, &rec, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(outcome_unknown(&err), "group_extend {label}: {err:#}");
        let err = client.group_delete(t, n, s, 0, g).await.unwrap_err();
        assert!(outcome_unknown(&err), "group_delete {label}: {err:#}");
        let err = client
            .group_configure(t, n, s, 0, g, GroupClaims::Durable)
            .await
            .unwrap_err();
        assert!(outcome_unknown(&err), "group_configure {label}: {err:#}");
        let err = client
            .group_seek(t, n, s, 0, g, StartPosition::Earliest)
            .await
            .unwrap_err();
        assert!(outcome_unknown(&err), "group_seek {label}: {err:#}");
        let err = client
            .group_discard(t, n, s, 0, g, rec.offset)
            .await
            .unwrap_err();
        assert!(outcome_unknown(&err), "group_discard {label}: {err:#}");
        let err = client
            .trim_before(t, n, s, 0, 5, 10, None)
            .await
            .unwrap_err();
        assert!(outcome_unknown(&err), "trim_before {label}: {err:#}");
    }

    // Uncoded PublishError specifically for trim_before.
    let (broker, cert) = StubBroker::start(|request_id| Message::PublishError {
        request_id,
        message: "boom".into(),
        code: None,
        retry: None,
        detail: None,
    })?;
    let client =
        Client::connect_with_policy(&[broker.addr], "localhost", default_config(cert)?, policy())
            .await?;
    broker.honour_head_trim();
    let err = client
        .trim_before(t, n, s, 0, 5, 10, None)
        .await
        .unwrap_err();
    assert!(
        outcome_unknown(&err),
        "trim_before uncoded_publish: {err:#}"
    );

    // Coded pre-apply refusals are never outcome_unknown.
    for code in [ErrorCode::Forbidden, ErrorCode::StaleClaim] {
        let (broker, client) = answering(coded(code.clone(), code.default_retry())).await?;
        broker.honour_head_trim();
        let err = client
            .group_ack_record(t, n, s, 0, g, &rec)
            .await
            .unwrap_err();
        assert!(!outcome_unknown(&err), "group_ack_record {code:?}: {err:#}");
        let err = client
            .trim_before(t, n, s, 0, 5, 10, None)
            .await
            .unwrap_err();
        assert!(!outcome_unknown(&err), "trim_before {code:?}: {err:#}");
    }
    Ok(())
}

/// `group_poll`, `ShardedGroup::poll`, `group_describe`, and
/// `group_dead_letters` stay plain errors when the stream drops.
#[tokio::test]
#[serial_test::serial]
async fn lost_group_poll_and_reads_are_not_outcome_unknown() -> Result<()> {
    let (broker, client) = answering(Message::Ok).await?;
    let client = std::sync::Arc::new(client);
    let (t, n, s, g) = ("t1", "default", "orders", "workers");
    let sharded = client.group_sharded(t, n, s, g).await?;
    broker.leave_group_unanswered();
    for (name, err) in [
        (
            "group_poll",
            client.group_poll(t, n, s, 0, g, 1).await.unwrap_err(),
        ),
        ("sharded.poll", sharded.poll(1).await.unwrap_err()),
        (
            "group_describe",
            client.group_describe(t, n, s, 0, g).await.unwrap_err(),
        ),
        (
            "group_dead_letters",
            client.group_dead_letters(t, n, s, 0, g).await.unwrap_err(),
        ),
    ] {
        assert!(!outcome_unknown(&err), "{name}: {err:#}");
    }
    Ok(())
}
