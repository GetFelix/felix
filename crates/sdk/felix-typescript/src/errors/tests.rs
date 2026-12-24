use felix_wire::{ErrorCode, RetryClass};

use super::*;

#[test]
fn every_code_maps_to_a_kind_that_matches_its_retry_class() {
    let expected = [
        ("unauthenticated", KIND_AUTH),
        ("forbidden", KIND_AUTH),
        ("not_found", KIND_NOT_FOUND),
        ("invalid_request", KIND_GENERIC),
        ("shard_unavailable", KIND_SHARD_UNAVAILABLE),
        ("not_leader", KIND_SHARD_UNAVAILABLE),
        ("quorum_timeout", KIND_OUTCOME_UNKNOWN),
        ("leadership_lost", KIND_OUTCOME_UNKNOWN),
        ("unacknowledged", KIND_OUTCOME_UNKNOWN),
        ("overloaded", KIND_OVERLOADED),
        ("limit_exceeded", KIND_GENERIC),
        ("draining", KIND_CONNECTION),
        ("internal", KIND_OUTCOME_UNKNOWN),
        ("storage", KIND_OUTCOME_UNKNOWN),
        ("stale_claim", KIND_GENERIC),
        ("stale_width", KIND_GENERIC),
        ("revoked", KIND_AUTH),
        ("feature_not_enabled", KIND_GENERIC),
        ("stream_has_commits", KIND_GENERIC),
        ("below_baseline", KIND_GENERIC),
    ];
    assert_eq!(expected.len(), ErrorCode::ALL.len(), "a code is unmapped");
    for code in ErrorCode::ALL {
        let (_, kind) = expected
            .iter()
            .find(|(name, _)| *name == code.as_str())
            .unwrap_or_else(|| panic!("{code} is not in the table"));
        assert_eq!(
            kind_for_code(code.as_str(), code.default_retry()),
            *kind,
            "{code}"
        );
    }
}

#[test]
fn an_outcome_unknown_retry_class_wins_over_the_code() {
    assert_eq!(
        kind_for_code("overloaded", RetryClass::OutcomeUnknown),
        KIND_OUTCOME_UNKNOWN
    );
    assert_eq!(kind_for_code("internal", RetryClass::Retry), KIND_GENERIC);
    assert_eq!(kind_for_code("brand_new", RetryClass::Retry), KIND_GENERIC);
}

#[test]
fn without_a_code_the_message_decides_and_keeps_the_old_prefix() {
    let cases = [
        // Words that used to mean auth are only words now.
        ("publish failed: forbidden", KIND_GENERIC),
        ("tls: could not load the token file", KIND_GENERIC),
        ("unknown stream t1/default/nope", KIND_NOT_FOUND),
        ("offset trimmed", KIND_CURSOR),
        ("connection lost", KIND_CONNECTION),
        ("something nobody foresaw", KIND_GENERIC),
    ];
    for (message, kind) in cases {
        assert_eq!(
            encode(&anyhow::anyhow!(message)),
            format!("{kind}: {message}")
        );
    }
}

#[test]
fn a_typed_refusal_carries_its_code_on_a_line_of_its_own() {
    let err = anyhow::Error::new(felix_client::NotLeaderError {
        node_id: "broker-2".to_string(),
        addr: None,
        generation: 3,
    })
    .context("publish failed: with a colon: and a\nnewline");
    let encoded = encode(&err);
    let (head, text) = encoded.split_once('\n').expect("a header line");
    assert_eq!(
        head,
        r#"FELIX_SHARD_UNAVAILABLE {"code":"not_leader","retry":"redirect"}"#
    );
    assert!(text.starts_with("publish failed: with a colon: and a\nnewline"));
}

#[test]
fn a_publish_whose_ack_was_lost_is_outcome_unknown() {
    let err = anyhow::Error::new(felix_client::AckLost {
        reason: "connection lost".to_string(),
    })
    .context("publish to orders");
    assert!(encode(&err).starts_with(&format!("{KIND_OUTCOME_UNKNOWN}{KIND_SEPARATOR}")));
}

#[test]
fn a_lost_subscription_is_a_connection_error() {
    let err = anyhow::Error::new(felix_client::SubscriptionLost {
        reason: "reset by peer".to_string(),
    })
    .context("resubscribe to shard 0 of orders");
    assert!(encode(&err).starts_with(&format!("{KIND_CONNECTION}{KIND_SEPARATOR}")));
}

#[test]
fn a_commit_refusal_carries_its_fields() {
    let split = encode(&anyhow::Error::new(CommitError::NotOnOwningShard {
        index: 1,
        stream: "inventory".to_string(),
        owner: "orders".to_string(),
    }));
    assert!(
        split.starts_with(
            r#"FELIX_NOT_ON_OWNING_SHARD {"index":1,"owner":"orders","stream":"inventory"}"#
        ),
        "{split}"
    );
    let count = encode(&anyhow::Error::new(CommitError::EventCount(2)));
    assert!(
        count.starts_with(r#"FELIX_EVENT_COUNT {"count":2}"#),
        "{count}"
    );
}

/// An auth error is recognised by its type, so a message that says nothing
/// about tokens or permissions still classes as auth.
#[test]
fn a_typed_auth_error_is_auth_whatever_it_says() {
    for err in [
        felix_client::AuthError {
            kind: felix_client::AuthErrorKind::Refused,
            message: "quota of 3".to_string(),
        },
        felix_client::AuthError {
            kind: felix_client::AuthErrorKind::Token,
            message: "idp returned 503".to_string(),
        },
    ] {
        let message = err.to_string();
        let encoded = encode(&anyhow::Error::new(err).context("open stream"));
        assert!(
            encoded.starts_with(&format!("{KIND_AUTH}{KIND_SEPARATOR}")),
            "{encoded}"
        );
        assert!(encoded.contains(&message), "{encoded}");
    }
}

/// A refusal the broker sent is found through the context an error picks up
/// on the way out, and its reason and fields survive for `errors.js`.
#[test]
fn a_publish_refusal_carries_its_reason() {
    let refused = |reason| {
        encode(
            &anyhow::Error::new(PublishRefused {
                reason,
                message: "no".to_string(),
            })
            .context("publish to orders"),
        )
    };
    let gap = refused(PublishRefusalReason::SequenceGap { expected: 4 });
    assert!(
        gap.starts_with(r#"FELIX_PUBLISH_REFUSED {"expected":"4","reason":"sequence_gap"}"#),
        "{gap}"
    );
    let tail = refused(PublishRefusalReason::OffsetMismatch { tail: u64::MAX });
    assert!(tail.contains(r#""tail":"18446744073709551615""#), "{tail}");
    let moved = refused(PublishRefusalReason::NotLeader {
        node_id: "n2".to_string(),
        addr: Some("10.0.0.2:5000".to_string()),
    });
    assert!(moved.contains(r#""node_id":"n2""#), "{moved}");
    for reason in [
        PublishRefusalReason::UnknownProducer,
        PublishRefusalReason::SequenceExpired,
        PublishRefusalReason::SequenceReused,
    ] {
        assert!(refused(reason).starts_with("FELIX_PUBLISH_REFUSED {"));
    }
}

#[test]
fn a_cursor_error_carries_where_to_resume() {
    let err = anyhow::Error::new(felix_client::SubscribeCursorError {
        reason: felix_wire::CursorErrorReason::TooOld,
        requested: 3,
        available: u64::MAX,
        trim_headers: Some(bytes::Bytes::from_static(b"who")),
    })
    .context("subscribe to orders");
    let encoded = encode(&err);
    assert!(
        encoded.starts_with(
            r#"FELIX_CURSOR {"available":"18446744073709551615","reason":"too_old","requested":"3","trim_headers":"77686f"}"#
        ),
        "{encoded}"
    );
    assert!(encoded.contains("\nsubscribe to orders"), "{encoded}");
}

#[test]
fn a_refused_header_is_an_invalid_argument() {
    let err = anyhow::Error::new(felix_client::RecordHeadersError::EmptyName);
    assert!(encode(&err).starts_with(KIND_INVALID));
}

/// A refusal for want of storage applied nothing, so it is never
/// `FELIX_OUTCOME_UNKNOWN`, and it keeps the reason and wait a caller acts on.
#[test]
fn a_storage_refusal_keeps_its_reason_and_wait() {
    use felix_wire::ErrorDetail;
    for (code, reason, kind) in [
        (ErrorCode::LimitExceeded, "storage_quota", KIND_GENERIC),
        (
            ErrorCode::LimitExceeded,
            "namespace_storage_quota",
            KIND_GENERIC,
        ),
        (ErrorCode::Overloaded, "disk_low", KIND_OVERLOADED),
    ] {
        let mut refusal =
            felix_client::BrokerError::new(code.clone(), RetryClass::RetryAfter, "refused");
        refusal.detail = Some(ErrorDetail {
            reason: Some(reason.to_string()),
            retry_after_ms: Some(30_000),
            ..ErrorDetail::default()
        });
        let encoded = encode(&anyhow::Error::new(refusal).context("publish to orders"));
        let (head, _) = encoded.split_once('\n').expect("a header line");
        let (name, meta) = head.split_once(' ').expect("fields");
        assert_eq!(name, kind, "{reason}");
        let meta: serde_json::Value = serde_json::from_str(meta).expect("json");
        assert_eq!(
            meta,
            serde_json::json!({
                "code": code.as_str(),
                "retry": "retry_after",
                "detail": {"reason": reason, "retry_after_ms": 30_000},
            })
        );
    }
}
