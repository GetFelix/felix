use felix_wire::{CursorErrorReason, ErrorCode};

use super::*;
use crate::{BrokerError, SubscribeCursorError};

fn moving() -> anyhow::Error {
    BrokerError::new(ErrorCode::ShardUnavailable, RetryClass::Retry, "moving").into()
}

#[test]
fn a_failed_open_keeps_the_error_that_trying_again_cannot_mend() {
    let trimmed = SubscribeCursorError {
        reason: CursorErrorReason::TooOld,
        requested: 1,
        available: 5,
        trim_headers: None,
    };
    let err = open_failed(
        "could not open".to_string(),
        vec![(Some(0), moving()), (Some(2), trimmed.into())],
    );
    assert!(err.is::<SubscribeCursorError>(), "{err:#}");
    assert_eq!(
        err.downcast_ref::<FailedShard>(),
        Some(&FailedShard { shard: 2 })
    );
    let text = format!("{err:#}");
    assert!(
        text.contains("shard 0: ") && text.contains("moving"),
        "{text}"
    );
    assert!(text.contains("shard 2: "), "{text}");

    let forbidden = BrokerError::new(ErrorCode::Forbidden, RetryClass::Fatal, "no");
    let err = open_failed(
        "could not open".to_string(),
        vec![(Some(0), moving()), (Some(1), forbidden.into())],
    );
    let broker = err.downcast_ref::<BrokerError>().expect("a broker error");
    assert_eq!(broker.code, ErrorCode::Forbidden);
}

#[test]
fn a_transient_failure_to_open_keeps_its_class() {
    let err = open_failed("could not open".to_string(), vec![(Some(0), moving())]);
    let broker = err.downcast_ref::<BrokerError>().expect("a broker error");
    assert_eq!(broker.retry, RetryClass::Retry);
}
