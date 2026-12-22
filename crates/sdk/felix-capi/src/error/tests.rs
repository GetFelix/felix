use felix_client::BrokerError;
use felix_wire::{ErrorCode, ErrorDetail};

use super::*;
use crate::boundary::{Failure, guard};

fn last() -> Option<FelixBrokerError> {
    let mut out = std::mem::MaybeUninit::<FelixBrokerError>::uninit();
    // SAFETY: `out` is writable, and read only when it was written.
    unsafe { felix_last_broker_error(out.as_mut_ptr()).then(|| out.assume_init()) }
}

#[test]
fn a_limit_and_its_reason_reach_the_caller_until_the_next_call() {
    let mut refusal = BrokerError::new(ErrorCode::LimitExceeded, RetryClass::Fatal, "too big");
    refusal.detail = Some(ErrorDetail {
        reason: Some("frame_too_large".into()),
        limit_bytes: Some(1024),
        ..ErrorDetail::default()
    });
    let _ = guard(|| {
        Err(Failure::from(
            anyhow::Error::new(refusal).context("publish"),
        ))
    });
    let out = last().expect("a broker refused it");
    // SAFETY: valid until the next call on this thread.
    let (code, reason) = unsafe {
        (
            std::ffi::CStr::from_ptr(out.code),
            std::ffi::CStr::from_ptr(out.reason),
        )
    };
    assert_eq!(code, c"limit_exceeded");
    assert_eq!(reason, c"frame_too_large");
    assert!(out.has_limit && out.limit_bytes == 1024);
    assert!(!out.has_retry_after);
    assert_eq!(out.retry, FELIX_RETRY_FATAL);

    let _ = guard(|| Err(Failure::invalid("no broker in this")));
    assert!(last().is_none());
}

#[test]
fn null_outputs_are_refused() {
    // SAFETY: null is the case under test.
    unsafe {
        assert!(!felix_last_broker_error(ptr::null_mut()));
        assert!(!felix_last_lag_error(ptr::null_mut()));
    }
}
