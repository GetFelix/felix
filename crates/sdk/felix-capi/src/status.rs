//! Status codes, and which one an error from the Rust client becomes.
//!
//! An `int32_t` with named constants rather than a C enum: the width is then
//! fixed for every compiler and for cgo and P/Invoke, and a code added later
//! cannot be undefined behaviour in a caller that passes one back.
//!
//! The error classes follow the Python and Node bindings, split by what the
//! caller does next: retry, give up, or resend only if idempotent.

use felix_client::{
    AckLost, AuthError, BrokerError, CommitError, NotLeaderError, RecordHeadersError, RetryClass,
    SubscribeCursorError, SubscriptionDropped, SubscriptionLagged, SubscriptionLost,
};

/// The result of every fallible call. `FELIX_STATUS_OK` is zero; every other
/// value says why the call did not do what it was asked.
pub type FelixStatus = i32;

/// The call did what it was asked.
pub const FELIX_STATUS_OK: FelixStatus = 0;
/// A bounded wait ended with nothing to return. The handle is still usable.
pub const FELIX_STATUS_TIMEOUT: FelixStatus = 1;
/// The broker ended the subscription. No more events will arrive on it.
pub const FELIX_STATUS_CLOSED: FelixStatus = 2;
/// The call was cancelled, through its token or by freeing its handle, and
/// left nothing behind: a connection or subscription made as it was
/// cancelled is closed. A publish cancelled after it may have been sent
/// reports `FELIX_STATUS_OUTCOME_UNKNOWN` instead.
pub const FELIX_STATUS_CANCELLED: FelixStatus = 3;
/// A required pointer was null, a string was not UTF-8, or a value was out
/// of range. Nothing was sent.
pub const FELIX_STATUS_INVALID_ARGUMENT: FelixStatus = 10;
/// The library panicked. The call did not complete; the handle may still be
/// usable, but the failure is a bug worth reporting.
pub const FELIX_STATUS_PANIC: FelixStatus = 11;
/// A failure with no more specific class.
pub const FELIX_STATUS_ERROR: FelixStatus = 20;
/// The broker could not be reached, its name did not resolve, the connection
/// was lost mid-call, or the broker is shutting down. Worth retrying.
pub const FELIX_STATUS_CONNECTION: FelixStatus = 21;
/// The token was rejected or lacks the permission the call needs. Retrying
/// will not help.
pub const FELIX_STATUS_AUTH: FelixStatus = 22;
/// The tenant, namespace, stream or cache does not exist.
pub const FELIX_STATUS_NOT_FOUND: FelixStatus = 23;
/// The requested start offset is no longer retained.
pub const FELIX_STATUS_CURSOR: FelixStatus = 24;
/// No broker can serve the shard right now, usually while it moves. Nothing
/// was applied; retrying is safe.
pub const FELIX_STATUS_SHARD_UNAVAILABLE: FelixStatus = 25;
/// The broker is shedding load. Nothing was applied; retry after a pause.
pub const FELIX_STATUS_OVERLOADED: FelixStatus = 26;
/// The write may or may not have been applied. Resend only if it is
/// idempotent.
pub const FELIX_STATUS_OUTCOME_UNKNOWN: FelixStatus = 27;
/// The broker does not advertise record headers, so the call was not sent;
/// retrying the same call will not help. Other missing broker features are
/// still reported as `FELIX_STATUS_ERROR`.
pub const FELIX_STATUS_UNSUPPORTED: FelixStatus = 28;
/// The subscription fell behind and records of a durable stream were dropped.
/// `felix_last_lag_error` gives the first dropped offset. Only a range reports
/// it: other subscriptions resume by themselves. The subscription is over.
pub const FELIX_STATUS_LAGGED: FelixStatus = 29;
/// The subscription fell behind and records of an in-memory stream were
/// dropped. They cannot be read again, so state built from the stream is
/// incomplete. The subscription is over; subscribe again for what comes next.
pub const FELIX_STATUS_DROPPED: FelixStatus = 30;

/// The status for an error from the Rust client.
///
/// A broker's error code wins over the message. Without one the message is
/// read, conservatively: a wrong class is worse than the general one.
pub(crate) fn classify(err: &anyhow::Error) -> FelixStatus {
    if let Some(broker) = err.chain().find_map(|e| e.downcast_ref::<BrokerError>()) {
        return status_for_code(broker.code.as_str(), broker.retry);
    }
    if let Some(refusal) = err.chain().find_map(|e| e.downcast_ref::<CommitError>()) {
        return match refusal {
            // The call checks these before it starts; one that gets here is
            // still the caller's argument.
            CommitError::NotOnOwningShard { .. } | CommitError::EventCount(_) => {
                FELIX_STATUS_INVALID_ARGUMENT
            }
        };
    }
    if let Some(refusal) = err
        .chain()
        .find_map(|e| e.downcast_ref::<RecordHeadersError>())
    {
        return match refusal {
            RecordHeadersError::Unsupported => FELIX_STATUS_UNSUPPORTED,
            RecordHeadersError::EmptyName | RecordHeadersError::ReservedName { .. } => {
                FELIX_STATUS_INVALID_ARGUMENT
            }
        };
    }
    // A redirect the client could not follow says what `not_leader` says.
    if err.chain().any(|e| e.is::<NotLeaderError>()) {
        return FELIX_STATUS_SHARD_UNAVAILABLE;
    }
    if err.chain().any(|e| e.is::<SubscribeCursorError>()) {
        return FELIX_STATUS_CURSOR;
    }
    // Written, but the connection failed before the ack came back.
    if err.chain().any(|e| e.is::<AckLost>()) {
        return FELIX_STATUS_OUTCOME_UNKNOWN;
    }
    if err.chain().any(|e| e.is::<SubscriptionLagged>()) {
        return FELIX_STATUS_LAGGED;
    }
    if err.chain().any(|e| e.is::<SubscriptionDropped>()) {
        return FELIX_STATUS_DROPPED;
    }
    if err.chain().any(|e| e.is::<SubscriptionLost>()) {
        return FELIX_STATUS_CONNECTION;
    }
    // Typed, not read from the message: a TLS or config error that mentions a
    // token is not an auth failure, and a provider's own words may say nothing
    // about one.
    if err.is::<AuthError>() {
        return FELIX_STATUS_AUTH;
    }
    status_from_text(&format!("{err:#}").to_ascii_lowercase())
}

/// The status for a broker error code. `outcome_unknown` wins over the code,
/// because "this may have been written" decides what the caller does next.
pub(crate) fn status_for_code(code: &str, retry: RetryClass) -> FelixStatus {
    if retry == RetryClass::OutcomeUnknown {
        return FELIX_STATUS_OUTCOME_UNKNOWN;
    }
    match code {
        "unauthenticated" | "forbidden" | "revoked" => FELIX_STATUS_AUTH,
        "not_found" => FELIX_STATUS_NOT_FOUND,
        "shard_unavailable" | "not_leader" => FELIX_STATUS_SHARD_UNAVAILABLE,
        "overloaded" => FELIX_STATUS_OVERLOADED,
        "draining" => FELIX_STATUS_CONNECTION,
        _ => FELIX_STATUS_ERROR,
    }
}

/// The fallback for an error without a code, matching the other bindings.
fn status_from_text(lower: &str) -> FelixStatus {
    let any = |needles: &[&str]| needles.iter().any(|needle| lower.contains(needle));
    if any(&["unauthorized", "permission"]) {
        FELIX_STATUS_AUTH
    } else if any(&[
        "unknown tenant",
        "unknown stream",
        "unknown cache",
        "not found",
    ]) {
        FELIX_STATUS_NOT_FOUND
    } else if any(&["cursor", "trimmed", "too old"]) {
        FELIX_STATUS_CURSOR
    } else if any(&["connect", "timed out", "timeout", "no broker", "not leader"]) {
        FELIX_STATUS_CONNECTION
    } else {
        FELIX_STATUS_ERROR
    }
}

#[cfg(test)]
mod tests;
