//! The last error, per thread.
//!
//! Thread-local so two threads failing at once each read their own message,
//! and so reading it takes no lock.

use std::cell::RefCell;
use std::ffi::{CString, c_char};
use std::ptr;

use felix_client::{
    BrokerError, CursorErrorReason, FailedShard, RetryClass, SubscribeCursorError,
    SubscriptionLagged,
};

use crate::status::{FELIX_STATUS_CURSOR, FELIX_STATUS_LAGGED, FelixStatus};

/// The offset was discarded by retention or a head trim.
pub const FELIX_CURSOR_TOO_OLD: u32 = 0;
/// The offset is past the end of the stream.
pub const FELIX_CURSOR_IN_FUTURE: u32 = 1;

/// Why a subscription start was refused, for the thread that sees
/// `FELIX_STATUS_CURSOR`. See `felix_last_cursor_error`.
#[repr(C)]
pub struct FelixCursorError {
    /// `FELIX_CURSOR_TOO_OLD` or `FELIX_CURSOR_IN_FUTURE`.
    pub reason: u32,
    /// The offset that was asked for.
    pub requested: u64,
    /// The nearest offset that would have worked: the oldest retained for
    /// `FELIX_CURSOR_TOO_OLD`, the tail for `FELIX_CURSOR_IN_FUTURE`.
    pub available: u64,
    /// Whether the floor is a head trim's, so `trim_headers` is meaningful. A
    /// trim written with no headers has this set and a zero length.
    pub has_trim_headers: bool,
    /// The headers the head trim was written with, `trim_headers_len` bytes.
    /// Null when `has_trim_headers` is false. Owned by the library, valid as
    /// long as the message from `felix_last_error_message` is: until the next
    /// Felix call on the thread, or until the callback returns.
    pub trim_headers: *const u8,
    pub trim_headers_len: usize,
}

/// What a caller may do after a broker's refusal.
pub type FelixRetry = u32;

/// Nothing was applied; sending the request again is safe.
pub const FELIX_RETRY_NOW: FelixRetry = 1;
/// Nothing was applied; wait before sending again, for `retry_after_ms` when
/// the broker gave one.
pub const FELIX_RETRY_AFTER: FelixRetry = 2;
/// Nothing was applied; another broker has to take the request. The client
/// follows these itself, so one seen here is one it could not follow. Safe to
/// send again.
pub const FELIX_RETRY_REDIRECT: FelixRetry = 3;
/// It may have been applied. Send it again only if it is idempotent.
pub const FELIX_RETRY_OUTCOME_UNKNOWN: FelixRetry = 4;
/// Sending it again will fail the same way.
pub const FELIX_RETRY_FATAL: FelixRetry = 5;

/// The broker's own account of a refusal. See `felix_last_broker_error`.
#[repr(C)]
pub struct FelixBrokerError {
    /// The broker's error code, such as `"invalid_request"` or
    /// `"limit_exceeded"`. Never null. A newer broker can send one this
    /// library does not know; `retry` still says what to do.
    pub code: *const c_char,
    /// What the caller may do, a `FELIX_RETRY_*` value.
    pub retry: FelixRetry,
    /// Whether the broker suggested a wait, so `retry_after_ms` is meaningful.
    pub has_retry_after: bool,
    /// How long the broker suggests waiting before sending again.
    pub retry_after_ms: u64,
    /// More about the code, such as why a shard is unavailable
    /// (`"not_ready"`). Null when the broker gave none.
    pub reason: *const c_char,
    /// Whether the broker named a limit, so `limit_bytes` is meaningful.
    pub has_limit: bool,
    /// The limit the request exceeded, in bytes.
    pub limit_bytes: u64,
}

/// Why a shard of a sharded subscription was lost, and what that skips. See
/// `felix_last_shard_loss`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FelixShardLoss {
    /// What a failed call with the same cause would report, such as
    /// `FELIX_STATUS_CONNECTION`. Never `FELIX_STATUS_OK`.
    pub status: FelixStatus,
    /// Whether records are missed for good. When false the shard resumes where
    /// it stopped.
    pub missed: bool,
    /// Whether the missed offsets are known, so `first` and `end` are
    /// meaningful. They are not on an in-memory stream, which misses what is
    /// published until the shard recovers.
    pub has_range: bool,
    /// The first missed offset.
    pub first: u64,
    /// The offset after the last missed one, where the shard goes on.
    pub end: u64,
}

/// A broker's refusal, held until the thread's next Felix call.
#[derive(Debug, Clone)]
pub(crate) struct BrokerDetail {
    code: CString,
    retry: FelixRetry,
    retry_after_ms: Option<u64>,
    reason: Option<CString>,
    limit_bytes: Option<u64>,
}

impl BrokerDetail {
    /// Borrows the strings, so it is valid as long as `self` is.
    fn view(&self) -> FelixBrokerError {
        FelixBrokerError {
            code: self.code.as_ptr(),
            retry: self.retry,
            has_retry_after: self.retry_after_ms.is_some(),
            retry_after_ms: self.retry_after_ms.unwrap_or(0),
            reason: self.reason.as_ref().map_or(ptr::null(), |r| r.as_ptr()),
            has_limit: self.limit_bytes.is_some(),
            limit_bytes: self.limit_bytes.unwrap_or(0),
        }
    }
}

impl From<&BrokerError> for BrokerDetail {
    fn from(err: &BrokerError) -> Self {
        let detail = err.detail.as_ref();
        Self {
            code: c_string(err.code.as_str()),
            retry: match err.retry {
                RetryClass::Retry => FELIX_RETRY_NOW,
                RetryClass::RetryAfter => FELIX_RETRY_AFTER,
                RetryClass::Redirect => FELIX_RETRY_REDIRECT,
                RetryClass::OutcomeUnknown => FELIX_RETRY_OUTCOME_UNKNOWN,
                RetryClass::Fatal => FELIX_RETRY_FATAL,
            },
            retry_after_ms: detail.and_then(|detail| detail.retry_after_ms),
            reason: err.reason().map(c_string),
            limit_bytes: err.limit_bytes(),
        }
    }
}

/// The facts behind a failure that a status and a message cannot carry.
#[derive(Debug, Clone, Default)]
pub(crate) struct Details {
    /// Boxed, as those below are, to keep `Failure`, which every call returns,
    /// small.
    pub(crate) cursor: Option<Box<CursorDetail>>,
    pub(crate) broker: Option<Box<BrokerDetail>>,
    /// The first dropped offset, for `FELIX_STATUS_LAGGED`.
    pub(crate) resume_from: Option<u64>,
    /// For a `FELIX_SHARD_LOST` item. Boxed as `broker` is.
    pub(crate) loss: Option<Box<FelixShardLoss>>,
    /// For a batch. Boxed as `broker` is.
    pub(crate) records: Option<Box<RecordRefusals>>,
    /// See `felix_last_write_was_cancelled`.
    pub(crate) write_cancelled: bool,
    /// See `felix_last_error_shard`.
    pub(crate) failed_shard: Option<u32>,
}

/// What the broker said of the records at each set of positions, which ascend.
#[derive(Debug, Clone)]
pub(crate) struct RecordRefusals(pub(crate) Vec<(Vec<usize>, BrokerDetail)>);

impl RecordRefusals {
    fn of(&self, record: usize) -> Option<&BrokerDetail> {
        let (_, broker) = self
            .0
            .iter()
            .find(|(records, _)| records.binary_search(&record).is_ok())?;
        Some(broker)
    }
}

impl Details {
    /// What `err` carries. The cursor and the resume offset go with their own
    /// `status` only: a coded broker error wins over one elsewhere in the
    /// chain, as it does for the status.
    pub(crate) fn of(err: &anyhow::Error, status: FelixStatus) -> Self {
        Self {
            cursor: (status == FELIX_STATUS_CURSOR)
                .then(|| find::<SubscribeCursorError>(err).map(|cursor| Box::new(cursor.into())))
                .flatten(),
            broker: find::<BrokerError>(err).map(|broker| Box::new(broker.into())),
            resume_from: (status == FELIX_STATUS_LAGGED)
                .then(|| find::<SubscriptionLagged>(err).map(|lag| lag.resume_from))
                .flatten(),
            loss: None,
            records: None,
            write_cancelled: false,
            // A context, which the chain does not give the type of.
            failed_shard: err.downcast_ref::<FailedShard>().map(|failed| failed.shard),
        }
    }
}

fn find<E: std::error::Error + Send + Sync + 'static>(err: &anyhow::Error) -> Option<&E> {
    err.chain().find_map(|cause| cause.downcast_ref::<E>())
}

/// A refused cursor, held until the thread's next Felix call.
#[derive(Debug, Clone)]
pub(crate) struct CursorDetail {
    reason: u32,
    requested: u64,
    available: u64,
    trim_headers: Option<Vec<u8>>,
}

impl From<&SubscribeCursorError> for CursorDetail {
    fn from(err: &SubscribeCursorError) -> Self {
        Self {
            reason: match err.reason {
                CursorErrorReason::TooOld => FELIX_CURSOR_TOO_OLD,
                CursorErrorReason::InFuture => FELIX_CURSOR_IN_FUTURE,
            },
            requested: err.requested,
            available: err.available,
            trim_headers: err.trim_headers.as_ref().map(|bytes| bytes.to_vec()),
        }
    }
}

thread_local! {
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
    static LAST_DETAILS: RefCell<Details> = const {
        RefCell::new(Details {
            cursor: None,
            broker: None,
            resume_from: None,
            loss: None,
            records: None,
            write_cancelled: false,
            failed_shard: None,
        })
    };
}

/// Fill `out` with why the last call on this thread failed with
/// `FELIX_STATUS_CURSOR`, and return true. Returns false, leaving `out`
/// untouched, when the last call did not fail that way.
///
/// Call it where the status is seen: right after a call that returned
/// `FELIX_STATUS_CURSOR`, or inside the callback that received it. Anywhere
/// else, such as another thread, there is nothing to read. `out`'s
/// `trim_headers` is valid until the next Felix call on the thread, or until
/// the callback returns; copy it to keep it.
///
/// # Safety
///
/// `out` is null or valid for a write of a `FelixCursorError`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_last_cursor_error(out: *mut FelixCursorError) -> bool {
    if out.is_null() {
        return false;
    }
    LAST_DETAILS
        .try_with(|slot| {
            let slot = slot.borrow();
            let Some(cursor) = slot.cursor.as_ref() else {
                return false;
            };
            let (has_trim_headers, trim_headers, trim_headers_len) = match &cursor.trim_headers {
                Some(bytes) => (true, bytes.as_ptr(), bytes.len()),
                None => (false, ptr::null(), 0),
            };
            // SAFETY: non-null, and the caller promises it is writable.
            unsafe {
                out.write(FelixCursorError {
                    reason: cursor.reason,
                    requested: cursor.requested,
                    available: cursor.available,
                    has_trim_headers,
                    trim_headers,
                    trim_headers_len,
                });
            }
            true
        })
        .unwrap_or(false)
}

/// Fill `out` with what the broker said when it refused the last call on this
/// thread, and return true. Returns false, leaving `out` untouched, when the
/// last call succeeded or failed without a broker's code: a lost connection,
/// an argument refused here, or a broker too old to send codes.
///
/// The status is a summary of this. A code without a status of its own
/// (`invalid_request`, `limit_exceeded`, `stale_width`, `stale_claim`) arrives
/// as `FELIX_STATUS_ERROR`, and only this says which it was and whether
/// sending the request again can help. A failed batch reports the refusal of
/// the record its status came from.
///
/// Call it where the status is seen, as for `felix_last_cursor_error`. The
/// strings in `out` are valid until the next Felix call on the thread, or
/// until the callback returns; copy them to keep them.
///
/// # Safety
///
/// `out` is null or valid for a write of a `FelixBrokerError`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_last_broker_error(out: *mut FelixBrokerError) -> bool {
    if out.is_null() {
        return false;
    }
    LAST_DETAILS
        .try_with(|slot| {
            let slot = slot.borrow();
            let Some(broker) = slot.broker.as_ref() else {
                return false;
            };
            // SAFETY: non-null, and the caller promises it is writable.
            unsafe { out.write(broker.view()) };
            true
        })
        .unwrap_or(false)
}

/// `felix_last_broker_error` for one record of a batch: fill `out` with what
/// the broker said when it refused the record at position `record`, and return
/// true. Records sent to different shards can be refused for different reasons.
///
/// Call it in a `FelixBatchCallback`. It returns false, leaving `out`
/// untouched, anywhere else, for a record that was accepted, and for one that
/// failed without a broker's code. The strings are valid as those of
/// `felix_last_broker_error` are.
///
/// # Safety
///
/// `out` is null or valid for a write of a `FelixBrokerError`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_last_record_broker_error(
    record: usize,
    out: *mut FelixBrokerError,
) -> bool {
    if out.is_null() {
        return false;
    }
    LAST_DETAILS
        .try_with(|slot| {
            let slot = slot.borrow();
            let Some(broker) = slot.records.as_ref().and_then(|r| r.of(record)) else {
                return false;
            };
            // SAFETY: non-null, and the caller promises it is writable.
            unsafe { out.write(broker.view()) };
            true
        })
        .unwrap_or(false)
}

/// Write the first dropped offset to `out_resume_from` when the last call on
/// this thread failed with `FELIX_STATUS_LAGGED`, and return true. Returns
/// false, leaving it untouched, otherwise.
///
/// To carry on without a gap, subscribe again after the last event received,
/// or from this offset if none was. Call it where the status is seen, as for
/// `felix_last_cursor_error`.
///
/// # Safety
///
/// `out_resume_from` is null or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_last_lag_error(out_resume_from: *mut u64) -> bool {
    if out_resume_from.is_null() {
        return false;
    }
    let resume_from = LAST_DETAILS
        .try_with(|slot| slot.borrow().resume_from)
        .unwrap_or(None);
    if let Some(offset) = resume_from {
        // SAFETY: non-null, and the caller promises it is writable.
        unsafe { out_resume_from.write(offset) };
    }
    resume_from.is_some()
}

/// Whether the last call on this thread reported `FELIX_STATUS_OUTCOME_UNKNOWN`
/// because it was cancelled, by its token or by freeing its handle.
///
/// A producer goes on by itself with a batch whose call was cancelled, so that
/// batch must not be sent again. When this is false nobody cancelled: the
/// batch went out and no answer said whether it landed, and the producer
/// waits for the same batch again. A call that is cancelled as its answer
/// arrives reports the answer, so a cancelled token does not tell the two apart.
///
/// Call it where the status is seen, as for `felix_last_cursor_error`.
#[unsafe(no_mangle)]
pub extern "C" fn felix_last_write_was_cancelled() -> bool {
    LAST_DETAILS
        .try_with(|slot| slot.borrow().write_cancelled)
        .unwrap_or(false)
}

/// Write the shard behind the failure of the last call on this thread to
/// `out_shard`, and return true.
///
/// Only a call that opens every shard of a stream or cache answers this, such
/// as `felix_client_subscribe_sharded_from`. It says whose offset a
/// `FELIX_STATUS_CURSOR` is about. When several shards failed, it is the one
/// that the status and the details describe. Returns false, leaving
/// `out_shard` untouched, for any other failure.
///
/// Call it where the status is seen, as for `felix_last_cursor_error`.
///
/// # Safety
///
/// `out_shard` is null or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_last_error_shard(out_shard: *mut u32) -> bool {
    if out_shard.is_null() {
        return false;
    }
    let shard = LAST_DETAILS
        .try_with(|slot| slot.borrow().failed_shard)
        .unwrap_or(None);
    if let Some(shard) = shard {
        // SAFETY: non-null, and the caller promises it is writable.
        unsafe { out_shard.write(shard) };
    }
    shard.is_some()
}

/// Fill `out` with why a shard was lost and return true, inside the callback of
/// `felix_sharded_next` that received `FELIX_SHARD_LOST`. Returns false,
/// leaving `out` untouched, anywhere else.
///
/// In that callback `felix_last_broker_error`, `felix_last_cursor_error` and
/// `felix_last_lag_error` also describe the loss, although the callback's
/// status is `FELIX_STATUS_OK`.
///
/// # Safety
///
/// `out` is null or valid for a write of a `FelixShardLoss`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_last_shard_loss(out: *mut FelixShardLoss) -> bool {
    if out.is_null() {
        return false;
    }
    let loss = LAST_DETAILS
        .try_with(|slot| slot.borrow().loss.clone())
        .unwrap_or(None);
    let Some(loss) = loss else {
        return false;
    };
    // SAFETY: non-null, and the caller promises it is writable.
    unsafe { out.write(*loss) };
    true
}

/// The message for the last call on this thread that did not return
/// `FELIX_STATUS_OK`, or null if that call succeeded.
///
/// The string is owned by the library and stays valid until the next Felix
/// call on the same thread. Copy it to keep it. Do not free it.
#[unsafe(no_mangle)]
pub extern "C" fn felix_last_error_message() -> *const c_char {
    LAST_ERROR
        .try_with(|slot| {
            slot.borrow()
                .as_ref()
                .map_or(ptr::null(), |message| message.as_ptr())
        })
        .unwrap_or(ptr::null())
}

pub(crate) fn set_last_error(message: String) {
    let message = c_string(&message);
    let _ = LAST_ERROR.try_with(|slot| *slot.borrow_mut() = Some(message));
}

pub(crate) fn clear_last_error() {
    let _ = LAST_ERROR.try_with(|slot| *slot.borrow_mut() = None);
    set_last_details(Details::default());
}

pub(crate) fn set_last_details(details: Details) {
    let _ = LAST_DETAILS.try_with(|slot| *slot.borrow_mut() = details);
}

/// An interior NUL would truncate the C string, so it is replaced.
pub(crate) fn c_string(text: &str) -> CString {
    CString::new(text.replace('\0', "\u{FFFD}")).unwrap_or_default()
}

#[cfg(test)]
mod tests;
