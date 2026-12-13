//! One delivered record, and what C can read from it.

use std::sync::Arc;

use bytes::Bytes;
use felix_client::{Event, RecordHeaders, SkipReason};

use crate::boundary::{Failure, guard, guard_void, write_optional};
use crate::status::{FELIX_STATUS_OK, FelixStatus};

/// One record delivered to a subscription. Owns its payload until freed with
/// `felix_event_free`.
pub struct FelixEvent {
    payload: Bytes,
    offset: Option<u64>,
    skipped_before: u64,
    skip_reason: SkipReason,
    publisher: Option<Arc<str>>,
    timestamp_micros: Option<u64>,
    headers: Option<RecordHeaders>,
}

/// Why offsets a reader passed over hold nothing it will be given: one of
/// the `FELIX_SKIP_*` codes. A `uint8_t` rather than a C enum, so a code a
/// later library adds cannot be undefined behaviour in a caller.
pub type FelixSkipReason = u8;

/// Retention or a trim removed them, or they held records the broker never
/// delivers. Nothing a publisher was told is stored went missing.
pub const FELIX_SKIP_REMOVED: FelixSkipReason = 0;
/// A re-form lost acknowledged records there.
pub const FELIX_SKIP_LOST_IN_REFORM: FelixSkipReason = 1;
/// A re-form started past them. The broker cannot tell whether any held a
/// record, so they are not known to be empty.
pub const FELIX_SKIP_SKIPPED_BY_REFORM: FelixSkipReason = 2;
/// A reason a newer broker sent that this library does not know. The gap is
/// real; only its cause is unnamed.
pub const FELIX_SKIP_UNKNOWN: FelixSkipReason = 255;

impl From<Event> for FelixEvent {
    fn from(event: Event) -> Self {
        Self {
            payload: event.payload,
            offset: event.offset,
            skipped_before: event.skipped_before,
            skip_reason: event.skip_reason,
            publisher: event.publisher,
            timestamp_micros: event.timestamp_micros,
            headers: event.headers,
        }
    }
}

/// The record's bytes, exactly as published.
///
/// `*out_data` stays valid until the event is freed. It may be null when
/// `*out_len` is zero.
///
/// # Safety
///
/// `event` is a live event, and both out-pointers are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_payload(
    event: *const FelixEvent,
    out_data: *mut *const u8,
    out_len: *mut usize,
) -> FelixStatus {
    guard(|| {
        if out_data.is_null() || out_len.is_null() {
            return Err(Failure::invalid("out_data and out_len must not be null"));
        }
        // SAFETY: null or a live event, per the contract above.
        let event = unsafe { live(event) }?;
        // SAFETY: both checked non-null; the caller promises they are
        // writable.
        unsafe {
            out_data.write(event.payload.as_ptr());
            out_len.write(event.payload.len());
        }
        Ok(FELIX_STATUS_OK)
    })
}

/// The record's log offset.
///
/// `*out_has_offset` is false on a stream without a log, and from a broker
/// that did not negotiate offsets. Either out-pointer may be null.
///
/// # Safety
///
/// `event` is a live event, and the out-pointers are null or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_offset(
    event: *const FelixEvent,
    out_offset: *mut u64,
    out_has_offset: *mut bool,
) -> FelixStatus {
    guard(|| {
        // SAFETY: null or a live event, per the contract above.
        let event = unsafe { live(event) }?;
        // SAFETY: each is null or writable, per the contract above.
        unsafe {
            write_optional(out_has_offset, event.offset.is_some());
            write_optional(out_offset, event.offset.unwrap_or(0));
        }
        Ok(FELIX_STATUS_OK)
    })
}

/// How many offsets just before this one hold no event, such as a new
/// leader's generation-start record. A larger jump between consecutive
/// offsets than this explains is a drop.
///
/// # Safety
///
/// `event` is a live event, and `out_skipped` is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_skipped_before(
    event: *const FelixEvent,
    out_skipped: *mut u64,
) -> FelixStatus {
    guard(|| {
        if out_skipped.is_null() {
            return Err(Failure::invalid("out_skipped is null"));
        }
        // SAFETY: null or a live event, per the contract above.
        let event = unsafe { live(event) }?;
        // SAFETY: checked non-null; the caller promises it is writable.
        unsafe { out_skipped.write(event.skipped_before) };
        Ok(FELIX_STATUS_OK)
    })
}

/// Why the `felix_event_skipped_before` offsets hold no event: a
/// `FELIX_SKIP_*` code. `FELIX_SKIP_REMOVED` when nothing was skipped.
///
/// # Safety
///
/// `event` is a live event, and `out_reason` is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_skip_reason(
    event: *const FelixEvent,
    out_reason: *mut FelixSkipReason,
) -> FelixStatus {
    guard(|| {
        if out_reason.is_null() {
            return Err(Failure::invalid("out_reason is null"));
        }
        // SAFETY: null or a live event, per the contract above.
        let event = unsafe { live(event) }?;
        // SAFETY: checked non-null; the caller promises it is writable.
        unsafe { out_reason.write(event.skip_reason.code()) };
        Ok(FELIX_STATUS_OK)
    })
}

/// The principal that published the record, as UTF-8 bytes that are not NUL
/// terminated.
///
/// Absent (`*out_data` null, `*out_len` zero) unless the client was connected
/// with `FelixConnectOptions.publishers` and the broker recorded one. A broker
/// that does not negotiate it is not an error. `*out_data` stays valid until
/// the event is freed.
///
/// # Safety
///
/// `event` is a live event, and both out-pointers are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_publisher(
    event: *const FelixEvent,
    out_data: *mut *const u8,
    out_len: *mut usize,
) -> FelixStatus {
    guard(|| {
        if out_data.is_null() || out_len.is_null() {
            return Err(Failure::invalid("out_data and out_len must not be null"));
        }
        // SAFETY: null or a live event, per the contract above.
        let event = unsafe { live(event) }?;
        let (data, len) = event
            .publisher
            .as_deref()
            .filter(|p| !p.is_empty())
            .map_or((std::ptr::null(), 0), |p| (p.as_ptr(), p.len()));
        // SAFETY: both checked non-null; the caller promises they are
        // writable.
        unsafe {
            out_data.write(data);
            out_len.write(len);
        }
        Ok(FELIX_STATUS_OK)
    })
}

/// When the broker appended the record, in microseconds since the Unix epoch
/// by the clock of the broker that led the shard.
///
/// `*out_has` is false unless the client was connected with
/// `FelixConnectOptions.timestamps` and the broker supplied one (an in-memory
/// stream stores no time). Either out-pointer may be null.
///
/// # Safety
///
/// `event` is a live event, and the out-pointers are null or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_timestamp(
    event: *const FelixEvent,
    out_micros: *mut u64,
    out_has: *mut bool,
) -> FelixStatus {
    guard(|| {
        // SAFETY: null or a live event, per the contract above.
        let event = unsafe { live(event) }?;
        // SAFETY: each is null or writable, per the contract above.
        unsafe {
            write_optional(out_has, event.timestamp_micros.is_some());
            write_optional(out_micros, event.timestamp_micros.unwrap_or(0));
        }
        Ok(FELIX_STATUS_OK)
    })
}

/// The record's key, as the publisher gave it in `FelixRecord.key`. This is
/// the key stored with the record, which does not route.
///
/// Absent (`*out_data` null, `*out_len` zero) unless the publisher set one
/// and the client kept record headers on (`FelixConnectOptions.disable_record_headers`
/// off). An empty key is also reported as absent. `*out_data` stays valid until
/// the event is freed.
///
/// # Safety
///
/// `event` is a live event, and both out-pointers are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_key(
    event: *const FelixEvent,
    out_data: *mut *const u8,
    out_len: *mut usize,
) -> FelixStatus {
    guard(|| {
        if out_data.is_null() || out_len.is_null() {
            return Err(Failure::invalid("out_data and out_len must not be null"));
        }
        // SAFETY: null or a live event, per the contract above.
        let event = unsafe { live(event) }?;
        let (data, len) = event
            .headers
            .as_ref()
            .and_then(|headers| headers.key.as_deref())
            .filter(|key| !key.is_empty())
            .map_or((std::ptr::null(), 0), |key| (key.as_ptr(), key.len()));
        // SAFETY: both checked non-null; the caller promises they are
        // writable.
        unsafe {
            out_data.write(data);
            out_len.write(len);
        }
        Ok(FELIX_STATUS_OK)
    })
}

/// How many headers the record carries, in the order the publisher sent them.
/// Zero for a plain record, and when record headers were not negotiated.
///
/// # Safety
///
/// `event` is a live event, and `out_count` is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_header_count(
    event: *const FelixEvent,
    out_count: *mut usize,
) -> FelixStatus {
    guard(|| {
        if out_count.is_null() {
            return Err(Failure::invalid("out_count is null"));
        }
        // SAFETY: null or a live event, per the contract above.
        let event = unsafe { live(event) }?;
        let count = event.headers.as_ref().map_or(0, |h| h.headers.len());
        // SAFETY: checked non-null; the caller promises it is writable.
        unsafe { out_count.write(count) };
        Ok(FELIX_STATUS_OK)
    })
}

/// One header of the record: its name (UTF-8, not NUL terminated) and value.
///
/// `index` is below `felix_event_header_count`. A name may repeat. A value may
/// be empty, which reads as null with length zero. The pointers stay valid
/// until the event is freed.
///
/// # Safety
///
/// `event` is a live event, and the out-pointers are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_header(
    event: *const FelixEvent,
    index: usize,
    out_name: *mut *const u8,
    out_name_len: *mut usize,
    out_value: *mut *const u8,
    out_value_len: *mut usize,
) -> FelixStatus {
    guard(|| {
        if out_name.is_null()
            || out_name_len.is_null()
            || out_value.is_null()
            || out_value_len.is_null()
        {
            return Err(Failure::invalid("the out-pointers must not be null"));
        }
        // SAFETY: null or a live event, per the contract above.
        let event = unsafe { live(event) }?;
        let (name, value) = event
            .headers
            .as_ref()
            .and_then(|headers| headers.headers.get(index))
            .ok_or_else(|| Failure::invalid(format!("header index {index} is out of range")))?;
        let value_at = if value.is_empty() {
            std::ptr::null()
        } else {
            value.as_ptr()
        };
        // SAFETY: all checked non-null; the caller promises they are
        // writable.
        unsafe {
            out_name.write(name.as_ptr());
            out_name_len.write(name.len());
            out_value.write(value_at);
            out_value_len.write(value.len());
        }
        Ok(FELIX_STATUS_OK)
    })
}

/// Free an event and its payload. Null is ignored.
///
/// # Safety
///
/// `event` is null or a pointer from `felix_subscription_next` that has
/// not been freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_event_free(event: *mut FelixEvent) {
    guard_void(|| {
        if !event.is_null() {
            // SAFETY: the pointer came from `Box::into_raw` in
            // `felix_subscription_next` and is freed exactly once.
            drop(unsafe { Box::from_raw(event) });
        }
    });
}

/// # Safety
///
/// `event` is null or a live event that outlives `'a`.
unsafe fn live<'a>(event: *const FelixEvent) -> Result<&'a FelixEvent, Failure> {
    // SAFETY: the caller's contract, passed through.
    unsafe { event.as_ref() }.ok_or_else(|| Failure::invalid("event is null"))
}

#[cfg(test)]
mod tests;
