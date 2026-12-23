//! Subscribing, and reading a subscription one event at a time.

use std::ffi::{c_char, c_void};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use felix_client::StartPosition;
use tokio_util::sync::CancellationToken;

use crate::boundary::{Failure, guard, guard_void, required_str, write_optional};
use crate::cancel::{FelixCancelToken, user_token};
use crate::client::{FelixClient, Shared};
use crate::completion::{Completion, Deliver, cancelled, is_cancelled};
use crate::event::FelixEvent;
use crate::feed::Feed;
use crate::status::{
    FELIX_STATUS_CANCELLED, FELIX_STATUS_CLOSED, FELIX_STATUS_OK, FELIX_STATUS_TIMEOUT, FelixStatus,
};

/// Where a subscription starts reading.
pub type FelixStartKind = i32;

/// Only records published after the subscription is made.
pub const FELIX_START_LATEST: FelixStartKind = 0;
/// The oldest record the stream still retains.
pub const FELIX_START_EARLIEST: FelixStartKind = 1;
/// The record at `start_offset`: the first one the caller has not seen, so a
/// resuming caller passes the offset it last handled plus one.
pub const FELIX_START_OFFSET: FelixStartKind = 2;

/// Why a subscription ended, or that it has not.
pub type FelixCloseReason = i32;

/// The subscription is live, or ended only because it was freed.
pub const FELIX_CLOSE_OPEN: FelixCloseReason = 0;
/// The broker ended the stream: the event stream closed cleanly, and the
/// stream was not deleted.
pub const FELIX_CLOSE_ENDED: FelixCloseReason = 1;
/// The stream was deleted. There is nothing to resubscribe to.
pub const FELIX_CLOSE_STREAM_DELETED: FelixCloseReason = 2;
/// A subscription made with `felix_client_subscribe_range` delivered every
/// record below its `end`.
pub const FELIX_CLOSE_REACHED_END: FelixCloseReason = 3;
/// A read failed and the subscription cannot go on: it was a range, or an
/// in-memory stream, which has no offset to resume from. Records may have been
/// missed, so this is not a normal end; subscribe again. Set as soon as the
/// failing read reports, so after a failed read `FELIX_CLOSE_OPEN` means the
/// next read tries again.
pub const FELIX_CLOSE_FAILED: FelixCloseReason = 4;

/// Called once when `felix_client_subscribe` or
/// `felix_client_subscribe_range` finishes. On `FELIX_STATUS_OK`,
/// `subscription` is a new subscription the callee owns; otherwise it is
/// null.
pub type FelixSubscribeCallback = Option<
    unsafe extern "C" fn(
        user_data: *mut c_void,
        status: FelixStatus,
        message: *const c_char,
        subscription: *mut FelixSubscription,
    ),
>;

/// Called once when `felix_subscription_next` finishes. On
/// `FELIX_STATUS_OK`, `event` is an event the callee owns; otherwise it is
/// null.
pub type FelixEventCallback = Option<
    unsafe extern "C" fn(
        user_data: *mut c_void,
        status: FelixStatus,
        message: *const c_char,
        event: *mut FelixEvent,
    ),
>;

/// A live subscription to one shard of a stream.
///
/// It follows the shard to whichever broker owns it, as the Rust client
/// does, and resubscribes after the last event if it falls behind, so a lag
/// is not reported. On an in-memory stream there is nothing to resume from: a
/// lag or a lost connection fails the read and ends the subscription, and
/// records published while the shard moves can be missed.
///
/// One read may be pending at a time. It must not be freed while another
/// thread is calling it.
pub struct FelixSubscription {
    slot: Arc<Mutex<Slot>>,
    /// Where the subscription began, kept from when it was made.
    start_offset: Option<u64>,
    /// The stream's tail when the subscription was registered, kept from then.
    live_offset: Option<u64>,
    /// What the Rust subscription reported when it was last handed back, since
    /// it is not in the handle while a read has it.
    stats: Arc<Stats>,
    /// Cancelled when this handle is freed, which ends a pending read.
    cancel: CancellationToken,
    shared: Arc<Shared>,
}

/// The counters a subscription reports about itself. They are copied out of
/// the Rust subscription as each read returns, so they trail by at most the
/// read in progress.
#[derive(Debug)]
struct Stats {
    moves: AtomicU64,
    reconnects: AtomicU64,
    stream_deleted: AtomicBool,
    /// [`NO_CAPACITY`] when the broker did not say.
    queue_capacity: AtomicU64,
}

/// `queue_capacity` when the broker reported none; larger than any `u32`.
const NO_CAPACITY: u64 = u64::MAX;

impl Stats {
    fn new(subscription: &Feed) -> Arc<Self> {
        let stats = Arc::new(Self {
            moves: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            stream_deleted: AtomicBool::new(false),
            queue_capacity: AtomicU64::new(NO_CAPACITY),
        });
        stats.record(subscription);
        stats
    }

    fn record(&self, subscription: &Feed) {
        self.set(
            subscription.moves(),
            subscription.reconnects(),
            subscription.stream_deleted(),
            subscription.queue_capacity(),
        );
    }

    fn set(&self, moves: u64, reconnects: u64, stream_deleted: bool, capacity: Option<u32>) {
        self.moves.store(moves, Ordering::Relaxed);
        self.reconnects.store(reconnects, Ordering::Relaxed);
        self.stream_deleted.store(stream_deleted, Ordering::Relaxed);
        self.queue_capacity
            .store(capacity.map_or(NO_CAPACITY, u64::from), Ordering::Relaxed);
    }

    fn capacity(&self) -> Option<u32> {
        u32::try_from(self.queue_capacity.load(Ordering::Relaxed)).ok()
    }
}

enum Slot {
    Idle(Box<Feed>),
    /// A read has the subscription.
    Reading,
    /// The stream ended, for this reason.
    Closed(FelixCloseReason),
}

impl Drop for FelixSubscription {
    fn drop(&mut self) {
        self.cancel.cancel();
        // Its background tasks belong to the client's runtime, so it is
        // dropped inside that runtime. A pending read drops it on its own.
        let _guard = self.shared.handle().enter();
        let idle = std::mem::replace(&mut *lock(&self.slot), Slot::Closed(FELIX_CLOSE_ENDED));
        drop(idle);
    }
}

/// A read's hold on the subscription. Dropping it puts the subscription
/// back, so a read that panics or is cancelled leaves it readable.
struct Lease {
    slot: Arc<Mutex<Slot>>,
    /// `None` once the broker ended the stream.
    subscription: Option<Box<Feed>>,
    /// Why, once `subscription` is `None`.
    closed: FelixCloseReason,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let next = self
            .subscription
            .take()
            .map_or(Slot::Closed(self.closed), Slot::Idle);
        *lock(&self.slot) = next;
    }
}

/// Called once when `felix_client_offset_for_time` finishes. On
/// `FELIX_STATUS_OK`, `has_offset` says whether any record is that recent,
/// and `offset` holds the first one when it does.
pub type FelixOffsetCallback = Option<
    unsafe extern "C" fn(
        user_data: *mut c_void,
        status: FelixStatus,
        message: *const c_char,
        has_offset: bool,
        offset: u64,
    ),
>;

/// An `offset_for_time` answer: the offset, when a record is that recent.
pub(crate) struct OffsetAt(Option<u64>);

impl Deliver for OffsetAt {
    type Callback = FelixOffsetCallback;

    fn is_null(callback: Self::Callback) -> bool {
        callback.is_none()
    }

    unsafe fn deliver(
        callback: Self::Callback,
        user_data: *mut c_void,
        status: FelixStatus,
        message: *const c_char,
        value: Option<Self>,
    ) {
        if let Some(callback) = callback {
            let offset = value.and_then(|at| at.0);
            // SAFETY: the callback's contract is the header's; the arguments
            // match it.
            unsafe {
                callback(
                    user_data,
                    status,
                    message,
                    offset.is_some(),
                    offset.unwrap_or(0),
                )
            };
        }
    }
}

impl Deliver for Box<FelixSubscription> {
    type Callback = FelixSubscribeCallback;

    fn is_null(callback: Self::Callback) -> bool {
        callback.is_none()
    }

    unsafe fn deliver(
        callback: Self::Callback,
        user_data: *mut c_void,
        status: FelixStatus,
        message: *const c_char,
        value: Option<Self>,
    ) {
        if let Some(callback) = callback {
            let subscription = value.map_or(std::ptr::null_mut(), Box::into_raw);
            // SAFETY: the callback's contract is the header's; the arguments
            // match it.
            unsafe { callback(user_data, status, message, subscription) };
        }
    }
}

impl Deliver for Box<FelixEvent> {
    type Callback = FelixEventCallback;

    fn is_null(callback: Self::Callback) -> bool {
        callback.is_none()
    }

    unsafe fn deliver(
        callback: Self::Callback,
        user_data: *mut c_void,
        status: FelixStatus,
        message: *const c_char,
        value: Option<Self>,
    ) {
        if let Some(callback) = callback {
            let event = value.map_or(std::ptr::null_mut(), Box::into_raw);
            // SAFETY: as above.
            unsafe { callback(user_data, status, message, event) };
        }
    }
}

/// Subscribe to one shard of a stream.
///
/// A `shard` past the stream's width is refused by the broker, so the
/// callback gets an error. `start` is one of the `FELIX_START_*` values;
/// `start_offset` is read only for `FELIX_START_OFFSET`. `callback` runs once
/// with the new subscription, unless this returns something other than
/// `FELIX_STATUS_OK`. A cancelled subscribe never hands one out.
///
/// # Safety
///
/// `client` is a live client, the strings are null or NUL-terminated,
/// `cancel` is null or a live token, and `callback` is safe to call with
/// `user_data` from any thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_client_subscribe(
    client: *const FelixClient,
    tenant_id: *const c_char,
    ns: *const c_char,
    stream: *const c_char,
    shard: u32,
    start: FelixStartKind,
    start_offset: u64,
    cancel: *const FelixCancelToken,
    callback: FelixSubscribeCallback,
    user_data: *mut c_void,
) -> FelixStatus {
    // SAFETY: the caller's contract is this function's.
    unsafe {
        subscribe(
            client,
            (tenant_id, ns, stream),
            shard,
            (start, start_offset),
            None,
            cancel,
            callback,
            user_data,
        )
    }
}

/// Subscribe to `[start, end)` of one shard of a durable stream.
///
/// The subscription delivers every record below `end`, the offset after the
/// last one wanted, and then ends: the read returns `FELIX_STATUS_CLOSED` and
/// `felix_subscription_close_reason` reports `FELIX_CLOSE_REACHED_END`. A
/// range at or below the committed tail is read from history; one past it
/// follows live delivery and stops at `end`.
///
/// Unlike `felix_client_subscribe` it is not followed to a new owner and does
/// not resubscribe after falling behind: a read then fails, with
/// `FELIX_STATUS_LAGGED` when it fell behind and `FELIX_CLOSE_FAILED` as the
/// close reason, or the subscription closes with `FELIX_CLOSE_ENDED`, and the
/// caller subscribes again from the offset after its last event. Everything
/// else is as `felix_client_subscribe`.
///
/// # Safety
///
/// As `felix_client_subscribe`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_client_subscribe_range(
    client: *const FelixClient,
    tenant_id: *const c_char,
    ns: *const c_char,
    stream: *const c_char,
    shard: u32,
    start: FelixStartKind,
    start_offset: u64,
    end: u64,
    cancel: *const FelixCancelToken,
    callback: FelixSubscribeCallback,
    user_data: *mut c_void,
) -> FelixStatus {
    // SAFETY: the caller's contract is this function's.
    unsafe {
        subscribe(
            client,
            (tenant_id, ns, stream),
            shard,
            (start, start_offset),
            Some(end),
            cancel,
            callback,
            user_data,
        )
    }
}

/// Both subscribe calls: followed when `end` is `None`, a range otherwise.
///
/// # Safety
///
/// As `felix_client_subscribe`.
#[allow(clippy::too_many_arguments)]
unsafe fn subscribe(
    client: *const FelixClient,
    (tenant_id, ns, stream): (*const c_char, *const c_char, *const c_char),
    shard: u32,
    (start, start_offset): (FelixStartKind, u64),
    end: Option<u64>,
    cancel: *const FelixCancelToken,
    callback: FelixSubscribeCallback,
    user_data: *mut c_void,
) -> FelixStatus {
    guard(|| {
        // SAFETY: null or a live client, per the contract above.
        let client =
            unsafe { client.as_ref() }.ok_or_else(|| Failure::invalid("client is null"))?;
        // SAFETY: each is null or a NUL-terminated string.
        let (tenant_id, ns, stream) = unsafe {
            (
                required_str(tenant_id, "tenant_id")?.to_string(),
                required_str(ns, "ns")?.to_string(),
                required_str(stream, "stream")?.to_string(),
            )
        };
        let start = start_position(start, start_offset)?;
        // SAFETY: null or a live token, per the contract above.
        let user = unsafe { user_token(cancel) };

        // The new subscription keeps the runtime alive, so this task holds
        // the shared state rather than only the client.
        let shared = Arc::clone(&client.shared);
        let cluster = Arc::clone(client.cluster());
        let handle = client.cancel.clone();
        let done = Completion::<Box<FelixSubscription>>::new(callback, user_data)?;
        client.shared.spawn(done, move |done| async move {
            let subscribe = Feed::open(&cluster, &tenant_id, &ns, &stream, shard, Some(start), end);
            let outcome = tokio::select! {
                biased;
                () = cancelled(&handle, user.as_ref()) => None,
                outcome = subscribe => Some(outcome),
            };
            // Dropped here, inside the runtime, when the caller cancelled
            // as it arrived.
            match outcome {
                Some(Ok(subscription)) if !is_cancelled(&handle, user.as_ref()) => {
                    let cancel = shared.cancel_token();
                    done.ok(Box::new(FelixSubscription {
                        start_offset: subscription.start_offset(),
                        live_offset: subscription.live_offset(),
                        stats: Stats::new(&subscription),
                        slot: Arc::new(Mutex::new(Slot::Idle(Box::new(subscription)))),
                        cancel,
                        shared,
                    }));
                }
                Some(Err(err)) if !is_cancelled(&handle, user.as_ref()) => {
                    done.fail(err.into());
                }
                _ => done.status(FELIX_STATUS_CANCELLED),
            }
        });
        Ok(FELIX_STATUS_OK)
    })
}

/// Read the next event.
///
/// `callback` runs once: with `FELIX_STATUS_OK` and an event to free with
/// `felix_event_free`; `FELIX_STATUS_TIMEOUT` when `timeout_ms` passed with
/// nothing (the subscription stays usable); `FELIX_STATUS_CLOSED` once the
/// broker has ended the stream; or `FELIX_STATUS_CANCELLED`. A cancelled or
/// timed-out read loses nothing; the next read gets the event.
///
/// A negative `timeout_ms` waits indefinitely; zero only takes an event that
/// is already waiting. Only one read may be pending: a second returns
/// `FELIX_STATUS_INVALID_ARGUMENT`. The callback may start the next read.
///
/// Any other status is a failed read. `felix_subscription_close_reason` then
/// says whether reading again can help (`FELIX_CLOSE_OPEN`) or the
/// subscription is over (`FELIX_CLOSE_FAILED`), as it is after
/// `FELIX_STATUS_LAGGED` and `FELIX_STATUS_DROPPED`.
///
/// # Safety
///
/// `subscription` is a live subscription, `cancel` is null or a live token,
/// and `callback` is safe to call with `user_data` from any thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_subscription_next(
    subscription: *const FelixSubscription,
    timeout_ms: i64,
    cancel: *const FelixCancelToken,
    callback: FelixEventCallback,
    user_data: *mut c_void,
) -> FelixStatus {
    guard(|| {
        // SAFETY: null or a live subscription, per the contract above.
        let subscription = unsafe { subscription.as_ref() }
            .ok_or_else(|| Failure::invalid("subscription is null"))?;
        // SAFETY: null or a live token, per the contract above.
        let user = unsafe { user_token(cancel) };
        let wait = u64::try_from(timeout_ms).ok().map(Duration::from_millis);
        let handle = subscription.cancel.clone();
        let stats = Arc::clone(&subscription.stats);

        let mut slot = lock(&subscription.slot);
        let lease = match std::mem::replace(&mut *slot, Slot::Reading) {
            Slot::Idle(inner) => Some(Lease {
                slot: Arc::clone(&subscription.slot),
                subscription: Some(inner),
                closed: FELIX_CLOSE_ENDED,
            }),
            Slot::Reading => {
                return Err(Failure::invalid(
                    "a read is already pending on this subscription",
                ));
            }
            Slot::Closed(reason) => {
                *slot = Slot::Closed(reason);
                None
            }
        };
        drop(slot);
        let done = match Completion::<Box<FelixEvent>>::new(callback, user_data) {
            Ok(done) => done,
            Err(failure) => {
                // Hand the subscription back before refusing.
                drop(lease);
                return Err(failure);
            }
        };
        subscription.shared.spawn(done, move |done| async move {
            let Some(mut lease) = lease else {
                return done.status(FELIX_STATUS_CLOSED);
            };
            let inner = lease
                .subscription
                .as_mut()
                .expect("a lease holds the subscription");
            let timeout = async {
                match wait {
                    Some(wait) => tokio::time::sleep(wait).await,
                    None => std::future::pending().await,
                }
            };
            // `next_event` is cancel-safe, so losing either race loses no event.
            let next = tokio::select! {
                biased;
                () = cancelled(&handle, user.as_ref()) => Err(FELIX_STATUS_CANCELLED),
                next = inner.next_event() => Ok(next),
                () = timeout => Err(FELIX_STATUS_TIMEOUT),
            };
            // Whatever the read ended on, a follow or resubscribe inside it
            // may have changed the counters.
            stats.record(inner);
            let outcome = match next {
                Ok(Ok(Some(event))) => Ok(Box::new(FelixEvent::from(event))),
                Ok(Ok(None)) => {
                    lease.closed = close_reason(inner.stream_deleted(), inner.reached_end());
                    lease.subscription = None;
                    Err(Ok(FELIX_STATUS_CLOSED))
                }
                Ok(Err(err)) => {
                    if inner.ended_by(&err) {
                        lease.closed = FELIX_CLOSE_FAILED;
                        lease.subscription = None;
                    }
                    Err(Err(Failure::from(err)))
                }
                Err(status) => Err(Ok(status)),
            };
            // Give the subscription back before calling out, so the callback
            // can start the next read.
            drop(lease);
            match outcome {
                Ok(event) => done.ok(event),
                Err(Ok(status)) => done.status(status),
                Err(Err(failure)) => done.fail(failure),
            }
        });
        Ok(FELIX_STATUS_OK)
    })
}

/// Why the subscription ended: `FELIX_CLOSE_OPEN` while it is live, else
/// `FELIX_CLOSE_ENDED`, `FELIX_CLOSE_STREAM_DELETED`,
/// `FELIX_CLOSE_REACHED_END` or `FELIX_CLOSE_FAILED`. A read that returned
/// `FELIX_STATUS_CLOSED`, or failed for good, has already set it.
///
/// # Safety
///
/// `subscription` is a live subscription and `out_reason` is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_subscription_close_reason(
    subscription: *const FelixSubscription,
    out_reason: *mut FelixCloseReason,
) -> FelixStatus {
    guard(|| {
        if out_reason.is_null() {
            return Err(Failure::invalid("out_reason is null"));
        }
        // SAFETY: null or a live subscription, per the contract above.
        let subscription = unsafe { subscription.as_ref() }
            .ok_or_else(|| Failure::invalid("subscription is null"))?;
        let reason = match *lock(&subscription.slot) {
            Slot::Closed(reason) => reason,
            Slot::Idle(_) | Slot::Reading => FELIX_CLOSE_OPEN,
        };
        // SAFETY: checked non-null; the caller promises it is writable.
        unsafe { out_reason.write(reason) };
        Ok(FELIX_STATUS_OK)
    })
}

/// Where the subscription began: no event below it is delivered.
///
/// `*out_has` is false on a stream without a log, and from a broker that did
/// not negotiate offsets. Count the drops before the first event as
/// `offset - start_offset - skipped_before`; the start can be 0. Either
/// out-pointer may be null.
///
/// # Safety
///
/// `subscription` is a live subscription, and the out-pointers are null or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_subscription_start_offset(
    subscription: *const FelixSubscription,
    out_offset: *mut u64,
    out_has: *mut bool,
) -> FelixStatus {
    guard(|| {
        // SAFETY: null or a live subscription, per the contract above.
        let subscription = unsafe { subscription.as_ref() }
            .ok_or_else(|| Failure::invalid("subscription is null"))?;
        // SAFETY: each is null or writable, per the contract above.
        unsafe {
            write_optional(out_has, subscription.start_offset.is_some());
            write_optional(out_offset, subscription.start_offset.unwrap_or(0));
        }
        Ok(FELIX_STATUS_OK)
    })
}

/// The stream's tail when the subscription was registered: an event below it
/// was already in the stream, and one at or past it was written after, with
/// none skipped in between. Generation-start records at the end of the log are
/// left out, so a reader that reaches it has caught up. From
/// `FELIX_START_LATEST` it equals the start offset.
///
/// `*out_has` is false on a stream without a log, and from a broker that did
/// not negotiate offsets. Either out-pointer may be null.
///
/// # Safety
///
/// `subscription` is a live subscription, and the out-pointers are null or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_subscription_live_offset(
    subscription: *const FelixSubscription,
    out_offset: *mut u64,
    out_has: *mut bool,
) -> FelixStatus {
    guard(|| {
        // SAFETY: null or a live subscription, per the contract above.
        let subscription = unsafe { subscription.as_ref() }
            .ok_or_else(|| Failure::invalid("subscription is null"))?;
        // SAFETY: each is null or writable, per the contract above.
        unsafe {
            write_optional(out_has, subscription.live_offset.is_some());
            write_optional(out_offset, subscription.live_offset.unwrap_or(0));
        }
        Ok(FELIX_STATUS_OK)
    })
}

/// How many times the subscription followed its shard to a new owner. A
/// shard that never changes owner leaves it at zero, which is the usual case
/// on a single broker. Counted as reads return, so it can trail a read still
/// pending.
///
/// # Safety
///
/// `subscription` is a live subscription and `out_moves` is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_subscription_moves(
    subscription: *const FelixSubscription,
    out_moves: *mut u64,
) -> FelixStatus {
    guard(|| {
        if out_moves.is_null() {
            return Err(Failure::invalid("out_moves is null"));
        }
        // SAFETY: null or a live subscription, per the contract above.
        let subscription = unsafe { subscription.as_ref() }
            .ok_or_else(|| Failure::invalid("subscription is null"))?;
        // SAFETY: checked non-null; the caller promises it is writable.
        unsafe { out_moves.write(subscription.stats.moves.load(Ordering::Relaxed)) };
        Ok(FELIX_STATUS_OK)
    })
}

/// How many times the subscription resubscribed after losing its connection,
/// resuming after the last event it delivered. Zero until that happens. Counted
/// as reads return, so it can trail a read still pending.
///
/// # Safety
///
/// `subscription` is a live subscription and `out_reconnects` is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_subscription_reconnects(
    subscription: *const FelixSubscription,
    out_reconnects: *mut u64,
) -> FelixStatus {
    guard(|| {
        if out_reconnects.is_null() {
            return Err(Failure::invalid("out_reconnects is null"));
        }
        // SAFETY: null or a live subscription, per the contract above.
        let subscription = unsafe { subscription.as_ref() }
            .ok_or_else(|| Failure::invalid("subscription is null"))?;
        // SAFETY: checked non-null; the caller promises it is writable.
        unsafe { out_reconnects.write(subscription.stats.reconnects.load(Ordering::Relaxed)) };
        Ok(FELIX_STATUS_OK)
    })
}

/// Whether the subscription ended because its stream was deleted. True only
/// once a read has returned `FELIX_STATUS_CLOSED`; the same fact as
/// `felix_subscription_close_reason` reporting `FELIX_CLOSE_STREAM_DELETED`.
///
/// # Safety
///
/// `subscription` is a live subscription and `out_deleted` is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_subscription_stream_deleted(
    subscription: *const FelixSubscription,
    out_deleted: *mut bool,
) -> FelixStatus {
    guard(|| {
        if out_deleted.is_null() {
            return Err(Failure::invalid("out_deleted is null"));
        }
        // SAFETY: null or a live subscription, per the contract above.
        let subscription = unsafe { subscription.as_ref() }
            .ok_or_else(|| Failure::invalid("subscription is null"))?;
        // SAFETY: checked non-null; the caller promises it is writable.
        unsafe { out_deleted.write(subscription.stats.stream_deleted.load(Ordering::Relaxed)) };
        Ok(FELIX_STATUS_OK)
    })
}

/// How many batches the broker's queue for this subscription holds, as the
/// broker granted it: `FelixConnectOptions.broker_sub_queue_capacity` clamped
/// to the broker's maximum, or the stream's default.
///
/// `*out_has` is false from a broker that does not report it. After a
/// resubscribe the figure is the new subscription's. Either out-pointer may
/// be null.
///
/// # Safety
///
/// `subscription` is a live subscription, and the out-pointers are null or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_subscription_queue_capacity(
    subscription: *const FelixSubscription,
    out_capacity: *mut u32,
    out_has: *mut bool,
) -> FelixStatus {
    guard(|| {
        // SAFETY: null or a live subscription, per the contract above.
        let subscription = unsafe { subscription.as_ref() }
            .ok_or_else(|| Failure::invalid("subscription is null"))?;
        let capacity = subscription.stats.capacity();
        // SAFETY: each is null or writable, per the contract above.
        unsafe {
            write_optional(out_has, capacity.is_some());
            write_optional(out_capacity, capacity.unwrap_or(0));
        }
        Ok(FELIX_STATUS_OK)
    })
}

/// The first offset on one shard whose record was appended at or after
/// `at_micros` (microseconds since the Unix epoch), as the leading broker's
/// clock saw it. Subscribe with `FELIX_START_OFFSET` at it to replay from a
/// time.
///
/// `callback` runs once with `has_offset` false when nothing is that recent
/// yet; subscribe with `FELIX_START_LATEST` to wait for it. A time older
/// than every record answers with the oldest. A cancelled call completes
/// with `FELIX_STATUS_CANCELLED`: it only reads, so nothing is left unknown.
///
/// # Safety
///
/// `client` is a live client, the strings are null or NUL-terminated,
/// `cancel` is null or a live token, and `callback` is safe to call with
/// `user_data` from any thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_client_offset_for_time(
    client: *const FelixClient,
    tenant_id: *const c_char,
    ns: *const c_char,
    stream: *const c_char,
    shard: u32,
    at_micros: u64,
    cancel: *const FelixCancelToken,
    callback: FelixOffsetCallback,
    user_data: *mut c_void,
) -> FelixStatus {
    guard(|| {
        // SAFETY: null or a live client, per the contract above.
        let client =
            unsafe { client.as_ref() }.ok_or_else(|| Failure::invalid("client is null"))?;
        // SAFETY: each is null or a NUL-terminated string.
        let (tenant_id, ns, stream) = unsafe {
            (
                required_str(tenant_id, "tenant_id")?.to_string(),
                required_str(ns, "ns")?.to_string(),
                required_str(stream, "stream")?.to_string(),
            )
        };
        // SAFETY: null or a live token, per the contract above.
        let user = unsafe { user_token(cancel) };
        let cluster = Arc::clone(client.cluster());
        let handle = client.cancel.clone();
        let done = Completion::<OffsetAt>::new(callback, user_data)?;
        client.shared.spawn(done, move |done| async move {
            let ask = cluster.offset_for_time(&tenant_id, &ns, &stream, shard, at_micros);
            let outcome = tokio::select! {
                biased;
                () = cancelled(&handle, user.as_ref()) => None,
                outcome = ask => Some(outcome),
            };
            match outcome {
                Some(Ok(offset)) if !is_cancelled(&handle, user.as_ref()) => {
                    done.ok(OffsetAt(offset));
                }
                Some(Err(err)) if !is_cancelled(&handle, user.as_ref()) => {
                    done.fail(err.into());
                }
                _ => done.status(FELIX_STATUS_CANCELLED),
            }
        });
        Ok(FELIX_STATUS_OK)
    })
}

/// Free a subscription, which stops it. Null is ignored.
///
/// A pending read completes with `FELIX_STATUS_CANCELLED`, possibly after
/// this returns.
///
/// # Safety
///
/// `subscription` is null or a pointer from a subscribe callback that has not
/// been freed, and no other thread is using it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn felix_subscription_free(subscription: *mut FelixSubscription) {
    guard_void(|| {
        if !subscription.is_null() {
            // SAFETY: the pointer came from `Box::into_raw` in the subscribe
            // callback and is freed exactly once.
            drop(unsafe { Box::from_raw(subscription) });
        }
    });
}

pub(crate) fn start_position(
    start: FelixStartKind,
    start_offset: u64,
) -> Result<StartPosition, Failure> {
    match start {
        FELIX_START_LATEST => Ok(StartPosition::Latest),
        FELIX_START_EARLIEST => Ok(StartPosition::Earliest),
        FELIX_START_OFFSET => Ok(StartPosition::Offset(start_offset)),
        other => Err(Failure::invalid(format!(
            "start {other} is not a FELIX_START_* value"
        ))),
    }
}

fn close_reason(stream_deleted: bool, reached_end: bool) -> FelixCloseReason {
    if stream_deleted {
        FELIX_CLOSE_STREAM_DELETED
    } else if reached_end {
        FELIX_CLOSE_REACHED_END
    } else {
        FELIX_CLOSE_ENDED
    }
}

/// A poisoned lock means a panic while the slot was held. The slot is still
/// whole, so carry on with it.
fn lock(slot: &Mutex<Slot>) -> MutexGuard<'_, Slot> {
    match slot.lock() {
        Ok(slot) => slot,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[cfg(test)]
mod tests;
