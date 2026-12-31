//! What C sees when a broker fails in ways a healthy one never does.

use std::ffi::{CStr, CString, c_char, c_void};
use std::ptr;
use std::sync::mpsc::{Sender, channel};
use std::time::Duration;

use felix_wire::{ErrorCode, ErrorDetail};

use super::*;
use crate::*;

/// What a callback saw, with everything the `felix_last_*` calls answered
/// inside it.
#[derive(Debug, Default)]
struct Seen {
    status: FelixStatus,
    message: String,
    handle: usize,
    broker: Option<Broker>,
    resume_from: Option<u64>,
    /// The refused offset, and the one that would have worked.
    cursor: Option<(u64, u64)>,
    shard: Option<u32>,
}

#[derive(Debug, PartialEq)]
struct Broker {
    code: String,
    retry: FelixRetry,
    retry_after_ms: Option<u64>,
    reason: Option<String>,
    limit_bytes: Option<u64>,
}

fn text(ptr: *const c_char) -> Option<String> {
    // SAFETY: null or a string the library keeps until the callback returns.
    (!ptr.is_null()).then(|| {
        unsafe { CStr::from_ptr(ptr) }
            .to_string_lossy()
            .into_owned()
    })
}

fn broker_error() -> Option<Broker> {
    let mut out = std::mem::MaybeUninit::<FelixBrokerError>::uninit();
    // SAFETY: `out` is writable, and read only when it was written.
    unsafe {
        felix_last_broker_error(out.as_mut_ptr()).then(|| {
            let err = out.assume_init();
            Broker {
                code: text(err.code).expect("the code is never null"),
                retry: err.retry,
                retry_after_ms: err.has_retry_after.then_some(err.retry_after_ms),
                reason: text(err.reason),
                limit_bytes: err.has_limit.then_some(err.limit_bytes),
            }
        })
    }
}

fn saw(user_data: *mut c_void, status: FelixStatus, message: *const c_char, handle: usize) {
    let mut resume_from = 0;
    // SAFETY: `resume_from` is writable.
    let lagged = unsafe { felix_last_lag_error(&raw mut resume_from) };
    let mut shard = 0;
    // SAFETY: `shard` is writable.
    let sharded = unsafe { felix_last_error_shard(&raw mut shard) };
    let mut cursor = std::mem::MaybeUninit::<FelixCursorError>::uninit();
    // SAFETY: `cursor` is writable, and read only when it was written.
    let cursor = unsafe {
        felix_last_cursor_error(cursor.as_mut_ptr()).then(|| {
            let cursor = cursor.assume_init();
            (cursor.requested, cursor.available)
        })
    };
    // SAFETY: every call below passes a boxed sender, taken back here by its
    // one callback.
    let tx = unsafe { Box::from_raw(user_data.cast::<Sender<Seen>>()) };
    let _ = tx.send(Seen {
        status,
        message: text(message).unwrap_or_default(),
        handle,
        broker: broker_error(),
        resume_from: lagged.then_some(resume_from),
        cursor,
        shard: sharded.then_some(shard),
    });
}

unsafe extern "C" fn connected(
    data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    client: *mut FelixClient,
) {
    saw(data, status, message, client as usize);
}

unsafe extern "C" fn published(
    data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    _has_offset: bool,
    _offset: u64,
) {
    saw(data, status, message, 0);
}

unsafe extern "C" fn produced(
    data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    producer: *mut FelixProducer,
) {
    saw(data, status, message, producer as usize);
}

unsafe extern "C" fn batched(
    data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    _results: *const FelixRecordResult,
    _count: usize,
) {
    saw(data, status, message, 0);
}

unsafe extern "C" fn subscribed(
    data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    subscription: *mut FelixSubscription,
) {
    saw(data, status, message, subscription as usize);
}

unsafe extern "C" fn read(
    data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    event: *mut FelixEvent,
) {
    saw(data, status, message, event as usize);
}

unsafe extern "C" fn finished(data: *mut c_void, status: FelixStatus, message: *const c_char) {
    saw(data, status, message, 0);
}

/// Make one call and wait for its callback.
fn call(start: impl FnOnce(*mut c_void) -> FelixStatus) -> Seen {
    let (tx, rx) = channel();
    let data = Box::into_raw(Box::new(tx)).cast::<c_void>();
    let accepted = start(data);
    assert_eq!(
        accepted,
        FELIX_STATUS_OK,
        "{:?}",
        text(felix_last_error_message())
    );
    rx.recv_timeout(Duration::from_secs(30))
        .expect("the call reported")
}

fn connect_to(addrs: &str, ca_file: Option<&str>) -> Seen {
    let addrs = CString::new(addrs).unwrap();
    let ca = ca_file.map(|path| CString::new(path).unwrap());
    // SAFETY: a plain struct of integers, flags and nullable pointers.
    let mut options: FelixConnectOptions = unsafe { std::mem::zeroed() };
    options.size = size_of::<FelixConnectOptions>();
    options.reconnect_attempts = 2;
    options.reconnect_backoff_ms = 1;
    options.reconnect_deadline_ms = 5_000;
    call(|data| {
        // SAFETY: live strings and options, and a callback made for `data`.
        unsafe {
            felix_client_connect_with(
                addrs.as_ptr(),
                c"t1".as_ptr(),
                c"token".as_ptr(),
                ptr::null(),
                ca.as_ref().map_or(ptr::null(), |ca| ca.as_ptr()),
                &raw const options,
                ptr::null(),
                Some(connected),
                data,
            )
        }
    })
}

/// A client of `broker`, freed when dropped.
struct Connected(*mut FelixClient);

impl Drop for Connected {
    fn drop(&mut self) {
        // SAFETY: from the connect callback, freed once.
        unsafe { felix_client_free(self.0) };
    }
}

fn connect(broker: &StubBroker) -> Connected {
    let seen = connect_to(&broker.addr.to_string(), broker.ca_file.to_str());
    assert_eq!(seen.status, FELIX_STATUS_OK, "{}", seen.message);
    Connected(seen.handle as *mut FelixClient)
}

impl Connected {
    fn publish(&self, key: Option<&[u8]>, ack: FelixAckMode, delivery: FelixDelivery) -> Seen {
        call(|data| {
            // SAFETY: a live client and strings, and a callback made for `data`.
            unsafe {
                felix_client_publish(
                    self.0,
                    c"t1".as_ptr(),
                    c"default".as_ptr(),
                    c"orders".as_ptr(),
                    b"x".as_ptr(),
                    1,
                    key.map_or(ptr::null(), <[u8]>::as_ptr),
                    key.map_or(0, <[u8]>::len),
                    ack,
                    delivery,
                    ptr::null(),
                    Some(published),
                    data,
                )
            }
        })
    }

    fn flush(&self) -> Seen {
        // SAFETY: a live client, and a callback made for `data`.
        call(|data| unsafe { felix_client_flush(self.0, ptr::null(), Some(finished), data) })
    }

    fn subscribe(&self, end: Option<u64>) -> Subscribed {
        let seen = call(|data| {
            let (tenant, ns, stream) = (c"t1".as_ptr(), c"default".as_ptr(), c"orders".as_ptr());
            // SAFETY: a live client and strings, and a callback made for `data`.
            unsafe {
                match end {
                    Some(end) => felix_client_subscribe_range(
                        self.0,
                        tenant,
                        ns,
                        stream,
                        0,
                        FELIX_START_EARLIEST,
                        0,
                        end,
                        ptr::null(),
                        Some(subscribed),
                        data,
                    ),
                    None => felix_client_subscribe(
                        self.0,
                        tenant,
                        ns,
                        stream,
                        0,
                        FELIX_START_LATEST,
                        0,
                        ptr::null(),
                        Some(subscribed),
                        data,
                    ),
                }
            }
        });
        assert_eq!(seen.status, FELIX_STATUS_OK, "{}", seen.message);
        Subscribed(seen.handle as *mut FelixSubscription)
    }
}

struct Subscribed(*mut FelixSubscription);

impl Drop for Subscribed {
    fn drop(&mut self) {
        // SAFETY: from the subscribe callback, freed once.
        unsafe { felix_subscription_free(self.0) };
    }
}

impl Subscribed {
    fn next(&self) -> Seen {
        call(|data| {
            // SAFETY: a live subscription, and a callback made for `data`.
            unsafe { felix_subscription_next(self.0, 10_000, ptr::null(), Some(read), data) }
        })
    }

    fn close_reason(&self) -> FelixCloseReason {
        let mut reason = -1;
        // SAFETY: a live subscription and a writable out-pointer.
        let status = unsafe { felix_subscription_close_reason(self.0, &raw mut reason) };
        assert_eq!(status, FELIX_STATUS_OK);
        reason
    }

    /// The feed is over and never reads as a normal end.
    fn assert_failed_for_good(&self) {
        assert_eq!(self.close_reason(), FELIX_CLOSE_FAILED);
        assert_eq!(self.next().status, FELIX_STATUS_CLOSED);
        assert_eq!(self.close_reason(), FELIX_CLOSE_FAILED);
    }
}

fn publishing(publish: OnPublish) -> StubBroker {
    StubBroker::start(Script {
        publish,
        subscribe: OnSubscribe::Disconnect,
        group: OnGroup::Ignore,
        durable: false,
    })
}

fn refusing(code: ErrorCode, detail: ErrorDetail) -> StubBroker {
    publishing(OnPublish::Answer(Message::PublishError {
        request_id: 0,
        message: "no".into(),
        retry: Some(code.default_retry()),
        code: Some(code),
        detail: Some(detail),
    }))
}

/// The first attempt was taken and never answered. That nothing could be
/// reached afterwards does not make it safe to publish again.
#[test]
fn a_lost_ack_followed_by_no_broker_is_outcome_unknown() {
    for key in [None, Some(&b"k"[..])] {
        let broker = publishing(OnPublish::Vanish);
        let client = connect(&broker);
        let seen = client.publish(key, FELIX_ACK_PER_MESSAGE, FELIX_DELIVERY_AT_LEAST_ONCE);
        assert_eq!(broker.records(), 1);
        assert_eq!(
            seen.status, FELIX_STATUS_OUTCOME_UNKNOWN,
            "{key:?} {seen:?}"
        );
    }
}

#[test]
fn a_refusal_carries_the_brokers_code_and_retry_class() {
    let broker = refusing(ErrorCode::InvalidRequest, ErrorDetail::default());
    let client = connect(&broker);
    let seen = client.publish(None, FELIX_ACK_PER_MESSAGE, FELIX_DELIVERY_AT_MOST_ONCE);
    assert_eq!(seen.status, FELIX_STATUS_ERROR);
    assert_eq!(
        seen.broker,
        Some(Broker {
            code: "invalid_request".into(),
            retry: FELIX_RETRY_FATAL,
            retry_after_ms: None,
            reason: None,
            limit_bytes: None,
        })
    );
    // The details were the callback thread's, for as long as it ran.
    assert_eq!(broker_error(), None);
}

/// A pause longer than the client's own backoff limit comes back to the
/// caller, who then has to know how long it is.
#[test]
fn the_pause_a_broker_asks_for_reaches_the_caller() {
    let detail = ErrorDetail {
        reason: Some("tenant_quota".into()),
        retry_after_ms: Some(60_000),
        ..ErrorDetail::default()
    };
    let broker = refusing(ErrorCode::Overloaded, detail);
    let client = connect(&broker);
    let seen = client.publish(None, FELIX_ACK_PER_MESSAGE, FELIX_DELIVERY_AT_MOST_ONCE);
    assert_eq!(seen.status, FELIX_STATUS_OVERLOADED);
    let refusal = seen.broker.expect("coded");
    assert_eq!(refusal.retry, FELIX_RETRY_AFTER);
    assert_eq!(refusal.retry_after_ms, Some(60_000));
    assert_eq!(refusal.reason.as_deref(), Some("tenant_quota"));
}

/// A refusal for want of storage applied nothing. `limit_exceeded` has no
/// status of its own, so the class and the wait are what say to try later.
#[test]
fn a_storage_refusal_reaches_the_caller_with_its_reason_and_wait() {
    for (code, reason, status) in [
        (
            ErrorCode::LimitExceeded,
            "storage_quota",
            FELIX_STATUS_ERROR,
        ),
        (
            ErrorCode::LimitExceeded,
            "namespace_storage_quota",
            FELIX_STATUS_ERROR,
        ),
        (ErrorCode::Overloaded, "disk_low", FELIX_STATUS_OVERLOADED),
    ] {
        let detail = ErrorDetail {
            reason: Some(reason.into()),
            retry_after_ms: Some(30_000),
            ..ErrorDetail::default()
        };
        let broker = StubBroker::start(Script {
            publish: OnPublish::Answer(Message::PublishError {
                request_id: 0,
                message: "refused".into(),
                code: Some(code.clone()),
                retry: Some(felix_wire::RetryClass::RetryAfter),
                detail: Some(detail),
            }),
            subscribe: OnSubscribe::Disconnect,
            group: OnGroup::Ignore,
            durable: true,
        });
        let client = connect(&broker);
        let seen = client.publish(None, FELIX_ACK_PER_MESSAGE, FELIX_DELIVERY_AT_LEAST_ONCE);
        assert_eq!(broker.records(), 1, "{reason} was sent again");
        assert_eq!(seen.status, status, "{reason}");
        assert_eq!(
            seen.broker,
            Some(Broker {
                code: code.as_str().into(),
                retry: FELIX_RETRY_AFTER,
                retry_after_ms: Some(30_000),
                reason: Some(reason.into()),
                limit_bytes: None,
            })
        );
    }
}

/// A producer whose batch had no room holds nothing: a different batch goes
/// to the broker instead of failing unsent, as it does after a refusal that
/// says nothing of the kind.
#[test]
fn a_producer_refused_for_want_of_storage_sends_a_different_batch() {
    for (reason, sent) in [("disk_low", 2), ("something_else", 1)] {
        let detail = ErrorDetail {
            reason: Some(reason.into()),
            retry_after_ms: Some(30_000),
            ..ErrorDetail::default()
        };
        let broker = refusing(ErrorCode::Overloaded, detail);
        let client = connect(&broker);
        // SAFETY: a live client, and a callback for `data`.
        let made = call(|data| unsafe {
            felix_client_idempotent_producer(client.0, ptr::null(), Some(produced), data)
        });
        assert_eq!(made.status, FELIX_STATUS_OK, "{}", made.message);
        let producer = made.handle as *mut FelixProducer;
        for payload in [b"a", b"b"] {
            let lens = [1usize];
            // SAFETY: a live producer, strings and lengths, and a callback for `data`.
            let seen = call(|data| unsafe {
                felix_producer_publish(
                    producer,
                    c"t1".as_ptr(),
                    c"default".as_ptr(),
                    c"orders".as_ptr(),
                    payload.as_ptr(),
                    lens.as_ptr(),
                    1,
                    ptr::null(),
                    0,
                    ptr::null(),
                    Some(published),
                    data,
                )
            });
            assert_ne!(seen.status, FELIX_STATUS_OK, "{reason}");
        }
        assert_eq!(broker.records(), sent, "{reason}");
        // SAFETY: made above and not used again.
        unsafe { felix_producer_free(producer) };
    }
}

#[test]
fn a_failed_batch_carries_the_refusal_behind_its_status() {
    let broker = refusing(ErrorCode::InvalidRequest, ErrorDetail::default());
    let client = connect(&broker);
    let lens = [1usize, 1];
    let seen = call(|data| {
        // SAFETY: a live client, strings and lengths, and a callback for `data`.
        unsafe {
            felix_client_publish_batch(
                client.0,
                c"t1".as_ptr(),
                c"default".as_ptr(),
                c"orders".as_ptr(),
                b"xy".as_ptr(),
                lens.as_ptr(),
                lens.len(),
                ptr::null(),
                0,
                FELIX_ACK_PER_BATCH,
                ptr::null(),
                Some(batched),
                data,
            )
        }
    });
    assert_eq!(seen.status, FELIX_STATUS_ERROR);
    assert_eq!(seen.broker.expect("coded").code, "invalid_request");
}

#[test]
fn a_range_that_falls_behind_says_where_to_resume() {
    let broker = StubBroker::start(Script {
        publish: OnPublish::Vanish,
        group: OnGroup::Ignore,
        subscribe: OnSubscribe::Send(|subscription_id| Message::SubscriptionLagged {
            subscription_id,
            resume_from: 41,
        }),
        durable: true,
    });
    let client = connect(&broker);
    let range = client.subscribe(Some(100));
    let seen = range.next();
    assert_eq!(seen.status, FELIX_STATUS_LAGGED, "{seen:?}");
    assert_eq!(seen.resume_from, Some(41));
    range.assert_failed_for_good();
}

#[test]
fn an_in_memory_drop_has_a_status_of_its_own() {
    let broker = StubBroker::start(Script {
        publish: OnPublish::Vanish,
        group: OnGroup::Ignore,
        subscribe: OnSubscribe::Send(|subscription_id| Message::SubscriptionDropped {
            subscription_id,
        }),
        durable: false,
    });
    let client = connect(&broker);
    let subscription = client.subscribe(None);
    let seen = subscription.next();
    assert_eq!(seen.status, FELIX_STATUS_DROPPED, "{seen:?}");
    assert_eq!(seen.resume_from, None);
    subscription.assert_failed_for_good();
}

/// Without offsets there is nowhere to resume from, so the loss is final and
/// must not turn into a normal end on the next read.
#[test]
fn a_connection_lost_under_an_in_memory_subscription_ends_it_as_failed() {
    let broker = publishing(OnPublish::Vanish);
    let client = connect(&broker);
    let subscription = client.subscribe(None);
    let seen = subscription.next();
    assert_eq!(seen.status, FELIX_STATUS_CONNECTION, "{seen:?}");
    subscription.assert_failed_for_good();
}

#[test]
fn a_flush_sends_what_is_queued_and_ends_publishing() {
    let broker = publishing(OnPublish::Answer(Message::Ok));
    let client = connect(&broker);
    for _ in 0..200 {
        let seen = client.publish(None, FELIX_ACK_NONE, FELIX_DELIVERY_AT_MOST_ONCE);
        assert_eq!(seen.status, FELIX_STATUS_OK, "{}", seen.message);
    }
    let seen = client.flush();
    assert_eq!(seen.status, FELIX_STATUS_OK, "{}", seen.message);
    assert_eq!(broker.records(), 200);
    let after = client.publish(None, FELIX_ACK_NONE, FELIX_DELIVERY_AT_MOST_ONCE);
    assert_ne!(after.status, FELIX_STATUS_OK);
}

#[test]
fn a_name_that_does_not_resolve_is_worth_retrying() {
    let seen = connect_to("no-such-host.invalid:5000", None);
    assert_eq!(seen.status, FELIX_STATUS_CONNECTION, "{seen:?}");
    assert!(seen.message.contains("resolve"), "{}", seen.message);
}

unsafe extern "C" fn subscribed_to_all(
    data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    subscription: *mut FelixShardedSubscription,
) {
    saw(data, status, message, subscription as usize);
}

fn subscribe_from(client: *const FelixClient, shards: &[u32], offsets: &[u64]) -> Seen {
    call(|data| {
        // SAFETY: null or a live client, live strings, two arrays of one length,
        // and a callback for `data`.
        unsafe {
            felix_client_subscribe_sharded_from(
                client,
                c"t1".as_ptr(),
                c"default".as_ptr(),
                c"orders".as_ptr(),
                shards.as_ptr(),
                offsets.as_ptr(),
                shards.len(),
                FELIX_START_EARLIEST,
                0,
                ptr::null(),
                Some(subscribed_to_all),
                data,
            )
        }
    })
}

fn trimmed() -> StubBroker {
    StubBroker::start(Script {
        publish: OnPublish::Vanish,
        group: OnGroup::Ignore,
        subscribe: OnSubscribe::Trimmed {
            shard: 2,
            oldest: 50,
        },
        durable: true,
    })
}

/// The caller gave three offsets and one was refused. Without the shard it
/// could not tell which of them to change.
#[test]
fn a_refused_offset_names_its_shard() {
    let broker = trimmed();
    let client = connect(&broker);
    let seen = subscribe_from(client.0, &[0, 1, 2], &[10, 20, 30]);
    assert_eq!(seen.status, FELIX_STATUS_CURSOR, "{seen:?}");
    assert_eq!(seen.shard, Some(2));
    assert_eq!(seen.cursor, Some((30, 50)));

    // A failure that is not one shard's names none.
    let mut shard = 7;
    // SAFETY: a null client is refused, and `shard` is writable.
    let status = unsafe { felix_client_flush(ptr::null(), ptr::null(), None, ptr::null_mut()) };
    assert_ne!(status, FELIX_STATUS_OK);
    // SAFETY: as above.
    assert!(!unsafe { felix_last_error_shard(&raw mut shard) });
    // SAFETY: null is allowed.
    assert!(!unsafe { felix_last_error_shard(ptr::null_mut()) });
    assert_eq!(shard, 7);
}

#[test]
fn resume_offsets_fill_what_there_is_room_for() {
    let broker = trimmed();
    let client = connect(&broker);
    let seen = subscribe_from(client.0, &[2, 0], &[50, 10]);
    assert_eq!(seen.status, FELIX_STATUS_OK, "{seen:?}");
    let subscription = seen.handle as *mut FelixShardedSubscription;
    let read = |room: usize| {
        let (mut shards, mut offsets, mut count) = ([9u32; 4], [9u64; 4], 0usize);
        // SAFETY: a live subscription, and arrays longer than `room`.
        let status = unsafe {
            felix_sharded_resume_offsets(
                subscription,
                shards.as_mut_ptr(),
                offsets.as_mut_ptr(),
                room,
                &raw mut count,
            )
        };
        assert_eq!(status, FELIX_STATUS_OK);
        (shards, offsets, count)
    };
    // Shard 1 was not given, so it began at the earliest record.
    assert_eq!(read(4), ([0, 1, 2, 9], [10, 0, 50, 9], 3));
    assert_eq!(read(2), ([0, 1, 9, 9], [10, 0, 9, 9], 3));
    assert_eq!(read(0), ([9; 4], [9; 4], 3));
    // SAFETY: a live subscription; null arrays are refused when there is room.
    let status = unsafe {
        felix_sharded_resume_offsets(
            subscription,
            ptr::null_mut(),
            ptr::null_mut(),
            1,
            ptr::null_mut(),
        )
    };
    assert_eq!(status, FELIX_STATUS_INVALID_ARGUMENT);
    // SAFETY: freed once.
    unsafe { felix_sharded_subscription_free(subscription) };
}

unsafe extern "C" fn done(data: *mut c_void, status: FelixStatus, message: *const c_char) {
    saw(data, status, message, 0);
}

unsafe extern "C" fn polled_group(
    data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    _records: *const FelixGroupRecord,
    _count: usize,
) {
    saw(data, status, message, 0);
}

unsafe extern "C" fn trimmed_cb(
    data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    _outcome: *const FelixTrimOutcome,
) {
    saw(data, status, message, 0);
}

fn vanishing_group() -> StubBroker {
    StubBroker::start(Script {
        publish: OnPublish::Vanish,
        subscribe: OnSubscribe::Disconnect,
        group: OnGroup::Vanish,
        durable: true,
    })
}

#[test]
fn lost_group_writes_and_trims_report_outcome_unknown_while_poll_reports_connection() {
    let broker = vanishing_group();
    let client = connect(&broker);
    let ack = call(|data| {
        // SAFETY: live client, NUL-terminated literals, and callback for `data`.
        unsafe {
            felix_client_group_ack(
                client.0,
                c"t1".as_ptr(),
                c"default".as_ptr(),
                c"orders".as_ptr(),
                0,
                c"g".as_ptr(),
                1,
                ptr::null(),
                Some(done),
                data,
            )
        }
    });
    assert_eq!(ack.status, FELIX_STATUS_OUTCOME_UNKNOWN, "{ack:?}");

    let broker = vanishing_group();
    let client = connect(&broker);
    let trim = call(|data| {
        // SAFETY: live client, NUL-terminated literals, null headers with length 0, and callback for `data`.
        unsafe {
            felix_client_trim_before(
                client.0,
                c"t1".as_ptr(),
                c"default".as_ptr(),
                c"orders".as_ptr(),
                0,
                1,
                1,
                ptr::null(),
                0,
                ptr::null(),
                Some(trimmed_cb),
                data,
            )
        }
    });
    assert_eq!(trim.status, FELIX_STATUS_OUTCOME_UNKNOWN, "{trim:?}");

    let broker = vanishing_group();
    let client = connect(&broker);
    let poll = call(|data| {
        // SAFETY: live client, NUL-terminated literals, and callback for `data`.
        unsafe {
            felix_client_group_poll(
                client.0,
                c"t1".as_ptr(),
                c"default".as_ptr(),
                c"orders".as_ptr(),
                0,
                c"g".as_ptr(),
                1,
                0,
                0,
                ptr::null(),
                false,
                ptr::null(),
                Some(polled_group),
                data,
            )
        }
    });
    assert_eq!(poll.status, FELIX_STATUS_CONNECTION, "{poll:?}");
}
