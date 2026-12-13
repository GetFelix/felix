use std::ffi::{CStr, c_char, c_void};
use std::sync::Mutex;

use super::*;
use crate::status::{FELIX_STATUS_AUTH, FELIX_STATUS_INVALID_ARGUMENT};

#[test]
fn reclaim_needs_a_consumer() {
    let failure = poll_options(None, true, 0, 0).unwrap_err();
    assert_eq!(failure.status, FELIX_STATUS_INVALID_ARGUMENT);
    assert!(failure.message.contains("reclaim"), "{}", failure.message);
}

#[test]
fn consumer_names_are_one_to_128_bytes() {
    assert!(poll_options(Some(""), false, 0, 0).is_err());
    assert!(poll_options(Some(&"x".repeat(129)), false, 0, 0).is_err());
    let options = poll_options(Some(&"x".repeat(128)), true, 0, 0).unwrap();
    let member = options.member.expect("a member");
    assert!(member.reclaim);
    assert_eq!(member.consumer.len(), 128);
}

#[test]
fn zero_visibility_is_the_brokers_own() {
    let options = poll_options(None, false, 250, 0).unwrap();
    assert_eq!(options.member, None);
    assert_eq!(options.wait, Duration::from_millis(250));
    assert_eq!(options.visibility, None);
    let options = poll_options(None, false, 0, 1500).unwrap();
    assert_eq!(options.visibility, Some(Duration::from_millis(1500)));
}

/// A settle carries only what the broker checks.
#[test]
fn a_claim_is_the_offset_and_the_attempt_count() {
    let record = claim(42, 3);
    assert_eq!((record.offset, record.attempts), (42, 3));
    assert!(record.payload.is_empty());
    assert_eq!(record.skipped_before, 0);
}

/// A record's skip reason reaches C as its code, and a record that skipped
/// nothing reads as removed.
#[test]
fn a_record_row_carries_its_skip_reason() {
    let skipped = GroupRecord {
        skipped_before: 4,
        skipped_reason: Some(felix_client::SkipReason::LostInReform),
        ..claim(9, 1)
    };
    let row = record_row(&skipped);
    assert_eq!(
        (row.skipped_before, row.skipped_reason),
        (4, crate::event::FELIX_SKIP_LOST_IN_REFORM)
    );
    assert_eq!(
        record_row(&claim(9, 1)).skipped_reason,
        crate::event::FELIX_SKIP_REMOVED
    );
}

#[test]
fn durations_saturate_instead_of_wrapping() {
    assert_eq!(millis(Duration::from_millis(1500)), 1500);
    assert_eq!(millis(Duration::MAX), u64::MAX);
}

type Row = (u64, u32, u64, Vec<u8>);

#[derive(Debug, PartialEq)]
struct Seen {
    status: FelixStatus,
    message: Option<String>,
    records: Option<Vec<Row>>,
}

unsafe extern "C" fn polled(
    user_data: *mut c_void,
    status: FelixStatus,
    message: *const c_char,
    records: *const FelixGroupRecord,
    count: usize,
) {
    // SAFETY: every test passes a live `Mutex<Vec<Seen>>`.
    let calls = unsafe { &*user_data.cast::<Mutex<Vec<Seen>>>() };
    let records = (!records.is_null()).then(|| {
        // SAFETY: `count` entries, valid while the callback runs.
        unsafe { std::slice::from_raw_parts(records, count) }
            .iter()
            .map(|r| {
                let payload = if r.payload.is_null() {
                    Vec::new()
                } else {
                    // SAFETY: `payload_len` bytes, valid during the callback.
                    unsafe { std::slice::from_raw_parts(r.payload, r.payload_len) }.to_vec()
                };
                (r.offset, r.attempts, r.skipped_before, payload)
            })
            .collect()
    });
    let message = (!message.is_null()).then(|| {
        // SAFETY: NUL-terminated, valid during the callback.
        unsafe { CStr::from_ptr(message) }
            .to_string_lossy()
            .into_owned()
    });
    calls.lock().unwrap().push(Seen {
        status,
        message,
        records,
    });
}

fn poll_record(offset: u64, attempts: u32, skipped: u64, payload: &'static [u8]) -> GroupRecord {
    GroupRecord {
        skipped_before: skipped,
        payload: Bytes::from_static(payload),
        ..claim(offset, attempts)
    }
}

#[test]
fn polled_records_keep_their_fields_and_payloads() {
    let calls = Mutex::new(Vec::<Seen>::new());
    let done = Completion::<Polled>::new(Some(polled), (&raw const calls).cast_mut().cast())
        .expect("callback is set");
    done.ok(Polled(vec![
        poll_record(5, 1, 0, b"abc"),
        poll_record(9, 2, 3, b""),
    ]));
    let calls = calls.into_inner().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].status, FELIX_STATUS_OK);
    assert_eq!(
        calls[0].records,
        Some(vec![(5, 1, 0, b"abc".to_vec()), (9, 2, 3, Vec::new())])
    );
}

/// An empty poll is a success with a count of zero, not a failure.
#[test]
fn an_empty_poll_is_ok_and_a_failure_has_no_records() {
    let calls = Mutex::new(Vec::<Seen>::new());
    let data = (&raw const calls).cast_mut().cast::<c_void>();
    Completion::<Polled>::new(Some(polled), data)
        .unwrap()
        .ok(Polled(Vec::new()));
    Completion::<Polled>::new(Some(polled), data)
        .unwrap()
        .fail(Failure {
            status: FELIX_STATUS_AUTH,
            message: "denied".to_string(),
            cursor: None,
        });
    let calls = calls.into_inner().unwrap();
    assert_eq!(calls[0].status, FELIX_STATUS_OK);
    assert_eq!(calls[0].records, Some(Vec::new()));
    assert_eq!(calls[1].status, FELIX_STATUS_AUTH);
    assert_eq!(calls[1].message.as_deref(), Some("denied"));
    assert_eq!(calls[1].records, None);
}

#[test]
fn info_rows_say_whether_there_is_a_cursor() {
    let info = |committed| {
        Described(GroupInfo {
            committed,
            tail: 10,
            in_flight: 2,
            owed: 1,
            dead_letters: 4,
            claims: felix_client::GroupClaims::Durable,
        })
        .row()
    };
    let none = info(None);
    assert!(!none.has_committed);
    assert_eq!(none.committed, 0);
    let some = info(Some(7));
    assert!(some.has_committed);
    assert_eq!(
        (
            some.committed,
            some.tail,
            some.in_flight,
            some.owed,
            some.dead_letters
        ),
        (7, 10, 2, 1, 4)
    );
}

#[test]
fn a_record_row_carries_the_publisher_and_time_when_present() {
    let record = GroupRecord {
        publisher: Some("alice".to_string()),
        timestamp_micros: Some(1_700_000_000_000_001),
        ..claim(1, 1)
    };
    let row = record_row(&record);
    assert!(!row.publisher.is_null());
    // SAFETY: `publisher_len` bytes, valid while `record` lives.
    let bytes =
        unsafe { std::slice::from_raw_parts(row.publisher.cast::<u8>(), row.publisher_len) };
    assert_eq!(bytes, b"alice");
    assert!(row.has_timestamp);
    assert_eq!(row.timestamp_micros, 1_700_000_000_000_001);
}

/// A broker that sent neither is not an error.
#[test]
fn a_record_row_without_them_reads_as_absent() {
    let row = record_row(&claim(1, 1));
    assert!(row.publisher.is_null());
    assert_eq!(row.publisher_len, 0);
    assert!(!row.has_timestamp);
    assert_eq!(row.timestamp_micros, 0);
}

#[test]
fn an_empty_publisher_in_a_record_row_is_absent() {
    let row = record_row(&GroupRecord {
        publisher: Some(String::new()),
        ..claim(1, 1)
    });
    assert!(row.publisher.is_null());
    assert_eq!(row.publisher_len, 0);
}

/// The last error on this thread, as Rust text.
fn last_error() -> String {
    let message = crate::error::felix_last_error_message();
    assert!(!message.is_null(), "a refused call leaves a message");
    // SAFETY: owned by the library until the next call on this thread.
    unsafe { CStr::from_ptr(message) }
        .to_string_lossy()
        .into_owned()
}

/// **Every group entry point refuses a null client up front**, with
/// `FELIX_STATUS_INVALID_ARGUMENT` and a message saying so, before it looks
/// at its callback or spawns anything.
#[test]
fn every_group_call_refuses_a_null_client() {
    let client = std::ptr::null();
    let (t, n, s, g) = (
        c"t".as_ptr(),
        c"ns".as_ptr(),
        c"orders".as_ptr(),
        c"g".as_ptr(),
    );
    let (cancel, user) = (std::ptr::null(), std::ptr::null_mut());
    // SAFETY (each call): every pointer is null or a NUL-terminated literal,
    // and no callback is given.
    let calls: [(&str, &dyn Fn() -> FelixStatus); 13] = [
        ("poll", &|| unsafe {
            felix_client_group_poll(
                client,
                t,
                n,
                s,
                0,
                g,
                10,
                0,
                0,
                std::ptr::null(),
                false,
                cancel,
                None,
                user,
            )
        }),
        ("ack", &|| unsafe {
            felix_client_group_ack(client, t, n, s, 0, g, 1, cancel, None, user)
        }),
        ("nack", &|| unsafe {
            felix_client_group_nack(client, t, n, s, 0, g, 1, 2, 50, cancel, None, user)
        }),
        ("dead_letter", &|| unsafe {
            felix_client_group_dead_letter(client, t, n, s, 0, g, 1, cancel, None, user)
        }),
        ("discard", &|| unsafe {
            felix_client_group_discard(client, t, n, s, 0, g, 1, cancel, None, user)
        }),
        ("redrive", &|| unsafe {
            felix_client_group_redrive(client, t, n, s, 0, g, 1, cancel, None, user)
        }),
        ("extend", &|| unsafe {
            felix_client_group_extend(client, t, n, s, 0, g, 1, 2, 500, cancel, None, user)
        }),
        ("dead_letters", &|| unsafe {
            felix_client_group_dead_letters(client, t, n, s, 0, g, cancel, None, user)
        }),
        ("seek", &|| unsafe {
            felix_client_group_seek(
                client,
                t,
                n,
                s,
                0,
                g,
                crate::subscription::FELIX_START_EARLIEST,
                0,
                cancel,
                None,
                user,
            )
        }),
        ("create", &|| unsafe {
            felix_client_group_create(
                client,
                t,
                n,
                s,
                0,
                g,
                crate::subscription::FELIX_START_OFFSET,
                9,
                cancel,
                None,
                user,
            )
        }),
        ("describe", &|| unsafe {
            felix_client_group_describe(client, t, n, s, 0, g, cancel, None, user)
        }),
        ("delete", &|| unsafe {
            felix_client_group_delete(client, t, n, s, 0, g, cancel, None, user)
        }),
        ("stream_shards", &|| unsafe {
            felix_client_stream_shards(client, t, n, s, cancel, None, user)
        }),
    ];
    for (name, call) in calls {
        // Cleared, so each message is this call's own.
        crate::error::clear_last_error();
        assert_eq!(call(), FELIX_STATUS_INVALID_ARGUMENT, "{name}");
        assert_eq!(last_error(), "client is null", "{name}");
    }
}
