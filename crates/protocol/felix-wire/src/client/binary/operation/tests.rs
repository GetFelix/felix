use bytes::Bytes;

use super::*;
use crate::client::binary::{
    decode_acked_publish_batch, decode_event_batch, decode_publish_batch, decode_shared_event_batch,
};
use crate::{
    BROKER_BASELINE_FLAGS_EXT, ErrorCode, ErrorDetail, FLAG_BINARY_EVENT_BATCH,
    FLAG_BINARY_EVENT_BATCH_SHARED, FLAG_BINARY_PUBLISH_ACKED, FLAG_BINARY_PUBLISH_BATCH,
    FrameHeader, GroupRecord, KNOWN_EXT_FLAGS, LeaseToken, Message, RetryClass, SkipReason,
};

const CACHE: CacheName<'_> = CacheName {
    tenant_id: "acme",
    namespace: "canvas",
    cache: "boards",
};
const GROUP: GroupName<'_> = GroupName {
    tenant_id: "acme",
    namespace: "default",
    stream: "jobs",
    shard: 0,
    group: "workers",
};
const KEY: &str = "board-42/cursor/7";

/// The op flags the design gives each request, and whether its body has a
/// fixed end rather than running to the end of the frame.
const REQUEST_OPS: &[(u8, u8, bool)] = &[
    (0x10, 0x8f, false),
    (0x11, 0x00, false),
    (0x12, 0x84, false),
    (0x13, 0x00, false),
    (0x14, 0x00, false),
    (0x20, 0x07, true),
    (0x21, 0x80, true),
    (0x22, 0x83, true),
    (0x23, 0x80, true),
    (0x24, 0x80, true),
];
/// The same for the answers. A cache value runs to the end only when found.
const ANSWER_OPS: &[(u8, u8)] = &[
    (0x80, 0x00),
    (0x82, 0x07),
    (0x83, 0x1f),
    (0x84, 0x01),
    (0x85, 0x03),
    (0x86, 0x00),
    (0x8e, 0x00),
    (0x8f, 0x00),
    (0x90, 0x00),
];

fn cache_identity() -> Identity {
    Identity::new(&[0xc1; 8]).unwrap()
}

fn group_identity() -> Identity {
    Identity::new(&[0xd2; 25]).unwrap()
}

/// Every request with each optional field present and absent.
fn requests() -> Vec<OpRequest<'static>> {
    let version = |identity| ExpectedVersion {
        version: 7,
        identity,
    };
    let mut all = Vec::new();
    for ttl_ms in [None, Some(0), Some(30_000)] {
        for (condition, lease_token) in [
            (None, false),
            (Some(PutCondition::Absent), false),
            (Some(PutCondition::Absent), true),
            (Some(PutCondition::Version(version(None))), false),
            (
                Some(PutCondition::Version(version(Some(cache_identity())))),
                true,
            ),
        ] {
            for value in [&b""[..], b"hi"] {
                all.push(OpRequest::CachePut {
                    cache: CACHE,
                    key: KEY,
                    value: Bytes::from_static(value),
                    ttl_ms,
                    condition,
                    lease_token,
                });
            }
        }
    }
    all.push(OpRequest::CacheGet {
        cache: CACHE,
        key: KEY,
    });
    for expected in [
        None,
        Some(version(None)),
        Some(version(Some(cache_identity()))),
    ] {
        all.push(OpRequest::CacheDelete {
            cache: CACHE,
            key: KEY,
            expected,
        });
    }
    for delta in [i64::MIN, -1, 0, i64::MAX] {
        all.push(OpRequest::CounterAdd {
            cache: CACHE,
            key: KEY,
            delta,
        });
    }
    all.push(OpRequest::CounterGet {
        cache: CACHE,
        key: KEY,
    });
    for consumer in [None, Some("worker-1")] {
        for reclaim in [false, true] {
            for visibility_ms in [None, Some(300_000)] {
                all.push(OpRequest::GroupPoll {
                    group: GROUP,
                    max_records: 32,
                    wait_ms: 1_000,
                    consumer,
                    reclaim,
                    visibility_ms,
                });
            }
        }
    }
    for identity in [None, Some(group_identity())] {
        all.push(OpRequest::GroupAck {
            group: GROUP,
            identity,
            offset: 10_423,
        });
        for delay_ms in [None, Some(5_000)] {
            for attempts in [None, Some(2)] {
                all.push(OpRequest::GroupNack {
                    group: GROUP,
                    identity,
                    offset: 10_423,
                    delay_ms,
                    attempts,
                });
            }
        }
        all.push(OpRequest::GroupExtend {
            group: GROUP,
            identity,
            offset: 10_423,
            attempts: 2,
            extend_ms: 60_000,
        });
        all.push(OpRequest::GroupDeadLetter {
            group: GROUP,
            identity,
            offset: 10_423,
        });
    }
    all
}

fn record(payload: &'static [u8], term: Option<u64>) -> GroupRecord {
    GroupRecord {
        offset: 10_423,
        payload: Bytes::from_static(payload),
        attempts: 1,
        skipped_before: 0,
        skipped_reason: None,
        publisher: None,
        timestamp_micros: None,
        term,
    }
}

fn change(value: Option<&'static [u8]>) -> CacheChange {
    CacheChange {
        key: KEY.to_string(),
        value: value.map(Bytes::from_static),
        offset: 100,
        expires_at_millis: None,
        skipped_before: 0,
        skipped_reason: None,
    }
}

fn error(detail: Option<ErrorDetail>) -> OpAnswer {
    OpAnswer::Error {
        message: "moving".to_string(),
        code: ErrorCode::ShardUnavailable,
        retry: RetryClass::Retry,
        detail,
    }
}

/// Every answer with each optional field present and absent.
fn answers() -> Vec<OpAnswer> {
    let mut all = vec![
        OpAnswer::Ok,
        OpAnswer::CounterValue(None),
        OpAnswer::CounterValue(Some(0)),
        OpAnswer::CounterValue(Some(i64::MIN)),
        OpAnswer::GroupExtended { visible_ms: 60_000 },
        error(None),
        error(Some(ErrorDetail {
            reason: Some("moving".to_string()),
            retry_after_ms: None,
            limit_bytes: None,
        })),
        error(Some(ErrorDetail {
            reason: None,
            retry_after_ms: Some(250),
            limit_bytes: Some(16 << 20),
        })),
        OpAnswer::CacheChanges(Vec::new()),
        OpAnswer::CacheChanges(vec![
            change(Some(b"hi")),
            change(None),
            CacheChange {
                expires_at_millis: Some(1_893_456_000_000),
                skipped_before: 3,
                skipped_reason: Some(SkipReason::Removed),
                ..change(Some(b""))
            },
        ]),
    ];
    for addr in [None, Some("10.0.0.5:5000".to_string())] {
        all.push(OpAnswer::NotLeader {
            node_id: "broker-b".to_string(),
            addr,
            generation: 7,
        });
    }
    for identity in [None, Some(cache_identity())] {
        for version in [None, Some(7)] {
            for value in [None, Some(&b""[..]), Some(b"hi")] {
                all.push(OpAnswer::CacheValue {
                    value: value.map(Bytes::from_static),
                    version,
                    identity,
                });
            }
            for applied in [false, true] {
                for (lease_token, lease_refused) in [
                    (None, None),
                    (None, Some("not_granted".to_string())),
                    (
                        Some(LeaseToken {
                            token: "lease.token".to_string(),
                            expires_at: 1_893_456_000,
                        }),
                        None,
                    ),
                ] {
                    all.push(OpAnswer::CacheConditionResult {
                        applied,
                        version,
                        identity,
                        lease_token,
                        lease_refused,
                    });
                }
            }
        }
    }
    for identity in [None, Some(group_identity())] {
        for term in [None, Some(5)] {
            all.push(OpAnswer::GroupRecords {
                identity,
                term,
                records: Vec::new(),
            });
            let mut records = vec![record(b"one", term), record(b"", term)];
            for (reason, publisher, timestamp_micros) in [
                (Some(SkipReason::LostInReform), None, None),
                (Some(SkipReason::Unknown), Some("alice"), Some(1)),
                (None, Some(""), Some(0)),
            ] {
                records.push(GroupRecord {
                    skipped_before: if reason.is_some() { 3 } else { 0 },
                    skipped_reason: reason,
                    publisher: publisher.map(str::to_string),
                    timestamp_micros,
                    ..record(b"two", term)
                });
            }
            all.push(OpAnswer::GroupRecords {
                identity,
                term,
                records,
            });
        }
    }
    all
}

fn frame(bytes: Bytes) -> Frame {
    Frame::decode(bytes).expect("an encoded operation is a frame")
}

/// A frame of `payload` with the flags of an operation.
fn raw(payload: &[u8]) -> Frame {
    Frame::new(FLAG_EXTENDED, Bytes::copy_from_slice(payload)).unwrap()
}

/// An operation's payload from its parts.
fn op(op: u8, flags: u8, body: &[u8]) -> Vec<u8> {
    let mut payload = EXT_BINARY_OP.to_be_bytes().to_vec();
    payload.extend([op, flags]);
    payload.extend(1042u64.to_be_bytes());
    payload.extend(body);
    payload
}

fn request_len(request: &OpRequest<'_>) -> usize {
    encode_op_request(1042, request).unwrap().len()
}

fn answer_len(answer: &OpAnswer) -> usize {
    encode_op_answer(1042, answer).unwrap().len()
}

fn is_invalid<T: std::fmt::Debug>(result: Result<T>, why: &str) -> bool {
    matches!(result, Err(Error::InvalidOperation(said)) if said == why)
}

#[test]
fn requests_round_trip() {
    for request in requests() {
        let bytes = encode_op_request(1042, &request).unwrap();
        let frame = frame(bytes.clone());
        assert_eq!(decode_op_request(&frame).unwrap(), (1042, request.clone()));
        assert_eq!(peek_op_request_id(&frame), Some(1042));
        let (id, decoded) = decode_op_request(&frame).unwrap();
        assert_eq!(encode_op_request(id, &decoded).unwrap(), bytes);
    }
}

#[test]
fn answers_round_trip() {
    for answer in answers() {
        let bytes = encode_op_answer(u64::MAX, &answer).unwrap();
        let frame = frame(bytes.clone());
        let (id, decoded) = decode_op_answer(&frame).unwrap();
        assert_eq!((id, &decoded), (u64::MAX, &answer));
        assert_eq!(encode_op_answer(id, &decoded).unwrap(), bytes);
    }
}

/// The binary column of "Sizes against today's JSON" in the design.
#[test]
fn frames_are_the_sizes_the_design_counts() {
    let put = |len: usize| OpRequest::CachePut {
        cache: CACHE,
        key: KEY,
        value: Bytes::from(vec![0; len]),
        ttl_ms: None,
        condition: None,
        lease_token: false,
    };
    assert_eq!(request_len(&put(100)), 169);
    assert_eq!(request_len(&put(1_024)), 1_093);
    let (cache, key) = (CACHE, KEY);
    assert_eq!(request_len(&OpRequest::CacheGet { cache, key }), 65);
    let delta = 1;
    assert_eq!(
        request_len(&OpRequest::CounterAdd { cache, key, delta }),
        73
    );
    let ack = |identity| OpRequest::GroupAck {
        group: GROUP,
        identity,
        offset: 10_423,
    };
    assert_eq!(request_len(&ack(None)), 68);
    assert_eq!(request_len(&ack(Some(group_identity()))), 94);

    assert_eq!(answer_len(&OpAnswer::Ok), 26);
    let value = Some(Bytes::from(vec![0; 100]));
    let read = OpAnswer::CacheValue {
        value: value.clone(),
        version: Some(7),
        identity: Some(cache_identity()),
    };
    assert_eq!(answer_len(&read), 143);
    assert_eq!(answer_len(&OpAnswer::CounterValue(Some(1))), 34);
    let polled = |count: usize| OpAnswer::GroupRecords {
        identity: (count > 0).then(group_identity),
        term: (count > 0).then_some(5),
        records: vec![record(&[0; 100], None); count],
    };
    assert_eq!(answer_len(&polled(0)), 30);
    assert_eq!(answer_len(&polled(1)), 181);
    assert_eq!(answer_len(&polled(32)), 3_808);
    let changed = CacheChange {
        value,
        ..change(None)
    };
    assert_eq!(answer_len(&OpAnswer::CacheChanges(vec![changed])), 164);
}

/// Nothing may offer the bit before a broker serves it, and a batch that
/// carried it would be parsed as if it were not there.
#[test]
fn the_bit_is_not_offered_and_no_batch_may_carry_it() {
    assert_eq!(EXT_BINARY_OP & KNOWN_EXT_FLAGS, 0);
    assert_eq!(EXT_BINARY_OP & BROKER_BASELINE_FLAGS_EXT, 0);

    for word in [EXT_BINARY_OP, EXT_BINARY_OP | KNOWN_EXT_FLAGS] {
        let with = |flags: u16| {
            let body = [word.to_be_bytes().as_slice(), &[0; 64]].concat();
            Frame::new(FLAG_EXTENDED | flags, Bytes::from(body)).unwrap()
        };
        let refused = [
            decode_publish_batch(&with(FLAG_BINARY_PUBLISH_BATCH)).err(),
            decode_acked_publish_batch(&with(
                FLAG_BINARY_PUBLISH_BATCH | FLAG_BINARY_PUBLISH_ACKED,
            ))
            .err(),
            decode_event_batch(&with(FLAG_BINARY_EVENT_BATCH)).err(),
            decode_shared_event_batch(&with(FLAG_BINARY_EVENT_BATCH_SHARED)).err(),
        ];
        for refusal in refused {
            assert!(
                matches!(refusal, Some(Error::UnknownExtension(bits)) if bits == word),
                "{refusal:?}"
            );
        }
    }
}

/// A frame is an operation only with `FLAG_EXTENDED` alone and the one
/// extension bit alone, and it is not a JSON message.
#[test]
fn only_an_operation_frame_is_read_as_one() {
    let payload = op(0x80, 0, &[]);
    for bit in 0..15 {
        let flags = FLAG_EXTENDED | 1 << bit;
        let frame = Frame::new(flags, Bytes::from(payload.clone())).unwrap();
        assert!(matches!(decode_op_answer(&frame), Err(Error::UnknownFlags(f)) if f == flags));
        assert_eq!(peek_op_request_id(&frame), None);
    }
    let plain = Frame::new(0, Bytes::from(payload.clone())).unwrap();
    assert!(matches!(
        decode_op_answer(&plain),
        Err(Error::UnknownFlags(0))
    ));

    for word in [0, 1, 2, 3, 5, 6, 7, 8, 12, u32::MAX] {
        let mut payload = payload.clone();
        payload[..4].copy_from_slice(&word.to_be_bytes());
        assert!(
            matches!(decode_op_answer(&raw(&payload)), Err(Error::UnknownExtension(w)) if w == word)
        );
    }
    assert!(Message::decode(raw(&payload)).is_err());
}

/// The id is there as soon as the header is whole, so a request that does not
/// decode is still answered under it.
#[test]
fn a_bad_body_keeps_its_request_id() {
    for payload in [
        op(0x7f, 0, &[]),
        op(0x10, 0x40, &[]),
        op(0x10, 0, &[0xff; 3]),
        op(0x21, 0, &[]),
    ] {
        assert!(decode_op_request(&raw(&payload)).is_err());
        assert_eq!(peek_op_request_id(&raw(&payload)), Some(1042));
    }
    let header = op(0x80, 0, &[]);
    for len in 0..header.len() {
        let short = raw(&header[..len]);
        assert!(matches!(decode_op_request(&short), Err(Error::Incomplete)));
        assert_eq!(peek_op_request_id(&short), None);
    }
}

/// An op this version does not have, and an answer where a request belongs.
#[test]
fn an_unknown_op_is_refused() {
    for code in 0..=u8::MAX {
        let payload = op(code, 0, &[]);
        let unknown = |refused: Option<Error>| matches!(refused, Some(Error::UnknownOperation(c)) if c == code);
        let request = REQUEST_OPS.iter().any(|(known, ..)| *known == code);
        let answer = ANSWER_OPS.iter().any(|(known, _)| *known == code);
        assert_eq!(unknown(decode_op_request(&raw(&payload)).err()), !request);
        assert_eq!(unknown(decode_op_answer(&raw(&payload)).err()), !answer);
    }
}

/// Each op refuses every flag the design does not give it, whatever follows.
#[test]
fn a_flag_an_op_does_not_define_is_refused() {
    let refused = |error: Option<Error>, code: u8, undefined: u8| {
        matches!(
            error,
            Some(Error::UnknownOperationFlags { op, flags }) if op == code && flags == undefined
        )
    };
    for flags in 0..=u8::MAX {
        for &(code, defined, _) in REQUEST_OPS {
            let result = decode_op_request(&raw(&op(code, flags, &[]))).err();
            let undefined = flags & !defined;
            assert_eq!(
                refused(result, code, undefined),
                undefined != 0,
                "op {code:#04x} flags {flags:#04x}"
            );
        }
        for &(code, defined) in ANSWER_OPS {
            let result = decode_op_answer(&raw(&op(code, flags, &[]))).err();
            let undefined = flags & !defined;
            assert_eq!(
                refused(result, code, undefined),
                undefined != 0,
                "op {code:#04x} flags {flags:#04x}"
            );
        }
    }
}

#[test]
fn contradictory_put_and_delete_flags_are_refused() {
    let body = [0; 64];
    let decode = |code, flags| decode_op_request(&raw(&op(code, flags, &body))).map(|_| ());
    assert!(is_invalid(decode(0x10, 0x06), "a put has two conditions"));
    assert!(is_invalid(
        decode(0x10, 0x08),
        "a lease token needs a condition"
    ));
    for flags in [0x80, 0x82] {
        assert!(is_invalid(
            decode(0x10, flags),
            "an identity needs a version"
        ));
    }
    assert!(is_invalid(
        decode(0x12, 0x80),
        "an identity needs a version"
    ));

    let alone = OpRequest::CachePut {
        cache: CACHE,
        key: KEY,
        value: Bytes::new(),
        ttl_ms: None,
        condition: None,
        lease_token: true,
    };
    assert!(is_invalid(
        encode_op_request(1, &alone),
        "a lease token needs a condition"
    ));
}

/// A client told both would not know whether it holds the lease.
#[test]
fn a_lease_both_given_and_refused_is_refused() {
    const WHY: &str = "a lease token was both given and refused";
    // An expiry, a token and a reason, so only the flags are at fault.
    let body = [&[0; 8][..], &[0, 1, b't'], &[0, 1, b'r']].concat();
    for others in [0x00, 0x01] {
        let decode = |flags: u8| decode_op_answer(&raw(&op(0x83, others | flags, &body)));
        assert!(is_invalid(decode(0x0c), WHY));
    }
    decode_op_answer(&raw(&op(0x83, 0x05, &body[..11]))).unwrap();
    decode_op_answer(&raw(&op(0x83, 0x09, &body[11..]))).unwrap();

    let both = OpAnswer::CacheConditionResult {
        applied: true,
        version: None,
        identity: None,
        lease_token: Some(LeaseToken {
            token: "t".to_string(),
            expires_at: 1,
        }),
        lease_refused: Some("r".to_string()),
    };
    assert!(is_invalid(encode_op_answer(1, &both), WHY));
}

/// Cut anywhere, a body is refused or, where it runs to the end of the frame,
/// reads as the shorter one it now is.
#[test]
fn a_truncated_body_is_never_misread() {
    for request in requests() {
        let whole = frame(encode_op_request(1, &request).unwrap()).payload;
        let fixed = REQUEST_OPS.iter().any(|op| op.0 == whole[4] && op.2);
        for len in 0..whole.len() {
            let cut = raw(&whole[..len]);
            if let Ok((id, read)) = decode_op_request(&cut) {
                assert!(!fixed, "{request:?} cut to {len} read as {read:?}");
                assert_eq!(encode_op_request(id, &read).unwrap(), cut.encode());
            }
        }
    }
    for answer in answers() {
        let whole = frame(encode_op_answer(1, &answer).unwrap()).payload;
        let open_ended = matches!(answer, OpAnswer::CacheValue { value: Some(_), .. });
        for len in 0..whole.len() {
            let cut = raw(&whole[..len]);
            if let Ok((id, read)) = decode_op_answer(&cut) {
                assert!(open_ended, "{answer:?} cut to {len} read as {read:?}");
                assert_eq!(encode_op_answer(id, &read).unwrap(), cut.encode());
            }
        }
    }
}

#[test]
fn bytes_after_a_fixed_body_are_refused() {
    let longer = |bytes: Bytes| raw(&[&frame(bytes).payload[..], &[0]].concat());
    const LEFT: &str = "bytes left after the body";
    for request in requests() {
        let extended = longer(encode_op_request(1, &request).unwrap());
        if REQUEST_OPS
            .iter()
            .any(|op| op.0 == extended.payload[4] && op.2)
        {
            assert!(
                is_invalid(decode_op_request(&extended), LEFT),
                "{request:?}"
            );
        }
    }
    for answer in answers() {
        if !matches!(answer, OpAnswer::CacheValue { value: Some(_), .. }) {
            let extended = longer(encode_op_answer(1, &answer).unwrap());
            assert!(is_invalid(decode_op_answer(&extended), LEFT), "{answer:?}");
        }
    }
}

/// The check comes with the count, before a buffer can be sized by it. Through
/// a decoder the two look alike: the entries run out either way.
#[test]
fn a_count_is_checked_as_it_is_read() {
    let count = |count: u32, left: usize| {
        let body = Bytes::from([&count.to_be_bytes()[..], &vec![0; left]].concat());
        Reader::new(&body).count(17)
    };
    assert!(matches!(count(2, 33), Err(Error::Incomplete)));
    assert!(matches!(count(u32::MAX, 34), Err(Error::Incomplete)));
    assert_eq!(count(2, 34).unwrap(), 2);
}

/// A count is a stranger's number until it is checked against the bytes left.
#[test]
fn a_count_the_body_cannot_hold_is_refused() {
    for (code, smallest) in [(0x85, 17), (0x90, 13)] {
        for count in [2, 1 << 20, u32::MAX] {
            let body = [&count.to_be_bytes()[..], &vec![0; 2 * smallest - 1]].concat();
            let refused = decode_op_answer(&raw(&op(code, 0, &body)));
            assert!(matches!(refused, Err(Error::Incomplete)), "{refused:?}");
        }
        // Two of the smallest there are do fit.
        let body = [&2u32.to_be_bytes()[..], &vec![0; 2 * smallest]].concat();
        decode_op_answer(&raw(&op(code, 0, &body))).unwrap();
    }
}

/// A length one past what is left, for a name, an identity, a key and a payload.
#[test]
fn a_length_past_the_end_is_refused() {
    let names = [0, 1, b't', 0, 1, b'n', 0, 1, b'c'];
    let with = |rest: &[u8]| [&names[..], rest].concat();
    for (code, flags, body) in [
        (0x11, 0, vec![0xff, 0xff, b't']),
        (0x10, 0x84, with(&[9, 0, 0, 0, 0, 0, 0, 0, 0])),
        (0x10, 0, with(&[0xff, 0xff, 0xff, 0xff, b'k'])),
        (0x10, 0, with(&[0, 0, 0, 2, b'k'])),
    ] {
        let refused = decode_op_request(&raw(&op(code, flags, &body))).map(|_| ());
        assert!(matches!(refused, Err(Error::Incomplete)), "{refused:?}");
    }
    let mut record = [0; 4 + 17].to_vec();
    record[3] = 1;
    record[4 + 13..].copy_from_slice(&u32::MAX.to_be_bytes());
    let refused = decode_op_answer(&raw(&op(0x85, 0, &record)));
    assert!(matches!(refused, Err(Error::Incomplete)), "{refused:?}");
}

#[test]
fn text_that_is_not_utf8_is_refused() {
    // One bad byte in each place text can be.
    let cases: &[(u8, u8, &[u8])] = &[
        (0x11, 0, &[0, 1, 0xff, 0, 0, 0, 0]),
        (0x11, 0, &[0, 0, 0, 1, 0xff, 0, 0]),
        (0x11, 0, &[0, 0, 0, 0, 0, 1, 0xff]),
        (0x11, 0, &[0, 0, 0, 0, 0, 0, 0xff]),
        (0x10, 0, &[0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xff]),
        (0x24, 0, &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xff]),
    ];
    for (code, flags, body) in cases {
        let refused = decode_op_request(&raw(&op(*code, *flags, body))).map(|_| ());
        assert!(matches!(refused, Err(Error::InvalidUtf8)), "{refused:?}");
    }
    let mut poll = [0; 12 + 12].to_vec();
    poll.extend([1, 0xff]);
    let refused = decode_op_request(&raw(&op(0x20, 1, &poll))).map(|_| ());
    assert!(matches!(refused, Err(Error::InvalidUtf8)), "{refused:?}");

    let refused = decode_op_answer(&raw(&op(0x8e, 0, &[0, 1, 0xff])));
    assert!(matches!(refused, Err(Error::InvalidUtf8)), "{refused:?}");
}

#[test]
fn an_identity_is_1_to_64_bytes() {
    const WHY: &str = "identity is not 1 to 64 bytes";
    assert!(is_invalid(Identity::new(&[]), WHY));
    assert!(is_invalid(Identity::new(&[1; 65]), WHY));
    for len in [1, 64] {
        assert_eq!(
            Identity::new(&vec![1; len]).unwrap().as_bytes(),
            vec![1; len]
        );
    }
    // And as an ack carries it.
    let ack = |len: u8| {
        let body = [&[0; 12][..], &[len], &vec![1; usize::from(len)], &[0; 8]].concat();
        decode_op_request(&raw(&op(0x21, 0x80, &body))).map(|_| ())
    };
    assert!(is_invalid(ack(0), WHY));
    assert!(is_invalid(ack(65), WHY));
    ack(1).unwrap();
    ack(64).unwrap();
}

#[test]
fn an_entry_with_unknown_flags_or_an_empty_skip_is_refused() {
    for code in [0x85, 0x90] {
        for bit in 3..8 {
            let mut body = [0; 64];
            body[3] = 1;
            body[4] = 1 << bit;
            let refused = decode_op_answer(&raw(&op(code, 0, &body)));
            assert!(
                matches!(refused, Err(Error::InvalidOperation(why)) if why.starts_with("unknown")),
                "{refused:?}"
            );
        }
    }
    for (code, skipped) in [(0x85, 0x01), (0x90, 0x04)] {
        let mut body = [0; 64];
        body[3] = 1;
        body[4] = skipped;
        let refused = decode_op_answer(&raw(&op(code, 0, &body)));
        assert!(is_invalid(refused, "a skip of no offsets"));
    }
}

/// A newer broker's codes do not cost a client the answer, and a skip it
/// cannot name is never read as a removal.
#[test]
fn an_unknown_code_or_skip_reason_still_decodes() {
    let body = [&[0x01, 0x2c, 9][..], &[0; 20]].concat();
    let (_, answer) = decode_op_answer(&raw(&op(0x8f, 0, &body))).unwrap();
    let OpAnswer::Error { code, retry, .. } = answer else {
        panic!("{answer:?}");
    };
    assert_eq!(code, ErrorCode::Unknown("code_300".to_string()));
    assert_eq!(retry, RetryClass::Fatal);

    let mut body = vec![0, 0, 0, 1, 0x01];
    body.extend([0; 12]);
    body.extend(3u64.to_be_bytes());
    body.push(77);
    body.extend([0; 4]);
    let (_, answer) = decode_op_answer(&raw(&op(0x85, 0, &body))).unwrap();
    let OpAnswer::GroupRecords { records, .. } = answer else {
        panic!("{answer:?}");
    };
    assert_eq!(records[0].skipped_before, 3);
    assert_eq!(records[0].skipped_reason, Some(SkipReason::Unknown));

    // Nor does a broker that gives no reason get read as saying so.
    let unnamed = GroupRecord {
        skipped_before: 1,
        ..record(b"", None)
    };
    let answer = OpAnswer::GroupRecords {
        identity: None,
        term: None,
        records: vec![unnamed],
    };
    let bytes = encode_op_answer(1, &answer).unwrap();
    let (_, answer) = decode_op_answer(&frame(bytes)).unwrap();
    let OpAnswer::GroupRecords { records, .. } = answer else {
        panic!("{answer:?}");
    };
    assert_eq!(records[0].skipped_reason, Some(SkipReason::Unknown));
}

/// All the records of an answer were served in one term, which it carries once.
#[test]
fn a_record_of_another_term_is_not_encoded() {
    let answer = |term, of| OpAnswer::GroupRecords {
        identity: None,
        term,
        records: vec![record(b"", of)],
    };
    for (term, of) in [(Some(5), Some(4)), (None, Some(4))] {
        let refused = encode_op_answer(1, &answer(term, of));
        assert!(is_invalid(refused, "a record of another term"));
    }
    encode_op_answer(1, &answer(Some(5), None)).unwrap();
}

#[test]
fn text_too_long_for_its_length_is_not_encoded() {
    let long = "x".repeat(usize::from(u16::MAX) + 1);
    let get = |cache| {
        let cache = CacheName { cache, ..CACHE };
        encode_op_request(1, &OpRequest::CacheGet { cache, key: "" })
    };
    assert!(matches!(get(&long), Err(Error::FrameTooLarge)));
    get(&long[1..]).unwrap();

    let poll = |consumer| {
        let request = OpRequest::GroupPoll {
            group: GROUP,
            max_records: 1,
            wait_ms: 0,
            consumer: Some(consumer),
            reclaim: false,
            visibility_ms: None,
        };
        encode_op_request(1, &request)
    };
    assert!(matches!(poll(&long[..256]), Err(Error::FrameTooLarge)));
    poll(&long[..255]).unwrap();
}

/// Values, payloads and names are read in place.
#[test]
fn decoding_copies_no_value() {
    let within = |frame: &Frame, part: &[u8]| {
        let whole = frame.payload.as_ptr_range();
        let part = part.as_ptr_range();
        whole.start <= part.start && part.end <= whole.end
    };
    let put = OpRequest::CachePut {
        cache: CACHE,
        key: KEY,
        value: Bytes::from_static(b"value"),
        ttl_ms: None,
        condition: None,
        lease_token: false,
    };
    let put = frame(encode_op_request(1, &put).unwrap());
    let (_, OpRequest::CachePut { cache, value, .. }) = decode_op_request(&put).unwrap() else {
        panic!("not a put");
    };
    assert!(within(&put, &value));
    assert!(within(&put, cache.tenant_id.as_bytes()));

    let polled = OpAnswer::GroupRecords {
        identity: None,
        term: None,
        records: vec![record(b"payload", None)],
    };
    let polled = frame(encode_op_answer(1, &polled).unwrap());
    let (_, OpAnswer::GroupRecords { records, .. }) = decode_op_answer(&polled).unwrap() else {
        panic!("not records");
    };
    assert!(within(&polled, &records[0].payload));
}

/// A lease token is a bearer secret, so an answer that is logged hides it.
#[test]
fn a_debugged_answer_does_not_show_its_lease_token() {
    let answer = OpAnswer::CacheConditionResult {
        applied: true,
        version: None,
        identity: None,
        lease_token: Some(LeaseToken {
            token: "secret".to_string(),
            expires_at: 1,
        }),
        lease_refused: None,
    };
    assert!(!format!("{answer:?}").contains("secret"));
}

#[test]
fn an_operation_starts_with_26_bytes() {
    let bytes = encode_op_answer(1042, &OpAnswer::Ok).unwrap();
    assert_eq!(bytes.len(), 26);
    let header = FrameHeader::decode(bytes.slice(..FrameHeader::LEN)).unwrap();
    assert_eq!((header.flags, header.length), (0x8000, 14));
}
