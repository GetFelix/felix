//! The binary operation vectors against the codec, both ways.
//!
//! `tests/vectors/binary_operations.json` was written from the layout in
//! `docs/protocol.md`, not by this encoder. Its `cache_put` and `group_poll`
//! frames are the two the page spells out byte by byte.

use std::fs;

use bytes::Bytes;
use felix_wire::binary::{
    CacheChange, CacheName, ExpectedVersion, GroupName, Identity, OpAnswer, OpRequest,
    PutCondition, decode_op_answer, decode_op_request, encode_op_answer, encode_op_request,
};
use felix_wire::{ErrorCode, ErrorDetail, Frame, GroupRecord, LeaseToken, RetryClass, SkipReason};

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

/// What the vector called `name` holds, or `None` for a name not known here.
fn request(name: &str) -> Option<OpRequest<'static>> {
    let (cache, key, group) = (CACHE, KEY, GROUP);
    let put = |value: &'static [u8], ttl_ms, condition| OpRequest::CachePut {
        cache,
        key,
        value: Bytes::from_static(value),
        ttl_ms,
        condition,
        lease_token: condition.is_some(),
    };
    let version_7 = ExpectedVersion {
        version: 7,
        identity: Some(cache_identity()),
    };
    let poll = |consumer: Option<&'static str>, visibility_ms| OpRequest::GroupPoll {
        group,
        max_records: 32,
        wait_ms: 1_000,
        consumer,
        reclaim: consumer.is_some(),
        visibility_ms,
    };
    let offset = 10_423;
    Some(match name {
        "cache_put" => put(b"hi", None, None),
        "cache_put_zero_ttl" => put(b"", Some(0), None),
        "cache_put_if_absent" => put(b"hi", Some(30_000), Some(PutCondition::Absent)),
        "cache_put_if_version" => put(b"hi", Some(30_000), Some(PutCondition::Version(version_7))),
        "cache_get" => OpRequest::CacheGet { cache, key },
        "cache_delete" => OpRequest::CacheDelete {
            cache,
            key,
            expected: None,
        },
        "cache_delete_if_version" => OpRequest::CacheDelete {
            cache,
            key,
            expected: Some(version_7),
        },
        "counter_add" => OpRequest::CounterAdd {
            cache,
            key,
            delta: -3,
        },
        "counter_get" => OpRequest::CounterGet { cache, key },
        "group_poll" => poll(None, None),
        "group_poll_named" => poll(Some("worker-1"), Some(300_000)),
        "group_ack" => OpRequest::GroupAck {
            group,
            identity: None,
            offset,
        },
        "group_ack_identity" => OpRequest::GroupAck {
            group,
            identity: Some(group_identity()),
            offset,
        },
        "group_nack" => OpRequest::GroupNack {
            group,
            identity: None,
            offset,
            delay_ms: None,
            attempts: None,
        },
        "group_nack_delayed" => OpRequest::GroupNack {
            group,
            identity: Some(group_identity()),
            offset,
            delay_ms: Some(5_000),
            attempts: Some(2),
        },
        "group_extend" => OpRequest::GroupExtend {
            group,
            identity: Some(group_identity()),
            offset,
            attempts: 2,
            extend_ms: 60_000,
        },
        "group_dead_letter" => OpRequest::GroupDeadLetter {
            group,
            identity: None,
            offset,
        },
        _ => return None,
    })
}

fn answer(name: &str) -> Option<OpAnswer> {
    let value = |value: Option<&'static [u8]>, version, identity| OpAnswer::CacheValue {
        value: value.map(Bytes::from_static),
        version,
        identity,
    };
    let leader = |addr: Option<&str>| OpAnswer::NotLeader {
        node_id: "broker-b".to_string(),
        addr: addr.map(str::to_string),
        generation: 7,
    };
    let record = |offset, attempts, payload: &'static [u8]| GroupRecord {
        offset,
        payload: Bytes::from_static(payload),
        attempts,
        skipped_before: 0,
        skipped_reason: None,
        publisher: None,
        timestamp_micros: None,
        term: Some(5),
    };
    let change = |offset, value: Option<&'static [u8]>| CacheChange {
        key: KEY.to_string(),
        value: value.map(Bytes::from_static),
        offset,
        expires_at_millis: None,
        skipped_before: 0,
        skipped_reason: None,
    };
    Some(match name {
        "ok" => OpAnswer::Ok,
        "cache_value" => value(Some(b"hi"), Some(7), Some(cache_identity())),
        "cache_value_empty" => value(Some(b""), None, None),
        "cache_value_missing" => value(None, None, None),
        "condition_result" => OpAnswer::CacheConditionResult {
            applied: true,
            version: Some(8),
            identity: Some(cache_identity()),
            lease_token: Some(LeaseToken {
                token: "lease.token".to_string(),
                expires_at: 1_893_456_000,
            }),
            lease_refused: None,
        },
        "condition_result_refused" => OpAnswer::CacheConditionResult {
            applied: false,
            version: Some(9),
            identity: Some(cache_identity()),
            lease_token: None,
            lease_refused: None,
        },
        "condition_result_no_lease" => OpAnswer::CacheConditionResult {
            applied: true,
            version: Some(8),
            identity: None,
            lease_token: None,
            lease_refused: Some("not_granted".to_string()),
        },
        "counter_value" => OpAnswer::CounterValue(Some(-3)),
        "counter_value_missing" => OpAnswer::CounterValue(None),
        "group_records_empty" => OpAnswer::GroupRecords {
            identity: None,
            term: None,
            records: Vec::new(),
        },
        "group_records" => OpAnswer::GroupRecords {
            identity: Some(group_identity()),
            term: Some(5),
            records: vec![
                record(10_423, 1, b"one"),
                GroupRecord {
                    skipped_before: 3,
                    skipped_reason: Some(SkipReason::LostInReform),
                    publisher: Some("alice".to_string()),
                    timestamp_micros: Some(1_766_448_000_000_000),
                    ..record(10_427, 2, b"two")
                },
            ],
        },
        "group_extended" => OpAnswer::GroupExtended { visible_ms: 60_000 },
        "not_leader" => leader(Some("10.0.0.5:5000")),
        "not_leader_no_addr" => leader(None),
        "error" => OpAnswer::Error {
            message: "another cache".to_string(),
            code: ErrorCode::StaleIdentity,
            retry: RetryClass::Fatal,
            detail: None,
        },
        "error_detail" => OpAnswer::Error {
            message: "moving".to_string(),
            code: ErrorCode::ShardUnavailable,
            retry: RetryClass::Retry,
            detail: Some(ErrorDetail {
                reason: Some("moving".to_string()),
                retry_after_ms: Some(250),
                limit_bytes: Some(16_777_216),
            }),
        },
        "cache_changes" => OpAnswer::CacheChanges(vec![
            change(100, Some(b"hi")),
            change(101, None),
            CacheChange {
                expires_at_millis: Some(1_893_456_000_000),
                skipped_before: 3,
                skipped_reason: Some(SkipReason::Removed),
                ..change(105, Some(b""))
            },
        ]),
        _ => return None,
    })
}

fn cache_identity() -> Identity {
    Identity::new(&0x1122_3344_5566_7788u64.to_be_bytes()).unwrap()
}

/// The stream's incarnation, then the creation token's term, index and origin.
fn group_identity() -> Identity {
    let mut bytes = Vec::new();
    for part in [0x1122_3344_5566_7788u64, 3, 41] {
        bytes.extend(part.to_be_bytes());
    }
    bytes.push(1);
    Identity::new(&bytes).unwrap()
}

#[test]
fn every_operation_vector_matches_the_codec_both_ways() {
    let contents = fs::read_to_string("tests/vectors/binary_operations.json").unwrap();
    let file: serde_json::Value = serde_json::from_str(&contents).unwrap();
    let vectors = file["operations"].as_array().unwrap();
    assert_eq!(vectors.len(), 34, "a vector was added or lost");
    for vector in vectors {
        let name = vector["name"].as_str().unwrap();
        let id = vector["request_id"].as_u64().unwrap();
        let bytes = Bytes::from(hex_to_bytes(vector["frame_hex"].as_str().unwrap()));
        let frame = Frame::decode(bytes.clone()).unwrap();
        assert_eq!(frame.encode(), bytes, "{name}: bytes after the frame");
        assert_eq!(frame.header.flags, 0x8000, "{name}");
        assert_eq!(u64::from(frame.payload[4]), vector["op"], "{name}");
        assert_eq!(u64::from(frame.payload[5]), vector["op_flags"], "{name}");
        match vector["direction"].as_str().unwrap() {
            "request" => {
                let expected =
                    request(name).unwrap_or_else(|| panic!("{name} is not in the table"));
                assert_eq!(encode_op_request(id, &expected).unwrap(), bytes, "{name}");
                assert_eq!(decode_op_request(&frame).unwrap(), (id, expected), "{name}");
                assert!(decode_op_answer(&frame).is_err(), "{name}");
            }
            "answer" => {
                let expected = answer(name).unwrap_or_else(|| panic!("{name} is not in the table"));
                assert_eq!(encode_op_answer(id, &expected).unwrap(), bytes, "{name}");
                assert_eq!(decode_op_answer(&frame).unwrap(), (id, expected), "{name}");
                assert!(decode_op_request(&frame).is_err(), "{name}");
            }
            other => panic!("{name} has direction {other}"),
        }
    }
}

fn hex_to_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
        .collect()
}
