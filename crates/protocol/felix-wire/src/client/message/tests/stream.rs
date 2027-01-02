use crate::{Message, StartPosition};

#[test]
fn message_event_variants() {
    // Test Event message
    let message = Message::Event {
        offset: None,
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "stream1".to_string(),
        payload: b"event data".to_vec(),
    };
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);

    // Test EventBatch message
    let message = Message::EventBatch {
        base_offset: None,
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "stream1".to_string(),
        payloads: vec![b"event1".to_vec(), b"event2".to_vec()],
    };
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);

    // Test EventStreamHello
    let message = Message::EventStreamHello {
        subscription_id: 123,
    };
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);
}

/// Without join offsets `subscribed` is the frame it always was, and an old
/// broker's frame decodes with none.
#[test]
fn subscribed_without_join_offsets_is_unchanged() {
    let plain = Message::Subscribed {
        subscription_id: 42,
        start_offset: None,
        live_offset: None,
        queue_capacity: None,
    };
    assert_eq!(
        serde_json::to_string(&plain).expect("serialize"),
        r#"{"type":"subscribed","subscription_id":42}"#
    );
    let legacy: Message =
        serde_json::from_str(r#"{"type":"subscribed","subscription_id":42}"#).expect("decode");
    assert_eq!(legacy, plain);

    let joined = Message::Subscribed {
        subscription_id: 42,
        start_offset: Some(10),
        live_offset: Some(25),
        queue_capacity: None,
    };
    let frame = joined.encode().expect("encode");
    assert_eq!(Message::decode(frame).expect("decode"), joined);
}

/// A subscribe that does not ask for a queue capacity, and the answer to it,
/// are the frames every peer sent before the field existed. One that asks
/// round-trips the request and the granted value.
#[test]
fn subscribe_queue_capacity_is_absent_unless_asked_for() {
    let plain = Message::Subscribe {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        stream: "s".to_string(),
        subscription_id: None,
        start: None,
        shard: None,
        queue_capacity: None,
        end: None,
    };
    let legacy = r#"{"type":"subscribe","tenant_id":"t","namespace":"ns","stream":"s"}"#;
    assert_eq!(serde_json::to_string(&plain).expect("serialize"), legacy);
    assert_eq!(
        serde_json::from_str::<Message>(legacy).expect("decode"),
        plain
    );

    let sized = Message::Subscribe {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        stream: "s".to_string(),
        subscription_id: None,
        start: None,
        shard: None,
        queue_capacity: Some(4096),
        end: None,
    };
    let json = serde_json::to_string(&sized).expect("serialize");
    assert!(json.ends_with(r#","queue_capacity":4096}"#), "{json}");
    let frame = sized.encode().expect("encode");
    assert_eq!(Message::decode(frame).expect("decode"), sized);

    let granted = Message::Subscribed {
        subscription_id: 1,
        start_offset: None,
        live_offset: None,
        queue_capacity: Some(2048),
    };
    assert_eq!(
        serde_json::to_string(&granted).expect("serialize"),
        r#"{"type":"subscribed","subscription_id":1,"queue_capacity":2048}"#
    );
    let frame = granted.encode().expect("encode");
    assert_eq!(Message::decode(frame).expect("decode"), granted);
}

/// `shard_moved` round-trips, and its optional fields stay off the wire when
/// absent, so a move with no hint is exactly the fields every reader knows.
#[test]
fn shard_moved_round_trips_and_omits_absent_hints() {
    let full = Message::ShardMoved {
        subscription_id: 7,
        resume_from: Some(1234),
        node_id: Some("broker-b".to_string()),
        addr: Some("10.0.0.5:5000".to_string()),
        generation: 9,
    };
    let frame = full.encode().expect("encode");
    assert_eq!(frame.header.flags, 0, "a JSON frame carries no flag bits");
    let json = std::str::from_utf8(&frame.payload).expect("utf8");
    assert_eq!(
        json,
        r#"{"type":"shard_moved","subscription_id":7,"resume_from":1234,"node_id":"broker-b","addr":"10.0.0.5:5000","generation":9}"#
    );
    assert_eq!(Message::decode(frame).expect("decode"), full);

    let bare = Message::ShardMoved {
        subscription_id: 7,
        resume_from: None,
        node_id: None,
        addr: None,
        generation: 9,
    };
    let frame = bare.encode().expect("encode");
    let json = std::str::from_utf8(&frame.payload).expect("utf8");
    assert_eq!(
        json,
        r#"{"type":"shard_moved","subscription_id":7,"generation":9}"#
    );
    assert_eq!(Message::decode(frame).expect("decode"), bare);
}

/// `subscription_lagged` is a plain JSON frame naming where to resume.
#[test]
fn subscription_lagged_round_trips() {
    let lagged = Message::SubscriptionLagged {
        subscription_id: 7,
        resume_from: 1234,
    };
    let frame = lagged.encode().expect("encode");
    assert_eq!(frame.header.flags, 0, "a JSON frame carries no flag bits");
    assert_eq!(
        std::str::from_utf8(&frame.payload).expect("utf8"),
        r#"{"type":"subscription_lagged","subscription_id":7,"resume_from":1234}"#
    );
    assert_eq!(Message::decode(frame).expect("decode"), lagged);
}

#[test]
fn a_stream_read_round_trips() {
    let request = Message::StreamRead {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "matches".to_string(),
        shard: 2,
        from: 10,
        end: Some(20),
        max_records: 5,
        max_bytes: 4096,
        request_id: 7,
    };
    let decoded = Message::decode(request.encode().expect("encode")).expect("decode");
    assert_eq!(request, decoded);

    let encoded_headers = crate::RecordHeaders {
        key: Some(bytes::Bytes::from_static(b"plant/7/temp")),
        headers: vec![(
            "felix.mqtt.qos".to_string(),
            bytes::Bytes::from_static(b"1"),
        )],
    }
    .encode()
    .expect("encode headers");

    let answer = Message::StreamRecords {
        records: vec![
            crate::StreamRecord {
                offset: 10,
                payload: bytes::Bytes::from_static(b"one"),
                publisher: Some("alice".to_string()),
                timestamp_micros: 1_700_000_000_000_000,
                headers: Some(encoded_headers.clone()),
            },
            crate::StreamRecord {
                offset: 12,
                payload: bytes::Bytes::from_static(b"two"),
                publisher: None,
                timestamp_micros: 1_700_000_000_000_001,
                headers: None,
            },
        ],
        next_offset: 13,
        request_id: 7,
    };
    let json = serde_json::to_string(&answer).expect("serialize");
    let decoded = Message::decode(answer.encode().expect("encode")).expect("decode");
    assert_eq!(answer, decoded);

    let Message::StreamRecords { records, .. } = decoded else {
        panic!("expected StreamRecords");
    };
    let first_headers = records[0]
        .record_headers()
        .expect("decode headers")
        .expect("present");
    assert_eq!(
        first_headers.key.as_deref(),
        Some(b"plant/7/temp".as_slice())
    );
    assert_eq!(
        first_headers.headers,
        vec![(
            "felix.mqtt.qos".to_string(),
            bytes::Bytes::from_static(b"1")
        )]
    );
    assert_eq!(records[1].record_headers().expect("none"), None);
    // A record without headers keeps `"headers"` off the wire for older peers.
    let parsed: serde_json::Value = serde_json::from_str(&json).expect("json");
    assert!(parsed["records"][0].get("headers").is_some());
    assert!(parsed["records"][1].get("headers").is_none());

    // Older brokers omit `"headers"`; decoding yields `None`.
    let legacy: Message = serde_json::from_str(
        r#"{"type":"stream_records","records":[{"offset":1,"payload":"YQ==","timestamp_micros":42}],"next_offset":2,"request_id":9}"#,
    )
    .expect("legacy decode");
    let Message::StreamRecords { records, .. } = legacy else {
        panic!("expected StreamRecords");
    };
    assert_eq!(records[0].headers, None);
    assert_eq!(records[0].record_headers().expect("none"), None);
}

/// The optional fields stay off the wire when unset, so the shortest request
/// is just the shard and where to start.
#[test]
fn a_stream_read_leaves_unset_bounds_out() {
    let request = Message::StreamRead {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "s".to_string(),
        shard: 0,
        from: 3,
        end: None,
        max_records: 0,
        max_bytes: 0,
        request_id: 1,
    };
    assert_eq!(
        serde_json::to_string(&request).expect("encode"),
        r#"{"type":"stream_read","tenant_id":"t1","namespace":"ns","stream":"s","shard":0,"from":3,"request_id":1}"#
    );
    let decoded: Message = serde_json::from_str(
        r#"{"type":"stream_read","tenant_id":"t1","namespace":"ns","stream":"s","shard":0,"from":3,"request_id":1}"#,
    )
    .expect("decode");
    assert_eq!(decoded, request);
}

/// `stream_deleted` is a plain JSON frame naming only the subscription.
#[test]
fn stream_deleted_round_trips() {
    let deleted = Message::StreamDeleted { subscription_id: 7 };
    let frame = deleted.encode().expect("encode");
    assert_eq!(frame.header.flags, 0, "a JSON frame carries no flag bits");
    assert_eq!(
        std::str::from_utf8(&frame.payload).expect("utf8"),
        r#"{"type":"stream_deleted","subscription_id":7}"#
    );
    assert_eq!(Message::decode(frame).expect("decode"), deleted);
}

/// `subscription_dropped` is a plain JSON frame naming only the
/// subscription: an in-memory stream has no offset to resume from.
#[test]
fn subscription_dropped_round_trips() {
    let dropped = Message::SubscriptionDropped { subscription_id: 7 };
    let frame = dropped.encode().expect("encode");
    assert_eq!(frame.header.flags, 0, "a JSON frame carries no flag bits");
    assert_eq!(
        std::str::from_utf8(&frame.payload).expect("utf8"),
        r#"{"type":"subscription_dropped","subscription_id":7}"#
    );
    assert_eq!(Message::decode(frame).expect("decode"), dropped);
}

#[test]
fn publish_width_round_trips_and_omits_modulo() {
    let modulo = Message::PublishWidth {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shards: 4,
        routing: None,
    };
    let frame = modulo.encode().expect("encode");
    let text = std::str::from_utf8(&frame.payload).expect("utf8");
    assert_eq!(
        text,
        r#"{"type":"publish_width","tenant_id":"t1","namespace":"ns","stream":"orders","shards":4}"#
    );
    assert_eq!(Message::decode(frame).expect("decode"), modulo);

    let jump = Message::PublishWidth {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shards: 8,
        routing: Some(crate::routing::ShardRouting::JumpHash),
    };
    let frame = jump.encode().expect("encode");
    assert_eq!(Message::decode(frame).expect("decode"), jump);
}

/// A subscribe without `end` is the frame every peer sent before the field
/// existed. One with it round-trips, and the frame that ends such a
/// subscription names the subscription and the bound.
#[test]
fn subscribe_end_is_absent_unless_asked_for() {
    let mut subscribe = Message::Subscribe {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        stream: "s".to_string(),
        subscription_id: None,
        start: Some(StartPosition::Offset(2)),
        shard: None,
        queue_capacity: None,
        end: None,
    };
    let json = serde_json::to_string(&subscribe).expect("serialize");
    assert!(!json.contains("end"), "{json}");
    let legacy = r#"{"type":"subscribe","tenant_id":"t","namespace":"ns","stream":"s","start":{"offset":2}}"#;
    assert_eq!(
        serde_json::from_str::<Message>(legacy).expect("decode"),
        subscribe
    );

    if let Message::Subscribe { end, .. } = &mut subscribe {
        *end = Some(9);
    }
    let json = serde_json::to_string(&subscribe).expect("serialize");
    assert!(json.ends_with(r#","end":9}"#), "{json}");
    let frame = subscribe.encode().expect("encode");
    assert_eq!(Message::decode(frame).expect("decode"), subscribe);

    let ended = Message::SubscriptionEnded {
        subscription_id: 7,
        end: 9,
    };
    assert_eq!(
        serde_json::to_string(&ended).expect("serialize"),
        r#"{"type":"subscription_ended","subscription_id":7,"end":9}"#
    );
    let frame = ended.encode().expect("encode");
    assert_eq!(Message::decode(frame).expect("decode"), ended);
}
