use crate::Message;

/// JSON publish is retired: the binary batch frames are the only publish. A
/// peer that still sends one gets `Unknown`, which a broker answers with
/// `unsupported` naming the request, never a misread publish.
#[test]
fn retired_json_publish_decodes_as_unknown() {
    for (json, request_type) in [
        (
            r#"{"type":"publish","tenant_id":"t","namespace":"n","stream":"s","payload":"AQ==","request_id":4,"ack":"per_message"}"#,
            "publish",
        ),
        (
            r#"{"type":"publish_batch","tenant_id":"t","namespace":"n","stream":"s","payloads":["AQ=="],"shard":1,"request_id":4}"#,
            "publish_batch",
        ),
    ] {
        let frame = crate::Frame::new(0, bytes::Bytes::from(json)).expect("frame");
        assert_eq!(
            Message::decode(frame.clone()).expect("decode"),
            Message::Unknown
        );
        let request = Message::unknown_request(&frame).expect("request");
        assert_eq!(request.request_type, request_type);
        assert_eq!(request.request_id, Some(4));
    }
}

#[test]
fn message_error_round_trip() {
    let message = Message::error("oops");
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);
}

#[test]
fn message_all_variants_encode_decode() {
    // Test Subscribe message
    let message = Message::Subscribe {
        start: None,
        subscription_id: Some(42),
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "stream".to_string(),
        shard: None,
        queue_capacity: None,
        end: None,
    };
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);

    // Test Subscribed message
    let message = Message::Subscribed {
        subscription_id: 42,
        start_offset: None,
        live_offset: None,
        queue_capacity: None,
    };
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);

    // Test PublishOk message
    let message = Message::PublishOk {
        request_id: 123,
        offset: None,
    };
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);

    // Test PublishError message
    let message = Message::publish_error(123, "error");
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);

    // Test Ok message
    let message = Message::Ok;
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);

    // Test EventStreamHello message
    let message = Message::EventStreamHello {
        subscription_id: 99,
    };
    let frame = message.encode().expect("encode");
    let decoded = Message::decode(frame).expect("decode");
    assert_eq!(message, decoded);
}

/// Without an offset a `PublishOk` is the frame an older broker sends, so an
/// old client reads it unchanged; with one, the offset round-trips.
#[test]
fn publish_ok_offset_is_optional_on_the_wire() {
    let plain = Message::PublishOk {
        request_id: 7,
        offset: None,
    };
    let frame = plain.clone().encode().expect("encode");
    assert_eq!(
        &frame.payload[..],
        br#"{"type":"publish_ok","request_id":7}"#
    );

    let placed = Message::PublishOk {
        request_id: 7,
        offset: Some(42),
    };
    let frame = placed.clone().encode().expect("encode");
    assert_eq!(
        &frame.payload[..],
        br#"{"type":"publish_ok","request_id":7,"offset":42}"#
    );
    assert_eq!(Message::decode(frame).expect("decode"), placed);
}
