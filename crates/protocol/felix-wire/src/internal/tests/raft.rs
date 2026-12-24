use super::*;

fn call() -> InternalMessage {
    InternalMessage::Raft(RaftCall {
        correlation_id: 9,
        body: Bytes::from_static(b"\x01\x02\x03"),
    })
}

#[test]
fn raft_messages_match_their_golden_vectors() {
    let answer = InternalMessage::RaftAnswer(RaftAnswer {
        correlation_id: 9,
        body: Bytes::from_static(b"\x01\x02\x03"),
    });
    for (message, kind) in [(call(), 57u8), (answer, 58u8)] {
        let expected: Vec<u8> = [
            &[0x46, 0x4C, 0x58, 0x49][..],
            &[0x00, 0x01][..],
            &[0x00, kind][..],
            &[0x00, 0x00, 0x00, 0x0B][..],
            &[0, 0, 0, 0, 0, 0, 0, 9][..],
            // the body, as given
            &[1, 2, 3][..],
        ]
        .concat();
        let encoded = message.encode().expect("encode");
        assert_eq!(encoded.as_ref(), expected.as_slice());
        assert_eq!(InternalMessage::decode(encoded).expect("decode"), message);
    }
}

#[test]
fn a_raft_body_may_be_empty_but_the_correlation_id_may_not() {
    let empty = InternalMessage::RaftAnswer(RaftAnswer {
        correlation_id: 9,
        body: Bytes::new(),
    });
    let encoded = empty.encode().expect("encode");
    assert_eq!(InternalMessage::decode(encoded).expect("decode"), empty);

    let short = frame(Kind::Raft, &[0, 0, 0, 0, 0, 0, 9]);
    assert!(InternalMessage::decode(short).is_err());
}

#[test]
fn raft_messages_need_the_raft_capability() {
    let answer = InternalMessage::RaftAnswer(RaftAnswer {
        correlation_id: 9,
        body: Bytes::new(),
    });
    for message in [call(), answer] {
        assert_eq!(message.required_capability(), Some(PeerCapabilities::RAFT));
    }
    // A bit of its own, not one an older peer already offers.
    assert_eq!(PeerCapabilities::RAFT.bits(), 1 << 23);
    assert_eq!(PeerCapabilities::RAFT_BEATS.bits(), 1 << 28);
    assert_eq!(PeerCapabilities::RAFT_BASE_PULL.bits(), 1 << 30);
    assert_eq!(PeerCapabilities::RAFT_READ_POINT.bits(), 1 << 33);
}

fn frame(kind: Kind, body: &[u8]) -> Bytes {
    let mut frame = BytesMut::new();
    InternalHeader {
        kind,
        length: body.len() as u32,
    }
    .encode(&mut frame);
    frame.extend_from_slice(body);
    frame.freeze()
}

/// `encode_frame`'s pieces are `encode`'s bytes, and a Raft body is the
/// caller's buffer rather than a copy of it.
#[test]
fn a_framed_message_is_its_encoding_in_pieces() {
    let body = Bytes::from(vec![7u8; 4096]);
    let messages = [
        call(),
        InternalMessage::Raft(RaftCall {
            correlation_id: 3,
            body: body.clone(),
        }),
        InternalMessage::RaftAnswer(RaftAnswer {
            correlation_id: 4,
            body: Bytes::new(),
        }),
        InternalMessage::Ping(Ping { correlation_id: 5 }),
    ];
    for message in messages {
        let framed = message.encode_frame().expect("frame");
        let len = framed.len();
        let joined = framed.into_chunks().concat();
        assert_eq!(joined.len(), len);
        assert_eq!(joined, message.encode().expect("encode").to_vec());
    }
    let framed = InternalMessage::Raft(RaftCall {
        correlation_id: 3,
        body: body.clone(),
    })
    .encode_frame()
    .expect("frame");
    let [_, borrowed] = framed.into_chunks();
    assert_eq!(borrowed.as_ptr(), body.as_ptr());
}

#[test]
fn a_framed_raft_body_over_the_limit_is_refused() {
    let call = InternalMessage::Raft(RaftCall {
        correlation_id: 1,
        body: Bytes::from(vec![0u8; MAX_BODY_BYTES as usize - 7]),
    });
    assert!(call.encode().is_err());
    assert!(call.encode_frame().is_err());
}
