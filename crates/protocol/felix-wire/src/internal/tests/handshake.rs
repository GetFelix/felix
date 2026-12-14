//! The capability handshake.

use super::*;

fn hello(capabilities: Option<PeerCapabilities>) -> InternalMessage {
    InternalMessage::Hello(Hello {
        correlation_id: 42,
        node_id: "broker-a".to_string(),
        capabilities,
    })
}

/// **A `Hello` without capabilities is the original frame, byte for byte.** A
/// peer that predates the bits is answered and greeted exactly as it always
/// was; the bits travel only on the kind it refuses.
#[test]
fn a_hello_without_capabilities_is_the_original_frame() {
    let mut expected = BytesMut::new();
    expected.put_u32(INTERNAL_MAGIC);
    expected.put_u16(INTERNAL_VERSION);
    expected.put_u16(Kind::Hello as u16);
    expected.put_u32(8 + 4 + 8);
    expected.put_u64(42);
    expected.put_u32(8);
    expected.put_slice(b"broker-a");

    assert_eq!(hello(None).encode().expect("encode"), expected.freeze());
    assert_eq!(hello(None).kind(), Kind::Hello);
}

#[test]
fn capabilities_travel_on_their_own_kind() {
    let capable = hello(Some(PeerCapabilities::from_bits(1)));
    assert_eq!(capable.kind(), Kind::HelloCapable);
    let encoded = capable.encode().expect("encode");
    assert_eq!(
        InternalMessage::decode(encoded).expect("decode"),
        capable,
        "the capabilities did not survive the trip",
    );

    let answer = InternalMessage::HelloOk(HelloOk {
        correlation_id: 42,
        node_id: "broker-b".to_string(),
        capabilities: Some(PeerCapabilities::NONE),
        identity: None,
        incarnation: None,
        raft_layouts: None,
        raft_control: None,
    });
    assert_eq!(answer.kind(), Kind::HelloCapableOk);
    let decoded = InternalMessage::decode(answer.encode().expect("encode")).expect("decode");
    assert_eq!(
        decoded, answer,
        "an answer of no capabilities must still be told apart from an old peer's",
    );
}

fn capable_ok(capabilities: PeerCapabilities, identity: Option<[u8; 16]>) -> InternalMessage {
    InternalMessage::HelloOk(HelloOk {
        correlation_id: 42,
        node_id: "broker-b".to_string(),
        capabilities: Some(capabilities),
        identity,
        incarnation: None,
        raft_layouts: None,
        raft_control: None,
    })
}

fn capable_ok_frame(bits: u64, trailing: &[u8]) -> Bytes {
    let mut expected = BytesMut::new();
    expected.put_u32(INTERNAL_MAGIC);
    expected.put_u16(INTERNAL_VERSION);
    expected.put_u16(Kind::HelloCapableOk as u16);
    expected.put_u32((8 + 4 + 8 + 8 + trailing.len()) as u32);
    expected.put_u64(42);
    expected.put_u32(8);
    expected.put_slice(b"broker-b");
    expected.put_u64(bits);
    expected.put_slice(trailing);
    expected.freeze()
}

#[test]
fn a_storage_identity_travels_after_the_bits() {
    let identity = [7; 16];
    let answer = capable_ok(
        PeerCapabilities::from_bits(1).union(PeerCapabilities::STORAGE_IDENTITY),
        Some(identity),
    );
    let encoded = answer.encode().expect("encode");
    assert_eq!(
        encoded,
        capable_ok_frame((1 << 0) | (1 << 10), &identity),
        "the identity is the 16 bytes after the capability bits",
    );
    assert_eq!(InternalMessage::decode(encoded).expect("decode"), answer);
}

/// **Without the bit the answer is today's frame, byte for byte**, so a
/// caller that predates storage identities reads it as it always has.
#[test]
fn an_answer_without_the_identity_bit_is_unchanged() {
    let answer = capable_ok(PeerCapabilities::from_bits(1), None);
    assert_eq!(
        answer.encode().expect("encode"),
        capable_ok_frame(1 << 0, &[])
    );
}

#[test]
fn the_identity_bit_without_its_bytes_is_refused() {
    let frame = capable_ok_frame(PeerCapabilities::STORAGE_IDENTITY.bits(), &[1; 15]);
    assert!(matches!(
        InternalMessage::decode(frame),
        Err(Error::Incomplete)
    ));
    let frame = capable_ok_frame(PeerCapabilities::from_bits(1).bits(), &[1; 16]);
    assert!(
        matches!(InternalMessage::decode(frame), Err(Error::Incomplete)),
        "identity bytes without the bit are trailing garbage",
    );
    assert!(
        capable_ok(PeerCapabilities::STORAGE_IDENTITY, None)
            .encode()
            .is_err(),
        "the bit and the bytes must agree on the way out too",
    );
}

fn incarnated_ok(identity: Option<[u8; 16]>, incarnation: Option<u64>) -> InternalMessage {
    let mut capabilities = PeerCapabilities::from_bits(1).union(PeerCapabilities::NODE_INCARNATION);
    if identity.is_some() {
        capabilities = capabilities.union(PeerCapabilities::STORAGE_IDENTITY);
    }
    InternalMessage::HelloOk(HelloOk {
        correlation_id: 42,
        node_id: "broker-b".to_string(),
        capabilities: Some(capabilities),
        identity,
        incarnation,
        raft_layouts: None,
        raft_control: None,
    })
}

#[test]
fn a_node_incarnation_travels_after_the_identity() {
    let identity = [7; 16];
    let answer = incarnated_ok(Some(identity), Some(9));
    let encoded = answer.encode().expect("encode");
    let mut trailing = identity.to_vec();
    trailing.push(1);
    trailing.extend_from_slice(&9u64.to_be_bytes());
    assert_eq!(
        encoded,
        capable_ok_frame((1 << 0) | (1 << 10) | (1 << 11), &trailing),
        "a byte saying it is there, then the incarnation, after the identity",
    );
    assert_eq!(InternalMessage::decode(encoded).expect("decode"), answer);

    // Zero is a real incarnation: a node's first registration.
    let first = incarnated_ok(None, Some(0));
    let encoded = first.encode().expect("encode");
    assert_eq!(
        encoded,
        capable_ok_frame((1 << 0) | (1 << 11), &[1, 0, 0, 0, 0, 0, 0, 0, 0]),
    );
    assert_eq!(InternalMessage::decode(encoded).expect("decode"), first);
}

/// **Before it registers a responder answers the bit with none**, which is
/// not incarnation zero.
#[test]
fn an_unregistered_responder_answers_with_no_incarnation() {
    let answer = incarnated_ok(None, None);
    let encoded = answer.encode().expect("encode");
    assert_eq!(encoded, capable_ok_frame((1 << 0) | (1 << 11), &[0]));
    assert_eq!(InternalMessage::decode(encoded).expect("decode"), answer);
}

/// **Without the bit the answer is the frame a peer that predates it reads**,
/// identity and all.
#[test]
fn an_answer_without_the_incarnation_bit_is_unchanged() {
    let identity = [7; 16];
    let answer = capable_ok(
        PeerCapabilities::from_bits(1).union(PeerCapabilities::STORAGE_IDENTITY),
        Some(identity),
    );
    assert_eq!(
        answer.encode().expect("encode"),
        capable_ok_frame((1 << 0) | (1 << 10), &identity)
    );
}

#[test]
fn a_malformed_incarnation_is_refused() {
    let bits = PeerCapabilities::NODE_INCARNATION.bits();
    for trailing in [&[][..], &[2][..], &[1, 0, 0, 0][..], &[0, 0][..]] {
        assert!(
            matches!(
                InternalMessage::decode(capable_ok_frame(bits, trailing)),
                Err(Error::Incomplete)
            ),
            "{trailing:?} was read as an incarnation",
        );
    }
    assert!(
        matches!(
            InternalMessage::decode(capable_ok_frame(
                PeerCapabilities::from_bits(1).bits(),
                &[0]
            )),
            Err(Error::Incomplete)
        ),
        "an incarnation byte without the bit is trailing garbage",
    );
    assert!(
        InternalMessage::HelloOk(HelloOk {
            correlation_id: 42,
            node_id: "broker-b".to_string(),
            capabilities: Some(PeerCapabilities::from_bits(1)),
            identity: None,
            incarnation: Some(1),
            raft_layouts: None,
            raft_control: None,
        })
        .encode()
        .is_err(),
        "an incarnation without the bit would not read back",
    );
}

fn layouts_ok(raft_layouts: Option<RaftLayouts>) -> InternalMessage {
    InternalMessage::HelloOk(HelloOk {
        correlation_id: 42,
        node_id: "broker-b".to_string(),
        capabilities: Some(PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_LAYOUTS)),
        identity: None,
        incarnation: None,
        raft_layouts,
        raft_control: None,
    })
}

#[test]
fn raft_layouts_travel_as_two_bytes_after_the_incarnation() {
    let answer = layouts_ok(RaftLayouts::new(6, 8));
    let encoded = answer.encode().expect("encode");
    assert_eq!(
        encoded,
        capable_ok_frame((1 << 23) | (1 << 29), &[6, 8]),
        "lowest then highest, after everything the earlier bits carry",
    );
    assert_eq!(InternalMessage::decode(encoded).expect("decode"), answer);
}

/// **A layout statement that does not read exactly is refused, not
/// narrowed.** A wrong reading of a peer's layouts would mean misreading its
/// Raft messages, so the whole handshake fails instead.
#[test]
fn a_malformed_raft_layouts_statement_is_refused() {
    let bits = PeerCapabilities::RAFT
        .union(PeerCapabilities::RAFT_LAYOUTS)
        .bits();
    for trailing in [&[][..], &[6][..], &[0, 6][..], &[7, 6][..], &[6, 6, 0][..]] {
        assert!(
            matches!(
                InternalMessage::decode(capable_ok_frame(bits, trailing)),
                Err(Error::Incomplete)
            ),
            "{trailing:?} was read as a layout range",
        );
    }
    assert!(
        matches!(
            InternalMessage::decode(capable_ok_frame(PeerCapabilities::RAFT.bits(), &[6, 6])),
            Err(Error::Incomplete)
        ),
        "layout bytes without the bit are trailing garbage",
    );
    assert!(
        layouts_ok(None).encode().is_err(),
        "the bit without a range would not read back"
    );
    assert_eq!(RaftLayouts::new(0, 6), None);
    assert_eq!(RaftLayouts::new(7, 6), None);
}

#[test]
fn raft_layouts_pick_the_highest_they_share() {
    let range = |lowest, highest| RaftLayouts::new(lowest, highest).expect("range");
    assert_eq!(range(6, 6).common(range(6, 6)), Some(6));
    assert_eq!(range(4, 7).common(range(6, 9)), Some(7));
    assert_eq!(range(6, 9).common(range(4, 7)), Some(7));
    assert_eq!(range(3, 5).common(range(6, 9)), None);
    assert_eq!(range(7, 7).common(range(6, 6)), None);
}

/// **A capability bit this build does not know is not a refusal.** Each bit
/// says a peer answers some request; none changes how a body is read. A later
/// build offering more must still be spoken to with what the two share.
#[test]
fn an_unknown_capability_bit_is_ignored() {
    let mut body = BytesMut::new();
    body.put_u64(42);
    body.put_u32(8);
    body.put_slice(b"broker-a");
    body.put_u64(PeerCapabilities::from_bits(1).bits() | 1 << 40);
    let mut frame = BytesMut::new();
    InternalHeader {
        kind: Kind::HelloCapable,
        length: body.len() as u32,
    }
    .encode(&mut frame);
    frame.extend_from_slice(&body);

    let frame = frame.freeze();
    let decoded = InternalMessage::decode(frame.clone()).expect("decode");
    let InternalMessage::Hello(Hello {
        capabilities: Some(capabilities),
        ..
    }) = &decoded
    else {
        panic!("expected a capable Hello, got {decoded:?}");
    };
    assert!(capabilities.contains(PeerCapabilities::from_bits(1)));
    assert_eq!(decoded.encode().expect("encode"), frame);
}

/// **The Raft control listener travels as four bytes after the layouts,
/// and only with its bit**: the first listener's port, then the control
/// port. A caller that did not ask reads the answer it always has.
#[test]
fn the_raft_control_listener_travels_as_four_bytes_after_the_layouts() {
    let bits = PeerCapabilities::RAFT
        .union(PeerCapabilities::RAFT_LAYOUTS)
        .union(PeerCapabilities::RAFT_CONTROL_PORT);
    let answer = InternalMessage::HelloOk(HelloOk {
        correlation_id: 42,
        node_id: "broker-b".to_string(),
        capabilities: Some(bits),
        identity: None,
        incarnation: None,
        raft_layouts: RaftLayouts::new(6, 8),
        raft_control: Some(RaftControl {
            listener: 0x1f90,
            port: 0xc001,
        }),
    });
    let encoded = answer.encode().expect("encode");
    assert_eq!(
        encoded,
        capable_ok_frame(bits.bits(), &[6, 8, 0x1f, 0x90, 0xc0, 0x01])
    );
    assert_eq!(InternalMessage::decode(encoded).expect("decode"), answer);

    assert!(
        matches!(
            InternalMessage::decode(capable_ok_frame(bits.bits(), &[6, 8, 0x1f, 0x90])),
            Err(Error::Incomplete)
        ),
        "a listener without its control port does not read",
    );
    let InternalMessage::HelloOk(ok) = answer else {
        unreachable!()
    };
    let without_bit = InternalMessage::HelloOk(HelloOk {
        capabilities: Some(PeerCapabilities::RAFT.union(PeerCapabilities::RAFT_LAYOUTS)),
        ..ok
    });
    assert!(
        without_bit.encode().is_err(),
        "a control listener without the bit would not read back"
    );
}
