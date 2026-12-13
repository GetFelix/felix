//! The kinds that survive are encoded exactly as an older build encoded them.
//!
//! The vectors were produced by the build that predates `ELECTION`, so a
//! change to any existing layout fails here. The hybrid's kinds and their
//! vectors are retired.

use super::*;

fn hex(frame: &[u8]) -> String {
    frame.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn incarnated(mut shard: ShardRef) -> ShardRef {
    shard.incarnation = Some(5);
    shard
}

/// The messages beyond `every_message` that exercise the other kinds and the
/// incarnation envelope.
fn more() -> Vec<InternalMessage> {
    // Raw bits, so the vectors keep the retired ones a peer of that build
    // offered: they are only a u64 on the wire.
    let all_capabilities = PeerCapabilities::from_bits(0x7dff);
    vec![
        InternalMessage::ForwardPublish(ForwardPublish {
            correlation_id: 42,
            shard: incarnated(shard()),
            ack: AckMode::OnCommit,
            payloads: vec![Bytes::from_static(b"a")],
            credential: String::new(),
            headers: None,
            producer: None,
        }),
        InternalMessage::Hello(Hello {
            correlation_id: 42,
            node_id: "broker-a".to_string(),
            capabilities: Some(all_capabilities),
        }),
        InternalMessage::HelloOk(HelloOk {
            correlation_id: 42,
            node_id: "broker-b".to_string(),
            capabilities: Some(all_capabilities),
            identity: Some([7; 16]),
            incarnation: Some(9),
            raft_layouts: None,
            raft_control_port: None,
        }), // Kinds 34 and 35, the conditional cache write and its answer.
        InternalMessage::ForwardCacheOp(ForwardCacheOp {
            correlation_id: 42,
            shard: shard(),
            op: CacheOpKind::Put,
            key: "session:abc".to_string(),
            value: Bytes::from_static(b"payload"),
            ttl_ms: 30_000,
            credential: String::new(),
            condition: Some(ForwardCacheCondition::Absent),
        }),
        InternalMessage::ForwardCacheOp(ForwardCacheOp {
            correlation_id: 42,
            shard: shard(),
            op: CacheOpKind::Put,
            key: "session:abc".to_string(),
            value: Bytes::from_static(b"payload"),
            ttl_ms: 30_000,
            credential: "eyJ.token.sig".to_string(),
            condition: Some(ForwardCacheCondition::Version(4)),
        }),
        InternalMessage::ForwardCacheOk(ForwardCacheOk {
            correlation_id: 42,
            value: Some(Bytes::from_static(b"payload")),
            outcome: Some(ForwardCacheOutcome {
                applied: true,
                version: Some(5),
            }),
        }),
        InternalMessage::ForwardCacheOk(ForwardCacheOk {
            correlation_id: 42,
            value: None,
            outcome: Some(ForwardCacheOutcome {
                applied: false,
                version: None,
            }),
        }),
    ]
}

fn existing() -> Vec<InternalMessage> {
    let mut all = every_message();
    all.extend(more());
    all
}

/// Prints the vectors below. Run on the build that predates `ELECTION`:
/// `cargo test -p felix-wire print_byte_identity_vectors -- --ignored --nocapture`.
#[test]
#[ignore = "generates the vectors"]
fn print_byte_identity_vectors() {
    for message in existing() {
        println!("VECTOR {}", hex(&message.encode().expect("encode")));
    }
}

#[test]
fn every_message_that_predates_election_encodes_as_it_did() {
    let existing = existing();
    assert_eq!(existing.len(), VECTORS.len(), "a message was added or lost");
    for (index, (message, expected)) in existing.iter().zip(VECTORS).enumerate() {
        let frame = message.encode().expect("encode");
        assert_eq!(hex(&frame), *expected, "message {index}: {message:?}");
        assert_eq!(
            message.required_capability(),
            None,
            "message {index} would be withheld from a peer without ELECTION",
        );
        assert_eq!(&InternalMessage::decode(frame).expect("decode"), message);
    }
}

const VECTORS: &[&str] = &[
    "464c5849000100010000003a000000000000002a000000027431000000026e73000000066f726465727300000003000000000000000702000000020000000161000000026262",
    "464c5849000100160000004b000000000000002a000000027431000000026e73000000066f7264657273000000030000000000000007020000000200000001610000000262620000000d65794a2e746f6b656e2e736967",
    "464c58490001000200000018000000000000002a00000000000000640000000000000065",
    "464c5849000100030000002b000000000000002a00010000001d67656e65726174696f6e2037206973206168656164206f66206d696e65",
    "464c5849000100040000002d000000000000002a0000000862726f6b65722d620000000d31302e302e302e353a373030300000000000000009",
    "464c58490001000500000014000000000000002a0000000862726f6b65722d61",
    "464c58490001000600000014000000000000002a0000000862726f6b65722d62",
    "464c58490001001b0000001c000000000000002a0000000862726f6b65722d610000000000000001",
    "464c58490001001c0000001c000000000000002a0000000862726f6b65722d620000000000000000",
    "464c58490001002600000008000000000000002a",
    "464c58490001002700000008000000000000002a",
    "464c58490001000900000037000000000000002a0008000000000000006400000021626174636820737461727473206174203130352c20657870656374656420313030",
    "464c58490001000b0000004d000000000000002a000000027431000000026e73000000066f7264657273000000030000000000000007010000000b73657373696f6e3a6162630000000000007530000000077061796c6f6164",
    "464c5849000100170000005e000000000000002a000000027431000000026e73000000066f7264657273000000030000000000000007010000000b73657373696f6e3a6162630000000000007530000000077061796c6f61640000000d65794a2e746f6b656e2e736967",
    "464c58490001000b00000046000000000000002a000000027431000000026e73000000066f7264657273000000030000000000000007020000000b73657373696f6e3a616263000000000000000000000000",
    "464c58490001000c00000014000000000000002a01000000077061796c6f6164",
    "464c58490001000c00000009000000000000002a00",
    "464c58490001000d00000023000000000000002a00020000001563616368652073636f7065206e6f7420666f756e64",
    "464c58490001002800000046000000000000002a00000000000000050001000000000000002a000000027431000000026e73000000066f726465727300000003000000000000000702000000010000000161",
    "464c58490001001b0000001c000000000000002a0000000862726f6b65722d610000000000007dff",
    "464c58490001001c00000035000000000000002a0000000862726f6b65722d620000000000007dff07070707070707070707070707070707010000000000000009",
    "464c58490001002200000052000000000000002a000000027431000000026e73000000066f7264657273000000030000000000000007010000000b73657373696f6e3a6162630000000000007530000000077061796c6f61640000000001",
    "464c58490001002200000067000000000000002a000000027431000000026e73000000066f7264657273000000030000000000000007010000000b73657373696f6e3a6162630000000000007530000000077061796c6f61640000000d65794a2e746f6b656e2e736967020000000000000004",
    "464c5849000100230000001e000000000000002a0101000000000000000501000000077061796c6f6164",
    "464c5849000100230000000b000000000000002a000000",
];
