//! Round-trips, byte-exact golden vectors, and malformed input.
//!
//! The malformed cases matter most. A peer is authenticated, not assumed
//! correct: every one of these must be an error, and none may panic.

mod byte_identity;
mod client_certified;
mod codec;
mod error_code;
mod forward;
mod framing;
mod golden;
mod handshake;
mod raft;
mod replicate;
mod retired;

use bytes::{BufMut, Bytes, BytesMut};

use super::*;
use crate::error::Error;

fn shard() -> ShardRef {
    ShardRef {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 3,
        generation: 7,
        incarnation: None,
    }
}

/// The legacy kind: no credential. Kept as a fixture because its layout is
/// frozen and the golden vector below pins it.
fn forward() -> InternalMessage {
    InternalMessage::ForwardPublish(ForwardPublish {
        correlation_id: 42,
        shard: shard(),
        ack: AckMode::OnCommit,
        payloads: vec![Bytes::from_static(b"a"), Bytes::from_static(b"bb")],
        credential: String::new(),
        headers: None,
        producer: None,
    })
}

fn authorized_forward() -> InternalMessage {
    InternalMessage::ForwardPublish(ForwardPublish {
        correlation_id: 42,
        shard: shard(),
        ack: AckMode::OnCommit,
        payloads: vec![Bytes::from_static(b"a"), Bytes::from_static(b"bb")],
        credential: "eyJ.token.sig".to_string(),
        headers: None,
        producer: None,
    })
}

fn every_message() -> Vec<InternalMessage> {
    vec![
        forward(),
        authorized_forward(),
        InternalMessage::ForwardPublishOk(ForwardPublishOk {
            correlation_id: 42,
            first_offset: 100,
            last_offset: 101,
        }),
        InternalMessage::ForwardPublishError(ForwardPublishError {
            correlation_id: 42,
            code: ErrorCode::StaleRoute,
            detail: "generation 7 is ahead of mine".to_string(),
        }),
        InternalMessage::NotLeader(NotLeader {
            correlation_id: 42,
            node_id: "broker-b".to_string(),
            advertise_addr: "10.0.0.5:7000".to_string(),
            generation: 9,
        }),
        InternalMessage::Hello(Hello {
            correlation_id: 42,
            node_id: "broker-a".to_string(),
            capabilities: None,
        }),
        InternalMessage::HelloOk(HelloOk {
            correlation_id: 42,
            node_id: "broker-b".to_string(),
            capabilities: None,
            identity: None,
            incarnation: None,
            raft_layouts: None,
            raft_control_port: None,
        }),
        InternalMessage::Hello(Hello {
            correlation_id: 42,
            node_id: "broker-a".to_string(),
            capabilities: Some(PeerCapabilities::from_bits(1)),
        }),
        InternalMessage::HelloOk(HelloOk {
            correlation_id: 42,
            node_id: "broker-b".to_string(),
            capabilities: Some(PeerCapabilities::NONE),
            identity: None,
            incarnation: None,
            raft_layouts: None,
            raft_control_port: None,
        }),
        InternalMessage::Ping(Ping { correlation_id: 42 }),
        InternalMessage::Pong(Pong { correlation_id: 42 }),
        InternalMessage::ReplicateError(ReplicateError {
            correlation_id: 42,
            code: ErrorCode::LogGap,
            expected_offset: 100,
            detail: "batch starts at 105, expected 100".to_string(),
            reason: None,
        }),
        InternalMessage::ForwardCacheOp(ForwardCacheOp {
            correlation_id: 42,
            shard: shard(),
            op: CacheOpKind::Put,
            key: "session:abc".to_string(),
            value: Bytes::from_static(b"payload"),
            ttl_ms: 30_000,
            credential: String::new(),
            condition: None,
        }),
        InternalMessage::ForwardCacheOp(ForwardCacheOp {
            correlation_id: 42,
            shard: shard(),
            op: CacheOpKind::Put,
            key: "session:abc".to_string(),
            value: Bytes::from_static(b"payload"),
            ttl_ms: 30_000,
            credential: "eyJ.token.sig".to_string(),
            condition: None,
        }),
        InternalMessage::ForwardCacheOp(ForwardCacheOp {
            correlation_id: 42,
            shard: shard(),
            op: CacheOpKind::Get,
            key: "session:abc".to_string(),
            value: Bytes::new(),
            ttl_ms: 0,
            credential: String::new(),
            condition: None,
        }),
        InternalMessage::ForwardCacheOk(ForwardCacheOk {
            correlation_id: 42,
            value: Some(Bytes::from_static(b"payload")),
            outcome: None,
        }),
        InternalMessage::ForwardCacheOk(ForwardCacheOk {
            correlation_id: 42,
            value: None,
            outcome: None,
        }),
        InternalMessage::ForwardCacheError(ForwardCacheError {
            correlation_id: 42,
            code: ErrorCode::Unavailable,
            detail: "cache scope not found".to_string(),
        }),
    ]
}
