//! A broker that started from its control-plane view serves no forwarded
//! client request before it registers, and refuses it as retryable.
use std::time::Duration;

use crate::shards::routing::StreamEngine;
use felix_authz::TenantKeyCache;
use felix_broker::Broker;
use felix_router::{RegionRouter, ShardRouter};
use felix_storage::EphemeralCache;
use felix_wire::internal::{
    AckMode, CacheOpKind, ClientCertified, Fence, ForwardCacheOp, ForwardPublish, FromCopy,
    PreVote, ReplicaLog, ReplicateBootstrap, ReplicateFetch, ReplicateRebuild, ReplicateRecords,
    SealAck, SealFence, ShardRef,
};

use super::*;
use crate::serving::auth::{BrokerAuth, ControlPlaneKeyStore};
use crate::shards::routing::IngressRouter;

fn handler() -> BrokerPeerHandler<StreamEngine> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    let router = Arc::new(ShardRouter::new(
        "broker-a",
        "local",
        RegionRouter::new("local".to_string()),
    ));
    let key_store = Arc::new(ControlPlaneKeyStore::new(
        "http://localhost".to_string(),
        Arc::new(TenantKeyCache::default()),
    ));
    let engine = Arc::new(StreamEngine::new(Some(Arc::new(IngressRouter::new(
        Arc::clone(&router),
        Arc::default(),
    )))));
    let forwarding = ForwardingHandler::new(
        Arc::clone(&broker),
        Arc::clone(&engine),
        Arc::clone(&router),
        "127.0.0.1:7001".to_string(),
        Duration::from_millis(100),
        Arc::new(BrokerAuth::with_key_store(key_store)),
    );
    BrokerPeerHandler::new(forwarding, engine)
}

fn shard() -> ShardRef {
    ShardRef {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        generation: 0,
        incarnation: None,
    }
}

fn publish() -> InternalMessage {
    InternalMessage::ForwardPublish(ForwardPublish {
        correlation_id: 9,
        shard: shard(),
        ack: AckMode::OnCommit,
        payloads: Vec::new(),
        headers: None,
        producer: None,
        credential: String::new(),
    })
}

fn cache_op() -> ForwardCacheOp {
    ForwardCacheOp {
        correlation_id: 10,
        shard: shard(),
        op: CacheOpKind::Get,
        key: "k".to_string(),
        value: bytes::Bytes::new(),
        ttl_ms: 0,
        credential: String::new(),
        condition: None,
    }
}

fn certified(message: InternalMessage) -> InternalMessage {
    InternalMessage::ClientCertified(ClientCertified {
        client_chain: vec![bytes::Bytes::from_static(b"leaf")],
        message: Box::new(message),
    })
}

fn refused_before_registration(answer: &InternalMessage) -> bool {
    match answer {
        InternalMessage::ForwardPublishError(error) => {
            error.code == ErrorCode::Unavailable && error.detail == NOT_REGISTERED
        }
        InternalMessage::ForwardCacheError(error) => {
            error.code == ErrorCode::Unavailable && error.detail == NOT_REGISTERED
        }
        _ => false,
    }
}

#[tokio::test]
async fn forwarded_client_requests_wait_for_registration() {
    let clients = CancellationToken::new();
    let handler = handler().serving_clients_after(clients.clone());
    for request in [
        publish(),
        InternalMessage::ForwardCacheOp(cache_op()),
        InternalMessage::LeaseForwardCacheOp(cache_op()),
        certified(publish()),
        certified(InternalMessage::ForwardCacheOp(cache_op())),
    ] {
        // Refused in the shape of the request inside any envelope.
        let cache = matches!(&request, InternalMessage::ClientCertified(c)
            if matches!(*c.message, InternalMessage::ForwardCacheOp(_)))
            || matches!(
                &request,
                InternalMessage::ForwardCacheOp(_) | InternalMessage::LeaseForwardCacheOp(_)
            );
        let answer = handler.handle(request).await;
        assert!(refused_before_registration(&answer), "{answer:?}");
        assert_eq!(
            matches!(answer, InternalMessage::ForwardCacheError(_)),
            cache,
            "{answer:?}"
        );
        assert!(
            ErrorCode::Unavailable.is_retryable(),
            "the forwarder must try again"
        );
    }

    // Registered: the request reaches the forwarding half, which answers it
    // on its own terms.
    clients.cancel();
    let answer = handler.handle(publish()).await;
    assert!(!refused_before_registration(&answer), "{answer:?}");
    // An envelope is unwrapped for the forwarding half, not refused as a
    // kind that is not a request.
    let answer = handler.handle(certified(publish())).await;
    assert!(
        !refused_before_registration(&answer)
            && !matches!(&answer, InternalMessage::ForwardPublishError(err)
                if err.code == ErrorCode::Malformed),
        "{answer:?}"
    );
}

/// Without the gate, as on every broker that did not start from its view,
/// nothing waits.
#[tokio::test]
async fn without_the_gate_nothing_waits() {
    let answer = handler().handle(publish()).await;
    assert!(!refused_before_registration(&answer), "{answer:?}");
}

fn records() -> ReplicateRecords {
    ReplicateRecords {
        correlation_id: 11,
        shard: shard(),
        first_offset: 0,
        checksum: 0,
        payloads: Vec::new(),
        marks: Vec::new(),
        publishers: Vec::new(),
        commit_offset: None,
        generations: None,
        times: None,
        headers: None,
        writers: None,
        set_generation: None,
    }
}

fn bootstrap() -> ReplicateBootstrap {
    ReplicateBootstrap {
        correlation_id: 12,
        shard: shard(),
        base_offset: 0,
    }
}

fn fence() -> Fence {
    Fence {
        correlation_id: 14,
        shard: shard(),
        log: ReplicaLog::Stream,
        election: None,
    }
}

/// Every hybrid replication, fence, seal and election request.
fn replication_requests() -> Vec<InternalMessage> {
    vec![
        InternalMessage::ReplicateRecords(records()),
        InternalMessage::ReplicateMarkedRecords(records()),
        InternalMessage::ReplicateCacheRecords(records()),
        InternalMessage::ReplicateGroupRecords(records()),
        InternalMessage::ReplicateDeadLetterRecords(records()),
        InternalMessage::ReplicateCounterRecords(records()),
        InternalMessage::ReplicateBootstrap(bootstrap()),
        InternalMessage::ReplicateCacheBootstrap(bootstrap()),
        InternalMessage::ReplicateGroupBootstrap(bootstrap()),
        InternalMessage::ReplicateDeadLetterBootstrap(bootstrap()),
        InternalMessage::ReplicateCounterBootstrap(bootstrap()),
        InternalMessage::ReplicateRebuild(ReplicateRebuild {
            correlation_id: 13,
            shard: shard(),
            log: ReplicaLog::Stream,
            base_offset: 0,
        }),
        InternalMessage::Fence(fence()),
        InternalMessage::ReplicateFetch(ReplicateFetch {
            correlation_id: 15,
            shard: shard(),
            log: ReplicaLog::Stream,
            from_offset: 0,
            max_bytes: 1024,
            labelled: false,
            timed: false,
            headers: false,
            writers: false,
        }),
        InternalMessage::PreVote(PreVote {
            correlation_id: 16,
            shard: shard(),
            log: ReplicaLog::Stream,
            last_generation: 0,
            log_end: 0,
            set_generation: 0,
        }),
        InternalMessage::SealFence(SealFence {
            fence: fence(),
            sealer: [7; 16],
        }),
        InternalMessage::SealAck(SealAck {
            correlation_id: 17,
            shard: shard(),
            sealer: [7; 16],
            offset: 0,
            timestamp_micros: 0,
            payload: bytes::Bytes::from_static(b"seal"),
        }),
        InternalMessage::FromCopy(FromCopy {
            copy: [7; 16],
            message: Box::new(InternalMessage::ReplicateRecords(records())),
        }),
    ]
}

/// A Raft broker keeps no hybrid replica, so every hybrid replication, fence,
/// seal and election request is refused, from any sender, without touching a
/// log. A kind dropped from the routing would come back `Malformed`.
#[tokio::test]
async fn every_hybrid_request_is_refused_from_any_sender() {
    let handler = handler();
    for request in replication_requests() {
        let kind = request.kind();
        let correlation_id = request.correlation_id();
        for sender in [None, Some(Arc::<str>::from("broker-b"))] {
            let answer = handler
                .handle_from(sender, PeerCapabilities::SWITCH_SEAL, request.clone())
                .await;
            match &answer {
                InternalMessage::ForwardPublishError(error) => {
                    assert_eq!(error.code, ErrorCode::Unavailable, "{kind:?}: {answer:?}");
                    assert_eq!(error.correlation_id, correlation_id, "{kind:?}");
                }
                other => panic!("{kind:?} was not refused: {other:?}"),
            }
        }
    }
}
