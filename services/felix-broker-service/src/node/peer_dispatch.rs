//! Answering the requests a peer sends this broker outside Raft: forwarded
//! publishes and cache operations. Raft messages reach the group runtime on
//! their own path, and the listener refuses retired kinds before they get
//! here.
use async_trait::async_trait;
use felix_wire::internal::{ErrorCode, ForwardCacheError, ForwardPublishError, InternalMessage};
use tokio_util::sync::CancellationToken;

use crate::serving::forward::owner::ForwardingHandler;
use felix_replication::peer::server::PeerRequestHandler;

/// Answers every forwarded request a peer may send this broker.
pub(crate) struct BrokerPeerHandler {
    forwarding: ForwardingHandler,
    /// Until cancelled, a forwarded client request is refused as
    /// `Unavailable`, which the forwarder retries. Set only on a broker that
    /// started from its control-plane view: it serves no client until it has
    /// registered, as its own listeners do not.
    clients: Option<CancellationToken>,
}

impl BrokerPeerHandler {
    pub(crate) fn new(forwarding: ForwardingHandler) -> Self {
        Self {
            forwarding,
            clients: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn forwarding(&self) -> &ForwardingHandler {
        &self.forwarding
    }

    /// Refuse forwarded client requests until `clients` is cancelled.
    pub(crate) fn serving_clients_after(mut self, clients: CancellationToken) -> Self {
        self.clients = Some(clients);
        self
    }

    /// Whether a forwarded client request must wait for registration.
    fn refusing_clients(&self) -> bool {
        self.clients
            .as_ref()
            .is_some_and(|clients| !clients.is_cancelled())
    }
}

/// Why a forwarded client request is refused before registration.
const NOT_REGISTERED: &str = "this broker has not registered with the control plane yet";

#[async_trait]
impl PeerRequestHandler for BrokerPeerHandler {
    async fn handle(&self, request: InternalMessage) -> InternalMessage {
        match request {
            request if request.is_forward_request() && self.refusing_clients() => {
                not_registered(&request)
            }
            InternalMessage::ForwardPublish(publish) => self.forwarding.apply(publish).await,
            InternalMessage::ForwardCacheOp(op) => self.forwarding.apply_cache_op(op).await,
            InternalMessage::LeaseForwardCacheOp(op) => {
                self.forwarding.apply_lease_cache_op(op).await
            }
            InternalMessage::ClientCertified(certified) => {
                self.forwarding.apply_certified(certified).await
            }
            // Responses have no business arriving as requests, and a broker that
            // answered one would be inventing a request that was never made.
            other => InternalMessage::ForwardPublishError(ForwardPublishError {
                correlation_id: other.correlation_id(),
                code: ErrorCode::Malformed,
                detail: format!("{:?} is not a request", other.kind()),
            }),
        }
    }
}

/// A forwarded client request refused before registration, in its own shape.
fn not_registered(request: &InternalMessage) -> InternalMessage {
    let detail = NOT_REGISTERED.to_string();
    let correlation_id = request.correlation_id();
    let request = match request {
        InternalMessage::ClientCertified(certified) => &*certified.message,
        request => request,
    };
    match request {
        InternalMessage::ForwardCacheOp(_) | InternalMessage::LeaseForwardCacheOp(_) => {
            InternalMessage::ForwardCacheError(ForwardCacheError {
                correlation_id,
                code: ErrorCode::Unavailable,
                detail,
            })
        }
        _ => InternalMessage::ForwardPublishError(ForwardPublishError {
            correlation_id,
            code: ErrorCode::Unavailable,
            detail,
        }),
    }
}

#[cfg(test)]
mod tests;
